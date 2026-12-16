# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's fixture-derived schema identifier; every value is $-bound.
"""Windowed workflow-run deduplication (``unique_for`` / ``unique_states`` /
``identity_key``) on real PostgreSQL.

The window answers one question: "has a run of this workflow for this business
entity already happened inside the period?". These pins drive the real
``FlowRunner.create_flow`` / ``taskq.workflows.run`` doors to prove:

* a same-identity stampede creates exactly one run and hands it back to every
  other caller (``created=False, dedup_reason="unique_for"``);
* a run older than the window frees the identity, and the window bound is
  PostgreSQL's clock (backdating ``created_at`` is the injected clock, never a
  sleep);
* ``DEFAULT_UNIQUE_STATES`` and a custom ``unique_states`` decide which states
  match, and the newest MATCHING run is the answer, while a committed pending
  workflow root (an interrupted-create orphan, nodeless) is never the answer,
  whatever the match set contains;
* the identity is scoped by workflow — two workflows never dedupe each other —
  and is stored on the root row the preflight reads;
* an explicit ``run_key`` always outranks the window on a dual match, the
  lock-free fast path answers it under saturation, a same-key stampede is
  attributed to the run key rather than the window, and a replay of an
  interrupted (pending, nodeless) create completes it instead of being deduped
  into an orphan;
* a window hit returns under a completely saturated ``max_active_runs`` cap
  without ever contending on the cap lock (a held cap lock cannot fail it);
* a mixed window + capacity burst completes with no deadlock and no capacity
  overshoot;
* an expired window-lock budget raises ``UniqueForLockTimeoutError`` — not a
  ``BackpressureError`` — and writes nothing;
* ``unique_for`` without ``identity_key`` warns once per runner and creates
  normally, while invalid windows, state sets and identities are refused before
  any write.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import DEFAULT_UNIQUE_STATES, JobId, JobStatus
from taskq.exceptions import (
    BackpressureError,
    MaxActiveRunsExceededError,
    UniqueForLockTimeoutError,
)
from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    WorkflowRunError,
    build,
    step,
)
from taskq.workflows import _unique_for as unique_for_mod
from taskq.workflows._admission import max_active_runs_lock_key
from taskq.workflows._unique_for import unique_for_lock_key
from taskq.workflows.ledger import RunClaim, insert_flow_run, run_idempotency_scope
from tests._wf_fixtures import FlowStandIn, hold_advisory_lock

pytestmark = pytest.mark.integration


class _Out(BaseModel):
    ok: bool = True


def _suffix() -> str:
    return new_uuid().hex[:12]


def _leaf_app(
    name: str,
    *,
    max_active_runs: int | None = None,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
) -> WorkflowApp:
    app = WorkflowApp()

    async def leaf(ctx: StepContext) -> _Out:
        return _Out()

    @app.workflow(
        name,
        max_active_runs=max_active_runs,
        unique_for=unique_for,
        unique_states=unique_states,
    )
    def flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    return app


def _runner(app: WorkflowApp, name: str, pool: asyncpg.Pool, schema: str) -> FlowRunner:
    return FlowRunner(app.get(name), pool, schema)


async def _roots(conn: asyncpg.Connection, schema: str, workflow: str) -> list[asyncpg.Record]:
    return list(
        await conn.fetch(
            f'SELECT id, status::text, identity_key, created_at FROM "{schema}".jobs '
            "WHERE idempotency_scope = $1 ORDER BY created_at",
            run_idempotency_scope(workflow),
        )
    )


async def _mark_run_terminal(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, status: str
) -> None:
    """Stamp a run terminal as a terminalizing door would: the root and its
    node rows agree, so the run's reported state stays derivable from its rows."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $2, finished_at = clock_timestamp() '
        "WHERE id = $1 OR (metadata->>'flow_id')::uuid = $1",
        flow_id,
        status,
    )


async def _plant_pending_orphan(
    wf_conn: asyncpg.Connection, runner: FlowRunner, workflow: str, *, identity_key: str
) -> RunClaim:
    """Plant the interrupted-create signature for one identity: a committed
    ``pending`` root with no node rows, the way a create killed between its root
    commit and its node pass leaves the identity behind."""
    return await insert_flow_run(
        wf_conn,
        runner.wsql,
        entry=FlowStandIn(workflow),
        run_key=f"orphan:{identity_key}",
        identity_key=identity_key,
    )


async def _node_row_count(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
            flow_id,
        )
    )


# ── the declaration surface ─────────────────────────────────────────────


def test_the_declaration_is_carried_on_the_compile() -> None:
    window = timedelta(minutes=15)
    app = _leaf_app("uniq_compiled", unique_for=window, unique_states=("running", "failed"))
    compiled = app.get("uniq_compiled")
    assert compiled.unique_for == window
    assert compiled.unique_states == ("running", "failed")

    undeclared = _leaf_app("uniq_undeclared").get("uniq_undeclared")
    assert undeclared.unique_for is None
    assert undeclared.unique_states == DEFAULT_UNIQUE_STATES


@pytest.mark.parametrize(
    ("declared_for", "declared_states", "match"),
    [
        (timedelta(0), DEFAULT_UNIQUE_STATES, "positive window"),
        (timedelta(seconds=-1), DEFAULT_UNIQUE_STATES, "positive window"),
        (1.5, DEFAULT_UNIQUE_STATES, "datetime.timedelta"),
        ("15m", DEFAULT_UNIQUE_STATES, "datetime.timedelta"),
        (timedelta(minutes=5), (), "non-empty tuple"),
        (timedelta(minutes=5), ("bogus",), "unknown job statuses"),
        (timedelta(minutes=5), ["running"], "non-empty tuple"),
    ],
    ids=[
        "zero-window",
        "negative-window",
        "float-window",
        "string-window",
        "empty-states",
        "unknown-state",
        "list-states",
    ],
)
def test_invalid_declarations_are_refused(
    declared_for: object, declared_states: object, match: str
) -> None:
    app = WorkflowApp()

    with pytest.raises(ValueError, match=match):

        @app.workflow(
            "uniq_invalid_declaration",
            unique_for=declared_for,  # type: ignore[arg-type]  # Why: the runtime door is under test; the checker seeing the invalid value statically is the point.
            unique_states=declared_states,  # type: ignore[arg-type]  # Why: as above.
        )
        def flow() -> Promise[object]:
            raise AssertionError("the declaration must be refused")  # pragma: no cover

    assert not app.has("uniq_invalid_declaration"), (
        "a refused declaration left a half-registered workflow behind"
    )


# ── the stampede and the window bound ───────────────────────────────────


async def test_fifty_concurrent_producers_for_one_identity_create_exactly_one_run(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"uniq_stampede_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)

    claims = await asyncio.gather(
        *[
            runner.create_flow(
                identity_key="acct-7",
                # Generous: this pin is about the dedupe answer, not lock
                # latency on a loaded runner.
                unique_for_lock_timeout_ms=30_000.0,
            )
            for _ in range(50)
        ]
    )

    created = [claim for claim in claims if claim.created]
    deduped = [claim for claim in claims if not claim.created]
    assert len(created) == 1, f"the window admitted {len(created)} runs, not 1"
    assert created[0].dedup_reason is None
    assert len(deduped) == 49
    assert {claim.flow_id for claim in claims} == {created[0].flow_id}

    roots = await _roots(wf_conn, wf_schema, name)
    assert len(roots) == 1, "the stampede wrote more than one root row"
    assert roots[0]["identity_key"] == "acct-7", (
        "the run's identity was not stored on the root the preflight reads"
    )

    for claim in deduped:
        assert claim.dedup_reason == "unique_for"
        assert claim.status == created[0].status == "running"
        assert claim.required_worker_schema == created[0].required_worker_schema


async def test_a_run_older_than_the_window_frees_the_identity(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"uniq_expiry_{_suffix()}"
    window = timedelta(minutes=15)
    runner = _runner(_leaf_app(name, unique_for=window), name, wf_pool, wf_schema)

    first = await runner.create_flow(identity_key="acct-9")
    control = await runner.create_flow(identity_key="acct-9")
    assert control.created is False and control.dedup_reason == "unique_for"

    # The injected clock: the run is backdated past the window in PostgreSQL, so
    # the preflight's own statement_timestamp() bound is what decides.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET created_at = clock_timestamp() - $2::interval '
        "WHERE id = $1",
        first.flow_id,
        window + timedelta(minutes=5),
    )

    fresh = await runner.create_flow(identity_key="acct-9")
    assert fresh.created is True and fresh.flow_id != first.flow_id
    assert len(await _roots(wf_conn, wf_schema, name)) == 2


@pytest.mark.parametrize(
    ("override", "age", "expected_created"),
    [
        (timedelta(minutes=20), timedelta(minutes=15), False),
        (timedelta(minutes=5), timedelta(minutes=7), True),
    ],
    ids=["widens-the-declaration", "narrows-the-declaration"],
)
async def test_a_per_call_window_overrides_the_declaration(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    override: timedelta,
    age: timedelta,
    expected_created: bool,
) -> None:
    name = f"uniq_window_override_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=10)), name, wf_pool, wf_schema)
    first = await runner.create_flow(identity_key="acct-override")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET created_at = clock_timestamp() - $2::interval '
        "WHERE id = $1",
        first.flow_id,
        age,
    )

    claim = await runner.create_flow(identity_key="acct-override", unique_for=override)

    assert claim.created is expected_created
    if expected_created:
        assert claim.flow_id != first.flow_id
    else:
        assert claim.flow_id == first.flow_id
        assert claim.dedup_reason == "unique_for"


async def test_the_identity_is_scoped_by_workflow_and_by_key(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    window = timedelta(minutes=15)
    left_name = f"uniq_scope_left_{_suffix()}"
    right_name = f"uniq_scope_right_{_suffix()}"
    left = _runner(_leaf_app(left_name, unique_for=window), left_name, wf_pool, wf_schema)
    right = _runner(_leaf_app(right_name, unique_for=window), right_name, wf_pool, wf_schema)

    left_first = await left.create_flow(identity_key="shared-acct")
    left_other = await left.create_flow(identity_key="other-acct")
    right_first = await right.create_flow(identity_key="shared-acct")

    assert left_first.created and left_other.created and right_first.created, (
        "an identity leaked across workflows or keys — the dedupe scope is not the workflow's own"
    )
    assert len(await _roots(wf_conn, wf_schema, left_name)) == 2
    assert len(await _roots(wf_conn, wf_schema, right_name)) == 1


# ── the match-state set ─────────────────────────────────────────────────


async def test_the_newest_matching_state_wins_under_default_and_custom_sets(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """``DEFAULT_UNIQUE_STATES`` folds ``succeeded`` in and excludes ``failed``;
    a per-call ``unique_states`` replaces the set; and among several runs of one
    identity the newest MATCHING one is the answer."""
    name = f"uniq_states_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)

    running = await runner.create_flow(identity_key="acct-1")
    assert running.created

    # The default set matches the live run.
    default_hit = await runner.create_flow(identity_key="acct-1")
    assert default_hit.created is False and default_hit.flow_id == running.flow_id

    # A custom set that excludes `running` does not dedupe against it.
    custom_miss = await runner.create_flow(identity_key="acct-1", unique_states=("failed",))
    assert custom_miss.created is True and custom_miss.flow_id != running.flow_id

    # The newest run is `failed` now: still outside the default set, so the
    # answer falls back to the older `running` run, not the newest row.
    await _mark_run_terminal(wf_conn, wf_schema, custom_miss.flow_id, "failed")
    default_again = await runner.create_flow(identity_key="acct-1")
    assert default_again.created is False
    assert default_again.flow_id == running.flow_id, (
        "the preflight answered with a row outside its match set"
    )
    assert default_again.status == "running"

    # The custom set that matches `failed` answers with the failed run.
    failed_hit = await runner.create_flow(identity_key="acct-1", unique_states=("failed",))
    assert failed_hit.created is False
    assert failed_hit.flow_id == custom_miss.flow_id
    assert failed_hit.status == "failed"


async def test_the_default_set_matches_a_scheduled_run(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    name = f"uniq_default_scheduled_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    first = await runner.create_flow(identity_key="acct-state")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1',
        first.flow_id,
        "scheduled",
    )

    replay = await runner.create_flow(identity_key="acct-state")

    assert replay.created is False
    assert replay.dedup_reason == "unique_for"
    assert replay.flow_id == first.flow_id
    assert replay.status == "scheduled"
    assert len(await _roots(wf_conn, wf_schema, name)) == 1


async def test_the_default_set_dedupes_against_a_completed_run(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``succeeded`` is in the default set because the work having already
    happened is exactly what the window exists to detect. The run is driven to
    its real terminal, so the dedupe hit is against a run the engine completed —
    and that hit is the loud one (WARNING): the identity stays pinned to a run
    that will not do this work again for the rest of the window."""
    from taskq.workflows import run

    name = f"uniq_succeeded_{_suffix()}"
    compiled = _leaf_app(name, unique_for=timedelta(minutes=15)).get(name)

    first = await run(compiled, wf_pool, wf_schema, identity_key="acct-2")
    assert first.claim.created and first.outcome == "terminal"

    monkeypatch.setattr(unique_for_mod, "logger", structlog.get_logger(unique_for_mod.__name__))
    with structlog.testing.capture_logs() as events:
        replay = await run(compiled, wf_pool, wf_schema, identity_key="acct-2")

    assert replay.claim.created is False
    assert replay.claim.dedup_reason == "unique_for"
    assert replay.claim.flow_id == first.claim.flow_id
    assert replay.claim.status == "succeeded"
    assert replay.claim.kind == "existing-terminal"
    assert replay.outcome == "terminal"
    assert replay.result == first.result
    assert len(await _roots(wf_conn, wf_schema, name)) == 1

    deduped = [e for e in events if e.get("event") == "workflow_unique_for_deduplicated"]
    assert len(deduped) == 1, f"a terminal dedupe hit must report itself once: {deduped}"
    assert deduped[0]["log_level"] == "warning", (
        "a terminal match is not ordinary single-flight operation: it must be loud "
        f"enough to find at 2am: {deduped[0]}"
    )
    assert (deduped[0]["workflow"], deduped[0]["status"], deduped[0]["dedup_reason"]) == (
        name,
        "succeeded",
        "unique_for",
    )


# ── pending roots are interrupted-create orphans, never dedupe hits ─────


async def test_a_pending_orphan_is_never_the_window_answer(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """The only in-window identity row is a committed ``pending`` root with no
    node rows: an interrupted-create orphan, not a run. The window must skip it
    and the create must proceed, or every retry after a killed create would
    dedupe into the nodeless orphan forever."""
    name = f"uniq_orphan_window_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    orphan = await _plant_pending_orphan(wf_conn, runner, name, identity_key="acct-orphan")
    assert orphan.created and orphan.status == "pending"
    assert await _node_row_count(wf_conn, wf_schema, orphan.flow_id) == 0, (
        "the planted orphan is not nodeless: the fixture is not the interrupted-create shape"
    )

    fresh = await runner.create_flow(identity_key="acct-orphan")

    assert fresh.created is True
    assert fresh.dedup_reason is None
    assert fresh.flow_id != orphan.flow_id
    assert len(await _roots(wf_conn, wf_schema, name)) == 2, (
        "the window answered with the orphan instead of creating a fresh run"
    )


async def test_a_fresh_run_key_skips_a_pending_orphan(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A run key that names nothing falls through to the window, and the window
    must not hand back a pending orphan: the keyed create proceeds fresh rather
    than returning a run that does not exist yet."""
    name = f"uniq_orphan_key_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    orphan = await _plant_pending_orphan(wf_conn, runner, name, identity_key="acct-orphan")
    assert orphan.created and orphan.status == "pending"

    fresh = await runner.create_flow(run_key="fresh:key", identity_key="acct-orphan")

    assert fresh.created is True
    assert fresh.dedup_reason is None
    assert fresh.flow_id != orphan.flow_id
    assert len(await _roots(wf_conn, wf_schema, name)) == 2, (
        "the window answered with the orphan instead of creating a fresh run"
    )


@pytest.mark.parametrize("valid_status", ["running", "succeeded"])
async def test_the_window_skips_a_newer_orphan_and_returns_the_older_valid_run(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    valid_status: str,
) -> None:
    """An older in-window valid run still answers the identity when a newer
    ``pending`` orphan sits in front of it: the orphan is skipped, not the
    dedupe."""
    name = f"uniq_orphan_behind_{valid_status}_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    valid = await runner.create_flow(identity_key="acct-mixed")
    assert valid.created
    if valid_status == "succeeded":
        await _mark_run_terminal(wf_conn, wf_schema, valid.flow_id, "succeeded")
    # The injected clock: the orphan is committed strictly later, so the
    # preflight's newest-first walk meets the orphan first and must walk past
    # it to the valid run.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET created_at = clock_timestamp() - $2::interval '
        "WHERE id = $1",
        valid.flow_id,
        timedelta(seconds=5),
    )
    orphan = await _plant_pending_orphan(wf_conn, runner, name, identity_key="acct-mixed")
    assert orphan.created and orphan.status == "pending"

    replay = await runner.create_flow(identity_key="acct-mixed")

    assert replay.created is False
    assert replay.dedup_reason == "unique_for"
    assert replay.flow_id == valid.flow_id
    assert replay.status == valid_status
    assert len(await _roots(wf_conn, wf_schema, name)) == 2


# ── run-key precedence ──────────────────────────────────────────────────


async def test_an_existing_run_key_bypasses_a_contended_window_lock(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    name = f"uniq_key_lock_free_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    original = await runner.create_flow(run_key="replay:key", identity_key="acct-7")
    assert original.created

    async with hold_advisory_lock(wf_pool, unique_for_lock_key(wf_schema, name, "acct-7")):
        # The control proves the identity lock is genuinely contended: a fresh
        # key must wait for it, while the established key returns before it.
        with pytest.raises(UniqueForLockTimeoutError):
            await runner.create_flow(
                run_key="fresh:key", identity_key="acct-7", unique_for_lock_timeout_ms=100.0
            )
        replay = await runner.create_flow(
            run_key="replay:key", identity_key="acct-7", unique_for_lock_timeout_ms=100.0
        )

    assert replay.flow_id == original.flow_id
    assert replay.created is False
    assert replay.dedup_reason == "run_key"


async def test_an_explicit_run_key_outranks_a_dual_window_match(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"uniq_precedence_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=30)), name, wf_pool, wf_schema)

    windowed = await runner.create_flow(identity_key="acct-7", run_key="cron-1")
    keyed = await runner.create_flow(run_key="manual-42")
    assert windowed.created and keyed.created

    # Both rules match this replay; the run key wins.
    both = await runner.create_flow(run_key="manual-42", identity_key="acct-7")
    assert both.flow_id == keyed.flow_id
    assert both.dedup_reason == "run_key"
    assert both.created is False

    # A run key that names nothing does not pre-empt the window: the replay is
    # the window's dedupe answer.
    window_hit = await runner.create_flow(run_key="manual-99", identity_key="acct-7")
    assert window_hit.flow_id == windowed.flow_id
    assert window_hit.dedup_reason == "unique_for"
    assert len(await _roots(wf_conn, wf_schema, name)) == 2, (
        "a replay created a run instead of answering with the matching one"
    )


async def test_a_window_does_not_intercept_a_run_key_completing_an_interrupted_create(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A pending nodeless root (a create killed before its node pass committed)
    owns the replay key: the run-key path must COMPLETE it instead of adopting
    it as a claim, or the key is stranded on an orphan the reaper can only
    fail. The window skips pending roots outright, so this completion is the
    only route the orphan's identity has back to a real run."""

    name = f"uniq_orphan_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    orphan = await insert_flow_run(
        wf_conn,
        runner.wsql,
        entry=FlowStandIn(name),
        run_key="orphan:key",
        identity_key="acct-orphan",
    )
    assert orphan.created and orphan.status == "pending"

    replay = await runner.create_flow(run_key="orphan:key", identity_key="acct-orphan")
    assert replay.flow_id == orphan.flow_id
    assert replay.created is False
    assert replay.dedup_reason == "run_key"
    assert replay.status == "running", "the window returned the orphan instead of completing it"
    assert await _node_row_count(wf_conn, wf_schema, orphan.flow_id) > 0, (
        "the interrupted create was returned with no node rows"
    )
    assert await runner.drive(orphan.flow_id) == "terminal"


async def test_window_and_run_key_claims_keep_their_capability_contracts(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    name = f"uniq_claim_floor_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)
    original = await runner.create_flow(
        run_key="floor:key", identity_key="acct-floor", _required_worker_schema=2
    )
    assert original.created and original.required_worker_schema == 2

    # A window returns whichever run owns the identity; it is not a replay of
    # this caller's capability floor. The stored floor must survive verbatim.
    window_hit = await runner.create_flow(
        run_key="window:key", identity_key="acct-floor", _required_worker_schema=3
    )
    assert window_hit.flow_id == original.flow_id
    assert window_hit.dedup_reason == "unique_for"
    assert window_hit.required_worker_schema == 2

    # The explicit run key instead names one immutable capability contract.
    with pytest.raises(WorkflowRunError, match="immutable capability"):
        await runner.create_flow(
            run_key="floor:key", identity_key="acct-floor", _required_worker_schema=3
        )
    replay = await runner.create_flow(
        run_key="floor:key", identity_key="acct-floor", _required_worker_schema=2
    )
    assert replay.dedup_reason == "run_key"
    assert replay.required_worker_schema == 2


async def test_concurrent_same_key_producers_report_the_run_key_answer(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A same-key stampede over a windowed workflow: every winner is created
    once and every loser is told the RUN KEY answered it.

    This is the race the post-lock run-key re-check exists for. A loser's
    lock-free read may predate the winner's commit (so it reaches the lock),
    and by the time it holds the lock the winner's row exists and matches the
    WINDOW too. Only the re-check under the lock keeps the answer the run key's.
    """
    name = f"uniq_same_key_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=30)), name, wf_pool, wf_schema)

    claims = await asyncio.gather(
        *[
            runner.create_flow(
                run_key="shared:request",
                identity_key="acct-5",
                unique_for_lock_timeout_ms=30_000.0,
            )
            for _ in range(50)
        ]
    )

    assert len({claim.flow_id for claim in claims}) == 1
    created = [claim for claim in claims if claim.created]
    assert len(created) == 1 and created[0].dedup_reason is None
    assert [claim.dedup_reason for claim in claims if not claim.created] == ["run_key"] * 49, (
        "a same-key replay was attributed to the window instead of the run key"
    )


# ── interaction with max_active_runs ────────────────────────────────────


async def test_a_window_hit_bypasses_a_saturated_run_cap(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"uniq_cap_bypass_{_suffix()}"
    runner = _runner(
        _leaf_app(name, max_active_runs=1, unique_for=timedelta(minutes=15)),
        name,
        wf_pool,
        wf_schema,
    )

    existing = await runner.create_flow(identity_key="acct-1")
    assert existing.created

    # The cap is genuinely full: a different identity is refused.
    with pytest.raises(MaxActiveRunsExceededError):
        await runner.create_flow(identity_key="acct-2")

    # The dedupe hit is answered with the cap lock HELD: taking it would raise
    # the typed lock timeout, so a returned claim proves it never asks for it.
    async with hold_advisory_lock(wf_pool, max_active_runs_lock_key(wf_schema, name)):
        hit = await runner.create_flow(identity_key="acct-1", max_active_runs_lock_timeout_ms=100.0)
    assert hit.created is False and hit.dedup_reason == "unique_for"
    assert hit.flow_id == existing.flow_id
    assert len(await _roots(wf_conn, wf_schema, name)) == 1


async def test_concurrent_windows_and_capacity_admission_never_deadlock(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """One lock order for every producer — identity first, capacity second — so
    a burst mixing both arms completes with no deadlock and never overshoots the
    cap. A deadlock would surface here as ``asyncpg``'s DetectedDeadlockError,
    which the allowed-refusals assertion below rejects."""
    name = f"uniq_mixed_{_suffix()}"
    runner = _runner(
        _leaf_app(name, max_active_runs=2, unique_for=timedelta(minutes=30)),
        name,
        wf_pool,
        wf_schema,
    )
    identities = [f"acct-{index}" for index in range(6)]

    async def _produce(index: int) -> object:
        try:
            return await runner.create_flow(
                identity_key=identities[index % len(identities)],
                unique_for_lock_timeout_ms=30_000.0,
                max_active_runs_lock_timeout_ms=30_000.0,
            )
        except BaseException as exc:  # Why: the results list carries each racer's verdict, including unexpected failures, for the assertions below.
            return exc

    results = await asyncio.gather(*[_produce(index) for index in range(36)])

    refused = [result for result in results if isinstance(result, BaseException)]
    for error in refused:
        assert isinstance(error, MaxActiveRunsExceededError), (
            f"the burst produced a failure that is not capacity backpressure: {error!r}"
        )

    roots = await _roots(wf_conn, wf_schema, name)
    assert len(roots) == 2, f"the cap of 2 admitted {len(roots)} runs"
    per_identity: dict[str, int] = {}
    for root in roots:
        identity = str(root["identity_key"])
        per_identity[identity] = per_identity.get(identity, 0) + 1
    assert set(per_identity.values()) == {1}, (
        f"an identity created more than one run under the window: {per_identity}"
    )


# ── the bounded identity lock ───────────────────────────────────────────


async def test_an_expired_window_lock_budget_raises_the_identity_timeout(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"uniq_lock_budget_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)

    async with hold_advisory_lock(wf_pool, unique_for_lock_key(wf_schema, name, "acct-blocked")):
        with pytest.raises(UniqueForLockTimeoutError) as exc_info:
            await runner.create_flow(identity_key="acct-blocked", unique_for_lock_timeout_ms=100.0)

    error = exc_info.value
    assert not isinstance(error, BackpressureError), (
        "identity contention is not a capacity signal and must not be catchable as backpressure"
    )
    assert (error.actor, error.identity_key, error.timeout_ms) == (
        name,
        "acct-blocked",
        100.0,
    )
    assert await _roots(wf_conn, wf_schema, name) == [], "a lock-timeout refusal wrote a run"

    # The retry the error asks for is the dedupe outcome the wait existed for.
    retried = await runner.create_flow(identity_key="acct-blocked")
    assert retried.created is True


# ── the packaged per-call door ──────────────────────────────────────────


async def test_packaged_run_forwards_per_call_dedupe_terms(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    from taskq.workflows import run

    name = f"uniq_run_per_call_{_suffix()}"
    compiled = _leaf_app(name).get(name)
    window = timedelta(minutes=15)

    # Identity is durable run data even when the create has no active window;
    # a later call can therefore ask the windowed question against this run.
    first = await run(compiled, wf_pool, wf_schema, identity_key="acct-run")
    assert first.claim.created and first.outcome == "terminal"

    replay = await run(
        compiled,
        wf_pool,
        wf_schema,
        identity_key="acct-run",
        unique_for=window,
        unique_states=("succeeded",),
        unique_for_lock_timeout_ms=100.0,
    )
    assert replay.claim.created is False
    assert replay.claim.dedup_reason == "unique_for"
    assert replay.claim.flow_id == first.claim.flow_id
    assert replay.result == first.result

    # The per-call state set replaces the default rather than merely decorating
    # it: the succeeded run does not match a failed-only window, so this is fresh.
    custom_miss = await run(
        compiled,
        wf_pool,
        wf_schema,
        identity_key="acct-run",
        unique_for=window,
        unique_states=("failed",),
    )
    assert custom_miss.claim.created
    assert custom_miss.claim.flow_id != first.claim.flow_id
    assert len(await _roots(wf_conn, wf_schema, name)) == 2

    async with hold_advisory_lock(wf_pool, unique_for_lock_key(wf_schema, name, "acct-run")):
        with pytest.raises(UniqueForLockTimeoutError) as exc_info:
            await run(
                compiled,
                wf_pool,
                wf_schema,
                identity_key="acct-run",
                unique_for=window,
                unique_states=("failed",),
                unique_for_lock_timeout_ms=100.0,
            )
    assert exc_info.value.timeout_ms == 100.0
    assert len(await _roots(wf_conn, wf_schema, name)) == 2


# ── the pairing rule ────────────────────────────────────────────────────


async def test_a_window_without_an_identity_warns_once_per_runner(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both pairing holes — a workflow-declared window and a per-call one —
    follow the vanilla contract: warn (once per runner, never module-global),
    then create exactly as an undeclared workflow would."""
    declared_name = f"uniq_warn_declared_{_suffix()}"
    per_call_name = f"uniq_warn_per_call_{_suffix()}"
    window = timedelta(minutes=15)

    monkeypatch.setattr(unique_for_mod, "logger", structlog.get_logger(unique_for_mod.__name__))
    with structlog.testing.capture_logs() as events:
        declared_runner = _runner(
            _leaf_app(declared_name, unique_for=window),
            declared_name,
            wf_pool,
            wf_schema,
        )
        first = await declared_runner.create_flow()
        second = await declared_runner.create_flow()
        with_identity = await declared_runner.create_flow(identity_key="acct-1")

        per_call_runner = _runner(_leaf_app(per_call_name), per_call_name, wf_pool, wf_schema)
        await per_call_runner.create_flow(unique_for=window)
        # The same runner's second windowed create is the second warning of the
        # pair: one event per runner, not one per call.
        await per_call_runner.create_flow(unique_for=window)

    ignored = [e for e in events if e.get("event") == "workflow_unique_for_ignored"]
    assert [e["workflow"] for e in ignored] == [declared_name, per_call_name], (
        f"the pairing warn-once contract drifted: {ignored}"
    )
    assert ignored[0]["unique_for_seconds"] == window.total_seconds()
    assert "identity_key" in str(ignored[0]["reason"])

    # The no-op really is a no-op: every create made a fresh run.
    assert first.created and second.created and with_identity.created
    assert len({first.flow_id, second.flow_id, with_identity.flow_id}) == 3
    assert len(await _roots(wf_conn, wf_schema, declared_name)) == 3


async def test_invalid_dedupe_terms_are_refused_before_any_write(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"uniq_invalid_terms_{_suffix()}"
    runner = _runner(_leaf_app(name, unique_for=timedelta(minutes=15)), name, wf_pool, wf_schema)

    with pytest.raises(ValueError, match="non-blank"):
        await runner.create_flow(identity_key="")
    with pytest.raises(ValueError, match="non-blank"):
        await runner.create_flow(identity_key="   ")
    with pytest.raises(ValueError, match="positive window"):
        await runner.create_flow(identity_key="acct-1", unique_for=timedelta(0))
    with pytest.raises(ValueError, match="positive window"):
        await runner.create_flow(identity_key="acct-1", unique_for=timedelta(seconds=-5))
    with pytest.raises(ValueError, match=r"datetime\.timedelta"):
        await runner.create_flow(
            identity_key="acct-1",
            unique_for=15.0,  # type: ignore[arg-type]  # Why: the runtime door is under test; the checker seeing the invalid value statically is the point.
        )
    with pytest.raises(ValueError, match="non-empty tuple"):
        await runner.create_flow(identity_key="acct-1", unique_states=())
    with pytest.raises(ValueError, match="unknown job statuses"):
        await runner.create_flow(
            identity_key="acct-1",
            unique_states=("bogus",),  # type: ignore[arg-type]  # Why: as above.
        )

    assert await _roots(wf_conn, wf_schema, name) == [], "a refused dedupe term wrote a run"
    assert (await runner.create_flow(identity_key="acct-1")).created
