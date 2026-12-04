# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's fixture-derived schema identifier or a production statement constant; all values are $-bound.
"""Bounded workflow active-run admission (``max_active_runs``), on real
PostgreSQL.

The cap bounds how many NON-TERMINAL runs of one workflow may exist at once
(``pending``, ``scheduled``, ``running`` — a HITL-held or backpressure-parked
run keeps its root live and therefore its slot). The pins drive the real
``FlowRunner.create_flow`` / ``taskq.workflows.run`` doors:

* declaration and per-call validation (exact ``int >= 0``, overrides only
  tighten);
* reserved engine-owned root metadata keys are refused before any write;
* ``max_active_runs=0`` refuses every fresh run;
* a 50-producer race never exceeds the cap, and every loser is a counted
  ``BackpressureError``;
* an admission-lock budget that expires raises the typed lock-timeout error
  (counted), and a replay of an explicit run key stays lock-free under
  saturation;
* ``ctx.spawn_flow`` adopts its deterministic child under saturation and
  raises the typed backpressure error for a fresh over-cap child, which the
  parent can turn into ``Snooze`` without spending retry budget;
* the set-based static graph create keeps every join/barrier/gather/priority
  invariant and its round-trip count constant in graph width.
"""

from __future__ import annotations

import asyncio
import enum
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.exceptions import (
    BackpressureError,
    MaxActiveRunsExceededError,
    MaxActiveRunsLockTimeoutError,
    Snooze,
)
from taskq.workflows import (
    Chain,
    FlowRunner,
    Promise,
    Step,
    StepContext,
    WorkflowApp,
    WorkflowRunError,
    build,
    chain_barrier,
    chain_source,
    gather,
    map_source,
    sink,
    step,
)
from taskq.workflows import _admission as admission_mod
from taskq.workflows._admission import max_active_runs_lock_key
from taskq.workflows._capability import create_guarded_flow
from taskq.workflows._root_metadata import RESERVED_ROOT_METADATA_KEYS
from taskq.workflows._sql import BLOCKING_REASON_CHAIN_BARRIER
from taskq.workflows._sql_barrier import WF_BARRIER_SOURCE_KEY, WF_BARRIER_STEPS_KEY
from taskq.workflows.api._sql_runner import CLAIMABLE_NODES_SQL_TEMPLATE, render_sql
from taskq.workflows.chain import DONE, Route
from taskq.workflows.ledger import insert_flow_run, run_idempotency_scope
from tests._wf_fixtures import FlowStandIn, StatementRecordingPool

pytestmark = pytest.mark.integration


class _Out(BaseModel):
    ok: bool = True


def _suffix() -> str:
    return new_uuid().hex[:12]


def _leaf_app(name: str, *, max_active_runs: int | None) -> WorkflowApp:
    app = WorkflowApp()

    async def leaf(ctx: StepContext) -> _Out:
        return _Out()

    @app.workflow(name, max_active_runs=max_active_runs)
    def flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    return app


def _spy_backpressure(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """Capture the admission module's ``record_backpressure_error`` calls."""
    recorded: list[tuple[str, str]] = []

    def _record(actor: str, *, kind: str = "max_pending") -> None:
        recorded.append((actor, kind))

    monkeypatch.setattr(admission_mod, "record_backpressure_error", _record)
    return recorded


@asynccontextmanager
async def _hold_admission_lock(
    pool: asyncpg.Pool, schema: str, workflow: str
) -> AsyncGenerator[None]:
    """Hold a workflow's admission lock in another transaction (the
    contention the bounded wait exists for)."""
    async with pool.acquire() as holder, holder.transaction():
        await holder.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            max_active_runs_lock_key(schema, workflow),
        )
        yield


def _meta(row: asyncpg.Record | dict[str, Any]) -> dict[str, Any]:
    raw = row["metadata"]
    return cast("dict[str, Any]", json.loads(raw) if isinstance(raw, str) else dict(raw or {}))


async def _root_status(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> str:
    return str(
        await conn.fetchval(f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', flow_id)
    )


async def _active_roots(conn: asyncpg.Connection, schema: str, workflow: str) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE idempotency_scope = $1 '
            "AND step_key = '__flow__' AND status IN ('pending', 'scheduled', 'running')",
            run_idempotency_scope(workflow),
        )
    )


# ── declaration and per-call validation ─────────────────────────────────


@pytest.mark.parametrize(
    "declared",
    [True, False, -1, 1.5, "3"],
    ids=["bool-true", "bool-false", "negative", "float", "string"],
)
def test_max_active_runs_declaration_requires_an_exact_nonnegative_int(declared: object) -> None:
    app = WorkflowApp()

    with pytest.raises(ValueError, match="max_active_runs"):

        @app.workflow("cap-invalid", max_active_runs=declared)  # type: ignore[arg-type]  # Why: the runtime door is under test; the checker seeing the invalid value statically is the point.
        def flow() -> Promise[object]:
            raise AssertionError("the declaration must be refused")  # pragma: no cover


def test_max_active_runs_declaration_is_carried_on_the_compile() -> None:
    app = _leaf_app("cap-compiled", max_active_runs=0)
    assert app.get("cap-compiled").max_active_runs == 0

    unbounded = _leaf_app("cap-unbounded", max_active_runs=None)
    assert unbounded.get("cap-unbounded").max_active_runs is None


async def test_per_call_override_tightens_the_declared_cap_only(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"cap_tighten_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=2).get(name), wf_pool, wf_schema)

    with pytest.raises(ValueError, match="may only tighten"):
        await runner.create_flow(run_key="tighten:raise", max_active_runs=3)
    with pytest.raises(ValueError, match="exact int"):
        await runner.create_flow(run_key="tighten:bool", max_active_runs=True)
    with pytest.raises(ValueError, match=">= 0"):
        await runner.create_flow(run_key="tighten:negative", max_active_runs=-1)
    assert await _active_roots(wf_conn, wf_schema, name) == 0, (
        "a refused override wrote a run — the validation must precede the create"
    )

    # The tightened cap is the effective one: override 1 admits one run and
    # refuses the second, while the declared 2 would have admitted it.
    first = await runner.create_flow(run_key="tighten:first", max_active_runs=1)
    assert first.created
    with pytest.raises(MaxActiveRunsExceededError) as exc_info:
        await runner.create_flow(run_key="tighten:second", max_active_runs=1)
    assert exc_info.value.max_active_runs == 1
    assert exc_info.value.active_runs == 1


async def test_packaged_run_forwards_the_cap_override(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    from taskq.workflows import run

    name = f"cap_run_door_{_suffix()}"
    compiled = _leaf_app(name, max_active_runs=2).get(name)

    with pytest.raises(ValueError, match="may only tighten"):
        await run(compiled, wf_pool, wf_schema, max_active_runs=5)

    result = await run(compiled, wf_pool, wf_schema, max_active_runs=1)
    assert result.outcome == "terminal"
    assert result.claim.created


# ── reserved root metadata ──────────────────────────────────────────────


async def test_engine_owned_root_metadata_keys_are_refused(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"cap_reserved_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=None).get(name), wf_pool, wf_schema)

    for key in sorted(RESERVED_ROOT_METADATA_KEYS):
        with pytest.raises(ValueError, match=key):
            await runner.create_flow(root_metadata_extra={key: "caller"})
    with pytest.raises(ValueError) as multi:
        await runner.create_flow(root_metadata_extra={"flow_id": "x", "workflow": "y"})
    assert "flow_id" in str(multi.value) and "workflow" in str(multi.value), (
        "the refusal must name every engine-owned key the caller supplied"
    )
    assert await _active_roots(wf_conn, wf_schema, name) == 0, (
        "a refused root metadata stamp wrote a run"
    )

    # The caller's own provenance stamps still ride the create untouched.
    claim = await runner.create_flow(
        run_key="reserved:clean", root_metadata_extra={"operator_trace": "t-1"}
    )
    root = await wf_conn.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', claim.flow_id
    )
    assert root is not None and _meta(root)["operator_trace"] == "t-1"


# ── cap semantics ───────────────────────────────────────────────────────


async def test_cap_zero_refuses_every_fresh_run_as_backpressure(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"cap_zero_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=0).get(name), wf_pool, wf_schema)

    with pytest.raises(MaxActiveRunsExceededError) as exc_info:
        await runner.create_flow()
    error = exc_info.value
    assert isinstance(error, BackpressureError)
    assert (error.workflow, error.active_runs, error.max_active_runs) == (name, 0, 0)
    assert await _active_roots(wf_conn, wf_schema, name) == 0


@pytest.mark.parametrize("nonterminal_status", ["pending", "scheduled", "running"])
async def test_active_run_count_covers_every_non_terminal_root_status(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    nonterminal_status: str,
) -> None:
    name = f"cap_status_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=1).get(name), wf_pool, wf_schema)
    first = await runner.create_flow()

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1',
        first.flow_id,
        nonterminal_status,
    )
    with pytest.raises(MaxActiveRunsExceededError) as exc_info:
        await runner.create_flow()
    assert exc_info.value.active_runs == 1, (
        f"a {nonterminal_status!r} root is a live run and must hold its slot"
    )

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = clock_timestamp() "
        "WHERE id = $1",
        first.flow_id,
    )
    admitted = await runner.create_flow()
    assert admitted.created, "a terminal root must free its slot"

    # Leave the first (now superseded) run non-terminal so the module's
    # rows↔status teardown sees live rows, not a terminal root over live nodes.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = NULL WHERE id = $1',
        first.flow_id,
        nonterminal_status,
    )


async def test_capped_retry_completes_an_interrupted_create(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A committed nodeless root (a create killed after its root insert) holds
    the slot it occupies, so the retry that completes it must be admitted —
    refusing it at the cap would strand the run key on an orphan the reaper can
    only fail, turning a recoverable crash into a lost run."""
    name = f"cap_orphan_retry_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=1).get(name), wf_pool, wf_schema)

    orphan = await insert_flow_run(
        wf_conn, runner.wsql, entry=FlowStandIn(name), run_key="orphan:retry"
    )
    assert orphan.created and await _active_roots(wf_conn, wf_schema, name) == 1

    replay = await runner.create_flow(run_key="orphan:retry")
    assert replay.flow_id == orphan.flow_id
    assert replay.created is False
    assert replay.dedup_reason == "run_key"
    assert replay.status == "running", "the retry must complete and start the orphan"
    census = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
        orphan.flow_id,
    )
    assert int(census) > 0, "the retry returned the squatted run with no node rows"
    assert await runner.drive(orphan.flow_id) == "terminal"


async def test_fifty_concurrent_producers_never_exceed_the_cap(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = f"cap_race_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=5).get(name), wf_pool, wf_schema)
    recorded = _spy_backpressure(monkeypatch)

    async def _produce(index: int) -> object:
        try:
            return await runner.create_flow(
                run_key=f"race:{index}",
                # A generous budget: this pin is about the cap, never about
                # lock latency on a loaded runner.
                max_active_runs_lock_timeout_ms=30_000.0,
            )
        except BaseException as exc:  # Why: the results list carries each racer's verdict, including unexpected failures, for the assertions below.
            return exc

    results = await asyncio.gather(*[_produce(index) for index in range(50)])

    created = [result for result in results if not isinstance(result, BaseException)]
    refused = [result for result in results if isinstance(result, BaseException)]
    assert len(created) == 5, f"the cap admitted {len(created)} runs, not 5: {refused[:3]}"
    assert len(refused) == 45
    for error in refused:
        assert isinstance(error, MaxActiveRunsExceededError), repr(error)
        assert isinstance(error, BackpressureError)
        assert error.max_active_runs == 5
    assert await _active_roots(wf_conn, wf_schema, name) == 5
    assert recorded.count((name, "max_active_runs")) == 45, (
        "cap refusals must be counted on taskq.backpressure.errors, not only raised"
    )


async def test_concurrent_same_key_producers_share_one_admitted_run(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A same-key stampede creates one run and adopts it on every retry.

    The distinct-key race proves capacity enforcement, but not the authoritative
    post-lock run-key re-check: without it, waiters would observe a full cap and
    refuse instead of adopting the winner that just committed.
    """
    name = f"cap_shared_key_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=1).get(name), wf_pool, wf_schema)

    claims = await asyncio.gather(
        *[
            runner.create_flow(
                run_key="shared:request",
                max_active_runs_lock_timeout_ms=30_000.0,
            )
            for _ in range(50)
        ]
    )

    assert len({claim.flow_id for claim in claims}) == 1
    creators = [claim for claim in claims if claim.created]
    assert len(creators) == 1
    assert creators[0].dedup_reason is None
    assert all(claim.dedup_reason == "run_key" for claim in claims if not claim.created), (
        "every concurrent retry must report adoption by its explicit run key"
    )
    assert await _active_roots(wf_conn, wf_schema, name) == 1


# ── bounded admission lock and the lock-free replay fast path ───────────


async def test_expired_admission_lock_budget_raises_typed_backpressure(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = f"cap_lock_timeout_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=2).get(name), wf_pool, wf_schema)
    recorded = _spy_backpressure(monkeypatch)

    async with _hold_admission_lock(wf_pool, wf_schema, name):
        with pytest.raises(MaxActiveRunsLockTimeoutError) as exc_info:
            await runner.create_flow(run_key="budget:loser", max_active_runs_lock_timeout_ms=100.0)
        error = exc_info.value
        assert isinstance(error, BackpressureError)
        assert (error.workflow, error.timeout_ms) == (name, 100.0)

    assert recorded == [(name, "max_active_runs_lock_timeout")]
    assert await _active_roots(wf_conn, wf_schema, name) == 0, "a lock-timeout refusal wrote a run"
    assert (await runner.create_flow(run_key="budget:winner")).created


@pytest.mark.parametrize("replay_state", ["live", "terminal"])
async def test_explicit_run_key_replay_is_lock_free_under_saturation(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    replay_state: str,
) -> None:
    name = f"cap_replay_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=1).get(name), wf_pool, wf_schema)
    original = await runner.create_flow(run_key="replay:key")
    if replay_state == "terminal":
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "
            "finished_at = clock_timestamp() "
            "WHERE id = $1 OR (metadata->>'flow_id')::uuid = $1",
            original.flow_id,
        )

    async with _hold_admission_lock(wf_pool, wf_schema, name):
        # The control: a FRESH run under the held lock cannot reach the count.
        with pytest.raises(MaxActiveRunsLockTimeoutError):
            await runner.create_flow(run_key="replay:fresh", max_active_runs_lock_timeout_ms=100.0)
        # The replay never takes the lock, so saturation and contention are
        # both irrelevant to it.
        replay = await runner.create_flow(
            run_key="replay:key", max_active_runs_lock_timeout_ms=100.0
        )

    assert replay.flow_id == original.flow_id
    assert replay.created is False
    assert replay.dedup_reason == "run_key"
    assert (replay.status == "succeeded") is (replay_state == "terminal")


async def test_capped_replay_refuses_a_different_capability_floor(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The lock-free replay path inherits the run key's immutable capability
    contract: a replay asking for another floor is refused, never silently
    handed a run whose guard does not match the request."""
    name = f"cap_replay_floor_{_suffix()}"
    runner = FlowRunner(_leaf_app(name, max_active_runs=2).get(name), wf_pool, wf_schema)
    original = await create_guarded_flow(runner, required_worker_schema=2, run_key="floor:key")
    assert original.created and original.required_worker_schema == 2

    with pytest.raises(WorkflowRunError, match="immutable capability"):
        await create_guarded_flow(runner, required_worker_schema=3, run_key="floor:key")

    replay = await create_guarded_flow(runner, required_worker_schema=2, run_key="floor:key")
    assert replay.created is False and replay.dedup_reason == "run_key"


# ── child flows ─────────────────────────────────────────────────────────


def _child_and_parent_app(child_name: str, parent_name: str, child_cap: int) -> WorkflowApp:
    app = WorkflowApp()

    async def child_body(ctx: StepContext) -> _Out:
        return _Out()

    @app.workflow(child_name, max_active_runs=child_cap)
    def child_flow() -> Promise[object]:
        return build(step(child_body, key="leaf"))

    spawned_once: list[bool] = []

    async def parent_body(ctx: StepContext) -> _Out:
        await ctx.spawn_flow(child_name, input={"v": 1}, result=_Out)
        if not spawned_once:
            # The first execution defers AFTER spawning, so the retry re-runs
            # the same spawn site with a fresh attempt cursor and the SAME
            # deterministic child run key.
            spawned_once.append(True)
            raise Snooze(timedelta(0))
        return _Out()

    @app.workflow(parent_name)
    def parent_flow() -> Promise[object]:
        return build(step(parent_body, key="spawn"))

    return app


async def test_spawn_flow_adopts_its_child_under_a_saturated_child_cap(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    child_name = f"cap_child_adopt_{_suffix()}"
    parent_name = f"cap_parent_adopt_{_suffix()}"
    app = _child_and_parent_app(child_name, parent_name, child_cap=1)
    child = app.get(child_name)
    parent = app.get(parent_name)
    runner = FlowRunner(parent, wf_pool, wf_schema)

    claim = await runner.create_flow()
    await runner.tick(claim.flow_id)  # spawns the child, then defers
    first_children = await wf_conn.fetch(
        f'SELECT id FROM "{wf_schema}".jobs WHERE idempotency_scope = $1',
        run_idempotency_scope(child_name),
    )
    assert len(first_children) == 1

    # The retry must ADOPT the active child: a fresh create would be refused
    # by the child's cap of 1, so a green terminal run here is the fast path.
    assert await runner.drive(claim.flow_id) == "terminal"
    children = await wf_conn.fetch(
        f'SELECT id FROM "{wf_schema}".jobs WHERE idempotency_scope = $1',
        run_idempotency_scope(child_name),
    )
    assert [str(row["id"]) for row in children] == [str(row["id"]) for row in first_children]
    assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "succeeded"
    assert child.max_active_runs == 1


async def test_spawn_flow_over_a_full_child_cap_defers_without_spending_retry_budget(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    child_name = f"cap_child_snooze_{_suffix()}"
    parent_name = f"cap_parent_snooze_{_suffix()}"
    app = WorkflowApp()

    async def child_body(ctx: StepContext) -> _Out:
        return _Out()

    @app.workflow(child_name, max_active_runs=1)
    def child_flow() -> Promise[object]:
        return build(step(child_body, key="leaf"))

    async def parent_body(ctx: StepContext) -> _Out:
        try:
            await ctx.spawn_flow(child_name, input={"v": 1}, result=_Out)
        except BackpressureError:
            # A full child window is backpressure, not a failure: defer
            # without spending the node's retry budget.
            raise Snooze(timedelta(minutes=5)) from None
        return _Out()

    @app.workflow(parent_name)
    def parent_flow() -> Promise[object]:
        return build(step(parent_body, key="spawn"))

    child = app.get(child_name)
    parent = app.get(parent_name)

    # Saturate the child window through the public door.
    await FlowRunner(child, wf_pool, wf_schema).create_flow(run_key="other-parent:0")
    runner = FlowRunner(parent, wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.tick(claim.flow_id)

    node = await wf_conn.fetchrow(
        f"SELECT status::text, attempt, max_attempts, error_class, scheduled_at "
        f'FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'spawn'",
        claim.flow_id,
    )
    assert node is not None
    assert node["status"] == "scheduled", dict(node)
    assert node["error_class"] is None, "backpressure must not be recorded as a failure"
    assert node["attempt"] == 0 and node["max_attempts"] == 3, (
        f"Snooze must defer with the attempt refunded (budget unspent): {dict(node)}"
    )
    children = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs WHERE idempotency_scope = $1',
        run_idempotency_scope(child_name),
    )
    assert children == 1, "the refused fresh spawn must not have created a child run"


# ── the set-based static graph create ───────────────────────────────────


class _ChainOutcome(enum.Enum):
    OK = "ok"


def _chain(name: str) -> Chain:
    async def body(ctx: StepContext, record: object) -> _ChainOutcome:
        return _ChainOutcome.OK

    return Chain(
        name=name,
        start="only",
        queue="default",
        steps={
            "only": Step(
                body=body,
                outcomes=_ChainOutcome,
                route=Route({_ChainOutcome.OK: DONE}),
            )
        },
    )


async def _head(ctx: StepContext) -> dict[str, object]:
    return {"value": 0}


async def _link(ctx: StepContext, value: dict[str, object]) -> dict[str, object]:
    return value


async def _collect(ctx: StepContext, values: list[dict[str, object]]) -> dict[str, object]:
    return {"count": len(values)}


async def _emits_nothing(ctx: StepContext) -> None:
    return None


def _wide_graph_app(name: str, nodes: int) -> WorkflowApp:
    app = WorkflowApp()
    chain = _chain(f"{name}-chain")

    @app.workflow(name)
    def flow() -> Promise[object]:
        head = step(_head, key="n00")
        previous = head
        for index in range(1, nodes):
            previous = step(_link, previous, key=f"n{index:02d}")
        left = step(_link, previous, key="left", start_to_close=timedelta(seconds=45))
        right = step(_link, previous, key="right")
        joined = gather([left, right])
        tail = step(_collect, joined, key="tail")
        sink(chain_barrier(chain_source(chain, _emits_nothing, key="source")))
        return build(tail)

    return app


async def test_static_graph_create_preserves_join_barrier_gather_and_priority(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"cap_wide_graph_{_suffix()}"
    compiled = _wide_graph_app(name, nodes=50).get(name)
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    claim = await runner.create_flow(priority=7)

    static_keys = {key for key, node in compiled.nodes.items() if not node.is_fork_spawned_join}
    rows = await wf_conn.fetch(
        f"SELECT step_key, deps_pending, priority, start_to_close, metadata "
        f"FROM \"{wf_schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key <> '__flow__'",
        claim.flow_id,
    )
    by_key = {str(row["step_key"]): row for row in rows}
    assert set(by_key) == static_keys, (
        f"the set-based insert wrote {sorted(set(by_key) ^ static_keys)} wrong rows"
    )

    expected_edges: set[tuple[str, str]] = set()
    for key in static_keys:
        static_parents = [
            parent for parent in dict.fromkeys(compiled.nodes[key].parents) if parent in static_keys
        ]
        for parent in static_parents:
            expected_edges.add((key, parent))
        reserved = 1 if compiled.nodes[key].kind == "chain_barrier" else 0
        assert int(by_key[key]["deps_pending"]) == len(static_parents) + reserved, (
            f"{key} carried the wrong dependency count: {dict(by_key[key])}"
        )

    edges = await wf_conn.fetch(
        f"SELECT child.step_key AS child_key, parent.step_key AS parent_key "
        f'FROM "{wf_schema}".wf_edge e '
        f'JOIN "{wf_schema}".jobs child ON child.id = e.child_id '
        f'JOIN "{wf_schema}".jobs parent ON parent.id = e.parent_id '
        "WHERE e.flow_id = $1",
        claim.flow_id,
    )
    written = {(str(row["child_key"]), str(row["parent_key"])) for row in edges}
    assert written == expected_edges, (
        f"the batched edge ledger drifted: missing {expected_edges - written}, "
        f"unexpected {written - expected_edges}"
    )

    # The join-wait stamp every joined row (and only a joined row) carries.
    for key in static_keys:
        reason = _meta(by_key[key]).get("blocking_reason")
        if any(parent in static_keys for parent in compiled.nodes[key].parents):
            assert reason == "join", f"{key} lost its join-wait marker: {dict(by_key[key])}"

    gather_key = next(key for key, node in compiled.nodes.items() if node.kind == "gather")
    gather_row = by_key[gather_key]
    assert int(gather_row["deps_pending"]) == 2
    assert _meta(gather_row).get("wf_node_kind") == "gather"

    barrier_key = next(key for key, node in compiled.nodes.items() if node.kind == "chain_barrier")
    barrier_meta = _meta(by_key[barrier_key])
    assert int(by_key[barrier_key]["deps_pending"]) == 1
    assert barrier_meta["blocking_reason"] == BLOCKING_REASON_CHAIN_BARRIER
    assert barrier_meta[WF_BARRIER_SOURCE_KEY] == "source"
    assert barrier_meta[WF_BARRIER_STEPS_KEY] == ["only"]

    source_meta = _meta(by_key["source"])
    assert source_meta.get("wf_source_logical_attempt") == 1

    # The per-call priority override reaches every static row, and the deadline
    # declaration rides the row it was declared on.
    assert {int(row["priority"]) for row in rows} == {7}
    assert by_key["left"]["start_to_close"] == timedelta(seconds=45)

    root = await wf_conn.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', claim.flow_id
    )
    assert root is not None and _meta(root).get("wf_priority") == 7


def _fork_spawned_join_app(name: str) -> WorkflowApp:
    app = WorkflowApp()

    async def seeds(ctx: StepContext) -> list[int]:
        return [1, 2]

    async def expand(ctx: StepContext, item: int) -> int:
        return item * 2

    async def after_lookup(ctx: StepContext) -> int:
        return 1

    async def assemble(ctx: StepContext, lookup: int, items: list[int]) -> dict[str, object]:
        return {"lookup": lookup, "items": items}

    @app.workflow(name)
    def flow() -> Promise[object]:
        lookup = step(after_lookup, key="lookup")
        items = map_source(step(seeds, key="fan_source"), expand)
        return build(step(assemble, lookup, items, key="assemble"))

    return app


async def test_static_consumer_of_a_fork_join_is_reserved_and_not_claimable(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    name = f"cap_fork_consumer_{_suffix()}"
    compiled = _fork_spawned_join_app(name).get(name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()

    consumer = await wf_conn.fetchrow(
        f'SELECT id, status::text, deps_pending, metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'assemble'",
        claim.flow_id,
    )
    assert consumer is not None
    assert int(consumer["deps_pending"]) == 2  # one static parent + the reserved fork join
    assert _meta(consumer).get("reserved_parents") == ["fan_source.join"]
    assert _meta(consumer).get("blocking_reason") == "join"

    claimable = await wf_conn.fetch(
        render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, wf_schema), claim.flow_id
    )
    claimable_keys = {str(row["step_key"]) for row in claimable}
    assert "assemble" not in claimable_keys, (
        "the reserved consumer was dispatchable before its fork wrote the edge"
    )
    assert "lookup" in claimable_keys, "the control node should be claimable at create"


async def test_static_graph_create_issues_a_constant_number_of_graph_writes(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    pool = StatementRecordingPool(wf_pool)

    for nodes in (3, 50):
        name = f"cap_width_{nodes}_{_suffix()}"
        compiled = _wide_graph_app(name, nodes=nodes).get(name)
        pool.scoped_statements.clear()
        claim = await FlowRunner(compiled, cast("asyncpg.Pool", pool), wf_schema).create_flow()
        assert claim.created
        statements = [sql for _, sql in pool.scoped_statements]

        # Exactly two jobs writes regardless of width: the root claim and ONE
        # set-based node insert. The retired shape issued one insert per node,
        # so this count is the cliff the admission lock no longer spans.
        jobs_inserts = [sql for sql in statements if "INSERT INTO" in sql and ".jobs" in sql]
        assert len(jobs_inserts) == 2, (
            f"the {nodes}-node create issued {len(jobs_inserts)} jobs inserts, not "
            "the root claim plus one batched node insert"
        )
        assert len([sql for sql in jobs_inserts if "unnest" in sql]) == 1, (
            f"the {nodes}-node create's static rows were not written by one set-based insert"
        )
        # The per-edge counter updates and per-edge inserts are gone.
        assert not [sql for sql in statements if "deps_pending = deps_pending + 1" in sql], (
            f"the {nodes}-node create still runs a per-edge dependency update"
        )
        edge_inserts = [sql for sql in statements if ".wf_edge" in sql]
        assert len(edge_inserts) == 1, (
            f"the {nodes}-node create issued {len(edge_inserts)} edge inserts, not one"
        )
        assert "unnest" in edge_inserts[0], (
            "the edge ledger was written row-by-row instead of in one set-based insert"
        )
