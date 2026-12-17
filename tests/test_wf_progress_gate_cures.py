"""The progress-gate fix pins — the progress gates + the typed deaths +
the failure-class routing rule.

The contracts, each pinned per class:

* the VALIDATED DICT: the schema gate's answer IS the record —
  ``{"page": "42"}`` against a
  declared ``page: int`` lands the VALIDATED model's own dump
  (``model_dump(mode="json")``) in the state row and the
  stream ring, never the raw string.
* the VALIDATING DOOR: ``ProgressEmitter.submit`` is PRIVATE
  (``_submit`` —
  the public op is :meth:`emit`/``ctx.progress`` and it validates); a
  ``pct=999`` never reaches the buffer, and the CHECK is REAL
  (``wf_node_progress_pct_domain``, 01.00.32_01).
* the AUTO-CLASS RECEIPT: ``project_auto_event``'s
  counters row rides every projection — the appended==retained+dropped
  discipline is not user-class-only.
* the FAILURE-CLASS ROUTING RULE: ``ProgressRefusedError``
  (a DETERMINISTIC authoring bug) takes the NAMED terminal (the ladder
  unburned), infra faults reclaim, transient failures ladder — never a
  deterministic bug burning the
  retry budget.
* the TWO UNTYPED DEATHS: the divergent-page resume died as the raw
  ``UniqueViolationError`` (laddered to death, never named) — now
  :class:`PageDivergedError` (the remedy rides the message); record
  #32768 died as the raw DataError mid-tx (the valid page-mates rolled
  back with it) — now :class:`MapIndexExhaustedError` (the poison
  record kills ITSELF loudly, never its mates — the mates COMMIT).
"""

from __future__ import annotations

import json
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE
from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step
from taskq.workflows._progress import (
    PROGRESS_RING_BOUND,
    STREAM_CHANNEL,
    ProgressEmitter,
    ProgressRefusedError,
)
from taskq.workflows._types import EmitChild
from taskq.workflows.api._attempt import AttemptClaim
from tests._wf_fixtures import RedLog, seed_flow, seed_join

pytestmark = pytest.mark.integration


class Page(BaseModel):
    page: int


class Ingest(BaseModel):
    doc_id: str


# ── the validated dump is the record ────────────────────────────────────


async def test_the_validated_dump_lands_not_the_pre_validation_dict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    progress_redlog: RedLog,
) -> None:
    """The lax-pydantic hole, pinned shut: a body emits ``{"page": "42"}``
    (a STRING) against the declared ``page: int`` — pydantic's lax
    validation coerces, and the VALIDATED dump (page == 42, the int) is
    what lands in the STATE row and the STREAM payload. RED (the
    the raw-dict shape): the raw dict was stored and the string landed where
    the int is declared — the schema was decoration, the storage lied."""
    app = WorkflowApp()

    async def lax_body(ctx: StepContext, params: Ingest) -> dict[str, object]:
        # The string is the rejected shape: lax pydantic coerces it —
        # the record must carry the coercion, never the input.
        await ctx.progress(50, "the lax page", {"page": "42"})
        return {"ok": True}

    @app.workflow("progress_validated_dump")
    def progress_validated_dump() -> Promise[object]:
        return build(step(lax_body, Ingest(doc_id="d1"), key="lax", progress_schema=Page))

    runner = FlowRunner(app.get("progress_validated_dump"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)

    node = await wf_conn.fetchval(
        f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'lax'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    state = await wf_conn.fetchrow(
        f"""SELECT data, pct FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = 'progress'""",
        node,
    )
    assert state is not None, "the emission never landed"
    data = state["data"]
    doc = json.loads(data) if isinstance(data, str) else data
    progress_redlog.red(
        "t21-validated-dump",
        "the PRE-VALIDATION dict stored (the lax gate's answer thrown "
        "away): the string landed where the int is declared",
        {"stored": doc},
    )
    assert doc == {"page": 42} and not isinstance(doc.get("page"), str), (
        f"THE PRE-VALIDATION DICT LANDED: the state row carries {doc!r} — "
        "the declared schema's coercion must BE the record (the validated "
        "dump, never the raw input)"
    )
    # The stream ring's payload is the same validated dump.
    stream_payload = await wf_conn.fetchval(
        f"""SELECT payload FROM "{wf_schema}".wf_node_stream
            WHERE node_id = $1 AND class = 'user' ORDER BY seq DESC LIMIT 1""",
        node,
    )
    sdoc = json.loads(stream_payload) if isinstance(stream_payload, str) else stream_payload
    assert sdoc["data"] == {"page": 42}, (
        f"the stream ring carried {sdoc.get('data')!r} — the validated "
        "dump is the record in BOTH channels"
    )


# ── the doors: the buffer private, the public op validating, the check ──


def test_the_buffer_door_is_private_the_public_op_validates() -> None:
    """The structural pin: ``ProgressEmitter.submit`` no longer exists as
    a public unvalidated door — the buffer write is ``_submit`` (private
    by law) and the PUBLIC op (:meth:`emit`) validates. The rejected
    hole: a public ``submit`` that validated nothing admitted
    ``pct=999`` to the buffer (and it persisted — the storage CHECK was
    a comment's lie)."""
    assert not hasattr(ProgressEmitter, "submit"), (
        "ProgressEmitter.submit is public again — the unvalidated buffer "
        "door (the pct=999 hole) is re-opened: the buffer write is "
        "_submit, the public op is emit and it validates"
    )
    assert hasattr(ProgressEmitter, "_submit")
    assert hasattr(ProgressEmitter, "emit")


async def test_the_public_op_refuses_pct_out_of_domain(wf_pool: Any, wf_sql: Any) -> None:
    """The public op's own gate: ``pct=999`` (and ``-1``) is the typed
    refusal before the buffer — the emission the gate never saw must
    never reach the record."""
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=JobId(new_uuid()), node_id=JobId(new_uuid()))
    for bad in (999, -1, True, 50.5):
        with pytest.raises(ProgressRefusedError):
            await emitter.emit(bad, None, None)  # pyright: ignore[reportArgumentType]
    assert emitter._pending is None, "a refused emission reached the buffer"


async def test_the_pct_domain_check_is_real(wf_conn: asyncpg.Connection, wf_schema: str) -> None:
    """The migration's promise shipped (01.00.28's comment claimed the
    column was the storage-domain twin of the 0..100 bound; smallint's
    domain is ±32767): the CHECK constraint ``wf_node_progress_pct_domain``
    refuses a raw out-of-domain pct at the STORAGE domain — the
    bypassing writer (a future writer bug, a manual INSERT) is refused
    by the row's own table, never by review."""
    from tests._wf_fixtures import seed_running_node

    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    with pytest.raises(asyncpg.CheckViolationError):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_node_progress '
            "(node_id, channel, pct) VALUES ($1, 'progress', 999)",
            node,
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_node_progress '
            "(node_id, channel, pct) VALUES ($1, 'progress', -1)",
            node,
        )
    # The legal domain passes (the bounds inclusive; NULL carries).
    for pct in (0, 100, None):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_node_progress '
            "(node_id, channel, pct, updated_at) VALUES ($1, $3, $2, clock_timestamp())",
            node,
            pct,
            f"probe-{pct}",
        )


# ── the auto-class drop count is on the record ──────────────────────────


async def test_the_auto_class_drop_count_is_on_the_record(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    wf_pool: Any,
    progress_redlog: RedLog,
) -> None:
    """The discarded receipt, pinned shut: the auto projection's appends
    past the ring bound are COUNTED on the node's STREAM-channel counters
    row (occurrences == the projections, dropped == the trims — the
    honest appended == retained + dropped pair, both classes). RED (the
    the discard shape): the drop count was discarded — the auto class had no
    receipt."""
    from tests._wf_fixtures import seed_running_node

    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    projections = PROGRESS_RING_BOUND + 6  # 6 trims past the bound
    for i in range(projections):
        from taskq.workflows._progress import project_auto_event

        await project_auto_event(
            wf_pool,
            wf_sql,
            flow_id=flow,
            node_id=node,
            kind="wf.node.started",
            payload={"n": i},
        )
    counters = await wf_conn.fetchrow(
        f"""SELECT occurrences, dropped FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = '{STREAM_CHANNEL}'""",
        node,
    )
    progress_redlog.red(
        "t21-auto-class-drop-count",
        "the auto projection discarding the append's drop count — the "
        "honest emitted-vs-delivered pair was user-class-only",
        {
            "occurrences": counters["occurrences"] if counters else None,
            "dropped": counters["dropped"] if counters else None,
        },
    )
    assert counters is not None, "the auto class has NO counters row (the receipt discarded)"
    assert int(counters["occurrences"]) == projections
    assert int(counters["dropped"]) == projections - PROGRESS_RING_BOUND, (
        f"the auto class's drop count is not on the record: "
        f"{counters['dropped']} — the honest pair broken for the engine's "
        "own class"
    )


# ── the failure-class routing rule (pinned per class) ───────────────────


async def _routed_node(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
    flow_id: JobId,
    *,
    step_key: str = "routed",
) -> tuple[FlowRunner, dict[str, Any], AttemptClaim]:
    """A claimed node row + the runner, for the ladder's own call shape
    (the real owner record is returned beside them so later ladder calls
    can never lose that claim's identity)."""
    from tests._wf_fixtures import claim_view, seed_running_node

    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key=step_key)
    worker, attempt, _epoch = await claim_view(wf_conn, wf_schema, node_id)
    from taskq.workflows.ledger import claim_step_ledger

    async with wf_pool.acquire() as conn:
        ledger = await claim_step_ledger(
            conn,
            wf_sql,
            flow_id=flow_id,
            job_id=node_id,
            step_key=step_key,
            map_index=None,
            attempt=attempt,
            claim_epoch=int(_epoch),
        )
    runner = FlowRunner.__new__(FlowRunner)
    runner.pool = wf_pool  # type: ignore[attr-defined]  # Why: the pin drives the ladder's own route (the mixin's host fields), not the driver loop.
    runner.wsql = wf_sql  # type: ignore[attr-defined]  # Why: the direct-drive shape installs the runner's own dependency fields on a __new__-built host — the control's subject is the door, not the host graph.
    runner.schema = wf_schema  # type: ignore[attr-defined]  # Why: the direct-drive shape installs the runner's own dependency fields on a __new__-built host — the control's subject is the door, not the host graph.
    runner._worker_id = worker  # type: ignore[attr-defined]  # Why: the direct-drive shape installs the runner's own dependency fields on a __new__-built host — the control's subject is the door, not the host graph.
    runner.compiled = type("C", (), {"capture": "none", "name": "routing-pin", "nodes": {}})()  # type: ignore[attr-defined]  # Why: the direct-drive shape installs the runner's own dependency fields on a __new__-built host — the control's subject is the door, not the host graph.
    # The ladder route's host fields: the unbounded run pays no §4.1 event
    # tax and never drains.
    runner._emit_capacity = False  # type: ignore[attr-defined]  # Why: the direct-drive shape installs the runner's own dependency fields on a __new__-built host — the control's subject is the door, not the host graph.
    runner._acquire_timeout = 5.0  # type: ignore[attr-defined]  # Why: the ladder host's finite checkout bound.
    row = {"id": str(node_id), "step_key": step_key, "map_index": None}
    ownership = AttemptClaim(
        job_id=node_id,
        flow_id=flow_id,
        step_key=step_key,
        worker_id=worker,
        attempt=attempt,
        claim_epoch=_epoch,
        ledger_id=ledger.ledger_id,
        ledger_claimed_at=ledger.claimed_at,
        map_index=None,
    )
    return runner, row, ownership


async def _terminal_shape(
    wf_conn: asyncpg.Connection, wf_schema: str, flow_id: JobId, step_key: str
) -> tuple[str, str | None, int, int]:
    """(node status, error_class, attempt, ledger failed rows)."""
    rec = await wf_conn.fetchrow(
        f"""SELECT status::text, error_class, attempt FROM "{wf_schema}".jobs
            WHERE step_key = $1 AND (metadata->>'flow_id')::uuid = $2::uuid""",
        step_key,
        flow_id,
    )
    assert rec is not None
    failed_rows = await wf_conn.fetchval(
        f"""SELECT count(*) FROM "{wf_schema}".wf_step_ledger
            WHERE flow_id = $1::uuid AND step_key = $2 AND status = 'failed'""",
        flow_id,
        step_key,
    )
    return rec["status"], rec["error_class"], int(rec["attempt"]), int(failed_rows or 0)


class _FakeNode:
    max_attempts = 3
    retry_kind = "transient"


async def test_routing_progress_refused_is_the_named_terminal_not_a_flake(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
    progress_redlog: RedLog,
) -> None:
    """The routing rule, deterministic leg (pinned per class): a
    ``ProgressRefusedError`` — a DETERMINISTIC authoring bug — finalizes
    the node on the first attempt with the named class; the ladder is
    unburned (no re-pends, one ledger failed row). RED (the burn shape:
    tree): the deterministic death laddered as transient — three
    identical failures pretending to be a flake, the retry budget spent
    on a bug no retry can fix."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)

    exc = ProgressRefusedError("pct must be int 0..100, got 999")
    await runner._ladder_or_fail(
        flow_id,
        row,
        1,
        _FakeNode(),
        exc,
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]  # Why: the routing pin drives the ladder's own method — the runner's real record is the subject.

    status, error_class, attempt, failed_rows = await _terminal_shape(
        wf_conn, wf_schema, flow_id, row["step_key"]
    )
    progress_redlog.red(
        "t21-routing-deterministic",
        "the DETERMINISTIC authoring failure laddered as transient (the "
        "retry budget burned on a bug no retry fixes)",
        {
            "status": status,
            "error_class": error_class,
            "attempt": attempt,
            "ledger_failed_rows": failed_rows,
        },
    )
    assert (status, error_class) == ("failed", "ProgressRefusedError"), (
        f"the deterministic death did not terminalize named: {status}/{error_class}"
    )
    assert attempt == 1, "the ladder BURNED on a deterministic authoring bug (re-pends ran)"
    assert failed_rows == 1, "the deterministic death wrote more than its one ledger row"


async def test_routing_page_diverged_is_the_named_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
) -> None:
    """The routing rule, PageDivergedError leg: the divergent page (the
    cursor vs the row history) is a DETERMINISTIC death — the named
    terminal on the first attempt, the ladder unburned. The raw
    UniqueViolationError must never escape to ladder, re-collide, and burn."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)

    from taskq.workflows._emit import PageDivergedError

    exc = PageDivergedError(JobId(row["id"]), JobId(row["id"]), "the scenario")
    await runner._ladder_or_fail(
        flow_id,
        row,
        1,
        _FakeNode(),
        exc,
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]

    status, error_class, attempt, failed_rows = await _terminal_shape(
        wf_conn, wf_schema, flow_id, row["step_key"]
    )
    assert (status, error_class) == ("failed", "PageDivergedError")
    assert attempt == 1, "the divergent page laddered (the re-collide burn)"
    assert failed_rows == 1


async def test_routing_map_index_exhausted_is_the_named_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
) -> None:
    """The routing rule, MapIndexExhaustedError leg: the smallint ceiling
    is a DETERMINISTIC death — the named terminal, the ladder unburned
    (re-running cannot grow a record's identity past the column)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)

    from taskq.workflows._emit import MapIndexExhaustedError

    exc = MapIndexExhaustedError("record #32768 is past the ceiling")
    await runner._ladder_or_fail(
        flow_id,
        row,
        1,
        _FakeNode(),
        exc,
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]

    status, error_class, attempt, failed_rows = await _terminal_shape(
        wf_conn, wf_schema, flow_id, row["step_key"]
    )
    assert (status, error_class) == ("failed", "MapIndexExhaustedError")
    assert attempt == 1
    assert failed_rows == 1


async def test_routing_transient_body_failure_still_ladders(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
) -> None:
    """The routing rule, transient leg: an ordinary body failure still
    rides the ladder (the re-pend, no terminal) — the rule's fix must
    not eat the retry curve it exists to protect."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)

    await runner._ladder_or_fail(
        flow_id,
        row,
        1,
        _FakeNode(),
        RuntimeError("boom"),
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]

    status, error_class, _attempt, failed_rows = await _terminal_shape(
        wf_conn, wf_schema, flow_id, row["step_key"]
    )
    assert status == "scheduled", "the transient failure did not re-pend (the ladder eaten)"
    assert error_class is None, "a laddered attempt emitted a terminal (P3 rule 7)"
    assert failed_rows == 1, "the attempt's own ledger row is the only failure record"


@pytest.mark.parametrize("peer_cancelled", [False, True], ids=["operator", "peer_failure"])
async def test_cancel_fenced_ladder_projects_the_committed_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
    peer_cancelled: bool,
) -> None:
    """The ladder's cancel-fenced arm projects the class its terminal
    actually committed for both operator and peer-failure cancellation."""
    from taskq.workflows.api._runner_defer import WORKFLOW_CANCELLED_CLASS

    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)
    cancel_metadata = (
        {
            "cancel_phase": "cooperative",
            "peer_cancel": {"by": "peer_failure", "cascade_from": str(new_uuid())},
        }
        if peer_cancelled
        else {}
    )
    changed = await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET cancel_phase = 1, metadata = metadata || $2::jsonb WHERE id = $1",
        claim.job_id,
        json.dumps(cancel_metadata),
    )
    assert changed == "UPDATE 1"
    await runner._ladder_or_fail(
        flow_id,
        row,
        claim.attempt,
        _FakeNode(),
        RuntimeError("body failed after the cancel carrier landed"),
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage]

    expected_class = CANCEL_ORIGIN_PEER_FAILURE if peer_cancelled else WORKFLOW_CANCELLED_CLASS
    status, error_class, _attempt, failed_rows = await _terminal_shape(
        wf_conn, wf_schema, flow_id, row["step_key"]
    )
    assert (status, error_class, failed_rows) == ("cancelled", expected_class, 0)
    projected = await wf_conn.fetchrow(
        f'SELECT payload FROM "{wf_schema}".wf_node_stream '
        "WHERE node_id = $1 AND kind = 'wf.node.terminal'",
        claim.job_id,
    )
    assert projected is not None
    payload = projected["payload"]
    payload = json.loads(payload) if isinstance(payload, str) else payload
    assert payload["outcome"] == "cancelled"
    assert payload["step_key"] == claim.step_key
    assert payload["error_class"] == expected_class


async def test_cancel_fenced_ladder_captures_class_before_a_direct_re_pend(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cancel-fenced projection must capture its class in the terminal
    transaction. A directly staged re-pend of the cancelled row lands before
    projection; a post-commit re-read would then observe the fresh episode's
    NULL class and publish the wrong origin. Generic retry no longer writes this
    graph-node shape, so the interleaving is staged explicitly.
    """
    import taskq.workflows.api._runner_ladder as ladder_mod

    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET cancel_phase = 1, metadata = metadata || $2::jsonb WHERE id = $1",
        claim.job_id,
        json.dumps(
            {
                "cancel_phase": "cooperative",
                "peer_cancel": {"by": "peer_failure", "cascade_from": str(new_uuid())},
            }
        ),
    )
    repended = False

    async def re_pend_once() -> None:
        nonlocal repended
        if not repended:
            repended = True
            # Stage a re-pended cancelled row: pending, with the prior episode's
            # terminal fields and cancel marks cleared.
            changed = await wf_conn.execute(
                f'UPDATE "{wf_schema}".jobs SET status = $$pending$$, cancel_phase = 0, '
                "cancel_requested_at = NULL, error_class = NULL, "
                "error_message = NULL, error_traceback = NULL, finished_at = NULL, "
                "metadata = metadata - 'cancel_phase' - 'peer_cancel' WHERE id = $1",
                claim.job_id,
            )
            assert changed == "UPDATE 1"

    # Both implementations experience the same staged re-pend before projection:
    # the old post-commit read is the first seam; the fixed captured-class path
    # reaches the projection seam instead.
    real_read = ladder_mod.wf_conn_fetchval

    async def re_pend_then_read(*args: Any, **kwargs: Any) -> Any:
        if "SELECT error_class FROM" in str(args[2]):
            await re_pend_once()
        return await real_read(*args, **kwargs)

    real_project = runner._project_auto  # pyright: ignore[reportPrivateUsage]  # Why: the race is placed immediately before the observable projection.

    async def re_pend_then_project(*args: Any, **kwargs: Any) -> Any:
        await re_pend_once()
        return await real_project(*args, **kwargs)

    monkeypatch.setattr(ladder_mod, "wf_conn_fetchval", re_pend_then_read)
    monkeypatch.setattr(runner, "_project_auto", re_pend_then_project)
    outcome = await runner._ladder_or_fail(
        flow_id,
        row,
        claim.attempt,
        _FakeNode(),
        RuntimeError("body failed after the peer cancel landed"),
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage]

    assert outcome == "cancelled"
    assert repended, "the proving interleaving never ran the direct re-pend"
    projected = await wf_conn.fetchval(
        f'SELECT payload FROM "{wf_schema}".wf_node_stream '
        "WHERE node_id = $1 AND kind = 'wf.node.terminal'",
        claim.job_id,
    )
    assert projected is not None
    payload = json.loads(projected) if isinstance(projected, str) else projected
    assert payload["outcome"] == "cancelled"
    assert payload["error_class"] == CANCEL_ORIGIN_PEER_FAILURE


@pytest.mark.parametrize("success_route", ["result", "skip"], ids=["result", "skip"])
async def test_peer_cancelled_success_routes_project_the_committed_origin(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
    success_route: str,
) -> None:
    """A peer-cancelled body that returns success (or a skip) commits a
    cancelled terminal; every success-door projection carries the same peer
    origin as the job and ledger instead of dropping the class."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    runner, row, claim = await _routed_node(wf_conn, wf_schema, wf_pool, wf_sql, flow_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET cancel_phase = 1, metadata = metadata || $2::jsonb WHERE id = $1",
        claim.job_id,
        json.dumps(
            {
                "cancel_phase": "cooperative",
                "peer_cancel": {"by": "peer_failure", "cascade_from": str(new_uuid())},
            }
        ),
    )

    collect_join = None
    if success_route == "skip":
        collect_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="collect", deps=1)
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge '
            "(child_id, parent_id, flow_id, failure_policy) "
            "VALUES ($1, $2, $3, 'collect')",
            collect_join,
            claim.job_id,
            flow_id,
        )

    if success_route == "result":
        final = await runner._finalize_success(  # pyright: ignore[reportPrivateUsage]  # Why: the ordinary body's success projection is the boundary under test.
            flow_id,
            row,
            claim.attempt,
            None,
            {"late": True},
            run_priority=None,
            claim_epoch=claim.claim_epoch,
            ledger_id=claim.ledger_id,
            ledger_claimed_at=claim.ledger_claimed_at,
        )
    else:
        final = await runner._finalize_skipped(  # pyright: ignore[reportPrivateUsage]  # Why: the early-exit skip's converted terminal projection is the boundary under test.
            flow_id,
            row,
            None,
            attempt=claim.attempt,
            claim_epoch=claim.claim_epoch,
            ledger_id=claim.ledger_id,
            ledger_claimed_at=claim.ledger_claimed_at,
        )

    assert final.applied is True and final.outcome == "cancelled"
    _status, error_class, _attempt, _failed_rows = await _terminal_shape(
        wf_conn, wf_schema, flow_id, row["step_key"]
    )
    assert error_class == CANCEL_ORIGIN_PEER_FAILURE
    projected = await wf_conn.fetchrow(
        f'SELECT payload FROM "{wf_schema}".wf_node_stream '
        "WHERE node_id = $1 AND kind = 'wf.node.terminal'",
        claim.job_id,
    )
    assert projected is not None
    payload = projected["payload"]
    payload = json.loads(payload) if isinstance(payload, str) else payload
    assert payload["outcome"] == "cancelled"
    assert payload["error_class"] == CANCEL_ORIGIN_PEER_FAILURE
    if collect_join is not None:
        join_metadata = await wf_conn.fetchval(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', collect_join
        )
        join_metadata = (
            json.loads(join_metadata) if isinstance(join_metadata, str) else join_metadata
        )
        assert not join_metadata.get("failures"), (
            "a cancelled skip published a Skipped fan-in item before its outcome was arbitrated"
        )


# ── the typed deaths: the poison record kills itself, never its mates ───


async def test_map_index_poison_record_its_mates_commit(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
    redlog: RedLog,
) -> None:
    """The batch semantics on the widened identity: a page carrying a
    poison record (map_index past the schema-resolved bigint ceiling) emits
    the VALID page-mates — their tx COMMITS, the valid work survives on the
    record — then raises :class:`MapIndexExhaustedError` NAMING the
    offender. RED (the raw-escape shape): the raw DataError escaped
    MID-TX and the whole page rolled back — the valid mates died with
    the poison record (the accidental untyped ceiling)."""
    from taskq.constants import BIGINT_MAX
    from taskq.workflows._emit import MapIndexExhaustedError, emit_batch
    from tests._wf_fixtures import claim_view, seed_running_node

    flow = await seed_flow(wf_conn, wf_schema)
    source = await seed_running_node(wf_conn, wf_schema, flow)
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, source)

    children = [
        EmitChild(
            step_key="screen",
            actor="wf",
            queue="default",
            payload={"application": {"app_id": i}},
            trace_id=f"app-{i}",
            map_index=map_index,
        )
        for i, map_index in enumerate((0, 1, BIGINT_MAX + 1))
    ]
    with pytest.raises(MapIndexExhaustedError, match=str(BIGINT_MAX + 1)):
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow,
            source_id=source,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=children,
            cursor={"page": 0},
        )
        # the valid records are on the record.
    mates = await wf_conn.fetch(
        f"""SELECT map_index FROM "{wf_schema}".jobs
            WHERE parent_id = $1 AND step_key = 'screen' ORDER BY map_index""",
        source,
    )
    redlog.red(
        "t20-poison-record-mates",
        "the identity ceiling as the raw DataError MID-TX: the whole page "
        "rolled back — the valid page-mates died with the poison record",
        {"committed_mates": [r["map_index"] for r in mates]},
    )
    assert [r["map_index"] for r in mates] == [0, 1], (
        f"the valid page-mates did not survive the poison record: "
        f"{[r['map_index'] for r in mates]} — a poison record killed its "
        "mates (the batch semantics broken)"
    )
    # The cursor checkpoint committed with the mates (the atomic page).
    cursor_raw = await wf_conn.fetchval(
        f"""SELECT metadata->'emit_cursor' FROM "{wf_schema}".jobs WHERE id = $1""",
        source,
    )
    doc = json.loads(cursor_raw) if isinstance(cursor_raw, str) else cursor_raw
    assert doc == {"page": 0}, "the mates' page did not checkpoint"


async def test_map_index_all_poison_page_refused_before_work(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
) -> None:
    """An ALL-poison page is refused before any work — nothing written,
    the ceiling named, no tx opened."""
    from taskq.constants import BIGINT_MAX
    from taskq.workflows._emit import MapIndexExhaustedError, emit_batch
    from tests._wf_fixtures import claim_view, seed_running_node

    flow = await seed_flow(wf_conn, wf_schema)
    source = await seed_running_node(wf_conn, wf_schema, flow)
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, source)

    children = [
        EmitChild(
            step_key="screen",
            actor="wf",
            queue="default",
            payload={"application": {"app_id": i}},
            trace_id=f"app-{i}",
            map_index=BIGINT_MAX + 1 + i,
        )
        for i in range(2)
    ]
    with pytest.raises(MapIndexExhaustedError, match="nothing was written"):
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow,
            source_id=source,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=children,
            cursor={"page": 0},
        )
    rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source
    )
    assert int(rows or 0) == 0, "an all-poison page wrote rows"


async def test_ladder_and_reclaim_redact_raw_pydantic_validation_error_input(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: Any,
    wf_sql: Any,
) -> None:
    """Durable workflow error writes in ``_ladder_or_fail`` (retry repend and
    terminal failure) and ``_reclaim_step`` must route through ``safe_str`` so
    a raw ``pydantic.ValidationError`` never persists rejected input values."""
    from pydantic import BaseModel, ValidationError

    class _StepInput(BaseModel):
        count: int

    canary = "SECRET_LADDER_INPUT_CANARY_7744"
    with pytest.raises(ValidationError) as exc_info:
        _StepInput.model_validate({"count": canary})
    raw_validation_error = exc_info.value
    assert canary in str(raw_validation_error), "precondition: raw ValidationError carries canary"

    # 1. Transient repend write in _ladder_or_fail.
    repend_flow = await seed_flow(wf_conn, wf_schema)
    repend_runner, repend_row, repend_claim = await _routed_node(
        wf_conn, wf_schema, wf_pool, wf_sql, repend_flow
    )
    outcome = await repend_runner._ladder_or_fail(
        repend_flow,
        repend_row,
        repend_claim.attempt,
        _FakeNode(),
        raw_validation_error,
        claim_epoch=repend_claim.claim_epoch,
        ledger_id=repend_claim.ledger_id,
        ledger_claimed_at=repend_claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]
    assert outcome == "retried"
    repend_job_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs WHERE id = $1', repend_claim.job_id
    )
    repend_ledger_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        repend_claim.ledger_id,
    )
    assert repend_ledger_msg is not None
    assert canary not in repend_ledger_msg
    assert "input_value" not in repend_ledger_msg
    assert "count" in repend_ledger_msg
    if repend_job_msg is not None:
        assert canary not in repend_job_msg

    # 2. Terminal exhaustion write in _ladder_or_fail.
    class _SingleAttemptNode:
        max_attempts = 1
        retry_kind = "non_retryable"

    term_flow = await seed_flow(wf_conn, wf_schema)
    term_runner, term_row, term_claim = await _routed_node(
        wf_conn, wf_schema, wf_pool, wf_sql, term_flow
    )
    term_row_single = {**term_row, "max_attempts": 1, "retry_kind": "non_retryable"}
    term_outcome = await term_runner._ladder_or_fail(
        term_flow,
        term_row_single,
        term_claim.attempt,
        _SingleAttemptNode(),
        raw_validation_error,
        claim_epoch=term_claim.claim_epoch,
        ledger_id=term_claim.ledger_id,
        ledger_claimed_at=term_claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]
    assert term_outcome == "failed"
    term_job_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs WHERE id = $1', term_claim.job_id
    )
    term_ledger_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        term_claim.ledger_id,
    )
    for msg in (term_job_msg, term_ledger_msg):
        assert msg is not None
        assert canary not in msg
        assert "input_value" not in msg
        assert "count" in msg

    # 3. Machinery reclaim write in _reclaim_step.
    reclaim_flow = await seed_flow(wf_conn, wf_schema)
    reclaim_runner, reclaim_row, reclaim_claim = await _routed_node(
        wf_conn, wf_schema, wf_pool, wf_sql, reclaim_flow
    )
    await reclaim_runner._reclaim_step(
        reclaim_flow,
        reclaim_row,
        reclaim_claim.attempt,
        raw_validation_error,
        claim_epoch=reclaim_claim.claim_epoch,
        ledger_id=reclaim_claim.ledger_id,
        ledger_claimed_at=reclaim_claim.ledger_claimed_at,
    )  # pyright: ignore[reportPrivateUsage,reportUnknownArgumentType]
    reclaim_job_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs WHERE id = $1', reclaim_claim.job_id
    )
    reclaim_ledger_msg = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        reclaim_claim.ledger_id,
    )
    assert reclaim_ledger_msg is not None
    assert canary not in reclaim_ledger_msg
    assert "input_value" not in reclaim_ledger_msg
    assert "count" in reclaim_ledger_msg
    if reclaim_job_msg is not None:
        assert canary not in reclaim_job_msg
