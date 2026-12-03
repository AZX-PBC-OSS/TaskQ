# ruff: noqa: S608  # Why: every schema interpolation is the module fixture's validated identifier; all values are $-bound.

"""The caller-held-page mark: who grants it, who spends it, who strips it.

Sweep 1's ``held_page`` CTE grants one lease to a row a caller-owned emit
still holds, and the mark's lifetime is bounded by its spenders — the holder's
next renewal and that single reclaim grant. The statement's arm predicates
partition the population: every workflow node carrying a cancel carrier is
excluded from both the grant and the reclaim, while the mark itself is only
recognised on a workflow-node row (``CALLER_EMIT_HOLD_ROW_SQL`` requires
``WORKFLOW_NODE_ROW_SQL``). These pins hold the reachable truth in both
directions, so a future widening of either arm is a red here rather than a
surprise in production.

The same rule closes an episode: every writer that re-pends a workflow node
must strip the mark (see the inventory below), and the two mixed-table writers
must gate that strip so a vanilla job's caller-owned metadata is never
rewritten.
"""

import json
from datetime import UTC, datetime, timedelta
from typing import TypedDict
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._sweeps import sweep_expired_locks
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.pg import create_running_job, create_worker

pytestmark = pytest.mark.integration

_GRANT = timedelta(seconds=120)


async def _seed_workflow_row(
    conn: asyncpg.Connection,
    schema: str,
    *,
    cancel_phase: int,
    metadata_extra: dict[str, object] | None = None,
) -> tuple[str, UUID]:
    worker_id = new_uuid()
    await create_worker(conn, schema, worker_id)
    flow_id = new_uuid()
    job_id = await create_running_job(
        conn,
        schema,
        worker_id,
        cancel_phase=cancel_phase,
        cancel_requested_at=datetime.now(UTC) if cancel_phase else None,
        lock_expires_at=datetime.now(UTC) - timedelta(seconds=10),
        with_events=False,
    )
    metadata: dict[str, object] = {
        "flow_id": str(flow_id),
        "wf_caller_emit_hold": True,
    }
    if metadata_extra:
        metadata.update(metadata_extra)
    await conn.execute(
        f'UPDATE "{schema}".jobs SET step_key = $2, fairness_key = $3, metadata = $4::jsonb '
        "WHERE id = $1",
        job_id,
        "source",
        str(flow_id),
        json.dumps(metadata),
    )
    return str(job_id), job_id


class _RowState(TypedDict):
    """The granted row's observable state, as the pins below read it."""

    status: object
    held: bool
    cancel_phase: object
    remaining_s: float | None


async def _row_state(conn: asyncpg.Connection, schema: str, job_id: object) -> _RowState:
    row = await conn.fetchrow(
        f'SELECT status::text AS status, metadata, "cancel_phase", '
        "EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) AS remaining_s "
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None
    metadata = row["metadata"]
    decoded = json.loads(metadata) if isinstance(metadata, str) else metadata
    return {
        "status": row["status"],
        "held": bool(decoded.get("wf_caller_emit_hold")),
        "cancel_phase": row["cancel_phase"],
        "remaining_s": None if row["remaining_s"] is None else float(row["remaining_s"]),
    }


async def test_a_marked_row_carrying_the_cancel_column_is_never_a_grant_candidate(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The cancel cohort the ``held_page`` comment names is not in the arms.

    A workflow source that is caller-marked AND carries ``cancel_phase = 1``
    with a lapsed lease is invisible to Sweep 1: no grant, no re-pend, no
    terminalisation — the mark survives and its lease is untouched, because
    the workflow estate's cancelled-claim sweep owns that row.
    """
    schema = module_pg_schema.schema_name
    _, job_id = await _seed_workflow_row(clean_pg_conn, schema, cancel_phase=1)

    reclaimed = await sweep_expired_locks(
        clean_pg_conn,
        timedelta(0),
        timedelta(0),
        schema=schema,
        batch_size=100,
        claim_lease=_GRANT,
    )
    assert reclaimed == 0

    after = await _row_state(clean_pg_conn, schema, job_id)
    assert after["status"] == "running", after
    assert after["held"] is True, (
        "the grant spent the mark on a cancel-carrying row: the arm predicates "
        f"do not exclude the workflow cancel cohort any more - {after}"
    )
    assert after["remaining_s"] is not None and after["remaining_s"] < 0, (
        f"the grant restamped a cancel-carrying row's lease - {after}"
    )


async def test_a_marked_row_without_the_cancel_column_is_the_grant_candidate(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The control: the same row shape with ``cancel_phase = 0`` IS granted.

    Without this half, the pin above would pass on any statement that stopped
    granting altogether.
    """
    schema = module_pg_schema.schema_name
    _, job_id = await _seed_workflow_row(clean_pg_conn, schema, cancel_phase=0)

    reclaimed = await sweep_expired_locks(
        clean_pg_conn,
        timedelta(0),
        timedelta(0),
        schema=schema,
        batch_size=100,
        claim_lease=_GRANT,
    )
    assert reclaimed == 0

    after = await _row_state(clean_pg_conn, schema, job_id)
    assert after["status"] == "running", after
    assert after["held"] is False, f"the grant left the mark behind - {after}"
    assert after["remaining_s"] is not None and after["remaining_s"] > 100.0, (
        f"the marked row was not granted the configured lease - {after}"
    )


async def test_the_expired_lease_gauge_counts_a_caller_held_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The critical expired-lease alert's operand counts a caller-held page.

    ``TaskQRunningLeaseExpired`` (``taskq_jobs_running_lease_expired > 0``,
    ``for: 5m``, ``severity: critical``) is documented and runbooked as a
    shape that reads zero in a healthy fleet: "the reclaim sweep drains
    expired leases within a tick or two of expiry". A caller-owned emit
    freezes its source's lease at the emit instant by construction (its
    transaction holds the row's write lock, which is why the beat skips it),
    so a caller transaction open past ``lock_lease`` is counted here for as
    long as it runs -- and the reclaim deliberately does NOT drain it. The
    gauge's statement carries no discriminator for the mark, so this pin
    states what the operator's alert actually measures.
    """

    from taskq.worker._leader_sweeps import _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE

    schema = module_pg_schema.schema_name
    await _seed_workflow_row(clean_pg_conn, schema, cancel_phase=0)

    gauge_sql = _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE.format(schema=schema)
    # The leader binds the two grace periods as $1/$2 (the cancel ladder's
    # operands, which the seeded row is nowhere near); the mark is not a bind
    # and not a predicate.
    counted = await clean_pg_conn.fetchval(gauge_sql, timedelta(seconds=30), timedelta(seconds=10))

    assert counted == 1, (
        "the expired-lease gauge no longer counts a caller-marked, lease-expired "
        f"running row ({counted}) - if a carve-out was added, the alert's text and "
        "its runbook owe the new cause"
    )


async def test_backpressure_park_strips_caller_emit_hold_mark(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Parking a claimed source under ``EmitBackpressure`` ends its running
    episode and must strip ``wf_caller_emit_hold`` so the next claim does not
    inherit a stale reclaim deferral mark."""
    from taskq.backend._protocol import JobId
    from taskq.workflows._sql_finalize import EMIT_BACKPRESSURE_PARK_SQL
    from taskq.workflows.api._sql_runner import render_sql

    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    flow_id = new_uuid()
    job_id = await create_running_job(
        clean_pg_conn,
        schema,
        worker_id,
        attempt=1,
        max_attempts=3,
    )
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs '
        "SET step_key = $2, fairness_key = $3, metadata = $4::jsonb WHERE id = $1",
        job_id,
        "src",
        str(flow_id),
        json.dumps({"flow_id": str(flow_id), "wf_caller_emit_hold": True}),
    )
    claim_epoch = int(
        await clean_pg_conn.fetchval(
            f'SELECT claim_epoch FROM "{schema}".jobs WHERE id = $1', job_id
        )
    )
    ledger_id = new_uuid()
    ledger_updated_at = await clean_pg_conn.fetchval(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, step_key, map_index, job_id, attempt, claim_epoch, status) "
        "VALUES ($1, $2, 'src', NULL, $3, 1, $4, 'running') RETURNING updated_at",
        ledger_id,
        flow_id,
        job_id,
        claim_epoch,
    )

    row = await clean_pg_conn.fetchrow(
        render_sql(EMIT_BACKPRESSURE_PARK_SQL, schema),
        JobId(job_id),
        JobId(worker_id),
        1,
        claim_epoch,
        2,
        4,
        1,
        3,
        JobId(ledger_id),
        ledger_updated_at,
    )
    assert row is not None and row["verdict"] == "parked", row

    after = await _row_state(clean_pg_conn, schema, job_id)
    assert after["status"] == "scheduled", after
    assert after["held"] is False, (
        f"EMIT_BACKPRESSURE_PARK_SQL left wf_caller_emit_hold on the parked row: {after}"
    )


# ── the hold mark is an EPISODE fact: no re-pend writer may carry it ──────


class _Claim(TypedDict):
    job_id: UUID
    worker_id: UUID
    flow_id: UUID
    claim_epoch: int


async def _claimed_run_row(
    conn: asyncpg.Connection,
    schema: str,
    *,
    step_key: str | None = "src",
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: str = "transient",
) -> _Claim:
    """One RUNNING claim carrying the caller-held-page mark.

    ``step_key=None`` seeds a VANILLA job: same metadata key, but no flow
    node, which is the shape the gated writers must never rewrite.
    """
    worker_id = new_uuid()
    await create_worker(conn, schema, worker_id)
    flow_id = new_uuid()
    job_id = await create_running_job(
        conn,
        schema,
        worker_id,
        attempt=attempt,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
    )
    metadata: dict[str, object] = {"wf_caller_emit_hold": True}
    if step_key is not None:
        metadata["flow_id"] = str(flow_id)
    await conn.execute(
        f'UPDATE "{schema}".jobs SET step_key = $2, fairness_key = $3, metadata = $4::jsonb '
        "WHERE id = $1",
        job_id,
        step_key,
        str(flow_id),
        json.dumps(metadata),
    )
    claim_epoch = int(
        await conn.fetchval(f'SELECT claim_epoch FROM "{schema}".jobs WHERE id = $1', job_id)
    )
    return _Claim(job_id=job_id, worker_id=worker_id, flow_id=flow_id, claim_epoch=claim_epoch)


async def _mark(conn: asyncpg.Connection, schema: str, job_id: object) -> dict[str, object]:
    import json as _json

    raw = await conn.fetchval(f'SELECT metadata FROM "{schema}".jobs WHERE id = $1', job_id)
    decoded = _json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


def test_every_repend_writer_strips_the_caller_hold_mark() -> None:
    """Inventory: every writer that closes a claim episode and re-pends its
    workflow node strips ``wf_caller_emit_hold``.

    The mark is spent only by the holder's next renewal and by the reclaim's
    one-lease grant. A writer that ends the claim without stripping it leaves
    a hold whose transaction (and whose renewal) is gone, buying a genuine
    holder death one spurious lease of reclaim deferral — the exact defect
    this inventory exists to keep closed, at whatever future site adds another
    re-pend arm.

    The three writers that also touch vanilla rows (the isolate hand-back,
    ``mark_interrupted`` and the operator's ``retry_job``) must gate the strip
    on ``CALLER_EMIT_HOLD_ROW_SQL``; the workflow-node-only writers strip
    unconditionally because a vanilla row can never reach them.
    """
    from taskq.backend._sql_templates import render as render_templates
    from taskq.backend._sweeps import _SWEEP_1_SQL  # pyright: ignore[reportPrivateUsage]  # Why: the reclaim's own statement is part of the inventory.
    from taskq.worker.heartbeat import _ISOLATE_JOBS_SQL_TEMPLATE  # pyright: ignore[reportPrivateUsage]  # Why: the isolate hand-back's own statement is part of the inventory.
    from taskq.workflows._sql_finalize import EMIT_BACKPRESSURE_PARK_SQL
    from taskq.workflows.api._attempt import NODE_REPEND_SQL_TEMPLATE
    from taskq.workflows.api._hitl import _HOLD_HOLD_NODE_SQL  # pyright: ignore[reportPrivateUsage]  # Why: the hold arm's own statement is part of the inventory.
    from taskq.workflows.api._sql_runner import (
        NODE_DEADLINE_REPEND_SQL,
        RETRY_NODE_CAS_SQL_TEMPLATE,
        RETRY_SKIP_REARM_SQL_TEMPLATE,
        render_sql,
    )
    from taskq.workflows.engine import render_workflow_sql

    templates = render_templates("taskq")
    wsql = render_workflow_sql("taskq")
    gated = {
        "isolate-hand-back": _ISOLATE_JOBS_SQL_TEMPLATE,
        "mark_interrupted": templates.mark_interrupted,
        "retry_job": templates.retry_job,
        "sweep-1": _SWEEP_1_SQL,
    }
    node_only = {
        "backpressure-park": EMIT_BACKPRESSURE_PARK_SQL,
        "node-repend": render_sql(NODE_REPEND_SQL_TEMPLATE, "taskq"),
        "node-deadline-repend": render_sql(NODE_DEADLINE_REPEND_SQL, "taskq"),
        "node-defer": wsql.node_defer,
        "node-hold": _HOLD_HOLD_NODE_SQL,
        "retry-node-cas": render_sql(RETRY_NODE_CAS_SQL_TEMPLATE, "taskq"),
        "retry-skip-rearm": render_sql(RETRY_SKIP_REARM_SQL_TEMPLATE, "taskq"),
    }
    for where, statement in {**gated, **node_only}.items():
        assert "- 'wf_caller_emit_hold'" in statement, (
            f"the {where} writer re-pends a workflow node without stripping "
            "wf_caller_emit_hold: the closed claim's hold would defer the "
            "reclaim one lease for a page that never landed"
        )
    for where, statement in gated.items():
        assert "metadata ? 'wf_caller_emit_hold'" in statement, (
            f"the {where} writer also touches vanilla rows, so its strip must be "
            "gated on CALLER_EMIT_HOLD_ROW_SQL: an unconditional strip rewrites "
            "a vanilla job's caller-owned metadata"
        )


async def test_body_repend_strips_the_mark_on_a_real_workflow_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The retryable-body re-pend closes the claim's caller-hold episode."""
    from taskq.backend._protocol import JobId
    from taskq.workflows.api._attempt import NODE_REPEND_SQL_TEMPLATE, WF_REPEND_HISTORY_LIMIT
    from taskq.workflows.api._sql_runner import render_sql

    schema = module_pg_schema.schema_name
    claim = await _claimed_run_row(clean_pg_conn, schema)
    ledger_id = new_uuid()
    ledger_claimed_at = await clean_pg_conn.fetchval(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, step_key, map_index, job_id, attempt, claim_epoch, status) "
        "VALUES ($1, $2, 'src', NULL, $3, 1, $4, 'running') RETURNING updated_at",
        ledger_id,
        claim["flow_id"],
        claim["job_id"],
        claim["claim_epoch"],
    )
    statement = render_sql(NODE_REPEND_SQL_TEMPLATE, schema).replace(
        "__WF_REPEND_HISTORY_LIMIT__", str(WF_REPEND_HISTORY_LIMIT)
    )

    row = await clean_pg_conn.fetchrow(
        statement,
        JobId(claim["job_id"]),
        0.0,
        1,
        JobId(claim["worker_id"]),
        claim["claim_epoch"],
        False,
        JobId(ledger_id),
        ledger_claimed_at,
        None,
    )

    assert row is not None and row["verdict"] == "repended", row
    assert "wf_caller_emit_hold" not in await _mark(clean_pg_conn, schema, claim["job_id"])


async def test_deadline_repend_strips_the_mark_on_a_real_workflow_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The start-to-close deadline's re-pend closes the same episode."""
    from taskq.backend._protocol import JobId
    from taskq.workflows.api._sql_runner import NODE_DEADLINE_REPEND_SQL, render_sql

    schema = module_pg_schema.schema_name
    claim = await _claimed_run_row(clean_pg_conn, schema)

    row = await clean_pg_conn.fetchrow(
        render_sql(NODE_DEADLINE_REPEND_SQL, schema),
        JobId(claim["job_id"]),
        0.0,
        False,
        JobId(claim["worker_id"]),
        1,
        claim["claim_epoch"],
    )

    assert row is not None and row["verdict"] == "repended", row
    assert "wf_caller_emit_hold" not in await _mark(clean_pg_conn, schema, claim["job_id"])


async def test_deferral_strips_the_mark_on_a_real_workflow_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A Snooze/RetryAfter disposition must not carry the old claim's mark."""
    from taskq.backend._protocol import JobId
    from taskq.workflows.engine import render_workflow_sql

    schema = module_pg_schema.schema_name
    claim = await _claimed_run_row(clean_pg_conn, schema)
    wsql = render_workflow_sql(schema)

    row = await clean_pg_conn.fetchrow(
        wsql.node_defer,
        JobId(claim["job_id"]),
        JobId(claim["worker_id"]),
        timedelta(seconds=1),
        1,
        claim["claim_epoch"],
        "snooze",
        "Snooze",
    )

    assert row is not None and row["verdict"] == "deferred", row
    assert "wf_caller_emit_hold" not in await _mark(clean_pg_conn, schema, claim["job_id"])


async def test_hold_park_strips_the_mark_on_a_real_workflow_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Parking into a HITL/timer hold ends the claim that owned the mark."""
    from taskq.backend._protocol import JobId
    from taskq.workflows.api._hitl import _HOLD_HOLD_NODE_SQL  # pyright: ignore[reportPrivateUsage]  # Why: execute the production hold statement against its real row fence.
    from taskq.workflows.api._sql_runner import render_sql

    schema = module_pg_schema.schema_name
    claim = await _claimed_run_row(clean_pg_conn, schema)

    row = await clean_pg_conn.fetchrow(
        render_sql(_HOLD_HOLD_NODE_SQL, schema),
        JobId(claim["job_id"]),
        json.dumps({"hold": "test-hold"}),
        None,
        claim["claim_epoch"],
    )

    assert row is not None, "the current claim did not park into its hold"
    assert "wf_caller_emit_hold" not in await _mark(clean_pg_conn, schema, claim["job_id"])


async def test_interrupt_and_retry_strip_the_mark_on_nodes_and_preserve_vanilla_metadata(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """The two mixed-table writers (graceful-shutdown ``mark_interrupted`` and
    the operator's ``retry_job``) strip the mark on a canonical workflow node
    and leave a vanilla job's caller-owned metadata untouched."""
    from taskq.backend._protocol import JobId

    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name

    for step_key in ("src", None):
        claim = await _claimed_run_row(clean_pg_conn, schema, step_key=step_key)
        assert (
            await backend.mark_interrupted(
                JobId(str(claim["job_id"])),
                claim["worker_id"],
                attempt=1,
                claim_epoch=claim["claim_epoch"],
                hold=timedelta(0),
            )
            == "pending"
        )
        mark = await _mark(clean_pg_conn, schema, claim["job_id"])
        if step_key is None:
            assert mark["wf_caller_emit_hold"] is True, (
                "mark_interrupted rewrote a vanilla job's caller-owned metadata"
            )
        else:
            assert "wf_caller_emit_hold" not in mark, (
                f"mark_interrupted carried the hold mark into the next episode: {mark}"
            )

    for step_key in ("src", None):
        claim = await _claimed_run_row(clean_pg_conn, schema, step_key=step_key)
        assert await backend.mark_cancelled(
            JobId(str(claim["job_id"])),
            claim["worker_id"],
            attempt=1,
            claim_epoch=claim["claim_epoch"],
        )
        assert await backend.retry_job(JobId(str(claim["job_id"])))
        mark = await _mark(clean_pg_conn, schema, claim["job_id"])
        if step_key is None:
            assert mark["wf_caller_emit_hold"] is True, (
                "retry_job rewrote a vanilla job's caller-owned metadata"
            )
        else:
            assert "wf_caller_emit_hold" not in mark, (
                f"retry_job carried the hold mark into the re-armed episode: {mark}"
            )
