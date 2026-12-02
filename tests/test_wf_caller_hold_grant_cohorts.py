# ruff: noqa: S608  # Why: every schema interpolation is the module fixture's validated identifier; all values are $-bound.

"""Which rows Sweep 1's ``held_page`` grant can actually see.

``_SWEEP_1_BODY``'s ``held_page`` CTE is documented as granting one lease to a
caller-held page and *"A marked row that is ALSO cancel-flagged keeps its cancel
columns untouched here ... so the cancel arms own it as soon as the granted
lease lapses."* That sentence describes a cohort the statement's own arm
predicates cannot produce: both arms exclude every workflow node that carries
the cancel carrier, while the mark itself is only ever recognised on a
workflow-node row (``CALLER_EMIT_HOLD_ROW_SQL`` requires ``WORKFLOW_NODE_ROW_SQL``).
These pins hold the reachable truth in both directions, so a future widening of
either arm is a red here rather than a surprise in production.
"""

import json
from datetime import UTC, datetime, timedelta
from typing import TypedDict
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._sweeps import sweep_expired_locks
from taskq.testing.fixtures import ModulePgSchema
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
