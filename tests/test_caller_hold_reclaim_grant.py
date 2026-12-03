"""The reclaim's one-lease grant spends the caller-held-page mark.

A marked row whose lease lapsed while a caller-owned emit still held it is
deferred, not reclaimed: the sweep grants it one lease and spends the mark, so
the grant is exactly one (``_SWEEP_1_SQL``'s ``held_page`` CTE). The mark's
lifetime contract — one mark, one deferral lease — is stated at its writers;
this module pins the spend on the leader's own reclaim path.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.backend._sweeps import sweep_expired_locks
from taskq.migrate import apply_pending
from taskq.testing.pg import create_running_job, create_worker

pytestmark = pytest.mark.integration

_GRACE = timedelta(seconds=30)
_HOLD_KEY = "wf_caller_emit_hold"
_FLOW_ID = "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"


async def _seed_marked_page(conn: asyncpg.Connection, schema: str, worker_id: UUID) -> UUID:
    """One running workflow node exactly as a caller-owned emit leaves it.

    ``running``, held by *worker_id*, its claim lease already lapsed (the emit
    instant's stamp, frozen while the caller's own transaction held the row
    lock), and carrying the caller-held-page mark in canonical workflow-node
    metadata.
    """
    job_id = await create_running_job(
        conn,
        schema,
        worker_id,
        lock_expires_at=datetime.now(UTC) - timedelta(seconds=10),
        with_events=False,
    )
    await conn.execute(
        f'UPDATE "{schema}".jobs SET step_key = $2, fairness_key = $3, metadata = $4::jsonb '  # noqa: S608  # Why: schema is the fixture identifier apply_pending created.
        "WHERE id = $1",
        job_id,
        "source",
        _FLOW_ID,
        json.dumps({"flow_id": _FLOW_ID, _HOLD_KEY: True}),
    )
    return job_id


async def _row(conn: asyncpg.Connection, schema: str, job_id: UUID) -> dict[str, Any]:
    rec = await conn.fetchrow(
        f"SELECT status::text AS status, locked_by_worker, metadata, "  # noqa: S608  # Why: schema is the fixture identifier apply_pending created.
        f"EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) AS remaining_s "
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert rec is not None
    metadata = rec["metadata"]
    return {
        "status": rec["status"],
        "locked_by_worker": rec["locked_by_worker"],
        "metadata": json.loads(metadata) if isinstance(metadata, str) else metadata,
        "remaining_s": None if rec["remaining_s"] is None else float(rec["remaining_s"]),
    }


@pytest.fixture
async def schema(pg_dsn: str) -> Any:
    """A migrated throwaway schema, dropped afterwards."""
    name = f"thold_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=name)
        yield conn, name
    finally:
        await conn.close()


async def test_the_reclaim_grant_spends_the_mark_and_keeps_the_row_running(
    schema: Any,
) -> None:
    """The leader's sweep deferred the marked page: still running, one lease
    granted, mark spent. This is the contract the second test holds the
    walk-away path to."""
    conn, schema_name = schema
    worker_id = new_uuid()
    await create_worker(conn, schema_name, worker_id)
    job_id = await _seed_marked_page(conn, schema_name, worker_id)

    reclaimed = await sweep_expired_locks(conn, _GRACE, _GRACE, schema=schema_name)

    row = await _row(conn, schema_name, job_id)
    assert reclaimed == 0, "a deferral is not a reclaim"
    assert row["status"] == "running", row
    assert row["locked_by_worker"] == worker_id, row
    assert row["remaining_s"] is not None and row["remaining_s"] > 20.0, row
    assert _HOLD_KEY not in row["metadata"], "the one grant must spend the mark: " + repr(
        row["metadata"]
    )
