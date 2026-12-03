# ruff: noqa: S608  # Why: the schema identifier is created by this test's own apply_pending call.
"""The caller-page deferral cannot fire while the caller's transaction is open.

An operator confirming a sustained at-risk lease-renewal-skip rate sees NO
deferrals from that hold, which is why the ``TaskQLeaseRenewalSkipsAtRisk``
runbook reads ``pg_stat_activity`` first and the deferral counter last. Two
independent reasons, both pinned here against real PostgreSQL:

* the sweep's eligibility arms lock with ``FOR UPDATE SKIP LOCKED``, so the row
  the caller's transaction holds is stepped over rather than granted;
* the ``wf_caller_emit_hold`` mark is written by the caller's own uncommitted
  transaction, so no other session's snapshot can see it (MVCC).
"""

from __future__ import annotations

import json
from datetime import timedelta

import asyncpg
import pytest
import structlog

from taskq._ids import new_base62, new_uuid
from taskq.migrate import apply_pending

pytestmark = pytest.mark.integration

_GRACE = timedelta(seconds=30)


async def test_a_row_held_by_an_open_caller_transaction_is_never_deferred(
    pg_dsn: str,
) -> None:
    from taskq.backend._sweeps import sweep_expired_locks

    schema = f"probe_hold_{new_base62()}".lower()
    observer = await asyncpg.connect(pg_dsn)
    holder = await asyncpg.connect(pg_dsn)
    try:
        await observer.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(observer, schema=schema)
        flow_id = new_uuid()
        job_id = new_uuid()
        await observer.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
            "max_attempts, retry_kind, attempt, scheduled_at, locked_by_worker, "
            "lock_expires_at, started_at, step_key, deps_pending, metadata, fairness_key) "
            "VALUES ($1, 'builder', 'default', '{}'::jsonb, 'running', 3, 'transient', 1, "
            "clock_timestamp(), NULL, clock_timestamp() - interval '5 seconds', "
            "clock_timestamp() - interval '60 seconds', 'source', 0, $2::jsonb, $3)",
            job_id,
            json.dumps({"flow_id": str(flow_id)}),
            str(flow_id),
        )

        # The in-progress caller-owned emit: an uncommitted marker write on the
        # caller's own transaction, which holds the row's write lock.
        tx = holder.transaction()
        await tx.start()
        await holder.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || '
            "'{\"wf_caller_emit_hold\": true}'::jsonb, "
            "lock_expires_at = clock_timestamp() WHERE id = $1",
            job_id,
        )

        with structlog.testing.capture_logs() as logs:
            swept = await sweep_expired_locks(
                observer,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
                _GRACE,
                _GRACE,
                schema=schema,
            )

        assert swept == 0, f"the held row must not be reclaimed; got {swept!r}"
        assert not any(entry["event"] == "recovery_reclaim_deferred" for entry in logs), (
            "a deferral was granted while the caller's transaction still held the row"
        )
        row = await observer.fetchrow(
            f'SELECT status, metadata FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert row is not None and str(row["status"]) == "running"
        meta = row["metadata"]
        meta = json.loads(meta) if isinstance(meta, str) else dict(meta)
        assert "wf_caller_emit_hold" not in meta, (
            "the observer sees the marker, so the hold was not uncommitted"
        )

        await tx.rollback()
    finally:
        await holder.close()
        await observer.close()


async def test_the_sweep_cannot_see_an_uncommitted_marker_even_without_the_lock(
    pg_dsn: str,
) -> None:
    """The second leg on its own: an uncommitted marker is invisible to the
    sweep's snapshot, so the deferral arm cannot select it."""
    from taskq.backend._sweeps import sweep_expired_locks

    schema = f"probe_mvcc_{new_base62()}".lower()
    observer = await asyncpg.connect(pg_dsn)
    holder = await asyncpg.connect(pg_dsn)
    try:
        await observer.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(observer, schema=schema)
        flow_id = new_uuid()
        job_id = new_uuid()
        await observer.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
            "max_attempts, retry_kind, attempt, scheduled_at, locked_by_worker, "
            "lock_expires_at, started_at, step_key, deps_pending, metadata, fairness_key) "
            "VALUES ($1, 'builder', 'default', '{}'::jsonb, 'running', 3, 'transient', 1, "
            "clock_timestamp(), NULL, clock_timestamp() - interval '5 seconds', "
            "clock_timestamp() - interval '60 seconds', 'source', 0, $2::jsonb, $3)",
            job_id,
            json.dumps({"flow_id": str(flow_id)}),
            str(flow_id),
        )
        tx = holder.transaction()
        await tx.start()
        await holder.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || '
            "'{\"wf_caller_emit_hold\": true}'::jsonb WHERE id = $1",
            job_id,
        )
        with structlog.testing.capture_logs() as logs:
            swept = await sweep_expired_locks(
                observer,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
                _GRACE,
                _GRACE,
                schema=schema,
            )
        assert not any(entry["event"] == "recovery_reclaim_deferred" for entry in logs), logs
        assert swept == 0, swept
        await tx.rollback()
    finally:
        await holder.close()
        await observer.close()
