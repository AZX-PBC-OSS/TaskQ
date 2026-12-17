"""Integration tests for the ConcurrencyReservation PG backend against testcontainers Postgres.

These verify the PG acquire/release lifecycle, SKIP LOCKED under contention,
heartbeat lease extension, Sweep 4 reclamation, sync_slots and
verify_reservation_slots against real PG, and release-gate with wrong worker_id.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog

from taskq._ids import new_base62, new_uuid
from taskq.backend._sql import build_heartbeat_sql as _build_heartbeat_sql
from taskq.backend.postgres import PostgresBackend
from taskq.clock import FakeClock
from taskq.constants import queue_partition_bucket_name
from taskq.exceptions import (
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
    ReservationUnavailable,
)
from taskq.ratelimit.composition import RateLimitHandle, ReservationHandle
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SlotSyncTarget,
    sync_slots,
    sync_slots_with_conn,
    verify_reservation_slots,
)
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import create_running_job, create_worker

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=10)


def _unique_name() -> str:
    return f"test_{new_base62()}"


type _Conn = asyncpg.Connection | asyncpg.pool.PoolConnectionProxy


async def _another_backend_waits_on_a_lock(conn: _Conn) -> bool:
    """Whether a backend in THIS database is parked on a lock right now.

    The server-side fact a race harness waits for, never a sleep. Scoped to
    ``current_database()``: the shared test cluster hosts every module's own
    database, and another module's parked statement is not this test's
    contention.
    """
    waiting = await conn.fetchval(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND wait_event_type = 'Lock'"
    )
    return bool(waiting)


# ── Full acquire/release lifecycle ────────────────────────────────


async def test_acquire_release_lifecycle(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Full acquire/release lifecycle - pre-allocate 2 slots, acquire
    both, release one, acquire again; released slot is reused."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    idx0 = await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
    assert idx0 == 0

    idx1 = await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
    assert idx1 == 1

    worker_0 = await _get_held_worker(module_pg_pool, schema, bucket, 0)
    assert worker_0 is not None
    await res.release(0, worker_0, module_pg_pool)

    idx_reuse = await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
    assert idx_reuse == 0


async def _get_held_worker(
    pool: asyncpg.Pool, schema: str, bucket: str, slot_index: int
) -> UUID | None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT held_by_worker_id FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            slot_index,
        )
    if row is None or row["held_by_worker_id"] is None:
        return None
    return row["held_by_worker_id"]


# ── skip locked under contention ──────────────────────────────────


async def test_skip_locked_contention(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """SKIP LOCKED under contention - two concurrent asyncio.gather
    acquires on the same bucket (2 slots); both succeed on slot_index=0 and
    slot_index=1; no deadlock."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    idx_a, idx_b = await asyncio.gather(
        res.acquire(new_uuid(), new_uuid(), module_pg_pool),
        res.acquire(new_uuid(), new_uuid(), module_pg_pool),
    )

    indices = {idx_a, idx_b}
    assert indices == {0, 1}


# ── Expired lease inline reclamation ──────────────────────────────


async def test_expired_lease_inline_reclaim(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Expired lease inline reclamation - acquire, manually set
    lease_expires_at = now() - interval '1 second' in PG, then acquire;
    expired slot reclaimed inline."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    await res.acquire(new_uuid(), new_uuid(), module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = now() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            0,
        )

    idx_reuse = await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
    assert idx_reuse == 0


# ── Heartbeat extends lease ────────────────────────────────────────


async def test_heartbeat_extends_lease(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Heartbeat extends lease - acquire a slot, run two heartbeat ticks
    (via SQL template from heartbeat.py); lease_expires_at advances on each
    tick."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    worker_id = new_uuid()
    job_id = new_uuid()

    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema},
    )

    res = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        await create_running_job(conn, schema, worker_id, job_id=job_id)

    await res.acquire(job_id, worker_id, module_pg_pool)

    _, update_jobs_lock_sql, update_reservation_leases_sql = _build_heartbeat_sql(
        settings.schema_name
    )
    lock_lease = timedelta(seconds=settings.lock_lease)

    async with module_pg_pool.acquire() as conn:
        row_before = await conn.fetchrow(
            f'SELECT lease_expires_at FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            0,
        )
    assert row_before is not None
    expires_before = row_before["lease_expires_at"]
    assert expires_before is not None

    async with module_pg_pool.acquire() as conn, conn.transaction():
        await conn.execute(update_jobs_lock_sql, worker_id, lock_lease, [])
        await conn.execute(update_reservation_leases_sql, worker_id, lock_lease, [])

    async with module_pg_pool.acquire() as conn:
        row_tick1 = await conn.fetchrow(
            f'SELECT lease_expires_at FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            0,
        )
    assert row_tick1 is not None
    expires_tick1 = row_tick1["lease_expires_at"]
    assert expires_tick1 is not None
    assert expires_tick1 > expires_before

    async with module_pg_pool.acquire() as conn, conn.transaction():
        await conn.execute(update_jobs_lock_sql, worker_id, lock_lease, [])
        await conn.execute(update_reservation_leases_sql, worker_id, lock_lease, [])

    async with module_pg_pool.acquire() as conn:
        row_tick2 = await conn.fetchrow(
            f'SELECT lease_expires_at FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            0,
        )
    assert row_tick2 is not None
    expires_tick2 = row_tick2["lease_expires_at"]
    assert expires_tick2 is not None
    assert expires_tick2 > expires_tick1


# ── Sweep 4 reclaims expired slots ────────────────────────────────


async def test_sweep_4_reclaims_expired_slots(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Sweep 4 reclaims expired slots - acquire, set lease_expires_at
    to the past, run Sweep 4 SQL; all expired slots freed (job_id = NULL,
    held_by_worker_id = NULL)."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    # Own the sweep's schema-wide input. Sweep 4's SQL deliberately carries
    # no bucket filter (it reclaims every expired slot in the schema), and
    # this module-scoped table outlives any single test: earlier tests' held
    # slots expire on their own _LEASE wall clock and land in the count (and
    # did, under a full-suite ordering that ran this test more than ten
    # seconds after a sibling). Deleting them here disturbs no sibling -
    # every test in this module builds its own uniquely named buckets.
    async with module_pg_pool.acquire() as conn:
        await conn.execute(f'DELETE FROM "{schema}".reservation_slots')

    res = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
    await res.acquire(new_uuid(), new_uuid(), module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = now() - interval '1 second' "
            "WHERE bucket_name = $1",
            bucket,
        )

    async with module_pg_pool.acquire() as conn:
        count = await PostgresBackend.sweep_leaked_reservation_slots(
            conn,
            schema=schema,
        )

    assert count == 2

    async with module_pg_pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT job_id, held_by_worker_id FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1",
            bucket,
        )

    for row in rows:
        assert row["job_id"] is None
        assert row["held_by_worker_id"] is None


async def test_sweep_does_not_delete_a_draining_slot_renewed_under_its_row_lock(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A heartbeat that commits under the sweep keeps its renewed lease."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    worker = new_uuid()
    job = new_uuid()
    # Own the sweep's schema-wide input: the statement carries no bucket filter,
    # and a sibling's held slot that expired on its own ``_LEASE`` wall clock
    # would land in the count. Deleting them disturbs no sibling — every test in
    # this module builds its own uniquely named buckets.
    async with module_pg_pool.acquire() as conn:
        await conn.execute(f'DELETE FROM "{schema}".reservation_slots')
    reservation = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        await create_worker(conn, schema, worker)
        await create_running_job(conn, schema, worker, job_id=job)
    await reservation.acquire(job, worker, module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        await sync_slots_with_conn(conn, [SlotSyncTarget.drained(bucket)], schema=schema)
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1",
            bucket,
        )

    _, _, renew_reservations_sql = _build_heartbeat_sql(schema)
    peer = await asyncpg.connect(module_pg_schema.pg_dsn)
    sweep_task: asyncio.Task[int] | None = None

    async def sweep() -> int:
        async with module_pg_pool.acquire() as conn:
            return await PostgresBackend.sweep_leaked_reservation_slots(conn, schema=schema)

    try:
        async with peer.transaction():
            await peer.execute(renew_reservations_sql, worker, _LEASE, [])
            sweep_task = asyncio.create_task(sweep())
            await wait_for_condition(
                lambda: _another_backend_waits_on_a_lock(peer),
                description="the expiry sweep to wait behind the heartbeat's row lock",
                timeout=10.0,
            )
        assert await asyncio.wait_for(sweep_task, timeout=10.0) == 0
    finally:
        if sweep_task is not None and not sweep_task.done():
            sweep_task.cancel()
            with suppress(asyncio.CancelledError):
                await sweep_task
        await peer.close()

    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT job_id, draining, lease_expires_at > clock_timestamp() AS live "
            f'FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
    assert row is not None, "the sweep deleted a lease the heartbeat had renewed"
    assert row["job_id"] == job and row["draining"] is True and row["live"] is True


# ── sync_slots() insertion ────────────────────────────────────────


async def test_sync_slots_insertion(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """sync_slots() insertion - register slots=4, call sync_slots();
    4 rows inserted; SyncResult.inserted has 4 entries."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    result = await sync_slots([res], module_pg_pool, schema=schema)

    assert len(result.inserted) == 4
    assert result.deleted == []
    assert result.skipped_held == []
    assert sorted(i for _, i in result.inserted) == [0, 1, 2, 3]

    async with module_pg_pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    assert [r["slot_index"] for r in rows] == [0, 1, 2, 3]


# ── sync_slots() deletion ──────────────────────────────────────────


async def test_sync_slots_deletion(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """sync_slots() deletion - seed 4 rows (config says 2 slots); call
    sync_slots(); 2 excess free rows deleted."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_original = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_original.ensure_slots(module_pg_pool)

    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    result = await sync_slots([res_reduced], module_pg_pool, schema=schema)

    assert result.inserted == []
    assert len(result.deleted) == 2
    assert result.skipped_held == []
    assert sorted(i for _, i in result.deleted) == [2, 3]

    async with module_pg_pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    assert [r["slot_index"] for r in rows] == [0, 1]


# ── sync_slots() skips held slots ──────────────────────────────────


async def test_sync_slots_skips_held(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """sync_slots() skips held slots - 4 rows in DB (config says 2),
    1 excess is held; 1 deleted, 1 in SyncResult.skipped_held."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_original = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_original.ensure_slots(module_pg_pool)

    await res_original.acquire(new_uuid(), new_uuid(), module_pg_pool)
    await res_original.acquire(new_uuid(), new_uuid(), module_pg_pool)

    held_worker = new_uuid()
    idx = await res_original.acquire(new_uuid(), held_worker, module_pg_pool)
    assert idx in (2, 3)

    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    result = await sync_slots([res_reduced], module_pg_pool, schema=schema)

    assert result.inserted == []
    assert len(result.deleted) == 1
    assert len(result.skipped_held) == 1

    deleted_indices = sorted(i for _, i in result.deleted)
    held_indices = sorted(i for _, i in result.skipped_held)
    assert len(deleted_indices) == 1
    assert len(held_indices) == 1
    assert set(deleted_indices) | set(held_indices) == {2, 3}


# ── sync_slots() shrink with all excess live-held ──────────────────


async def test_sync_slots_all_excess_live_held_shrink_deletes_nothing_pg(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Shrink below current in-flight against real PG: ALL excess rows
    live-held → nothing deleted, both reported skipped_held and marked
    draining, so their release deletes them rather than restoring capacity."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_original = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_original.ensure_slots(module_pg_pool)

    worker = new_uuid()
    for _ in range(4):
        await res_original.acquire(new_uuid(), worker, module_pg_pool)

    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    result = await sync_slots([res_reduced], module_pg_pool, schema=schema)

    assert result.inserted == []
    assert result.deleted == []
    assert sorted(i for _, i in result.skipped_held) == [2, 3]

    async with module_pg_pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    assert [r["slot_index"] for r in rows] == [0, 1, 2, 3]


# ── sync_slots() deletes expired-lease excess rows ─────────────────


async def test_sync_slots_deletes_expired_lease_excess_rows(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """sync_slots() treats an excess row with an EXPIRED lease as free and
    deletes it - regression for over-admission during shrink.

    The acquire CTE's free condition is ``job_id IS NULL or
    lease_expires_at < now()``. If sync_slots instead treated every
    ``job_id IS not NULL`` row as held, a dead worker's leaked rows would
    survive a shrink and remain acquirable - the old larger cap would keep
    being honored indefinitely. 4 rows (2 excess held by a dead worker
    with expired leases) → shrink to 2 → both excess rows deleted, nothing
    skipped, and a subsequent sync observes a clean table.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_original = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_original.ensure_slots(module_pg_pool)

    dead_worker = new_uuid()
    for _ in range(4):
        idx = await res_original.acquire(new_uuid(), dead_worker, module_pg_pool)
        assert idx in (0, 1, 2, 3)

    # The dead worker never releases: force every lease into the past.
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = now() - interval '1 second' "
            "WHERE bucket_name = $1",
            bucket,
        )

    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    result = await sync_slots([res_reduced], module_pg_pool, schema=schema)

    assert result.inserted == []
    assert result.skipped_held == []
    assert sorted(i for _, i in result.deleted) == [2, 3]

    async with module_pg_pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    assert [r["slot_index"] for r in rows] == [0, 1]


async def test_sync_slots_skips_live_held_but_deletes_expired_pg(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Mixed shrink against real PG: the live-held excess row is skipped
    while the expired-lease excess row is deleted - the held/free
    definition matches the acquire CTE's exactly."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_original = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_original.ensure_slots(module_pg_pool)

    alive_worker = new_uuid()
    for _ in range(2):
        await res_original.acquire(new_uuid(), alive_worker, module_pg_pool)  # slots 0, 1
    dead_idx = await res_original.acquire(new_uuid(), new_uuid(), module_pg_pool)  # slot 2
    live_idx = await res_original.acquire(new_uuid(), alive_worker, module_pg_pool)  # slot 3
    assert dead_idx == 2
    assert live_idx == 3

    # Expire only the dead worker's row (slot 2); slot 3 stays live-held.
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = now() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            dead_idx,
        )

    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    result = await sync_slots([res_reduced], module_pg_pool, schema=schema)

    assert result.inserted == []
    assert [i for _, i in result.deleted] == [dead_idx]
    assert [i for _, i in result.skipped_held] == [live_idx]

    async with module_pg_pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    assert [r["slot_index"] for r in rows] == [0, 1, 3]


# ── sync_slots() parity with the in-memory twin ────────────────────


async def test_sync_slots_marks_a_holder_that_carries_no_lease(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A holder with NO lease is a durable run-coupled seat, not an expired one.

    PostgreSQL reads ``lease_expires_at < now()`` as NULL for a NULL lease, so
    the shrink's release-vs-mark classification has to say "held" explicitly.
    Left implicit, an excess run seat is neither deleted (its ``job_id`` is set)
    nor marked ``draining``, and the shrunken cap grows back the moment the run
    releases it - the leak the whole draining mechanism exists to close, on the
    one surface (workflow run reservations) that never carries a lease.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    run_id = new_uuid()

    res_original = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await res_original.ensure_slots(module_pg_pool)
    # The run-coupled hold shape (workflows/_sql_run_reservation): holder set,
    # no worker, no lease. The workflow module owns its statements; this is the
    # row shape they leave behind.
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '  # Why: fixture's validated schema; values are $n-bound.
            "SET job_id = $2, held_by_worker_id = NULL, acquired_at = clock_timestamp(), "
            "lease_expires_at = NULL, last_used_at = clock_timestamp() "
            "WHERE bucket_name = $1 AND slot_index = 1",
            bucket,
            run_id,
        )

    res_reduced = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
    result = await sync_slots([res_reduced], module_pg_pool, schema=schema)

    assert result.deleted == [], "a live run's seat must never be deleted by a shrink"
    assert [i for _, i in result.skipped_held] == [1]
    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT job_id, draining FROM "{schema}".reservation_slots '  # Why: the fixture's validated schema name; the value is $1-bound.
            "WHERE bucket_name = $1 AND slot_index = 1",
            bucket,
        )
    assert row is not None
    assert row["job_id"] == run_id, "the shrink preempted a live run's seat"
    assert row["draining"] is True, "the excess run seat was left reacquirable"


# ── sync_slots() parity with the in-memory twin ────────────────────


async def test_sync_slots_matches_the_in_memory_twin(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """PG and the in-memory table reconcile the same shapes into the same
    ``SyncResult``, step by step: shrink through a live-held excess row
    (skipped) beside an expired one (deleted), grow back into the gap, then
    past the original cap.

    Both sides are built through the same public API - five acquires, every
    lease expired, three re-acquired - so this compares the two
    implementations rather than two hand-built fixtures.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    clock = FakeClock(datetime(2026, 1, 1, tzinfo=UTC))

    pg_res = ConcurrencyReservation(name=bucket, slots=5, lease=_LEASE, schema=schema)
    mem_res = ConcurrencyReservation(name=bucket, slots=5, lease=_LEASE, schema=schema, clock=clock)
    await pg_res.ensure_slots(module_pg_pool)
    for _ in range(5):
        worker = new_uuid()
        await pg_res.acquire(new_uuid(), worker, module_pg_pool)
        await mem_res.acquire(new_uuid(), worker)

    # Every lease lapses, then three are re-acquired: slots 0-2 live-held,
    # 3 and 4 abandoned (an acquirable, deletable lease).
    clock.advance(_LEASE + timedelta(seconds=1))
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = now() - interval '1 second' "
            "WHERE bucket_name = $1",
            bucket,
        )
    for _ in range(3):
        worker = new_uuid()
        await pg_res.acquire(new_uuid(), worker, module_pg_pool)
        await mem_res.acquire(new_uuid(), worker)

    results = []
    for desired in (4, 2, 5, 6):
        resized = ConcurrencyReservation(name=bucket, slots=desired, lease=_LEASE, schema=schema)
        pg_result = await sync_slots([resized], module_pg_pool, schema=schema)
        mem_result = mem_res.table.sync_slots(bucket, desired, keyed=False)
        assert pg_result == mem_result, f"cap {desired}: PG and the in-memory twin disagree"
        results.append(pg_result)

    # The parity above is only worth something if the shared rule is right:
    # the shrink keeps the live holder's row and drops the abandoned one.
    assert [i for _, i in results[1].deleted] == [3]
    assert [i for _, i in results[1].skipped_held] == [2]
    assert [i for _, i in results[2].inserted] == [3, 4]
    assert [i for _, i in results[3].inserted] == [5]

    # ... and both backends agree on the state the last sync left behind.
    pg_peek = await pg_res.peek(pool=module_pg_pool)
    mem_peek = await mem_res.peek()
    assert (pg_peek["free_count"], pg_peek["held_count"]) == (
        mem_peek["free_count"],
        mem_peek["held_count"],
    )


# ── sync_slots() racing a real acquire ────────────────────


async def test_a_slot_acquired_under_the_sync_delete_survives_and_is_reported(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A shrink that classifies a free excess row while a concurrent acquire
    is taking it must not lose that lease.

    The acquire's uncommitted row is locked before the sync runs, so the
    shrink's locking classification parks on it and re-reads the row once the
    acquire commits (EPQ): the row the shrink saw as free is held by the time
    the lock is granted, so it survives with its new holder AND carries the
    ``draining`` mark, and the caller is told ``skipped_held`` rather than
    being handed a deletion that never happened. The cap still takes effect
    as holders drain: the holder's own release deletes the row.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_full = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_full.ensure_slots(module_pg_pool)
    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)

    winner_job = new_uuid()
    winner_worker = new_uuid()
    # The acquire in flight rides its own session (the double of the peer
    # whose acquire the shrink races), so it can hold the row lock and be
    # polled while the sync runs on the module's pool.
    peer = await asyncpg.connect(module_pg_schema.pg_dsn)
    sync_task: asyncio.Task[object] | None = None
    try:
        tx = peer.transaction()
        await tx.start()
        await peer.execute(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = 3 FOR UPDATE",
            bucket,
        )
        await peer.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET job_id = $2, held_by_worker_id = $3, acquired_at = clock_timestamp(), "
            "lease_expires_at = clock_timestamp() + $4 * INTERVAL '1 second' "
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
            winner_job,
            winner_worker,
            _LEASE.total_seconds(),
        )
        sync_task = asyncio.create_task(sync_slots([res_reduced], module_pg_pool, schema=schema))
        await wait_for_condition(
            lambda: _another_backend_waits_on_a_lock(peer),
            description=(
                "the shrink's DELETE to park on the acquire's row lock "
                "(the row-lock wait a real acquire/sync race produces)"
            ),
            timeout=10.0,
        )
        # Commit under the parked statement: the delete re-checks its
        # predicate against the row the acquire just took.
        await tx.commit()
        result = await asyncio.wait_for(sync_task, timeout=10.0)
    finally:
        if sync_task is not None and not sync_task.done():
            sync_task.cancel()
            with suppress(asyncio.CancelledError):
                await sync_task
        await peer.close()

    assert [i for _, i in result.deleted] == [2], (
        "the free excess row the delete did reach must still be deleted"
    )
    assert [i for _, i in result.skipped_held] == [3], (
        "the row the acquire won under the delete must be reported skipped-held, "
        f"not dropped from the report; got {result.skipped_held}"
    )

    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT job_id, held_by_worker_id, lease_expires_at > now() AS live "
            f'FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
        )
    assert row is not None, "the shrink deleted a slot a concurrent acquire was holding"
    assert row["job_id"] == winner_job
    assert row["held_by_worker_id"] == winner_worker
    assert row["live"] is True

    # The row the acquire won is now surplus to the cap, so its holder's
    # release deletes it (no further shrink is needed): a draining row must
    # never hand the old, larger cap back one slot at a time.
    await res_reduced.release(3, winner_worker, module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        released = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
        )
    assert released == 0, "the release of a draining slot must delete the row"
    drained = await sync_slots([res_reduced], module_pg_pool, schema=schema)
    assert drained.deleted == []
    assert drained.skipped_held == []


async def test_release_deletes_a_row_marked_by_a_concurrently_committing_shrink(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A release that waited behind a shrink still deletes the drained row.

    The shrink's transaction is open while the release starts, so the release's
    statement snapshot predates the mark. Once the shrink commits, the release
    must classify the row from its locked, current version rather than leaving
    a finished holder behind until lease expiry.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reservation = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    worker = new_uuid()
    lease = await reservation.acquire(new_uuid(), worker, module_pg_pool)

    peer = await asyncpg.connect(module_pg_schema.pg_dsn)
    release_task: asyncio.Task[None] | None = None
    try:
        async with peer.transaction():
            await sync_slots_with_conn(
                peer,
                [SlotSyncTarget.drained(bucket)],
                schema=schema,
            )
            release_task = asyncio.create_task(reservation.release(lease, worker, module_pg_pool))
            await wait_for_condition(
                lambda: _another_backend_waits_on_a_lock(peer),
                description="the release to wait behind the shrink's row lock",
                timeout=10.0,
            )
        await asyncio.wait_for(release_task, timeout=10.0)
    finally:
        if release_task is not None and not release_task.done():
            release_task.cancel()
            with suppress(asyncio.CancelledError):
                await release_task
        await peer.close()

    async with module_pg_pool.acquire() as conn:
        remaining = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            int(lease),
        )
    assert remaining == 0, "the finished holder's draining row survived its release"


async def test_a_lease_renewed_under_the_sync_delete_survives_and_is_reported(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A heartbeat may revive an expired excess lease while shrink waits.

    The sync snapshot sees the expired row, but the heartbeat's uncommitted
    renewal holds its row lock. Once that renewal commits under the parked
    DELETE, EPQ must re-check the new expiry: deleting the row would silently
    lose a lease that is live again, while omitting it from ``skipped_held``
    would hide the row still holding the shrunken cap open.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_full = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_full.ensure_slots(module_pg_pool)
    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)

    lower_leases = []
    for _ in range(3):
        worker = new_uuid()
        lease = await res_full.acquire(new_uuid(), worker, module_pg_pool)
        lower_leases.append((lease, worker))
    renewed_job = new_uuid()
    renewed_worker = new_uuid()
    async with module_pg_pool.acquire() as conn:
        await create_worker(conn, schema, renewed_worker)
        await create_running_job(conn, schema, renewed_worker, job_id=renewed_job)
    renewed_slot = await res_full.acquire(renewed_job, renewed_worker, module_pg_pool)
    assert renewed_slot == 3
    for lease, worker in lower_leases:
        await res_full.release(lease, worker, module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
        )

    _, _, renew_reservations_sql = _build_heartbeat_sql(schema)
    peer = await asyncpg.connect(module_pg_schema.pg_dsn)
    sync_task: asyncio.Task[object] | None = None
    try:
        tx = peer.transaction()
        await tx.start()
        await peer.execute(
            renew_reservations_sql,
            renewed_worker,
            _LEASE,
            [],
        )
        sync_task = asyncio.create_task(sync_slots([res_reduced], module_pg_pool, schema=schema))
        await wait_for_condition(
            lambda: _another_backend_waits_on_a_lock(peer),
            description="the shrink's DELETE to park on the heartbeat's row lock",
            timeout=10.0,
        )
        await tx.commit()
        result = await asyncio.wait_for(sync_task, timeout=10.0)
    finally:
        if sync_task is not None and not sync_task.done():
            sync_task.cancel()
            with suppress(asyncio.CancelledError):
                await sync_task
        await peer.close()

    assert [i for _, i in result.deleted] == [2]
    assert [i for _, i in result.skipped_held] == [3]
    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT job_id, lease_expires_at > clock_timestamp() AS live, draining "
            f'FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
        )
    assert row is not None, "the shrink deleted a lease the heartbeat had renewed"
    assert row["job_id"] == renewed_job
    assert row["live"] is True
    assert row["draining"] is True, (
        "a lease the heartbeat renewed under the shrink survives, but the cap no "
        "longer covers its slot: it must be marked draining so its release cannot "
        "return the surplus capacity"
    )


async def test_an_expired_slot_reclaimed_under_the_sync_delete_is_deleted_once(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A reclaim committing under the shrink leaves a free row to delete.

    Both writers identify the same expired excess row. The reclaim clears it
    while holding its lock; the shrink's parked DELETE must then re-check the
    cleared row, delete it, and report exactly one deletion rather than a
    phantom held slot or a duplicate outcome.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_full = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_full.ensure_slots(module_pg_pool)
    res_reduced = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)

    lower_leases = []
    for _ in range(3):
        worker = new_uuid()
        lease = await res_full.acquire(new_uuid(), worker, module_pg_pool)
        lower_leases.append((lease, worker))
    expired_job = new_uuid()
    expired_slot = await res_full.acquire(expired_job, new_uuid(), module_pg_pool)
    assert expired_slot == 3
    for lease, worker in lower_leases:
        await res_full.release(lease, worker, module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
        )

    peer = await asyncpg.connect(module_pg_schema.pg_dsn)
    sync_task: asyncio.Task[object] | None = None
    try:
        tx = peer.transaction()
        await tx.start()
        reclaimed = await PostgresBackend.sweep_leaked_reservation_slots(peer, schema=schema)
        assert reclaimed >= 1
        reclaimed_row = await peer.fetchrow(
            f'SELECT job_id FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = 3",
            bucket,
        )
        assert reclaimed_row is not None and reclaimed_row["job_id"] is None, (
            "test premise: the sweep must clear this bucket's expired row before the shrink races it"
        )
        sync_task = asyncio.create_task(sync_slots([res_reduced], module_pg_pool, schema=schema))
        await wait_for_condition(
            lambda: _another_backend_waits_on_a_lock(peer),
            description="the shrink's DELETE to park on the reclaim's row lock",
            timeout=10.0,
        )
        await tx.commit()
        result = await asyncio.wait_for(sync_task, timeout=10.0)
    finally:
        if sync_task is not None and not sync_task.done():
            sync_task.cancel()
            with suppress(asyncio.CancelledError):
                await sync_task
        await peer.close()

    assert [i for _, i in result.deleted] == [2, 3]
    assert result.skipped_held == []
    async with module_pg_pool.acquire() as conn:
        indices = await conn.fetchval(
            f'SELECT array_agg(slot_index ORDER BY slot_index) FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1",
            bucket,
        )
    assert list(indices) == [0, 1]


async def test_sync_slots_under_acquire_release_churn_keeps_every_live_lease(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A shrink/grow loop beside two acquirer/releaser loops: every lease an
    acquirer holds stays its own row with a live lease for as long as it
    holds it (a deleted live lease is exactly what over-admission looks
    like), and the table settles to the last synced cap once churn stops.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res_full = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await res_full.ensure_slots(module_pg_pool)
    lost: list[str] = []
    acquired = 0

    async def sync_caps() -> None:
        for cap in (2, 4, 3, 4, 2, 4):
            resized = ConcurrencyReservation(name=bucket, slots=cap, lease=_LEASE, schema=schema)
            await sync_slots([resized], module_pg_pool, schema=schema)
            await asyncio.sleep(0)

    async def churn(rounds: int) -> None:
        nonlocal acquired
        for _ in range(rounds):
            job_id, worker_id = new_uuid(), new_uuid()
            try:
                lease = await res_full.acquire(job_id, worker_id, module_pg_pool)
            except ReservationUnavailable:
                await asyncio.sleep(0)
                continue
            acquired += 1
            async with module_pg_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f"SELECT job_id, lease_expires_at > now() AS live "
                    f'FROM "{schema}".reservation_slots '
                    "WHERE bucket_name = $1 AND slot_index = $2",
                    bucket,
                    int(lease),
                )
            if row is None or row["job_id"] != job_id or row["live"] is not True:
                lost.append(f"slot {int(lease)}")
            await res_full.release(lease, worker_id, module_pg_pool)

    await asyncio.gather(sync_caps(), churn(25), churn(25))

    assert acquired > 0, (
        "no acquirer ever won a slot, so the lease-safety assertion below proved "
        "nothing: every round was denied instead of racing the shrink"
    )
    assert lost == [], f"a shrink dropped live leases: {lost}"
    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT count(*) AS rows, "
            "count(*) FILTER (WHERE job_id IS NOT NULL) AS held "
            f'FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
    assert row is not None
    assert row["rows"] == 4, "the last sync's cap must be honoured once churn stops"
    assert row["held"] == 0, "every lease was released before this assertion"


# ── Release with wrong worker_id ───────────────────────────────────


async def test_release_wrong_worker_id(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Release with wrong worker_id - acquire with worker A, call
    release with worker B's UUID; UPDATE matches 0 rows; slot still held by
    A."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    worker_a = new_uuid()
    job_a = new_uuid()
    idx = await res.acquire(job_a, worker_a, module_pg_pool)
    assert idx == 0

    worker_b = new_uuid()
    await res.release(0, worker_b, module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT held_by_worker_id, job_id FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND slot_index = $2",
            bucket,
            0,
        )
    assert row is not None
    assert row["held_by_worker_id"] == worker_a
    assert row["job_id"] == job_a


# ── The mock-subtraction conversions (the fake arms' survivors) ────────


async def test_peek_counts_the_real_rows_after_acquires(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """peek() surfaces the row counts the real slots table holds: fresh
    (all free), after acquires (held counts), and the no-row default.

    (Converted from tests/test_ratelimit_reservation.py's fake arms in the
    mock-subtraction cure: the fakes answered a dict-configured row; this
    counts the real rows the acquire wrote.)"""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=6, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    fresh = await res.peek(pool=module_pg_pool)
    assert fresh == {"free_count": 6, "total_slots": 6, "held_count": 0}

    worker_id = new_uuid()
    first = await res.acquire(new_uuid(), worker_id, module_pg_pool)
    second = await res.acquire(new_uuid(), worker_id, module_pg_pool)
    assert {int(first), int(second)} == {0, 1}

    after = await res.peek(pool=module_pg_pool)
    assert after == {"free_count": 4, "total_slots": 6, "held_count": 2}

    await res.release(first, worker_id, module_pg_pool)
    released = await res.peek(pool=module_pg_pool)
    assert released == {"free_count": 5, "total_slots": 6, "held_count": 1}


async def test_peek_counts_a_free_draining_row_as_held_not_free(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A draining row is capacity the bucket is not offering even once its
    holder has released: peek() must count it held, not free.

    The state is the window a shrink leaves behind - a marked row whose
    holder released before the next reconcile deleted it. Counting it free
    would read the drain as capacity an operator could admit into."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()

    res = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET draining = true "
            "WHERE bucket_name = $1 AND slot_index = 0",
            bucket,
        )

    result = await res.peek(pool=module_pg_pool)
    assert result == {"free_count": 1, "held_count": 1, "total_slots": 2}


async def test_peek_never_touched_bucket_falls_back_to_defaults(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """peek() on a bucket whose slots were never allocated answers the
    empty aggregate - nothing allocated, nothing held. (The deleted fake
    arm claimed the defaults mirrored slots=6; the real aggregate says
    total_slots 0 until ensure_slots runs - the lie this conversion
    caught.)"""
    res = ConcurrencyReservation(
        name=_unique_name(), slots=6, lease=_LEASE, schema=module_pg_schema.schema_name
    )
    result = await res.peek(pool=module_pg_pool)
    assert result == {"free_count": 0, "total_slots": 0, "held_count": 0}


# ── sync_slots() checkout budget ───────────────────────────────────


class _StatementCountingConn:
    """A real connection behind a statement counter (the round-trip-budget claim)."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn
        self.statements = 0

    def _count(self) -> None:
        self.statements += 1

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        self._count()
        return await self._conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: object) -> Any:
        self._count()
        return await self._conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> Any:
        self._count()
        return await self._conn.fetchval(sql, *args)

    async def execute(self, sql: str, *args: object) -> str:
        self._count()
        return await self._conn.execute(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


class _CheckoutCountingPool:
    """A real pool behind an acquire and a per-checkout statement counter."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.acquires = 0
        self.statements = 0

    def acquire(self, timeout: float | None = None) -> object:
        self.acquires += 1
        source = self._pool.acquire() if timeout is None else self._pool.acquire(timeout=timeout)
        return self._counted(source)

    @asynccontextmanager
    async def _counted(self, source: Any) -> AsyncGenerator[_StatementCountingConn]:
        async with source as conn:
            proxy = _StatementCountingConn(conn)
            try:
                yield proxy
            finally:
                self.statements += proxy.statements


async def test_sync_slots_reconciles_a_whole_pass_on_one_checkout(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """One checkout serves every bucket in the pass.

    A per-reservation ``async with pool.acquire()`` paid the pool's
    release/reset round trip once per bucket on a cold startup path. Each
    statement is its own implicit transaction, so the connection can be held
    across the loop for free - and the reconcile's reports must not change.
    """
    schema = module_pg_schema.schema_name
    reservations = [
        ConcurrencyReservation(name=_unique_name(), slots=2, lease=_LEASE, schema=schema),
        ConcurrencyReservation(name=_unique_name(), slots=3, lease=_LEASE, schema=schema),
        ConcurrencyReservation(name=_unique_name(), slots=1, lease=_LEASE, schema=schema),
    ]
    counting = _CheckoutCountingPool(module_pg_pool)

    result = await sync_slots(reservations, counting, schema=schema)  # type: ignore[arg-type]  # Why: the counter forwards acquire to the real pool.

    assert counting.acquires == 1, f"one pass must cost one checkout, got {counting.acquires}"
    assert counting.statements == len(reservations), (
        "one reconcile per reservation, never a probe or a re-read on top of it: "
        f"{counting.statements} statements for {len(reservations)} reservations"
    )
    assert sorted((name, i) for name, i in result.inserted) == sorted(
        (res.name, i) for res in reservations for i in range(res.slots)
    )
    assert result.deleted == []
    assert result.skipped_held == []


async def test_sync_slots_empty_pass_does_not_check_out_a_connection(
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A worker with no reservations has no reconciliation work or DB dependency.

    Bootstrap calls ``sync_slots`` unconditionally with its own reservation
    list, which is commonly empty. Hoisting the checkout must preserve the
    old zero-work behaviour rather than adding an acquire and a spurious
    degraded-startup warning when PostgreSQL is unavailable.
    """
    counting = _CheckoutCountingPool(module_pg_pool)

    result = await sync_slots([], counting)  # type: ignore[arg-type]  # Why: the counter forwards acquire to the real pool.

    assert (result.inserted, result.deleted, result.skipped_held) == ([], [], [])
    assert counting.acquires == 0


# ── ensure_slots() static-boot churn ───────────────────────────────


async def test_a_static_boot_ensure_leaves_the_rows_untouched(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A static ``ensure_slots`` over static rows writes nothing.

    Every worker boot ensures its statically declared buckets, and the conflict
    arm's old unconditional ``DO UPDATE`` churned a dead tuple per row per boot
    on a fillfactor=70 table for a value that cannot change. The row's ``xmin``
    is the server's own record of whether it was rewritten.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    res = ConcurrencyReservation(name=bucket, slots=3, lease=_LEASE, schema=schema)
    await res.ensure_slots(module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        before = await conn.fetch(
            f'SELECT slot_index, xmin::text AS xmin FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    await res.ensure_slots(module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        after = await conn.fetch(
            f'SELECT slot_index, xmin::text AS xmin FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )

    assert [r["xmin"] for r in after] == [r["xmin"] for r in before], (
        "a static re-ensure rewrote rows it could not change"
    )


async def test_a_keyed_ensure_still_stamps_static_rows(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A keyed materialisation over static rows must still refresh their
    staleness: that ``last_used_at`` stamp is what keeps the fleet sweep from
    reaping a bucket a keyed registry now serves."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    static = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await static.ensure_slots(module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f"UPDATE \"{schema}\".reservation_slots SET last_used_at = now() - interval '1 day' "
            "WHERE bucket_name = $1",
            bucket,
        )
        stale = await conn.fetchval(
            f'SELECT max(last_used_at) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )

    keyed = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema, keyed=True)
    await keyed.ensure_slots(module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        refreshed = await conn.fetchval(
            f'SELECT max(last_used_at) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
        marks = await conn.fetch(
            f'SELECT keyed FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
    assert refreshed > stale, "the keyed ensure did not refresh the bucket's staleness stamp"
    assert [r["keyed"] for r in marks] == [False, False], (
        "a keyed re-materialisation over static rows must not flip their mark"
    )


# ── verify_reservation_slots() ─────────────────────────────────────
#
# The shapes a boot must accept versus refuse: a bucket whose desired rows are
# all present (held or not) is usable; the draining excess rows an active
# rolling shrink leaves behind are expected; a lost, draining, negative, or
# non-draining excess row is not.


async def _seed_slot_row(
    pool: asyncpg.Pool,
    schema: str,
    bucket: str,
    slot_index: int,
) -> None:
    """Insert one stray slot row directly - a shape no supported writer produces.

    ``ensure_slots``/``sync_slots`` can only materialise a well-formed bucket
    for a given cap, so the corrupted shapes verification must refuse (a stale
    non-draining excess row, a negative index) are seeded at the table, where a
    stale binary or a hand edit would leave them.
    """
    async with pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index) '  # Why: the fixture's validated schema name; the values are $N-bound.
            "VALUES ($1, $2)",
            bucket,
            slot_index,
        )


async def test_verify_reservation_slots_passes_for_a_materialised_bucket(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The ordinary boot shape - every desired row present and free - passes."""
    schema = module_pg_schema.schema_name
    reservation = ConcurrencyReservation(name=_unique_name(), slots=3, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)

    await verify_reservation_slots([reservation], module_pg_pool, schema=schema)


async def test_verify_reservation_slots_passes_while_desired_rows_are_held(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Held rows are usable capacity: verification checks a bucket's shape,
    never its occupancy, so a fully busy bucket must not fail boot."""
    schema = module_pg_schema.schema_name
    reservation = ConcurrencyReservation(name=_unique_name(), slots=3, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    for _ in range(3):
        await reservation.acquire(new_uuid(), new_uuid(), module_pg_pool)

    await verify_reservation_slots([reservation], module_pg_pool, schema=schema)


async def test_verify_reservation_slots_passes_during_a_live_rolling_shrink(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A real shrink below the in-flight count leaves held excess rows marked
    draining; that is the healthy state a rolling deploy boots into, so it
    must pass - the whole reason a raw ``count(*) = slots`` check crash-loops.
    """
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reserving = ConcurrencyReservation(name=bucket, slots=4, lease=_LEASE, schema=schema)
    await reserving.ensure_slots(module_pg_pool)
    for _ in range(4):
        await reserving.acquire(new_uuid(), new_uuid(), module_pg_pool)

    shrunk = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    sync_result = await sync_slots([shrunk], module_pg_pool, schema=schema)

    assert sorted(index for _, index in sync_result.skipped_held) == [2, 3]
    await verify_reservation_slots([shrunk], module_pg_pool, schema=schema)


async def test_verify_reservation_slots_reports_a_bucket_with_no_rows(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The silent boot failure this helper exists for: a reservation whose
    rows were never materialised denies every acquire while health stays green."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reservation = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots([reservation], module_pg_pool, schema=schema)

    assert raised.value.violations == (
        ReservationSlotShapeViolation(
            bucket_name=bucket, desired_slots=2, usable_slots=0, conflicting_slots=0
        ),
    )


async def test_verify_reservation_slots_reports_a_missing_desired_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """One desired index gone (the slot the acquire CTE can never hand out)
    is a violation even though the bucket's row count is only off by one."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reservation = ConcurrencyReservation(name=bucket, slots=3, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'DELETE FROM "{schema}".reservation_slots WHERE bucket_name = $1 AND slot_index = 1',  # Why: the fixture's validated schema name; the values are $N-bound.
            bucket,
        )

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots([reservation], module_pg_pool, schema=schema)

    assert raised.value.violations == (
        ReservationSlotShapeViolation(
            bucket_name=bucket, desired_slots=3, usable_slots=2, conflicting_slots=0
        ),
    )


async def test_verify_reservation_slots_reports_a_draining_desired_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A desired index marked draining is not capacity: the row exists but
    every acquire skips it, so the bucket silently runs a slot short."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reservation = ConcurrencyReservation(name=bucket, slots=3, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots SET draining = true '  # Why: the fixture's validated schema name; the values are $N-bound.
            "WHERE bucket_name = $1 AND slot_index = 2",
            bucket,
        )

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots([reservation], module_pg_pool, schema=schema)

    assert raised.value.violations == (
        ReservationSlotShapeViolation(
            bucket_name=bucket, desired_slots=3, usable_slots=2, conflicting_slots=0
        ),
    )


async def test_verify_reservation_slots_reports_a_non_draining_excess_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """An excess index above the cap that is still acquirable admits work the
    declared concurrency forbids: over-capacity, not a shrink."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reservation = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    await _seed_slot_row(module_pg_pool, schema, bucket, 2)

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots([reservation], module_pg_pool, schema=schema)

    assert raised.value.violations == (
        ReservationSlotShapeViolation(
            bucket_name=bucket, desired_slots=2, usable_slots=2, conflicting_slots=1
        ),
    )


async def test_verify_reservation_slots_reports_a_negative_slot_index(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A negative index is outside the desired range in the other direction:
    it is a stray row no acquire can reach and no reconcile writes."""
    schema = module_pg_schema.schema_name
    bucket = _unique_name()
    reservation = ConcurrencyReservation(name=bucket, slots=2, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    await _seed_slot_row(module_pg_pool, schema, bucket, -1)

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots([reservation], module_pg_pool, schema=schema)

    assert raised.value.violations == (
        ReservationSlotShapeViolation(
            bucket_name=bucket, desired_slots=2, usable_slots=2, conflicting_slots=1
        ),
    )


async def test_verify_reservation_slots_reports_every_violating_bucket_once(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """One pass names every broken bucket - and only those - in name order, so
    an operator sees the whole repair list from a single boot refusal."""
    schema = module_pg_schema.schema_name
    healthy = ConcurrencyReservation(
        name=f"{_unique_name()}_healthy", slots=1, lease=_LEASE, schema=schema
    )
    missing_rows = ConcurrencyReservation(
        name=f"{_unique_name()}_missing", slots=2, lease=_LEASE, schema=schema
    )
    excess_row = ConcurrencyReservation(
        name=f"{_unique_name()}_excess", slots=1, lease=_LEASE, schema=schema
    )
    await healthy.ensure_slots(module_pg_pool)
    await excess_row.ensure_slots(module_pg_pool)
    await _seed_slot_row(module_pg_pool, schema, excess_row.name, 3)

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots(
            [missing_rows, excess_row, healthy], module_pg_pool, schema=schema
        )

    reported = [
        (
            violation.bucket_name,
            violation.desired_slots,
            violation.usable_slots,
            violation.conflicting_slots,
        )
        for violation in raised.value.violations
    ]
    assert reported == sorted(
        [
            (excess_row.name, 1, 1, 1),
            (missing_rows.name, 2, 0, 0),
        ]
    ), "the refusal must list every broken bucket once, in bucket-name order"


async def test_verify_reservation_slots_deduplicates_a_shared_reservation(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The same bucket requested twice (declared by a vanilla actor and a
    workflow node) verifies once: a repeated target would multiply the joined
    row counts and fail a healthy bucket."""
    schema = module_pg_schema.schema_name
    reservation = ConcurrencyReservation(name=_unique_name(), slots=2, lease=_LEASE, schema=schema)
    await reservation.ensure_slots(module_pg_pool)
    counting = _CheckoutCountingPool(module_pg_pool)

    await verify_reservation_slots(
        [reservation, reservation],
        counting,
        schema=schema,  # type: ignore[arg-type]  # Why: the counter forwards acquire to the real pool.
    )

    assert (counting.acquires, counting.statements) == (1, 1)


async def test_verify_reservation_slots_checks_the_whole_pass_in_one_query(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Every requested bucket rides one set-based statement: a startup check
    over many reservations must not pay a round trip per reservation."""
    schema = module_pg_schema.schema_name
    reservations = [
        ConcurrencyReservation(name=_unique_name(), slots=slots, lease=_LEASE, schema=schema)
        for slots in (1, 2, 3)
    ]
    for reservation in reservations:
        await reservation.ensure_slots(module_pg_pool)
    counting = _CheckoutCountingPool(module_pg_pool)

    await verify_reservation_slots(reservations, counting, schema=schema)  # type: ignore[arg-type]  # Why: the counter forwards acquire to the real pool.

    assert (counting.acquires, counting.statements) == (1, 1)


async def test_verify_reservation_slots_times_out_on_a_wedged_slot_table(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A lock held on the slot table (an operator's DDL, a wedged peer) must
    not park the caller past its bound, and the timed-out checkout is released
    with the pool still usable. The lock holder uses another pool so the
    verifier checks out its sole connection and blocks in the query itself;
    retaining that checkout would make the final verification fail."""
    schema = module_pg_schema.schema_name
    reservation = ConcurrencyReservation(name=_unique_name(), slots=2, lease=_LEASE, schema=schema)
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    try:
        await reservation.ensure_slots(pool)

        async with module_pg_pool.acquire() as locker:
            transaction = locker.transaction()
            await transaction.start()
            try:
                await locker.execute(
                    f'LOCK TABLE "{schema}".reservation_slots IN ACCESS EXCLUSIVE MODE'  # Why: the fixture's validated schema name; the statement carries no values.
                )
                with pytest.raises(TimeoutError):
                    await verify_reservation_slots([reservation], pool, schema=schema, timeout=0.2)
            finally:
                await transaction.rollback()

        await verify_reservation_slots([reservation], pool, schema=schema, timeout=5)
    finally:
        pool.terminate()


# ── the authority fence: a stale read reconciles nothing ───────────────


async def test_a_queue_cap_reconcile_reports_a_stale_read_and_writes_nothing(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """A reconcile whose requested slot count disagrees with the stored budget
    writes nothing and names itself in ``stale_buckets``: the caller must re-read
    rather than acquire against capacity the database refused. A bucket no
    ``queues`` row fences is never stale."""
    schema = module_pg_schema.schema_name
    queue = _unique_name()
    bucket = queue_concurrency_reservation_name(queue)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, 2)',  # Why: the fixture's validated schema name; values are bound.
        queue,
    )

    stale = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=5)], schema=schema
    )

    assert stale.stale_buckets == frozenset({bucket})
    assert (stale.inserted, stale.deleted, stale.skipped_held) == ([], [], [])
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
        == 0
    ), "a refused reconcile must not write rows"

    matched = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=2)], schema=schema
    )

    assert matched.stale_buckets == frozenset()
    assert len(matched.inserted) == 2

    static = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=_unique_name(), slots=1)], schema=schema
    )

    assert static.stale_buckets == frozenset(), (
        "a bucket no queues row fences cannot be stale: its configured count is its own authority"
    )


async def test_a_stale_queue_cap_drain_cannot_remove_a_replacement_cap(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """A clear read before a re-cap must not drain the replacement's slots.

    The worker's refresh can read a cleared cap, then an operator can restore a
    positive cap before the worker's drain runs. The drain is stale at that
    point: it must report the bucket and leave the replacement rows usable.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_name()
    bucket = queue_concurrency_reservation_name(queue)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, 2)',  # Why: the fixture's validated schema name; values are bound.
        queue,
    )
    replacement = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=2)], schema=schema
    )
    assert len(replacement.inserted) == 2

    stale = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget.drained(bucket)], schema=schema
    )

    assert stale.stale_buckets == frozenset({bucket})
    assert (stale.deleted, stale.skipped_held) == ([], [])
    rows = await clean_pg_conn.fetch(
        f'SELECT slot_index, draining FROM "{schema}".reservation_slots '
        "WHERE bucket_name = $1 ORDER BY slot_index",
        bucket,
    )
    assert [(int(row["slot_index"]), row["draining"]) for row in rows] == [
        (0, False),
        (1, False),
    ]


async def test_a_partition_reconcile_measures_the_per_partition_budget(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """One statement covers both internal namespaces: a partition bucket is
    measured against ``max_concurrent_per_key``, never the queue-wide
    ``max_concurrent``."""
    schema = module_pg_schema.schema_name
    queue = _unique_name()
    bucket = queue_partition_bucket_name(queue, "tenant-a")
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent, max_concurrent_per_key) '  # Why: the fixture's validated schema name; values are bound.
        "VALUES ($1, 'round_robin', 4, 3)",
        queue,
    )

    matched = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=3, keyed=True)], schema=schema
    )
    assert matched.stale_buckets == frozenset()
    assert len(matched.inserted) == 3, (
        "a partition reconciles against max_concurrent_per_key, never the queue "
        "cap (a 4-slot cap must not admit a 4th partition slot)"
    )

    stale = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=4, keyed=True)], schema=schema
    )
    assert stale.stale_buckets == frozenset({bucket})


@pytest.mark.parametrize("retire", ["clear", "strict_fifo", "deleted"])
async def test_a_zero_slot_partition_drain_stays_authorized(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    clean_pg_conn: asyncpg.Connection,
    retire: str,
) -> None:
    """A retired bucket must always be able to hand its rows back: the
    zero-slot drain is authorized after the budget is cleared, after the mode is
    flipped to strict-FIFO (which itself requires the cap cleared first), and
    after the queue row is deleted."""
    schema = module_pg_schema.schema_name
    queue = _unique_name()
    bucket = queue_partition_bucket_name(queue, "tenant-a")
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '  # Why: the fixture's validated schema name; values are bound.
        "VALUES ($1, 'round_robin', 3)",
        queue,
    )
    grown = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=3, keyed=True)], schema=schema
    )
    assert len(grown.inserted) == 3

    if retire == "clear":
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent_per_key = NULL WHERE name = $1',
            queue,
        )
    elif retire == "strict_fifo":
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent_per_key = NULL, mode = $2 '
            "WHERE name = $1",
            queue,
            "strict_fifo",
        )
    else:
        await clean_pg_conn.execute(
            f'DELETE FROM "{schema}".queues WHERE name = $1',
            queue,
        )

    drain = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget.drained(bucket)], schema=schema
    )

    assert drain.stale_buckets == frozenset(), (
        f"a zero-slot drain must stay authorized after {retire!r}: a retired "
        "bucket has to be able to hand its rows back"
    )
    assert len(drain.deleted) + len(drain.skipped_held) == 3


async def test_a_zero_slot_partition_drain_ignores_the_current_budget(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Draining is always safe, including when an operator re-caps the queue
    between a worker's retirement read and its drain. The drain must not be
    mistaken for a stale positive-cap materialization."""
    schema = module_pg_schema.schema_name
    queue = _unique_name()
    bucket = queue_partition_bucket_name(queue, "tenant-a")
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '
        "VALUES ($1, 'round_robin', 2)",
        queue,
    )
    await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget(name=bucket, slots=2, keyed=True)], schema=schema
    )

    drain = await sync_slots_with_conn(
        module_pg_pool, [SlotSyncTarget.drained(bucket)], schema=schema
    )

    assert drain.stale_buckets == frozenset()
    assert len(drain.deleted) == 2
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
        == 0
    )


# ── releasing through the pool that replaced a closed one ───────────


async def test_release_after_the_acquisition_pool_closes_uses_the_live_pool(
    module_pg_schema: ModulePgSchema,
) -> None:
    """A credential reload that closes the acquisition-time pool must not strand
    a held slot or its spent token.

    The admission runs on one pool, that pool is closed while the handles are
    still held (the hot-reload shape), and both releases then run against the
    replacement pool: the reservation slot frees, the token refund lands, no
    ``ratelimit-rollback-failure`` is logged, and a second job is admitted
    immediately.
    """
    schema = module_pg_schema.schema_name
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema}
    )
    old_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn)
    new_pool: asyncpg.Pool | None = None
    try:
        new_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn)
        bucket = queue_concurrency_reservation_name(_unique_name())
        reservation = ConcurrencyReservation(name=bucket, slots=1, lease=_LEASE, schema=schema)
        await reservation.ensure_slots(old_pool)
        token_bucket = TokenBucket(
            name=_unique_name(), capacity=2.0, refill_per_second=0.0, backend="postgres"
        )
        registry = RateLimitRegistry()
        registry.register_queue_cap_reservation(reservation)
        registry.register(token_bucket)

        acquired = await registry.acquire_for_actor(
            rate_limits=[token_bucket.name],
            reservations=[bucket],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            pg_pool=old_pool,
            settings=settings,
        )
        token_handle = next(handle for handle in acquired if isinstance(handle, RateLimitHandle))
        spent = await token_bucket.peek(pg_pool=old_pool, settings=settings)
        assert spent.tokens_remaining == 1.0

        await old_pool.close()

        with structlog.testing.capture_logs() as logs:
            await token_handle.release(pg_pool=new_pool)
            await registry.release_for_actor(acquired, pg_pool=new_pool)

        assert [event for event in logs if event["event"] == "ratelimit-rollback-failure"] == []
        restored = await token_bucket.peek(pg_pool=new_pool, settings=settings)
        assert restored.tokens_remaining == 2.0
        assert await reservation.peek(new_pool) == {
            "free_count": 1,
            "total_slots": 1,
            "held_count": 0,
        }

        next_job = await registry.acquire_for_actor(
            rate_limits=[],
            reservations=[bucket],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            pg_pool=new_pool,
            settings=settings,
        )
        assert isinstance(next_job[0], ReservationHandle)
        await registry.release_for_actor(next_job, pg_pool=new_pool)
    finally:
        for pool in (new_pool, old_pool):
            if pool is not None and not pool.is_closing():
                await pool.close()
