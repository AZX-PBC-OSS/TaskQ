# ruff: noqa: S608  # Why: every schema name is a test-local identifier; every value is $-bound.

"""Behavioral regression pins for reservation_slots NULL-lease and partial-reclaim semantics.

Covers the five defects across PostgreSQL and the in-memory twins:
1. ``_SWEEP_IDLE_KEYED_SLOTS_SQL``:
   - SQL 3-valued logic in ``bool_and(...)`` deleting a multi-slot keyed bucket
     that holds a NULL-leased slot alongside a free slot;
   - pre-LIMIT starvation when >= batch_size long-held keyed buckets sit ahead
     of a genuine dead orphan;
   - non-canonical lock order in ``locked`` causing ``40P01`` deadlocks against
     canonical ``(bucket_name, slot_index)`` ordering;
   - the outer ``DELETE`` joining on ``ctid`` captured before a concurrent
     ``_SWEEP_4_SQL`` release moved a locked tuple, so only the unmoved sibling
     rows are deleted from an approved bucket.
2. Worker pending-reclaim drain (``_RECLAIM_SLICE_DELETE_SQL_TEMPLATE`` and
   ``_RECLAIM_SLICE_EXISTING_SQL_TEMPLATE``):
   - per-row deletion shrinking a multi-slot bucket while another slot is held
     (live worker lease, NULL-leased hold, or concurrent acquire row lock);
   - pending-reclaim rotation churning forever on buckets surviving solely for
     non-worker-leased (``held_by_worker_id IS NULL``) rows.
3. ``ConcurrencyReservation.peek()``:
   - excluding ``job_id IS NOT NULL AND lease_expires_at IS NULL`` from
     ``held_count`` so ``free_count + held_count != total_slots``.
4. Dispatch ``reservation_holdings`` static headroom (PG + InMemory twin):
   - folding non-worker-leased holds (``held_by_worker_id IS NULL``) into
     per-actor static headroom and starving unrelated actor rows.
5. Heartbeat ``UPDATE_RESERVATION_LEASES_SQL_TEMPLATE`` (PG + InMemory twin):
   - stamping ``lease_expires_at`` onto non-worker-leased rows
     (``held_by_worker_id IS NULL``) whose ``job_id`` matches a running job.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_base62, new_uuid
from taskq.backend._sweeps import sweep_idle_keyed_rows, sweep_leaked_reservation_slots
from taskq.migrate import apply_pending
from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import (
    _ACQUIRE_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: drives the real production acquire statement inside a held-open transaction to test the concurrent lock interleaving.
    _ENSURE_SLOTS_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: holds the real keyed materialisation open to race a static sync's conflict handling.
    ConcurrencyReservation,
    SyncResult,
    sync_slots,
)
from taskq.settings import WorkerSettings
from taskq.testing._slots import _SlotState
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import pg_backend_on_throwaway_schema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.pg import create_running_job, create_worker
from tests._fleet import open_fleet
from tests._heartbeat_budget import assert_state_heartbeat_budget

_HORIZON = timedelta(hours=1)
_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=30)

#: The slot reconcile statement's opening text: its identity in
#: ``pg_stat_activity`` when it blocks on a concurrent writer. The INSERT arm
#: that takes the conflicting lock sits well past the default
#: ``track_activity_query_size``, and several other statements touch the same
#: table, so the statement's own first line is the marker.
_RECONCILE_SQL_MARKER = "WITH authority AS%"


class _SessionPayload(BaseModel):
    session_id: str


def _unique_schema(prefix: str) -> str:
    return f"{prefix}_{new_base62()}".lower()


async def _init_schema(pg_dsn: str, schema: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()


async def _drop_schema(pg_dsn: str, schema: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


def _settings(pg_dsn: str, schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": schema},
        validate=False,
    )


def _keyed_res_ref(base_name: str, *, slots: int) -> KeyedReservationRef:
    return KeyedReservationRef.typed(
        _SessionPayload,
        base_name=base_name,
        key_fn=lambda p: p.session_id,
        slots=slots,
        lease=timedelta(minutes=10),
    )


# ── Fleet sweep: NULL-lease truth tables ────────────────────────────────


@pytest.mark.integration
async def test_fleet_sweep_vetoes_multi_slot_keyed_bucket_with_null_lease_hold(
    pg_dsn: str,
) -> None:
    """A multi-slot keyed bucket with one NULL-leased hold and one free slot
    must survive ``sweep_idle_keyed_rows`` whole (SQL ``bool_and`` ignores
    NULL inputs unless ``lease_expires_at IS NOT NULL`` is explicit)."""
    schema = _unique_schema("rs_null_3vl")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        bucket = "null-lease-3vl:s1"
        res = ConcurrencyReservation(
            name=bucket,
            slots=2,
            lease=timedelta(seconds=30),
            schema=schema,
            keyed=True,
        )
        await res.ensure_slots(pool)

        holder_job_id = new_uuid()
        async with pool.acquire() as conn:
            # Slot 0: held with job_id IS NOT NULL and lease_expires_at IS NULL
            # (non-worker-leased hold). Slot 1 remains free (job_id IS NULL).
            # Both rows are aged past the idle horizon.
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp() - interval '2 hours', "
                "    lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                holder_job_id,
                bucket,
            )
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET last_used_at = clock_timestamp() - interval '2 hours' "
                "WHERE bucket_name = $1",
                bucket,
            )

            deleted = await sweep_idle_keyed_rows(
                conn, schema=schema, horizon=_HORIZON, batch_size=256
            )
            remaining = await conn.fetch(
                f'SELECT slot_index, job_id FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 ORDER BY slot_index",
                bucket,
            )

        assert deleted == 0, (
            f"sweep_idle_keyed_rows deleted {deleted} rows of a live multi-slot "
            "keyed bucket carrying a NULL-leased hold"
        )
        assert len(remaining) == 2, (
            f"expected both slot rows to survive whole, found {len(remaining)}"
        )
        assert remaining[0]["job_id"] == holder_job_id
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_fleet_sweep_reclaimable_bool_and_vetoes_concurrent_null_lease_hold(
    pg_dsn: str,
) -> None:
    """Even when a multi-slot bucket is all-free when ``stale`` runs (passing
    the pre-LIMIT anti-join), a NULL-leased hold committed before ``locked``
    acquires the row lock must still veto deletion in ``reclaimable``'s
    ``HAVING bool_and(...)`` — proving the 3VL fix independently of ``stale``."""
    schema = _unique_schema("rs_null_3vl_race")
    await _init_schema(pg_dsn, schema)
    conn_writer = await asyncpg.connect(pg_dsn)
    conn_sweep = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    try:
        bucket = "null-lease-3vl-race:s1"
        await conn_writer.execute(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, keyed, last_used_at) "
            "VALUES ($1, 0, true, clock_timestamp() - interval '2 hours'), "
            "       ($1, 1, true, clock_timestamp() - interval '2 hours')",
            bucket,
        )
        sweep_pid = await conn_sweep.fetchval("SELECT pg_backend_pid()")
        holder_job_id = new_uuid()

        async with conn_writer.transaction():
            # Uncommitted NULL-leased hold on slot 0 (leaving last_used_at
            # stale and slot 1 free). Invisible to stale's snapshot, so the
            # bucket enters stale and blocks on slot 0 inside locked.
            await conn_writer.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp() - interval '2 hours', "
                "    lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                holder_job_id,
                bucket,
            )

            sweep_task = asyncio.create_task(
                sweep_idle_keyed_rows(conn_sweep, schema=schema, horizon=_HORIZON, batch_size=256)
            )
            for _ in range(250):
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid = $1 AND wait_event_type = 'Lock'",
                    sweep_pid,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("sweep session never blocked on slot 0 row lock")

        # Commit lands the NULL-leased hold; EPQ re-reads slot 0 inside locked
        # and reclaimable's bool_and(...) must veto the entire 2-slot bucket.
        deleted = await sweep_task
        remaining = await conn_writer.fetch(
            f'SELECT slot_index, job_id FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )

        assert deleted == 0, (
            f"reclaimable HAVING bool_and(...) deleted {deleted} rows of a "
            "multi-slot bucket whose concurrent NULL-leased hold committed "
            "between stale and locked"
        )
        assert len(remaining) == 2
        assert remaining[0]["job_id"] == holder_job_id
    finally:
        await conn_probe.close()
        await conn_sweep.close()
        await conn_writer.close()
        await _drop_schema(pg_dsn, schema)


# ── Fleet sweep: pre-LIMIT starvation ───────────────────────────────────


@pytest.mark.integration
async def test_fleet_sweep_reclaims_orphan_behind_100_plus_long_held_buckets(
    pg_dsn: str,
) -> None:
    """100+ long-held keyed buckets older than the freshness horizon must not
    fill ``LIMIT $2`` and starve a genuine dead orphan sorted behind them."""
    schema = _unique_schema("rs_null_starve")
    await _init_schema(pg_dsn, schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        batch_size = 100
        long_held_count = 105

        # 105 long-held keyed buckets aged 3h (older than the dead orphan):
        # 60 worker-leased with live future lease_expires_at, 45 NULL-leased.
        for i in range(long_held_count):
            bucket = f"held-bucket:{i:04d}"
            if i < 60:
                await conn.execute(
                    f'INSERT INTO "{schema}".reservation_slots '
                    "(bucket_name, slot_index, job_id, held_by_worker_id, "
                    " acquired_at, lease_expires_at, keyed, last_used_at) "
                    "VALUES ($1, 0, $2, $3, "
                    " clock_timestamp() - interval '3 hours', "
                    " clock_timestamp() + interval '10 minutes', "
                    " true, clock_timestamp() - interval '3 hours')",
                    bucket,
                    new_uuid(),
                    new_uuid(),
                )
            else:
                await conn.execute(
                    f'INSERT INTO "{schema}".reservation_slots '
                    "(bucket_name, slot_index, job_id, held_by_worker_id, "
                    " acquired_at, lease_expires_at, keyed, last_used_at) "
                    "VALUES ($1, 0, $2, NULL, "
                    " clock_timestamp() - interval '3 hours', NULL, "
                    " true, clock_timestamp() - interval '3 hours')",
                    bucket,
                    new_uuid(),
                )

        # Genuine dead-worker orphan aged 2h (past 1h horizon, but newer than
        # all 105 long-held buckets so it sorts AFTER them in ORDER BY min(last_used_at)).
        orphan = "dead-orphan:target"
        await conn.execute(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, keyed, last_used_at) "
            "VALUES ($1, 0, true, clock_timestamp() - interval '2 hours'), "
            "       ($1, 1, true, clock_timestamp() - interval '2 hours')",
            orphan,
        )

        deleted = await sweep_idle_keyed_rows(
            conn, schema=schema, horizon=_HORIZON, batch_size=batch_size
        )
        orphan_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            orphan,
        )
        held_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots '
            "WHERE bucket_name LIKE 'held-bucket:%'"
        )

        assert orphan_rows == 0, (
            f"genuine dead orphan behind {long_held_count} long-held buckets "
            f"was starved behind LIMIT {batch_size} ({orphan_rows} orphan rows remain, "
            f"deleted={deleted})"
        )
        assert deleted == 2
        assert held_rows == long_held_count
    finally:
        await conn.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_fleet_sweep_mixed_static_buckets_do_not_starve_orphans(
    pg_dsn: str,
) -> None:
    """Buckets permanently vetoed by a static sibling must not fill the
    pre-LIMIT window and starve genuinely reclaimable keyed orphans."""
    schema = _unique_schema("rs_mixed_starve")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        mixed_buckets = [f"mixed-static:{i}" for i in range(3)]
        for bucket in mixed_buckets:
            # A smaller static ensure over a keyed bucket updates only slot 0;
            # slot 1 keeps its keyed mark. This cross-process config collision
            # needs no direct row editing or out-of-band fixture API.
            keyed = ConcurrencyReservation(
                name=bucket, slots=2, lease=timedelta(minutes=5), schema=schema, keyed=True
            )
            await keyed.ensure_slots(pool)
            static = ConcurrencyReservation(
                name=bucket, slots=1, lease=timedelta(minutes=5), schema=schema
            )
            await static.ensure_slots(pool)

        orphan = "mixed-static-orphan"
        async with pool.acquire() as conn:
            for bucket in mixed_buckets:
                marks = await conn.fetchrow(
                    f"SELECT bool_and(keyed) AS all_keyed, bool_or(keyed) AS any_keyed "
                    f'FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                    bucket,
                )
                assert marks is not None
                assert marks["all_keyed"] is False and marks["any_keyed"] is True, (
                    f"fixture broken: {bucket} is not a mixed keyed/static bucket"
                )
            for bucket in mixed_buckets:
                await conn.execute(
                    f'UPDATE "{schema}".reservation_slots '
                    "SET last_used_at = clock_timestamp() - interval '3 hours' "
                    "WHERE bucket_name = $1",
                    bucket,
                )
            await conn.execute(
                f'INSERT INTO "{schema}".reservation_slots '
                "(bucket_name, slot_index, keyed, last_used_at) "
                "VALUES ($1, 0, true, clock_timestamp() - interval '2 hours'), "
                "       ($1, 1, true, clock_timestamp() - interval '2 hours')",
                orphan,
            )

            deleted = await sweep_idle_keyed_rows(
                conn, schema=schema, horizon=_HORIZON, batch_size=len(mixed_buckets)
            )
            orphan_rows = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                orphan,
            )
            mixed_rows = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = ANY($1)',
                mixed_buckets,
            )

        assert orphan_rows == 0, (
            "mixed keyed/static buckets that reclaimable must veto filled every "
            f"pre-LIMIT slot; the genuine orphan survived (deleted={deleted})"
        )
        assert deleted == 2
        assert mixed_rows == 6, "the static sibling must still veto each mixed bucket whole"
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


# ── Fleet sweep: canonical lock order ───────────────────────────────────


@pytest.mark.integration
async def test_fleet_sweep_locks_in_canonical_bucket_slot_order_without_deadlock(
    pg_dsn: str,
) -> None:
    """``_SWEEP_IDLE_KEYED_SLOTS_SQL`` must lock rows in canonical
    ``(bucket_name, slot_index)`` order so it cannot ``40P01``-deadlock with a
    concurrent writer locking buckets in canonical order."""
    schema = _unique_schema("rs_null_lockord")
    await _init_schema(pg_dsn, schema)
    conn_writer = await asyncpg.connect(pg_dsn)
    conn_sweep = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    try:
        # Insert b_z FIRST with an OLDER last_used_at (3h) so both heap-TID
        # order and stale's ORDER BY min(last_used_at) emit b_z BEFORE b_a.
        await conn_writer.execute(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, keyed, last_used_at) "
            "VALUES ('b_z', 0, true, clock_timestamp() - interval '3 hours')"
        )
        await conn_writer.execute(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, keyed, last_used_at) "
            "VALUES ('b_a', 0, true, clock_timestamp() - interval '2 hours')"
        )

        sweep_pid = await conn_sweep.fetchval("SELECT pg_backend_pid()")

        async with conn_writer.transaction():
            await conn_writer.execute("SET LOCAL deadlock_timeout = '50ms'")
            # Writer acquires locks in canonical order: b_a first, then b_z.
            await conn_writer.execute(
                f'SELECT 1 FROM "{schema}".reservation_slots '
                "WHERE bucket_name = 'b_a' AND slot_index = 0 FOR UPDATE"
            )

            sweep_task = asyncio.create_task(
                sweep_idle_keyed_rows(conn_sweep, schema=schema, horizon=_HORIZON, batch_size=256)
            )

            # Wait until the sweep session is blocked on a row lock (b_a).
            # If the sweep lacked canonical ORDER BY, it already locked b_z
            # first and is now waiting on b_a; our canonical lock of b_z below
            # then closes the cycle (40P01). With canonical ORDER BY, the sweep
            # blocks on b_a BEFORE touching b_z, so our lock of b_z succeeds.
            for _ in range(250):
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid = $1 AND wait_event_type = 'Lock'",
                    sweep_pid,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("sweep session never blocked on b_a row lock")

            # Writer now takes the second lock in canonical order (b_z), then
            # commits without changing either row's eligibility.
            await conn_writer.execute(
                f'SELECT 1 FROM "{schema}".reservation_slots '
                "WHERE bucket_name = 'b_z' AND slot_index = 0 FOR UPDATE"
            )

        deleted = await sweep_task
        assert deleted == 2
    finally:
        await conn_probe.close()
        await conn_sweep.close()
        await conn_writer.close()
        await _drop_schema(pg_dsn, schema)


# ── Fleet sweep: moved tuples and primary-key deletion ─────────────────


@pytest.mark.integration
async def test_fleet_sweep_deletes_bucket_whole_when_a_concurrent_release_moves_a_row(
    pg_dsn: str,
) -> None:
    """A concurrent ``sweep_leaked_reservation_slots`` (``_SWEEP_4_SQL``) that
    releases an expired hold between ``stale`` and ``locked`` moves the tuple
    without refreshing ``last_used_at``; the outer DELETE must still remove the
    bucket whole, so it cannot join on the ``ctid`` captured before the move."""
    schema = _unique_schema("rs_null_moved")
    await _init_schema(pg_dsn, schema)
    conn_writer = await asyncpg.connect(pg_dsn)
    conn_sweep = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    try:
        bucket = "moved-tuple:s1"
        await conn_writer.execute(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            " lease_expires_at, keyed, last_used_at) "
            "VALUES ($1, 0, $2, $3, clock_timestamp() - interval '2 hours', "
            "        clock_timestamp() - interval '30 minutes', true, "
            "        clock_timestamp() - interval '2 hours'), "
            "       ($1, 1, NULL, NULL, NULL, NULL, true, "
            "        clock_timestamp() - interval '2 hours')",
            bucket,
            new_uuid(),
            new_uuid(),
        )
        sweep_pid = await conn_sweep.fetchval("SELECT pg_backend_pid()")

        async with conn_writer.transaction():
            # Uncommitted release of slot 0's expired hold. The UPDATE moves
            # the tuple and leaves `last_used_at` stale, so the bucket is
            # all-free and stale by the time the fleet sweep re-reads it.
            released = await sweep_leaked_reservation_slots(conn_writer, schema=schema)
            assert released == 1, f"fixture broken: the release sweep freed {released} rows"

            sweep_task = asyncio.create_task(
                sweep_idle_keyed_rows(conn_sweep, schema=schema, horizon=_HORIZON, batch_size=256)
            )
            for _ in range(250):
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid = $1 AND wait_event_type = 'Lock'",
                    sweep_pid,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("fleet sweep never blocked on slot 0's row lock")

        # Exiting the transaction commits the release: EPQ re-reads slot 0 at
        # its moved tuple, reclaimable approves the all-free bucket, and the
        # DELETE must remove both rows.
        deleted = await sweep_task
        remaining = await conn_writer.fetch(
            f'SELECT slot_index FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )

        assert [row["slot_index"] for row in remaining] == [], (
            "the outer DELETE joined on a ctid captured before a concurrent "
            f"release moved slot 0, so it deleted only the unmoved sibling: deleted={deleted}, "
            f"surviving slot rows={[row['slot_index'] for row in remaining]}"
        )
        assert deleted == 2
    finally:
        await conn_probe.close()
        await conn_sweep.close()
        await conn_writer.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_fleet_sweep_does_not_partially_delete_a_concurrently_growing_bucket(
    pg_dsn: str,
) -> None:
    """A cross-process static owner's real ``sync_slots`` growth racing the
    sweep must not strand only its newly inserted high-index rows after the
    sweep deletes the former keyed bucket's older siblings."""
    schema = _unique_schema("rs_growing_bucket")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_writer = await asyncpg.connect(pg_dsn)
    conn_sweep = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    sweep_task: asyncio.Task[int] | None = None
    sync_task: asyncio.Task[SyncResult] | None = None
    try:
        bucket = "growing-bucket:s1"
        reservation = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=5), schema=schema, keyed=True
        )
        await reservation.ensure_slots(pool)
        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET last_used_at = clock_timestamp() - interval '2 hours' "
                "WHERE bucket_name = $1",
                bucket,
            )

        sweep_pid = await conn_sweep.fetchval("SELECT pg_backend_pid()")
        async with conn_writer.transaction():
            # Hold one existing row so the sweep's locking read has taken its
            # statement snapshot but cannot finish before the growth commits.
            await conn_writer.execute(
                f'SELECT 1 FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 AND slot_index = 0 FOR UPDATE",
                bucket,
            )
            sweep_task = asyncio.create_task(
                sweep_idle_keyed_rows(conn_sweep, schema=schema, horizon=_HORIZON, batch_size=256)
            )
            for _ in range(250):
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid = $1 AND wait_event_type = 'Lock'",
                    sweep_pid,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("fleet sweep never blocked on the existing slot row")

            # The grower's full-set upsert waits on the same existing row;
            # releasing the fixture lock lets either side go first safely.
            grown = ConcurrencyReservation(
                name=bucket, slots=4, lease=timedelta(minutes=5), schema=schema
            )
            sync_task = asyncio.create_task(sync_slots([grown], pool, schema=schema))
            for _ in range(250):
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                    "  AND query LIKE $1",
                    _RECONCILE_SQL_MARKER,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("static growth never waited on the existing slot row")

        deleted = await sweep_task
        sweep_task = None
        await sync_task
        sync_task = None
        remaining = await conn_writer.fetch(
            f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )

        assert deleted in (0, 2)
        assert len(remaining) == 4, (
            "the grower and sweep did not serialise into a complete static bucket: "
            f"deleted={deleted}, surviving slot rows={[row['slot_index'] for row in remaining]}"
        )
        assert all(not row["keyed"] for row in remaining)
    finally:
        if sweep_task is not None:
            sweep_task.cancel()
            await asyncio.gather(sweep_task, return_exceptions=True)
        if sync_task is not None:
            sync_task.cancel()
            await asyncio.gather(sync_task, return_exceptions=True)
        await conn_probe.close()
        await conn_sweep.close()
        await conn_writer.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


# ── Worker drain: whole-bucket deletion and ownership ──────────────────


@pytest.mark.integration
async def test_worker_pending_reclaim_preserves_multi_slot_bucket_capacity_when_held(
    pg_dsn: str,
) -> None:
    """``drain_pending_reservation_reclaims`` must delete a bucket whole or not
    at all — never deleting free slots out of a multi-slot bucket while another
    slot is live-held (either worker-leased or NULL-leased)."""
    schema = _unique_schema("rs_reclaim_whole")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)

        # Bucket 1: 3-slot keyed bucket with slot 0 held by a live worker lease.
        ref_worker = _keyed_res_ref("reclaim-worker", slots=3)
        handles_worker = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_worker],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        assert len(handles_worker) == 1
        bucket_worker = "reclaim-worker:s1"

        # Bucket 2: 3-slot keyed bucket with slot 0 held by a NULL-leased hold.
        ref_null = _keyed_res_ref("reclaim-null", slots=3)
        handles_null = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_null],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles_null)
        bucket_null = "reclaim-null:s1"
        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                new_uuid(),
                bucket_null,
            )

        # Bucket 3 (control): 3-slot keyed bucket, completely free.
        ref_idle = _keyed_res_ref("reclaim-idle", slots=3)
        handles_idle = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_idle],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles_idle)
        bucket_idle = "reclaim-idle:s1"

        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 3
        await reg.drain_pending_reservation_reclaims(pool)

        async with pool.acquire() as conn:
            worker_rows = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket_worker,
            )
            null_rows = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket_null,
            )
            idle_rows = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket_idle,
            )

        assert worker_rows == 3, (
            f"worker pending-reclaim shrank live worker-held bucket from 3 to {worker_rows} slots"
        )
        assert null_rows == 3, (
            f"worker pending-reclaim shrank NULL-leased bucket from 3 to {null_rows} slots"
        )
        assert idle_rows == 0, f"control idle bucket was not deleted ({idle_rows} rows remain)"
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_worker_pending_reclaim_preserves_bucket_under_concurrent_acquire_lock(
    pg_dsn: str,
) -> None:
    """When a concurrent acquire holds a row lock on slot 0 of a multi-slot
    bucket, ``drain_pending_reservation_reclaims`` must NOT delete slots 1..N-1."""
    schema = _unique_schema("rs_reclaim_race")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_acq = await asyncpg.connect(pg_dsn)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("reclaim-race", slots=3)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "reclaim-race:s1"
        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1

        acquire_sql = _ACQUIRE_SQL_TEMPLATE.format(schema=schema)
        async with conn_acq.transaction():
            # Hold an uncommitted acquire lock on slot 0.
            row = await conn_acq.fetchrow(acquire_sql, bucket, new_uuid(), new_uuid(), 60.0)
            assert row is not None and row["slot_index"] == 0

            drain_task = asyncio.create_task(reg.drain_pending_reservation_reclaims(pool))

            # Wait until either drain completes immediately (SKIP LOCKED path)
            # or blocks on our row lock (blocking FOR UPDATE path).
            async with pool.acquire() as probe:
                for _ in range(250):
                    if drain_task.done():
                        break
                    waiting = await probe.fetchval(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() "
                        "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock'"
                    )
                    if waiting:
                        break
                    await asyncio.sleep(0.02)

        # Exiting the transaction commits the acquire on slot 0.
        await drain_task

        async with pool.acquire() as conn:
            remaining = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket,
            )
        assert remaining == 3, (
            f"concurrent acquire on slot 0 allowed worker pending-reclaim to "
            f"partially delete free siblings ({remaining} of 3 rows remain)"
        )
    finally:
        await conn_acq.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_worker_pending_reclaim_preserves_statically_reclaimed_name(
    pg_dsn: str,
) -> None:
    """A cross-process static declaration retires a keyed bucket's mark.
    The old worker's pending drain must re-check that ownership mark rather
    than deleting the static reservation's rows, which have no acquire heal."""
    schema = _unique_schema("rs_reclaim_static")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("reclaim-static", slots=3)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "reclaim-static:s1"
        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1

        # Another process legally declares the same concrete name statically;
        # its ensure converges every row to keyed=false (the no-sweep mark).
        static = ConcurrencyReservation(
            name=bucket, slots=3, lease=timedelta(minutes=10), schema=schema
        )
        await static.ensure_slots(pool)

        await reg.drain_pending_reservation_reclaims(pool)

        async with pool.acquire() as conn:
            rows = await conn.fetch(
                f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 ORDER BY slot_index",
                bucket,
            )
        assert len(rows) == 3, (
            "the evicted keyed worker's drain deleted a name another process had "
            f"since declared static; only {len(rows)} of 3 unhealable rows remain"
        )
        assert all(not row["keyed"] for row in rows)
        assert not reg.has_pending_reservation_reclaims

        static_worker_id = new_uuid()
        lease = await static.acquire(new_uuid(), static_worker_id, pool)
        await static.release(lease, static_worker_id, pool)
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_static_sync_retires_keyed_name_before_worker_and_fleet_reclaims(
    pg_dsn: str,
) -> None:
    """A same-size static ``sync_slots`` collision inserts no rows, so it must
    retire the existing keyed marks itself. Otherwise both reclaim paths see an
    all-keyed free bucket and delete the live static reservation's only rows.
    """
    schema = _unique_schema("rs_reclaim_static_sync")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("reclaim-static-sync", slots=2)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "reclaim-static-sync:s1"
        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1

        static = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=10), schema=schema
        )
        synced = await sync_slots([static], pool, schema=schema)
        assert synced.inserted == [], (
            "fixture broken: this collision must exercise the no-insert sync arm; "
            "new unmarked rows would independently veto the reclaim"
        )
        async with pool.acquire() as conn:
            marks = await conn.fetch(
                f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 ORDER BY slot_index",
                bucket,
            )
        assert len(marks) == 2

        drained = await reg.drain_pending_reservation_reclaims(pool)
        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET last_used_at = clock_timestamp() - interval '2 hours' "
                "WHERE bucket_name = $1",
                bucket,
            )
            swept = await sweep_idle_keyed_rows(
                conn, schema=schema, horizon=_HORIZON, batch_size=256
            )
            rows = await conn.fetch(
                f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 ORDER BY slot_index",
                bucket,
            )

        assert drained == 0, "the old keyed owner's drain deleted a statically synced name"
        assert swept == 0, "the fleet sweep deleted a statically synced name"
        assert len(rows) == 2, (
            "a same-size static sync left the old keyed marks in place, allowing "
            f"reclaim to remove the static reservation's rows (drained={drained}, swept={swept})"
        )
        assert all(not row["keyed"] for row in rows)

        static_worker_id = new_uuid()
        lease = await static.acquire(new_uuid(), static_worker_id, pool)
        await static.release(lease, static_worker_id, pool)
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_static_sync_claims_rows_concurrently_inserted_by_keyed_owner(
    pg_dsn: str,
) -> None:
    """A keyed insert that commits under a static sync's conflict wait is not
    in the sync's snapshot. The conflict arm must still claim that row; an
    UPDATE over the original snapshot would leave it keyed and reclaimable.
    """
    schema = _unique_schema("rs_static_sync_phantom")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_keyed = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    sync_task: asyncio.Task[SyncResult] | None = None
    try:
        bucket = "static-sync-phantom"
        static = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=10), schema=schema
        )
        ensure_keyed = _ENSURE_SLOTS_SQL_TEMPLATE.format(schema=schema)

        async with conn_keyed.transaction():
            await conn_keyed.execute(ensure_keyed, bucket, 2, True)
            sync_task = asyncio.create_task(sync_slots([static], pool, schema=schema))
            for _ in range(250):
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                    "  AND query LIKE $1",
                    _RECONCILE_SQL_MARKER,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("static sync never waited on the keyed insert conflict")

        synced = await sync_task
        sync_task = None
        assert synced.inserted == [], (
            "fixture broken: the keyed owner's conflicting inserts must win, leaving "
            "the static sync with no inserted unmarked sibling of its own"
        )
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 ORDER BY slot_index",
                bucket,
            )

        assert len(rows) == 2
        assert all(not row["keyed"] for row in rows), (
            "the static sync skipped the keyed owner's conflicting inserts but its "
            "snapshot-only retirement could not see them, leaving a live static "
            "bucket eligible for keyed reclaim"
        )
    finally:
        if sync_task is not None:
            sync_task.cancel()
            await asyncio.gather(sync_task, return_exceptions=True)
        await conn_probe.close()
        await conn_keyed.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_static_sync_completes_with_rows_when_worker_reclaim_wins_conflict(
    pg_dsn: str,
) -> None:
    """A same-size static sync blocked behind the old owner's drain must
    re-upsert every desired row after the delete commits, not return empty."""
    schema = _unique_schema("rs_static_sync_delete_race")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_gate = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    drain_task: asyncio.Task[int] | None = None
    sync_task: asyncio.Task[SyncResult] | None = None
    lock_key = new_uuid().int % (2**63 - 1)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("static-sync-delete-race", slots=2)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "static-sync-delete-race:s1"
        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1

        await conn_gate.execute(
            f'CREATE FUNCTION "{schema}".gate_static_sync_delete() RETURNS trigger '
            "LANGUAGE plpgsql AS $$ BEGIN "
            f"PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
        )
        await conn_gate.execute(
            f'CREATE TRIGGER gate_static_sync_delete BEFORE DELETE ON "{schema}".reservation_slots '
            f'FOR EACH ROW EXECUTE FUNCTION "{schema}".gate_static_sync_delete()'
        )
        await conn_gate.fetchval("SELECT pg_advisory_lock($1)", lock_key)

        drain_task = asyncio.create_task(reg.drain_pending_reservation_reclaims(pool))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE ('%DELETE FROM \"' || $1 || '\".reservation_slots%')",
                schema,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("worker drain never reached the gated DELETE")

        static = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=10), schema=schema
        )
        sync_task = asyncio.create_task(sync_slots([static], pool, schema=schema))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE $1",
                _RECONCILE_SQL_MARKER,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("static sync never waited on the drain's row locks")

        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        assert await drain_task == 2
        drain_task = None
        await sync_task
        sync_task = None

        rows = await conn_gate.fetch(
            f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
        assert len(rows) == 2 and all(not row["keyed"] for row in rows), (
            "the static sync returned successfully after the old owner's drain "
            "deleted every row it had waited to claim, leaving the static "
            f"reservation with no acquirable slots: {rows!r}"
        )
    finally:
        if drain_task is not None:
            drain_task.cancel()
            await asyncio.gather(drain_task, return_exceptions=True)
        if sync_task is not None:
            sync_task.cancel()
            await asyncio.gather(sync_task, return_exceptions=True)
        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        await conn_probe.close()
        await conn_gate.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_static_ensure_completes_with_rows_when_worker_reclaim_wins_conflict(
    pg_dsn: str,
) -> None:
    """The bootstrap ownership writer must also survive a reclaim conflict:
    its upsert waits on the same rows and must not return after they are gone."""
    schema = _unique_schema("rs_static_ensure_delete_race")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_gate = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    drain_task: asyncio.Task[int] | None = None
    ensure_task: asyncio.Task[None] | None = None
    lock_key = new_uuid().int % (2**63 - 1)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("static-ensure-delete-race", slots=2)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "static-ensure-delete-race:s1"
        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1

        await conn_gate.execute(
            f'CREATE FUNCTION "{schema}".gate_static_ensure_delete() RETURNS trigger '
            "LANGUAGE plpgsql AS $$ BEGIN "
            f"PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
        )
        await conn_gate.execute(
            f'CREATE TRIGGER gate_static_ensure_delete BEFORE DELETE ON "{schema}".reservation_slots '
            f'FOR EACH ROW EXECUTE FUNCTION "{schema}".gate_static_ensure_delete()'
        )
        await conn_gate.fetchval("SELECT pg_advisory_lock($1)", lock_key)

        drain_task = asyncio.create_task(reg.drain_pending_reservation_reclaims(pool))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE ('%DELETE FROM \"' || $1 || '\".reservation_slots%')",
                schema,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("worker drain never reached the gated DELETE")

        static = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=10), schema=schema
        )
        ensure_task = asyncio.create_task(static.ensure_slots(pool))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE '%INSERT INTO \"" + schema + "\".reservation_slots%'",
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("static ensure never waited on the drain's row locks")

        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        assert await drain_task == 2
        drain_task = None
        await ensure_task
        ensure_task = None

        rows = await conn_gate.fetch(
            f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
        assert len(rows) == 2 and all(not row["keyed"] for row in rows), (
            "the static ensure returned successfully after the old owner's drain "
            "deleted every row it had waited to claim, leaving the static "
            f"reservation with no acquirable slots: {rows!r}"
        )
    finally:
        if drain_task is not None:
            drain_task.cancel()
            await asyncio.gather(drain_task, return_exceptions=True)
        if ensure_task is not None:
            ensure_task.cancel()
            await asyncio.gather(ensure_task, return_exceptions=True)
        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        await conn_probe.close()
        await conn_gate.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_static_sync_completes_with_rows_when_fleet_reclaim_wins_conflict(
    pg_dsn: str,
) -> None:
    """The fleet delete likewise serialises with the static full-set upsert."""
    schema = _unique_schema("rs_static_sync_fleet_delete_race")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_gate = await asyncpg.connect(pg_dsn)
    conn_sweep = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    sweep_task: asyncio.Task[int] | None = None
    sync_task: asyncio.Task[SyncResult] | None = None
    lock_key = new_uuid().int % (2**63 - 1)
    try:
        bucket = "static-sync-fleet-delete-race"
        keyed = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=5), schema=schema, keyed=True
        )
        await keyed.ensure_slots(pool)
        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET last_used_at = clock_timestamp() - interval '2 hours' "
                "WHERE bucket_name = $1",
                bucket,
            )

        await conn_gate.execute(
            f'CREATE FUNCTION "{schema}".gate_static_sync_fleet_delete() RETURNS trigger '
            "LANGUAGE plpgsql AS $$ BEGIN "
            f"PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
        )
        await conn_gate.execute(
            f'CREATE TRIGGER gate_static_sync_fleet_delete BEFORE DELETE ON "{schema}".reservation_slots '
            f'FOR EACH ROW EXECUTE FUNCTION "{schema}".gate_static_sync_fleet_delete()'
        )
        await conn_gate.fetchval("SELECT pg_advisory_lock($1)", lock_key)

        sweep_pid = await conn_sweep.fetchval("SELECT pg_backend_pid()")
        sweep_task = asyncio.create_task(
            sweep_idle_keyed_rows(conn_sweep, schema=schema, horizon=_HORIZON, batch_size=256)
        )
        for _ in range(250):
            if sweep_task.done():
                await sweep_task
                raise AssertionError("fleet sweep finished without reaching the gated DELETE")
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid = $1 AND wait_event_type = 'Lock'",
                sweep_pid,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("fleet sweep never reached the gated DELETE")

        static = ConcurrencyReservation(
            name=bucket, slots=2, lease=timedelta(minutes=10), schema=schema
        )
        sync_task = asyncio.create_task(sync_slots([static], pool, schema=schema))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE $1",
                _RECONCILE_SQL_MARKER,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("static sync never waited on the sweep's row locks")

        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        assert await sweep_task == 2
        sweep_task = None
        await sync_task
        sync_task = None

        rows = await conn_gate.fetch(
            f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
        assert len(rows) == 2 and all(not row["keyed"] for row in rows), (
            "the static sync returned successfully after the fleet sweep deleted "
            "every row it had waited to claim, leaving the static reservation "
            f"with no acquirable slots: {rows!r}"
        )
    finally:
        if sweep_task is not None:
            sweep_task.cancel()
            await asyncio.gather(sweep_task, return_exceptions=True)
        if sync_task is not None:
            sync_task.cancel()
            await asyncio.gather(sync_task, return_exceptions=True)
        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        await conn_probe.close()
        await conn_sweep.close()
        await conn_gate.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


async def test_static_sync_retires_existing_keyed_marks_while_growing_in_memory() -> None:
    """Static growth retires old marks as well as marking new rows unkeyed."""
    reservation = ConcurrencyReservation(
        name="static-sync-growing-memory",
        slots=4,
        lease=timedelta(minutes=5),
        clock=FakeClock(_START),
    )
    table = reservation.table
    table.ensure_slots(reservation.name, 2, keyed=True)

    synced = table.sync_slots(reservation.name, 4, keyed=False)

    assert synced.inserted == [(reservation.name, 2), (reservation.name, 3)]
    assert [table.get_slot(reservation.name, i).keyed for i in range(4)] == [  # type: ignore[union-attr]  # Why: all four rows were just reconciled.
        False,
        False,
        False,
        False,
    ]


async def test_static_sync_retires_keyed_marks_in_memory() -> None:
    """The in-memory sync twin retires existing marks on a static takeover."""
    reservation = ConcurrencyReservation(
        name="static-sync-memory", slots=2, lease=timedelta(minutes=5), clock=FakeClock(_START)
    )
    table = reservation.table
    table.ensure_slots(reservation.name, 2, keyed=True)

    synced = table.sync_slots(reservation.name, 2, keyed=False)

    assert synced.inserted == []
    assert [table.get_slot(reservation.name, i).keyed for i in range(2)] == [  # type: ignore[union-attr]  # Why: both rows were just reconciled.
        False,
        False,
    ]


@pytest.mark.integration
async def test_worker_pending_reclaim_does_not_partially_delete_a_growing_bucket(
    pg_dsn: str,
) -> None:
    """A static owner's ``sync_slots`` growth committing after the drain's
    snapshot must not leave only the new rows behind when the old keyed owner's
    drain deletes the snapshot's rows."""
    schema = _unique_schema("rs_reclaim_growing")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=4)
    conn_gate = await asyncpg.connect(pg_dsn)
    conn_probe = await asyncpg.connect(pg_dsn)
    drain_task: asyncio.Task[int] | None = None
    sync_task: asyncio.Task[SyncResult] | None = None
    lock_key = new_uuid().int % (2**63 - 1)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("reclaim-growing", slots=2)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "reclaim-growing:s1"
        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1

        # Gate the real DELETE after its count/lock snapshot. The grower then
        # waits on those rows and must restore the full set after the delete.
        await conn_gate.execute(
            f'CREATE FUNCTION "{schema}".gate_slot_delete() RETURNS trigger '
            "LANGUAGE plpgsql AS $$ BEGIN "
            f"PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
        )
        await conn_gate.execute(
            f'CREATE TRIGGER gate_slot_delete BEFORE DELETE ON "{schema}".reservation_slots '
            f'FOR EACH ROW EXECUTE FUNCTION "{schema}".gate_slot_delete()'
        )
        await conn_gate.fetchval("SELECT pg_advisory_lock($1)", lock_key)

        drain_task = asyncio.create_task(reg.drain_pending_reservation_reclaims(pool))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE ('%DELETE FROM \"' || $1 || '\".reservation_slots%')",
                schema,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("worker drain never reached the gated DELETE")

        # The full-set upsert waits behind the gated delete, then restores
        # every configured row rather than stranding only its high slots.
        grown = ConcurrencyReservation(
            name=bucket, slots=4, lease=timedelta(minutes=10), schema=schema
        )
        sync_task = asyncio.create_task(sync_slots([grown], pool, schema=schema))
        for _ in range(250):
            waiting = await conn_probe.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                "  AND query LIKE $1",
                _RECONCILE_SQL_MARKER,
            )
            if waiting:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("static growth never waited behind the drain")
        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)

        deleted = await drain_task
        drain_task = None
        await sync_task
        sync_task = None
        remaining = await conn_gate.fetch(
            f'SELECT slot_index, keyed FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )

        assert deleted == 2
        assert len(remaining) == 4, (
            "the worker drain and grower did not serialise into a complete "
            f"static bucket: deleted={deleted}, "
            f"surviving slot rows={[row['slot_index'] for row in remaining]}"
        )
        assert all(not row["keyed"] for row in remaining)
    finally:
        if drain_task is not None:
            drain_task.cancel()
            await asyncio.gather(drain_task, return_exceptions=True)
        if sync_task is not None:
            sync_task.cancel()
            await asyncio.gather(sync_task, return_exceptions=True)
        await conn_gate.fetchval("SELECT pg_advisory_unlock($1)", lock_key)
        await conn_probe.close()
        await conn_gate.close()
        await pool.close()
        await _drop_schema(pg_dsn, schema)


# ── Worker drain: survivor rotation ────────────────────────────────────


@pytest.mark.integration
async def test_worker_pending_reclaim_drops_non_worker_leased_bucket_from_rotation(
    pg_dsn: str,
) -> None:
    """A bucket surviving solely because of a non-worker-leased row
    (``held_by_worker_id IS NULL``) must drop out of the local worker's
    pending-reclaim rotation instead of churning every drain cycle."""
    schema = _unique_schema("rs_reclaim_churn")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("reclaim-nonworker", slots=1)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "reclaim-nonworker:s1"

        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                new_uuid(),
                bucket,
            )

        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1
        assert reg.has_pending_reservation_reclaims

        await reg.drain_pending_reservation_reclaims(pool)

        async with pool.acquire() as conn:
            remaining = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket,
            )
        assert remaining == 1, f"held non-worker-leased row must survive ({remaining} rows remain)"
        assert not reg.has_pending_reservation_reclaims, (
            "a bucket surviving solely on a held_by_worker_id IS NULL row stayed "
            "in pending-reclaim rotation and will churn on every drain cycle"
        )
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


@pytest.mark.integration
async def test_worker_pending_reclaim_drops_durable_hold_with_expired_worker_lease(
    pg_dsn: str,
) -> None:
    """An expired worker lease cannot make progress against a durable sibling hold.

    The survivor probe must rotate only a LIVE worker-leased survivor. Otherwise
    a non-worker hold permanently vetoes the whole-bucket delete while the
    expired worker row keeps the name in every local drain pass forever.
    """
    schema = _unique_schema("rs_reclaim_expired_mix")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        reg = RateLimitRegistry()
        settings = _settings(pg_dsn, schema)
        ref = _keyed_res_ref("reclaim-expired-mix", slots=2)
        handles = await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_SessionPayload(session_id="s1"),
            pg_pool=pool,
            settings=settings,
        )
        await reg.release_for_actor(handles)
        bucket = "reclaim-expired-mix:s1"

        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                new_uuid(),
                bucket,
            )
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = $2, "
                "    acquired_at = clock_timestamp() - interval '2 minutes', "
                "    lease_expires_at = clock_timestamp() - interval '1 minute' "
                "WHERE bucket_name = $3 AND slot_index = 1",
                new_uuid(),
                new_uuid(),
                bucket,
            )

        assert reg.evict_idle_keyed_reservations(idle_for=timedelta(0)) == 1
        await reg.drain_pending_reservation_reclaims(pool)

        async with pool.acquire() as conn:
            remaining = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket,
            )
        assert remaining == 2, "the durable hold must preserve the bucket whole"
        assert not reg.has_pending_reservation_reclaims, (
            "an expired worker-leased row kept a bucket permanently vetoed by its "
            "non-worker sibling in the local drain rotation; no lease expiry or "
            "worker release can make that delete succeed"
        )
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


# ── Peek: NULL-lease accounting parity ─────────────────────────────────


@pytest.mark.integration
async def test_peek_counts_null_lease_hold_as_held(pg_dsn: str) -> None:
    """``ConcurrencyReservation.peek(pool)`` must count rows with
    ``job_id IS NOT NULL AND lease_expires_at IS NULL`` as held so
    ``free_count + held_count == total_slots`` matches the in-memory table."""
    schema = _unique_schema("rs_peek_null")
    await _init_schema(pg_dsn, schema)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        bucket = "peek-null-parity"
        res = ConcurrencyReservation(
            name=bucket,
            slots=3,
            lease=timedelta(minutes=5),
            schema=schema,
        )
        await res.ensure_slots(pool)

        # Slot 0: normal live worker-leased hold.
        await res.acquire(new_uuid(), new_uuid(), pool)

        # Slot 1: non-worker-leased NULL-lease hold. Slot 2 stays free.
        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 1",
                new_uuid(),
                bucket,
            )

        stats = await res.peek(pool)
        assert stats["total_slots"] == 3
        assert stats["free_count"] == 1
        assert stats["held_count"] == 2, (
            f"peek() excluded the NULL-leased row from held_count: {stats!r}"
        )
        assert int(stats["free_count"]) + int(stats["held_count"]) == int(stats["total_slots"])  # type: ignore[arg-type]
    finally:
        await pool.close()
        await _drop_schema(pg_dsn, schema)


# ── Dispatch: static reservation headroom ──────────────────────────────


@pytest.mark.integration
async def test_dispatch_headroom_ignores_non_worker_leased_static_hold_pg(
    pg_dsn: str,
) -> None:
    """A full static bucket held with ``held_by_worker_id IS NULL`` (e.g., a
    workflow-root hold) must NOT zero per-actor static dispatch headroom."""
    schema = _unique_schema("rs_headroom_null")
    queue = "headroom_null_q"
    actor = "headroom_null_actor"
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((actor, queue),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = ConcurrencyReservation(
            name=f"wf_root_cap_{new_base62()}".lower(),
            slots=1,
            lease=timedelta(minutes=10),
            schema=schema,
            keyed=False,
        )
        await reservation.ensure_slots(pod.deps.worker_pool)

        # Enqueue a root job and put it in running/held state with a
        # non-worker-leased (held_by_worker_id IS NULL, lease_expires_at IS NULL)
        # static reservation hold.
        (root_id,) = await fleet.enqueue(1, actor=actor, queue=queue)
        first = await pod.claim([queue], 1)
        assert [j.id for j in first] == [root_id]

        async with pod.deps.worker_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                root_id,
                reservation.name,
            )

        # Enqueue unrelated pending work for the same actor.
        pending_ids = set(await fleet.enqueue(3, actor=actor, queue=queue))

        claimed = await pod.claim([queue], 10)
        assert {job.id for job in claimed} == pending_ids, (
            "a non-worker-leased static hold (held_by_worker_id IS NULL) zeroed "
            f"per-actor dispatch headroom and starved pending rows (claimed {len(claimed)} of 3)"
        )


@pytest.mark.integration
async def test_dispatch_headroom_counts_non_worker_sibling_as_occupied_pg(
    pg_dsn: str,
) -> None:
    """Once a worker lease brings a static bucket into the headroom fold,
    its non-worker-leased sibling must still consume capacity."""
    schema = _unique_schema("rs_headroom_mixed")
    queue = "headroom_mixed_q"
    actor = "headroom_mixed_actor"
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((actor, queue),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = ConcurrencyReservation(
            name=f"mixed_cap_{new_base62()}".lower(),
            slots=2,
            lease=timedelta(minutes=10),
            schema=schema,
        )
        await reservation.ensure_slots(pod.deps.worker_pool)
        (holder_id,) = await fleet.enqueue(1, actor=actor, queue=queue)
        assert len(await pod.claim([queue], 1)) == 1
        await reservation.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        async with pod.deps.worker_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 1",
                holder_id,
                reservation.name,
            )

        await fleet.enqueue(2, actor=actor, queue=queue)
        claimed = await pod.claim([queue], 10)
        assert claimed == [], (
            "the worker lease put the bucket in reservation_holdings, but the "
            "NULL-leased sibling was wrongly counted as free dispatch capacity"
        )


async def test_dispatch_headroom_counts_non_worker_sibling_as_occupied_in_memory() -> None:
    """In-memory twin of the mixed-holder static headroom rule."""
    backend = InMemoryBackend(
        clock=FakeClock(_START),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    backend.register_actor_config(actor="mixed_actor", queue="q")
    await backend.enqueue(make_enqueue_args(actor="mixed_actor", queue="q", scheduled_at=_START))
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("mixed-static", 2, keyed=False)
    assert (
        table.acquire("mixed-static", holder.id, backend._worker_id, timedelta(minutes=10), _START)
        == 0
    )  # pyright: ignore[reportPrivateUsage]
    with table._lock:  # pyright: ignore[reportPrivateUsage]
        table._buckets["mixed-static"][1] = _SlotState(  # pyright: ignore[reportPrivateUsage]
            job_id=holder.id,
            worker_id=None,
            acquired_at=_START,
            lease_expires_at=None,
            keyed=False,
        )

    await backend.enqueue(make_enqueue_args(actor="mixed_actor", queue="q", scheduled_at=_START))
    await backend.enqueue(make_enqueue_args(actor="mixed_actor", queue="q", scheduled_at=_START))
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]
    assert claimed == [], (
        "the in-memory twin counted a worker_id=None sibling as free capacity "
        "after another slot's worker lease brought the bucket into the fold"
    )


async def test_dispatch_headroom_ignores_non_worker_leased_static_hold_in_memory() -> None:
    """InMemoryBackend twin: a full static bucket held with ``worker_id=None``
    must NOT zero per-actor static dispatch headroom."""
    backend = InMemoryBackend(
        clock=FakeClock(_START),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    backend.register_actor_config(actor="wf_actor", queue="q")
    await backend.enqueue(make_enqueue_args(actor="wf_actor", queue="q", scheduled_at=_START))

    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: test fixture worker id, same seam as test_in_memory_dispatch_reservation_headroom.py.
    assert len(first) == 1
    root_job = first[0]

    # Seed a full 1-slot static bucket held by root_job with worker_id=None.
    table = backend.slot_table
    table.ensure_slots("wf-root-static", 1, keyed=False)
    with table._lock:  # pyright: ignore[reportPrivateUsage]  # Why: seeds the non-worker-leased slot row shape directly into the in-memory mirror.
        table._buckets["wf-root-static"][0] = _SlotState(  # pyright: ignore[reportPrivateUsage]
            job_id=root_job.id,
            worker_id=None,
            acquired_at=_START,
            lease_expires_at=None,
            keyed=False,
        )

    await backend.enqueue(make_enqueue_args(actor="wf_actor", queue="q", scheduled_at=_START))
    await backend.enqueue(make_enqueue_args(actor="wf_actor", queue="q", scheduled_at=_START))

    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]
    assert len(claimed) == 2, (
        f"in-memory dispatch twin starved pending rows ({len(claimed)} of 2 claimed) "
        "due to a worker_id=None static hold"
    )


# ── Heartbeat: worker-only lease renewal ───────────────────────────────


@pytest.mark.integration
async def test_heartbeat_lease_renewal_skips_non_worker_leased_slot_pg(
    pg_dsn: str,
) -> None:
    """``extend_reservation_leases`` (``UPDATE_RESERVATION_LEASES_SQL_TEMPLATE``)
    must only renew rows with ``held_by_worker_id IS NOT NULL`` so worker
    heartbeats never stamp ``lease_expires_at`` onto non-worker-leased rows."""
    async with pg_backend_on_throwaway_schema(
        pg_dsn,
        prefix="rs_hb_null",
        # Production heartbeat budget: cold statement preparation is charged
        # against command_timeout, and the 12s lease meets the cascade floor
        # max(0.5, 2.0) + 4 * (0.5 + 2.0) = 12.0.
        settings_overrides={
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "2.0",
            "TASKQ_LOCK_LEASE": "12.0",
        },
    ) as app:
        assert_state_heartbeat_budget(app.deps)
        schema = app.deps.settings.schema_name
        pool = app.deps.worker_pool
        worker_id = new_uuid()
        job_id = new_uuid()
        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await create_running_job(conn, schema, worker_id, job_id=job_id)

        worker_bucket = f"hb-worker-{new_base62()}".lower()
        null_bucket = f"hb-null-{new_base62()}".lower()
        res_worker = ConcurrencyReservation(
            name=worker_bucket, slots=1, lease=timedelta(seconds=5), schema=schema
        )
        res_null = ConcurrencyReservation(
            name=null_bucket, slots=1, lease=timedelta(seconds=5), schema=schema
        )
        await res_worker.ensure_slots(pool)
        await res_null.ensure_slots(pool)

        await res_worker.acquire(job_id, worker_id, pool)

        async with pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".reservation_slots '
                "SET job_id = $1, held_by_worker_id = NULL, "
                "    acquired_at = clock_timestamp(), lease_expires_at = NULL "
                "WHERE bucket_name = $2 AND slot_index = 0",
                job_id,
                null_bucket,
            )

        updated = await app.backend.extend_reservation_leases(worker_id, timedelta(seconds=120))

        async with pool.acquire() as conn:
            null_lease = await conn.fetchval(
                f'SELECT lease_expires_at FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 AND slot_index = 0",
                null_bucket,
            )
            worker_lease = await conn.fetchval(
                f'SELECT lease_expires_at FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 AND slot_index = 0",
                worker_bucket,
            )

        assert null_lease is None, (
            f"heartbeat stamped lease_expires_at={null_lease!r} onto a "
            "held_by_worker_id IS NULL reservation slot"
        )
        assert worker_lease is not None
        assert updated == 1, f"expected 1 worker-leased slot renewed, got {updated}"


async def test_heartbeat_lease_renewal_skips_non_worker_leased_slot_in_memory() -> None:
    """InMemoryBackend twin: ``extend_reservation_leases`` must skip slots with
    ``worker_id is None`` and leave their ``lease_expires_at`` as ``None``."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(
        clock=clock,
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    backend.register_actor_config(actor="hb_actor", queue="q")
    await backend.enqueue(make_enqueue_args(actor="hb_actor", queue="q", scheduled_at=_START))
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]
    assert len(claimed) == 1
    job_id = claimed[0].id
    worker_id = backend._worker_id  # pyright: ignore[reportPrivateUsage]

    table = backend.slot_table
    table.ensure_slots("hb-worker", 1)
    table.ensure_slots("hb-null", 1)
    assert table.acquire("hb-worker", job_id, worker_id, timedelta(seconds=5), _START) == 0
    with table._lock:  # pyright: ignore[reportPrivateUsage]
        table._buckets["hb-null"][0] = _SlotState(  # pyright: ignore[reportPrivateUsage]
            job_id=job_id,
            worker_id=None,
            acquired_at=_START,
            lease_expires_at=None,
            keyed=False,
        )

    clock.advance(timedelta(seconds=2))
    updated = await backend.extend_reservation_leases(worker_id, timedelta(seconds=120))

    with table._lock:  # pyright: ignore[reportPrivateUsage]
        null_slot = table._buckets["hb-null"][0]  # pyright: ignore[reportPrivateUsage]
        worker_slot = table._buckets["hb-worker"][0]  # pyright: ignore[reportPrivateUsage]

    assert null_slot.lease_expires_at is None, (
        f"in-memory heartbeat stamped lease_expires_at={null_slot.lease_expires_at!r} "
        "onto a worker_id=None slot"
    )
    assert worker_slot.lease_expires_at == clock.now() + timedelta(seconds=120)
    assert updated == 1, f"expected 1 worker-leased slot renewed, got {updated}"
