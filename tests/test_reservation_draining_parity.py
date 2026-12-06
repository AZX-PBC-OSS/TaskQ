# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own fixture schema name (created and validated by the migration runner) or the same name through a store; all values are $n-bound.

"""The ``reservation_slots.draining`` invariants, on PostgreSQL and in memory.

A queue's ``max_concurrent`` cap is one reserved bucket of slot rows, so
shrinking or clearing it is a slot reconciliation. The invariants hold on real
PostgreSQL and identically on the in-memory mirrors:

1. a shrink marks the held excess rows ``draining`` (they keep their holder)
   and deletes the free ones, so a stale worker that still believes the old
   slot count cannot re-acquire them;
2. a grow clears the mark over the rows the larger cap covers again and
   materialises the missing indices, without shifting an existing slot index;
3. clearing the cap is an explicit drain - every row is marked, the free ones
   are deleted, and a held row deletes itself on release - never a
   ``ConcurrencyReservation(slots=0)``;
4. the fenced release deletes a draining row and refuses a stale lease, so a
   zombie release can neither free nor delete a row another worker has since
   re-acquired;
5. the crash-expiry sweep deletes expired draining rows and frees the rest:
   expiry never turns surplus capacity back into capacity;
6. every reader of acquirability - the acquire, its retry hint, ``peek`` and
   the dispatch headroom fold - excludes draining rows.

The stores below are the same operations on the two backends: PostgreSQL's
production statements and ``_InMemorySlotTable``. The dispatch headroom
invariant is asserted through each backend's real claim path (the production
dispatch SQL on PG, ``InMemoryBackend.dispatch_batch`` in memory), because that
fold is what a shrinking cap has to reach.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio

from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._sql_templates import render as render_sql
from taskq.backend._sweeps import sweep_leaked_reservation_slots
from taskq.exceptions import ReservationUnavailable
from taskq.migrate import apply_pending
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SlotSyncTarget,
    SyncResult,
    sync_slots_with_conn,
)
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.worker.queue_ops import get_queue, set_queue_max_concurrent

pytestmark = pytest.mark.integration

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LONG_LEASE = timedelta(minutes=10)
_SHORT_LEASE = timedelta(seconds=5)
_LOCK_LEASE = timedelta(seconds=30)
_QUEUE = "drained_q"
_ACTOR = "drained_actor"


@dataclass(frozen=True, slots=True)
class _Row:
    """One slot row as both backends can report it."""

    held: bool
    draining: bool
    job_id: UUID | None


def _free_indices(rows: dict[int, _Row]) -> list[int]:
    """The rows an acquire would still admit: free and not draining."""
    return sorted(i for i, row in rows.items() if not row.held and not row.draining)


def _draining_indices(rows: dict[int, _Row]) -> list[int]:
    """The rows a shrunken cap has taken out of the bucket's capacity."""
    return sorted(i for i, row in rows.items() if row.draining)


class _SlotStore(Protocol):
    """The same slot operations against either backend."""

    #: The worker each acquired slot index was leased to.
    workers: dict[int, UUID]

    async def resize(self, desired_slots: int) -> SyncResult: ...

    async def acquire(self, job_id: UUID, worker_id: UUID, lease: timedelta) -> int: ...

    async def release(self, lease: int, worker_id: UUID) -> None: ...

    async def rows(self) -> dict[int, _Row]: ...

    async def peek(self) -> dict[str, object]: ...

    async def expire(self, slot_index: int) -> None: ...


class _PgSlotStore:
    """The production statements: the reservation and ``sync_slots_with_conn``."""

    def __init__(self, bucket: str, schema: str, pool: asyncpg.Pool) -> None:
        self._bucket = bucket
        self._schema = schema
        self._pool = pool
        self._reservation = ConcurrencyReservation(
            name=bucket, slots=1, lease=_LONG_LEASE, schema=schema
        )
        self.workers: dict[int, UUID] = {}

    async def resize(self, desired_slots: int) -> SyncResult:
        async with self._pool.acquire() as conn:
            return await sync_slots_with_conn(
                conn,
                [SlotSyncTarget(name=self._bucket, slots=desired_slots)],
                schema=self._schema,
            )

    async def acquire(self, job_id: UUID, worker_id: UUID, lease: timedelta) -> int:
        # The acquire statement reads the bucket name and the reservation's
        # own lease, so a per-acquire lease means a transient reservation.
        reservation = ConcurrencyReservation(
            name=self._bucket, slots=1, lease=lease, schema=self._schema
        )
        lease_index = await reservation.acquire(job_id, worker_id, self._pool)
        self.workers[int(lease_index)] = worker_id
        return lease_index

    async def release(self, lease: int, worker_id: UUID) -> None:
        await self._reservation.release(lease, worker_id, self._pool)

    async def rows(self) -> dict[int, _Row]:
        async with self._pool.acquire() as conn:
            records = await conn.fetch(
                f"SELECT slot_index, job_id, draining, "  # Why: the fixture's validated schema name is interpolated; values are $n-bound.
                "job_id IS NOT NULL AND (lease_expires_at IS NULL "
                "OR lease_expires_at >= clock_timestamp()) AS held "
                f'FROM "{self._schema}".reservation_slots WHERE bucket_name = $1',
                self._bucket,
            )
        return {
            int(record["slot_index"]): _Row(
                held=bool(record["held"]),
                draining=bool(record["draining"]),
                job_id=record["job_id"],
            )
            for record in records
        }

    async def peek(self) -> dict[str, object]:
        return await self._reservation.peek(self._pool)

    async def expire(self, slot_index: int) -> None:
        """Move the slot's lease into the past (a holder that stopped renewing)."""
        async with self._pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{self._schema}".reservation_slots '
                "SET lease_expires_at = clock_timestamp() - interval '1 second' "
                "WHERE bucket_name = $1 AND slot_index = $2",
                self._bucket,
                slot_index,
            )


class _MemorySlotStore:
    """``_InMemorySlotTable``, the reservation's own in-memory twin."""

    def __init__(self, bucket: str, clock: FakeClock) -> None:
        self._bucket = bucket
        self._clock = clock
        self._reservation = ConcurrencyReservation(
            name=bucket, slots=1, lease=_LONG_LEASE, clock=clock
        )
        self._table = self._reservation.table
        self.workers: dict[int, UUID] = {}

    async def resize(self, desired_slots: int) -> SyncResult:
        return self._table.sync_slots(self._bucket, desired_slots, keyed=False)

    async def acquire(self, job_id: UUID, worker_id: UUID, lease: timedelta) -> int:
        # Drive the statement's twin directly so the stale caller sees exactly
        # the rows the bucket holds, independently of its constructor's count.
        lease_index = self._table.acquire(self._bucket, job_id, worker_id, lease)
        self.workers[int(lease_index)] = worker_id
        return lease_index

    async def release(self, lease: int, worker_id: UUID) -> None:
        self._table.release(self._bucket, lease, worker_id)

    async def rows(self) -> dict[int, _Row]:
        now = self._clock.now()
        out: dict[int, _Row] = {}
        for index in self._table.get_slot_indices(self._bucket):
            slot = self._table.get_slot(self._bucket, index)
            assert slot is not None
            out[index] = _Row(
                held=not slot.is_free(now), draining=slot.draining, job_id=slot.job_id
            )
        return out

    async def peek(self) -> dict[str, object]:
        return await self._reservation.peek()

    async def expire(self, slot_index: int) -> None:
        """Advance the twin's clock past the slot's lease.

        The in-memory table has one clock and no per-row time, so this is a
        clock move rather than a row edit: the callers hold every other lease
        far in the future, so only the named row lapses.
        """
        slot = self._table.get_slot(self._bucket, slot_index)
        assert slot is not None and slot.lease_expires_at is not None
        self._clock.move_to(slot.lease_expires_at + timedelta(seconds=1))


@pytest_asyncio.fixture(params=["postgresql", "in_memory"])
async def store(
    request: pytest.FixtureRequest,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> AsyncIterator[_SlotStore]:
    """The same bucket on each backend, uniquely named per test."""
    bucket = f"drain_{new_base62()}".lower()
    if request.param == "in_memory":
        yield _MemorySlotStore(bucket, FakeClock(_START))
        return
    yield _PgSlotStore(bucket, module_pg_schema.schema_name, module_pg_pool)


async def _hold(store: _SlotStore, leases: Sequence[timedelta]) -> list[int]:
    """Acquire one slot per lease, in order, returning the slot indices."""
    return [await store.acquire(new_uuid(), new_uuid(), lease) for lease in leases]


async def _seed_running_job(
    conn: asyncpg.Connection, schema: str, actor: str, queue: str, worker_id: UUID
) -> UUID:
    """A claimed job row (the holder ``reservation_holdings`` joins to)."""
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, priority, '  # Why: the fixture's validated schema name; values are $n-bound.
        "scheduled_at, max_attempts, retry_kind, locked_by_worker, lock_expires_at, started_at) "
        "VALUES ($1, $2, $3, '{\"v\": 1}'::jsonb, 'running', 0::smallint, "
        "clock_timestamp() - interval '1 minute', 3, 'transient', $4, "
        "clock_timestamp() + interval '1 hour', clock_timestamp() - interval '1 minute')",
        job_id,
        actor,
        queue,
        worker_id,
    )
    return job_id


async def _seed_pending_job(conn: asyncpg.Connection, schema: str, actor: str, queue: str) -> UUID:
    """A due pending row for *actor*, the claim the headroom fold gates."""
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, priority, '  # Why: as above.
        "scheduled_at, max_attempts, retry_kind) "
        "VALUES ($1, $2, $3, '{\"v\": 1}'::jsonb, 'pending', 0::smallint, "
        "clock_timestamp() - interval '1 minute', 3, 'transient')",
        job_id,
        actor,
        queue,
    )
    return job_id


async def _pg_claims(pool: asyncpg.Pool, schema: str, queue: str) -> list[asyncpg.Record]:
    """One production claim round on a direct connection."""
    async with pool.acquire() as conn:
        return list(
            await dispatch_batch_sql(
                conn,
                sql=render_sql(schema).dispatch_round_robin,
                queues=[queue],
                limit_n=5,
                worker_id=new_uuid(),
                lock_lease=_LOCK_LEASE,
                oversample=2,
            )
        )


# ── Shrink: mark held excess, delete free excess ──────────────────────


async def test_shrink_marks_held_excess_draining_and_deletes_the_free_ones(
    store: _SlotStore,
) -> None:
    """`50 -> 5` with eight holders: the three held excess rows stay
    allocated and non-reacquirable, the 45 free ones leave the table."""
    await store.resize(50)
    assert await _hold(store, [_LONG_LEASE] * 8) == list(range(8))

    result = await store.resize(5)

    assert sorted(i for _, i in result.deleted) == list(range(8, 50))
    assert sorted(i for _, i in result.skipped_held) == [5, 6, 7]
    rows = await store.rows()
    assert sorted(rows) == list(range(8))
    assert _draining_indices(rows) == [5, 6, 7]
    assert _free_indices(rows) == []


async def test_a_shrunk_excess_slot_is_never_reacquired_even_by_a_stale_caller(
    store: _SlotStore,
) -> None:
    """The cap binds from the row, so a caller holding the old slot count (a
    worker mid-rollout) cannot take the surplus back."""
    await store.resize(20)
    await _hold(store, [_LONG_LEASE] * 3)
    await store.resize(1)

    with pytest.raises(ReservationUnavailable):
        await store.acquire(new_uuid(), new_uuid(), _LONG_LEASE)

    # Capacity comes back only where the cap covers it: freeing a slot below
    # the cap frees exactly that one.
    assert sorted(await store.rows()) == [0, 1, 2]
    await store.release(0, store.workers[0])
    assert _free_indices(await store.rows()) == [0]


# ── Grow: clear the mark, materialise the missing indices ─────────────


async def test_grow_clears_the_draining_mark_and_materialises_missing_slots(
    store: _SlotStore,
) -> None:
    """`10 -> 5 -> 10` with eight holders: the mark lifts off the held rows
    and the two missing indices appear, with every holder still on its own
    persistent slot index."""
    await store.resize(10)
    await _hold(store, [_LONG_LEASE] * 8)
    shrunk = await store.resize(5)
    assert sorted(i for _, i in shrunk.skipped_held) == [5, 6, 7]
    holders_before = {i: row.job_id for i, row in (await store.rows()).items() if row.held}

    grown = await store.resize(10)

    assert sorted(i for _, i in grown.inserted) == [8, 9]
    assert grown.deleted == []
    rows = await store.rows()
    assert sorted(rows) == list(range(10))
    assert _draining_indices(rows) == []
    assert {i: rows[i].job_id for i in range(8)} == holders_before


# ── Clearing the cap: an explicit drain ───────────────────────────────


async def test_clearing_the_cap_drains_every_row_and_held_rows_self_delete(
    store: _SlotStore,
) -> None:
    """``None`` marks every row, deletes the free ones immediately, and the
    held ones leave as their holders finish - the cap never returns."""
    await store.resize(5)
    await _hold(store, [_LONG_LEASE, _LONG_LEASE])

    cleared = await store.resize(0)

    assert sorted(i for _, i in cleared.deleted) == [2, 3, 4]
    assert sorted(i for _, i in cleared.skipped_held) == [0, 1]
    rows = await store.rows()
    assert sorted(rows) == [0, 1]
    assert all(row.draining for row in rows.values())

    await store.release(0, store.workers[0])
    assert sorted(await store.rows()) == [1]
    await store.release(1, store.workers[1])
    assert await store.rows() == {}


async def test_a_draining_slot_whose_holder_crashed_is_never_reacquired(
    store: _SlotStore,
) -> None:
    """A shrink leaves the surplus row non-reacquirable even after its holder
    stops renewing: expiry is abandonment for a normal row, but the row is no
    longer capacity, so it waits for the crash-expiry sweep instead."""
    await store.resize(3)
    await _hold(store, [_LONG_LEASE, _LONG_LEASE, _SHORT_LEASE])
    await store.resize(2)
    assert _draining_indices(await store.rows()) == [2]

    await store.expire(2)

    with pytest.raises(ReservationUnavailable):
        await store.acquire(new_uuid(), new_uuid(), _LONG_LEASE)
    rows = await store.rows()
    assert rows[2].draining is True
    assert rows[2].held is False, "fixture broken: the expired lease is no longer held"

    # Growing the cap back over the row clears the mark, held or not: the
    # free drained row becomes capacity again in place.
    await store.resize(3)
    rows = await store.rows()
    assert _draining_indices(rows) == []
    assert 2 in _free_indices(rows)
    assert await store.acquire(new_uuid(), new_uuid(), _LONG_LEASE) == 2


async def test_a_release_of_a_draining_row_deletes_it(store: _SlotStore) -> None:
    """A shrink's surplus leaves the table when its holder releases it: the
    old, larger cap cannot come back one released slot at a time."""
    await store.resize(3)
    await _hold(store, [_LONG_LEASE] * 3)
    await store.resize(1)
    assert _draining_indices(await store.rows()) == [1, 2]

    await store.release(2, store.workers[2])

    rows = await store.rows()
    assert sorted(rows) == [0, 1]
    assert rows[1].draining is True


# ── Fenced release ────────────────────────────────────────────────────


async def test_a_zombie_release_cannot_delete_a_grown_and_reacquired_slot(
    store: _SlotStore,
) -> None:
    """A stalled holder's late release must not touch the row: the lease
    fence (never the job or worker id) separates the two leases.

    Lease expiry lets the live attempt take the row and gives it a different
    ``acquired_at`` fence on both backends.
    """
    await store.resize(2)
    assert await _hold(store, [_LONG_LEASE]) == [0]
    zombie_worker = new_uuid()
    zombie_lease = await store.acquire(new_uuid(), zombie_worker, _SHORT_LEASE)
    assert zombie_lease == 1

    # The cap drops below the row, then comes back over it: the mark lifts.
    await store.resize(1)
    await store.resize(2)
    await store.expire(zombie_lease)

    # The same worker owns both attempts, so only the acquisition-time fence
    # can distinguish the zombie's release from the live lease's.
    reacquired_worker = zombie_worker
    reacquired_lease = await store.acquire(new_uuid(), reacquired_worker, _LONG_LEASE)
    assert reacquired_lease == 1
    # The cap shrinks again, so the re-acquired row is surplus.
    await store.resize(1)
    assert _draining_indices(await store.rows()) == [1]

    # The zombie's late release still carries the OLD lease fence.
    await store.release(zombie_lease, zombie_worker)

    rows = await store.rows()
    assert 1 in rows, "a stale release deleted a row another worker holds"
    assert rows[1].draining is True
    assert rows[1].job_id is not None


# ── Readers of acquirability ──────────────────────────────────────────


async def test_the_retry_hint_ignores_draining_holders(store: _SlotStore) -> None:
    """A draining holder's expiry frees no capacity, so it must not shorten
    the retry-after hint: the honest wait is the earliest holder that can
    release a usable slot."""
    await store.resize(3)
    await _hold(store, [_LONG_LEASE, _LONG_LEASE, _SHORT_LEASE])

    with pytest.raises(ReservationUnavailable) as before:
        await store.acquire(new_uuid(), new_uuid(), _LONG_LEASE)
    assert before.value.retry_after < _LONG_LEASE, (
        "fixture broken: the short holder must be the earliest live lease"
    )

    await store.resize(2)
    assert _draining_indices(await store.rows()) == [2]

    with pytest.raises(ReservationUnavailable) as after:
        await store.acquire(new_uuid(), new_uuid(), _LONG_LEASE)
    assert after.value.retry_after > timedelta(seconds=60), (
        "the denial hint came from a draining holder's lease, which frees no "
        f"capacity: {after.value.retry_after}"
    )
    assert after.value.retry_after <= _LONG_LEASE + timedelta(seconds=1)


async def test_peek_counts_draining_rows_as_held_capacity(store: _SlotStore) -> None:
    """``free_count`` is the acquirable count and ``held_count`` its
    complement, so the two keep summing to the row count after a shrink."""
    await store.resize(4)
    await _hold(store, [_LONG_LEASE] * 4)
    await store.resize(2)

    stats = await store.peek()

    assert stats == {"free_count": 0, "total_slots": 4, "held_count": 4}

    await store.release(3, store.workers[3])
    assert await store.peek() == {"free_count": 0, "total_slots": 3, "held_count": 3}


# ── Crash expiry ──────────────────────────────────────────────────────


async def test_the_crash_expiry_sweep_deletes_draining_rows_and_frees_the_rest(
    pg_dsn: str,
) -> None:
    """A dead holder's row is freed when the cap still covers it and deleted
    when it does not: expiry must never hand a shrunk cap's surplus back."""
    schema = f"drain_sweep_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        bucket = "drained-sweep"
        reservation = ConcurrencyReservation(name=bucket, slots=3, lease=_LONG_LEASE, schema=schema)
        await reservation.ensure_slots(pool)
        for _ in range(3):
            await reservation.acquire(new_uuid(), new_uuid(), pool)

        # The cap drops to 2, so slot 2 is surplus to it.
        await sync_slots_with_conn(conn, [SlotSyncTarget(name=bucket, slots=2)], schema=schema)
        # Slots 0 and 2 lose their holder (a crashed worker); slot 1 stays live.
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = ANY($2::int[])",
            bucket,
            [0, 2],
        )

        released = await sweep_leaked_reservation_slots(conn, schema=schema)

        assert released == 2, "the sweep must act on exactly the window's dead rows"
        rows = {
            int(record["slot_index"]): record
            for record in await conn.fetch(
                f'SELECT slot_index, job_id, draining FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1",
                bucket,
            )
        }
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
        await pool.close()
    assert sorted(rows) == [0, 1], (
        "the draining dead row must be deleted and the covered one only freed"
    )
    assert rows[0]["job_id"] is None and rows[0]["draining"] is False
    assert rows[1]["job_id"] is not None and rows[1]["draining"] is False


# ── The transactional setter ──────────────────────────────────────────


async def test_setting_the_cap_writes_the_queue_row_and_the_slot_bucket_together(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """``None -> N`` must commit both, or every dispatch on the queue denies
    until a worker boots; an aborted caller rolls both back."""
    schema = module_pg_schema.schema_name
    queue = f"drain_set_{new_base62()}".lower()
    bucket = queue_concurrency_reservation_name(queue)

    async with module_pg_pool.acquire() as conn:
        await set_queue_max_concurrent(conn, queue, 3, schema=schema)
        stored = await get_queue(conn, queue, schema=schema)
        rows = await conn.fetch(
            f'SELECT slot_index, draining FROM "{schema}".reservation_slots '  # Why: the fixture's validated schema name; values are $n-bound.
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    assert stored is not None and stored.max_concurrent == 3
    assert [int(row["slot_index"]) for row in rows] == [0, 1, 2]
    assert [row["draining"] for row in rows] == [False, False, False]

    # A caller holding a transaction owns the rollback: both writes vanish.
    with pytest.raises(RuntimeError):
        async with (
            module_pg_pool.acquire() as conn,
            conn.transaction(),
        ):
            await set_queue_max_concurrent(conn, queue, 9, schema=schema)
            inside = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket,
            )
            assert inside == 9, "the setter did not reconcile inside the caller's transaction"
            raise RuntimeError("abort the enclosing transaction")

    async with module_pg_pool.acquire() as conn:
        stored = await get_queue(conn, queue, schema=schema)
        after = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )
    assert stored is not None and stored.max_concurrent == 3
    assert after == 3, "the aborted transaction left the queue's slot rows behind"

    # Clearing the cap drains the bucket: nothing stays acquirable.
    async with module_pg_pool.acquire() as conn:
        await set_queue_max_concurrent(conn, queue, None, schema=schema)
        cleared = await conn.fetch(
            f'SELECT slot_index, draining FROM "{schema}".reservation_slots '  # Why: as above.
            "WHERE bucket_name = $1",
            bucket,
        )
    assert cleared == [], "clearing a cap with no holders must delete every slot row"


async def test_resetting_a_cleared_cap_materialises_a_ready_bucket(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The ``None -> N`` window the same-transaction write closes: a fresh
    cap arrives with its rows already acquirable, never unslotted."""
    schema = module_pg_schema.schema_name
    queue = f"drain_regrow_{new_base62()}".lower()
    bucket = queue_concurrency_reservation_name(queue)
    reservation = ConcurrencyReservation(name=bucket, slots=2, lease=_LONG_LEASE, schema=schema)

    async with module_pg_pool.acquire() as conn:
        await set_queue_max_concurrent(conn, queue, None, schema=schema)
        await set_queue_max_concurrent(conn, queue, 2, schema=schema)

    first = await reservation.acquire(new_uuid(), new_uuid(), module_pg_pool)
    second = await reservation.acquire(new_uuid(), new_uuid(), module_pg_pool)
    assert sorted([int(first), int(second)]) == [0, 1]


# ── Dispatch headroom: draining slots are not capacity ────────────────


async def test_pg_dispatch_headroom_ignores_a_draining_queue_cap_slot(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The claim's queue-cap fold must see zero headroom for a cap whose
    surplus slot is draining, even after its holder's lease lapsed: admitting
    the row can only produce a denied acquire (the churn the fold prevents)."""
    schema = module_pg_schema.schema_name
    queue = f"drain_headroom_{new_base62()}".lower()
    actor = f"drain_headroom_actor_{new_base62()}".lower()
    other_actor = f"drain_headroom_other_{new_base62()}".lower()
    bucket = queue_concurrency_reservation_name(queue)
    reservation = ConcurrencyReservation(name=bucket, slots=2, lease=_LONG_LEASE, schema=schema)

    holder_worker, other_worker = new_uuid(), new_uuid()
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, $2)',  # Why: the fixture's validated schema name; values are $n-bound.
            queue,
            2,
        )
        await conn.executemany(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # Why: the fixture's validated schema name; values are $n-bound.
            [(actor, queue), (other_actor, queue)],
        )
        holder_id = await _seed_running_job(conn, schema, actor, queue, holder_worker)
        other_id = await _seed_running_job(conn, schema, other_actor, queue, other_worker)
        await _seed_pending_job(conn, schema, actor, queue)
    await reservation.ensure_slots(module_pg_pool)
    assert int(await reservation.acquire(holder_id, holder_worker, module_pg_pool)) == 0
    assert int(await reservation.acquire(other_id, other_worker, module_pg_pool)) == 1

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent = 1 WHERE name = $1',  # Why: the fixture's validated schema name; the queue is bound.
            queue,
        )
        await sync_slots_with_conn(conn, [SlotSyncTarget(name=bucket, slots=1)], schema=schema)
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '  # Why: as above.
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = 1",
            bucket,
        )

    assert await _pg_claims(module_pg_pool, schema, queue) == [], (
        "a draining surplus slot was counted as headroom: the claim admitted a row "
        "the consumer's acquire can only deny"
    )

    # The same expired slot DOES count once the cap grows back over it, which
    # is what makes the assertion above about the drain mark, not the expiry.
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent = 2 WHERE name = $1',  # Why: the fixture's validated schema name; the queue is bound.
            queue,
        )
        await sync_slots_with_conn(conn, [SlotSyncTarget(name=bucket, slots=2)], schema=schema)
    assert len(await _pg_claims(module_pg_pool, schema, queue)) == 1


async def test_clearing_a_queue_cap_lets_the_draining_holders_actor_dispatch(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A cleared cap is unlimited, not a zero-headroom bucket.

    The old holder keeps its marked row until it finishes, but that row must
    not gate new work now that no reservation will be acquired for it.
    """
    schema = module_pg_schema.schema_name
    queue = f"drain_clear_headroom_{new_base62()}".lower()
    actor = f"drain_clear_actor_{new_base62()}".lower()
    bucket = queue_concurrency_reservation_name(queue)
    reservation = ConcurrencyReservation(name=bucket, slots=1, lease=_LONG_LEASE, schema=schema)
    holder_worker = new_uuid()
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, $2)',
            queue,
            1,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            actor,
            queue,
        )
        holder_id = await _seed_running_job(conn, schema, actor, queue, holder_worker)
        pending_id = await _seed_pending_job(conn, schema, actor, queue)
    await reservation.ensure_slots(module_pg_pool)
    await reservation.acquire(holder_id, holder_worker, module_pg_pool)

    async with module_pg_pool.acquire() as conn:
        await set_queue_max_concurrent(conn, queue, None, schema=schema)

    claimed = await _pg_claims(module_pg_pool, schema, queue)
    assert [row["id"] for row in claimed] == [pending_id]


async def test_pg_dispatch_headroom_ignores_a_draining_static_reservation_slot(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The static reservation fold excludes the same non-capacity rows."""
    schema = module_pg_schema.schema_name
    queue = f"drain_static_{new_base62()}".lower()
    actor = f"drain_static_actor_{new_base62()}".lower()
    bucket = f"drain_static_bucket_{new_base62()}".lower()
    reservation = ConcurrencyReservation(name=bucket, slots=2, lease=_LONG_LEASE, schema=schema)
    holder_worker, other_worker = new_uuid(), new_uuid()
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            actor,
            queue,
        )
        holder_id = await _seed_running_job(conn, schema, actor, queue, holder_worker)
        other_id = await _seed_running_job(conn, schema, actor, queue, other_worker)
        await _seed_pending_job(conn, schema, actor, queue)
    await reservation.ensure_slots(module_pg_pool)
    assert int(await reservation.acquire(holder_id, holder_worker, module_pg_pool)) == 0
    assert int(await reservation.acquire(other_id, other_worker, module_pg_pool)) == 1

    async with module_pg_pool.acquire() as conn:
        await sync_slots_with_conn(conn, [SlotSyncTarget(name=bucket, slots=1)], schema=schema)
        await conn.execute(
            f'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = 1",
            bucket,
        )

    assert await _pg_claims(module_pg_pool, schema, queue) == []

    async with module_pg_pool.acquire() as conn:
        await sync_slots_with_conn(conn, [SlotSyncTarget(name=bucket, slots=2)], schema=schema)
    assert len(await _pg_claims(module_pg_pool, schema, queue)) == 1


async def test_in_memory_dispatch_headroom_ignores_a_draining_static_reservation_slot() -> None:
    """The InMemoryBackend static fold reads the same drain verdict."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(
        clock=clock,
        cancellation_grace_period=_LOCK_LEASE,
        cleanup_grace_period=_LOCK_LEASE,
    )
    backend.register_actor_config(actor=_ACTOR, queue=_QUEUE)
    table = backend.slot_table
    table.ensure_slots("static-draining", 2)
    holder = await backend.enqueue(
        make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START)
    )
    other = await backend.enqueue(
        make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START)
    )
    claimed = await backend.dispatch_batch(backend._worker_id, [_QUEUE], 2, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, the seam the backend's own tests use.
    assert {row.id for row in claimed} == {holder.id, other.id}
    assert table.acquire("static-draining", holder.id, backend._worker_id, _LONG_LEASE, _START) == 0  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert table.acquire("static-draining", other.id, backend._worker_id, _SHORT_LEASE, _START) == 1  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    await backend.enqueue(make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START))

    table.sync_slots("static-draining", 1, _START)
    later = _START + _SHORT_LEASE + timedelta(seconds=1)
    clock.move_to(later)

    assert await backend.dispatch_batch(backend._worker_id, [_QUEUE], 5, _LOCK_LEASE) == []  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    table.sync_slots("static-draining", 2, later)
    assert len(await backend.dispatch_batch(backend._worker_id, [_QUEUE], 5, _LOCK_LEASE)) == 1  # pyright: ignore[reportPrivateUsage]  # Why: see above.


async def test_in_memory_dispatch_headroom_ignores_a_draining_queue_cap_slot() -> None:
    """The twin's queue-cap fold reads the same signal: a draining slot is
    not headroom, and clearing the mark re-opens admission."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(
        clock=clock,
        cancellation_grace_period=_LOCK_LEASE,
        cleanup_grace_period=_LOCK_LEASE,
    )
    bucket = queue_concurrency_reservation_name(_QUEUE)
    backend.register_actor_config(actor=_ACTOR, queue=_QUEUE)
    backend.register_actor_config(actor="drain_other", queue=_QUEUE)
    table = backend.slot_table
    table.ensure_slots(bucket, 2)

    holder = await backend.enqueue(
        make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START)
    )
    other = await backend.enqueue(
        make_enqueue_args(actor="drain_other", queue=_QUEUE, scheduled_at=_START)
    )
    claimed = await backend.dispatch_batch(backend._worker_id, [_QUEUE], 2, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, the seam the backend's own tests use.
    assert {row.id for row in claimed} == {holder.id, other.id}
    assert table.acquire(bucket, holder.id, backend._worker_id, _LONG_LEASE, _START) == 0  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert table.acquire(bucket, other.id, backend._worker_id, _SHORT_LEASE, _START) == 1  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    await backend.enqueue(make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START))

    # The cap drops below the second slot: it drains, then its holder's lease
    # lapses (past expiry, before the sweep).
    table.sync_slots(bucket, 1, _START)
    later = _START + _SHORT_LEASE + timedelta(seconds=1)
    clock.move_to(later)

    assert await backend.dispatch_batch(backend._worker_id, [_QUEUE], 5, _LOCK_LEASE) == [], (  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        "a draining surplus slot was counted as headroom: the twin was greener than "
        "the claim statement it mirrors"
    )

    table.sync_slots(bucket, 2, later)
    assert len(await backend.dispatch_batch(backend._worker_id, [_QUEUE], 5, _LOCK_LEASE)) == 1  # pyright: ignore[reportPrivateUsage]  # Why: see above.


async def test_in_memory_clearing_a_queue_cap_lets_the_draining_holders_actor_dispatch() -> None:
    """The in-memory claim also treats a cleared cap as unlimited."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(
        clock=clock,
        cancellation_grace_period=_LOCK_LEASE,
        cleanup_grace_period=_LOCK_LEASE,
    )
    bucket = queue_concurrency_reservation_name(_QUEUE)
    backend.register_actor_config(actor=_ACTOR, queue=_QUEUE)
    table = backend.slot_table
    table.ensure_slots(bucket, 1)

    holder = await backend.enqueue(
        make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START)
    )
    claimed = await backend.dispatch_batch(backend._worker_id, [_QUEUE], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, the seam the backend's own tests use.
    assert [row.id for row in claimed] == [holder.id]
    assert table.acquire(bucket, holder.id, backend._worker_id, _LONG_LEASE, _START) == 0  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    pending = await backend.enqueue(
        make_enqueue_args(actor=_ACTOR, queue=_QUEUE, scheduled_at=_START)
    )

    table.sync_slots(bucket, 0, _START)

    claimed_after_clear = await backend.dispatch_batch(backend._worker_id, [_QUEUE], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert [row.id for row in claimed_after_clear] == [pending.id]


async def test_concurrent_acquire_and_shrink_never_lose_a_live_lease(
    store: _SlotStore,
) -> None:
    """Churn an acquire/release loop against a shrink/grow loop: no shrink
    drops a lease, and the table settles at the last cap with nothing left
    draining."""
    await store.resize(4)
    lost: list[str] = []

    async def resize_loop() -> None:
        for cap in (2, 4, 3, 2, 4):
            await store.resize(cap)
            await asyncio.sleep(0)

    async def churn(rounds: int) -> None:
        for _ in range(rounds):
            job_id, worker_id = new_uuid(), new_uuid()
            try:
                lease = await store.acquire(job_id, worker_id, _LONG_LEASE)
            except ReservationUnavailable:
                await asyncio.sleep(0)
                continue
            rows = await store.rows()
            if int(lease) not in rows or rows[int(lease)].job_id != job_id:
                lost.append(f"slot {lease}")
                continue
            await store.release(lease, worker_id)

    await asyncio.gather(resize_loop(), churn(20), churn(20))

    assert lost == [], f"a shrink dropped live leases: {lost}"
    rows = await store.rows()
    assert len(rows) <= 4, "the last cap must bound the row count"
    assert _free_indices(rows) == sorted(rows), "every lease was released before this point"
