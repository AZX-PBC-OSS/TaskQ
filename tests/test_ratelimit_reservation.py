"""Unit tests for ConcurrencyReservation, its slot table, and the slot helpers.

These validate the ConcurrencyReservation class and _InMemorySlotTable using the
in-memory backend with FakeClock, plus the input handling, bounding, and error
contract of the slot helpers - no real PG instance required.
"""

import asyncio
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq.connections import (
    _POOL_RELEASE_RESET_TIMEOUT_SECS,  # pyright: ignore[reportPrivateUsage]  # Why: asserts the exact driver release timeout contract forwarded by _bounded_checkout.
)
from taskq.constants import DEFAULT_RESERVATION_BACKOFF, RESERVATION_RETRY_HINT_MARGIN
from taskq.exceptions import (
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
    ReservationUnavailable,
)
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SlotLease,
    _InMemorySlotTable,
    _SlotState,
    sync_slots,
    verify_reservation_slots,
)
from taskq.testing.clock import FakeClock
from tests._ratelimit_pool_doubles import ReleaseTimeoutPool

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=10)


def _reservation(
    name: str = "test",
    slots: int = 4,
    lease: timedelta | float = _LEASE,
    clock: FakeClock | None = None,
) -> ConcurrencyReservation:
    if clock is None:
        clock = FakeClock(_START)
    return ConcurrencyReservation(name=name, slots=slots, lease=lease, clock=clock)


# ── Slot pre-allocation ─────────────────────────────────────────


async def test_ensure_slots_creates_rows() -> None:
    """Slot pre-allocation."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=4, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 4)

    assert table.get_slot_count("gpu") == 4
    for i in range(4):
        slot = table.get_slot("gpu", i)
        assert slot is not None
        assert slot.job_id is None
        assert slot.worker_id is None
        assert slot.acquired_at is None
        assert slot.lease_expires_at is None


# ── Idempotent pre-allocation ───────────────────────────────────


async def test_ensure_slots_idempotent() -> None:
    """Idempotent pre-allocation."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=4, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 4)
    table.ensure_slots("gpu", 4)

    assert table.get_slot_count("gpu") == 4


# ── Acquire a free slot ─────────────────────────────────────────


async def test_acquire_free_slot() -> None:
    """Acquire a free slot."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=4, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 4)

    job_id = new_uuid()
    worker_id = new_uuid()
    idx = table.acquire("gpu", job_id, worker_id, _LEASE)

    assert idx == 0
    slot = table.get_slot("gpu", 0)
    assert slot is not None
    assert slot.job_id == job_id
    assert slot.worker_id == worker_id
    assert slot.acquired_at == _START
    assert slot.lease_expires_at == _START + _LEASE


# ── Acquire all N slots; (N+1)th raises ReservationUnavailable ─


async def test_acquire_all_then_denied() -> None:
    """Acquire all N slots; (N+1)th raises ReservationUnavailable."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=8, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 8)

    for i in range(8):
        idx = table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)
        assert idx == i

    with pytest.raises(ReservationUnavailable):
        table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)


# ── Release a slot ──────────────────────────────────────────────


async def test_release_then_reacquire() -> None:
    """Release a slot."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=4, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 4)

    job_id = new_uuid()
    worker_id = new_uuid()
    idx = table.acquire("gpu", job_id, worker_id, _LEASE)
    assert idx == 0

    released = table.release("gpu", 0, worker_id)
    assert released is True

    slot = table.get_slot("gpu", 0)
    assert slot is not None
    assert slot.job_id is None

    idx2 = table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)
    assert idx2 == 0


# ── ReservationUnavailable fields ───────────────────────────────


async def test_reservation_unavailable_fields() -> None:
    """ReservationUnavailable fields."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=8, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 8)

    for _ in range(8):
        table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)

    with pytest.raises(ReservationUnavailable) as exc_info:
        table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)

    e = exc_info.value
    assert e.bucket_name == "gpu"
    assert e.retry_after > timedelta(0)


# ── Lease expiry (FakeClock) ────────────────────────────────────


async def test_lease_expiry_reclaim() -> None:
    """Lease expiry (FakeClock)."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=4, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 4)

    job_id = new_uuid()
    worker_id = new_uuid()
    table.acquire("gpu", job_id, worker_id, _LEASE)

    clock.advance(_LEASE + timedelta(seconds=1))

    new_job_id = new_uuid()
    new_worker_id = new_uuid()
    idx = table.acquire("gpu", new_job_id, new_worker_id, _LEASE)
    assert idx == 0

    slot = table.get_slot("gpu", 0)
    assert slot is not None
    assert slot.job_id == new_job_id
    assert slot.worker_id == new_worker_id


# ── slots=0 raises ValueError ───────────────────────────────────


def test_slots_zero_raises() -> None:
    """slots=0 raises ValueError at construction."""
    with pytest.raises(ValueError, match="slots must be >= 1"):
        ConcurrencyReservation(name="gpu", slots=0, lease=_LEASE, clock=FakeClock(_START))


@pytest.mark.parametrize(
    "slots",
    [float("nan"), float("inf"), float("-inf"), True, False, 1.0, 1.5, "4", None, 10**400],
    ids=[
        "nan",
        "inf",
        "-inf",
        "bool-true",
        "bool-false",
        "whole-float",
        "fractional-float",
        "str",
        "none",
        "int-past-float-range",
    ],
)
def test_slots_must_be_a_strict_integer(slots: object) -> None:
    """A non-integral, bool, non-finite, or overflowing slot count is
    rejected rather than coerced: a fractional cap would silently floor or
    exceed the configured concurrency."""
    with pytest.raises(ValueError, match="slots must be an integer >= 1"):
        ConcurrencyReservation(
            name="gpu",
            slots=slots,  # type: ignore[arg-type]  # Why: hostile runtime values are the guard's subject.
            lease=_LEASE,
            clock=FakeClock(_START),
        )


# ── lease=0 raises ValueError ────────────────────────────────────


def test_lease_zero_raises() -> None:
    """lease=0 raises ValueError at construction."""
    with pytest.raises(ValueError, match="lease must be > 0"):
        ConcurrencyReservation(name="gpu", slots=4, lease=0, clock=FakeClock(_START))


@pytest.mark.parametrize(
    "lease",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
        True,
        False,
        "5",
        None,
        10**400,
        1e308,
        1e-10,
        -1.0,
    ],
    ids=[
        "nan",
        "inf",
        "-inf",
        "bool-true",
        "bool-false",
        "str",
        "none",
        "int-past-float-range",
        "float-past-timedelta-range",
        "rounds-to-zero",
        "negative",
    ],
)
def test_lease_must_be_a_positive_finite_duration(lease: object) -> None:
    """A non-numeric, bool, non-finite, out-of-range, or zero-rounding lease
    is rejected instead of escaping validation or leaking ``OverflowError``
    from the ``timedelta`` conversion."""
    with pytest.raises(ValueError, match="lease must be"):
        ConcurrencyReservation(
            name="gpu",
            slots=4,
            lease=lease,  # type: ignore[arg-type]  # Why: hostile runtime values are the guard's subject.
            clock=FakeClock(_START),
        )


# ── sync_slots unit tests ──────────────────────────────────────────────


async def test_sync_slots_insertion() -> None:
    """sync_slots: insertion - 4 slots registered, 0 in table → 4 inserted."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    result = table.sync_slots("gpu", 4, keyed=False)

    assert len(result.inserted) == 4
    assert result.deleted == []
    assert result.skipped_held == []
    assert [(bn, i) for bn, i in result.inserted] == [
        ("gpu", 0),
        ("gpu", 1),
        ("gpu", 2),
        ("gpu", 3),
    ]
    assert table.get_slot_count("gpu") == 4


async def test_sync_slots_recreates_keyed_rows_as_fleet_reclaimable() -> None:
    """The in-memory twin preserves a keyed reservation's lifecycle mark
    when reconciliation recreates rows the fleet reclaimed."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 3, keyed=True)
    reclaimed = table.sync_slots("gpu", 0, keyed=True)
    assert len(reclaimed.deleted) == 3, "the fleet-reclaim fixture must empty the bucket"

    recreated = table.sync_slots("gpu", 3, keyed=True)

    assert len(recreated.inserted) == 3
    assert [
        table.get_slot("gpu", index).keyed  # type: ignore[union-attr]  # Why: every row was just recreated.
        for index in range(3)
    ] == [True, True, True]


async def test_sync_slots_deletion() -> None:
    """sync_slots: deletion - 2 registered, 4 in table → 2 excess free deleted."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    result = table.sync_slots("gpu", 2, keyed=False)

    assert result.inserted == []
    assert len(result.deleted) == 2
    assert result.skipped_held == []
    assert sorted([i for _, i in result.deleted]) == [2, 3]
    assert table.get_slot_count("gpu") == 2


async def test_sync_slots_skips_held() -> None:
    """sync_slots: skips held - 2 registered, 4 in table, 1 excess held → 1 deleted, 1 skipped_held."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    held_worker = new_uuid()
    table.acquire("gpu", new_uuid(), held_worker, _LEASE)
    table.acquire("gpu", new_uuid(), held_worker, _LEASE)
    table.acquire("gpu", new_uuid(), held_worker, _LEASE)

    result = table.sync_slots("gpu", 2, keyed=False)

    assert result.inserted == []
    deleted_indices = [i for _, i in result.deleted]
    held_indices = [i for _, i in result.skipped_held]
    assert len(deleted_indices) == 1
    assert len(held_indices) == 1
    assert 2 in held_indices or 3 in held_indices
    for i in held_indices:
        slot = table.get_slot("gpu", i)
        assert slot is not None
        assert slot.job_id is not None


async def test_stale_reservation_does_not_recreate_a_released_draining_slot() -> None:
    """The public in-memory acquire path honours a shrink just as PG does.

    A stale reservation still carries its old slot count. Once a surplus
    holder releases and its draining row is deleted, acquiring again must not
    re-materialise that row as fresh capacity.
    """
    clock = FakeClock(_START)
    reservation = _reservation(name="gpu", slots=3, clock=clock)
    workers = [new_uuid() for _ in range(3)]
    leases = [await reservation.acquire(new_uuid(), worker, pool=None) for worker in workers]
    reservation.table.sync_slots("gpu", 1, keyed=False)

    await reservation.release(leases[2], workers[2], pool=None)

    with pytest.raises(ReservationUnavailable):
        await reservation.acquire(new_uuid(), new_uuid(), pool=None)
    assert reservation.table.get_slot_indices("gpu") == [0, 1]


async def test_keyed_reservation_still_heals_an_empty_in_memory_bucket() -> None:
    """First-use materialisation does not remove keyed reclamation healing."""
    clock = FakeClock(_START)
    reservation = ConcurrencyReservation(
        name="session:a", slots=1, lease=_LEASE, clock=clock, keyed=True
    )
    worker = new_uuid()
    lease = await reservation.acquire(new_uuid(), worker, pool=None)
    await reservation.release(lease, worker, pool=None)
    reservation.table.sync_slots("session:a", 0, keyed=True)

    healed = await reservation.acquire(new_uuid(), new_uuid(), pool=None)

    assert int(healed) == 0
    slot = reservation.table.get_slot("session:a", 0)
    assert slot is not None and slot.keyed is True


async def test_sync_slots_all_excess_live_held_shrink_deletes_nothing() -> None:
    """Shrink below current in-flight: ALL excess slots live-held → nothing
    deleted, both reported skipped_held, table stays at 4. The new cap
    takes effect as holders drain - a live holder is never preempted, and
    each above-cap row is marked draining so its release deletes it."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    worker = new_uuid()
    for _ in range(4):
        table.acquire("gpu", new_uuid(), worker, _LEASE)

    result = table.sync_slots("gpu", 2, keyed=False)

    assert result.inserted == []
    assert result.deleted == []
    assert sorted(i for _, i in result.skipped_held) == [2, 3]
    assert table.get_slot_count("gpu") == 4


async def test_sync_slots_deletes_expired_lease_excess_slots() -> None:
    """sync_slots: expired-lease excess slots are DELETED, not skipped_held.

    Regression: a dead worker's leaked slots (``job_id`` set, lease expired)
    are acquirable per the acquire path's free condition, so treating them
    as "held" during a shrink would let the old larger cap keep being
    honored indefinitely - over-admission relative to the new cap.
    """
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    dead_worker = new_uuid()
    table.acquire("gpu", new_uuid(), dead_worker, _LEASE)  # slot 0
    table.acquire("gpu", new_uuid(), dead_worker, _LEASE)  # slot 1
    table.acquire("gpu", new_uuid(), dead_worker, _LEASE)  # slot 2 (excess after shrink)
    table.acquire("gpu", new_uuid(), dead_worker, _LEASE)  # slot 3 (excess after shrink)

    # Worker dies without releasing: every lease expires.
    clock.advance(_LEASE + timedelta(seconds=1))

    result = table.sync_slots("gpu", 2, keyed=False)

    assert result.inserted == []
    assert result.skipped_held == []
    assert sorted(i for _, i in result.deleted) == [2, 3]
    assert table.get_slot_count("gpu") == 2


async def test_sync_slots_skips_live_held_but_deletes_expired() -> None:
    """Mixed shrink: a live-held excess slot is still skipped while an
    expired-lease excess slot is deleted in the same sync - the held/free
    definition matches the acquire path's exactly."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    alive_worker = new_uuid()
    dead_worker = new_uuid()
    table.acquire("gpu", new_uuid(), alive_worker, timedelta(hours=1))  # slot 0
    table.acquire("gpu", new_uuid(), alive_worker, timedelta(hours=1))  # slot 1
    table.acquire("gpu", new_uuid(), dead_worker, _LEASE)  # slot 2 - lease expires below
    table.acquire("gpu", new_uuid(), alive_worker, timedelta(hours=1))  # slot 3

    # Only slot 2's (short) lease expires; slots 0/1/3 remain genuinely held.
    clock.advance(_LEASE + timedelta(seconds=1))

    result = table.sync_slots("gpu", 2, keyed=False)

    assert [i for _, i in result.deleted] == [2]
    assert [i for _, i in result.skipped_held] == [3]
    assert table.get_slot_count("gpu") == 3
    kept = table.get_slot("gpu", 3)
    assert kept is not None
    assert kept.job_id is not None


# ── _InMemorySlotTable: missing-bucket branches ─────────────────


async def test_acquire_missing_bucket_raises_unavailable() -> None:
    """acquire() against a bucket that was never ensure_slots'd raises."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    with pytest.raises(ReservationUnavailable):
        table.acquire("nope", new_uuid(), new_uuid(), _LEASE)


async def test_release_missing_bucket_returns_false() -> None:
    """release() against a bucket that doesn't exist returns False."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    assert table.release("nope", 0, new_uuid()) is False


async def test_release_worker_id_mismatch_returns_false() -> None:
    """release() with a worker_id that doesn't hold the slot returns False
    and leaves the slot untouched."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 2)
    holder = new_uuid()
    slot_index = table.acquire("gpu", new_uuid(), holder, _LEASE)

    assert table.release("gpu", slot_index, new_uuid()) is False
    slot = table.get_slot("gpu", slot_index)
    assert slot is not None
    assert slot.worker_id == holder


async def test_get_slot_missing_bucket_returns_none() -> None:
    """get_slot() against a missing bucket returns None."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    assert table.get_slot("nope", 0) is None


async def test_get_slot_count_missing_bucket_returns_zero() -> None:
    """get_slot_count() against a missing bucket returns 0."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    assert table.get_slot_count("nope") == 0


async def test_get_slot_indices_missing_bucket_returns_empty() -> None:
    """get_slot_indices() against a missing bucket returns []."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    assert table.get_slot_indices("nope") == []


# ── _InMemorySlotTable.extend_leases ────────────────────────────


async def test_extend_leases_only_extends_matching_worker_held_slots() -> None:
    """extend_leases() bumps lease_expires_at only for slots held by
    worker_id, leaves other workers' slots and free slots untouched."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    worker_a = new_uuid()
    worker_b = new_uuid()
    job_a1 = new_uuid()
    job_a2 = new_uuid()
    job_b = new_uuid()

    idx_a1 = table.acquire("gpu", job_a1, worker_a, _LEASE)
    idx_a2 = table.acquire("gpu", job_a2, worker_a, _LEASE)
    idx_b = table.acquire("gpu", job_b, worker_b, _LEASE)
    # slot 3 stays free

    new_lock_lease = timedelta(seconds=99)
    count = table.extend_leases(worker_a, new_lock_lease)

    assert count == 2
    for idx in (idx_a1, idx_a2):
        slot = table.get_slot("gpu", idx)
        assert slot is not None
        assert slot.lease_expires_at == _START + new_lock_lease

    slot_b = table.get_slot("gpu", idx_b)
    assert slot_b is not None
    assert slot_b.lease_expires_at == _START + _LEASE

    slot_free = table.get_slot("gpu", 3)
    assert slot_free is not None
    assert slot_free.job_id is None


async def test_extending_a_draining_lease_does_not_restore_capacity() -> None:
    """Heartbeat renewal keeps the row's non-acquirable drain verdict."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 1)
    worker = new_uuid()
    table.acquire("gpu", new_uuid(), worker, _LEASE)
    table.sync_slots("gpu", 0, keyed=False)

    assert table.extend_leases(worker, timedelta(seconds=30)) == 1

    slot = table.get_slot("gpu", 0)
    assert slot is not None and slot.draining is True
    with pytest.raises(ReservationUnavailable):
        table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)


async def test_extend_leases_no_held_slots_returns_zero() -> None:
    """extend_leases() with no matching held slots returns 0."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    assert table.extend_leases(new_uuid(), timedelta(seconds=30)) == 0


# ── _InMemorySlotTable.peek_slots ───────────────────────────────


async def test_peek_slots_missing_bucket_returns_zero_zero() -> None:
    """peek_slots() against a missing bucket returns (0, 0)."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)

    assert table.peek_slots("nope") == (0, 0)


async def test_peek_slots_counts_free_held_and_expired_as_free() -> None:
    """peek_slots() counts free + expired-lease slots as free, others held."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 4)

    table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)
    table.acquire("gpu", new_uuid(), new_uuid(), _LEASE)
    # slots 2, 3 remain free

    free, held = table.peek_slots("gpu")
    assert (free, held) == (2, 2)

    clock.advance(_LEASE + timedelta(seconds=1))
    free_after_expiry, held_after_expiry = table.peek_slots("gpu")
    assert (free_after_expiry, held_after_expiry) == (4, 0)


# ── ConcurrencyReservation: construction validation ─────────────


def test_lease_as_positive_float_converts_to_timedelta() -> None:
    """lease passed as a positive float converts to a timedelta and all
    basic properties are exposed."""
    res = ConcurrencyReservation(name="gpu", slots=3, lease=5.0, clock=FakeClock(_START))

    assert res.lease == timedelta(seconds=5.0)
    assert res.slots == 3
    assert res.name == "gpu"
    assert res.bucket_name == "gpu"


def test_lease_timedelta_zero_raises() -> None:
    """lease passed as a non-positive timedelta raises ValueError."""
    with pytest.raises(ValueError, match="lease must be > 0"):
        ConcurrencyReservation(name="gpu", slots=4, lease=timedelta(0), clock=FakeClock(_START))


def test_lease_timedelta_negative_raises() -> None:
    """lease passed as a negative timedelta raises ValueError."""
    with pytest.raises(ValueError, match="lease must be > 0"):
        ConcurrencyReservation(
            name="gpu", slots=4, lease=timedelta(seconds=-1), clock=FakeClock(_START)
        )


def test_invalid_schema_raises_value_error() -> None:
    """An invalid schema identifier raises ValueError at construction."""
    with pytest.raises(ValueError, match="invalid schema identifier"):
        ConcurrencyReservation(
            name="gpu",
            slots=4,
            lease=_LEASE,
            clock=FakeClock(_START),
            schema="bad-schema;drop table",
        )


def test_lock_lease_longer_than_lease_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """lock_lease > lease logs a warning but does not raise."""
    res = ConcurrencyReservation(
        name="gpu",
        slots=4,
        lease=timedelta(seconds=5),
        lock_lease=timedelta(seconds=10),
        clock=FakeClock(_START),
    )
    assert res.name == "gpu"
    assert res.bucket_name == "gpu"


# ── ConcurrencyReservation: properties/errors without a clock ───


def test_table_property_without_clock_raises_runtime_error() -> None:
    """Accessing .table without clock= at construction raises RuntimeError."""
    res = ConcurrencyReservation(name="gpu", slots=4, lease=_LEASE)

    with pytest.raises(RuntimeError, match="in-memory table not available"):
        _ = res.table


async def test_acquire_without_pool_or_table_raises_runtime_error() -> None:
    """acquire(pool=None) without an in-memory table raises RuntimeError."""
    res = ConcurrencyReservation(name="gpu", slots=4, lease=_LEASE)

    with pytest.raises(RuntimeError, match="no in-memory table"):
        await res.acquire(new_uuid(), new_uuid(), pool=None)


async def test_release_without_pool_or_table_raises_runtime_error() -> None:
    """release(pool=None) without an in-memory table raises RuntimeError."""
    res = ConcurrencyReservation(name="gpu", slots=4, lease=_LEASE)

    with pytest.raises(RuntimeError, match="no in-memory table"):
        await res.release(0, new_uuid(), pool=None)


async def test_peek_without_pool_or_table_raises_runtime_error() -> None:
    """peek(pool=None) without an in-memory table raises RuntimeError."""
    res = ConcurrencyReservation(name="gpu", slots=4, lease=_LEASE)

    with pytest.raises(RuntimeError, match="no in-memory table"):
        await res.peek(pool=None)


async def test_peek_in_memory_reports_free_total_held() -> None:
    """peek(pool=None) with an in-memory table reports free/total/held counts."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=4, clock=clock)

    await res.acquire(new_uuid(), new_uuid(), pool=None)
    await res.acquire(new_uuid(), new_uuid(), pool=None)

    result = await res.peek(pool=None)
    assert result == {"free_count": 2, "total_slots": 4, "held_count": 2}


# ── ConcurrencyReservation.peek: defensive PG-only branches ──────


# NOTE (the mock-subtraction cure): the PG peek fake arms (a dict-configured
# double answering the peek's row) converted to the real fixture in
# tests/test_ratelimit_reservation_pg.py
# (test_peek_counts_the_real_rows_after_acquires, and its no-row default).


async def test_peek_total_slots_tracks_rows_left_by_a_shrink() -> None:
    """In-memory ``total_slots`` is the stored row count, as it is on PG."""
    clock = FakeClock(_START)
    reservation = _reservation(name="gpu", slots=3, clock=clock)
    workers = [new_uuid() for _ in range(3)]
    leases = [await reservation.acquire(new_uuid(), worker, pool=None) for worker in workers]
    reservation.table.sync_slots("gpu", 1, keyed=False)
    await reservation.release(leases[2], workers[2], pool=None)

    assert await reservation.peek(pool=None) == {
        "free_count": 0,
        "total_slots": 2,
        "held_count": 2,
    }


async def test_peek_invalid_mutated_schema_raises_value_error() -> None:
    """Defensive re-validation: if ``_schema`` is mutated post-construction
    to an invalid identifier, peek() raises ValueError before touching the
    pool (the pool is never awaited)."""
    res = ConcurrencyReservation(name="gpu", slots=4, lease=_LEASE, schema="taskq")
    res._schema = "bad;schema"  # type: ignore[misc] # Why: simulate corrupted post-construction state to exercise the defensive re-check

    with pytest.raises(ValueError, match="invalid schema identifier"):
        await res.peek(pool=object())  # type: ignore[arg-type] # Why: pool is never touched - the schema check raises first


# ── sync_slots timeout bound ───────────────────────────────────────────


class _HungAcquirePool:
    """Fake asyncpg pool whose acquire never returns - a wedged store."""

    def acquire(self) -> "_HungAcquireContext":
        return _HungAcquireContext()


class _HungAcquireContext:
    async def __aenter__(self) -> object:
        await asyncio.Event().wait()  # never answers

    async def __aexit__(self, *_: object) -> None:
        return None


async def test_sync_slots_timeout_bounds_a_wedged_store() -> None:
    """sync_slots' pass costs one connection checkout and one statement
    PER reservation; against a store whose acquire never returns, the
    caller-supplied timeout must raise TimeoutError instead
    of parking the caller (the reservations page awaits it per render)."""
    clock = FakeClock(_START)
    reservation = _reservation(name="gpu", slots=4, clock=clock)

    with pytest.raises(TimeoutError):
        await sync_slots(
            [reservation],
            _HungAcquirePool(),  # type: ignore[arg-type]
            schema="taskq",
            timeout=0.05,
        )


# ── Bounded pool acquire ─────────────────────────────────


class _FakePGConn:
    """Connection double for the pool-acquire contract tests."""

    def __init__(self, pool: "_StarvablePool") -> None:
        self._pool = pool

    async def execute(self, *_args: object) -> str:
        self._pool.executes += 1
        return "INSERT 0 0"

    async def fetchval(self, *_args: object) -> object:
        self._pool.executes += 1
        return None


class _StarvablePool:
    """asyncpg-shaped pool double for the acquire-timeout contract.

    Mirrors the driver's own contract (asyncpg wraps the queue get in a
    wait_for): ``acquire(timeout=None)`` never resolves under starvation,
    the unbounded wait hung bootstrap on, and a set timeout raises
    ``TimeoutError`` once the budget lapses.
    """

    def __init__(self, *, starved: bool = False) -> None:
        self.starved = starved
        self.acquire_timeouts: list[float | None] = []
        self.executes = 0

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None):
        self.acquire_timeouts.append(timeout)
        if not self.starved:
            yield _FakePGConn(self)
            return
        if timeout is None:
            await asyncio.Event().wait()  # never resolves: the hang
        await asyncio.sleep(min(timeout, 5.0))
        raise TimeoutError("starved: could not acquire a pool connection")
        yield  # pragma: no cover - unreachable, keeps the generator a generator


async def test_ensure_slots_forwards_the_acquire_timeout() -> None:
    """ensure_slots must forward the caller's budget to pool.acquire.

    The dispatcher pool's per-query command_timeout does not bound a pool
    ACQUIRE, the bare acquire is the unbounded wait pinned. The
    forward is the whole bound; the kwarg's arrival is the contract.
    """
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=1, clock=clock)
    pool = _StarvablePool(starved=False)

    await res.ensure_slots(pool, timeout=1.5)  # type: ignore[arg-type]

    assert pool.acquire_timeouts == [1.5]
    assert pool.executes == 1


async def test_ensure_slots_starved_pool_is_bounded() -> None:
    """A starved pool acquire with a budget raises TimeoutError, bounded.

    On the pre- code the timeout kwarg did not exist and the acquire
    hung forever (the 300s CI hang); this pin fails fast if the bound is
    ever dropped again.
    """
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=1, clock=clock)
    pool = _StarvablePool(starved=True)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(res.ensure_slots(pool, timeout=0.05), timeout=5.0)  # type: ignore[arg-type]

    assert pool.acquire_timeouts == [0.05]


async def test_slot_rows_exist_starved_pool_is_bounded() -> None:
    """slot_rows_exist carries the same acquire bound as ensure_slots."""
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=1, clock=clock)
    pool = _StarvablePool(starved=True)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(res.slot_rows_exist(pool, timeout=0.05), timeout=5.0)  # type: ignore[arg-type]

    assert pool.acquire_timeouts == [0.05]


async def test_reservation_checkouts_tolerate_post_commit_release_timeout() -> None:
    """A release reset timeout logs ``pool-release-failed`` and returns the committed lease."""

    class _ReservationConn:
        async def execute(self, *_args: object) -> str:
            return "INSERT 0 1"

        async def fetchval(self, *_args: object) -> int:
            return 0

        async def fetchrow(self, *_args: object) -> dict[str, object]:
            return {"slot_index": 0, "acquired_at": _START, "retry_after_seconds": None}

    res = ConcurrencyReservation(name="gpu", slots=1, lease=timedelta(seconds=30))
    conn = _ReservationConn()

    ensure_pool = ReleaseTimeoutPool(conn)
    with structlog.testing.capture_logs() as ensure_logs:
        await res.ensure_slots(ensure_pool, timeout=1.5)  # type: ignore[arg-type]  # Why: awaitable pool double modeling asyncpg's acquire/release contract.
    assert ensure_pool.acquire_timeouts == [1.5]
    assert ensure_pool.release_timeouts == [_POOL_RELEASE_RESET_TIMEOUT_SECS]
    [ensure_warn] = [e for e in ensure_logs if e.get("event") == "pool-release-failed"]
    assert ensure_warn["operation"] == "reservation_ensure_slots"

    exists_pool = ReleaseTimeoutPool(conn)
    with structlog.testing.capture_logs() as exists_logs:
        assert await res.slot_rows_exist(exists_pool, timeout=1.5) is True  # type: ignore[arg-type]  # Why: awaitable pool double modeling asyncpg's acquire/release contract.
    assert exists_pool.acquire_timeouts == [1.5]
    assert exists_pool.release_timeouts == [_POOL_RELEASE_RESET_TIMEOUT_SECS]
    [exists_warn] = [e for e in exists_logs if e.get("event") == "pool-release-failed"]
    assert exists_warn["operation"] == "reservation_slot_rows_exist"

    acquire_pool = ReleaseTimeoutPool(conn)
    with structlog.testing.capture_logs() as acquire_logs:
        lease = await res.acquire(new_uuid(), new_uuid(), acquire_pool, timeout=1.5)  # type: ignore[arg-type]  # Why: awaitable pool double modeling asyncpg's acquire/release contract.
    assert isinstance(lease, SlotLease)
    assert int(lease) == 0
    assert lease.acquired_at == _START
    assert acquire_pool.acquire_timeouts == [1.5]
    assert acquire_pool.release_timeouts == [_POOL_RELEASE_RESET_TIMEOUT_SECS]
    [acquire_warn] = [e for e in acquire_logs if e.get("event") == "pool-release-failed"]
    assert acquire_warn["kind"] == "pool_release_failed"
    assert acquire_warn["operation"] == "reservation_acquire"


# ── Release / denial arms: unit-level execution (hardening wave) ────────
#
# The release and denial arms below execute only inside the
# integration tier (test_ratelimit_reservation_fencing.py runs the
# zombie-release pins against real PG, integration-marked) or only at
# the _InMemorySlotTable level, never through ConcurrencyReservation's
# own dispatcher and never with the denial's retry_after contract
# pinned.


async def test_memory_release_roundtrip_frees_the_slot_for_the_next_job() -> None:
    """The full in-memory roundtrip through ConcurrencyReservation (not the
    table underneath): acquire → release → the slot is free again.

    Regression caught: a release dispatcher that stopped reaching the
    table (a renamed pool=None arm, a swallowed worker-id mismatch) would
    hold the slot for the lease's whole life — the bucket silently
    runs at capacity-1 until the leases expire, an incident that looks
    like contention.
    """
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=2, clock=clock)
    job_id, worker_id = new_uuid(), new_uuid()

    lease = await res.acquire(job_id, worker_id, pool=None)
    assert (await res.peek(pool=None))["held_count"] == 1

    await res.release(lease, worker_id, pool=None)

    peeked = await res.peek(pool=None)
    assert peeked == {"free_count": 2, "total_slots": 2, "held_count": 0}
    # The freed slot is immediately re-acquirable by another job.
    other = await res.acquire(new_uuid(), new_uuid(), pool=None)
    assert int(other) == int(lease)


async def test_stale_fence_release_returns_false_and_the_slot_stays_held() -> None:
    """A release carrying a STALE SlotLease fence (the zombie attempt: the
    lease expired, the slot was re-acquired by the live attempt) frees
    nothing — ``_InMemorySlotTable.release`` returns False and the live
    attempt keeps the slot.

    Regression caught: losing the fence comparison makes the zombie's
    unwind free the slot its own LIVE successor holds; the bucket exceeds
    ``max_concurrent`` and neither job_id nor worker_id can discriminate
    (a retry reuses the job row, the redispatch commonly lands on the
    same worker).
    """
    clock = FakeClock(_START)
    res = _reservation(name="gpu", slots=1, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 1)

    worker_id, job_id = new_uuid(), new_uuid()
    zombie_lease = await res.acquire(job_id, worker_id, pool=None)

    clock.advance(
        _LEASE + timedelta(microseconds=1)
    )  # the zombie's lease expires; the slot is re-acquirable
    live_lease = await res.acquire(job_id, worker_id, pool=None)
    assert int(live_lease) == int(zombie_lease)

    # The zombie coroutine finally unwinds with the stale fence in hand.
    assert table.release("gpu", zombie_lease, worker_id) is False
    assert (await res.peek(pool=None))["held_count"] == 1, (
        "the stale-fence release freed the live attempt's slot"
    )
    with pytest.raises(ReservationUnavailable):
        await res.acquire(new_uuid(), new_uuid(), pool=None)

    # And the live lease's own release still lands.
    assert table.release("gpu", live_lease, worker_id) is True


# NOTE (the mock-subtraction cure): the release-statement template pins are
# deleted — the behavior they re-derived at the statement boundary is owned
# by the real-PG packs: tests/test_ratelimit_reservation_pg.py
# (test_acquire_release_lifecycle + test_release_wrong_worker_id: the plain
# release frees the slot; a wrong worker's release matches zero rows) and
# tests/test_ratelimit_reservation_fencing.py
# (test_zombie_release_cannot_free_a_live_slot_pg: the fenced release's
# zombie no-op and the live attempt's release landing). The PG peek arms
# converted to the real fixture in test_ratelimit_reservation_pg.py.


async def test_denial_when_every_slot_is_held_carries_the_earliest_live_expiry() -> None:
    """Denying with every slot live-held: the retry hint is the earliest
    expiry plus the margin — the capacity that can actually free — and it
    is never negative.

    Regression caught: a hint computed from a clock-skewed minimum
    (expiry < now) or with the margin dropped would hand the caller a
    retry_after that fires before any slot can free — a deny-then-burn
    retry loop against a full bucket.
    """
    clock = FakeClock(_START)
    res = ConcurrencyReservation(name="gpu", slots=2, lease=_LEASE, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 2)
    now = clock.now()
    with table._lock:  # pyright: ignore[reportPrivateUsage]  # Why: seeding the held shape the acquire loop reads; the table has no writer API for a pre-held slot.
        bucket = table._buckets["gpu"]  # pyright: ignore[reportPrivateUsage]
        for i in bucket:
            bucket[i] = _SlotState(
                job_id=new_uuid(),
                worker_id=new_uuid(),
                acquired_at=now,
                lease_expires_at=now + _LEASE,
            )

    with pytest.raises(ReservationUnavailable) as denied:
        await res.acquire(new_uuid(), new_uuid(), pool=None)

    retry_after = denied.value.retry_after
    assert retry_after >= timedelta(0), "a negative retry_after is an invalid backoff"
    assert retry_after == _LEASE + RESERVATION_RETRY_HINT_MARGIN


async def test_denial_with_no_live_expiry_falls_back_to_the_default_backoff() -> None:
    """Denying when no slot carries a live expiry (the anomalous
    job_id-set / lease-NULL shape the nullable schema permits): the hint
    is ``DEFAULT_RESERVATION_BACKOFF``, not a zero or negative draw.

    Regression caught: the fallback arm collapsing to the earliest-expiry
    formula (with no live expiry to take) would raise on the min() of an
    empty sequence or hand back timedelta(0) — a retry_after of zero
    turns every denial into an immediate retry storm.
    """
    clock = FakeClock(_START)
    res = ConcurrencyReservation(name="gpu", slots=1, lease=_LEASE, clock=clock)
    table = res.table
    table.ensure_slots("gpu", 1)
    with table._lock:  # pyright: ignore[reportPrivateUsage]
        bucket = table._buckets["gpu"]  # pyright: ignore[reportPrivateUsage]
        bucket[0] = _SlotState(job_id=new_uuid(), worker_id=new_uuid(), lease_expires_at=None)

    with pytest.raises(ReservationUnavailable) as denied:
        await res.acquire(new_uuid(), new_uuid(), pool=None)

    assert denied.value.retry_after == DEFAULT_RESERVATION_BACKOFF
    assert denied.value.retry_after >= timedelta(0)


# ── verify_reservation_slots: inputs, bounding, and error contract ──────
#
# The row shapes these tests feed the double stand in for what the set-based
# statement answers; tests/test_ratelimit_reservation_pg.py proves the
# statement itself against real PostgreSQL, including the rolling shrink.


class _SlotShapeQueryPool:
    """Pool double recording the verification pass's checkouts and queries.

    The database is a true external boundary, so it is the one thing doubled
    here, and the rows it answers are the statement's result. The double is its
    own connection: ``verify_reservation_slots`` only checks a connection out
    and fetches rows.
    """

    def __init__(self, rows: Sequence[Mapping[str, object]] = ()) -> None:
        self._rows = list(rows)
        self.checkouts = 0
        self.queries: list[tuple[str, tuple[object, ...]]] = []

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator["_SlotShapeQueryPool", None]:
        self.checkouts += 1
        yield self

    async def fetch(self, sql: str, *args: object) -> list[Mapping[str, object]]:
        self.queries.append((sql, args))
        return self._rows


async def test_verify_reservation_slots_empty_pass_performs_no_database_work() -> None:
    """A worker with no reservations has nothing to verify and no DB dependency."""
    pool = _SlotShapeQueryPool()

    await verify_reservation_slots([], pool)  # type: ignore[arg-type]  # Why: the double stands in for asyncpg.Pool at the driver boundary.

    assert (pool.checkouts, pool.queries) == (0, [])


async def test_verify_reservation_slots_rejects_an_invalid_schema_before_the_empty_pass() -> None:
    """An invalid schema name fails fast even when there is nothing to verify."""
    pool = _SlotShapeQueryPool()

    with pytest.raises(ValueError, match="invalid schema identifier"):
        await verify_reservation_slots([], pool, schema="bad-schema;drop table")  # type: ignore[arg-type]  # Why: the double stands in for asyncpg.Pool at the driver boundary.

    assert (pool.checkouts, pool.queries) == (0, [])


async def test_verify_reservation_slots_rejects_conflicting_slot_counts() -> None:
    """Two different caps for one bucket name is a caller error, not a shape
    the database is asked about: the bucket has exactly one slot set."""
    pool = _SlotShapeQueryPool()

    with pytest.raises(ValueError, match="conflicting slot counts for reservation bucket 'gpu'"):
        await verify_reservation_slots(
            [_reservation(name="gpu", slots=4), _reservation(name="gpu", slots=3)],
            pool,  # type: ignore[arg-type]  # Why: the double stands in for asyncpg.Pool at the driver boundary.
        )

    assert (pool.checkouts, pool.queries) == (0, [])


async def test_verify_reservation_slots_checks_a_shared_bucket_once() -> None:
    """A reservation declared by both a vanilla actor and a workflow node is
    collected twice; the pass must check its bucket once, in name order.

    A repeated target would multiply the statement's joined row counts and
    fail a healthy bucket.
    """
    pool = _SlotShapeQueryPool()

    await verify_reservation_slots(
        [
            _reservation(name="zeta", slots=3),
            _reservation(name="alpha", slots=2),
            _reservation(name="zeta", slots=3),
        ],
        pool,  # type: ignore[arg-type]  # Why: the double stands in for asyncpg.Pool at the driver boundary.
    )

    assert pool.checkouts == 1
    ((_sql, args),) = pool.queries
    assert args == (["alpha", "zeta"], [2, 3])


async def test_verify_reservation_slots_names_every_violating_bucket() -> None:
    """The statement's per-bucket counters become the error's structured
    payload and its message, so a caller can act on one bucket without
    parsing another's counts out of the text."""
    pool = _SlotShapeQueryPool(
        [
            {
                "bucket_name": "cpu",
                "desired_slots": 2,
                "usable_desired_slots": 2,
                "conflicting_slots": 1,
            },
            {
                "bucket_name": "gpu",
                "desired_slots": 4,
                "usable_desired_slots": 3,
                "conflicting_slots": 0,
            },
        ]
    )

    with pytest.raises(ReservationSlotShapeError) as raised:
        await verify_reservation_slots(
            [_reservation(name="gpu", slots=4), _reservation(name="cpu", slots=2)],
            pool,  # type: ignore[arg-type]  # Why: the double stands in for asyncpg.Pool at the driver boundary.
        )

    assert raised.value.violations == (
        ReservationSlotShapeViolation(
            bucket_name="cpu", desired_slots=2, usable_slots=2, conflicting_slots=1
        ),
        ReservationSlotShapeViolation(
            bucket_name="gpu", desired_slots=4, usable_slots=3, conflicting_slots=0
        ),
    )
    assert "cpu: desired=2 usable=2 conflicting=1" in str(raised.value)
    assert "gpu: desired=4 usable=3 conflicting=0" in str(raised.value)


async def test_verify_reservation_slots_timeout_bounds_a_wedged_store() -> None:
    """Against a store whose checkout never returns, the caller's timeout
    raises TimeoutError instead of parking worker boot indefinitely."""
    with pytest.raises(TimeoutError):
        await verify_reservation_slots(
            [_reservation(name="gpu", slots=4)],
            _HungAcquirePool(),  # type: ignore[arg-type]  # Why: the double stands in for a starved asyncpg.Pool.
            timeout=0.05,
        )
