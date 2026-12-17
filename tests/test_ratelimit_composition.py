"""Unit tests for and-composition: acquire_for_actor / release_for_actor.

Tests through and.
The behaviour tests use in-memory backends (``backend="memory"``) with
``FakeClock``, plus the recording checkout pool from
``tests._ratelimit_pool_doubles`` where a PostgreSQL admission is under test -
no Redis or PG instance required.
"""

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from importlib import import_module
from typing import Any, Literal
from uuid import UUID

import pytest
import structlog
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.constants import DEFAULT_RESERVATION_BACKOFF, RESERVATION_RETRY_HINT_MARGIN
from taskq.exceptions import (
    RateLimitDependencyUnavailable,
    RateLimitStoreCorrupt,
    ReservationUnavailable,
)
from taskq.ratelimit.composition import (
    AcquiredResource,
    RateLimitHandle,
    ReservationHandle,
)
from taskq.ratelimit.decision import RateLimitDecision
from taskq.ratelimit.refs import KeyedRateLimitRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation, SlotLease
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.otel import counter_data_points
from tests._ratelimit_pool_doubles import RecordingCheckoutPool
from tests._ratelimit_store_gates import (
    GatedTokenBucket,
    assert_no_unretrieved_task_outcomes,
    expect_cancellation,
)
from tests._virtual_clock import run_virtual

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _TenantPayload(BaseModel):
    tenant_id: str


def _token_bucket(
    name: str = "tb",
    capacity: float = 10.0,
    refill: float = 1.0,
) -> TokenBucket:
    return TokenBucket(name=name, capacity=capacity, refill_per_second=refill, backend="memory")


def _reservation(
    name: str = "res",
    slots: int = 4,
    lease: timedelta = timedelta(seconds=10),
    clock: FakeClock | None = None,
) -> ConcurrencyReservation:
    if clock is None:
        clock = FakeClock(_START)
    return ConcurrencyReservation(name=name, slots=slots, lease=lease, clock=clock)


def _setup_registry(
    clock: FakeClock | None = None,
) -> tuple[RateLimitRegistry, FakeClock]:
    if clock is None:
        clock = FakeClock(_START)
    return RateLimitRegistry(), clock


# ── All succeed - reservations + rate limits acquired in order ──


async def test_all_succeed() -> None:
    """All succeed - handles have M+N entries in acquisition order."""
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)
    res = _reservation("r", slots=2, clock=clock)
    tb_a = _token_bucket("a", capacity=10.0, refill=1.0)
    tb_b = _token_bucket("b", capacity=10.0, refill=1.0)
    reg.register(res)
    reg.register(tb_a)
    reg.register(tb_b)

    job_id = new_uuid()
    worker_id = new_uuid()
    acquired = await reg.acquire_for_actor(
        rate_limits=["a", "b"],
        reservations=["r"],
        job_id=job_id,
        worker_id=worker_id,
        clock=clock,
    )

    assert len(acquired) == 3
    assert isinstance(acquired[0], ReservationHandle)
    assert acquired[0].name == "r"
    assert isinstance(acquired[1], RateLimitHandle)
    assert acquired[1].name == "a"
    assert isinstance(acquired[2], RateLimitHandle)
    assert acquired[2].name == "b"


# ── Reservation fails - no rate limits attempted ────────────────


async def test_reservation_fails_no_rate_limits() -> None:
    """Reservation fails - no rate limits attempted (spy verification)."""
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)

    res = _reservation("r", slots=1, clock=clock)
    res.table.ensure_slots("r", 1)

    first_job = new_uuid()
    first_worker = new_uuid()
    await res.acquire(first_job, first_worker)

    tb = _token_bucket("a", capacity=10.0, refill=1.0)
    reg.register(res)
    reg.register(tb)

    with pytest.raises(ReservationUnavailable) as exc_info:
        await reg.acquire_for_actor(
            rate_limits=["a"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )

    assert exc_info.value.bucket_name == "r"
    assert exc_info.value.source == "reservation"
    assert exc_info.value.retry_after == timedelta(seconds=10) + RESERVATION_RETRY_HINT_MARGIN


# ── First rate limit succeeds, second fails - rollback ──────────


async def test_rate_limit_failure_triggers_rollback() -> None:
    """First RL succeeds, second fails - rollback refunds first RL and releases reservation."""
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)

    res = _reservation("r", slots=2, clock=clock)
    tb_a = _token_bucket("a", capacity=10.0, refill=1.0)
    tb_b = _token_bucket("b", capacity=1.0, refill=0.0)
    reg.register(res)
    reg.register(tb_a)
    reg.register(tb_b)

    async with reg.acquire("b", count=1.0, clock=clock) as d:
        assert d.allowed

    job_id = new_uuid()
    worker_id = new_uuid()
    with pytest.raises(ReservationUnavailable) as exc_info:
        await reg.acquire_for_actor(
            rate_limits=["a", "b"],
            reservations=["r"],
            job_id=job_id,
            worker_id=worker_id,
            clock=clock,
        )

    assert exc_info.value.bucket_name == "b"

    async with reg.acquire("a", count=1.0, clock=clock) as d_after:
        assert d_after.allowed
        assert d_after.remaining == 9.0

    slot = res.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


# ── Rollback failure - one release raises; error logged ─────────


async def test_rollback_failure_error_logged() -> None:
    """Rollback failure - ERROR logged; remaining handles still released."""
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)

    res = _reservation("r", slots=2, clock=clock)
    tb_b = _token_bucket("b", capacity=1.0, refill=0.0)
    reg.register(res)
    reg.register(tb_b)

    async with reg.acquire("b", count=1.0, clock=clock) as d:
        assert d.allowed

    job_id = new_uuid()
    worker_id = new_uuid()

    class _FailRefund(TokenBucket):
        async def refund(self, *args: object, **kwargs: object) -> None:
            raise RuntimeError("refund exploded")

    fail_tb = _FailRefund(name="a", capacity=10.0, refill_per_second=1.0, backend="memory")
    reg.register(fail_tb)

    with pytest.raises(ReservationUnavailable):
        await reg.acquire_for_actor(
            rate_limits=["a", "b"],
            reservations=["r"],
            job_id=job_id,
            worker_id=worker_id,
            clock=clock,
        )

    slot = res.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


# ── Rate-limit tokens not refunded after actor success ──────────


async def test_tokens_not_refunded_after_actor_success() -> None:
    """Rate-limit tokens not refunded; reservation released."""
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)

    res = _reservation("r", slots=2, clock=clock)
    tb = _token_bucket("tb", capacity=5.0, refill=0.0)
    reg.register(res)
    reg.register(tb)

    job_id = new_uuid()
    worker_id = new_uuid()
    acquired = await reg.acquire_for_actor(
        rate_limits=["tb"],
        reservations=["r"],
        job_id=job_id,
        worker_id=worker_id,
        clock=clock,
    )

    assert len(acquired) == 2

    await reg.release_for_actor(acquired)

    async with reg.acquire("tb", count=1.0, clock=clock) as d:
        assert d.remaining == 3.0

    slot = res.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


# ── Release order is reverse of acquisition ────────────────────


async def test_release_order_is_reverse() -> None:
    """Release order is reverse of acquisition.

    We verify by wrapping the registry's release_for_actor to capture
    which handles are visited in which order. Rate-limit handles have
    refund_on_release set to False before iteration, so only reservation
    handles produce observable side effects.
    """
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)

    res_r = _reservation("r", slots=2, clock=clock)
    tb_a = _token_bucket("a", capacity=10.0, refill=1.0)
    tb_b = _token_bucket("b", capacity=10.0, refill=1.0)
    reg.register(res_r)
    reg.register(tb_a)
    reg.register(tb_b)

    job_id = new_uuid()
    worker_id = new_uuid()
    acquired = await reg.acquire_for_actor(
        rate_limits=["a", "b"],
        reservations=["r"],
        job_id=job_id,
        worker_id=worker_id,
        clock=clock,
    )

    release_names: list[str] = []

    for h in acquired:
        if isinstance(h, RateLimitHandle):
            h.refund_on_release = False
    for h in reversed(acquired):
        release_names.append(h.name)
        with contextlib.suppress(ConnectionError, OSError):
            await h.release()

    assert release_names == ["b", "a", "r"]


# ── Live store overrides on post-actor release ─────────────────


class _PoolRecordingReservation(ConcurrencyReservation):
    """Reservation double that records which pool each release was routed to."""

    __slots__ = ("released_pools",)

    def __init__(self, name: str = "pool-routed") -> None:
        super().__init__(name=name, slots=1, lease=timedelta(seconds=10))
        self.released_pools: list[Any] = []

    async def release(self, slot_index: int, worker_id: UUID, pool: Any = None) -> None:
        self.released_pools.append(pool)


class _RefundRecordingBucket(TokenBucket):
    """Token bucket double that records the client overrides each refund received."""

    __slots__ = ("refund_clients",)

    def __init__(self, name: str = "tb") -> None:
        super().__init__(name=name, capacity=10.0, refill_per_second=1.0, backend="memory")
        self.refund_clients: list[tuple[Any, Any]] = []

    async def refund(
        self,
        decision: RateLimitDecision,
        *,
        count: float = 1.0,
        redis_client: Any = None,
        pg_pool: Any = None,
        clock: Any = None,
        settings: Any = None,
    ) -> None:
        self.refund_clients.append((redis_client, pg_pool))


def _rate_limit_handle(
    bucket: TokenBucket, *, pg_pool: Any = None, redis_client: Any = None
) -> RateLimitHandle:
    return RateLimitHandle(
        name=bucket.name,
        primitive=bucket,
        decision=RateLimitDecision(
            allowed=True,
            remaining=9.0,
            retry_after=timedelta(0),
            bucket_name=bucket.name,
            backend="memory",
        ),
        redis_client=redis_client,
        pg_pool=pg_pool,
        clock=None,
    )


async def test_reservation_release_routes_through_the_live_pool() -> None:
    """A pool-backed handle releases through the supplied pool, and falls back
    to its acquisition-time pool when the caller supplies none."""
    reservation = _PoolRecordingReservation()
    acquisition_pool: Any = object()
    replacement_pool: Any = object()
    handle = ReservationHandle(
        name=reservation.name,
        reservation=reservation,
        slot_index=0,
        job_id=new_uuid(),
        worker_id=new_uuid(),
        pool=acquisition_pool,
    )

    await handle.release()
    await handle.release(pg_pool=replacement_pool)

    assert reservation.released_pools == [acquisition_pool, replacement_pool]


async def test_in_memory_reservation_release_ignores_a_live_pool_override() -> None:
    """An in-memory handle stays in memory: a live pool cannot misroute its
    release away from the table that actually holds the slot."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reservation = _reservation("res", slots=1, clock=clock)
    reg.register(reservation)
    acquired = await reg.acquire_for_actor(
        rate_limits=[],
        reservations=["res"],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        clock=clock,
    )
    handle = acquired[0]
    assert isinstance(handle, ReservationHandle)

    # A plain object is not a pool: any attempt to release through it would
    # raise instead of freeing the slot.
    not_a_pool: Any = object()
    await handle.release(pg_pool=not_a_pool)

    assert await reservation.peek() == {"free_count": 1, "total_slots": 1, "held_count": 0}


async def test_rate_limit_release_routes_refunds_through_live_clients() -> None:
    """Both overrides reach ``primitive.refund()``; each falls back to the
    client captured at acquisition time when omitted."""
    bucket = _RefundRecordingBucket()
    captured_pg: Any = object()
    captured_redis: Any = object()
    replacement_pg: Any = object()
    replacement_redis: Any = object()
    handle = _rate_limit_handle(bucket, pg_pool=captured_pg, redis_client=captured_redis)

    await handle.release()
    await handle.release(pg_pool=replacement_pg)
    await handle.release(redis_client=replacement_redis)
    await handle.release(pg_pool=replacement_pg, redis_client=replacement_redis)

    assert bucket.refund_clients == [
        (captured_redis, captured_pg),
        (captured_redis, replacement_pg),
        (replacement_redis, captured_pg),
        (replacement_redis, replacement_pg),
    ]


async def test_rate_limit_release_after_actor_completion_never_refunds() -> None:
    """The post-actor no-refund guard still wins over a supplied live client."""
    bucket = _RefundRecordingBucket()
    handle = _rate_limit_handle(bucket)
    handle.refund_on_release = False

    await handle.release(pg_pool=object(), redis_client=object())

    assert bucket.refund_clients == []


async def test_release_for_actor_forwards_the_live_pool_to_builtin_handles() -> None:
    """The live pool reaches built-in handles while a custom
    ``AcquiredResource`` is still released through its zero-argument contract.

    Post-actor release disables ``RateLimitHandle`` refunds, so the forwarded
    pool is observed on the reservation handle; the rate-limit handle's own
    forwarding is covered by ``test_rate_limit_release_routes_refunds_through_live_clients``.
    """
    reg = RateLimitRegistry()
    reservation = _PoolRecordingReservation()
    acquisition_pool: Any = object()
    replacement_pool: Any = object()
    reservation_handle = ReservationHandle(
        name=reservation.name,
        reservation=reservation,
        slot_index=0,
        job_id=new_uuid(),
        worker_id=new_uuid(),
        pool=acquisition_pool,
    )
    custom_order: list[str] = []
    custom = _RecordingHandle("custom", custom_order)

    with structlog.testing.capture_logs() as logs:
        await reg.release_for_actor([custom, reservation_handle], pg_pool=replacement_pool)

    assert reservation.released_pools == [replacement_pool]
    assert custom_order == ["custom"]
    assert [event for event in logs if event["event"] == "ratelimit-rollback-failure"] == []


# ── retry_after=None uses DEFAULT_RESERVATION_BACKOFF ─────────


async def test_retry_after_none_uses_default_backoff() -> None:
    """retry_after=None uses DEFAULT_RESERVATION_BACKOFF (5s)."""
    clock = FakeClock(_START)
    reg, _ = _setup_registry(clock)

    tb = _token_bucket("tb", capacity=1.0, refill=0.0)
    reg.register(tb)

    async with reg.acquire("tb", count=1.0, clock=clock) as d:
        assert d.allowed

    job_id = new_uuid()
    worker_id = new_uuid()
    with pytest.raises(ReservationUnavailable) as exc_info:
        await reg.acquire_for_actor(
            rate_limits=["tb"],
            reservations=[],
            job_id=job_id,
            worker_id=worker_id,
            clock=clock,
        )

    assert exc_info.value.retry_after == DEFAULT_RESERVATION_BACKOFF


# ── Bounded, cancellation-safe rollback and release ─────────────────────


class _RecordingRefundBucket(TokenBucket):
    """Token bucket that records a successful refund in the shared release log."""

    __slots__ = ("release_log",)

    def __init__(
        self,
        name: str,
        *,
        capacity: float,
        refill_per_second: float,
        release_log: list[str],
    ) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self.release_log = release_log

    async def refund(self, decision: RateLimitDecision, **kwargs: Any) -> None:
        self.release_log.append(self.name)
        await super().refund(decision, **kwargs)


class _HangingRefundBucket(TokenBucket):
    """Token bucket whose refund never completes (a wedged store release)."""

    __slots__ = ()

    async def refund(self, decision: RateLimitDecision, **kwargs: Any) -> None:
        await asyncio.Event().wait()


class _GatedAcquireWindow(SlidingWindow):
    """Sliding-window twin of the shared :class:`GatedTokenBucket`."""

    __slots__ = ("acquire_started", "release_log", "return_gate")

    def __init__(
        self,
        name: str,
        *,
        limit: int,
        window: timedelta,
        style: Literal["log", "gcra"],
        release_log: list[str],
    ) -> None:
        super().__init__(name=name, limit=limit, window=window, backend="memory", style=style)
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()
        self.release_log = release_log

    async def acquire(self, **kwargs: Any) -> RateLimitDecision:
        decision = await super().acquire(**kwargs)
        self.acquire_started.set()
        await self.return_gate.wait()
        return decision

    async def refund(self, decision: RateLimitDecision, **kwargs: Any) -> None:
        self.release_log.append(self.name)
        await super().refund(decision, **kwargs)


class _FailedInFlightBucket(TokenBucket):
    """Token bucket whose acquire commits, parks, then fails on a store error.

    ``task`` is the owned task running the acquire, so a test can drop its last
    reference and observe whether the failure was retrieved.
    """

    __slots__ = ("_error", "acquire_started", "return_gate", "task")

    def __init__(
        self,
        name: str,
        *,
        capacity: float,
        refill_per_second: float,
        error: Exception | None = None,
    ) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self._error = error or RuntimeError("bucket store read failed")
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()
        self.task: asyncio.Task[object] | None = None

    async def acquire(self, count: float = 1.0, **kwargs: Any) -> RateLimitDecision:
        await super().acquire(count, **kwargs)
        self.task = asyncio.current_task()
        self.acquire_started.set()
        await self.return_gate.wait()
        raise self._error


class _DeniedInFlightBucket(TokenBucket):
    """Token bucket whose acquire parks, then returns the store's denial.

    An exhausted bucket denies without spending, the rate-limit counterpart of
    a reservation denial: the settled decision carries ``allowed=False``.
    """

    __slots__ = ("acquire_started", "return_gate")

    def __init__(self, name: str, *, capacity: float, refill_per_second: float) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()

    async def acquire(self, count: float = 1.0, **kwargs: Any) -> RateLimitDecision:
        self.acquire_started.set()
        await self.return_gate.wait()
        return await super().acquire(count, **kwargs)


class _HungInFlightBucket(TokenBucket):
    """Token bucket whose acquire commits, never returns, and fails on teardown.

    The teardown failure stands for a connection torn down under the cancelled
    statement: it must be retrieved, never left for asyncio to report. ``task``
    is the owned task running the acquire, so a test can drop its last
    reference and observe whether the outcome was retrieved.
    """

    __slots__ = ("acquire_started", "task")

    def __init__(self, name: str, *, capacity: float, refill_per_second: float) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self.acquire_started = asyncio.Event()
        self.task: asyncio.Task[object] | None = None

    async def acquire(self, count: float = 1.0, **kwargs: Any) -> RateLimitDecision:
        decision = await super().acquire(count, **kwargs)
        self.task = asyncio.current_task()
        self.acquire_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise RuntimeError("store connection torn down mid-acquire") from None
        return decision


class _RecordingReservation(ConcurrencyReservation):
    """Reservation that records a successful release in the shared release log."""

    __slots__ = ("release_log",)

    def __init__(
        self,
        name: str,
        *,
        slots: int,
        lease: timedelta,
        clock: FakeClock,
        release_log: list[str],
    ) -> None:
        super().__init__(name=name, slots=slots, lease=lease, clock=clock)
        self.release_log = release_log

    async def release(self, slot_index: int, worker_id: UUID, pool: Any = None) -> None:
        self.release_log.append(self.name)
        await super().release(slot_index, worker_id, pool)


class _GatedReservation(ConcurrencyReservation):
    """Reservation whose release parks until the test opens the gate."""

    __slots__ = ("release_count", "release_gate", "release_started")

    def __init__(self, name: str, *, slots: int, lease: timedelta, clock: FakeClock) -> None:
        super().__init__(name=name, slots=slots, lease=lease, clock=clock)
        self.release_started = asyncio.Event()
        self.release_gate = asyncio.Event()
        self.release_count = 0

    async def release(self, slot_index: int, worker_id: UUID, pool: Any = None) -> None:
        self.release_count += 1
        self.release_started.set()
        await self.release_gate.wait()
        await super().release(slot_index, worker_id, pool)


class _GatedAcquireReservation(_RecordingReservation):
    """Reservation that commits its slot, then parks before returning the lease."""

    __slots__ = (
        "acquire_started",
        "acquired_lease",
        "release_gate",
        "release_started",
        "return_gate",
    )

    def __init__(
        self,
        name: str,
        *,
        slots: int,
        lease: timedelta,
        clock: FakeClock,
        release_log: list[str],
    ) -> None:
        super().__init__(name, slots=slots, lease=lease, clock=clock, release_log=release_log)
        self.acquire_started = asyncio.Event()
        self.acquired_lease: SlotLease | None = None
        self.release_started = asyncio.Event()
        self.release_gate = asyncio.Event()
        self.release_gate.set()
        self.return_gate = asyncio.Event()

    async def acquire(
        self,
        job_id: UUID,
        worker_id: UUID,
        pool: Any = None,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors ConcurrencyReservation.acquire's pool-acquire bound; this double never reaches a pool.
    ) -> SlotLease:
        slot_lease = await super().acquire(job_id, worker_id, pool, timeout=timeout)
        self.acquired_lease = slot_lease
        self.acquire_started.set()
        await self.return_gate.wait()
        return slot_lease

    async def release(self, slot_index: int, worker_id: UUID, pool: Any = None) -> None:
        self.release_started.set()
        await self.release_gate.wait()
        await super().release(slot_index, worker_id, pool)


class _DeniedInFlightReservation(ConcurrencyReservation):
    """Reservation whose acquire parks, then denies without taking a slot.

    ``task`` is the owned task running the acquire, so a test can drop its last
    reference and observe whether the denial was retrieved.
    """

    __slots__ = ("acquire_started", "return_gate", "task")

    def __init__(self, name: str, *, slots: int, lease: timedelta, clock: FakeClock) -> None:
        super().__init__(name=name, slots=slots, lease=lease, clock=clock)
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()
        self.task: asyncio.Task[object] | None = None

    async def acquire(
        self,
        job_id: UUID,
        worker_id: UUID,
        pool: Any = None,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors ConcurrencyReservation.acquire's pool-acquire bound; this double never reaches a pool.
    ) -> SlotLease:
        self.task = asyncio.current_task()
        self.acquire_started.set()
        await self.return_gate.wait()
        raise ReservationUnavailable(self.name, DEFAULT_RESERVATION_BACKOFF)


class _RecordingHandle:
    """Acquired-resource double whose release succeeds immediately."""

    def __init__(self, name: str, order: list[str]) -> None:
        self._name = name
        self._order = order
        self.release_count = 0

    @property
    def name(self) -> str:
        return self._name

    async def release(self) -> None:
        self.release_count += 1
        self._order.append(self._name)


class _HangingHandle:
    """Acquired-resource double whose release never completes."""

    def __init__(self, name: str, order: list[str]) -> None:
        self._name = name
        self._order = order
        self.release_started = asyncio.Event()
        self.release_count = 0

    @property
    def name(self) -> str:
        return self._name

    async def release(self) -> None:
        self.release_count += 1
        self._order.append(self._name)
        self.release_started.set()
        await asyncio.Event().wait()


class _GatedFailRefundBucket(TokenBucket):
    """Token bucket whose refund parks, then fails when the gate opens."""

    __slots__ = ("release_count", "release_gate", "release_started")

    def __init__(self, name: str, *, capacity: float, refill_per_second: float) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self.release_count = 0
        self.release_started = asyncio.Event()
        self.release_gate = asyncio.Event()

    async def refund(self, decision: RateLimitDecision, **kwargs: Any) -> None:
        self.release_count += 1
        self.release_started.set()
        await self.release_gate.wait()
        raise RuntimeError("refund store failed")


class _GatedFailHandle:
    """Acquired-resource double whose release parks, then raises when opened."""

    def __init__(self, name: str, order: list[str], *, fail_with: BaseException) -> None:
        self._name = name
        self._order = order
        self._fail_with = fail_with
        self.release_started = asyncio.Event()
        self.release_gate = asyncio.Event()
        self.release_count = 0

    @property
    def name(self) -> str:
        return self._name

    async def release(self) -> None:
        self.release_count += 1
        self._order.append(self._name)
        self.release_started.set()
        await self.release_gate.wait()
        raise self._fail_with


@pytest.fixture
def shrink_cleanup_timeout(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    """Shrink the shared cancellation-cleanup envelope so timeout paths stay fast.

    The submodule is shadowed on the package by its ``registry`` singleton,
    so the module object is resolved directly rather than by attribute path.
    """

    registry_module = import_module("taskq.ratelimit.registry")

    def shrink(seconds: float) -> None:
        monkeypatch.setattr(registry_module, "_CANCELLATION_CLEANUP_TIMEOUT_SECS", seconds)

    return shrink


@pytest.mark.parametrize(
    "settlement_cancels", [0, 1], ids=["one-cancellation", "second-cancellation"]
)
async def test_cancelled_composition_refunds_inflight_and_completed_acquires(
    settlement_cancels: int,
) -> None:
    """A cancellation refunds the in-flight committed acquire and earlier handles.

    The in-flight bucket commits its spend and parks before returning its
    decision: the shape a cancellation meets when the store write already
    landed. Settlement recovers that decision and rollback refunds its handle
    ahead of the earlier ones, in reverse acquisition order. A fixed-quota
    bucket (``refill_per_second=0``) is the worst case: a leaked token is
    permanent quota loss, not something a refill recovers. A second
    cancellation delivered during the settlement neither shortens its bound
    nor releases a handle twice.
    """
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    fixed_quota = _RecordingRefundBucket(
        "fixed", capacity=4.0, refill_per_second=0.0, release_log=release_log
    )
    inflight = GatedTokenBucket(
        "inflight", capacity=4.0, refill_per_second=0.0, backend="memory", release_log=release_log
    )
    for primitive in (reservation, fixed_quota, inflight):
        reg.register(primitive)

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["fixed", "inflight"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await asyncio.wait_for(inflight.acquire_started.wait(), timeout=5.0)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    for _ in range(settlement_cancels):
        acquire_task.cancel("settlement cancel")
        await asyncio.sleep(0)
    inflight.return_gate.set()
    await expect_cancellation(acquire_task, reason="composition cancel")

    assert release_log == ["inflight", "fixed", "r"]
    assert (await reg.peek("fixed", clock=clock)).tokens_remaining == 4.0
    assert (await reg.peek("inflight", clock=clock)).tokens_remaining == 4.0
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


@pytest.mark.parametrize("style", ["log", "gcra"])
async def test_cancelled_composition_refunds_inflight_sliding_window_admission(
    style: Literal["log", "gcra"],
) -> None:
    """The sliding-window arm recovers a committed in-flight admission too."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    window = _GatedAcquireWindow(
        "sw",
        limit=5,
        window=timedelta(hours=1),
        style=style,
        release_log=release_log,
    )
    reg.register(window)

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["sw"],
            reservations=[],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await asyncio.wait_for(window.acquire_started.wait(), timeout=5.0)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    window.return_gate.set()
    with pytest.raises(asyncio.CancelledError):
        await acquire_task

    assert release_log == ["sw"]
    assert (await reg.peek("sw", clock=clock)).remaining == 5.0


async def test_cancelled_composition_refunds_inflight_variable_cost_acquire() -> None:
    """The recovered handle refunds the cost the acquire charged, not 1.0."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    # The ref resolves to this statically registered concrete name, reusing it
    # as-is, so the double's committed spend is the one under test.
    bucket = GatedTokenBucket(
        "api-per-tenant:acme",
        capacity=10.0,
        refill_per_second=0.0,
        backend="memory",
        release_log=release_log,
    )
    reg.register(bucket)
    ref = KeyedRateLimitRef.typed(
        _TenantPayload,
        base_name="api-per-tenant",
        key_fn=lambda payload: payload.tenant_id,
        capacity=10.0,
        refill_per_second=0.0,
        backend="memory",
        cost_fn=lambda _payload: 3.0,
    )

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=[ref],
            reservations=[],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_TenantPayload(tenant_id="acme"),
            clock=clock,
        )
    )
    await asyncio.wait_for(bucket.acquire_started.wait(), timeout=5.0)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    bucket.return_gate.set()
    with pytest.raises(asyncio.CancelledError):
        await acquire_task

    assert release_log == ["api-per-tenant:acme"]
    state = await reg.peek("api-per-tenant:acme", clock=clock)
    assert state.tokens_remaining == 10.0, "refunded the default 1.0 instead of the charged 3.0"


async def test_cancelled_composition_releases_inflight_reservation_lease() -> None:
    """A slot write that commits while its acquire is in flight is released."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _GatedAcquireReservation(
        "r",
        slots=1,
        lease=timedelta(seconds=10),
        clock=clock,
        release_log=release_log,
    )
    reg.register(reservation)

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=[],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await asyncio.wait_for(reservation.acquire_started.wait(), timeout=5.0)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    reservation.return_gate.set()
    with pytest.raises(asyncio.CancelledError):
        await acquire_task

    assert release_log == ["r"]
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


async def test_recovered_reservation_release_keeps_the_lease_fence() -> None:
    """A stale recovered lease cannot free its live successor's slot."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reservation = _GatedAcquireReservation(
        "r",
        slots=1,
        lease=timedelta(seconds=10),
        clock=clock,
        release_log=[],
    )
    reservation.release_gate.clear()
    reg.register(reservation)
    worker_id = new_uuid()

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=[],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=worker_id,
            clock=clock,
        )
    )
    await asyncio.wait_for(reservation.acquire_started.wait(), timeout=5.0)
    assert isinstance(reservation.acquired_lease, SlotLease)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    reservation.return_gate.set()
    await asyncio.wait_for(reservation.release_started.wait(), timeout=5.0)

    # Let the recovered lease expire and be re-acquired by the same worker
    # before its rollback release lands. An unfenced plain-int release would
    # free this live successor; the preserved SlotLease must make it a no-op.
    clock.advance(timedelta(seconds=11))
    successor_job = new_uuid()
    successor_lease = await reservation.acquire(successor_job, worker_id)
    reservation.release_gate.set()
    await expect_cancellation(acquire_task, reason="composition cancel")

    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id == successor_job
    assert slot.acquired_at == successor_lease.acquired_at


async def test_cancelled_composition_retrieves_inflight_denial_and_rolls_back() -> None:
    """An in-flight denial acquired nothing: it is retrieved, not refunded."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    denied = _DeniedInFlightReservation("denied", slots=1, lease=timedelta(seconds=10), clock=clock)
    reg.register(reservation)
    reg.register(denied)

    async with assert_no_unretrieved_task_outcomes():
        with structlog.testing.capture_logs() as logs:
            acquire_task = asyncio.create_task(
                reg.acquire_for_actor(
                    rate_limits=[],
                    reservations=["r", "denied"],
                    job_id=new_uuid(),
                    worker_id=new_uuid(),
                    clock=clock,
                )
            )
            await asyncio.wait_for(denied.acquire_started.wait(), timeout=5.0)
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            denied.return_gate.set()
            await expect_cancellation(acquire_task, reason="composition cancel")

        assert release_log == ["r"]
        slot = reservation.table.get_slot("r", 0)
        assert slot is not None
        assert slot.job_id is None
        # An in-flight denial settled within the bound, so nothing was lost: it
        # is neither a refund failure nor a settlement timeout.
        assert [
            event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"
        ] == []

        # Drop the settled acquire's last reference so an unretrieved outcome
        # is reported inside this test's window rather than whenever a later
        # garbage collection happens to collect it.
        assert denied.task is not None and denied.task.done()
        denied.task = None


@pytest.mark.parametrize(
    ("error", "expected_dependency_failures"),
    [
        pytest.param(
            RateLimitDependencyUnavailable(
                "store unreachable at postgresql://u:supersecret@db/app"
            ),
            1,
            id="store-dependency",
        ),
        pytest.param(
            RuntimeError("unexpected store failure at postgresql://u:supersecret@db/app"),
            0,
            id="unexpected-error",
        ),
    ],
)
async def test_cancelled_composition_retrieves_inflight_acquire_error_and_rolls_back(
    acquire_dependency_failures_reader: InMemoryMetricReader,
    refund_failures_reader: InMemoryMetricReader,
    error: Exception,
    expected_dependency_failures: int,
) -> None:
    """A settled in-flight error is surfaced and classified by dependency family."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    failing = _FailedInFlightBucket(
        "failing",
        capacity=4.0,
        refill_per_second=1.0,
        error=error,
    )
    reg.register(reservation)
    reg.register(failing)

    async with assert_no_unretrieved_task_outcomes():
        with structlog.testing.capture_logs() as logs:
            acquire_task = asyncio.create_task(
                reg.acquire_for_actor(
                    rate_limits=["failing"],
                    reservations=["r"],
                    job_id=new_uuid(),
                    worker_id=new_uuid(),
                    clock=clock,
                )
            )
            await asyncio.wait_for(failing.acquire_started.wait(), timeout=5.0)
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            failing.return_gate.set()
            await expect_cancellation(acquire_task, reason="composition cancel")

        assert release_log == ["r"]
        slot = reservation.table.get_slot("r", 0)
        assert slot is not None
        assert slot.job_id is None
        # The acquire committed before failing, so its spend is unrecoverable:
        # report that residual without mistaking it for a settlement timeout.
        assert (await reg.peek("failing", clock=clock)).tokens_remaining == 3.0
        assert [
            event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"
        ] == []
        warnings = [event for event in logs if event.get("log_level") == "warning"]
        assert len(warnings) == 1, f"expected one redacted warning for settled error, got {logs}"
        warning = warnings[0]
        assert "failing" in warning.values()
        assert type(error).__name__ in warning.values()
        assert "supersecret" not in str(warning)

        refund_points = counter_data_points(
            refund_failures_reader, "taskq.ratelimit.refund_failures"
        )
        assert len(refund_points) == 1
        assert refund_points[0].attributes == {
            "bucket": "failing",
            "backend": "memory",
            "error_type": type(error).__name__,
        }

        dep_points = counter_data_points(
            acquire_dependency_failures_reader,
            "taskq.ratelimit.acquire_dependency_failures",
        )
        assert len(dep_points) == expected_dependency_failures
        if expected_dependency_failures:
            assert dep_points[0].attributes == {"error_type": type(error).__name__}

        # Drop the settled acquire's last reference so an unretrieved outcome
        # is reported inside this test's window rather than whenever a later
        # garbage collection happens to collect it.
        assert failing.task is not None and failing.task.done()
        failing.task = None


async def test_acquire_error_propagates_and_rolls_back_without_cancellation(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """An ordinary post-commit error propagates and reports its unrecovered spend."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    failing = _FailedInFlightBucket("failing", capacity=4.0, refill_per_second=1.0)
    failing.return_gate.set()
    reg.register(reservation)
    reg.register(failing)

    with pytest.raises(RuntimeError, match="bucket store read failed"):
        await reg.acquire_for_actor(
            rate_limits=["failing"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )

    assert release_log == ["r"]
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None
    assert (await reg.peek("failing", clock=clock)).tokens_remaining == 3.0
    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "failing",
        "backend": "memory",
        "error_type": "RuntimeError",
    }


async def test_cancelled_composition_records_nothing_for_inflight_denied_decision() -> None:
    """A settled denied rate-limit decision refunds nothing.

    The bucket denied without spending, so recording its handle would credit
    tokens the acquire never took. The composition still rolls back the earlier
    reservation and propagates the cancellation.
    """
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    tight = _DeniedInFlightBucket("tight", capacity=1.0, refill_per_second=0.0)
    reg.register(reservation)
    reg.register(tight)
    # Exhaust the bucket through the double with its gate open, then re-arm it
    # so the composition's own acquire is the one left in flight.
    tight.return_gate.set()
    assert (await tight.acquire(1.0, clock=clock)).allowed, "the bucket must be exhausted"
    tight.acquire_started.clear()
    tight.return_gate.clear()

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["tight"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await asyncio.wait_for(tight.acquire_started.wait(), timeout=5.0)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    tight.return_gate.set()
    await expect_cancellation(acquire_task, reason="composition cancel")

    assert release_log == ["r"]
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None
    assert (await reg.peek("tight", clock=clock)).tokens_remaining == 0.0, (
        "a denied decision was refunded"
    )


@pytest.mark.parametrize(
    "settlement_cancels", [0, 1], ids=["one-cancellation", "second-cancellation"]
)
async def test_cancelled_composition_bounds_and_reports_hung_inflight_acquire(
    shrink_cleanup_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
    settlement_cancels: int,
) -> None:
    """A hung in-flight acquire is cancelled, reported, and does not block rollback."""
    shrink_cleanup_timeout(0.02)
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    fixed_quota = _RecordingRefundBucket(
        "fixed", capacity=4.0, refill_per_second=0.0, release_log=release_log
    )
    hung = _HungInFlightBucket("hung", capacity=4.0, refill_per_second=0.0)
    for primitive in (reservation, fixed_quota, hung):
        reg.register(primitive)

    async with assert_no_unretrieved_task_outcomes():
        with structlog.testing.capture_logs() as logs:
            acquire_task = asyncio.create_task(
                reg.acquire_for_actor(
                    rate_limits=["fixed", "hung"],
                    reservations=["r"],
                    job_id=new_uuid(),
                    worker_id=new_uuid(),
                    clock=clock,
                )
            )
            await asyncio.wait_for(hung.acquire_started.wait(), timeout=5.0)
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            for _ in range(settlement_cancels):
                acquire_task.cancel("settlement cancel")
                await asyncio.sleep(0)
            await expect_cancellation(acquire_task, reason="composition cancel")
        assert release_log == ["fixed", "r"]
        assert (await reg.peek("fixed", clock=clock)).tokens_remaining == 4.0
        slot = reservation.table.get_slot("r", 0)
        assert slot is not None
        assert slot.job_id is None
        # The residual is honest: the acquire never returned its decision, so
        # its committed token cannot be refunded. The warning and the counter
        # below are what make that loss visible.
        assert (await reg.peek("hung", clock=clock)).tokens_remaining == 3.0

        timeouts = [
            event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"
        ]
        assert len(timeouts) == 1
        assert timeouts[0]["handle_name"] == "hung"
        assert timeouts[0]["backend"] == "memory"
        # Settlement drew half the 0.02s envelope (two earlier handles are
        # already held and must keep the other half for their rollback); the
        # exact split is pinned by the settlement-split tests below.
        assert 0.0 <= timeouts[0]["timeout_seconds"] <= 0.01
        assert timeouts[0]["cleanup_budget_seconds"] == 0.02
        points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
        assert len(points) == 1
        assert points[0].attributes == {
            "bucket": "hung",
            "backend": "memory",
            "error_type": "TimeoutError",
        }

        # Drop the cancelled acquire's last reference so an unretrieved teardown
        # failure is reported inside this test's window rather than whenever a
        # later garbage collection happens to collect it.
        assert hung.task is not None and hung.task.done()
        hung.task = None


async def test_rollback_timeout_is_reported_and_controlling_exception_preserved(
    shrink_cleanup_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A hung handle release is bounded, reported, and does not stop siblings."""
    shrink_cleanup_timeout(0.02)
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reservation = _reservation("r", slots=1, clock=clock)
    hanging = _HangingRefundBucket("hanging", capacity=4.0, refill_per_second=1.0, backend="memory")
    exhausted = _token_bucket("exhausted", capacity=1.0, refill=0.0)
    reg.register(reservation)
    reg.register(hanging)
    reg.register(exhausted)

    async with reg.acquire("exhausted", count=1.0, clock=clock) as decision:
        assert decision.allowed

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(ReservationUnavailable) as exc_info,
    ):
        await reg.acquire_for_actor(
            rate_limits=["hanging", "exhausted"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )

    assert exc_info.value.bucket_name == "exhausted"
    failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
    assert len(failures) == 1
    assert failures[0]["handle_name"] == "hanging"
    assert failures[0]["error_class"] == "TimeoutError"
    # The hanging refund drew its proportional slice of the 0.02s envelope
    # (two handles were held), not the whole envelope: the reservation's
    # release behind it still gets a real budget.
    assert 0.0 <= failures[0]["timeout_seconds"] <= 0.01
    assert failures[0]["cleanup_budget_seconds"] == 0.02
    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "hanging",
        "backend": "memory",
        "error_type": "TimeoutError",
    }
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


async def test_release_timeout_is_best_effort_and_siblings_still_release(
    shrink_cleanup_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A timed-out post-actor release reports and keeps the no-raise contract."""
    shrink_cleanup_timeout(0.02)
    reg = RateLimitRegistry()
    order: list[str] = []
    hanging = _HangingHandle("hanging", order)
    sibling = _RecordingHandle("sibling", order)
    handles: list[AcquiredResource] = [sibling, hanging]

    with structlog.testing.capture_logs() as logs:
        await reg.release_for_actor(handles)

    assert order == ["hanging", "sibling"]
    assert sibling.release_count == 1
    failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
    assert len(failures) == 1
    assert failures[0]["handle_name"] == "hanging"
    assert failures[0]["error_class"] == "TimeoutError"
    # The hanging release drew its proportional slice of the 0.02s envelope
    # (two handles to release), leaving the sibling a real budget behind it.
    assert 0.0 <= failures[0]["timeout_seconds"] <= 0.01
    assert failures[0]["cleanup_budget_seconds"] == 0.02
    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "hanging",
        "backend": "unknown",
        "error_type": "TimeoutError",
    }


async def test_rollback_absorbs_second_cancellation_and_reports_failure(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """Re-cancellation during rollback preserves the first cancel and siblings."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    fixed = _RecordingRefundBucket(
        "fixed", capacity=4.0, refill_per_second=0.0, release_log=release_log
    )
    failing = _GatedFailRefundBucket("failing", capacity=4.0, refill_per_second=0.0)
    inflight = GatedTokenBucket(
        "inflight", capacity=4.0, refill_per_second=0.0, backend="memory", release_log=release_log
    )
    for primitive in (reservation, fixed, failing, inflight):
        reg.register(primitive)

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["fixed", "failing", "inflight"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await asyncio.wait_for(inflight.acquire_started.wait(), timeout=5.0)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    inflight.return_gate.set()
    await asyncio.wait_for(failing.release_started.wait(), timeout=5.0)
    acquire_task.cancel("rollback cancel")
    await asyncio.sleep(0)
    assert failing.release_count == 1
    failing.release_gate.set()
    with structlog.testing.capture_logs() as logs:
        await expect_cancellation(acquire_task, reason="composition cancel")

    assert failing.release_count == 1
    assert release_log == ["inflight", "fixed", "r"]
    assert (await reg.peek("fixed", clock=clock)).tokens_remaining == 4.0
    assert (await reg.peek("inflight", clock=clock)).tokens_remaining == 4.0
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None
    failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
    assert len(failures) == 1
    assert failures[0]["handle_name"] == "failing"
    assert failures[0]["error_class"] == "RuntimeError"
    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "failing",
        "backend": "memory",
        "error_type": "RuntimeError",
    }


async def test_cancellation_during_denial_rollback_wins_over_reservation_unavailable(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A cancellation landing while unwinding a denial is re-raised, not swallowed."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reservation = _reservation("r", slots=1, clock=clock)
    failing = _GatedFailRefundBucket("failing", capacity=4.0, refill_per_second=0.0)
    exhausted = _token_bucket("exhausted", capacity=1.0, refill=0.0)
    for primitive in (reservation, failing, exhausted):
        reg.register(primitive)

    async with reg.acquire("exhausted", count=1.0, clock=clock) as decision:
        assert decision.allowed

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["failing", "exhausted"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await asyncio.wait_for(failing.release_started.wait(), timeout=5.0)
    acquire_task.cancel("shutdown")
    await asyncio.sleep(0)
    failing.release_gate.set()
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncio.CancelledError) as exc_info,
    ):
        await acquire_task

    assert exc_info.value.args == ("shutdown",)
    assert failing.release_count == 1
    failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
    assert len(failures) == 1
    assert failures[0]["handle_name"] == "failing"
    assert failures[0]["error_class"] == "RuntimeError"
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


async def test_release_failure_is_best_effort_without_cancellation() -> None:
    """An ordinary post-actor release failure does not escape or skip siblings."""
    reg = RateLimitRegistry()
    order: list[str] = []
    failing = _GatedFailHandle("failing", order, fail_with=RuntimeError("store down"))
    failing.release_gate.set()
    sibling = _RecordingHandle("sibling", order)

    await reg.release_for_actor([sibling, failing])

    assert order == ["failing", "sibling"]
    assert failing.release_count == 1
    assert sibling.release_count == 1


async def test_memory_reservation_release_failure_reports_memory_backend(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A failed pool-less reservation release is attributed to its memory store,
    even when a live pool override is on offer."""

    class _FailingReservation(ConcurrencyReservation):
        async def release(self, slot_index: int, worker_id: UUID, pool: Any = None) -> None:
            raise RuntimeError("memory slot release failed")

    reservation = _FailingReservation(
        "memory-reservation", slots=1, lease=timedelta(seconds=10), clock=FakeClock(_START)
    )
    handle = ReservationHandle(
        name=reservation.name,
        reservation=reservation,
        slot_index=0,
        job_id=new_uuid(),
        worker_id=new_uuid(),
        pool=None,
    )

    not_a_pool: Any = object()
    await RateLimitRegistry().release_for_actor([handle], pg_pool=not_a_pool)

    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "memory-reservation",
        "backend": "memory",
        "error_type": "RuntimeError",
    }


async def test_release_absorbs_second_cancellation_and_reports_failure(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A second cancel neither re-releases a handle nor loses a failure.

    Every handle is attempted exactly once, a failing release is logged and
    counted, the remaining handles still release, the cancellation is
    re-raised unchanged, and no task outcome is left unretrieved.
    """
    reg = RateLimitRegistry()
    order: list[str] = []
    failing = _GatedFailHandle("failing", order, fail_with=RuntimeError("store down"))
    sibling = _RecordingHandle("sibling", order)
    handles: list[AcquiredResource] = [sibling, failing]

    async with assert_no_unretrieved_task_outcomes():
        with structlog.testing.capture_logs() as logs:
            release_task = asyncio.create_task(reg.release_for_actor(handles))
            await asyncio.wait_for(failing.release_started.wait(), timeout=5.0)
            release_task.cancel("first cancel")
            await asyncio.sleep(0)
            release_task.cancel("second cancel")
            await asyncio.sleep(0)
            assert failing.release_count == 1
            failing.release_gate.set()
            with pytest.raises(asyncio.CancelledError):
                await release_task

        assert order == ["failing", "sibling"]
        assert failing.release_count == 1
        assert sibling.release_count == 1
        failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
        assert len(failures) == 1
        assert failures[0]["handle_name"] == "failing"
        assert failures[0]["error_class"] == "RuntimeError"
        assert isinstance(failures[0]["exc_info"], RuntimeError)
        assert "store down" in failures[0]["error"]
        points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
        assert len(points) == 1
        assert points[0].attributes == {
            "bucket": "failing",
            "backend": "unknown",
            "error_type": "RuntimeError",
        }


async def test_release_propagates_handle_cancellation_after_releasing_siblings(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A handle-originated cancellation is not mistaken for a best-effort failure."""
    reg = RateLimitRegistry()
    order: list[str] = []
    cancelled = _GatedFailHandle(
        "cancelled", order, fail_with=asyncio.CancelledError("store cancellation")
    )
    sibling = _RecordingHandle("sibling", order)

    release_task = asyncio.create_task(reg.release_for_actor([sibling, cancelled]))
    await asyncio.wait_for(cancelled.release_started.wait(), timeout=5.0)
    cancelled.release_gate.set()
    with pytest.raises(asyncio.CancelledError) as exc_info:
        await release_task

    assert exc_info.value.args == ("store cancellation",)
    assert order == ["cancelled", "sibling"]
    assert cancelled.release_count == 1
    assert sibling.release_count == 1


async def test_release_repeated_cancellation_still_reports_timeout_and_releases_sibling(
    shrink_cleanup_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A timeout after repeated cancellation is retrieved, reported, and isolated."""
    shrink_cleanup_timeout(0.02)
    reg = RateLimitRegistry()
    order: list[str] = []
    hanging = _HangingHandle("hanging", order)
    sibling = _RecordingHandle("sibling", order)

    with structlog.testing.capture_logs() as logs:
        release_task = asyncio.create_task(reg.release_for_actor([sibling, hanging]))
        await asyncio.wait_for(hanging.release_started.wait(), timeout=5.0)
        release_task.cancel("first cancel")
        await asyncio.sleep(0)
        release_task.cancel("second cancel")
        with pytest.raises(asyncio.CancelledError) as exc_info:
            await release_task

    assert exc_info.value.args == ("first cancel",)
    assert order == ["hanging", "sibling"]
    assert hanging.release_count == 1
    assert sibling.release_count == 1
    failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
    assert len(failures) == 1
    assert failures[0]["handle_name"] == "hanging"
    assert failures[0]["error_class"] == "TimeoutError"
    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "hanging",
        "backend": "unknown",
        "error_type": "TimeoutError",
    }


async def test_release_cancellation_keeps_tokens_spent_and_wakes_reservation_waiters() -> None:
    """Cancelled post-actor release still clears refunds, frees slots, and wakes.

    Tokens spent by the actor are permanent (``refund_on_release`` is cleared
    before any release starts), the reservation slot is freed, and the
    release-wake event fires for local retries parked on that bucket.
    """
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    bucket = _token_bucket("tb", capacity=5.0, refill=0.0)
    other_bucket = _token_bucket("other", capacity=5.0, refill=0.0)
    gated = _GatedReservation("r", slots=1, lease=timedelta(seconds=10), clock=clock)
    reg.register(bucket)
    reg.register(other_bucket)
    reg.register(gated)
    gated.table.ensure_slots("r", 1)
    job_id = new_uuid()
    worker_id = new_uuid()
    slot_index = await gated.acquire(job_id, worker_id)

    acquired = await reg.acquire_for_actor(
        rate_limits=["tb", "other"],
        reservations=[],
        job_id=job_id,
        worker_id=worker_id,
        clock=clock,
    )
    rate_handle, other_rate_handle = acquired
    assert isinstance(rate_handle, RateLimitHandle)
    assert isinstance(other_rate_handle, RateLimitHandle)
    reservation_handle = ReservationHandle(
        name="r",
        reservation=gated,
        slot_index=slot_index,
        job_id=job_id,
        worker_id=worker_id,
        pool=None,
    )
    handles: list[AcquiredResource] = [rate_handle, other_rate_handle, reservation_handle]
    wake = reg.bucket_release_event("r")

    release_task = asyncio.create_task(reg.release_for_actor(handles))
    await asyncio.wait_for(gated.release_started.wait(), timeout=5.0)
    release_task.cancel()
    gated.release_gate.set()
    with pytest.raises(asyncio.CancelledError):
        await release_task

    assert rate_handle.refund_on_release is False
    assert other_rate_handle.refund_on_release is False
    assert gated.release_count == 1
    assert wake.is_set()
    assert (await reg.peek("tb", clock=clock)).tokens_remaining == 4.0
    assert (await reg.peek("other", clock=clock)).tokens_remaining == 4.0
    slot = gated.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


def test_cancellation_cleanup_budget_does_not_multiply_per_handle(
    shrink_cleanup_timeout: Callable[[float], None],
) -> None:
    """Multi-handle cleanup must share one bounded budget, not N * timeout."""
    budget = 0.05
    shrink_cleanup_timeout(budget)

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        reg = RateLimitRegistry()
        order: list[str] = []
        handles: list[AcquiredResource] = [_HangingHandle(f"hung-{i}", order) for i in range(6)]

        started = loop.time()
        with structlog.testing.capture_logs() as logs:
            await reg.release_for_actor(handles)
        elapsed = loop.time() - started

        assert elapsed == pytest.approx(budget, abs=1e-6), (
            f"multi-handle cleanup elapsed {elapsed}s against a {budget}s budget"
        )
        failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
        assert len(failures) == len(handles)
        slices = [float(event["timeout_seconds"]) for event in failures]
        assert all(slice_seconds >= 0.0 for slice_seconds in slices)
        assert sum(slices) == pytest.approx(budget, abs=1e-6), (
            "the per-handle timeout slices must draw on one shared deadline; "
            f"got {slices} against a {budget}s envelope"
        )
        assert all(event["cleanup_budget_seconds"] == budget for event in failures)

    run_virtual(scenario)


@pytest.mark.parametrize(
    ("held_handles", "expected_settlement_share"),
    [
        pytest.param(2, 0.10, id="two-held-reserve-half-for-rollback"),
        pytest.param(0, 0.20, id="none-held-get-the-whole-envelope"),
    ],
)
async def test_settlement_timeout_reports_its_share_of_the_cleanup_budget(
    shrink_cleanup_timeout: Callable[[float], None],
    held_handles: int,
    expected_settlement_share: float,
) -> None:
    """Settlement's timeout line names the slice it actually ran under.

    A composition already holding handles reserves half the shared
    envelope for their rollback, so its settlement abandons at the halfway
    mark; a composition holding none gives settlement the whole envelope.
    ``timeout_seconds`` must report that slice — the two shapes are
    indistinguishable on the log otherwise — with ``cleanup_budget_seconds``
    naming the shared envelope both are sliced from.
    """
    budget = 0.2
    shrink_cleanup_timeout(budget)
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    rate_limits = [f"held-{i}" for i in range(held_handles)]
    for name in rate_limits:
        reg.register(_token_bucket(name, capacity=4.0, refill=0.0))
    hung = _HungInFlightBucket("hung", capacity=4.0, refill_per_second=0.0)
    reg.register(hung)
    rate_limits.append("hung")

    with structlog.testing.capture_logs() as logs:
        acquire_task = asyncio.create_task(
            reg.acquire_for_actor(
                rate_limits=rate_limits,
                reservations=[],
                job_id=new_uuid(),
                worker_id=new_uuid(),
                clock=clock,
            )
        )
        await asyncio.wait_for(hung.acquire_started.wait(), timeout=5.0)
        acquire_task.cancel("composition cancel")
        await asyncio.sleep(0)
        await expect_cancellation(acquire_task, reason="composition cancel")

    timeouts = [event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["handle_name"] == "hung"
    assert timeouts[0]["timeout_seconds"] == pytest.approx(expected_settlement_share, abs=0.01), (
        timeouts[0]
    )
    assert timeouts[0]["cleanup_budget_seconds"] == budget


def test_settlement_and_rollback_share_one_cleanup_deadline(
    shrink_cleanup_timeout: Callable[[float], None],
) -> None:
    """A hung settlement and the rollback behind it share one deadline.

    An unshared design would hand the rollback its own fresh envelope
    after settlement spent its half, so the single hung handle's slice would
    be the full budget. The shared carrier keeps both the slice and total
    elapsed virtual time equal to the one budget.
    """
    budget = 0.2
    shrink_cleanup_timeout(budget)

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        clock = FakeClock(_START)
        reg = RateLimitRegistry()
        hanging_refund = _HangingRefundBucket(
            "hanging-refund", capacity=4.0, refill_per_second=1.0, backend="memory"
        )
        hung = _HungInFlightBucket("hung", capacity=4.0, refill_per_second=0.0)
        reg.register(hanging_refund)
        reg.register(hung)

        with structlog.testing.capture_logs() as logs:
            acquire_task = asyncio.create_task(
                reg.acquire_for_actor(
                    rate_limits=["hanging-refund", "hung"],
                    reservations=[],
                    job_id=new_uuid(),
                    worker_id=new_uuid(),
                    clock=clock,
                )
            )
            await asyncio.wait_for(hung.acquire_started.wait(), timeout=5.0)
            started = loop.time()
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            await expect_cancellation(acquire_task, reason="composition cancel")
            elapsed = loop.time() - started

        assert elapsed == pytest.approx(budget, abs=1e-6), (
            f"settlement + rollback elapsed {elapsed}s against a {budget}s shared budget"
        )
        timeouts = [
            event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"
        ]
        assert len(timeouts) == 1
        assert timeouts[0]["timeout_seconds"] == pytest.approx(budget / 2, abs=1e-6), timeouts[0]
        assert timeouts[0]["cleanup_budget_seconds"] == budget

        failures = [event for event in logs if event["event"] == "ratelimit-rollback-failure"]
        assert len(failures) == 1
        assert failures[0]["handle_name"] == "hanging-refund"
        assert failures[0]["error_class"] == "TimeoutError"
        assert failures[0]["timeout_seconds"] == pytest.approx(budget / 2, abs=1e-6), failures[0]
        assert failures[0]["cleanup_budget_seconds"] == budget

    run_virtual(scenario)


async def test_unknown_handle_release_failure_does_not_fabricate_postgres_backend(
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """An unrecognised AcquiredResource failure reports 'unknown', not 'postgres'."""
    reg = RateLimitRegistry()
    order: list[str] = []
    failing = _GatedFailHandle("custom-handle", order, fail_with=RuntimeError("release failed"))
    failing.release_gate.set()

    with structlog.testing.capture_logs():
        await reg.release_for_actor([failing])

    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "custom-handle",
        "backend": "unknown",
        "error_type": "RuntimeError",
    }


@pytest.mark.parametrize("outcome", ["timeout", "error"], ids=["timeout", "settled-error"])
async def test_cancelled_pg_fallback_attributes_postgres_backend(
    shrink_cleanup_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
    acquire_dependency_failures_reader: InMemoryMetricReader,
    outcome: str,
) -> None:
    """Timeout and error settlement name PG once the fallback is serving."""

    class _FallbackBucket(TokenBucket):
        """Redis-configured bucket whose PG fallback outcome is test-gated."""

        __slots__ = ("pg_started", "return_gate")

        def __init__(self, name: str) -> None:
            super().__init__(name, capacity=4.0, refill_per_second=0.0, backend="redis")
            self.pg_started = asyncio.Event()
            self.return_gate = asyncio.Event()

        async def _acquire_redis(
            self, count: float, redis_client: Any, settings: Any
        ) -> RateLimitDecision:
            raise RateLimitStoreCorrupt("corrupt redis reply")

        async def _acquire_pg(
            self,
            count: float,
            pg_pool: Any,
            settings: Any,
            *,
            lock_timeout_ms: float | None = None,
            acquire_timeout: float | None = None,
        ) -> RateLimitDecision:
            self.pg_started.set()
            if outcome == "error":
                await self.return_gate.wait()
                raise RateLimitDependencyUnavailable("postgres fallback unavailable")
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    shrink_cleanup_timeout(0.02)
    reg = RateLimitRegistry()
    bucket = _FallbackBucket("fallback-hung")
    reg.register(bucket)
    settings = WorkerSettings.load_from_dict(
        {"rate_limit_pg_fallback_enabled": True}, validate=False
    )

    with structlog.testing.capture_logs() as logs:
        acquire_task = asyncio.create_task(
            reg.acquire_for_actor(
                rate_limits=["fallback-hung"],
                reservations=[],
                job_id=new_uuid(),
                worker_id=new_uuid(),
                settings=settings,
            )
        )
        await asyncio.wait_for(bucket.pg_started.wait(), timeout=5.0)
        acquire_task.cancel("fallback cancel")
        await asyncio.sleep(0)
        bucket.return_gate.set()
        await expect_cancellation(acquire_task, reason="fallback cancel")
        await asyncio.sleep(0)

    timeouts = [event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"]
    errors = [event for event in logs if event["event"] == "ratelimit-cancel-inflight-error"]
    refund_points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    dependency_points = counter_data_points(
        acquire_dependency_failures_reader,
        "taskq.ratelimit.acquire_dependency_failures",
    )
    if outcome == "timeout":
        assert len(timeouts) == 1
        assert timeouts[0]["backend"] == "postgres"
        assert errors == []
        assert len(refund_points) == 1
        assert refund_points[0].attributes == {
            "bucket": "fallback-hung",
            "backend": "postgres",
            "error_type": "TimeoutError",
        }
        assert dependency_points == []
    else:
        assert timeouts == []
        assert len(errors) == 1
        assert errors[0]["backend"] == "postgres"
        assert len(refund_points) == 1
        assert refund_points[0].attributes == {
            "bucket": "fallback-hung",
            "backend": "postgres",
            "error_type": "RateLimitDependencyUnavailable",
        }
        assert len(dependency_points) == 1
        assert dependency_points[0].attributes == {"error_type": "RateLimitDependencyUnavailable"}


# ── bounded pool checkout: a saturated pool is a store failure ─────────


class _BlockingPool:
    """Duck-typed asyncpg.Pool whose checkout never returns until cancelled:
    a saturated pool whose bound has not lapsed yet."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> "_BlockedPoolCheckout":
        self.acquire_timeouts.append(timeout)
        return _BlockedPoolCheckout(self.entered)


class _BlockedPoolCheckout:
    def __init__(self, entered: asyncio.Event) -> None:
        self._entered = entered

    async def __aenter__(self) -> object:
        self._entered.set()
        await asyncio.Event().wait()

    async def __aexit__(self, *exc: object) -> None:
        return None


def _pg_checkout_settings(budget: float) -> WorkerSettings:
    return WorkerSettings.load_from_dict({"dispatcher_command_timeout": budget}, validate=False)


async def test_pg_checkout_timeout_on_a_later_limit_rolls_back_earlier_handles() -> None:
    """When a later PostgreSQL checkout lapses inside a multi-limit
    composition, every handle acquired earlier is rolled back.

    Before the checkout was bounded the second acquire parked forever, so no
    rollback ever ran and the first limit's spend leaked for the life of the
    process.
    """
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    earlier = _token_bucket("earlier", capacity=4.0, refill=0.0)
    postgres = TokenBucket(
        "later_postgres", capacity=4.0, refill_per_second=0.0, backend="postgres"
    )
    reg.register(earlier)
    reg.register(postgres)
    pool = RecordingCheckoutPool(times_out=True)

    with pytest.raises(TimeoutError):
        await reg.acquire_for_actor(
            rate_limits=["earlier", "later_postgres"],
            reservations=[],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
            pg_pool=pool,  # type: ignore[arg-type]  # Why: duck-typed pool stand-in
            settings=_pg_checkout_settings(2.0),
        )

    assert pool.acquire_timeouts == [2.0], (
        "the failing checkout must carry the operator's dispatcher budget; "
        f"got {pool.acquire_timeouts}"
    )
    assert (await reg.peek("earlier", clock=clock)).tokens_remaining == 4.0, (
        "the earlier limit's spend must be refunded by the composition rollback"
    )


async def test_cancelled_acquire_blocked_on_a_pg_checkout_keeps_the_settlement_bound(
    shrink_cleanup_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """Cancellation while the acquire is blocked in the pool checkout settles
    within the shared cleanup bound and re-raises the caller's cancellation.

    The checkout outlives the settlement bound here, so the residual is
    reported honestly (the acquire never returned a decision to refund) and
    the caller's cancellation still wins.
    """
    shrink_cleanup_timeout(0.05)
    reg = RateLimitRegistry()
    bucket = TokenBucket("blocked_pg", capacity=4.0, refill_per_second=0.0, backend="postgres")
    reg.register(bucket)
    pool = _BlockingPool()

    async with assert_no_unretrieved_task_outcomes():
        with structlog.testing.capture_logs() as logs:
            acquire_task = asyncio.create_task(
                reg.acquire_for_actor(
                    rate_limits=["blocked_pg"],
                    reservations=[],
                    job_id=new_uuid(),
                    worker_id=new_uuid(),
                    pg_pool=pool,  # type: ignore[arg-type]  # Why: duck-typed pool stand-in
                    settings=_pg_checkout_settings(5.0),
                )
            )
            await asyncio.wait_for(pool.entered.wait(), timeout=5.0)
            acquire_task.cancel("composition cancel")
            await expect_cancellation(acquire_task, reason="composition cancel")

    timeouts = [event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["handle_name"] == "blocked_pg"
    assert timeouts[0]["backend"] == "postgres"
    assert timeouts[0]["timeout_seconds"] == pytest.approx(0.05)
    assert timeouts[0]["cleanup_budget_seconds"] == pytest.approx(0.05)

    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "blocked_pg",
        "backend": "postgres",
        "error_type": "TimeoutError",
    }
    assert pool.acquire_timeouts == [5.0], (
        "the checkout carried the operator budget; the cleanup bound, not the "
        "driver's, is what cancelled it here"
    )
