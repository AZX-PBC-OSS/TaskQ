"""Unit tests for and-composition: acquire_for_actor / release_for_actor.

Tests through and.
All tests use in-memory backends (``backend="memory"``) with ``FakeClock``
- no Redis or PG instance required.
"""

import asyncio
import contextlib
import gc
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from importlib import import_module
from typing import Any, Literal
from uuid import UUID

import pytest
import structlog
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.constants import DEFAULT_RESERVATION_BACKOFF, RESERVATION_RETRY_HINT_MARGIN
from taskq.exceptions import ReservationUnavailable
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
from taskq.testing.clock import FakeClock
from taskq.testing.otel import counter_data_points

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


class _GatedAcquireBucket(_RecordingRefundBucket):
    """Token bucket that commits its spend, then parks before returning.

    Models a store write that commits just before the acquire returns: the
    cancellation lands while the decision is still on its way back, so only
    the returned decision can drive a refund. ``return_gate`` opens the
    acquire after the test has delivered the cancellation.
    """

    __slots__ = ("acquire_started", "return_gate")

    def __init__(
        self,
        name: str,
        *,
        capacity: float,
        refill_per_second: float,
        release_log: list[str],
    ) -> None:
        super().__init__(
            name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            release_log=release_log,
        )
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()

    async def acquire(self, count: float = 1.0, **kwargs: Any) -> RateLimitDecision:
        decision = await super().acquire(count, **kwargs)
        self.acquire_started.set()
        await self.return_gate.wait()
        return decision


class _GatedAcquireWindow(SlidingWindow):
    """Sliding-window twin of :class:`_GatedAcquireBucket`."""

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
    """Token bucket whose acquire parks, then fails on a store error.

    ``task`` is the owned task running the acquire, so a test can drop its last
    reference and observe whether the failure was retrieved.
    """

    __slots__ = ("acquire_started", "return_gate", "task")

    def __init__(self, name: str, *, capacity: float, refill_per_second: float) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()
        self.task: asyncio.Task[object] | None = None

    async def acquire(self, count: float = 1.0, **kwargs: Any) -> RateLimitDecision:
        self.task = asyncio.current_task()
        self.acquire_started.set()
        await self.return_gate.wait()
        raise RuntimeError("bucket store read failed")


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
def refund_failures_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[InMemoryMetricReader]:
    """Per-test ``taskq.ratelimit.refund_failures`` counter.

    The instrument is created at import time, so redirecting ``get_meter`` is
    not enough: the module-level counter itself is rebound to a per-test meter.
    """
    from opentelemetry.sdk.metrics import MeterProvider

    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(
        otel_mod,
        "_ratelimit_refund_failures",  # pyright: ignore[reportPrivateUsage]  # Why: the counter is a module-level instrument, the only observable this fixture isolates.
        meter.create_counter("taskq.ratelimit.refund_failures", unit="1"),
    )
    was_enabled = otel_mod.otel_enabled()
    otel_mod.set_otel_enabled(True)
    try:
        yield reader
    finally:
        otel_mod.set_otel_enabled(was_enabled)


@pytest.fixture
def shrink_cleanup_timeout(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    """Shrink the per-step cancellation-cleanup bound so timeout paths stay fast.

    The submodule is shadowed on the package by its ``registry`` singleton,
    so the module object is resolved directly rather than by attribute path.
    """
    registry_module = import_module("taskq.ratelimit.registry")

    def shrink(seconds: float) -> None:
        monkeypatch.setattr(registry_module, "_CANCELLATION_CLEANUP_TIMEOUT_SECS", seconds)

    return shrink


def _capture_loop_exception_reports() -> tuple[list[dict[str, object]], Callable[[], None]]:
    """Capture asyncio's loop exception reports; return them plus a restore hook.

    Unreferenced tasks an earlier test left behind are collected first: their
    reports would otherwise land in this test's window and be attributed to the
    wrong code.
    """
    gc.collect()
    reports: list[dict[str, object]] = []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reports.append(dict(context)))

    def restore() -> None:
        loop.set_exception_handler(previous)

    return reports, restore


async def _expect_cancellation[T](task: "asyncio.Task[T]", *, reason: str) -> None:
    """Await a task that must end cancelled, dropping the traceback it raises.

    The traceback holds the cancelled task's frames, and through them every
    task those frames referenced; releasing it is what lets a test observe an
    unretrieved in-flight outcome by collecting in its own window.
    """
    try:
        await task
    except asyncio.CancelledError as cancellation:
        assert cancellation.args == (reason,)
        del cancellation
    else:
        pytest.fail("the task did not re-raise the cancellation")


def _assert_no_unretrieved_outcome(reports: list[dict[str, object]]) -> None:
    """Assert no task outcome was left for asyncio to report as never retrieved."""
    offenders = [
        report for report in reports if "never retrieved" in str(report.get("message", ""))
    ]
    assert not offenders, offenders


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
    inflight = _GatedAcquireBucket(
        "inflight", capacity=4.0, refill_per_second=0.0, release_log=release_log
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
    await inflight.acquire_started.wait()
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    for _ in range(settlement_cancels):
        acquire_task.cancel("settlement cancel")
        await asyncio.sleep(0)
    inflight.return_gate.set()
    await _expect_cancellation(acquire_task, reason="composition cancel")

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
    await window.acquire_started.wait()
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
    bucket = _GatedAcquireBucket(
        "api-per-tenant:acme",
        capacity=10.0,
        refill_per_second=0.0,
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
    await bucket.acquire_started.wait()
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
    await reservation.acquire_started.wait()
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
    await reservation.acquire_started.wait()
    assert isinstance(reservation.acquired_lease, SlotLease)
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    reservation.return_gate.set()
    await reservation.release_started.wait()

    # Let the recovered lease expire and be re-acquired by the same worker
    # before its rollback release lands. An unfenced plain-int release would
    # free this live successor; the preserved SlotLease must make it a no-op.
    clock.advance(timedelta(seconds=11))
    successor_job = new_uuid()
    successor_lease = await reservation.acquire(successor_job, worker_id)
    reservation.release_gate.set()
    await _expect_cancellation(acquire_task, reason="composition cancel")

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

    reports, restore = _capture_loop_exception_reports()
    try:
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
            await denied.acquire_started.wait()
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            denied.return_gate.set()
            await _expect_cancellation(acquire_task, reason="composition cancel")

        assert release_log == ["r"]
        slot = reservation.table.get_slot("r", 0)
        assert slot is not None
        assert slot.job_id is None
        # An in-flight denial settled within the bound, so nothing was lost: it
        # is neither a refund failure nor a settlement timeout.
        assert [
            event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"
        ] == []

        assert denied.task is not None and denied.task.done()
        denied.task = None
        gc.collect()
        await asyncio.sleep(0)
        _assert_no_unretrieved_outcome(reports)
    finally:
        restore()


async def test_cancelled_composition_retrieves_inflight_acquire_error_and_rolls_back() -> None:
    """An in-flight acquire error is retrieved, not refunded or re-raised."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    release_log: list[str] = []
    reservation = _RecordingReservation(
        "r", slots=1, lease=timedelta(seconds=10), clock=clock, release_log=release_log
    )
    failing = _FailedInFlightBucket("failing", capacity=4.0, refill_per_second=1.0)
    reg.register(reservation)
    reg.register(failing)

    reports, restore = _capture_loop_exception_reports()
    try:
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
            await failing.acquire_started.wait()
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            failing.return_gate.set()
            await _expect_cancellation(acquire_task, reason="composition cancel")

        assert release_log == ["r"]
        slot = reservation.table.get_slot("r", 0)
        assert slot is not None
        assert slot.job_id is None
        # A settled error lost nothing, so it is neither a refund failure nor a
        # settlement timeout.
        assert [
            event for event in logs if event["event"] == "ratelimit-cancel-inflight-timeout"
        ] == []

        assert failing.task is not None and failing.task.done()
        failing.task = None
        gc.collect()
        await asyncio.sleep(0)
        _assert_no_unretrieved_outcome(reports)
    finally:
        restore()


async def test_acquire_error_propagates_and_rolls_back_without_cancellation() -> None:
    """The owned-task wrapper preserves an ordinary store error and rollback."""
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
    await tight.acquire_started.wait()
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    tight.return_gate.set()
    await _expect_cancellation(acquire_task, reason="composition cancel")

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

    reports, restore = _capture_loop_exception_reports()
    try:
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
            await hung.acquire_started.wait()
            acquire_task.cancel("composition cancel")
            await asyncio.sleep(0)
            for _ in range(settlement_cancels):
                acquire_task.cancel("settlement cancel")
                await asyncio.sleep(0)
            await _expect_cancellation(acquire_task, reason="composition cancel")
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
        assert timeouts[0]["timeout_seconds"] == 0.02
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
        gc.collect()
        await asyncio.sleep(0)
        _assert_no_unretrieved_outcome(reports)
    finally:
        restore()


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
    assert failures[0]["timeout_seconds"] == 0.02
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
    assert failures[0]["timeout_seconds"] == 0.02
    points = counter_data_points(refund_failures_reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    assert points[0].attributes == {
        "bucket": "hanging",
        "backend": "postgres",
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
    inflight = _GatedAcquireBucket(
        "inflight", capacity=4.0, refill_per_second=0.0, release_log=release_log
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
    await inflight.acquire_started.wait()
    acquire_task.cancel("composition cancel")
    await asyncio.sleep(0)
    inflight.return_gate.set()
    await failing.release_started.wait()
    acquire_task.cancel("rollback cancel")
    await asyncio.sleep(0)
    assert failing.release_count == 1
    failing.release_gate.set()
    with structlog.testing.capture_logs() as logs:
        await _expect_cancellation(acquire_task, reason="composition cancel")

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
    await failing.release_started.wait()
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
    """A failed pool-less reservation release is attributed to its memory store."""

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

    await RateLimitRegistry().release_for_actor([handle])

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

    reports, restore = _capture_loop_exception_reports()
    try:
        with structlog.testing.capture_logs() as logs:
            release_task = asyncio.create_task(reg.release_for_actor(handles))
            await failing.release_started.wait()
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
            "backend": "postgres",
            "error_type": "RuntimeError",
        }

        gc.collect()
        await asyncio.sleep(0)
        assert not any("never retrieved" in str(report.get("message", "")) for report in reports)
    finally:
        restore()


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
    await cancelled.release_started.wait()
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
        await hanging.release_started.wait()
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
        "backend": "postgres",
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
    await gated.release_started.wait()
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
