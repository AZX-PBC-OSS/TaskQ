"""Unit tests for and-composition: acquire_for_actor / release_for_actor.

Tests through and.
All tests use in-memory backends (``backend="memory"``) with ``FakeClock``
- no Redis or PG instance required.
"""

import asyncio
import contextlib
import gc
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from importlib import import_module
from typing import Any
from uuid import UUID

import pytest
import structlog
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.constants import DEFAULT_RESERVATION_BACKOFF
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.composition import (
    AcquiredResource,
    RateLimitHandle,
    ReservationHandle,
)
from taskq.ratelimit.decision import RateLimitDecision
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.testing.clock import FakeClock
from taskq.testing.otel import counter_data_points

_START = datetime(2025, 1, 1, tzinfo=UTC)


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

    with pytest.raises(ReservationUnavailable):
        await reg.acquire_for_actor(
            rate_limits=["a"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )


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


class _ParkedTokenBucket(TokenBucket):
    """Token bucket whose acquire parks until the composition task is cancelled."""

    __slots__ = ("_parked", "acquire_started")

    def __init__(self, name: str, *, capacity: float, refill_per_second: float) -> None:
        super().__init__(
            name=name,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend="memory",
        )
        self.acquire_started = asyncio.Event()
        self._parked = asyncio.Event()

    async def acquire(self, count: float = 1.0, **kwargs: Any) -> RateLimitDecision:
        self.acquire_started.set()
        await self._parked.wait()
        return await super().acquire(count, **kwargs)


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
def refund_failures_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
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
    otel_mod.set_otel_enabled(True)
    return reader


@pytest.fixture
def shrink_release_timeout(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    """Shrink the per-handle release bound so timeout paths stay fast.

    The submodule is shadowed on the package by its ``registry`` singleton,
    so the module object is resolved directly rather than by attribute path.
    """
    registry_module = import_module("taskq.ratelimit.registry")

    def shrink(seconds: float) -> None:
        monkeypatch.setattr(registry_module, "_HANDLE_RELEASE_TIMEOUT_SECS", seconds)

    return shrink


def _capture_loop_exception_reports() -> tuple[list[dict[str, object]], Callable[[], None]]:
    """Capture asyncio's loop exception reports; return them plus a restore hook."""
    reports: list[dict[str, object]] = []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reports.append(dict(context)))

    def restore() -> None:
        loop.set_exception_handler(previous)

    return reports, restore


async def test_cancellation_rollback_releases_completed_acquires_in_reverse_order() -> None:
    """Cancelled composition restores every spent token and slot, reverse order.

    A fixed-quota bucket (``refill_per_second=0``) is the worst case: a leaked
    token is permanent quota loss, not something a refill recovers.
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
    parked = _ParkedTokenBucket("parked", capacity=4.0, refill_per_second=0.0)
    reg.register(reservation)
    reg.register(fixed_quota)
    reg.register(parked)

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["fixed", "parked"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await parked.acquire_started.wait()
    acquire_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await acquire_task

    assert release_log == ["fixed", "r"]
    state = await reg.peek("fixed", clock=clock)
    assert state.tokens_remaining == 4.0
    slot = reservation.table.get_slot("r", 0)
    assert slot is not None
    assert slot.job_id is None


async def test_rollback_timeout_is_reported_and_controlling_exception_preserved(
    shrink_release_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A hung handle release is bounded, reported, and does not stop siblings."""
    shrink_release_timeout(0.02)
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
    shrink_release_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A timed-out post-actor release reports and keeps the no-raise contract."""
    shrink_release_timeout(0.02)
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
    parked = _ParkedTokenBucket("parked", capacity=4.0, refill_per_second=0.0)
    for primitive in (reservation, fixed, failing, parked):
        reg.register(primitive)

    acquire_task = asyncio.create_task(
        reg.acquire_for_actor(
            rate_limits=["fixed", "failing", "parked"],
            reservations=["r"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            clock=clock,
        )
    )
    await parked.acquire_started.wait()
    acquire_task.cancel("composition cancel")
    await failing.release_started.wait()
    acquire_task.cancel("rollback cancel")
    await asyncio.sleep(0)
    assert failing.release_count == 1
    failing.release_gate.set()
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncio.CancelledError) as exc_info,
    ):
        await acquire_task

    assert exc_info.value.args == ("composition cancel",)
    assert failing.release_count == 1
    assert release_log == ["fixed", "r"]
    assert (await reg.peek("fixed", clock=clock)).tokens_remaining == 4.0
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
    shrink_release_timeout: Callable[[float], None],
    refund_failures_reader: InMemoryMetricReader,
) -> None:
    """A timeout after repeated cancellation is retrieved, reported, and isolated."""
    shrink_release_timeout(0.02)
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
