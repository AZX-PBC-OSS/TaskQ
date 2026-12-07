"""Real-store rate-limit primitives with deterministic cancellation gates,
plus the shared cancellation-outcome guards for the composition suites.

Cancellation safety is only observable if the cancellation lands at a known
point relative to a real Redis/Postgres write. A sleep makes that a race; these
subclasses run the production primitive and park an ``asyncio.Event`` at the
chosen point instead, so the test decides when the cancellation arrives. Every
store call is still the real one, and each successful release the primitive
performs is appended to a caller-supplied log so a test can assert the
composition's reverse release order.

Shared by the composition unit and real-store integration suites that own
rollback and refund routing; this is test infrastructure, not a production seam.
"""

import asyncio
import gc
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from taskq.backend._protocol import RateLimitBackend
from taskq.ratelimit.decision import RateLimitDecision
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket

if TYPE_CHECKING:
    from uuid import UUID

    import asyncpg
    import redis.asyncio as redis_async

    from taskq.backend.clock import Clock
    from taskq.settings import WorkerSettings

__all__ = [
    "GatedReservation",
    "GatedTokenBucket",
    "RecordingSlidingWindow",
    "assert_no_unretrieved_task_outcomes",
    "expect_cancellation",
]


class GatedTokenBucket(TokenBucket):
    """Token bucket whose acquire parks after its real store write commits.

    The store has spent the tokens and returned its decision when
    ``acquire_started`` fires; the acquire then parks on ``return_gate`` until
    the test opens it. That is the in-flight shape a cancellation meets when
    the write already landed: only the returned decision can drive the refund,
    so recovering it is what keeps a fixed quota from being lost permanently.

    ``committed`` is the decision the store returned, so a test can assert the
    acquire was allowed and read the store while the spend is still unrefunded.
    """

    __slots__ = ("acquire_started", "committed", "release_log", "return_gate")

    def __init__(
        self,
        name: str,
        *,
        capacity: float,
        refill_per_second: float,
        backend: RateLimitBackend,
        release_log: list[str],
    ) -> None:
        super().__init__(
            name=name, capacity=capacity, refill_per_second=refill_per_second, backend=backend
        )
        self.acquire_started = asyncio.Event()
        self.return_gate = asyncio.Event()
        self.committed: RateLimitDecision | None = None
        self.release_log = release_log

    async def acquire(
        self,
        count: float = 1.0,
        *,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
    ) -> RateLimitDecision:
        decision = await super().acquire(
            count,
            redis_client=redis_client,
            pg_pool=pg_pool,
            clock=clock,
            settings=settings,
        )
        self.committed = decision
        self.acquire_started.set()
        await self.return_gate.wait()
        return decision

    async def refund(
        self,
        decision: RateLimitDecision,
        *,
        count: float = 1.0,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
    ) -> None:
        await super().refund(
            decision,
            count=count,
            redis_client=redis_client,
            pg_pool=pg_pool,
            clock=clock,
            settings=settings,
        )
        self.release_log.append(self.name)


class RecordingSlidingWindow(SlidingWindow):
    """Sliding window that records each successful refund.

    The window itself is ungated: a test uses it as the last completed rate
    limit ahead of a gated acquire, so its refund landing in the shared release
    log proves the rollback reached it in reverse acquisition order.
    """

    __slots__ = ("release_log",)

    def __init__(
        self,
        name: str,
        *,
        limit: int,
        window: timedelta,
        backend: RateLimitBackend,
        release_log: list[str],
    ) -> None:
        super().__init__(name=name, limit=limit, window=window, backend=backend)
        self.release_log = release_log

    async def refund(
        self,
        decision: RateLimitDecision,
        *,
        count: float = 1.0,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
    ) -> None:
        await super().refund(
            decision,
            count=count,
            redis_client=redis_client,
            pg_pool=pg_pool,
            clock=clock,
            settings=settings,
        )
        self.release_log.append(self.name)


class GatedReservation(ConcurrencyReservation):
    """Reservation that records each release and can park one for inspection.

    ``release_gate`` starts open, so the composition's rollback releases run
    normally and only their order is observed. A test that cancels during
    post-acquisition teardown clears the gate first: the release then parks
    after it has started, letting the test deliver the cancellation while the
    real slot release is in flight, and ``release_finished`` fires once the
    store has actually freed the slot.
    """

    __slots__ = ("release_finished", "release_gate", "release_log", "release_started")

    def __init__(
        self,
        name: str,
        *,
        slots: int,
        lease: timedelta,
        schema: str,
        release_log: list[str],
    ) -> None:
        super().__init__(name=name, slots=slots, lease=lease, schema=schema)
        self.release_started = asyncio.Event()
        self.release_finished = asyncio.Event()
        self.release_gate = asyncio.Event()
        self.release_gate.set()
        self.release_log = release_log

    async def release(
        self,
        slot_index: int,
        worker_id: "UUID",
        pool: "asyncpg.Pool | None" = None,
    ) -> None:
        self.release_started.set()
        await self.release_gate.wait()
        await super().release(slot_index, worker_id, pool)
        self.release_log.append(self.name)
        self.release_finished.set()


async def expect_cancellation[T](task: "asyncio.Task[T]", *, reason: str) -> None:
    """Await a task that must end cancelled, dropping the traceback it raises.

    The traceback holds the cancelled task's frames, and through them every
    task those frames referenced; releasing it is what lets a test observe an
    unretrieved in-flight outcome by collecting in its own window (inside
    :func:`assert_no_unretrieved_task_outcomes`).
    """
    try:
        await task
    except asyncio.CancelledError as cancellation:
        assert cancellation.args == (reason,)
        del cancellation
    else:
        pytest.fail("the task did not re-raise the cancellation")


@asynccontextmanager
async def assert_no_unretrieved_task_outcomes() -> AsyncGenerator[None]:
    """Fail when asyncio collects a task whose outcome nobody retrieved.

    The loop reports a never-retrieved task when it is collected, not when
    it fails, so stale tasks left by earlier tests are collected before the
    handler is installed, and the reports are checked after a final
    collection plus one loop tick (the report callbacks are pending
    callbacks; without the tick they fire after the check). The failure
    predicate matches Future/Task reports only: asyncio sets
    ``context["future"]`` on task and future reports, while unrelated
    loop-callback exceptions carry ``context["handle"]`` with no
    ``future`` — conflating the two would fail a test for a neighbour's
    callback error. The ``"never retrieved"`` message match is kept as the
    second arm so a CPython wording change on either report shape still
    trips the check.
    """
    gc.collect()
    loop = asyncio.get_running_loop()
    reports: list[dict[str, object]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reports.append(dict(context)))
    try:
        yield
        gc.collect()
        await asyncio.sleep(0)
        offenders = [
            report
            for report in reports
            if report.get("future") is not None
            or "never retrieved" in str(report.get("message", ""))
        ]
        assert not offenders, offenders
    finally:
        loop.set_exception_handler(previous)
