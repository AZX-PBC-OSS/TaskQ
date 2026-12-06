"""Real-store rate-limit primitives with deterministic cancellation gates.

Cancellation safety is only observable if the cancellation lands at a known
point relative to a real Redis/Postgres write. A sleep makes that a race; these
subclasses run the production primitive and park an ``asyncio.Event`` at the
chosen point instead, so the test decides when the cancellation arrives. Every
store call is still the real one, and each successful release the primitive
performs is appended to a caller-supplied log so a test can assert the
composition's reverse release order.

Shared by the real-store integration suites that own composition rollback and
refund routing; this is test infrastructure, not a production seam.
"""

import asyncio
from datetime import timedelta
from typing import TYPE_CHECKING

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

__all__ = ["GatedReservation", "GatedTokenBucket", "RecordingSlidingWindow"]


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
