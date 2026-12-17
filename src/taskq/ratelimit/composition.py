"""Composition types for and-composition of rate limits and reservations.

These are pure type definitions with no business logic.  They define the
contracts that the registry, consumer, and decorator
will implement against.

``AcquiredResource`` is the runtime-checkable Protocol that both
``ReservationHandle`` and ``RateLimitHandle`` satisfy structurally.
"""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol, runtime_checkable
from uuid import UUID

from taskq.ratelimit.decision import RateLimitDecision

if TYPE_CHECKING:
    import asyncpg
    import redis.asyncio as redis_async

    from taskq.backend.clock import Clock
    from taskq.ratelimit.reservation import ConcurrencyReservation
    from taskq.ratelimit.sliding_window import SlidingWindow
    from taskq.ratelimit.token_bucket import TokenBucket
    from taskq.settings import WorkerSettings

__all__ = [
    "AcquiredResource",
    "RateLimitHandle",
    "ReservationHandle",
]


@runtime_checkable
class AcquiredResource(Protocol):
    """Protocol for a resource handle that can be released."""

    @property
    def name(self) -> str: ...

    async def release(self) -> None: ...


@dataclass(frozen=True, slots=True)
class ReservationHandle:
    """Handle for a successfully acquired reservation slot.

    ``release()`` calls ``ConcurrencyReservation.release(slot_index, worker_id, pool)``,
    which frees a covered slot or deletes one marked ``draining``. Idempotent.

    ``release()`` accepts a keyword-only ``pg_pool`` override so a caller whose
    acquisition-time pool was closed by credential hot-reload can free the slot
    through the replacement pool. Omitting it falls back to the captured
    ``pool``. An in-memory handle (``pool is None``, backed by the in-memory
    slot table) ignores the override entirely and stays in memory, so a live
    pool can never misroute a release away from the store that holds the slot.

    ``slot_index`` is whatever ``acquire()`` returned, in practice a
    :class:`~taskq.ratelimit.reservation.SlotLease`, an ``int`` subclass that
    also carries the lease fence.  Storing and handing it back unchanged is
    what makes ``release()`` safe against a zombie attempt: a handle from a
    lease that has since expired and been re-acquired frees nothing, so the
    bucket cannot silently exceed ``max_concurrent``.  Anything that rebuilds
    a handle must carry the value through as-is rather than re-deriving an
    ``int`` from it.
    """

    name: str
    reservation: "ConcurrencyReservation"
    slot_index: int
    job_id: UUID
    worker_id: UUID
    pool: "asyncpg.Pool | None"

    async def release(self, *, pg_pool: "asyncpg.Pool | None" = None) -> None:
        pool = pg_pool if (pg_pool is not None and self.pool is not None) else self.pool
        await self.reservation.release(self.slot_index, self.worker_id, pool)


@dataclass(slots=True)
class RateLimitHandle:
    """Handle for a successfully acquired rate-limit token.

    ``release()`` is a no-op when ``refund_on_release`` is ``False`` (post-actor
    path, token consumption is permanent).  When ``refund_on_release`` is
    ``True`` (rollback path), ``release()`` refunds ``count`` tokens via
    ``primitive.refund()``.

    ``release()`` accepts keyword-only ``pg_pool`` / ``redis_client`` overrides
    so a refund can reach a replacement store after credential hot-reload.
    Each override falls back independently to the client captured at
    acquisition time when omitted, and the refund primitive still dispatches
    on the store that actually paid the token.
    """

    name: str
    primitive: "TokenBucket | SlidingWindow"
    decision: RateLimitDecision
    redis_client: "redis_async.Redis | None"
    pg_pool: "asyncpg.Pool | None"
    clock: "Clock | None"
    settings: "WorkerSettings | None" = field(default=None)
    count: float = 1.0
    refund_on_release: bool = True

    async def release(
        self,
        *,
        pg_pool: "asyncpg.Pool | None" = None,
        redis_client: "redis_async.Redis | None" = None,
    ) -> None:
        if not self.refund_on_release:
            return
        await self.primitive.refund(
            self.decision,
            count=self.count,
            redis_client=redis_client if redis_client is not None else self.redis_client,
            pg_pool=pg_pool if pg_pool is not None else self.pg_pool,
            clock=self.clock,
            settings=self.settings,
        )
