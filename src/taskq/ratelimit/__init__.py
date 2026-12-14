"""Rate-limiting primitives for TaskQ."""

from taskq.backend._protocol import RateLimitBackend
from taskq.exceptions import (
    RateLimitBucketKindConflictError,
    RateLimitSynchronizationError,
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
    WorkerBootError,
)
from taskq.ratelimit._provider import (
    get_redis_pool,
    register_rate_limit_registry,
    register_redis_pool,
)
from taskq.ratelimit.composition import (
    AcquiredResource,
    RateLimitHandle,
    ReservationHandle,
)
from taskq.ratelimit.decision import RateLimitDecision, RateLimitState
from taskq.ratelimit.refs import (
    KeyedRateLimitRef,
    KeyedReservationRef,
    RateLimitRef,
    ReservationRef,
)
from taskq.ratelimit.registry import (
    QUEUE_CONCURRENCY_PREFIX,
    RateLimitRegistry,
    queue_concurrency_reservation_name,
    registry,
    sync_rate_limit_buckets,
)
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SyncResult,
    sync_slots,
    verify_reservation_slots,
)
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket

__all__ = [
    "QUEUE_CONCURRENCY_PREFIX",
    "AcquiredResource",
    "ConcurrencyReservation",
    "KeyedRateLimitRef",
    "KeyedReservationRef",
    "RateLimitBackend",
    "RateLimitBucketKindConflictError",
    "RateLimitDecision",
    "RateLimitHandle",
    "RateLimitRef",
    "RateLimitRegistry",
    "RateLimitState",
    "RateLimitSynchronizationError",
    "ReservationHandle",
    "ReservationRef",
    "ReservationSlotShapeError",
    "ReservationSlotShapeViolation",
    "SlidingWindow",
    "SyncResult",
    "TokenBucket",
    "WorkerBootError",
    "get_redis_pool",
    "queue_concurrency_reservation_name",
    "register_rate_limit_registry",
    "register_redis_pool",
    "registry",
    "sync_rate_limit_buckets",
    "sync_slots",
    "verify_reservation_slots",
]
