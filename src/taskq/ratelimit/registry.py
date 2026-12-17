"""Unified rate-limit registry and and-composition.

``RateLimitRegistry`` holds all registered ``TokenBucket``, ``SlidingWindow``,
and ``ConcurrencyReservation`` instances in two separate dicts.  It
provides ``register()`` with duplicate detection, lookup methods, and
the ``acquire()`` async context manager for non-job code.

and-composition (``acquire_for_actor`` / ``release_for_actor``) implements
reservations first in declaration order, then
rate limits in declaration order; rollback on failure in reverse acquisition
order; bounded, cancellation-safe release where each handle gets one attempt
from a shared per-composition cleanup envelope (per-handle failures logged
and counted, siblings still released); recovery of
an acquire that commits while its caller is being cancelled (bounded
settlement against the same envelope, its handle joins the rollback, a hung
acquire reported as ``ratelimit-cancel-inflight-timeout``, a settled store
error as ``ratelimit-cancel-inflight-error``); post-actor
release where reservation slots are released but rate-limit tokens are consumed
permanently. Both ``reservations`` and ``rate_limits`` entries may be plain
names (statically pre-registered) or :class:`KeyedReservationRef` /
:class:`KeyedRateLimitRef` instances that lazily materialize a per-key
primitive from the job payload on first acquisition; registry growth from
high key cardinality is bounded by the per-worker sweep eviction methods.

Every worker's 30-second sweep calls ``evict_idle_keyed_reservations`` /
``evict_idle_keyed_rate_limits`` against that worker's own registry ,
eviction is process-local bookkeeping and deliberately not leader-gated
(a non-leader's registry would otherwise receive no periodic eviction),
so it always runs in any topology that is capable of materializing keyed
primitives in the first place (keyed materialisation only happens from a
worker's job-dispatch path, and that worker sweeps its own registry
every 30 seconds).  This is not a silent-forever-leak bug.

**Queue partitions are a third, independent cardinality domain.**
``acquire_for_actor`` also accepts an internal
:class:`~taskq.ratelimit.refs.QueuePartitionReservationRef`, which resolves
to one ``taskq:global:partition:<queue>:<digest>`` bucket per
``(round-robin queue, fairness key)`` pair this worker admits. Its buckets
are tracked in ``_partition_reservation_last_used`` and their pending
reclaims in ``_pending_partition_reservation_reclaims``, both bounded by
``WorkerSettings.max_partition_reservations``, deliberately NOT shared
with the keyed budgets above, because partition names come from a
caller-controlled fairness key, so one ceiling would let a noisy tenant
population evict (or refuse) a user's declared keyed reservations, and the
reverse. The partition buckets are reconstructed from the queue's stored
``max_concurrent_per_key`` on every materialization and reconciled under
the ``queues``-row authority fence in
:func:`taskq.ratelimit.reservation.sync_slots_with_conn`, never from a
snapshot this process happens to be holding.

As a defence-in-depth measure, the acquisition path
(``_resolve_reservation_name`` / ``_resolve_rate_limit_name``) also
performs an *opportunistic* eviction when the keyed-entry cap would
otherwise be hit, so reclaiming idle capacity never depends solely on
sweep timing.  The opportunistic scan is amortized to at most one per
``_OPPORTUNISTIC_EVICT_MIN_INTERVAL`` (30 s), so a registry at cap under
sustained denials stays O(1) per request instead of rescanning the whole
tracking dict on every denied acquisition; idle capacity is still
reclaimed within the sweep's own 30-second SLA.  A cap hit after
opportunistic eviction is a genuine sustained-high-cardinality denial,
not an artefact of when the sweep last ran.  Both eviction call sites
(the per-worker sweep and the opportunistic path) record evicted buckets
for row reclamation, reservation buckets' ``reservation_slots`` rows
under ``WorkerSettings.max_keyed_reservations``, rate-limit buckets'
published ``rate_limit_buckets`` rows (the schema captured at publish
time) under ``WorkerSettings.max_keyed_rate_limits`` on the
opportunistic path and the shared constant ceiling on the sweep path ,
so each pending-reclaim set is bounded by a configured ceiling
whichever path evicts.

Over-acquisition window on rollback failure:

- TokenBucket (Redis): ``ceil(capacity / refill_per_second * 2) + 60`` seconds
  (the ``EXPIRE`` TTL).
- SlidingWindow (Redis): ``2 * window_ms + 60_000`` ms (the ``PEXPIRE`` TTL
  ).
- ConcurrencyReservation (PG): ``lease_duration``, reclaimed by sweep 4
  within 30 seconds at most.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from functools import partial
from time import monotonic
from typing import TYPE_CHECKING, Final, TypeVar

import structlog
from pydantic import BaseModel, ValidationError

from taskq._close import RATE_LIMIT_CLEANUP_TIMEOUT_SECS
from taskq._validation import CURRENT_PAYLOAD_SCHEMA_VER
from taskq.backend._sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: the eviction drain and the fleet sweep must agree exactly on which rows still hold consumed quota, one predicate, no second hand-maintained copy.
    _no_consumed_quota_sql,
)
from taskq.connections import (
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the shared bounded pool checkout; a local copy would drift from the release discipline.
)
from taskq.constants import (
    _KEYED_KEY_RE,  # pyright: ignore[reportPrivateUsage]
    _MAX_KEYED_KEY_LEN,  # pyright: ignore[reportPrivateUsage]
    DEFAULT_MAX_KEYED_RESERVATIONS,
    DEFAULT_MAX_PARTITION_RESERVATIONS,
    DEFAULT_RESERVATION_BACKOFF,
    QUEUE_CONCURRENCY_PREFIX,
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    normalize_fairness_key,
    queue_partition_bucket_name,
    queue_partition_digest,
    queue_partition_queue_of,
    require_schema,
)
from taskq.exceptions import (
    PayloadValidationError,
    RateLimitCostError,
    RateLimitCostExceededError,
    ReservationUnavailable,
)
from taskq.obs import (
    record_partition_denial,
    record_partition_reconciliation,
    record_ratelimit_acquire_dependency_failure,
    record_ratelimit_refund_failure,
    record_reservation_reclaim_drain_duration,
    record_reservation_reclaim_drain_failure,
    record_reservation_reclaim_drain_rows,
    record_reservation_reclaim_heal_failure,
    safe_exception_message,
    safe_type_name,
    update_keyed_reclaim_pending,
)
from taskq.ratelimit._dependency_guards import is_rate_limit_dependency_exception
from taskq.ratelimit._lock_budget import resolve_pool_checkout_timeout
from taskq.ratelimit._redis_utils import ActiveAcquireBackend, active_acquire_backend
from taskq.ratelimit.composition import (
    AcquiredResource,
    RateLimitHandle,
    ReservationHandle,
)
from taskq.ratelimit.decision import RateLimitDecision, RateLimitState
from taskq.ratelimit.refs import (
    KeyedRateLimitRef,
    KeyedReservationRef,
    QueuePartitionPolicy,
    QueuePartitionReservationRef,
)
from taskq.ratelimit.reservation import (
    _RECLAIM_SLICE_DELETE_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: the reclaim drain's statements live beside the slot-row templates they extend
    _RECLAIM_SLICE_EXISTING_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]
    ConcurrencyReservation,
    SlotLease,
    SlotSyncTarget,
    read_queue_partition_cap,
    sync_slots_with_conn,
)
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket

if TYPE_CHECKING:
    from uuid import UUID

    import asyncpg
    import redis.asyncio as redis_async

    from taskq.backend._protocol import ConnLike
    from taskq.backend.clock import Clock
    from taskq.settings import WorkerSettings

logger = structlog.get_logger("taskq.ratelimit.registry")

# QUEUE_CONCURRENCY_PREFIX is defined in taskq.constants (imported above)
# and re-exported here for backwards compatibility with existing imports
# from this module.

__all__ = [
    "QUEUE_CONCURRENCY_PREFIX",
    "RateLimitRegistry",
    "queue_concurrency_reservation_name",
    "registry",
    "report_partition_denial",
    "sync_rate_limit_buckets",
]

_P = TypeVar("_P")
_PendingValue = TypeVar("_PendingValue")
"""Pending value: reservation names store None; rate limits store row stamps."""


class _ReservationHeal(Enum):
    """What a denied reservation acquire's heal settled on.

    ``DENY`` keeps the original denial (nothing to heal, or the bucket is
    genuinely busy); ``RETRY`` means the bucket is usable again and the caller
    retries once; ``RETIRED`` means the bucket's queue no longer carries the
    budget, so the caller acquires nothing and the job proceeds without that
    term.
    """

    DENY = "deny"
    RETRY = "retry"
    RETIRED = "retired"


class _PartitionReconcile(Enum):
    """What one fenced queue-partition reconcile settled on.

    ``RECONCILED``: the rows now match the stored budget and the bucket can be
    acquired. ``RETIRED``: the stored budget is gone and the bucket was drained
    and dropped. ``REJECTED``: the budget changed under both attempts, so
    nothing was written and the registration was restored untouched.
    """

    RECONCILED = "reconciled"
    RETIRED = "retired"
    REJECTED = "rejected"


_AdmissionTerm = (
    str
    | KeyedRateLimitRef
    | KeyedReservationRef
    | QueuePartitionReservationRef
    | ConcurrencyReservation
)
"""One entry of a caller's admission term list, or of a registry-held name.

A plain name resolves against the registry as it is, a
:class:`~taskq.ratelimit.refs.KeyedReservationRef` derives a concrete name
from the payload, a :class:`~taskq.ratelimit.refs.QueuePartitionReservationRef`
resolves to the queue partition's bucket (and may resolve to nothing at all
when the queue's budget was retired), and a primitive instance is normalized
to its name before any use.
"""

_KEYED_IDLE_THRESHOLD = timedelta(hours=1)
"""Idle duration before a keyed entry is eligible for eviction.

Used both by the per-worker sweep (``_leader_sweeps.py``) and by the
opportunistic eviction on the acquisition path in
:meth:`~RateLimitRegistry._resolve_reservation_name` /
:meth:`~RateLimitRegistry._resolve_rate_limit_name`. Centralised here so
the two paths never drift apart.
"""

_OPPORTUNISTIC_EVICT_MIN_INTERVAL = timedelta(seconds=30)
"""Minimum interval between opportunistic eviction scans on the acquire path.

The scan itself is O(number of tracked keyed entries). Without a gate, a
registry sitting at its keyed-entry cap under sustained denials would pay
that O(n) scan on EVERY denied acquisition, at the default 10k-entry cap
and 1k denials/sec that is ~10M dict entries scanned per second on the
hottest path in the system, reclaiming nothing. Entries only become
evictable as wall-clock time passes (idle ≥ ``_KEYED_IDLE_THRESHOLD``),
so rescanning more often than the per-worker sweep's own 30-second cadence
buys nothing: a gated scan reclaims idle capacity at most 30 s after it
became reclaimable, identical to the sweep's documented SLA. The gate
makes the denied-cap-hit path O(1) amortized while preserving the
defence-in-depth guarantee that reclaiming idle capacity never depends
solely on sweep timing.
"""

_KEYED_RECLAIM_HEAL_WINDOW = timedelta(seconds=60)
"""Minimum spacing between acquire-path heal attempts for one keyed bucket.

A keyed bucket whose ``reservation_slots`` rows were deleted by a
sibling worker's pending-reclaim drain keeps denying acquisitions until
it is re-materialised (the registered-bucket-with-zero-rows trap). The
heal on the denial path re-materialises it, but a genuinely BUSY bucket
denies constantly, and probing it on every denial would add one PG round
trip per denied acquisition on the hottest path. The window bounds that
cost: at most one heal probe per contended keyed bucket per window per
worker; denials inside the window pay only an in-process stamp check.
"""

_PARTITION_RECONCILE_LOCK_STRIPES: Final[int] = 64
"""Bounded lock stripes serializing competing reconciles of one partition bucket."""

_DEFAULT_RECLAIM_BATCH_NAMES = 256
"""Bucket names per pending-reclaim drain statement.

The drain runs on the sweep cadence; each statement's write set is
bounded by this slice x each bucket's configured slot count, keeping one
drain tick a constant-size statement against any evicted-key backlog. At
the default 256-name slice and 30 s sweep interval this drains 512
names/min, if the eviction rate ever exceeds that, pending fills to its
cap and evictions are vetoed (the fail-closed bound) until the drain
catches up. The lever for a faster drain is this batch size, not the
sweep cadence.
"""


def queue_concurrency_reservation_name(queue: str) -> str:
    """Return the registry name for the fleet-wide concurrency cap of *queue*.

    The ``taskq:global:queue:`` prefix namespaces these internally-generated
    reservations apart from user-declared ones. A reservation only exists in
    the registry for a queue if that queue's ``max_concurrent`` column was set
    in the ``queues`` table (read from Postgres at worker startup and re-read
    live on each queue-control notification); there is no other config source.
    All workers sharing the schema register and acquire against the same PG
    ``reservation_slots`` rows, giving a true fleet-wide cap per queue.
    """
    return f"{QUEUE_CONCURRENCY_PREFIX}{queue}"


def report_partition_denial(denial: ReservationUnavailable) -> None:
    """Record one queue-partition admission denial, and nothing about its key.

    Called wherever a worker records that it fielded a denial, so the
    ``taskq.queue.partition_denials{queue,reason}`` counter and the denial log
    line describe the same event. The line carries the queue, the truncated
    fairness-key digest, the retry hint, and the reason, never the fairness key,
    never the full bucket name, and never the job's payload. A denial on any
    other bucket is not this function's business and records nothing.
    """
    queue = queue_partition_queue_of(denial.bucket_name)
    if queue is None:
        return
    record_partition_denial(queue, denial.reason)
    logger.info(
        "queue-partition-denied",
        kind="queue_partition_denied",
        queue=queue,
        partition_digest=queue_partition_digest(denial.bucket_name),
        reason=denial.reason,
        retry_after_seconds=denial.retry_after.total_seconds(),
        # The operator's next move, which differs by reason and is the only
        # thing the two denial kinds do not share.
        remedy=(
            "the partition's budget is fully held; the job re-pends for the hint"
            if denial.reason == "concurrency"
            else "this worker is at TASKQ_MAX_PARTITION_RESERVATIONS tracked "
            "partitions; raise it, reduce active fairness-key cardinality, or "
            "let idle partitions age out"
        ),
    )


def _partition_reconcile_outcome(prior: ConcurrencyReservation | None, slots: int) -> str:
    """The reconciliation counter's outcome label for one applied reconcile.

    Describes what the reconcile did to the bucket's stored slot set, from the
    budget this process was holding before it: ``created`` (first
    materialization), ``grown``, ``shrunk``, or ``unchanged`` (a reconcile whose
    budget matched, e.g. a lease refresh).
    """
    if prior is None:
        return "created"
    if slots > prior.slots:
        return "grown"
    if slots < prior.slots:
        return "shrunk"
    return "unchanged"


def _ref_display(ref: _AdmissionTerm) -> str:
    """Log-safe display string for a rate-limit / reservation ref.

    Refs are pydantic ``BaseModel``s, which orjson (the structlog JSON
    serializer used in production) cannot serialize, passing a ref
    instance as a log kwarg raises ``TypeError`` inside the logging
    handler and the event is silently dropped. Plain names pass through
    unchanged; refs render as ``ClassName(base_name)``.

    An internal partition ref renders as its bucket name, which is the
    digest-only identity: the raw fairness key the ref carries never reaches
    a log line.
    """
    if isinstance(ref, str):
        return ref
    if isinstance(ref, ConcurrencyReservation):
        return ref.name
    if isinstance(ref, QueuePartitionReservationRef):
        return queue_partition_bucket_name(ref.queue, ref.normalized_fairness_key)
    return f"{type(ref).__name__}({ref.base_name})"


def _callable_name(fn: Callable[..., object] | None) -> str:
    """A stable label for a declared callable in a config-refusal message.

    A function's ``repr`` embeds a memory address, which makes the message
    non-deterministic and tells the operator nothing; the qualified name
    identifies which declaration varies.
    """
    if fn is None:
        return "None"
    return getattr(fn, "__qualname__", None) or type(fn).__name__


#: The public config fields that make two primitives the same declaration.
#: ``name`` is compared separately by :func:`_same_config`.
_TOKEN_BUCKET_CONFIG_FIELDS: Final[tuple[str, ...]] = (
    "capacity",
    "refill_per_second",
    "backend",
    "ttl",
    "keyed",
)

_SLIDING_WINDOW_CONFIG_FIELDS: Final[tuple[str, ...]] = (
    "limit",
    "window",
    "backend",
    "style",
    "ttl",
)

#: The reservation identity that survives the rebind. The schema is EXCLUDED: a
#: reservation is declared at module import (the settings' schema unknowable
#: there) and the worker's registration rebinds the live entry to the
#: deployment's schema (the rebind doctrine) — a same-config differing-schema
#: re-register is one reservation meeting its own rebind, never a conflict. A
#: differing ``keyed``/``lock_lease`` is materially different (the fleet-reclaim
#: mark, the heartbeat's extension).
_RESERVATION_CONFIG_FIELDS: Final[tuple[str, ...]] = ("slots", "lease", "keyed", "lock_lease")


def _same_name_and_fields(
    a: TokenBucket | SlidingWindow | ConcurrencyReservation,
    b: TokenBucket | SlidingWindow | ConcurrencyReservation,
    fields: tuple[str, ...],
) -> bool:
    return a.name == b.name and all(getattr(a, field) == getattr(b, field) for field in fields)


def _same_config(
    a: TokenBucket | SlidingWindow | ConcurrencyReservation,
    b: TokenBucket | SlidingWindow | ConcurrencyReservation,
) -> bool:
    """Structural config comparison for ``register()`` idempotency.

    ``TokenBucket`` / ``SlidingWindow`` / ``ConcurrencyReservation`` are
    plain ``__slots__`` classes without ``__eq__`` (default identity
    comparison), so two distinct instances built from the same config
    (e.g. a module re-imported under ``importlib.reload``, or a config
    reconstructed on worker restart) would never compare equal via
    ``==``.  Compares only the public, immutable config surface — the
    ``*_CONFIG_FIELDS`` tuples that also drive ``rate_limit_config_diff`` —
    never internal state such as cached Lua scripts or the in-memory bucket.
    """
    if isinstance(a, TokenBucket) and isinstance(b, TokenBucket):
        return _same_name_and_fields(a, b, _TOKEN_BUCKET_CONFIG_FIELDS)
    if isinstance(a, SlidingWindow) and isinstance(b, SlidingWindow):
        return _same_name_and_fields(a, b, _SLIDING_WINDOW_CONFIG_FIELDS)
    if isinstance(a, ConcurrencyReservation) and isinstance(b, ConcurrencyReservation):
        return _same_name_and_fields(a, b, _RESERVATION_CONFIG_FIELDS)
    return False


def _reservation_config_diff(a: ConcurrencyReservation, b: ConcurrencyReservation) -> list[str]:
    """The FIELD NAMES (with their values) the two reservations differ on
    (the refusal names the field, never a values-only repr dump —
    the default ``__slots__`` repr is an address, not a diagnosis)."""
    differing: list[str] = []
    for field_name in _RESERVATION_CONFIG_FIELDS:
        a_val = getattr(a, field_name)
        b_val = getattr(b, field_name)
        if a_val != b_val:
            differing.append(f"{field_name}: {a_val!r} vs {b_val!r}")
    return differing


def rate_limit_config_diff(
    a: "TokenBucket | SlidingWindow", b: "TokenBucket | SlidingWindow"
) -> list[str]:
    """Return ``"field: a_val vs b_val"`` entries for each differing config field."""
    if type(a) is not type(b):
        return [f"type: {type(a).__name__} vs {type(b).__name__}"]
    fields = (
        _TOKEN_BUCKET_CONFIG_FIELDS if isinstance(a, TokenBucket) else _SLIDING_WINDOW_CONFIG_FIELDS
    )
    differing: list[str] = []
    for field_name in fields:
        a_val = getattr(a, field_name)
        b_val = getattr(b, field_name)
        if a_val != b_val:
            differing.append(f"{field_name}: {a_val!r} vs {b_val!r}")
    return differing or ["config fields are identical (a state or identity difference)"]


def _preserves_fixed_quota_state(prim: TokenBucket | SlidingWindow) -> bool:
    """Eviction-exemption predicate for keyed rate limits.

    Exempts a fixed-quota TokenBucket whose state an eviction cycle would
    discard (see :meth:`TokenBucket.holds_consumed_quota`), whether that
    state lives on the instance or in the row the reclaim drain deletes,
    losing it hands back a budget the tenant already spent.
    """
    return isinstance(prim, TokenBucket) and prim.holds_consumed_quota()


#: Total budget for one composition's cancellation cleanup: settling an
#: in-flight acquire whose caller was cancelled plus releasing every handle
#: the composition holds, ONE shared monotonic envelope (see
#: :class:`_CleanupBudget` for the split). Exported from ``taskq._close`` as
#: :data:`~taskq._close.RATE_LIMIT_CLEANUP_TIMEOUT_SECS` because the
#: worker's shutdown model counts it as its own additive term; it matches
#: the teardown close budget so one wedged store cleanup cannot hold a
#: cancellation open longer than a wedged close.
_CANCELLATION_CLEANUP_TIMEOUT_SECS: float = RATE_LIMIT_CLEANUP_TIMEOUT_SECS


@dataclass(slots=True)
class _CleanupBudget:
    """One composition's shared cancellation-cleanup deadline.

    Instantiated per ``acquire_for_actor`` / ``release_for_actor`` call with
    ``deadline=None`` and passed to every cleanup step that call can run;
    the monotonic deadline is started lazily by the first step that actually
    needs it (an in-flight acquire settlement after cancellation, or a
    rollback/release), never at acquisition entry, so a slow-but-successful
    acquisition consumes none of it. Settlement and the rollback that
    follows therefore share one envelope instead of each starting their
    own, which is what bounds the whole cleanup instead of letting it
    scale with handle count.

    The split inside the envelope: an in-flight acquire settlement is
    capped at half the budget when the composition already holds handles
    that must roll back (reserving the other half for them), and gets all
    of it when it holds none; the rollback divides whatever remains
    proportionally across the handles still to release, so a hung handle
    consumes at most its slice and healthy siblings keep a real budget.
    """

    budget: float
    deadline: float | None = None

    def start_or_get(self) -> float:
        """Return the deadline, starting it lazily on the first call."""
        if self.deadline is None:
            self.deadline = asyncio.get_running_loop().time() + self.budget
        return self.deadline


def _report_release_failure(
    handle: AcquiredResource,
    exc: BaseException,
    *,
    acquired_count: int,
    step_timeout: float,
    cleanup_budget: float,
) -> None:
    """Report one failed handle release: structured log plus refund counter.

    The message and exception go through the project's redaction helpers, so a
    store error cannot leak connection details. ``error_class`` is passed
    explicitly rather than read from ambient ``sys.exception()`` state.
    ``timeout_seconds`` is the per-step slice the failed attempt actually
    ran under and ``cleanup_budget_seconds`` the shared envelope it was
    sliced from, so a timeout line is actionable without reading this
    module's constants.
    """
    error_class = safe_type_name(exc)
    if isinstance(handle, RateLimitHandle):
        backend = handle.decision.backend
    elif isinstance(handle, ReservationHandle):
        backend = "postgres" if handle.pool is not None else "memory"
    else:
        # A custom AcquiredResource implementation: its store is unknown
        # here, and blaming a specific one would misdirect the operator.
        backend = "unknown"
    logger.error(
        "ratelimit-rollback-failure",
        handle_name=handle.name,
        operation="release",
        error_class=error_class,
        error=safe_exception_message(exc),
        exc_info=exc,
        acquired_count=acquired_count,
        timeout_seconds=step_timeout,
        cleanup_budget_seconds=cleanup_budget,
    )
    record_ratelimit_refund_failure(handle.name, backend, error_type=error_class)


async def _release_once_bounded(
    handle: AcquiredResource,
    step_timeout: float,
    pg_pool: "asyncpg.Pool | None",
) -> None:
    """Run one handle release under its slice of the cleanup budget.

    A built-in handle takes the live *pg_pool* override (see
    :meth:`RateLimitRegistry.release_for_actor`); any other
    ``AcquiredResource`` keeps the protocol's zero-argument ``release()``.
    """
    async with asyncio.timeout(step_timeout):
        if isinstance(handle, (ReservationHandle, RateLimitHandle)):
            await handle.release(pg_pool=pg_pool)
        else:
            await handle.release()


async def _release_handles_bounded(
    acquired: Sequence["AcquiredResource"],
    *,
    budget: _CleanupBudget,
    pg_pool: "asyncpg.Pool | None",
    on_released: Callable[[AcquiredResource], None] | None = None,
) -> asyncio.CancelledError | None:
    """Release *acquired* in reverse order, one bounded attempt per handle.

    Each ``release()`` runs in an owned task, so a cancellation of the caller
    neither aborts a release already in flight nor lets a second attempt run:
    every handle gets exactly one attempt, which keeps a non-idempotent token
    refund from being applied twice. The attempts all draw on the one shared
    deadline in *budget* (started here when no settlement started it
    earlier): each step gets the remaining deadline divided by the handles
    still to release, so fast handles return in microseconds and roll their
    unused budget forward, a hung handle consumes at most its proportional
    slice, and every healthy sibling behind it keeps a real non-zero budget.
    A failure or timeout is retrieved here, reported with the slice it ran
    under, and the loop continues with the remaining handles instead of
    skipping them.

    Cancellations are absorbed until every handle has had its attempt, then
    the first is returned so the caller can re-raise it unchanged; ``on_released``
    runs after each successful release (the reservation release-wake hook).
    *pg_pool* is forwarded to every built-in handle's release (see
    :func:`_release_once_bounded`).
    """
    cancellation: asyncio.CancelledError | None = None
    loop = asyncio.get_running_loop()
    deadline = budget.start_or_get()
    acquired_count = len(acquired)
    remaining_steps = acquired_count
    for handle in reversed(acquired):
        # The floor at 0.0: once the envelope is spent, a healthy sibling
        # still gets its one attempt (asyncio.timeout(0.0) expires on the
        # first suspension, a release that never suspends completes), and
        # the failure line reports the 0.0 slice honestly.
        step_timeout = max(0.0, (deadline - loop.time()) / remaining_steps)
        release_task = asyncio.ensure_future(_release_once_bounded(handle, step_timeout, pg_pool))
        while True:
            # Why wait() and not shield(): wait never propagates the release
            # task's outcome, so a failure cannot replace the caller's
            # controlling exception, and it leaves the task running when this
            # await is cancelled, giving the loop another pass.
            try:
                await asyncio.wait({release_task})
            except asyncio.CancelledError as exc:
                cancellation = cancellation or exc
                continue
            break
        try:
            release_task.result()
        except asyncio.CancelledError as exc:
            # A handle can be cancelled independently of its caller. Preserve that
            # control signal after sibling cleanup instead of treating it as success.
            cancellation = cancellation or exc
            _report_release_failure(
                handle,
                exc,
                acquired_count=acquired_count,
                step_timeout=step_timeout,
                cleanup_budget=budget.budget,
            )
        except Exception as exc:
            _report_release_failure(
                handle,
                exc,
                acquired_count=acquired_count,
                step_timeout=step_timeout,
                cleanup_budget=budget.budget,
            )
        else:
            if on_released is not None:
                on_released(handle)
        remaining_steps -= 1
    return cancellation


def _retrieve_abandoned_acquire(task: "asyncio.Task[object]") -> None:
    """Retrieve a cancelled acquire's late outcome.

    The acquire was cancelled after its settlement bound expired and nothing
    awaits it any more, so its outcome is retrieved here or asyncio reports
    "Task exception was never retrieved" once the task is collected. The
    failure itself is not re-reported: the ``ratelimit-cancel-inflight-timeout``
    warning and its refund-failure counter already record that this acquire's
    spend may have been lost, and a store error raised while unwinding the
    cancellation adds nothing an operator can act on.
    """
    if task.cancelled():
        return
    task.exception()


async def _settle_cancelled_acquire[T](
    task: asyncio.Task[T],
    *,
    name: str,
    backend_cell: ActiveAcquireBackend,
    budget: _CleanupBudget,
    acquired: Sequence[AcquiredResource],
) -> T | None:
    """Wait out an in-flight store acquire whose caller was cancelled.

    The acquire runs in its own task so the caller's cancellation never
    reaches it: a store write that committed just before the acquire would
    have returned still delivers its decision here, so the spend can be
    refunded instead of lost. The wait draws on the shared cleanup
    envelope in *budget* (starting its deadline here) and absorbs a second
    cancellation without letting it shorten the bound. Settlement is
    capped at half the envelope when the composition already holds
    handles that must roll back — their release is guaranteed the other
    half — and gets all of it when it holds none.

    Returns the acquire's outcome when it settled with one. ``None`` means
    no handle can be recovered: the acquire settled cancelled, hung past
    its settlement bound (cancelled now, its late outcome retrieved by
    :func:`_retrieve_abandoned_acquire`, the residual reported on the
    ``ratelimit-cancel-inflight-timeout`` warning and the
    ``taskq.ratelimit.refund_failures`` counter), settled with a
    reservation denial (an ordinary ``ReservationUnavailable``, retrieved
    quietly), or settled with a store error (retrieved, reported on the
    ``ratelimit-cancel-inflight-error`` warning and the
    ``taskq.ratelimit.refund_failures`` counter because any committed
    spend is unrecoverable without a decision; a store dependency failure
    also increments ``taskq.ratelimit.acquire_dependency_failures``).
    Rate-limit denials are not filtered here: they settle as decisions and
    :func:`_allowed_rate_limit_handle` drops the denied ones.
    """
    loop = asyncio.get_running_loop()
    started_at = loop.time()
    settlement_cap = budget.budget if not acquired else budget.budget / 2
    # ``bound`` is derived first (not as ``deadline - started_at``) so the
    # common case, the cap binding on a freshly started envelope, is the
    # exact cap float rather than a subtraction that can round a hair past
    # it and misreport the bound the wait actually ran under. The 0.0 floor
    # mirrors the release loop's: an already-spent envelope reports that,
    # never a negative bound.
    bound = max(0.0, min(settlement_cap, budget.start_or_get() - started_at))
    deadline = started_at + bound
    while not task.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            await asyncio.wait({task}, timeout=remaining)
        except asyncio.CancelledError:
            # A second cancellation must not cut the bound short: this
            # acquire's spend is either recovered or reported, never abandoned.
            continue
    if not task.done():
        task.cancel()
        task.add_done_callback(_retrieve_abandoned_acquire)
        logger.warning(
            "ratelimit-cancel-inflight-timeout",
            handle_name=name,
            backend=backend_cell.backend,
            timeout_seconds=bound,
            cleanup_budget_seconds=budget.budget,
        )
        record_ratelimit_refund_failure(name, backend_cell.backend, error_type="TimeoutError")
        return None
    if task.cancelled():
        return None
    exc = task.exception()
    if exc is None:
        return task.result()
    if isinstance(exc, ReservationUnavailable):
        # An ordinary reservation denial, not a store failure: retrieved
        # (this call) and dropped quietly, exactly as a non-cancelled
        # denial path would.
        return None
    error_type = safe_type_name(exc)
    logger.warning(
        "ratelimit-cancel-inflight-error",
        handle_name=name,
        backend=backend_cell.backend,
        error_type=error_type,
        error=safe_exception_message(exc),
    )
    # The response is in doubt: a store can commit and then lose the
    # connection before returning its decision. With no decision there is
    # no handle to refund, so record the same residual as an abandonment.
    record_ratelimit_refund_failure(name, backend_cell.backend, error_type=error_type)
    if is_rate_limit_dependency_exception(exc):
        # The same outage family the active dispatch path fails closed on;
        # a store error that settled during cancellation is the same
        # availability signal, or it stays invisible until the outage
        # spreads to a caller that survives to report it.
        record_ratelimit_acquire_dependency_failure(error_type)
    return None


async def _acquire_in_owned_task[T](
    acquire: Awaitable[T],
    *,
    name: str,
    backend: str,
    build_handle: Callable[[T], AcquiredResource | None],
    acquired: list[AcquiredResource],
    budget: _CleanupBudget,
) -> T:
    """Run one store acquire in its own task and record the handle it yields.

    The acquire runs in its own task, so a caller cancellation never reaches
    it. On cancellation the task is settled through
    :func:`_settle_cancelled_acquire` (against the composition's shared
    *budget*) and a settled outcome, unchanged, is converted by
    *build_handle* and recorded in *acquired*: an acquire whose store write
    committed just before it would have returned is refunded in the same
    reverse-order rollback as every handle recorded before it.
    *build_handle* returns ``None`` for an outcome that acquired nothing (a
    denied rate-limit decision); *name* and *backend* identify the bucket on
    the settlement warnings, *backend* seeding the active-backend cell
    :func:`with_pg_fallback` updates when this acquire moves to its PG
    fallback.

    A denial or failure the acquire raises re-raises unchanged, so callers
    keep their existing control flow, ``ReservationUnavailable`` and its retry
    hint included. The caller's cancellation is re-raised unchanged after the
    settlement.
    """

    def _record(outcome: T) -> None:
        handle = build_handle(outcome)
        if handle is not None:
            acquired.append(handle)

    # The active-backend cell is set immediately around the owned task's
    # creation so exactly that task's copied context inherits the reference;
    # the parent context resets it at once, and every other context (a
    # concurrent composition, a direct acquire call) sees the default None
    # and the fallback update is a no-op there.
    backend_cell = ActiveAcquireBackend(backend)
    cell_token = active_acquire_backend.set(backend_cell)
    try:
        task = asyncio.ensure_future(acquire)
    finally:
        active_acquire_backend.reset(cell_token)
    try:
        # Why wait() and not shield(): wait never propagates the acquire's own
        # outcome, and shield would mark a late exception retrieved on its own
        # once its outer await is cancelled. Here the settlement owns that
        # retrieval explicitly (:func:`_retrieve_abandoned_acquire`), so the
        # ownership is visible at the site that created the task.
        await asyncio.wait({task})
    except asyncio.CancelledError:
        settled = await _settle_cancelled_acquire(
            task,
            name=name,
            backend_cell=backend_cell,
            budget=budget,
            acquired=acquired,
        )
        if settled is not None:
            _record(settled)
        raise
    try:
        outcome = task.result()
    except ReservationUnavailable:
        raise
    except Exception as exc:
        # As on the cancellation-settlement path, the store may have
        # committed before its response failed. The exception propagates to
        # the caller; the counter records the spend no handle can refund.
        record_ratelimit_refund_failure(name, backend_cell.backend, error_type=safe_type_name(exc))
        raise
    _record(outcome)
    return outcome


def _reservation_handle_builder(
    res_name: str,
    reservation: ConcurrencyReservation,
    *,
    job_id: "UUID",
    worker_id: "UUID",
    pool: "asyncpg.Pool | None",
) -> Callable[[SlotLease | None], AcquiredResource | None]:
    """Build the composition's handle for a settled reservation lease.

    One definition for both the normal acquire path and a settlement that
    recovers a lease after its caller was cancelled, mirroring
    :func:`_allowed_rate_limit_handle`. A factory (not a ``partial`` over
    ``ReservationHandle``) so every field binds by keyword: the
    construction is immune to dataclass field reordering, and
    ``slot_index`` receives the lease exactly as ``acquire()`` returned it
    (see :class:`ReservationHandle`'s docstring for why that fence must
    pass through unchanged).

    A settled ``None`` is an acquire the heal RETIRED (the queue's partition
    budget was gone): nothing was acquired, so no handle is recorded and the
    composition's rollback has nothing to release.
    """

    def build(lease: SlotLease | None) -> AcquiredResource | None:
        if lease is None:
            return None
        return ReservationHandle(
            name=res_name,
            reservation=reservation,
            slot_index=lease,
            job_id=job_id,
            worker_id=worker_id,
            pool=pool,
        )

    return build


def _allowed_rate_limit_handle(
    name: str,
    primitive: TokenBucket | SlidingWindow,
    count: float,
    decision: RateLimitDecision,
    *,
    redis_client: "redis_async.Redis | None",
    pg_pool: "asyncpg.Pool | None",
    clock: "Clock | None",
    settings: "WorkerSettings | None",
) -> RateLimitHandle | None:
    """The composition's handle for an allowed decision, ``None`` when denied.

    One definition serves both the normal acquire path and the settlement of
    an acquire that committed while its caller was cancelled, so a recovered
    handle refunds the same decision, cost and store clients the acquire used.
    """
    if not decision.allowed:
        return None
    return RateLimitHandle(
        name=name,
        primitive=primitive,
        decision=decision,
        redis_client=redis_client,
        pg_pool=pg_pool,
        clock=clock,
        settings=settings,
        count=count,
        refund_on_release=True,
    )


class RateLimitRegistry:
    """Unified registry for rate-limit and reservation primitives.

    Stores two separate dicts: ``_rate_limits`` for ``TokenBucket`` /
    ``SlidingWindow`` and ``_reservations`` for ``ConcurrencyReservation``.
    Cross-dict name collision is allowed, they live in separate namespaces.

    **Ownership.** A registry is an ordinary ownable object: construct one
    per process and pass it to ``worker_main(..., rate_limit_registry=...)``
    / ``create_router(..., rate_limit_registry=...)``, or rely on the
    module-level ``registry`` singleton (the default at every entry point).
    Actor-declared primitive instances are registered by the worker
    bootstrap's collection pass; use explicit ``.register()`` for
    primitives shared outside actor dispatch. :meth:`clear` resets all
    state and is a test aid only, not safe while a worker is running.
    """

    def __init__(self) -> None:
        self._rate_limits: dict[str, TokenBucket | SlidingWindow] = {}
        self._reservations: dict[str, ConcurrencyReservation] = {}
        # Per-reservation release signals, created on demand: a consumer
        # whose admission acquire was denied parks its bounded local retry
        # on its bucket's event instead of a bare sleep, so a live holder's
        # completion (a release this process performed) wakes the retry
        # within one loop turn - the freed slot is then contested against
        # fresh claimants' acquires, which the retry's head start wins.
        # The event is a wake signal, never a token: any number of waiters
        # wake on one release and re-probe, each denial re-arming its own
        # wait. Cross-process releases (a peer worker's) are not seen here;
        # the retry's timeout floor covers them.
        # Reclaimed with the keyed lifecycle: evict_idle_keyed_reservations()
        # pops the entry alongside the bucket itself (same idle criterion),
        # so high-cardinality keyed reservations under sustained denials do
        # not grow this dict without bound. A waiter holding a popped event
        # object is never stranded: its wait is bounded (the retry's backoff
        # floor) and its return - wake or timeout - falls through to the
        # availability re-probe, which is the correctness anchor; a
        # re-materialized bucket gets a fresh event, so no stale set()
        # crosses the eviction boundary.
        self._reservation_release_events: dict[str, asyncio.Event] = {}
        # Names of reservations materialized from a KeyedReservationRef
        # (as opposed to a static @actor(reservations=["name"]) entry),
        # and the monotonic time each was last acquired, used only by
        # evict_idle_keyed_reservations() to bound registry growth under
        # high key cardinality. Never consulted by acquire_for_actor.
        self._keyed_reservation_last_used: dict[str, float] = {}
        # Names of rate limits materialized from a KeyedRateLimitRef
        # (as opposed to a static @actor(rate_limits=["name"]) entry),
        # and the monotonic time each was last acquired, used only by
        # evict_idle_keyed_rate_limits() to bound registry growth under
        # high key cardinality. Never consulted by acquire_for_actor.
        self._keyed_rate_limit_last_used: dict[str, float] = {}
        # The workflow surface's declared keyed refs, collected at boot
        # (the collect passes register them), keyed by base_name. A
        # fork-stamped concrete name ("base:key") on a workflow row
        # resolves back through these decls at claim: the matching ref
        # (longest base_name wins) provides the bucket's config, the key
        # parses out of the name, and the primitive materializes with
        # the same arms the payload-derived path runs.
        self._keyed_rate_limit_refs: dict[str, KeyedRateLimitRef] = {}
        self._keyed_reservation_refs: dict[str, KeyedReservationRef] = {}
        # Schema of the rate_limit_buckets row each keyed rate limit
        # published, captured at publish time, a TokenBucket carries no
        # schema of its own (unlike ConcurrencyReservation), so this is
        # the only record of where the row landed. Read by
        # evict_idle_keyed_rate_limits() to record the bucket's row for
        # reclamation; rides the keyed lifecycle like the heal stamps
        # (dropped on eviction, re-captured on re-materialization's
        # publish).
        self._keyed_rate_limit_row_schemas: dict[str, str] = {}
        # Evicted keyed-reservation bucket names whose reservation_slots
        # rows are still to be deleted, keyed by the schema those rows
        # live in. Each schema's names live in a dict[str, None] used as
        # an insertion-ordered set: the drain takes the front batch and
        # re-appends that tick's survivors (names whose rows were all
        # still held) to the back, so a held bucket waits at most one
        # full rotation and never starves the buckets behind it. Bounded:
        # eviction refuses to record past the pending cap (the
        # settings-derived max_keyed_reservations at both production call
        # sites, the constant default for direct callers), and the drain
        # removes names whose rows are gone, drops names that
        # re-registered, and pops schema keys whose set is empty.
        # evict_idle_keyed_reservations() records; the sweep loop's
        # drain_pending_reservation_reclaims() deletes.
        self._pending_reservation_reclaims: dict[str, dict[str, None]] = {}
        # Evicted keyed rate-limit bucket names whose published
        # rate_limit_buckets rows are still to be deleted, the
        # rate-limit twin of _pending_reservation_reclaims: same
        # insertion-ordered per-schema sets, same cap-vetoed recording,
        # same drain (which deletes the front slice per schema; a bucket
        # row has no holder, so no survivor rotation is needed even when
        # the ownership, freshness, or quota proofs keep a row).
        # evict_idle_keyed_rate_limits() records;
        # drain_pending_reservation_reclaims() deletes.
        #
        # The value is this process's last server-side row stamp, or None if
        # it never wrote the row. Since peers derive the same concrete name,
        # the drain deletes state only while that stamp has not advanced.
        self._pending_rate_limit_reclaims: dict[str, dict[str, datetime | None]] = {}
        # Monotonic time of the last acquire-path heal attempt per tracked
        # bucket (keyed reservation or queue partition), gates the existence
        # probe in the ReservationUnavailable heal to one attempt per
        # _KEYED_RECLAIM_HEAL_WINDOW per bucket. Rides the registration's
        # lifecycle: discarded on re-registration, pruned by the same eviction
        # pass that drops the tracking entry, popped on retirement.
        self._keyed_reservation_heal_attempted: dict[str, float] = {}
        # Monotonic time of the last heal-failure warning per keyed
        # reservation name. The heal itself retries on every denial (a
        # failed attempt rolls its own stamp back), so the log needs a
        # separate gate: one warning per bucket per heal window, while
        # the failure counter records every attempt (metrics aggregate;
        # a per-denial warning line is what floods). Rides the same
        # lifecycle as _keyed_reservation_heal_attempted.
        self._keyed_reservation_heal_failure_logged: dict[str, float] = {}
        # Per-queue partition policy: mode and stored per-partition budget, as the
        # worker's queue-config refresh last read them (see
        # ``_materialize_partition_reservation``). The map is REPLACED wholesale
        # on every refresh, never merged, so a cleared cap or deleted queue row
        # becomes the uncapped default policy in the same pass.
        self._queue_partition_policies: dict[str, QueuePartitionPolicy] = {}
        # Names of the queue-partition reservations this process materialized
        # (one per distinct (queue, fairness key) pair it has admitted) and the
        # monotonic time each was last acquired, used only by
        # evict_idle_partition_reservations() to bound registry growth under
        # noisy-tenant key cardinality. Deliberately a SEPARATE budget from
        # ``_keyed_reservation_last_used``: a partition bucket's name comes from
        # a caller-controlled fairness key, so one shared ceiling would let a
        # noisy tenant population evict, or refuse, a user's declared keyed
        # reservations (and the reverse).
        self._partition_reservation_last_used: dict[str, float] = {}
        # Evicted partition bucket names whose reservation_slots rows are still
        # to be deleted, keyed by schema. The same insertion-ordered-per-schema
        # set, cap-vetoed recording, and drain as _pending_reservation_reclaims,
        # with its own ceiling (WorkerSettings.max_partition_reservations) so
        # the two features cannot starve each other's reclamation.
        self._pending_partition_reservation_reclaims: dict[str, dict[str, None]] = {}
        # Monotonic timestamps of the last opportunistic eviction scan on
        # each acquisition path, used to amortize the O(n) scan to at most
        # once per _OPPORTUNISTIC_EVICT_MIN_INTERVAL under sustained cap-hit
        # denials (see the constant's docstring). -inf so the first cap-hit
        # after startup always scans. evict_idle_keyed_*() are synchronous
        # with no await points, so check-and-stamp is atomic within the
        # event loop, concurrent scanners cannot pile up.
        self._keyed_reservation_last_eviction_scan: float = float("-inf")
        self._keyed_rate_limit_last_eviction_scan: float = float("-inf")
        self._partition_last_eviction_scan: float = float("-inf")
        # Fixed stripes avoid an unbounded per-tenant lock map. Competing first
        # materializations and cap changes of one bucket serialize; unrelated
        # buckets still reconcile in parallel and steady-state admission takes
        # no lock at all.
        self._partition_reconcile_locks: tuple[asyncio.Lock, ...] = tuple(
            asyncio.Lock() for _ in range(_PARTITION_RECONCILE_LOCK_STRIPES)
        )

    @property
    def rate_limits(self) -> dict[str, TokenBucket | SlidingWindow]:
        return dict(self._rate_limits)

    @property
    def reservations(self) -> dict[str, ConcurrencyReservation]:
        return dict(self._reservations)

    @property
    def has_keyed_reservations(self) -> bool:
        return bool(self._keyed_reservation_last_used)

    @property
    def has_keyed_rate_limits(self) -> bool:
        return bool(self._keyed_rate_limit_last_used)

    @property
    def has_partition_reservations(self) -> bool:
        """Whether this process tracks any queue-partition bucket (sweep gate)."""
        return bool(self._partition_reservation_last_used)

    def queue_partition_policy(self, queue: str) -> QueuePartitionPolicy | None:
        """The live partition policy of *queue*, or ``None`` when unread.

        ``None`` covers both "this worker does not consume that queue" and "the
        last refresh has not run yet", and both mean the same thing to
        admission: nothing known about a budget means nothing to enforce. The
        hot path pays one dict lookup and no copy; the whole map is replaced on
        refresh (see :meth:`set_queue_partition_policies`), so a returned value
        is a consistent snapshot of one read.
        """
        return self._queue_partition_policies.get(queue)

    def set_queue_partition_policies(self, policies: Mapping[str, QueuePartitionPolicy]) -> None:
        """Replace the live per-queue partition policy map.

        Called by the worker's queue-config refresh (and the boot pass it shares)
        with the same read that reconciles queue caps, so the two admission
        dimensions are always derived from one snapshot of the ``queues`` table.
        Replacement, not merge, is what retires a cleared cap or a deleted queue
        row. An entry disappears only when the worker stops requesting that
        queue; a deleted stored row publishes the default policy instead.

        Buckets already materialized for a retired queue are deliberately NOT
        touched here. They stop being acquired the moment their policy no longer
        carries a budget, so they go idle and are reclaimed by this process's own partition
        eviction and the fleet's idle-row sweep; rewriting them at cap-edit time
        would put one statement per tenant on an operator action's critical
        path, which is the mass rewrite the lazy design exists to avoid.
        """
        self._queue_partition_policies = dict(policies)

    def partition_admission_ref(
        self,
        queue: str,
        fairness_key: str | None,
        *,
        lease: timedelta,
    ) -> QueuePartitionReservationRef | None:
        """The partition admission term for a claimed row on *queue*, if any.

        ``None`` when the queue carries no per-partition budget, which is the
        common case and costs one dict lookup. Otherwise the ref names the
        queue's stored budget and this row's partition; resolving it (and
        reconciling the bucket against the stored budget) happens inside the
        acquire composition, so a dispatch decision never waits on a statement.

        *fairness_key* is normalized here and nowhere else
        (``COALESCE(fairness_key, '__null__')``), so the ref always carries the
        canonical partition identity; resolution hashes it into the bucket name.
        """
        policy = self._queue_partition_policies.get(queue)
        if policy is None or policy.max_concurrent_per_key is None:
            return None
        return QueuePartitionReservationRef(
            queue=queue,
            normalized_fairness_key=normalize_fairness_key(fairness_key),
            slots=policy.max_concurrent_per_key,
            lease=lease,
        )

    def is_keyed_rate_limit(self, name: str) -> bool:
        """Whether *name* is a keyed-MATERIALISED rate-limit entry.

        A keyed ref's first acquire derives ``base_name:key`` and lazily
        registers a primitive tracked in ``_keyed_rate_limit_last_used``;
        a STATICALLY pre-registered entry is deliberately never stamped
        there (the idle-eviction sweep must not evict it). This
        predicate is that same discrimination, published for the
        metrics sampler: named series are for statically-registered
        buckets only (bounded by the code the user ships), keyed
        materialisations — whose names embed caller-controlled keys —
        are aggregated so they can never become label cardinality.
        """
        return name in self._keyed_rate_limit_last_used

    @property
    def has_pending_reservation_reclaims(self) -> bool:
        """Whether any evicted keyed or partition bucket still awaits deletion.

        Covers all three pending sets: keyed reservations' and partitions'
        ``reservation_slots`` rows, and keyed rate limits' published
        ``rate_limit_buckets`` rows. The sweep loop uses this single gate to
        skip the drain entirely (no connection acquired) when there is
        nothing to reclaim, so a pending set the gate cannot see would
        never be drained.
        """
        return (
            any(self._pending_reservation_reclaims.values())
            or any(self._pending_rate_limit_reclaims.values())
            or any(self._pending_partition_reservation_reclaims.values())
        )

    def _pending_reclaim_total(self) -> int:
        """Total bucket names across schemas awaiting row reclamation."""
        return (
            sum(len(names) for names in self._pending_reservation_reclaims.values())
            + sum(len(names) for names in self._pending_rate_limit_reclaims.values())
            + sum(len(names) for names in self._pending_partition_reservation_reclaims.values())
        )

    def has_reservation(self, name: str) -> bool:
        """O(1) membership test against the live reservations dict.

        Unlike the :attr:`reservations` property this does not defensively
        copy the dict, use it on per-job hot paths (e.g. the dispatch
        queue-cap check), where copying the whole registry per call is
        prohibitive at high keyed-entry cardinality.
        """
        return name in self._reservations

    def has_rate_limit(self, name: str) -> bool:
        """O(1) membership test against the live rate-limits dict.

        See :meth:`has_reservation`, the same no-copy guarantee applies.
        """
        return name in self._rate_limits

    def register(
        self,
        primitive: TokenBucket | SlidingWindow | ConcurrencyReservation,
    ) -> None:
        """Register a rate-limit or reservation primitive under its own name.

        Registration is **idempotent on identical config**: re-registering a
        name whose stored primitive matches the incoming one on every config
        field (and on ``schema`` for a ``ConcurrencyReservation``) is a
        debug-logged no-op (``registry-register-idempotent-noop``), preserving
        the existing instance.

        When an incoming ``ConcurrencyReservation`` matches on every config
        field but differs in ``schema``, ``register()`` **rebinds** the stored
        entry to the incoming copy (last registration wins, logged at INFO)
        rather than being order-independent. Embedders sharing a registry with
        worker bootstrap should therefore register a settings-bound copy
        (``reservation.rebind_schema(settings.schema_name)``) or register
        before bootstrap runs; see :meth:`_register_reservation_unchecked`.

        Registration **fails closed on conflict**: re-registering a name with
        a different config raises ``ValueError``, naming the differing fields.
        One config per name — a silent re-bind would let two components
        disagree about a bucket's limits.

        Names beginning with the internal queue-cap prefix
        (``QUEUE_CONCURRENCY_PREFIX``) are rejected; internal queue-cap
        reservations register via :meth:`register_queue_cap_reservation`. Names
        beginning with the queue-partition prefix
        (``QUEUE_PARTITION_CONCURRENCY_PREFIX``) are rejected too: a partition
        bucket is materialized by the admission path from the queue's stored
        budget, never declared.

        Rate limits and reservations live in separate namespaces: a
        ``TokenBucket``/``SlidingWindow`` and a ``ConcurrencyReservation``
        may share a name.
        """
        if primitive.name.startswith(QUEUE_CONCURRENCY_PREFIX):
            raise ValueError(
                f"name {primitive.name!r} starts with the reserved prefix "
                f"{QUEUE_CONCURRENCY_PREFIX!r}, internal queue-cap reservations "
                f"must be registered via register_queue_cap_reservation()"
            )
        if primitive.name.startswith(QUEUE_PARTITION_CONCURRENCY_PREFIX):
            raise ValueError(
                f"name {primitive.name!r} starts with the reserved prefix "
                f"{QUEUE_PARTITION_CONCURRENCY_PREFIX!r}, a queue partition's "
                f"budget is materialized by the admission path from the queue's "
                f"stored max_concurrent_per_key and cannot be declared "
                f"directly; declare a KeyedReservationRef for a per-key cap of "
                f"your own"
            )
        if isinstance(primitive, ConcurrencyReservation):
            self._register_reservation_unchecked(primitive)
            return

        name = primitive.name
        existing = self._rate_limits.get(name)
        if existing is not None:
            if _same_config(existing, primitive):
                logger.debug(
                    "registry-register-idempotent-noop",
                    kind="rate_limit",
                    name=name,
                )
                return
            raise ValueError(
                f"rate-limit name already registered with a different config: "
                f"{name!r} ({'; '.join(rate_limit_config_diff(existing, primitive))})"
            )
        self._rate_limits[name] = primitive
        logger.debug(
            "registry-registered",
            kind="rate_limit",
            name=name,
        )

    def _refuse_prefix_base_name(
        self,
        refs: "dict[str, KeyedRateLimitRef] | dict[str, KeyedReservationRef]",
        base_name: str,
    ) -> None:
        """The keyed-name space's unambiguity law: a base_name that is a
        ``:``-prefix of another registered ref's base_name (or the
        reverse) makes the concrete-name match ambiguous — a fork-stamped
        ``base:key`` would resolve to the WRONG ref by the longest-match,
        silently re-binding the child to a different bucket config (the
        over-admission). The second registration refuses, naming both
        refs; the registered ref stays."""
        for other_base in refs:
            if other_base.startswith(base_name + ":") or base_name.startswith(other_base + ":"):
                raise ValueError(
                    f"keyed ref base_name {base_name!r} is a ':'-prefix of the "
                    f"registered base_name {other_base!r} (or the reverse) — "
                    "the concrete-name match would be ambiguous and the "
                    "longest-match would re-bind a fork-stamped child to the "
                    "wrong ref's config (a silent over-admission). Choose "
                    "base_names that are not ':'-prefixes of one another "
                    "(e.g. 'tenant-api' and 'tenant-api-v2' are fine; "
                    "'tenant' and 'tenant:api' are not)."
                )

    def _match_keyed_ref(
        self,
        refs: "dict[str, KeyedRateLimitRef] | dict[str, KeyedReservationRef]",
        name: str,
    ) -> tuple[KeyedRateLimitRef | KeyedReservationRef, str] | None:
        """Parse a fork-stamped concrete name back to its declared ref
        and key: the declared refs whose ``base_name`` prefixes the name
        compete, the LONGEST base_name wins (':' is a legal key
        character, so one ref's base_name can be a prefix of another's
        concrete name), and the remainder is the key. The key re-runs
        the acquisition-path validation (non-empty, length, charset) —
        a malformed remainder is no match (the caller's unknown-name arm
        handles it). ``None`` when no declared ref claims the name."""
        candidates = sorted(
            (base for base in refs if name.startswith(base + ":")),
            key=len,
            reverse=True,
        )
        if not candidates:
            return None
        base = candidates[0]
        key = name[len(base) + 1 :]
        try:
            validated = self._validate_keyed_key(key, f"concrete name {name!r}")
        except ValueError:
            return None
        return refs[base], validated

    def register_keyed_reservation_ref(self, ref: KeyedReservationRef) -> None:
        """The reservation twin of :meth:`register_keyed_rate_limit_ref`
        (the prefix law included)."""
        self._refuse_prefix_base_name(self._keyed_reservation_refs, ref.base_name)
        existing = self._keyed_reservation_refs.get(ref.base_name)
        if existing is not None:
            if existing.slots == ref.slots and existing.lease == ref.lease:
                return
            raise ValueError(
                f"KeyedReservationRef(base_name={ref.base_name!r}) is declared "
                f"with two different configs (existing slots={existing.slots}, "
                f"lease={existing.lease}; new slots={ref.slots}, "
                f"lease={ref.lease}) — one config per base_name (the "
                "registry's own duplicate-name law); give the differing "
                "declaration its own base_name."
            )
        self._keyed_reservation_refs[ref.base_name] = ref

    def register_keyed_rate_limit_ref(self, ref: KeyedRateLimitRef) -> None:
        """Register the workflow surface's declared keyed rate-limit ref
        (the boot collect's own call), keyed by ``base_name``.

        Same-base/same-config is the idempotent no-op; same-base with a
        different config raises ``ValueError`` (the duplicate-name law —
        one config per base_name, the same rule the concrete entries
        keep). A base_name that is a ``:``-prefix of another registered
        ref's base_name raises too: the concrete-name match would be
        ambiguous (one ref's ``base:key`` can be another's
        ``base:key:key``), and the longest-match would silently re-bind
        a fork-stamped child to the WRONG ref's config. The ref is a
        DECLARATION, never a live bucket: its concrete names materialize
        per claim through :meth:`materialize_keyed_rate_limits`.
        """
        self._refuse_prefix_base_name(self._keyed_rate_limit_refs, ref.base_name)
        existing = self._keyed_rate_limit_refs.get(ref.base_name)
        if existing is not None:
            if (
                existing.capacity == ref.capacity
                and existing.refill_per_second == ref.refill_per_second
                and existing.backend == ref.backend
                and existing.cost_fn is ref.cost_fn
            ):
                return
            raise ValueError(
                f"KeyedRateLimitRef(base_name={ref.base_name!r}) is declared "
                "with two different configs (existing capacity="
                f"{existing.capacity}, refill_per_second="
                f"{existing.refill_per_second}, backend={existing.backend!r}, "
                f"cost_fn={_callable_name(existing.cost_fn)}; "
                f"new capacity={ref.capacity}, refill_per_second="
                f"{ref.refill_per_second}, backend={ref.backend!r}, "
                f"cost_fn={_callable_name(ref.cost_fn)}) — one "
                "config per base_name (the registry's own duplicate-name law); "
                "give the differing declaration its own base_name."
            )
        self._keyed_rate_limit_refs[ref.base_name] = ref

    def _register_reservation_unchecked(
        self,
        primitive: ConcurrencyReservation,
    ) -> None:
        """Idempotent registration of a ConcurrencyReservation.

        Called by both :meth:`register` (after the reserved-prefix rejection
        check) and :meth:`register_queue_cap_reservation` (after the
        reserved-prefix assertion). Duplicate-name-with-different-config →
        ``ValueError`` (the differing fields NAMED); duplicate-name-with
        -same-config → idempotent no-op — and a same-config registration
        whose SCHEMA differs (a pre-registered RAW declaration meeting the
        worker's settings-bound copy) REBINDS the stored entry to the
        incoming copy, so the resolved registry's entries are always
        settings-schema-bound (the rebind doctrine — the rebind at the
        REGISTER step, whichever pass encounters the raw instance)."""
        name = primitive.name
        existing = self._reservations.get(name)
        if existing is not None:
            if _same_config(existing, primitive):
                if existing.schema != primitive.schema:
                    # the stored entry's schema binding moves to the incoming
                    # copy — the caller's own settings-bound instance (the
                    # bootstrap rebinds before register; the raw declaration
                    # object is never mutated). The acquire SQL interpolates
                    # this deployment's schema, never the declaration's
                    # import-time default.
                    self._reservations[name] = primitive
                    logger.info(
                        "registry-reservation-schema-rebound",
                        name=name,
                        prior_schema=existing.schema,
                        schema=primitive.schema,
                    )
                else:
                    logger.debug(
                        "registry-register-idempotent-noop",
                        kind="reservation",
                        name=name,
                    )
                return
            raise ValueError(
                f"reservation name already registered with a different config: "
                f"{name!r} ({'; '.join(_reservation_config_diff(existing, primitive))}), "
                f"the schema is the rebind's own decision (never a config "
                f"field) — one reservation per name; give the differing "
                f"declaration its own name"
            )
        self._reservations[name] = primitive
        logger.debug(
            "registry-registered",
            kind="reservation",
            name=name,
        )

    def register_queue_cap_reservation(
        self,
        reservation: ConcurrencyReservation,
    ) -> None:
        """Register a fleet-wide queue-cap reservation in the reserved namespace.

        This is the strict registration path for a reservation whose name starts
        with :data:`QUEUE_CONCURRENCY_PREFIX`; a live database-driven replacement
        uses :meth:`upsert_queue_cap_reservation`. The public :meth:`register`
        rejects such names to prevent users from accidentally shadowing internal
        queue caps. Idempotency and conflict detection are identical to
        :meth:`register` (duplicate-name-with-different-config →
        ``ValueError``; duplicate-name-with-same-config → idempotent no-op).
        """
        if not reservation.name.startswith(QUEUE_CONCURRENCY_PREFIX):
            raise ValueError(
                f"register_queue_cap_reservation() requires a name starting with "
                f"{QUEUE_CONCURRENCY_PREFIX!r}, got {reservation.name!r}"
            )
        self._register_reservation_unchecked(reservation)

    def upsert_queue_cap_reservation(
        self,
        reservation: ConcurrencyReservation,
    ) -> bool:
        """Install a queue cap's current slot count, replacing any earlier copy.

        Returns whether the registry changed. The live-refresh half of the
        reserved-namespace API: a stored ``queues.max_concurrent`` change must
        reach a running process's registry, and the difference is the whole
        point — the public :meth:`register` (and
        :meth:`register_queue_cap_reservation`, which keeps its strict
        duplicate rule) raises on a differing config precisely so a user's two
        declarations cannot silently disagree. Here the database is the single
        authority and the new value is simply the truth.

        Replacing the dict entry never touches a job already in flight: an
        acquired slot's :class:`~taskq.ratelimit.composition.ReservationHandle`
        captured the reservation instance it acquired from, so its release
        runs against that instance's bucket, not the replaced entry's config.
        The bucket's rows are the authority for what can still be acquired
        (``reservation_slots.draining`` marks the surplus), so a stale copy
        can never re-open capacity a shrink closed.
        """
        if not reservation.name.startswith(QUEUE_CONCURRENCY_PREFIX):
            raise ValueError(
                f"upsert_queue_cap_reservation() requires a name starting with "
                f"{QUEUE_CONCURRENCY_PREFIX!r}, got {reservation.name!r}"
            )
        existing = self._reservations.get(reservation.name)
        if (
            existing is not None
            and existing.schema == reservation.schema
            and _same_config(existing, reservation)
        ):
            logger.debug(
                "registry-register-idempotent-noop",
                kind="reservation",
                name=reservation.name,
            )
            return False
        self._reservations[reservation.name] = reservation
        logger.info(
            "registry-queue-cap-upserted",
            name=reservation.name,
            slots=reservation.slots,
            prior_slots=existing.slots if existing is not None else None,
        )
        return True

    def unregister_queue_cap_reservation(self, name: str) -> bool:
        """Drop a queue cap's reservation; returns whether one was registered.

        The retire half of the live-refresh API: a cap cleared to unlimited
        (or a queue this worker no longer consumes) must stop being prepended
        to dispatch (``worker.dispatch._effective_reservations``), or every
        job on that queue keeps acquiring a slot the operator retired. Jobs
        already holding a slot release through their captured
        :class:`~taskq.ratelimit.composition.ReservationHandle`, so removing
        the entry strands nothing.
        """
        if not name.startswith(QUEUE_CONCURRENCY_PREFIX):
            raise ValueError(
                f"unregister_queue_cap_reservation() requires a name starting with "
                f"{QUEUE_CONCURRENCY_PREFIX!r}, got {name!r}"
            )
        removed = self._reservations.pop(name, None)
        if removed is not None:
            # A waiter parked on this bucket's release event is waiting for
            # capacity that no longer exists: the clear IS the wake.
            self._notify_bucket_release(name)
            logger.info("registry-queue-cap-unregistered", name=name)
        return removed is not None

    def get_rate_limit(self, name: str) -> TokenBucket | SlidingWindow:
        try:
            return self._rate_limits[name]
        except KeyError:
            raise KeyError(name) from None

    def get_reservation(self, name: str) -> ConcurrencyReservation:
        try:
            return self._reservations[name]
        except KeyError:
            raise KeyError(name) from None

    @asynccontextmanager
    async def acquire(
        self,
        name: str,
        count: float = 1.0,
        *,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
    ) -> AsyncGenerator[RateLimitDecision, None]:
        if name in self._reservations:
            raise TypeError(
                f"name {name!r} is a ConcurrencyReservation, "
                f"registry.acquire() is only for rate limits; "
                f"reservation acquisition requires a job_id"
            )
        if name not in self._rate_limits:
            raise KeyError(name)

        primitive = self._rate_limits[name]
        if isinstance(primitive, TokenBucket):
            decision = await primitive.acquire(
                count,
                redis_client=redis_client,
                pg_pool=pg_pool,
                clock=clock,
                settings=settings,
            )
        else:
            decision = await primitive.acquire(
                redis_client=redis_client,
                pg_pool=pg_pool,
                clock=clock,
                settings=settings,
            )
        yield decision

    def _validate_keyed_key(
        self,
        key: object,
        ref_repr: str,
        *,
        empty_key_msg: str = "an empty or non-string key",
    ) -> str:
        """Validate a ``key_fn`` return value and return it as a ``str``.

        Raises ``ValueError`` if *key* is not a non-empty ``str``, exceeds
        ``_MAX_KEYED_KEY_LEN`` characters, or contains characters outside
        ``_KEYED_KEY_RE``.  *ref_repr* is included in error messages to
        identify which ref type produced the invalid key.  *empty_key_msg*
        controls the wording of the empty/non-string error (the two
        call-sites use slightly different phrasing).

        The error deliberately does not embed the payload (or its
        ``model_dump()``): this ``ValueError`` propagates into the
        persisted ``error_message`` (job row / web admin) via generic
        exception handling, and payload values are attacker-controlled ,
        the same sanitization contract ``PayloadValidationError`` follows
        in :mod:`taskq._validation`.

        ``isinstance`` (not an exact-type check) accepts ``str``
        subclasses, a ``class Tenant(str, Enum)`` member or a domain
        wrapper deriving from ``str`` is a natural ``key_fn`` return value
        and behaves identically to a plain ``str`` for namespacing, Redis
        keys, and dict lookups.
        """
        if not isinstance(key, str) or not key:
            raise ValueError(f"{ref_repr}.key_fn returned {empty_key_msg}")
        if len(key) > _MAX_KEYED_KEY_LEN:
            raise ValueError(
                f"{ref_repr}.key_fn returned "
                f"a key of length {len(key)} which exceeds the maximum of "
                f"{_MAX_KEYED_KEY_LEN} characters"
            )
        if not _KEYED_KEY_RE.match(key):
            raise ValueError(
                f"{ref_repr}.key_fn returned "
                f"key {key!r} which contains characters outside the allowed set "
                f"[A-Za-z0-9_\\-:.]"
            )
        # Normalize to a base ``str``: ``f"{base_name}:{key}"`` at the
        # call sites would render a str-Enum member via ``Enum.__format__``
        # (``'Tenant.acme'``) instead of its value (``'acme'``), and the
        # registry should key on the canonical plain-string form. A full
        # slice returns a base ``str`` with identical content.
        return key[:]

    def _derive_keyed_key(
        self,
        ref: KeyedRateLimitRef | KeyedReservationRef,
        payload: dict[str, object] | BaseModel,
        *,
        empty_key_msg: str = "an empty or non-string key",
    ) -> str:
        """Resolve key_fn arg, call key_fn, and validate the returned key."""
        key_fn_arg = self._resolve_key_fn_arg(ref, payload)
        return self._key_for_model(ref, key_fn_arg, empty_key_msg=empty_key_msg)

    def _key_for_model(
        self,
        ref: KeyedRateLimitRef | KeyedReservationRef,
        model: BaseModel,
        *,
        empty_key_msg: str = "an empty or non-string key",
    ) -> str:
        """Derive and validate the key from an already-validated model.

        The split from :meth:`_derive_keyed_key` exists so the rate-limit
        charge resolution can validate the payload ONCE and use the same
        model for both ``key_fn`` and ``cost_fn``.
        """
        return self._validate_keyed_key(
            ref.key_fn(model),
            f"{type(ref).__name__}(base_name={ref.base_name!r})",
            empty_key_msg=empty_key_msg,
        )

    def _resolve_key_fn_arg(
        self,
        ref: KeyedRateLimitRef | KeyedReservationRef,
        payload: dict[str, object] | BaseModel,
    ) -> BaseModel:
        """Convert payload to a validated BaseModel for key_fn.

         Three cases:
         - Same type (isinstance check): zero-cost pass-through
         - Different BaseModel type: re-validate via
           ``ref.payload_type.model_validate(payload.model_dump(by_alias=True))``
         - Raw dict: validate via ``ref.payload_type.model_validate(dict)``

         Why the different-type case is a dump→validate round-trip rather
         than a cheap copy: this is type CONVERSION, not duplication ,
         ``model_copy`` cannot change the model type, so one full validation
         against ``ref.payload_type`` is essential here (pinned by
         ``test_resolve_keyed_ref_wrong_model_type_raises_validation_error``).
         ``by_alias=True`` keeps the dumped keys matching what the source
         model publishes; ``from_attributes`` would read attribute names
         instead and silently diverge for alias-carrying payload models.
         The common per-acquire case pays none of this cost: the worker
         hands ``acquire_for_actor`` an already-validated model of the
         actor's payload type, and when that matches ``ref.payload_type``
         the isinstance guard above passes the object through by identity ,
         no dump, no validate. No per-call ``TypeAdapter`` is constructed on
         any path: ``BaseModel.model_validate`` reuses the core validator
         cached on the model class.

         A ValidationError from conversion is re-raised as
         :class:`~taskq.exceptions.PayloadValidationError` (non-retryable)
        , it is a payload error, not a limiter fault.
        """
        if isinstance(payload, ref.payload_type):
            return payload
        try:
            if isinstance(payload, BaseModel):
                return ref.payload_type.model_validate(payload.model_dump(by_alias=True))
            return ref.payload_type.model_validate(payload)
        except ValidationError as exc:
            errs: list[dict[str, object]] = exc.errors(include_url=False, include_input=False)  # type: ignore[assignment]  # Why: pydantic v2 ErrorDetails is a TypedDict (subtype of dict[str, Any]); assignment to list[dict[str,object]] is safe at runtime but pyright cannot prove covariance
            raise PayloadValidationError(
                f"Payload validation failed for {type(ref).__name__}(base_name={ref.base_name!r}): "
                f"payload_type={ref.payload_type.__name__}, received={type(payload).__name__}. {exc.title}",
                # No job row exists on this path, the version in scope is
                # the one ``ref.payload_type`` is being validated against,
                # i.e. the schema version the system writes today.
                payload_schema_ver=str(CURRENT_PAYLOAD_SCHEMA_VER),
                validation_errors=errs,
            ) from exc

    async def materialize_keyed_rate_limits(
        self,
        names: Sequence[str],
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None" = None,
        acquire_timeout: float | None = None,
    ) -> list[str]:
        """Materialize the workflow rows' fork-stamped keyed rate-limit
        names (``"base:key"``) against the declared refs, registering
        each concrete bucket on first sight — the same lazy
        registration, recency tracking, entry cap and opportunistic
        eviction the payload-derived path
        (:meth:`_resolve_rate_limit_name`) runs. Returns the names that
        resolve to no declared ref (or carry a malformed key) — the
        caller's unknown-bucket arm owns them.

        *acquire_timeout* bounds each best-effort metadata checkout, defaulting
        to ``settings.dispatcher_command_timeout`` when settings are supplied.
        """
        unresolved: list[str] = []
        for name in names:
            if self.has_rate_limit(name):
                continue
            match = self._match_keyed_ref(self._keyed_rate_limit_refs, name)
            if match is None:
                unresolved.append(name)
                continue
            rl_ref, key = match
            if not isinstance(rl_ref, KeyedRateLimitRef):
                unresolved.append(name)
                continue
            await self._materialize_keyed_rate_limit(
                rl_ref, key, settings=settings, pg_pool=pg_pool, acquire_timeout=acquire_timeout
            )
        return unresolved

    async def materialize_keyed_reservations(
        self,
        names: Sequence[str],
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None" = None,
        acquire_timeout: float | None = None,
    ) -> list[str]:
        """The reservation twin of :meth:`materialize_keyed_rate_limits`:
        the concrete reservation materializes with its ``ensure_slots``
        pass (the acquire precondition: a freshly registered
        reservation without slot rows denies every acquire forever)."""
        timeout = (
            resolve_pool_checkout_timeout(settings) if acquire_timeout is None else acquire_timeout
        )
        unresolved: list[str] = []
        for name in names:
            if self.has_reservation(name):
                continue
            match = self._match_keyed_ref(self._keyed_reservation_refs, name)
            if match is None:
                unresolved.append(name)
                continue
            res_ref, key = match
            if not isinstance(res_ref, KeyedReservationRef):
                unresolved.append(name)
                continue
            await self._materialize_keyed_reservation(
                res_ref, key, settings=settings, pg_pool=pg_pool, acquire_timeout=timeout
            )
        return unresolved

    async def _resolve_reservation_name(
        self,
        ref: "str | KeyedReservationRef | QueuePartitionReservationRef",
        payload: dict[str, object] | BaseModel | None,
        *,
        pg_pool: "asyncpg.Pool | None",
        settings: "WorkerSettings | None",
        acquire_timeout: float | None = None,
    ) -> str | None:
        """Return the concrete registry name for *ref*.

        A plain ``str`` is returned as-is (must already be registered via
        :meth:`register`). A :class:`QueuePartitionReservationRef` resolves to
        the queue partition's bucket through
        :meth:`_materialize_partition_reservation`, or to ``None`` when the
        queue's budget was retired while the composition was being built. A
        :class:`KeyedReservationRef` derives
        ``f"{ref.base_name}:{key}"`` by calling ``ref.key_fn(validated_model)``
        and lazily registers a matching :class:`ConcurrencyReservation` on
        first use, subsequent calls for the same key reuse it. Two reuse
        cases are distinguished:

        - **Keyed-materialized entry** (tracked in
          ``_keyed_reservation_last_used``): recency is refreshed, and the
          existing entry's ``slots``/``lease`` are checked against the
          ref's, a mismatch means two refs collided on the same concrete
          name with different configs (one ref's ``base_name`` is a prefix
          of the other's concrete name, since ``:`` is an allowed key
          character), which raises ``ValueError`` rather than silently
          over- or under-admitting relative to one ref's declared config.
          The guard covers live tracked entries only: if the colliding
          entry was idle-evicted in between, the second ref re-materializes
          its own config without error, eviction resets the guard.
        - **Statically pre-registered entry** (not tracked): reused as-is,
          and deliberately not stamped into ``_keyed_reservation_last_used``
          so the idle-eviction sweep can never evict a user's static entry.

        The ``key_fn`` return value is validated: it must be non-empty, at
        most ``_MAX_KEYED_KEY_LEN`` characters, and match
        ``_KEYED_KEY_RE`` (alphanumeric plus ``_ - : .``), this
        prevents control characters in PG text columns and bounds storage
        growth from attacker-controlled keys. When ``settings`` is provided
        and the number of tracked keyed reservations reaches
        ``settings.max_keyed_reservations``, a new key raises
        :class:`~taskq.exceptions.ReservationUnavailable`.

        Capacity is normally reclaimed by each worker's own 30-second
        sweep (``evict_idle_keyed_reservations``, per-worker, not
        leader-gated).  However, an acquisition that
        would otherwise be denied purely because idle entries haven't been
        swept yet gets one *opportunistic* eviction attempt first, so
        hitting the cap is never purely an artefact of sweep timing, only a
        genuine sustained-high-cardinality condition.  Only if the cap is
        still exceeded after the opportunistic eviction does the method
        raise :class:`~taskq.exceptions.ReservationUnavailable`.  The
        opportunistic scan is amortized to at most one per
        ``_OPPORTUNISTIC_EVICT_MIN_INTERVAL`` so sustained cap-hit denials
        stay O(1) on this hot path (see
        :meth:`_opportunistic_evict_reservations`).

        The reservation is built with ``schema=settings.schema_name`` (not
        the ``ConcurrencyReservation`` default) so it targets the same
        schema as every other primitive on this worker. Static reservations
        get their backing ``reservation_slots`` rows pre-allocated once at
        worker startup (see ``ensure_slots`` in worker/_bootstrap.py); a
        freshly-registered keyed reservation has no such startup hook, so
        :meth:`~ConcurrencyReservation.ensure_slots` is called here,
        immediately after registration, before the name is ever handed to
        ``acquire()``, otherwise every acquisition would fail with
        ``ReservationUnavailable`` against an empty slot table. The
        ``_keyed_reservation_last_used`` entry is stamped *before* the
        ``ensure_slots`` await so that a concurrent
        :meth:`evict_idle_keyed_reservations` cannot evict the in-flight
        key; after the await, the reservation is re-registered if eviction
        did remove it (belt-and-suspenders for very aggressive eviction
        windows).
        """
        if isinstance(ref, str):
            return ref

        if isinstance(ref, QueuePartitionReservationRef):
            # No payload: a partition ref carries the normalized fairness key the
            # claimed row already had, which is what lets the workflow gate
            # admit a partition-only capped queue without one.
            return await self._materialize_partition_reservation(
                ref, settings=settings, pg_pool=pg_pool, acquire_timeout=acquire_timeout
            )

        if payload is None:
            raise ValueError(
                f"reservation {ref.base_name!r} is a KeyedReservationRef but no "
                "payload was provided to derive its key from"
            )
        key = self._derive_keyed_key(ref, payload, empty_key_msg="an empty key or non-string value")
        return await self._materialize_keyed_reservation(
            ref, key, settings=settings, pg_pool=pg_pool, acquire_timeout=acquire_timeout
        )

    async def _materialize_keyed_reservation(
        self,
        ref: KeyedReservationRef,
        key: str,
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None",
        acquire_timeout: float | None = None,
    ) -> str:
        """The concrete reservation's materialization arms — the
        payload-derived path's and the fork-stamped concrete-name path's
        shared core: the entry cap with the opportunistic eviction, the
        lazy registration with its ``ensure_slots`` pass and unwind, the
        collision guard and the recency refresh on reuse. ``key``
        arrives already validated."""
        concrete_name = f"{ref.base_name}:{key}"
        # The cap bounds keyed-materialized growth. It must not fire when
        # the concrete name already exists, neither for a tracked keyed
        # entry (recency refresh grows nothing) nor for a statically
        # pre-registered entry (reused as-is, never tracked, grows nothing).
        if (
            concrete_name not in self._reservations
            and concrete_name not in self._keyed_reservation_last_used
            and settings is not None
            and len(self._keyed_reservation_last_used) >= settings.max_keyed_reservations
        ):
            self._opportunistic_evict_reservations(settings)
            if len(self._keyed_reservation_last_used) >= settings.max_keyed_reservations:
                logger.warning(
                    "registry-keyed-reservation-limit-exceeded",
                    base_name=ref.base_name,
                    current_count=len(self._keyed_reservation_last_used),
                    limit=settings.max_keyed_reservations,
                )
                raise ReservationUnavailable(
                    bucket_name=ref.base_name,
                    retry_after=DEFAULT_RESERVATION_BACKOFF,
                    source="reservation",
                    reason="key_capacity",
                )
        if concrete_name not in self._reservations:
            # A PG-backed materialization needs the schema the slot rows
            # live in, and settings is its only source. Falling back to the
            # ConcurrencyReservation default ("taskq") here, as this path
            # once did, silently targets a schema the caller never
            # configured: slot rows land in whatever "taskq".reservation_
            # slots exists in that database. The in-memory path (no pool)
            # stays settings-free: its slot table is process-local and the
            # schema is never read.
            if settings is None and pg_pool is not None:
                raise RuntimeError(
                    "KeyedReservationRef materialization against Postgres requires "
                    "settings (the schema source for reservation_slots): pass the "
                    "worker's TaskQSettings to acquire_for_actor(settings=...)"
                )
            schema = settings.schema_name if settings is not None else "taskq"
            new_reservation = ConcurrencyReservation(
                name=concrete_name,
                slots=ref.slots,
                lease=ref.lease,
                schema=schema,
                # The fleet-reclaimable mark: a keyed-materialised
                # bucket's rows carry their own staleness (keyed +
                # last_used_at, stamped by the reservation's own
                # acquire/release/ensure statements), so the maintenance
                # leader can reclaim them after this process dies, the
                # in-process bookkeeping below cannot survive that.
                keyed=True,
            )
            self.register(new_reservation)
            # A fresh registration is a fresh lifecycle: any heal-window
            # stamp (probe gate or failure-log gate) from the previous
            # incarnation of this concrete name (evicted, then
            # re-materialised) must not survive.
            self._keyed_reservation_heal_attempted.pop(concrete_name, None)
            self._keyed_reservation_heal_failure_logged.pop(concrete_name, None)
            # Stamp before the ensure_slots await so that a concurrent
            # evict_idle_keyed_reservations cannot evict the in-flight
            # key; re-stamp after the await in case an aggressive eviction
            # removed both entries anyway (belt-and-suspenders).
            self._keyed_reservation_last_used[concrete_name] = monotonic()
            if pg_pool is not None:
                try:
                    await new_reservation.ensure_slots(pg_pool, timeout=acquire_timeout)
                except Exception:
                    # Unwind the materialization: leaving the entry
                    # registered would poison this key permanently, the
                    # reuse branch below would skip ensure_slots forever,
                    # acquire() would find no slot rows and keep denying,
                    # and each attempt would re-stamp recency so the entry
                    # is never idle-evicted either. ensure_slots is
                    # idempotent (ON CONFLICT DO NOTHING), so the next
                    # attempt re-materializes and retries.
                    self._reservations.pop(concrete_name, None)
                    self._keyed_reservation_last_used.pop(concrete_name, None)
                    raise
                if concrete_name not in self._reservations:
                    self.register(new_reservation)
                self._keyed_reservation_last_used[concrete_name] = monotonic()
        elif concrete_name in self._keyed_reservation_last_used:
            # Keyed-materialized entry reused for the same concrete name:
            # refresh recency, and guard against a concrete-name collision
            # between two refs with different configs (one ref's base_name
            # can be a prefix of another's concrete name since ':' is an
            # allowed key character). Silently reusing the existing entry
            # would over- or under-admit relative to the colliding ref's
            # declared config, fail loudly instead.
            existing = self._reservations[concrete_name]
            if existing.slots != ref.slots or existing.lease != ref.lease:
                raise ValueError(
                    f"KeyedReservationRef(base_name={ref.base_name!r}) resolved to "
                    f"{concrete_name!r}, which is already materialized with a different "
                    f"config (existing slots={existing.slots}, lease={existing.lease}; "
                    f"ref declares slots={ref.slots}, lease={ref.lease}), concrete-name "
                    f"collision between keyed refs; choose distinct base_names "
                    f"(':' in keys can make one ref's base_name a prefix of another's "
                    f"concrete name)"
                )
            self._keyed_reservation_last_used[concrete_name] = monotonic()
        # else: the concrete name was statically pre-registered (not keyed-
        # materialized), reuse it as-is and never stamp the tracking dict,
        # so the sweep can never evict a user's static entry.
        return concrete_name

    async def _materialize_partition_reservation(
        self,
        ref: QueuePartitionReservationRef,
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None",
        acquire_timeout: float | None = None,
    ) -> str | None:
        """Resolve one queue partition's admission bucket, reconciling it first.

        Returns the bucket name to acquire, or ``None`` when the queue's budget
        was retired under the acquire (the job proceeds without a partition
        term, exactly as it does when a queue-wide cap is cleared between
        dispatch's snapshot and this call).

        Four cases, cheapest first:

        - **Steady state**: the bucket is registered at the budget this worker
          last read, one dict lookup and a recency stamp. Deliberately no
          statement and no ``FOR SHARE`` lock, so a hot tenant's steady-state
          admission costs no database work here.
        - **First materialization or a changed budget**: the bucket is
          registered at the new budget and reconciled through
          ``sync_slots_with_conn``, one statement. That statement's authority
          CTE answers whether the stored ``queues.max_concurrent_per_key``
          still agrees with the budget this worker read; disagreeing means an
          operator wrote after this worker's last refresh, and the reconcile
          is REFUSED (``SyncResult.stale_buckets``) instead of writing capacity
          from a stale snapshot.
        - **Refused reconcile**: the budget is re-read from the database, the
          bucket is re-registered at the value it now holds, and the reconcile
          is retried once. A re-read that finds no budget retires the bucket:
          a zero-slot drain, fenced so a replacement budget cannot lose its
          rows, then the entry is dropped and the job proceeds uncapped on
          that queue.
        - **Refused twice**: a genuinely churning cap. The denial is priced as
          ordinary backoff rather than admitting past the budget the store
          refused, so the job re-pends and the next claim re-resolves against
          whatever the operator settled on.

        A budget the operator changes reaches this worker on its next
        queue-config refresh wake (``queue_control_notify`` plus the bounded
        fallback poll, see ``worker.queue_caps``); between the write and that
        wake every acquisition enforces the budget this worker last read. The
        window is bounded by the notification, not by this method, which is why
        the operator's cap edit owes the slot table no write.

        Exactly one connection is checked out for the whole pass, with two
        bounded reconcile attempts and a fenced retirement arm. A reconcile
        publishes its registration only after the fenced write succeeds, so a concurrent
        admission can never reuse an unverified slot count.
        """
        name = queue_partition_bucket_name(ref.queue, ref.normalized_fairness_key)
        existing = self._reservations.get(name)
        if (
            existing is not None
            and existing.slots == ref.slots
            and existing.lease == ref.lease
            and (settings is None or existing.schema == settings.schema_name)
        ):
            self._partition_reservation_last_used[name] = monotonic()
            return name
        async with self._partition_reconcile_lock(name):
            # Another task may have materialized the bucket while this one waited.
            existing = self._reservations.get(name)
            if (
                existing is not None
                and existing.slots == ref.slots
                and existing.lease == ref.lease
                and (settings is None or existing.schema == settings.schema_name)
            ):
                self._partition_reservation_last_used[name] = monotonic()
                return name
            is_new = (
                name not in self._reservations and name not in self._partition_reservation_last_used
            )
            if (
                settings is not None
                and is_new
                and len(self._partition_reservation_last_used)
                >= settings.max_partition_reservations
            ):
                self._opportunistic_evict_partitions(settings)
                if (
                    len(self._partition_reservation_last_used)
                    >= settings.max_partition_reservations
                ):
                    # A guardrail denial, not a capacity one: no currently idle
                    # entry can be reclaimed to admit a NEW partition immediately.
                    logger.warning(
                        "registry-partition-reservation-limit-exceeded",
                        queue=ref.queue,
                        partition_digest=queue_partition_digest(name),
                        current_count=len(self._partition_reservation_last_used),
                        limit=settings.max_partition_reservations,
                    )
                    raise ReservationUnavailable(
                        bucket_name=name,
                        retry_after=DEFAULT_RESERVATION_BACKOFF,
                        source="reservation",
                        reason="key_capacity",
                    )
            if pg_pool is None or settings is None:
                # reservation_slots is the authority and the schema is the only way
                # to address it. Admitting without the budget would be the
                # silent-over-admission this whole path exists to prevent.
                raise RuntimeError(
                    "queue partition admission requires the worker's Postgres pool and "
                    "settings (reservation_slots is the budget's authority): pass "
                    "acquire_for_actor(pg_pool=..., settings=...)"
                )
            if is_new:
                # No await precedes this stamp, so the cap check and reservation
                # of its in-flight cardinality slot are atomic on the event loop.
                self._partition_reservation_last_used[name] = monotonic()
            schema = settings.schema_name
            try:
                async with pg_pool.acquire(timeout=acquire_timeout) as conn:
                    verdict = await self._reconcile_partition_bucket(
                        conn,
                        name=name,
                        queue=ref.queue,
                        slots=ref.slots,
                        lease=ref.lease,
                        schema=schema,
                    )
            except BaseException:
                if is_new and name not in self._reservations:
                    self._partition_reservation_last_used.pop(name, None)
                raise
        if verdict is _PartitionReconcile.RECONCILED:
            return name
        if verdict is _PartitionReconcile.RETIRED:
            return None
        # The cap churned faster than this acquire could re-resolve. Deny rather
        # than admit past the budget the store refused; the next claim resolves
        # against whatever the operator settled on.
        raise ReservationUnavailable(
            bucket_name=name,
            retry_after=DEFAULT_RESERVATION_BACKOFF,
            source="reservation",
        )

    def _partition_reconcile_lock(self, name: str) -> asyncio.Lock:
        """The bounded stripe serializing materialization of one partition."""
        return self._partition_reconcile_locks[hash(name) % _PARTITION_RECONCILE_LOCK_STRIPES]

    async def _reconcile_partition_bucket(
        self,
        conn: "asyncpg.Connection | ConnLike",
        *,
        name: str,
        queue: str,
        slots: int,
        lease: timedelta,
        schema: str,
    ) -> "_PartitionReconcile":
        """Reconcile *name* at *slots*, publishing its registration on success.

        One connection and at most two reconcile attempts, each re-reading
        stale authority before retrying or retiring. The caller holds the
        bucket's bounded lock stripe. The previous registration stays in place
        until an authorized sync succeeds,
        so failure cannot expose an unverified budget or roll back another
        reconcile's newer registration. Shared by first materialization and the
        empty-bucket heal.
        """
        prior = self._reservations.get(name)
        try:
            for _attempt in range(2):
                candidate = ConcurrencyReservation(
                    name=name, slots=slots, lease=lease, schema=schema, keyed=True
                )
                # Keep an in-flight bucket fresh for the idle sweep without
                # making its unverified candidate visible to admission.
                self._partition_reservation_last_used[name] = monotonic()
                result = await sync_slots_with_conn(
                    conn,
                    [SlotSyncTarget(name=name, slots=slots, keyed=True)],
                    schema=schema,
                )
                if name not in result.stale_buckets:
                    self._install_partition_reservation(candidate)
                    record_partition_reconciliation(
                        queue, _partition_reconcile_outcome(prior, slots)
                    )
                    if prior is not None and prior.slots != slots:
                        # Per bucket, so a cap edit on a queue with thousands
                        # of tracked tenants writes one line per tenant on
                        # this worker. The aggregate is the reconciliation
                        # counter; this trace is the debug level's.
                        logger.debug(
                            "queue-partition-budget-applied",
                            queue=queue,
                            partition_digest=queue_partition_digest(name),
                            slots=slots,
                            prior_slots=prior.slots,
                        )
                    return _PartitionReconcile.RECONCILED
                current = await read_queue_partition_cap(conn, queue, schema=schema)
                record_partition_reconciliation(queue, "rejected")
                if current is None:
                    # The budget is gone (cleared, strict-FIFO, or the queues row
                    # deleted). Drain only if it is still absent at the atomic
                    # write: a replacement budget may have appeared since the
                    # read, and its rows are not this retirement's to remove.
                    drained = await sync_slots_with_conn(
                        conn,
                        [SlotSyncTarget.drained(name, require_absent_partition_budget=True)],
                        schema=schema,
                    )
                    if name not in drained.stale_buckets:
                        record_partition_reconciliation(queue, "retired")
                        logger.info(
                            "queue-partition-budget-retired",
                            queue=queue,
                            partition_digest=queue_partition_digest(name),
                            prior_slots=slots,
                        )
                        self._retire_partition_reservation(name)
                        return _PartitionReconcile.RETIRED
                    current = await read_queue_partition_cap(conn, queue, schema=schema)
                    if current is None:
                        # The budget changed again around the refused drain.
                        # Retry rather than retiring without draining the rows.
                        continue
                logger.info(
                    "queue-partition-budget-changed",
                    queue=queue,
                    partition_digest=queue_partition_digest(name),
                    stale_slots=slots,
                    slots=current,
                )
                slots = current
            if prior is None:
                self._partition_reservation_last_used.pop(name, None)
            return _PartitionReconcile.REJECTED
        except BaseException:
            if prior is None:
                self._partition_reservation_last_used.pop(name, None)
            raise

    def _install_partition_reservation(self, reservation: ConcurrencyReservation) -> None:
        """Install an authorized *reservation* and refresh its recency stamp."""
        self._reservations[reservation.name] = reservation
        self._partition_reservation_last_used[reservation.name] = monotonic()

    def _retire_partition_reservation(self, name: str) -> None:
        """Drop a partition bucket whose queue no longer carries a budget.

        A waiter parked on the bucket's release event is woken: the event it is
        waiting for is capacity that no longer exists. A later re-capped queue
        re-materializes the same bucket name on its next claim.
        """
        self._notify_bucket_release(name)
        self._reservations.pop(name, None)
        self._partition_reservation_last_used.pop(name, None)
        self._reservation_release_events.pop(name, None)
        self._keyed_reservation_heal_attempted.pop(name, None)
        self._keyed_reservation_heal_failure_logged.pop(name, None)

    async def _resolve_rate_limit_charge(
        self,
        ref: "str | KeyedRateLimitRef",
        payload: dict[str, object] | BaseModel | None,
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None" = None,
        acquire_timeout: float | None = None,
    ) -> tuple[str, float]:
        """Resolve *ref* to its concrete registry name and per-job token cost.

        Mirrors :meth:`_resolve_reservation_name` for rate limits. A plain
        ``str`` is returned as-is with the fixed cost ``1.0`` (the bucket
        must already be registered via :meth:`register`). A
        :class:`KeyedRateLimitRef` derives
        ``f"{ref.base_name}:{key}"`` by calling ``ref.key_fn(validated_model)``
        and lazily registers a matching :class:`TokenBucket` on first use ,
        subsequent calls for the same key reuse it. As in
        :meth:`_resolve_reservation_name`, two reuse cases are
        distinguished: a keyed-materialized (tracked) entry has its
        recency refreshed and its config checked against the ref's, a
        ``capacity``/``refill_per_second``/``backend`` mismatch means a
        concrete-name collision between refs and raises ``ValueError``;
        a statically pre-registered (untracked) entry is reused as-is and
        never stamped, so the idle-eviction sweep can never evict a user's
        static entry.

        The per-job cost comes from the same validated model ``key_fn`` sees:
        :meth:`~taskq.ratelimit.refs.KeyedRateLimitRef.cost_for` returns
        ``1.0`` when no ``cost_fn`` is declared, otherwise the validated
        ``cost_fn`` result. Evaluating it here (before materialization)
        means an invalid cost fails without registering a bucket.

        The ``key_fn`` return value is validated with the same rules as
        keyed reservations: it must be a ``str``, non-empty, at most
        ``_MAX_KEYED_KEY_LEN`` characters, and match
        ``_KEYED_KEY_RE`` (alphanumeric plus ``_ - : .``). A
        ``key_fn`` that returns ``None`` or any non-``str`` value is treated
        as an invalid key and raises ``ValueError``, a broken ``key_fn``
        can never silently resolve to a shared/global bucket. When
        ``settings`` is provided and the number of tracked keyed rate
        limits reaches ``settings.max_keyed_rate_limits``, a new key
        raises :class:`~taskq.exceptions.ReservationUnavailable`.

        Capacity is normally reclaimed by each worker's own 30-second
        sweep (``evict_idle_keyed_rate_limits``, per-worker, not
        leader-gated).  However, an acquisition that
        would otherwise be denied purely because idle entries haven't been
        swept yet gets one *opportunistic* eviction attempt first, so
        hitting the cap is never purely an artefact of sweep timing, only a
        genuine sustained-high-cardinality condition.  Only if the cap is
        still exceeded after the opportunistic eviction does the method
        raise :class:`~taskq.exceptions.ReservationUnavailable`.  The
        opportunistic scan is amortized to at most one per
        ``_OPPORTUNISTIC_EVICT_MIN_INTERVAL`` so sustained cap-hit denials
        stay O(1) on this hot path (see
        :meth:`_opportunistic_evict_rate_limits`).

        Unlike reservations there is no PG slot pre-allocation step, a
        :class:`TokenBucket` is immediately usable after ``register()``
        (there is no ``ensure_slots`` equivalent). When the
        underlying ``TokenBucket`` uses the Redis backend, per-key Redis
        memory is already self-bounding via the Lua script's ``EXPIRE`` TTL
        on the bucket's hash; :meth:`evict_idle_keyed_rate_limits` only
        bounds this Python-process-local registry dict, not Redis itself.
        These are two independent growth bounds.

        On materialization with a ``pg_pool`` available, the new bucket is
        also published to the ``rate_limit_buckets`` table (best-effort,
        idempotent) so the admin UI can surface keyed buckets discovered
        after worker startup, see the inline note at the publish site.
        """
        if isinstance(ref, str):
            return ref, 1.0

        if payload is None:
            raise ValueError(
                f"rate limit {ref.base_name!r} is a KeyedRateLimitRef but no "
                "payload was provided to derive its key from"
            )
        model = self._resolve_key_fn_arg(ref, payload)
        cost = ref.cost_for(model)
        key = self._key_for_model(ref, model)
        name = await self._materialize_keyed_rate_limit(
            ref, key, settings=settings, pg_pool=pg_pool, acquire_timeout=acquire_timeout
        )
        return name, cost

    async def _resolve_rate_limit_name(
        self,
        ref: "str | KeyedRateLimitRef",
        payload: dict[str, object] | BaseModel | None,
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None" = None,
        acquire_timeout: float | None = None,
    ) -> str:
        """The concrete registry name for *ref*.

        Thin wrapper over :meth:`_resolve_rate_limit_charge` for callers
        that need only the name; the admission path uses the charge form so
        the per-job cost is evaluated once against the validated payload.
        """
        name, _cost = await self._resolve_rate_limit_charge(
            ref, payload, settings=settings, pg_pool=pg_pool, acquire_timeout=acquire_timeout
        )
        return name

    async def _materialize_keyed_rate_limit(
        self,
        ref: KeyedRateLimitRef,
        key: str,
        *,
        settings: "WorkerSettings | None",
        pg_pool: "asyncpg.Pool | None" = None,
        acquire_timeout: float | None = None,
    ) -> str:
        """The concrete token bucket's materialization arms — the
        payload-derived path's and the fork-stamped concrete-name path's
        shared core: the entry cap with the opportunistic eviction, the
        lazy registration with its PG publish, the collision guard and
        the recency refresh on reuse. ``key`` arrives already
        validated."""
        concrete_name = f"{ref.base_name}:{key}"
        timeout = (
            resolve_pool_checkout_timeout(settings) if acquire_timeout is None else acquire_timeout
        )
        # The cap bounds keyed-materialized growth. It must not fire when
        # the concrete name already exists, neither for a tracked keyed
        # entry (recency refresh grows nothing) nor for a statically
        # pre-registered entry (reused as-is, never tracked, grows nothing).
        if (
            concrete_name not in self._rate_limits
            and concrete_name not in self._keyed_rate_limit_last_used
            and settings is not None
            and len(self._keyed_rate_limit_last_used) >= settings.max_keyed_rate_limits
        ):
            self._opportunistic_evict_rate_limits(settings)
            if len(self._keyed_rate_limit_last_used) >= settings.max_keyed_rate_limits:
                logger.warning(
                    "registry-keyed-rate-limit-limit-exceeded",
                    base_name=ref.base_name,
                    current_count=len(self._keyed_rate_limit_last_used),
                    limit=settings.max_keyed_rate_limits,
                )
                raise ReservationUnavailable(
                    bucket_name=ref.base_name,
                    retry_after=DEFAULT_RESERVATION_BACKOFF,
                    source="rate_limit",
                    reason="key_capacity",
                )
        if concrete_name not in self._rate_limits:
            schema = settings.schema_name if settings is not None else "taskq"
            new_bucket = TokenBucket(
                name=concrete_name,
                capacity=ref.capacity,
                refill_per_second=ref.refill_per_second,
                backend=ref.backend,
                # The fleet-reclaimable mark, restricted to PG-state
                # backed buckets: only their acquire path touches the
                # rate_limit_buckets row, so only there is the row's
                # last_used_at a truthful liveness signal. A
                # redis-backend keyed bucket's PG row (admin metadata +
                # outage-fallback state) must never be swept, its
                # stamp cannot speak for Redis-side use.
                keyed=ref.backend == "postgres",
            )
            self.register(new_bucket)
            self._keyed_rate_limit_last_used[concrete_name] = monotonic()
            # Publish the freshly-materialized bucket to PG (best-effort)
            # so the admin UI's rate-limits page surfaces it in any
            # topology: statically registered buckets are published at
            # worker startup by sync_rate_limit_buckets, but a keyed bucket
            # materialized long after startup would otherwise be invisible
            # to a standalone admin process, whose registry singleton
            # never dispatches jobs, making an active per-tenant throttle
            # look like "no limiter configured". Unlike ensure_slots for
            # keyed reservations (a correctness precondition for acquire),
            # this row is observability metadata, so a publish failure
            # must not fail the acquisition, warn and continue.
            if pg_pool is not None:
                try:
                    await _upsert_rate_limit_bucket_row(
                        pg_pool,
                        schema,
                        concrete_name,
                        "token_bucket",
                        keyed=new_bucket.keyed,
                        acquire_timeout=timeout,
                    )
                except Exception:
                    logger.warning(
                        "keyed-rate-limit-bucket-publish-failed",
                        bucket_name=concrete_name,
                        exc_info=True,
                    )
                # The reclaim capture rides the resolution, not the
                # publish's outcome. A row can exist without a successful
                # publish: the acquire path preseeds one for
                # backend="postgres" (and for the redis backend's PG
                # fallback) whatever the publish did, so keying the
                # capture on publish success orphans that row, its idle
                # eviction records nothing (the pending-reclaim set is the
                # only code path that can name it) and steady state is one
                # row per key whose first publish failed, unbounded in the
                # caller-controlled key space. A captured name with no row
                # drains as a one-statement no-op DELETE; an uncaptured
                # row is permanent.
                self._keyed_rate_limit_row_schemas[concrete_name] = schema
        elif concrete_name in self._keyed_rate_limit_last_used:
            # Keyed-materialized entry reused for the same concrete name:
            # refresh recency, and guard against a concrete-name collision
            # between two refs with different configs (see the reservation
            # twin in _resolve_reservation_name for the full rationale).
            existing = self._rate_limits[concrete_name]
            if (
                not isinstance(existing, TokenBucket)
                or existing.capacity != ref.capacity
                or existing.refill_per_second != ref.refill_per_second
                or existing.backend != ref.backend
            ):
                existing_config = (
                    f"capacity={existing.capacity}, refill_per_second="
                    f"{existing.refill_per_second}, backend={existing.backend}"
                    if isinstance(existing, TokenBucket)
                    else f"SlidingWindow(limit={existing.limit}, window={existing.window})"
                )
                raise ValueError(
                    f"KeyedRateLimitRef(base_name={ref.base_name!r}) resolved to "
                    f"{concrete_name!r}, which is already materialized with a different "
                    f"config (existing {existing_config}; ref declares "
                    f"capacity={ref.capacity}, refill_per_second={ref.refill_per_second}, "
                    f"backend={ref.backend}), concrete-name collision between keyed "
                    f"refs; choose distinct base_names "
                    f"(':' in keys can make one ref's base_name a prefix of another's "
                    f"concrete name)"
                )
            self._keyed_rate_limit_last_used[concrete_name] = monotonic()
            if pg_pool is not None and concrete_name not in self._keyed_rate_limit_row_schemas:
                # First pool-bearing touch of a bucket materialized without
                # a pool: the materialisation arm above never ran its
                # publish, so the admin-UI row is missing and the reclaim
                # capture is missing. Publish now (the same idempotent,
                # best-effort statement the materialisation arm uses) and
                # capture whatever the publish's outcome, the acquire
                # path can preseed the row regardless (see the capture
                # comment above). Self-limiting: once captured, this arm
                # is a dict membership check on the reuse hot path and
                # nothing else.
                schema = settings.schema_name if settings is not None else "taskq"
                try:
                    await _upsert_rate_limit_bucket_row(
                        pg_pool,
                        schema,
                        concrete_name,
                        "token_bucket",
                        keyed=existing.keyed,
                        acquire_timeout=timeout,
                    )
                except Exception:
                    logger.warning(
                        "keyed-rate-limit-bucket-publish-failed",
                        bucket_name=concrete_name,
                        exc_info=True,
                    )
                self._keyed_rate_limit_row_schemas[concrete_name] = schema
        # else: the concrete name was statically pre-registered (not keyed-
        # materialized), reuse it as-is and never stamp the tracking dict,
        # so the sweep can never evict a user's static entry.
        return concrete_name

    async def acquire_for_actor(
        self,
        rate_limits: Sequence["str | KeyedRateLimitRef | TokenBucket | SlidingWindow"],
        reservations: Sequence[
            "str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation"
        ],
        *,
        job_id: "UUID",
        worker_id: "UUID",
        payload: dict[str, object] | BaseModel | None = None,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
    ) -> list[AcquiredResource]:
        """and-composition: acquire reservations first, then rate limits.

        ``reservations`` entries may be plain names (resolved against
        statically pre-registered primitives), :class:`KeyedReservationRef`
        instances (resolved dynamically per job from ``payload``, see
        :meth:`_resolve_reservation_name`), internal
        :class:`QueuePartitionReservationRef` instances (resolved from the queue's
        live per-partition budget, no payload needed), or
        :class:`ConcurrencyReservation` instances (normalized to their
        ``.name`` up front, the instance must already be registered,
        e.g. by the worker bootstrap's actor-declaration collection
        pass; an unregistered instance raises ``KeyError`` exactly like
        an unknown name). One deliberate exception: a
        :data:`QUEUE_CONCURRENCY_PREFIX` or
        :data:`QUEUE_PARTITION_CONCURRENCY_PREFIX` name that is no longer
        registered is an internal budget cleared to unlimited between the
        caller's snapshot and this acquire, so it is
        skipped rather than raising — the job proceeds uncapped on that
        queue and every remaining reservation and rate limit is still
        acquired. ``register`` refuses user-declared names with either
        prefix, so only a live clear or retirement can produce this state.

        ``rate_limits`` entries may likewise be plain
        names, :class:`KeyedRateLimitRef` instances, or
        :class:`TokenBucket` / :class:`SlidingWindow` instances.
        ``payload`` is required if any entry is a ``KeyedReservationRef``
        or ``KeyedRateLimitRef``. It may be a ``dict`` (validated via
        ``ref.payload_type.model_validate``) or a ``BaseModel`` (used
        directly if it matches ``ref.payload_type``, otherwise re-validated
        via ``model_dump()`` → ``model_validate()``).

        A ``KeyedRateLimitRef`` may declare a ``cost_fn``, whose validated
        result is the number of tokens this job charges (``1.0`` otherwise).
        A cost greater than the resolved bucket's ``capacity`` can never be
        admitted, so it raises :class:`~taskq.exceptions.RateLimitCostExceededError`
        before any bucket state changes; an unusable ``cost_fn`` value raises
        :class:`~taskq.exceptions.RateLimitCostError`. Both are non-retryable
        at classification. ``SlidingWindow`` remains fixed-cost.

        Returns the list of ``AcquiredResource`` handles on full success.
        Raises ``ReservationUnavailable`` on any denial. Rollback runs
        internally before re-raising: every handle acquired so far is
        released in reverse order through
        :func:`_release_handles_bounded` (one attempt per handle, the
        attempts drawing on one shared
        :data:`_CANCELLATION_CLEANUP_TIMEOUT_SECS` envelope, each failure
        logged and counted). Cancellation takes the same rollback path:
        ``CancelledError`` is caught explicitly because it derives from
        ``BaseException``, and the controlling exception or cancellation is
        then re-raised unchanged. A cancellation that lands while unwinding
        an ordinary denial is re-raised rather than swallowed, so it wins
        over the denial.

        Each store acquire runs in its own task (see
        :func:`_acquire_in_owned_task`), so a cancellation that arrives while
        a reservation-slot or rate-limit write is in flight does not abandon
        a write that commits just before returning: the acquire is settled
        within the shared envelope (capped at half of it when earlier
        handles already hold slots or tokens, so their rollback is
        guaranteed the rest), its handle joins the rollback ahead of the
        earlier ones (reverse acquisition order), and the spend is refunded.
        A denied or failed in-flight acquire yields no handle to roll back
        and its outcome is retrieved — an ordinary ``ReservationUnavailable``
        quietly, a store error reported on ``ratelimit-cancel-inflight-error``
        and, for a store dependency failure, the
        ``taskq.ratelimit.acquire_dependency_failures`` counter; one still
        running at the settlement bound is cancelled, logged as
        ``ratelimit-cancel-inflight-timeout`` and counted on
        ``taskq.ratelimit.refund_failures`` as the honest residual.
        """
        # Normalize primitive instances to their names before any use ,
        # _ref_display (below) only handles str | keyed refs and would
        # AttributeError on a primitive instance, and every dict lookup
        # and handle construction sees names only. No acquisition-time
        # auto-registration: bootstrap is the fail-fast point; an
        # unregistered instance raises KeyError from the dict lookups below.
        rl_seq: list[str | KeyedRateLimitRef] = [
            rl.name if isinstance(rl, TokenBucket | SlidingWindow) else rl for rl in rate_limits
        ]
        res_seq: list[str | KeyedReservationRef | QueuePartitionReservationRef] = [
            res.name if isinstance(res, ConcurrencyReservation) else res for res in reservations
        ]
        acquired: list[AcquiredResource] = []
        # The shared cleanup envelope for this whole composition: started
        # lazily by a cancellation settlement or the rollback below, never
        # here, so successful acquisitions consume none of it.
        budget = _CleanupBudget(budget=_CANCELLATION_CLEANUP_TIMEOUT_SECS)
        acquire_timeout = resolve_pool_checkout_timeout(settings)
        try:
            for res_ref in res_seq:
                res_name = await self._resolve_reservation_name(
                    res_ref,
                    payload,
                    pg_pool=pg_pool,
                    settings=settings,
                    acquire_timeout=acquire_timeout,
                )
                if res_name is None:
                    # The queue's partition budget was retired under this
                    # composition (cleared, flipped to strict_fifo, or its
                    # queues row deleted). It no longer constrains the job; the
                    # rest of the composition still runs.
                    continue
                reservation = self._reservations.get(res_name)
                if reservation is None:
                    if res_name.startswith(
                        (QUEUE_CONCURRENCY_PREFIX, QUEUE_PARTITION_CONCURRENCY_PREFIX)
                    ):
                        # The cap was cleared, or the partition budget retired,
                        # while this composition was being built (dispatch
                        # snapshots the registry before the first await, and a
                        # clear can retire the entry in that window).
                        # ``register`` refuses every user-declared name with
                        # either prefix, so a missing prefixed bucket can only be
                        # a retired internal one: it no longer constrains this
                        # job, acquire the rest.
                        continue
                    raise KeyError(res_name)

                await _acquire_in_owned_task(
                    self._acquire_reservation_slot_with_heal(
                        reservation,
                        job_id=job_id,
                        worker_id=worker_id,
                        pg_pool=pg_pool,
                        acquire_timeout=acquire_timeout,
                    ),
                    name=res_name,
                    # No pool means the in-memory slot table serves the
                    # acquire; the warning's backend label names that store.
                    backend="postgres" if pg_pool is not None else "memory",
                    build_handle=_reservation_handle_builder(
                        res_name,
                        reservation,
                        job_id=job_id,
                        worker_id=worker_id,
                        pool=pg_pool,
                    ),
                    acquired=acquired,
                    budget=budget,
                )

            for rl_ref in rl_seq:
                rl_name, cost = await self._resolve_rate_limit_charge(
                    rl_ref,
                    payload,
                    settings=settings,
                    pg_pool=pg_pool,
                    acquire_timeout=acquire_timeout,
                )
                rl = self._rate_limits[rl_name]
                if isinstance(rl, TokenBucket):
                    # A cost the bucket can never cover is unsatisfiable by
                    # waiting: the bucket admits only when its balance covers
                    # the whole count and refills at most to capacity. Raise
                    # BEFORE acquire mutates any state (the surrounding try
                    # rolls back everything acquired earlier in this
                    # composition) instead of letting the job deny-and-snooze
                    # forever. Bucket names/costs are logged; the payload is
                    # not.
                    if cost > rl.capacity:
                        logger.warning(
                            "composition-cost-exceeded",
                            job_id=str(job_id),
                            rate_limits=[_ref_display(r) for r in rl_seq],
                            reservations=[_ref_display(r) for r in res_seq],
                            failed_bucket=rl_name,
                            requested=cost,
                            capacity=rl.capacity,
                        )
                        raise RateLimitCostExceededError(
                            bucket_name=rl_name, requested=cost, capacity=rl.capacity
                        )
                    acquire = rl.acquire(
                        cost,
                        redis_client=redis_client,
                        pg_pool=pg_pool,
                        clock=clock,
                        settings=settings,
                    )
                else:
                    # SlidingWindow is fixed-cost by design (its acquire has
                    # no count parameter). A plain name always costs 1.0; a
                    # keyed ref materializes a TokenBucket, so a non-default
                    # cost here means the concrete name collided with a
                    # statically registered SlidingWindow — fail loudly rather
                    # than silently charge a different amount.
                    if cost != 1.0:
                        raise RateLimitCostError(
                            f"rate limit {rl_name!r} resolved to a SlidingWindow, which "
                            f"charges a fixed 1.0 token, but the declaration's "
                            f"cost_fn returned {cost} — a concrete-name collision "
                            f"with a statically registered SlidingWindow; choose a "
                            f"distinct base_name or register the name as a TokenBucket"
                        )
                    acquire = rl.acquire(
                        redis_client=redis_client,
                        pg_pool=pg_pool,
                        clock=clock,
                        settings=settings,
                    )
                result = await _acquire_in_owned_task(
                    acquire,
                    name=rl_name,
                    backend=rl.backend,
                    build_handle=partial(
                        _allowed_rate_limit_handle,
                        rl_name,
                        rl,
                        cost,
                        redis_client=redis_client,
                        pg_pool=pg_pool,
                        clock=clock,
                        settings=settings,
                    ),
                    acquired=acquired,
                    budget=budget,
                )
                if not result.allowed:
                    retry_td = (
                        result.retry_after
                        if result.retry_after is not None
                        else DEFAULT_RESERVATION_BACKOFF
                    )
                    logger.info(
                        "composition-denied",
                        job_id=str(job_id),
                        rate_limits=[_ref_display(r) for r in rl_seq],
                        reservations=[_ref_display(r) for r in res_seq],
                        allowed=False,
                        retry_after_seconds=retry_td.total_seconds(),
                        failed_bucket=rl_name,
                    )
                    raise ReservationUnavailable(
                        bucket_name=rl_name,
                        retry_after=retry_td,
                        source="rate_limit",
                    )

            logger.debug(
                "composition-acquired",
                job_id=str(job_id),
                rate_limits=[_ref_display(r) for r in rl_seq],
                reservations=[_ref_display(r) for r in res_seq],
                allowed=True,
                retry_after=None,
                handle_count=len(acquired),
            )
            return acquired
        except (Exception, asyncio.CancelledError) as exc:
            # CancelledError derives from BaseException, so an ``except Exception``
            # rollback would leak already-spent tokens (permanent for a
            # fixed-quota bucket) and reservation slots. The list includes a
            # handle recovered from an acquire that was settled after this
            # cancellation, and the helper absorbs any cancellation that
            # lands during the release.
            # No pool override: every handle here was built by this attempt
            # and already carries that attempt's exact store clients.
            rollback_cancellation = await _release_handles_bounded(
                acquired, budget=budget, pg_pool=None
            )
            if rollback_cancellation is not None and not isinstance(exc, asyncio.CancelledError):
                # A cancellation arriving while unwinding an ordinary denial is a
                # live control signal, so it wins over the denial rather than
                # being swallowed; when the composition itself was cancelled,
                # the bare raise below preserves that original cancellation.
                raise rollback_cancellation from exc
            raise

    async def _acquire_reservation_slot_with_heal(
        self,
        reservation: ConcurrencyReservation,
        *,
        job_id: "UUID",
        worker_id: "UUID",
        pg_pool: "asyncpg.Pool | None",
        acquire_timeout: float | None = None,
    ) -> SlotLease | None:
        """Acquire one reservation slot, healing a bucket whose rows vanished.

        Wraps :meth:`ConcurrencyReservation.acquire` for every reservation in
        the composition. On denial a tracked bucket (a keyed reservation's, or a
        queue partition's) gets one gated existence probe (see
        :meth:`_heal_reservation_after_denial`): zero rows means its
        ``reservation_slots`` rows were deleted out from under a still-registered
        bucket, the cross-worker trap the reclamation drain and the fleet idle
        sweep create, so the rows are restored and the acquire retried exactly
        once.

        Returns ``None`` when the heal found the partition's stored budget gone:
        the bucket is retired and the job proceeds without that term, the same
        outcome a budget cleared between dispatch's snapshot and this call has.
        Every other denial re-raises unchanged: static reservations never reach
        the probe, and the busy case (rows present, all held) is ordinary
        contention. A pool-checkout ``TimeoutError`` from the probe or restore
        propagates as the store dependency failure, not as that contention.
        """
        try:
            return await reservation.acquire(job_id, worker_id, pg_pool, timeout=acquire_timeout)
        except ReservationUnavailable:
            heal = await self._heal_reservation_after_denial(
                reservation, pg_pool, acquire_timeout=acquire_timeout
            )
            if heal is _ReservationHeal.RETIRED:
                return None
            if heal is _ReservationHeal.DENY:
                raise
            return await reservation.acquire(job_id, worker_id, pg_pool, timeout=acquire_timeout)

    async def _heal_reservation_after_denial(
        self,
        reservation: ConcurrencyReservation,
        pg_pool: "asyncpg.Pool | None",
        *,
        acquire_timeout: float | None = None,
    ) -> "_ReservationHeal":
        """Restore a tracked bucket whose slot rows no longer exist.

        Returns ``RETRY`` when the bucket is usable again and the caller should
        retry the acquire once, ``RETIRED`` when a queue partition's stored
        budget is gone (so the bucket is drained where rows remain, dropped, and
        the job proceeds without it), and ``DENY`` when the denial stands. A
        non-timeout heal FAILURE never raises, it is recorded (its own failure
        counter, an AVAILABILITY signal distinct from the drain's storage
        counter, plus a window-gated warning) and the original
        ``ReservationUnavailable`` propagates from the caller. ``TimeoutError``
        and cancellation are not heal outcomes: both propagate unchanged so the
        caller's dependency-failure and cancellation policies retain control.

        ``DENY`` cases, in evaluation order:

        - the bucket is STATIC (untracked), no cross-worker row-deletion hazard,
          and the hot path pays only one dict lookup;
        - no PG pool, the in-memory backend's acquire already heals an empty
          keyed bucket;
        - inside ``_KEYED_RECLAIM_HEAL_WINDOW`` of the last attempt, a
          genuinely busy bucket denies constantly, and probing it per
          denial would put a PG round trip on the hottest path; the
          window bounds it to one probe per bucket per window. The
          stamp from a BUSY attempt also defers a later zero-rows heal
          that lands inside the same window, a bounded availability
          blip (the first denial after the window heals) accepted
          deliberately: un-stamping on busy would reintroduce the
          probe-per-denial stampede the window exists to prevent;
        - the probe found rows, ordinary contention; the window stamp
          STANDS (this is the cost the window exists to bound);
        - the probe, the re-read, or the restore raised a non-timeout failure,
          the stamp is rolled back so the next denial retries the heal, the
          failure is counted (every attempt, metrics aggregate), and the denial
          propagates. The failure WARNING is gated to one per bucket per
          heal window by its own stamp: a busy bucket with a broken
          probe denies on every acquisition, and a warning line per
          denial is a log flood, not a signal;
        - the probe or the restore was cancelled (a ``BaseException``, task
          teardown, not a heal outcome), the stamp is rolled back exactly like a
          failed attempt (the next denial probes immediately) and the
          cancellation propagates unchanged.

        Steady state: a contended bucket costs at most one probe per window per
        worker; every denial inside the window pays only the in-process stamp
        check.

        A partition bucket is deliberately NOT restored the way a keyed one is
        (``ensure_slots`` at the reservation's own slot count): that count is a
        snapshot of a budget an operator may have changed while the rows were
        gone, so the restore re-reads the stored budget and goes through the
        same fenced reconcile the admission path uses. A budget that is gone
        retires the bucket instead of resurrecting capacity nobody asked for.
        """
        name = reservation.name
        is_partition = name in self._partition_reservation_last_used
        if not is_partition and name not in self._keyed_reservation_last_used:
            return _ReservationHeal.DENY
        if pg_pool is None:
            return _ReservationHeal.DENY
        now = monotonic()
        last_attempt = self._keyed_reservation_heal_attempted.get(name)
        if (
            last_attempt is not None
            and now - last_attempt < _KEYED_RECLAIM_HEAL_WINDOW.total_seconds()
        ):
            return _ReservationHeal.DENY
        self._keyed_reservation_heal_attempted[name] = now
        try:
            if await reservation.slot_rows_exist(pg_pool, timeout=acquire_timeout):
                return _ReservationHeal.DENY
            if is_partition:
                verdict = await self._heal_partition_bucket(
                    reservation, pg_pool, acquire_timeout=acquire_timeout
                )
            else:
                await reservation.ensure_slots(pg_pool, timeout=acquire_timeout)
                verdict = _ReservationHeal.RETRY
        except TimeoutError:
            self._keyed_reservation_heal_attempted.pop(name, None)
            raise
        except Exception as exc:
            self._keyed_reservation_heal_attempted.pop(name, None)
            record_reservation_reclaim_heal_failure(type(exc).__name__)
            last_logged = self._keyed_reservation_heal_failure_logged.get(name)
            if (
                last_logged is None
                or now - last_logged >= _KEYED_RECLAIM_HEAL_WINDOW.total_seconds()
            ):
                self._keyed_reservation_heal_failure_logged[name] = now
                logger.warning(
                    "keyed-reservation-heal-failed",
                    bucket_name=name,
                    partition_digest=queue_partition_digest(name),
                    error=repr(exc),
                )
            return _ReservationHeal.DENY
        except BaseException:
            self._keyed_reservation_heal_attempted.pop(name, None)
            raise
        if verdict is _ReservationHeal.DENY:
            # The re-read found the budget changed but the reconcile was still
            # refused: the next claim re-resolves, and this one keeps its denial.
            return _ReservationHeal.DENY
        if verdict is _ReservationHeal.RETRY:
            logger.info(
                "keyed-reservation-healed",
                bucket_name=name,
                partition_digest=queue_partition_digest(name),
            )
        return verdict

    async def _heal_partition_bucket(
        self,
        reservation: ConcurrencyReservation,
        pg_pool: "asyncpg.Pool",
        *,
        acquire_timeout: float | None = None,
    ) -> "_ReservationHeal":
        """Restore a partition bucket from the budget the queue carries NOW.

        The caller has already proven the bucket has zero rows. A budget that
        is gone (cleared, strict-FIFO, or the queue row deleted) retires the
        bucket; otherwise the rows are restored through the same fenced
        reconcile admission uses, so a budget changed while the rows were absent
        is honoured rather than overwritten with the stale snapshot.
        """
        name = reservation.name
        queue = queue_partition_queue_of(name)
        if queue is None:
            return _ReservationHeal.DENY
        async with (
            self._partition_reconcile_lock(name),
            pg_pool.acquire(timeout=acquire_timeout) as conn,
        ):
            budget = await read_queue_partition_cap(conn, queue, schema=reservation.schema)
            verdict = await self._reconcile_partition_bucket(
                conn,
                name=name,
                queue=queue,
                # A missing budget goes through the same fenced refusal and
                # retirement arm as admission. Re-checking it there avoids
                # retiring a replacement budget installed after this read.
                slots=reservation.slots if budget is None else budget,
                lease=reservation.lease,
                schema=reservation.schema,
            )
        if verdict is _PartitionReconcile.RECONCILED:
            return _ReservationHeal.RETRY
        if verdict is _PartitionReconcile.RETIRED:
            return _ReservationHeal.RETIRED
        return _ReservationHeal.DENY

    async def peek(
        self,
        name: str,
        *,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
    ) -> RateLimitState:
        """Look up a rate-limit primitive by name and return its current state."""
        if name in self._reservations:
            raise TypeError(
                f"name {name!r} is a ConcurrencyReservation, "
                f"peek() on reservations is not supported via this method"
            )
        if name not in self._rate_limits:
            raise KeyError(name)

        primitive = self._rate_limits[name]
        if isinstance(primitive, TokenBucket):
            return await primitive.peek(
                redis_client=redis_client,
                pg_pool=pg_pool,
                clock=clock,
                settings=settings,
            )
        else:
            return await primitive.peek(
                redis_client=redis_client,
                pg_pool=pg_pool,
                clock=clock,
                settings=settings,
            )

    async def peek_all(
        self,
        *,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: the bound is a per-call deadline the caller passes, not an enclosing asyncio.timeout scope; the registry's other bounded methods (drain_pending_reservation_reclaims) take the same shape.
    ) -> dict[str, RateLimitState]:
        """Peek all registered rate limits. Returns {name: RateLimitState}.

        Each bucket's read is a separate Redis/PG round trip, so a call
        costs O(buckets) round trips, and the registry can hold up to
        ``max_keyed_rate_limits`` keyed-materialised buckets. *timeout*
        bounds the WHOLE pass: a bucket whose store hangs (a black-holed
        broker answers no read) must not park the caller past it. Raises
        :class:`TimeoutError` when the bound fires, per-bucket failures
        are still caught and logged per bucket, but a read that never
        RETURNS is indistinguishable from a dead registry at page-render
        time, so the caller learns of the bound instead of rendering a
        half-empty live-state map as if it were current. ``None`` (the
        default) keeps the unbounded shape for callers that manage their
        own deadline.
        """
        if timeout is not None:
            return await asyncio.wait_for(
                self._peek_all(redis_client, pg_pool, clock, settings), timeout=timeout
            )
        return await self._peek_all(redis_client, pg_pool, clock, settings)

    async def _peek_all(
        self,
        redis_client: "redis_async.Redis | None",
        pg_pool: "asyncpg.Pool | None",
        clock: "Clock | None",
        settings: "WorkerSettings | None",
    ) -> dict[str, RateLimitState]:
        results: dict[str, RateLimitState] = {}
        for name, prim in list(self._rate_limits.items()):
            try:
                results[name] = await prim.peek(
                    redis_client=redis_client,
                    pg_pool=pg_pool,
                    clock=clock,
                    settings=settings,
                )
            except Exception as exc:
                logger.warning(
                    "ratelimit-peek-failed",
                    bucket_name=name,
                    error=str(exc),
                )
        return results

    async def reset(
        self,
        name: str,
        *,
        redis_client: "redis_async.Redis | None" = None,
        pg_pool: "asyncpg.Pool | None" = None,
        clock: "Clock | None" = None,
        settings: "WorkerSettings | None" = None,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: the bound is a per-call deadline the caller passes, not an enclosing asyncio.timeout scope.
    ) -> None:
        """Reset a rate-limit bucket to full capacity.

        *timeout* bounds the reset's backend round trip (a Redis DEL or a
        PG upsert against a dead store can hang the caller forever);
        raises :class:`TimeoutError` when it fires. ``None`` (the default)
        keeps the unbounded shape for callers that manage their own
        deadline.
        """
        if name in self._reservations:
            raise TypeError(
                f"name {name!r} is a ConcurrencyReservation, "
                f"reset() on reservations is not supported"
            )
        if name not in self._rate_limits:
            raise KeyError(name)

        primitive = self._rate_limits[name]
        if timeout is not None:
            await asyncio.wait_for(
                primitive.reset(
                    redis_client=redis_client,
                    pg_pool=pg_pool,
                    clock=clock,
                    settings=settings,
                ),
                timeout=timeout,
            )
        else:
            await primitive.reset(
                redis_client=redis_client,
                pg_pool=pg_pool,
                clock=clock,
                settings=settings,
            )

    async def release_for_actor(
        self,
        acquired: list[AcquiredResource],
        *,
        pg_pool: "asyncpg.Pool | None" = None,
    ) -> None:
        """Release acquired resources after actor completion.

        Sets ``refund_on_release=False`` on all ``RateLimitHandle`` instances
        before any release starts (token consumption is permanent after the
        actor ran). Handles then release in reverse acquisition order through
        the shared bounded helper: each release gets one attempt, the
        attempts dividing one shared
        :data:`_CANCELLATION_CLEANUP_TIMEOUT_SECS` envelope proportionally
        across the handles still to release (so the whole release is bounded
        by that envelope no matter how many handles it holds), a failed or
        timed-out release is logged and counted while its siblings still
        release, and a cancellation is held until every handle has had that
        attempt and then re-raised unchanged. A non-cancellation failure
        stays best-effort: this method does not raise for it.

        A successful ``ReservationHandle`` release wakes local retries parked
        on that bucket (see :meth:`_notify_bucket_release`).

        *pg_pool* is a live override for a replacement Postgres pool: when
        credential hot-reload swaps ``deps.worker_pool`` and closes the old
        pool, a pool-backed reservation must release through the new one or
        its release fails against the closed pool and strands its slot.
        Built-in handles receive it as ``release(pg_pool=pg_pool)``; ``None``
        falls back to the pool each handle captured at acquisition time, so
        callers that pass nothing keep the old behaviour. Two exceptions are
        deliberate: an in-memory ``ReservationHandle`` (``pool is None``)
        ignores the override and releases from its in-memory slot table, and
        a custom ``AcquiredResource`` is always invoked as its protocol's
        zero-argument ``release()``. When a ``RateLimitHandle`` is released
        directly for rollback, its refund dispatches on the store recorded in
        its decision, so a Redis-paid token is refunded to Redis even when a
        pool is supplied.
        """
        for handle in acquired:
            if isinstance(handle, RateLimitHandle):
                handle.refund_on_release = False

        cancellation = await _release_handles_bounded(
            acquired,
            budget=_CleanupBudget(budget=_CANCELLATION_CLEANUP_TIMEOUT_SECS),
            on_released=self._notify_released_handle,
            pg_pool=pg_pool,
        )
        if cancellation is not None:
            raise cancellation

    def _notify_released_handle(self, handle: AcquiredResource) -> None:
        """Wake retries parked on a reservation slot this release freed."""
        if isinstance(handle, ReservationHandle):
            self._notify_bucket_release(handle.name)

    def _notify_bucket_release(self, bucket_name: str) -> None:
        """Wake every local retry parked on *bucket_name*'s release event.

        Called after a successful reservation release (a slot this process
        freed is a slot a denied consumer's next acquire can win, and the
        wake is what lets that retry win the race against a fresh claimant's
        acquire — the retry starts ~1 loop turn after the release, the fresh
        claimant's path is a get plus DI resolution away) and when a live
        queue cap is unregistered (a waiter parked on that bucket is waiting
        for capacity the clear just removed, so the clear is its wake).
        Events are created here on demand; a bucket nobody retried on has no
        event and this is one dict probe.
        """
        event = self._reservation_release_events.get(bucket_name)
        if event is not None:
            event.set()

    def bucket_release_event(self, bucket_name: str) -> "asyncio.Event":
        """Return (creating on first use) the release-wake event for
        *bucket_name*. The retry path in ``taskq.worker._consumer`` waits
        on this between acquire attempts; see ``_notify_bucket_release``.
        """
        event = self._reservation_release_events.get(bucket_name)
        if event is None:
            event = asyncio.Event()
            self._reservation_release_events[bucket_name] = event
        return event

    def _opportunistic_evict_reservations(self, settings: "WorkerSettings | None") -> None:
        """Idle-reservation scan, amortized to one per min-interval.

        Called on the acquisition path when the keyed-reservation cap is
        hit. The scan is O(tracked entries); without amortization a
        registry at cap under sustained denials would pay O(n) per denied
        request and reclaim nothing (see
        ``_OPPORTUNISTIC_EVICT_MIN_INTERVAL``). Registry ENTRIES are
        still reclaimed within max(sweep cadence, min-interval) of
        becoming idle, the scan just can't be stampeded; the evicted
        buckets' ``reservation_slots`` ROWS are reclaimed separately, on
        the sweep cadence, by the pending-reclaim drain. Pending records
        carry the caller's settings-derived cap when settings are in
        scope (they are at the only call site, the cap-hit branch of
        :meth:`_resolve_reservation_name`), so the pending set is bounded
        by the same ceiling that bounds the tracked entries instead of
        the constant fallback.
        """
        now = monotonic()
        if (
            now - self._keyed_reservation_last_eviction_scan
            >= _OPPORTUNISTIC_EVICT_MIN_INTERVAL.total_seconds()
        ):
            self._keyed_reservation_last_eviction_scan = now
            self.evict_idle_keyed_reservations(
                idle_for=_KEYED_IDLE_THRESHOLD,
                max_pending_reclaims=(
                    None if settings is None else settings.max_keyed_reservations
                ),
            )

    def _opportunistic_evict_rate_limits(self, settings: "WorkerSettings | None") -> None:
        """Idle-rate-limit scan, amortized to one per min-interval.
        Rate-limit twin of :meth:`_opportunistic_evict_reservations`:
        the scan reclaims registry ENTRIES within max(sweep cadence,
        min-interval) of becoming idle, and evicted buckets' PUBLISHED
        ``rate_limit_buckets`` rows are recorded for the reclaim drain
        under the settings-derived cap when settings are in scope (they
        are at the only call site, the cap-hit branch of
        :meth:`_resolve_rate_limit_name`).
        """
        now = monotonic()
        if (
            now - self._keyed_rate_limit_last_eviction_scan
            >= _OPPORTUNISTIC_EVICT_MIN_INTERVAL.total_seconds()
        ):
            self._keyed_rate_limit_last_eviction_scan = now
            self.evict_idle_keyed_rate_limits(
                idle_for=_KEYED_IDLE_THRESHOLD,
                max_pending_reclaims=(None if settings is None else settings.max_keyed_rate_limits),
            )

    def _opportunistic_evict_partitions(self, settings: "WorkerSettings | None") -> None:
        """Idle queue-partition scan, amortized to one per min-interval.

        Partition twin of :meth:`_opportunistic_evict_reservations`, called when
        this worker's tracked-partition budget is hit: the scan reclaims registry
        ENTRIES within max(sweep cadence, min-interval) of becoming idle, and the
        evicted buckets' rows are recorded for the reclaim drain under the
        settings-derived ``max_partition_reservations``. Deliberately its own
        scan stamp and its own pending set, so partition churn can neither
        stampede nor starve the keyed paths.
        """
        now = monotonic()
        if (
            now - self._partition_last_eviction_scan
            >= _OPPORTUNISTIC_EVICT_MIN_INTERVAL.total_seconds()
        ):
            self._partition_last_eviction_scan = now
            self.evict_idle_partition_reservations(
                idle_for=_KEYED_IDLE_THRESHOLD,
                max_pending_reclaims=(
                    None if settings is None else settings.max_partition_reservations
                ),
            )

    def _evict_idle_keyed(
        self,
        tracking_dict: dict[str, float],
        primitive_dict: dict[str, _P],
        idle_for: timedelta,
        event_name: str,
        *,
        preserve: Callable[[_P], bool] | None = None,
        admit: Callable[[str, _P], bool] | None = None,
    ) -> list[str]:
        """Evict stale entries from *tracking_dict* and *primitive_dict*.

        Removes entries whose ``last_used`` timestamp is older than
        ``monotonic() - idle_for`` from both dicts, logs *event_name*
        with the evicted count, and returns the evicted names.

        *preserve*, when given, exempts an entry from eviction when the
        predicate returns True for its primitive, the entry keeps its
        tracking timestamp and is re-scanned on the next sweep. Use for
        primitives whose in-instance state eviction would destroy
        irrecoverably (see :meth:`evict_idle_keyed_rate_limits`).

        *admit*, when given, is consulted immediately before an entry is
        removed: it records the eviction's downstream work and may veto
        it by returning False, a vetoed entry keeps its primitive, its
        tracking timestamp, and is re-scanned on the next sweep (the
        pending-reclaim cap works this way; see
        :meth:`evict_idle_keyed_reservations`). Both the scan and the
        pops are synchronous with no await points, so veto, record and
        remove are atomic within the event loop.
        """
        cutoff = monotonic() - idle_for.total_seconds()
        stale: list[str] = []
        for name, last_used in tracking_dict.items():
            if last_used >= cutoff:
                continue
            prim = primitive_dict.get(name)
            if preserve is not None and prim is not None and preserve(prim):
                continue
            stale.append(name)
        evicted: list[str] = []
        for name in stale:
            prim = primitive_dict.get(name)
            if prim is not None and admit is not None and not admit(name, prim):
                continue
            primitive_dict.pop(name, None)
            del tracking_dict[name]
            evicted.append(name)
        if evicted:
            logger.debug(event_name, count=len(evicted))
        return evicted

    def evict_idle_keyed_reservations(
        self,
        idle_for: "timedelta",
        *,
        max_pending_reclaims: "int | None" = None,
    ) -> int:
        """Drop registry entries for keyed reservations idle at least ``idle_for``.

        Reservations derived from a :class:`KeyedReservationRef` are
        registered lazily and never removed automatically, under high key
        cardinality (e.g. one reservation per import session over a long
        worker lifetime) this dict grows without bound. Each worker's
        30-second sweep calls this automatically against its own registry
        (not leader-gated) with a 1-hour idle threshold; call directly for
        custom eviction windows.

        Removes the in-memory registry entry, its acquire-recency
        tracking, and its release-wake event (the denial-retry's wake
        signal, popped with the same idle criterion so sustained denials
        under high key cardinality cannot grow the event dict without
        bound), and RECORDS the bucket in the pending-reclaim set so
        its ``reservation_slots`` rows are deleted by
        :meth:`drain_pending_reservation_reclaims` on the same sweep
        cadence. The lock-expiry sweep is an ``UPDATE ... SET job_id =
        NULL``, it clears a row's holder but never deletes the row, and
        ``sync_slots`` iterates only currently-registered reservations,
        so without the pending-reclaim drain an evicted bucket's rows
        would be orphaned permanently (steady-state cardinality: slots x
        every key ever seen, unbounded in the caller-controlled key
        space). A slot still held by a live lease survives the drain's
        idle-guarded DELETE and stays pending until its lease expires.

        *max_pending_reclaims* caps the pending-reclaim set (default:
        :data:`taskq.constants.DEFAULT_MAX_KEYED_RESERVATIONS`; both
        production call sites, the per-worker sweep and the acquisition
        path's opportunistic eviction, pass the settings-derived
        ``WorkerSettings.max_keyed_reservations``, so the pending set is
        bounded by the same ceiling that bounds the tracked entries;
        direct callers without a settings object get the constant). At
        the cap the eviction is VETOED, the entry stays registered and
        re-scanned on the next sweep, so no structure grows unbounded
        and no rows are orphaned by an eviction that could not be
        recorded. The visible signals are the pending-depth gauge
        (``taskq.ratelimit.reclaim_pending``, the steady signal), the
        ``registry-keyed-reclaim-pending-cap-veto`` warning (one
        aggregated line per eviction call that shed evictions, pending
        at cap means reclamation is falling behind), and, if the veto
        persists up to the registry's own entry cap, the existing
        ``registry-keyed-reservation-limit-exceeded`` soft-cap warning.

        A key that is acquired again after eviction is
        re-registered on next use (idempotent, see
        :meth:`_resolve_reservation_name`), and the drain drops its name
        from the pending set without deleting anything (a re-activated
        key owns its rows again), so eviction is always safe to call,
        including concurrently with in-flight acquisitions for other
        keys.

        Returns the number of entries evicted.
        """
        cap = (
            DEFAULT_MAX_KEYED_RESERVATIONS if max_pending_reclaims is None else max_pending_reclaims
        )
        vetoed = 0

        def _admit(name: str, prim: ConcurrencyReservation) -> bool:
            nonlocal vetoed
            if self._record_pending_reclaim(
                self._pending_reservation_reclaims,
                prim.schema,
                name,
                cap=cap,
                recorded_at=None,
            ):
                return True
            vetoed += 1
            return False

        evicted = self._evict_idle_keyed(
            self._keyed_reservation_last_used,
            self._reservations,
            idle_for,
            "registry-evicted-idle-keyed-reservations",
            admit=_admit,
        )
        # The heal stamps ride the registration's lifecycle: an evicted
        # bucket's window must not survive into a future re-registration
        # of the same concrete name. The release-wake event rides the
        # same lifecycle (see the dict's comment above): a keyed bucket
        # that denies waiters creates an event on demand, and without
        # this pop every distinct denied key would leave one behind
        # forever - unbounded in the caller-controlled key space under
        # sustained denials. A waiter holding the popped object is never
        # stranded: its wait is bounded and falls through to the
        # availability re-probe, and a re-materialized bucket gets a
        # fresh event (no stale set() crosses the eviction boundary).
        for name in evicted:
            self._keyed_reservation_heal_attempted.pop(name, None)
            self._keyed_reservation_heal_failure_logged.pop(name, None)
            self._reservation_release_events.pop(name, None)
        update_keyed_reclaim_pending(self._pending_reclaim_total())
        if vetoed:
            logger.warning(
                "registry-keyed-reclaim-pending-cap-veto",
                vetoed=vetoed,
                cap=cap,
                pending=self._pending_reclaim_total(),
            )
        return len(evicted)

    def evict_idle_partition_reservations(
        self,
        idle_for: "timedelta",
        *,
        max_pending_reclaims: "int | None" = None,
    ) -> int:
        """Drop registry entries for queue partitions idle at least *idle_for*.

        The partition twin of :meth:`evict_idle_keyed_reservations`, and the
        reason partitions are bounded separately: a bucket exists per
        ``(round-robin queue, fairness key)`` pair this worker has admitted, and
        the key is caller-controlled. One shared ceiling with keyed reservations
        would let a noisy tenant population fill the budget and evict (or refuse)
        a user's declared keyed reservations.

        Removes the registry entry, its acquire-recency stamp, its release-wake
        event, and its heal stamps (all ride the bucket's lifecycle), then
        RECORDS it in ``_pending_partition_reservation_reclaims`` so
        :meth:`drain_pending_reservation_reclaims` deletes its
        ``reservation_slots`` rows on the same sweep cadence. Without that the
        partition namespace would grow without bound in the caller-controlled
        key space: ``sync_slots`` only walks registered buckets, so an evicted
        bucket's rows would never be named again by this process.

        *max_pending_reclaims* caps the pending set (default
        :data:`taskq.constants.DEFAULT_MAX_PARTITION_RESERVATIONS`; both
        production call sites, the per-worker sweep and this worker's
        opportunistic eviction, pass the settings-derived
        ``WorkerSettings.max_partition_reservations``). At the cap the eviction
        is VETOED: the entry stays registered and is re-scanned next sweep, so
        no structure grows unbounded and no rows are orphaned by an eviction
        that could not be recorded. The visible signals are the pending-depth
        gauge and the ``registry-keyed-reclaim-pending-cap-veto`` warning (one
        aggregated line per call that shed evictions).

        A bucket that is acquired again after eviction re-materializes on its
        next claim (see :meth:`_materialize_partition_reservation`), and the
        drain drops its name without deleting anything (a re-activated bucket
        owns its rows again), so eviction is always safe to call.

        Returns the number of entries evicted.
        """
        cap = (
            DEFAULT_MAX_PARTITION_RESERVATIONS
            if max_pending_reclaims is None
            else max_pending_reclaims
        )
        vetoed = 0

        def _admit(name: str, prim: ConcurrencyReservation) -> bool:
            nonlocal vetoed
            if self._record_pending_reclaim(
                self._pending_partition_reservation_reclaims,
                prim.schema,
                name,
                cap=cap,
                recorded_at=None,
            ):
                return True
            vetoed += 1
            return False

        evicted = self._evict_idle_keyed(
            self._partition_reservation_last_used,
            self._reservations,
            idle_for,
            "registry-evicted-idle-partition-reservations",
            admit=_admit,
        )
        for name in evicted:
            self._keyed_reservation_heal_attempted.pop(name, None)
            self._keyed_reservation_heal_failure_logged.pop(name, None)
            self._reservation_release_events.pop(name, None)
        update_keyed_reclaim_pending(self._pending_reclaim_total())
        if vetoed:
            logger.warning(
                "registry-keyed-reclaim-pending-cap-veto",
                vetoed=vetoed,
                cap=cap,
                pending=self._pending_reclaim_total(),
            )
        return len(evicted)

    def _record_pending_reclaim(
        self,
        pending: dict[str, dict[str, _PendingValue]],
        schema: str,
        name: str,
        *,
        cap: int,
        recorded_at: _PendingValue,
    ) -> bool:
        """Record one evicted keyed bucket for row reclamation, under the cap.

        Shared by both eviction kinds, *pending* is the kind's own
        per-schema set (``_pending_reservation_reclaims`` for slot rows,
        ``_pending_rate_limit_reclaims`` for published bucket rows), so
        each kind's cap bounds its own set. Returns True (the caller's
        eviction proceeds) after recording *name* under *schema*, the
        drain's DELETE is a harmless no-op for a bucket that has no rows.
        A name still pending from an earlier eviction wave keeps its
        position (it has not been served a drain pass yet). At the cap,
        returns False: the eviction is vetoed and the entry stays
        registered (see the eviction methods).

        *recorded_at* is the entry's own value: the reservation side
        records ``None`` (a name is all it needs), the rate-limit side
        records the freshness stamp the drain's DELETE proves against (see
        ``_pending_rate_limit_reclaims``).
        """
        if sum(len(names) for names in pending.values()) >= cap:
            return False
        pending.setdefault(schema, {})[name] = recorded_at
        return True

    def evict_idle_keyed_rate_limits(
        self,
        idle_for: "timedelta",
        *,
        max_pending_reclaims: "int | None" = None,
    ) -> int:
        """Drop registry entries for keyed rate limits idle at least ``idle_for``.

        Rate limits derived from a :class:`KeyedRateLimitRef` are registered
        lazily and never removed automatically, under high key cardinality
        (e.g. one token bucket per tenant over a long worker lifetime) this
        dict grows without bound. Each worker's 30-second sweep calls this
        automatically against its own registry (not leader-gated) with a
        1-hour idle threshold; call directly for custom eviction windows.

        Removes the in-memory registry entry and its acquire-recency
        tracking. The underlying Redis hash is deliberately not touched:
        per-key Redis memory is already self-bounding via the Lua script's
        ``EXPIRE`` TTL on the bucket's hash (see
        :meth:`_resolve_rate_limit_name`), that TTL governs Redis, not
        the PG ``rate_limit_buckets`` row the materialization path
        publishes, so a bucket resolved with a PG pool has its schema
        captured at resolution time (publish outcome irrelevant, the
        acquire path can preseed the row) and is recorded here for row
        reclamation: :meth:`drain_pending_reservation_reclaims` deletes
        the published row on the same sweep cadence, the exact shape of
        the reservation-side reclamation (steady state without it: one
        ``rate_limit_buckets`` row per key ever seen, unbounded in the
        caller-controlled key space). The entry's last PG row stamp
        (``TokenBucket.pg_last_write_at``) lets the drain preserve a row a
        peer worker has since reactivated. A key that is acquired again after
        eviction is re-registered on next use (idempotent, see
        :meth:`_resolve_rate_limit_name`), and the drain drops its name
        from the pending set without deleting anything (a re-activated
        key owns its row again), so eviction is always safe to call,
        including concurrently with in-flight acquisitions for other
        keys.

        *max_pending_reclaims* caps the rate-limit pending-reclaim set
        (default: :data:`taskq.constants.DEFAULT_MAX_KEYED_RESERVATIONS`,
        the shared keyed-pending ceiling; the acquisition path's
        opportunistic eviction passes the settings-derived
        ``WorkerSettings.max_keyed_rate_limits``, so the pending set is
        bounded by the same ceiling that bounds the tracked entries). At
        the cap the eviction is VETOED, the entry stays registered and
        re-scanned on the next sweep, so no structure grows unbounded
        and no published row is orphaned by an eviction that could not
        be recorded (the same fail-closed bound as the reservation
        side; the pending-depth gauge and the
        ``registry-keyed-reclaim-pending-cap-veto`` warning are the
        visible signals).

        **Exemption: memory fixed-quota buckets.** A ``backend="memory"``
        bucket with ``refill_per_second == 0`` that has consumed part of its
        quota is not evicted (see :meth:`TokenBucket.holds_consumed_quota`):
        its token state lives only on the in-process instance, so eviction
        would silently reset the drained quota to full, and the next acquire
        would over-admit against a budget the tenant already spent. The
        exemption applies to both callers of this method (the per-worker
        sweep and the cap-pressure opportunistic eviction). Trade-off,
        deliberately chosen: an exempt bucket counts against
        ``settings.max_keyed_rate_limits`` until its quota returns to full
        (refund/reset) or the process restarts, so under sustained
        high-cardinality memory fixed-quota keys the cardinality cap can
        fill and deny NEW keys, the cap fails CLOSED with a warning rather
        than silently resetting quotas, which is the correct failure
        direction for a limiter.

        PG fixed-quota buckets are not exempt: their quota state lives in
        the ``rate_limit_buckets`` row, and no reclamation path here can
        lose it, the drain's DELETE below and the maintenance leader's
        fleet sweep share the consumed-quota veto
        (``_no_consumed_quota_sql``) that keeps a partly-spent row, and a
        re-materialized bucket resumes from that row (the acquire path
        preseeds ``ON CONFLICT DO NOTHING`` and reads the surviving state).
        Evicting the registry entry is pure bookkeeping recycling, which is
        what keeps the ``max_keyed_rate_limits`` cap from filling with
        never-again-used fixed-quota keys and refusing every new key.

        Returns the number of entries evicted.
        """
        cap = (
            DEFAULT_MAX_KEYED_RESERVATIONS if max_pending_reclaims is None else max_pending_reclaims
        )
        vetoed = 0

        def _admit(name: str, prim: TokenBucket | SlidingWindow) -> bool:
            nonlocal vetoed
            schema = self._keyed_rate_limit_row_schemas.get(name)
            if schema is None:
                # Never resolved with a PG pool on this worker: no publish,
                # no preseed (a pool-less acquire cannot touch PG), so this
                # registry created no row, nothing to reclaim from it. A
                # pool-bearing sibling that resolved the same key holds its
                # own capture for the concrete name and reclaims the row
                # through its own eviction+drain.
                return True
            # The freshness stamp: the row stamp this bucket's last PG write
            # returned (None when this process never wrote the row, e.g. a
            # memory/redis-backend keyed bucket, whose published row carries
            # no state either). The drain deletes a state-carrying row only
            # while the row's stamp has not moved past this one.
            stamp = prim.pg_last_write_at if isinstance(prim, TokenBucket) else None
            if self._record_pending_reclaim(
                self._pending_rate_limit_reclaims,
                schema,
                name,
                cap=cap,
                recorded_at=stamp,
            ):
                return True
            vetoed += 1
            return False

        evicted = self._evict_idle_keyed(
            self._keyed_rate_limit_last_used,
            self._rate_limits,
            idle_for,
            "registry-evicted-idle-keyed-rate-limits",
            preserve=_preserves_fixed_quota_state,
            admit=_admit,
        )
        # The publish-schema capture rides the registration's lifecycle:
        # an evicted bucket's schema must not survive into a future
        # re-registration of the same concrete name (a vetoed entry keeps
        # its capture, it is still registered and still owns its row).
        for name in evicted:
            self._keyed_rate_limit_row_schemas.pop(name, None)
        update_keyed_reclaim_pending(self._pending_reclaim_total())
        if vetoed:
            logger.warning(
                "registry-keyed-reclaim-pending-cap-veto",
                vetoed=vetoed,
                cap=cap,
                pending=self._pending_reclaim_total(),
            )
        return len(evicted)

    async def drain_pending_reservation_reclaims(
        self,
        pool: "asyncpg.Pool",
        *,
        batch_names: int = _DEFAULT_RECLAIM_BATCH_NAMES,
        acquire_timeout: "float | None" = None,
    ) -> int:
        """Delete the PG rows of evicted keyed buckets.

        Two row kinds, one bounded pass per schema per call:
        ``reservation_slots`` rows of evicted keyed and partition reservations, and the
        published ``rate_limit_buckets`` rows of evicted keyed rate
        limits. Each pending set and schema contributes at most *batch_names*
        names to its own batched DELETE. The slice is the FRONT of
        the per-schema insertion-ordered pending set. Driven by the
        per-worker sweep loop on the sweep cadence, immediately after
        the keyed evictions that feed it; a no-op (no connection
        acquired) when nothing is pending on either side.

        Semantics, what stays pending and why:

        - A name that re-registered since eviction is dropped from its
          pending set without a statement: a re-activated key owns its
          rows again.
        - The reservation DELETE reclaims each bucket WHOLE or not at all:
          a skipped lock, non-keyed row, or live/NULL-leased hold vetoes the
          whole set. Production growers upsert and lock every desired row, so
          concurrent growth either changes the verdict or re-inserts a full
          bucket after waiting. Only LIVE worker-leased survivors rotate to
          the back; durable holds, expired leases, static vetoes, and skipped
          locks defer to the fleet sweep. Empty or fully reclaimed names leave.
        - Every sliced rate-limit name leaves the pending set; there is no
          holder-based rotation. Its DELETE requires three proofs: an empty
          state document or a keyed row whose server-side ``last_used_at``
          has not advanced past this process's last write, plus the shared
          no-consumed-quota predicate. This preserves static takeovers, peer
          reactivations, and partly spent fixed quotas. NULL freshness admits
          no state-carrying delete. Marked freshness/quota survivors defer to
          the fleet sweep; unmarked ownership survivors are deliberately kept.
        - A schema key whose pending set empties (every name
          re-registered, or every row reclaimed) is popped after the
          pass, so a later drain with nothing pending acquires no
          connection at all.

        Instrumentation, on the failure path as much as the success
        path: duration in a ``finally`` (a timed-out drain still leaves
        a duration sample), deleted rows only as RETURNING-confirmed
        (a timed-out statement cannot masquerade as an empty drain),
        the drain-failure counter on exception (a STORAGE signal, a
        failing drain strands rows; the pending-depth gauge shows the
        backlog forming), and the pending-depth gauge after each drain.
        Raises on failure, callers guard (the sweep loop warns and
        continues on the next tick).

        *acquire_timeout* bounds the pool wait, for callers on a loop
        that must never block indefinitely on an exhausted pool (the
        sweep loop passes its dispatcher command timeout); the default
        matches the registry's other pool-bearing methods (unbounded).

        Returns the number of rows deleted.
        """
        if (
            not self._pending_reservation_reclaims
            and not self._pending_rate_limit_reclaims
            and not self._pending_partition_reservation_reclaims
        ):
            return 0
        start = monotonic()
        total_deleted = 0
        try:
            async with pool.acquire(timeout=acquire_timeout) as conn:
                # The keyed and partition sets share this pass shape exactly (both
                # delete ``reservation_slots`` rows of buckets nobody tracks any
                # more), so they differ only in which set and which tracking dict
                # answer "is this bucket live again".
                for pending_set, tracking in (
                    (self._pending_reservation_reclaims, self._keyed_reservation_last_used),
                    (
                        self._pending_partition_reservation_reclaims,
                        self._partition_reservation_last_used,
                    ),
                ):
                    for schema in list(pending_set):
                        require_schema(schema)
                        pending = pending_set.get(schema)
                        if not pending:
                            self._drop_pending_schema_if_empty(pending_set, schema)
                            continue
                        # Round-robin: the front batch (insertion order) is
                        # served first; survivors re-enter at the back below.
                        candidates = list(pending)[:batch_names]
                        slice_names: list[str] = []
                        for name in candidates:
                            if name in self._reservations or name in tracking:
                                # Re-registered since eviction: the bucket is
                                # live again and owns its rows, drop the
                                # pending entry, touch nothing in PG.
                                pending.pop(name, None)
                            else:
                                slice_names.append(name)
                        if not slice_names:
                            self._drop_pending_schema_if_empty(pending_set, schema)
                            continue
                        deleted_rows = await conn.fetch(
                            _RECLAIM_SLICE_DELETE_SQL_TEMPLATE.format(schema=schema),
                            slice_names,
                        )
                        total_deleted += len(deleted_rows)
                        surviving: set[str] = {
                            row["bucket_name"]
                            for row in await conn.fetch(
                                _RECLAIM_SLICE_EXISTING_SQL_TEMPLATE.format(schema=schema),
                                slice_names,
                            )
                        }
                        # Tolerant pops: the DELETE/probe awaits can interleave
                        # with another drain pass on the same registry, a
                        # missing key means the name was already removed, and
                        # re-removing it must not turn into a spurious drain
                        # failure.
                        for name in slice_names:
                            pending.pop(name, None)
                        for name in surviving:
                            # A survivor (rows still held) re-enters at the
                            # back: its next chance comes after every other
                            # pending bucket's, never before them.
                            pending[name] = None
                        self._drop_pending_schema_if_empty(pending_set, schema)
                for schema in list(self._pending_rate_limit_reclaims):
                    require_schema(schema)
                    pending = self._pending_rate_limit_reclaims.get(schema)
                    if not pending:
                        self._drop_pending_schema_if_empty(
                            self._pending_rate_limit_reclaims, schema
                        )
                        continue
                    # Front batch, same as the reservation pass; with no
                    # survivors there is nothing to rotate, the names
                    # that fit the slice are served in insertion order.
                    candidates = list(pending)[:batch_names]
                    slice_names: list[str] = []
                    for name in candidates:
                        if name in self._rate_limits or name in self._keyed_rate_limit_last_used:
                            # Re-registered since eviction: the bucket is
                            # live again and owns its published row, drop
                            # the pending entry, touch nothing in PG.
                            pending.pop(name, None)
                        else:
                            slice_names.append(name)
                    if not slice_names:
                        self._drop_pending_schema_if_empty(
                            self._pending_rate_limit_reclaims, schema
                        )
                        continue
                    # Use the oldest server stamp in the slice so no name gets
                    # a later cutoff. Any missing stamp makes the cutoff NULL,
                    # fail-closed for every state-carrying row in the slice.
                    cutoffs = [pending[name] for name in slice_names]
                    known = [c for c in cutoffs if c is not None]
                    cutoff: datetime | None = None if len(known) != len(cutoffs) else min(known)
                    deleted_rows = await conn.fetch(
                        _RECLAIM_RATE_LIMIT_SLICE_DELETE_SQL_TEMPLATE.format(schema=schema),
                        slice_names,
                        cutoff,
                    )
                    total_deleted += len(deleted_rows)
                    for name in slice_names:
                        pending.pop(name, None)
                    self._drop_pending_schema_if_empty(self._pending_rate_limit_reclaims, schema)
        except Exception as exc:
            record_reservation_reclaim_drain_failure(type(exc).__name__)
            raise
        finally:
            record_reservation_reclaim_drain_duration(monotonic() - start)
            record_reservation_reclaim_drain_rows(total_deleted)
            update_keyed_reclaim_pending(self._pending_reclaim_total())
        return total_deleted

    def _drop_pending_schema_if_empty(
        self, pending: dict[str, dict[str, _PendingValue]], schema: str
    ) -> None:
        """Pop a schema key whose pending set is empty.

        An empty-set key is invisible to ``has_pending_reservation_reclaims``
        but keeps the drain's top-level truthiness gate passing, so every
        later drain would acquire a connection to discover nothing.
        """
        if not pending.get(schema):
            pending.pop(schema, None)

    def clear(self) -> None:
        """Reset ALL mutable registry state, a test aid, not safe while running.

        Clears every lifecycle dict: ``_rate_limits``, ``_reservations``,
        ``_keyed_reservation_last_used``, ``_keyed_rate_limit_last_used``,
        ``_keyed_rate_limit_row_schemas``,
        ``_pending_reservation_reclaims``,
        ``_pending_rate_limit_reclaims``,
        ``_pending_partition_reservation_reclaims``,
        ``_partition_reservation_last_used``, ``_queue_partition_policies``,
        ``_keyed_reservation_heal_attempted``,
        ``_keyed_reservation_heal_failure_logged``)
        and resets the three opportunistic-eviction scan timestamps
        (``_keyed_reservation_last_eviction_scan`` /
        ``_keyed_rate_limit_last_eviction_scan`` /
        ``_partition_last_eviction_scan``) to ``float("-inf")``.
        Omitting the timestamps would leave the opportunistic-eviction
        throttle stamped, silently suppressing scans for up to
        ``_OPPORTUNISTIC_EVICT_MIN_INTERVAL`` (30 s) in the next test;
        omitting a pending-reclaim set, a publish-schema capture, a tracked
        partition, or a heal stamp would leak one test's evictions into the next.

        **Not safe to call while a worker is running**, concurrent
        dispatch / sweep iteration over the dicts would observe
        inconsistent state. Use for per-test isolation only.

        Like the eviction methods, this resets IN-PROCESS bookkeeping
        only, it does not touch Redis bucket hashes or Postgres
        ``reservation_slots`` / ``rate_limit_buckets`` rows; backend
        state persists and will be observed on next acquire.
        """
        self._rate_limits.clear()
        self._reservations.clear()
        self._keyed_reservation_last_used.clear()
        self._keyed_rate_limit_last_used.clear()
        self._keyed_rate_limit_row_schemas.clear()
        self._pending_reservation_reclaims.clear()
        self._pending_rate_limit_reclaims.clear()
        self._pending_partition_reservation_reclaims.clear()
        self._partition_reservation_last_used.clear()
        self._queue_partition_policies.clear()
        self._keyed_reservation_heal_attempted.clear()
        self._keyed_reservation_heal_failure_logged.clear()
        self._keyed_reservation_last_eviction_scan = float("-inf")
        self._keyed_rate_limit_last_eviction_scan = float("-inf")
        self._partition_last_eviction_scan = float("-inf")
        update_keyed_reclaim_pending(0)


# A pending name is process-local evidence; peers and static owners can reuse
# the same concrete name. Delete only with all applicable proofs:
# - OWNERSHIP: an unmarked row must still have the untouched empty document.
#   State-carrying unmarked rows (static takeover or Redis fallback) are kept.
#   An unacquired static empty row may be reclaimed; no spent state is lost.
# - FRESHNESS: a state-carrying keyed row must not have advanced past $2, this
#   process's own server-side write stamp. Peer writes veto; NULL proves nothing.
# - QUOTA: the shared fleet predicate preserves partly spent fixed quotas.
# Marked freshness/quota survivors reach the fleet sweep; unmarked survivors do
# not and are retained fail-closed. jsonb_build_object() avoids format braces.
_RECLAIM_RATE_LIMIT_SLICE_DELETE_SQL_TEMPLATE = f"""\
DELETE FROM "{{schema}}".rate_limit_buckets
WHERE bucket_name = ANY($1)
  AND (state = jsonb_build_object()
       OR (keyed AND last_used_at <= $2::timestamptz))
  AND {_no_consumed_quota_sql()}
RETURNING bucket_name"""  # noqa: S608  # Why: the only interpolation is this module's own constant predicate; schema is caller-formatted from the _IDENT_RE-validated setting and the name slice and cutoff are $1/$2-bound


async def _upsert_rate_limit_bucket_row(
    pool: "asyncpg.Pool",
    schema: str,
    name: str,
    kind: str,
    *,
    keyed: bool = False,
    acquire_timeout: float | None = None,
) -> None:
    """Insert one ``rate_limit_buckets`` row (idempotent).

     Shared by :func:`sync_rate_limit_buckets` (startup bulk publish of
     statically registered primitives, ``keyed`` stays False, a static
     row is never fleet-reclaimable) and the keyed-materialization paths
     in :meth:`RateLimitRegistry._resolve_rate_limit_name` (publish on
     first acquisition and on the first pool-bearing reuse), so both
     write identical rows, the keyed paths pass the bucket's
     fleet-reclaimable mark, which is True only for PG-state-backed
     keyed buckets (see :class:`TokenBucket`'s ``keyed`` docstring).

     Uses ``ON CONFLICT DO NOTHING`` so concurrent workers and restarts
     are idempotent. The row is born with a fresh ``last_used_at`` (the
     horizon starts ticking at publish time), so a keyed bucket that is
     published but never acquired is still reclaimable after the horizon
    , the acquire path's own stamps take over from the first acquire.

    *acquire_timeout* bounds both the pool checkout and the statement wait,
    so a saturated pool or lock-waited publish surfaces as ``TimeoutError``
    to the existing caller policy (the keyed path warns and continues,
    startup sync applies ``rate_limit_sync_failure_policy``) instead of
    parking it.
    """
    require_schema(schema)

    upsert_sql = (
        f'INSERT INTO "{schema}".rate_limit_buckets (bucket_name, kind, state, updated_at, keyed, last_used_at) '  # noqa: S608
        f"VALUES ($1, $2, '{{}}'::jsonb, clock_timestamp(), $3, clock_timestamp()) "
        f"ON CONFLICT (bucket_name) DO NOTHING"
    )
    async with (
        asyncio.timeout(acquire_timeout),
        _bounded_checkout(
            pool, "upsert_rate_limit_bucket_row", acquire_timeout=acquire_timeout
        ) as conn,
    ):
        await conn.execute(upsert_sql, name, kind, keyed)


async def sync_rate_limit_buckets(
    rl_registry: RateLimitRegistry,
    pool: "asyncpg.Pool",
    *,
    schema: str = "taskq",
    acquire_timeout: float | None = None,
) -> None:
    """Publish every registered rate limit to ``rate_limit_buckets``.

    Each worker calls this at startup so the admin UI can discover
    configured buckets from PG without depending on the in-memory
    singleton being populated in the admin process.  Keyed buckets
    materialized lazily after startup are published individually by the
    acquisition path, see
    :meth:`RateLimitRegistry._resolve_rate_limit_name`.

    Uses ``ON CONFLICT DO NOTHING`` so concurrent workers and restarts are
    idempotent. Every token bucket and GCRA sliding window is published for
    admin discovery, including Redis and memory backends. Log-style sliding
    windows are skipped because their entries live in
    ``rate_limit_window_entries`` rather than ``rate_limit_buckets``.

    *acquire_timeout* bounds each pool checkout. ``None`` preserves asyncpg's
    unbounded default for embedders that manage their own bound; worker startup
    supplies ``settings.dispatcher_command_timeout``.
    """
    require_schema(schema)

    for name, prim in rl_registry.rate_limits.items():
        if isinstance(prim, TokenBucket):
            kind = "token_bucket"
        else:
            if prim.style == "gcra":
                kind = "gcra"
            else:
                continue

        await _upsert_rate_limit_bucket_row(
            pool, schema, name, kind, acquire_timeout=acquire_timeout
        )

        logger.debug(
            "rl-bucket-synced",
            bucket_name=name,
            kind=kind,
        )


registry = RateLimitRegistry()
