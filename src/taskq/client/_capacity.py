"""TTL-bounded client-side snapshot of stored ``actor_config`` capacity.

Under the default ``capacity_owner="operator"``, ``max_pending`` is
operator-owned once an ``actor_config`` row exists: a non-NULL stored value is
authoritative and the ``@actor(max_pending=...)`` literal is only the seed.
Under ``capacity_owner="code"``, worker startup converges an explicitly
declared ``max_pending`` (numeric ``N`` writes ``N``; explicit ``None`` clears
the stored column to SQL ``NULL``) while an omitted ``max_pending`` (``UNSET``)
preserves whatever cap is currently stored (see ``taskq/worker/startup.py``).
Either way, the enqueue path needs the stored value, but ``enqueue()`` is a hot
path and must not pay a query per call (the ``max_pending`` count check itself
already costs one query when a limit is in play).

:class:`ActorCapacityCache` is the deliberate compromise: one small
whole-table read (``SELECT actor, queue, max_pending, default_priority,
actor_tags FROM actor_config``, one row per actor) is cached in-process and
reused for up to ``ttl`` seconds when the backend implements
``get_actor_snapshots``. A custom backend that does not implement
``get_actor_snapshots`` falls back to ``get_actor_max_pending`` plus the
optional ``get_actor_queues`` under ``actor_defaults="literal"``; under
``actor_defaults="stored"`` enqueue paths fail fast with ``TypeError`` at
first use because stored actor defaults cannot be read.
Consequences, all by design:

* **Bounded staleness.** An operator change via
  ``taskq actor-config set --max-pending`` is invisible to a given
  client process for at most ``ttl`` seconds (default 5). Dispatch-side
  capacity (``max_concurrent``) has no such window, the dispatch query
  re-reads the table every cycle, which is why only ``max_pending``
  needs this cache.
* **Bounded cost.** At most one refresh query per ``ttl`` per process,
  regardless of enqueue rate; concurrent enqueues share a single
  refresh (single-flight lock).
* **Bounded wait.** The refresh read is wrapped in
  ``asyncio.wait_for(..., read_timeout)`` (default 2s). Without it, an
  exhausted backend pool would block the read, and, because the read
  runs under the single-flight lock, every other enqueue in the process
  behind it, indefinitely. A timeout becomes an ordinary refresh
  failure and takes the fail-open path below.
* **Fail-open to the code literal (capacity and defaults); fail-closed for
  strict queue resolution.** A failed refresh logs a warning and capacity or
  defaults lookups fall back to the last good snapshot (or the ``@actor``
  literal if none), retrying no sooner than ``ttl`` so a sick database never
  turns into a per-enqueue failing query storm. Strict omitted-queue resolution
  (:meth:`~ActorCapacityCache.resolve_actor_queue`) deliberately fails closed
  with :class:`~taskq.exceptions.ActorQueueResolutionUnavailableError` when the
  latest queue snapshot refresh failed or is unavailable, rather than routing
  onto a potentially retired declared queue.
* **Explicit invalidation.** :meth:`invalidate` drops the snapshot so
  the next read refreshes immediately (tests, and operator tooling that
  knows it just changed the table). An epoch counter makes this safe
  against a refresh already in flight: a read that started before the
  invalidation is discarded on completion instead of re-stamping the
  pre-invalidation snapshot for another full TTL.
* **Fail-fast on contract drift.** The first capacity resolution
  requires the backend to implement ``get_actor_max_pending``
  (``BACKEND_PROTOCOL_VERSION`` 3) and, under ``actor_defaults="stored"``,
  the folded ``get_actor_snapshots`` read, raising ``TypeError`` if
  either is missing. A backend built against an older protocol would
  otherwise hit ``AttributeError`` inside the fail-open handler on every
  refresh and silently enforce code literals forever, exactly the silent
  drift the protocol version exists to prevent. The check fires once at
  first *use* (cached), not at construction, so partial backend doubles
  that never exercise the enqueue path are unaffected.

Resolution rule (shared by every enqueue path), given the stored value,
the ``@actor`` literal, and an optional per-call ``max_pending=``
argument:

1. A non-NULL **stored** value wins over the literal, the operator's
   cap is authoritative and can both loosen and tighten it ("no row"
   and "row with NULL" both fall through to the literal; clearing an
   override reverts to the code default, exactly like ``result_ttl``).
2. An explicit **per-call** argument is always honored in the tightening
   direction and never weakened: with a stored cap the effective limit is
   ``min(stored, per_call)``, a caller shedding load must not be
   widened by an operator override. Against the *literal* (no stored
   value) the per-call argument wins outright, in both directions ,
   actor code may loosen its own declaration; that is the historical
   behavior. Against the *stored* value it may not: the operator cap is
   a fleet ceiling no code path can raise.

This deliberately differs from ``max_concurrent``, where a stored NULL
means *unlimited*: the dispatch SQL cannot see the code literal, while
this resolver can.
"""

import asyncio
import math
import time
from collections.abc import Coroutine, Iterable, Sequence
from dataclasses import replace
from typing import Any, Protocol, cast

import structlog

from taskq._tags import validate_and_dedup_tags
from taskq.backend._protocol import (
    BACKEND_PROTOCOL_VERSION,
    ActorSnapshot,
    Backend,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: folded snapshots must satisfy the same queue contract as actor declarations and enqueue args.
)
from taskq.constants import check_priority_domain
from taskq.exceptions import ActorQueueResolutionUnavailableError, UnknownQueueError
from taskq.obs import record_capacity_refresh_failure
from taskq.settings import ActorDefaultsMode, validate_actor_defaults_mode

__all__ = [
    "DEFAULT_CAPACITY_CACHE_TTL",
    "DEFAULT_CAPACITY_READ_TIMEOUT",
    "ActorCapacityCache",
    "tighten_max_pending",
]


class _ActorCapSpec(Protocol):
    """Minimal actor-ref surface needed to resolve a batch's per-actor caps."""

    @property
    def name(self) -> str: ...

    @property
    def queue(self) -> str: ...

    @property
    def max_pending(self) -> int | None: ...


def tighten_max_pending(current: int | None, candidate: int | None) -> int | None:
    """Return the stricter of two optional ``max_pending`` caps."""
    if current is None:
        return candidate
    if candidate is None:
        return current
    return min(current, candidate)


logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


class _ActorQueueReader(Protocol):
    """The OPTIONAL backend capability the unserved-queue note reads.

    ``get_actor_max_pending`` is protocol v3's pinned read (its absence
    is a hard ``TypeError`` at first use); ``get_actor_queues`` is the
    staged, optional sibling — detected by attribute, so backends built
    before it existed (and test doubles) keep working with the note
    simply off. The protocol types the BOUND METHOD that ``getattr``
    retrieves, so the call is ``reader()``."""

    def __call__(self) -> Coroutine[Any, Any, dict[str, str]]: ...


class _ActorSnapshotReader(Protocol):
    """The folded whole-table read delivered by ``get_actor_snapshots``."""

    def __call__(self) -> Coroutine[Any, Any, dict[str, ActorSnapshot]]: ...


def _validated_actor_rows(value: object) -> dict[str, int | None]:
    """Validate a legacy ``get_actor_max_pending`` payload before caching."""
    if not isinstance(value, dict):
        raise TypeError(
            f"get_actor_max_pending returned {type(value).__name__}, expected dict[str, int | None]"
        )
    rows: dict[str, int | None] = {}
    for actor, cap in cast("dict[object, object]", value).items():
        if not isinstance(actor, str) or (cap is not None and type(cap) is not int):
            raise TypeError("get_actor_max_pending returned a malformed mapping entry")
        if cap is not None and cap < 0:
            raise ValueError(f"get_actor_max_pending returned negative max_pending for {actor!r}")
        rows[actor] = cap
    return rows


def _validated_actor_queues(value: object) -> dict[str, str]:
    """Validate a legacy ``get_actor_queues`` payload before caching."""
    if not isinstance(value, dict):
        raise TypeError(
            f"get_actor_queues returned {type(value).__name__}, expected dict[str, str]"
        )
    queues: dict[str, str] = {}
    for actor, queue in cast("dict[object, object]", value).items():
        if not isinstance(actor, str) or type(queue) is not str:
            raise TypeError("get_actor_queues returned a malformed mapping entry")
        queues[actor] = queue
    return queues


def _validated_actor_snapshots(value: object) -> dict[str, ActorSnapshot]:
    """Validate a folded ``get_actor_snapshots`` payload before caching."""
    if not isinstance(value, dict):
        raise TypeError(
            f"get_actor_snapshots returned {type(value).__name__}, expected dict[str, ActorSnapshot]"
        )
    snapshots: dict[str, ActorSnapshot] = {}
    for actor, snapshot in cast("dict[object, object]", value).items():
        if not isinstance(actor, str):
            raise TypeError("get_actor_snapshots returned a non-string actor key")
        if not isinstance(snapshot, ActorSnapshot):
            raise TypeError(
                f"get_actor_snapshots returned {type(snapshot).__name__} for {actor!r}, "
                "expected ActorSnapshot"
            )
        queue: object = snapshot.queue
        max_pending: object = snapshot.max_pending
        default_priority: object = snapshot.default_priority
        actor_tags: object = snapshot.actor_tags
        if type(queue) is not str:
            raise TypeError(f"get_actor_snapshots returned a non-string queue for {actor!r}")
        if max_pending is not None and type(max_pending) is not int:
            raise TypeError(f"get_actor_snapshots returned a non-int max_pending for {actor!r}")
        if default_priority is not None and type(default_priority) is not int:
            raise TypeError(
                f"get_actor_snapshots returned a non-int default_priority for {actor!r}"
            )
        if actor_tags is not None and (
            type(actor_tags) is not tuple
            or any(type(tag) is not str for tag in cast("tuple[object, ...]", actor_tags))
        ):
            raise TypeError(f"get_actor_snapshots returned non-tuple actor_tags for {actor!r}")
        # Type-correct but domain-invalid values are malformed too: caching
        # them would make a later enqueue raise or bypass tag validation
        # instead of taking this read's fail-open path.
        _validate_queue_name(queue)
        if max_pending is not None and max_pending < 0:
            raise ValueError(f"get_actor_snapshots returned negative max_pending for {actor!r}")
        if default_priority is not None:
            check_priority_domain(
                default_priority, what=f"get_actor_snapshots default_priority for {actor!r}"
            )
        if actor_tags is not None:
            normalized_tags = validate_and_dedup_tags(
                actor_tags, what=f"get_actor_snapshots actor_tags for {actor!r}"
            )
            if normalized_tags != actor_tags:
                snapshot = replace(snapshot, actor_tags=normalized_tags)
        snapshots[actor] = snapshot
    return snapshots


DEFAULT_CAPACITY_CACHE_TTL: float = 5.0
"""Seconds a snapshot is reused before the next read refreshes it."""

DEFAULT_CAPACITY_READ_TIMEOUT: float = 2.0
"""Seconds a single refresh read may take before its outcome is recorded.

Aligned with the 2s ``command_timeout`` the worker uses for heartbeat
writes (``taskq/worker/deps.py``): long enough for a healthy small
whole-table read, short enough that an exhausted pool cannot hold the
single-flight lock indefinitely. Capacity reads then fail open; strict
queue resolution fails closed.
"""


class ActorCapacityCache:
    """TTL-bounded snapshot of ``actor_config`` for one backend.

    Carries stored ``max_pending``, queue assignments, and (when the backend
    implements the folded read) actor defaults. One instance per client
    process (``JobsClient`` owns one; ``SubJobEnqueuer`` accepts one or builds
    its own). Not shared across threads or event loops, the owning client's
    loop drives it.
    """

    def __init__(
        self,
        backend: Backend,
        *,
        ttl: float = DEFAULT_CAPACITY_CACHE_TTL,
        read_timeout: float = DEFAULT_CAPACITY_READ_TIMEOUT,
        queues_strict: bool = False,
        env_queues: Sequence[str] | None = None,
        actor_defaults: ActorDefaultsMode = "literal",
    ) -> None:
        if ttl < 0:
            raise ValueError(f"capacity cache ttl must be >= 0, got {ttl!r}")
        if read_timeout <= 0 or not math.isfinite(read_timeout):
            raise ValueError(
                f"capacity cache read_timeout must be a positive finite number, got {read_timeout!r}"
            )
        self._backend = backend
        self._ttl = ttl
        self._read_timeout = read_timeout
        self._actor_defaults: ActorDefaultsMode = validate_actor_defaults_mode(actor_defaults)
        # Strict queue-name validation (TASKQ_QUEUES_STRICT): when True,
        # the unserved-queue verdict below refuses (UnknownQueueError)
        # instead of warning. One knob, one predicate, no parallel
        # validation path: every enqueue arm already consults
        # maybe_warn_unserved_queue, so strict rides the exact seam the
        # note rides.
        self._queues_strict = queues_strict
        # The second source of the two-source rule: the deploying
        # process's own declared queue set (TASKQ_QUEUES, when its
        # settings carry one — a web process loading the base settings
        # has none, the snapshot-only corner). None means absent; a
        # refusal requires the queue to miss both sources.
        self._env_queues: frozenset[str] | None = (
            frozenset(env_queues) if env_queues is not None else None
        )
        self._rows: dict[str, int | None] = {}
        # Actor name -> queue assignment from the same actor_config table,
        # refreshed on the same TTL cadence when the backend implements the
        # optional get_actor_queues read (None: no snapshot, the
        # unserved-queue note stays off — see maybe_warn_unserved_queue).
        self._queues: dict[str, str] | None = None
        # The folded actor_config snapshot when the backend implements
        # get_actor_snapshots; empty while cold or after invalidation.
        self._snapshots: dict[str, ActorSnapshot] = {}
        # queue -> monotonic timestamp of the last unserved-queue warning,
        # the warn-once-per-TTL state maybe_warn_unserved_queue reads.
        self._unserved_warned_at: dict[str, float] = {}
        self._refreshed_at: float | None = None
        # Monotonic timestamp of the last refresh that actually succeeded,
        # distinct from _refreshed_at (which also stamps on failure to
        # bound the retry rate): a sustained-failure regime keeps the
        # retry stamp fresh while the data grows arbitrarily old. The
        # backpressure read's cap_age_seconds reports this — the stale-
        # as-fresh mode (a verdict saying "1s old" over data 10 TTLs old)
        # is the lie the age field exists to prevent.
        self._last_success_at: float | None = None
        # True once a refresh has succeeded and been stored, independent
        # of row count, because a successful read of an empty
        # actor_config table is still a snapshot (see _refresh).
        self._has_snapshot = False
        # Latest queue-snapshot refresh outcome, separate from the fail-open
        # capacity data: strict stored-queue resolution must fail closed when
        # the latest refresh failed instead of serving a possibly retired
        # queue. _last_queue_refresh_error preserves the failure cause.
        self._last_queue_refresh_ok = False
        self._last_queue_refresh_error: BaseException | None = None
        self._epoch = 0
        self._lock = asyncio.Lock()
        self._backend_checked = False

    @property
    def actor_defaults(self) -> ActorDefaultsMode:
        """The configured actor-defaults source mode (``literal`` or ``stored``)."""
        return self._actor_defaults

    def _stale(self) -> bool:
        return self._refreshed_at is None or (time.monotonic() - self._refreshed_at) >= self._ttl

    async def _refresh(self) -> None:
        if not self._stale():
            return
        async with self._lock:
            if not self._stale():
                return  # another task refreshed while we waited
            epoch = self._epoch
            rows: dict[str, int | None] = {}
            snapshots: dict[str, ActorSnapshot] = {}
            queues: dict[str, str] = {}
            via_snapshots = False
            snapshot_reader = getattr(self._backend, "get_actor_snapshots", None)
            has_snapshot_reader = callable(snapshot_reader)
            try:
                # wait_for bounds the whole read, pool acquisition
                # included. Without it an exhausted pool blocks here
                # (asyncpg acquire has no default timeout) while the lock
                # is held, stacking up every enqueue in the process.
                if has_snapshot_reader:
                    reader = cast("_ActorSnapshotReader", snapshot_reader)
                    value = await asyncio.wait_for(reader(), timeout=self._read_timeout)
                    snapshots = _validated_actor_snapshots(value)
                    rows = {actor: snap.max_pending for actor, snap in snapshots.items()}
                    queues = {actor: snap.queue for actor, snap in snapshots.items()}
                    via_snapshots = True
                else:
                    raw_rows = await asyncio.wait_for(
                        self._backend.get_actor_max_pending(), timeout=self._read_timeout
                    )
                    rows = _validated_actor_rows(raw_rows)
            except Exception as exc:
                # Fail-open: keep the last good snapshot (or empty → the
                # caller's literal). Stamping refreshed_at bounds the
                # retry rate to 1/ttl so a sick backend is not queried
                # on every enqueue.
                #
                # Why a metric and not just this log: a load-shedding gate that
                # relaxes precisely when the backend is degraded needs a signal
                # an operator can alert on. `has_snapshot=False` is the
                # materially worse case -- no refresh has ever succeeded, so
                # there is no stored data at all and every enqueue enforces
                # the @actor literal instead of the operator's tightened
                # max_pending, for a full TTL at a time, indefinitely while
                # the backend stays sick. It is tracked separately from the
                # row count because a successful read of an empty
                # actor_config table is a snapshot too: failing that reads
                # as stale-serving, not as degraded-to-literal.
                if epoch == self._epoch:
                    self._last_queue_refresh_ok = False
                    self._last_queue_refresh_error = exc
                if not has_snapshot_reader and epoch == self._epoch:
                    # The legacy queue read is independent of the optional
                    # capacity read: strict queue resolution can still be
                    # answered when only get_actor_max_pending failed.
                    await self._refresh_queues(epoch)
                has_snapshot = self._has_snapshot
                record_capacity_refresh_failure(has_snapshot=has_snapshot)
                logger.warning(
                    "actor-capacity-cache-refresh-failed",
                    error_class=type(exc).__name__,
                    error=str(exc),
                    has_snapshot=has_snapshot,
                    degraded_to_literal=not has_snapshot,
                    actor_defaults=self._actor_defaults,
                    ttl_seconds=self._ttl,
                )
            else:
                if not via_snapshots and epoch == self._epoch:
                    # Legacy v3 capability-less double under literal mode: the
                    # optional queue read rides the same refresh cadence. Do
                    # not publish capacity state until this await has also
                    # passed the invalidation epoch check below.
                    await self._refresh_queues(epoch)
                if epoch == self._epoch:
                    self._rows = rows
                    self._has_snapshot = True
                    # The success stamp, distinct from the retry-bounding
                    # stamp below: the read-side age reports this, so a
                    # sustained-failure regime shows the data's real age
                    # instead of reading stale as fresh.
                    self._last_success_at = time.monotonic()
                    if via_snapshots:
                        self._snapshots = snapshots
                        self._queues = queues
                        self._last_queue_refresh_ok = True
                        self._last_queue_refresh_error = None
                    else:
                        # Actor defaults are never consulted from the legacy
                        # snapshot in literal mode.
                        self._snapshots = {}
            if epoch != self._epoch:
                # invalidate() fired while the read was in flight: the
                # result may predate the change the caller wanted
                # re-read. Do not stamp, the next read refreshes.
                return
            self._refreshed_at = time.monotonic()

    async def _refresh_queues(self, epoch: int) -> None:
        """Refresh the legacy queue snapshot and record its latest outcome.

        ``get_actor_queues`` is an OPTIONAL backend capability: a backend
        built against an older protocol (or a test double) simply does not
        carry the method, and the unserved-queue note stays off for that
        backend (silent by design, the same staged-protocol shape
        ``get_actor_max_pending`` itself had before version 3 pinned it).
        A backend that HAS the method but whose read fails keeps capacity
        and advisory reads on their last good data and warns once per TTL.
        Strict queue resolution instead refuses using the recorded failure.
        """
        reader = cast("_ActorQueueReader | None", getattr(self._backend, "get_actor_queues", None))
        if reader is None:
            self._queues = None
            if epoch == self._epoch:
                self._last_queue_refresh_ok = False
                self._last_queue_refresh_error = None
            return
        try:
            raw_queues = await asyncio.wait_for(reader(), timeout=self._read_timeout)
            # Reject the whole malformed payload before it can reach strict
            # queue validation or the backpressure read on the hot path.
            queues = _validated_actor_queues(raw_queues)
        except Exception as exc:
            self._queues = None
            if epoch == self._epoch:
                self._last_queue_refresh_ok = False
                self._last_queue_refresh_error = exc
            logger.warning(
                "actor-queue-snapshot-refresh-failed",
                error_class=type(exc).__name__,
                error=str(exc),
                ttl_seconds=self._ttl,
            )
            return
        if epoch == self._epoch:
            self._queues = queues
            self._last_queue_refresh_ok = True
            self._last_queue_refresh_error = None

    def maybe_warn_unserved_queue(
        self, queue: str, *, actor: str, allow_unregistered: bool = False
    ) -> None:
        """Warn — or, under strict mode, REFUSE — when no registered actor
        routes to *queue*.

        The enqueue-time half of the stranded-jobs detection: an enqueue
        onto a queue no ``actor_config`` row routes to strands the row
        (``pending`` forever, nothing dispatches it), and before this
        note NOTHING signaled at enqueue time. Zero I/O: the verdict
        reads the current in-process snapshot, the hot path pays no round
        trip for it. This is the queue-name validation seam: every
        enqueue arm (direct, the three batch arms, the sub-job fan-out
        enqueuer) consults it, so the strict branch below covers them all
        through one predicate — no parallel validation path exists.

        **The strict branch** (``queues_strict=True``, the
        ``TASKQ_QUEUES_STRICT`` knob): an unknown queue raises
        :class:`~taskq.exceptions.UnknownQueueError` instead of warning —
        before any backend write, so the orphaned message is never
        stored. the ASYMMETRY DOCTRINE, the verdict's spine: over-
        rejection is strictly worse than over-permission, so refusals
        require positive two-source evidence and every ambiguous state
        resolves to ALLOW + advisory —

        * an EMPTY snapshot (no worker ever started, the first-deploy
          state) carries zero evidence of stranding: the check disables
          itself, the note stays the advisory, the submit is accepted;
        * an UNAVAILABLE snapshot (read failure, capability-less
          backend) never refuses — the fail-open guards at the top own
          it, the refresh-failure event carries the diagnosis (pinned by
          the strict twins of test_refresh_failure_fails_open);
        * a queue the process's env set (``TASKQ_QUEUES``) declares but
          the snapshot lacks is a NEW queue mid-deploy — allowed through
          the registration lag, the note stays the advisory;
        * the TTL window (a queue registered seconds ago) is disclosed
          in the refusal message when one finally fires — and it fires
          only when both sources miss.

        The judged sets are the registered queue assignments (fleet-wide
        ``actor_config`` DB truth, readable without actor registration —
        the split-deployment constraint: the client process validates
        against configuration, never a registry) and, when the process's
        settings carry one, its own declared set.

        ``allow_unregistered`` is the per-submit escape: it skips the
        REFUSAL for this call (a genuinely dynamic queue name no
        registration can predict) while the NOTE below still fires, so a
        typo stays visible even on an escaped call. With strict off the
        flag changes nothing.

        The TASKQ_QUEUES corner (a worker consuming a queue via
        ``--queues``/``TASKQ_QUEUES`` that no stored assignment routes)
        reads as unserved here when the process declares no env set of
        its own — the predicate is the stored-assignment set, and the
        client cannot see workers' consumed-queue lists; the message
        states only what was tested (no registered assignment routes the
        queue) and names the deploy-order protection (workers before
        clients for new queues) and the escapes, so the corner is
        self-explaining instead of asserting a stranded row that does
        not exist.

        Non-strict (the default): warn-once per queue per ``ttl`` window
        (the stranded sweep's non-set doctrine: a condition that starts
        small and grows must keep re-warning, but a hot producer
        enqueuing thousands of rows onto one typo'd queue must not flood
        the log). Under strict the refusal replaces the warn; the
        warn-once bookkeeping is untouched (the exception propagates).
        """
        if not self._has_snapshot or self._queues is None:
            return
        served = queue in self._queues.values()
        if served:
            return
        if self._queues_strict and not allow_unregistered:
            # over-rejection is strictly worse than over-permission — every
            # ambiguous state resolves to allow + advisory; a refusal requires
            # positive two-source evidence. 1. the empty-snapshot rule: an
            # empty snapshot (no worker has ever started, the first-deploy
            # state) carries zero evidence of stranding — the check disables
            # itself (the note below stays the advisory) and never refuses. 2.
            # the two-source rule: refuse only when the queue misses both the
            # fleet's registered assignments and the process's own declared set
            # (TASKQ_QUEUES, when it carries one). A queue env-declared but
            # snapshot-absent is a new queue mid-deploy — allowed through the
            # registration lag (the note stays the advisory until the
            # assignment registers). 3. An unavailable snapshot (read failure,
            # capability-less backend) never refuses — the guards at the top
            # failed open long before this line.
            if not self._queues:
                pass  # empty snapshot: fall through to the note, never refuse
            elif self._env_queues is not None and queue in self._env_queues:
                pass  # env-declared: mid-deploy registration lag, allowed
            else:
                # Both sources missed — positive evidence of stranding.
                # The judged sets and the TTL bound are all named; the
                # fix is obvious from the message alone.
                raise UnknownQueueError(
                    [queue],
                    sorted(set(self._queues.values())),
                    actor=actor,
                    snapshot_is_ttl_bounded=True,
                    env_queues=sorted(self._env_queues) if self._env_queues else None,
                )
        now = time.monotonic()
        last = self._unserved_warned_at.get(queue)
        if last is not None and (now - last) < self._ttl:
            return
        self._unserved_warned_at[queue] = now
        logger.warning(
            "enqueue-unserved-queue",
            kind="enqueue_unserved_queue",
            actor=actor,
            queue=queue,
            reason="no registered actor_config row routes this queue to any actor; "
            "unless a worker consumes this queue via --queues/TASKQ_QUEUES, the "
            "job stays unserved until an actor whose queue is this name is "
            "registered on a worker (snapshot is TTL-bounded, a worker registered "
            "seconds ago may not be in it yet)",
        )

    async def refresh(self) -> None:
        """Refresh the snapshot if stale; never raises.

        The read-side entry point (the backpressure read warms the
        snapshot through this before peeking): the same single-flight,
        TTL-bounded, fail-open refresh every enqueue pays. At most one
        small whole-table read runs per ``ttl`` per process; a failed,
        timed-out, or unsupported read keeps the last good snapshot (or
        none) and logs its warning at the 1/ttl rate so advisory
        backpressure checks never raise on missing backend methods. The
        queue-assignment snapshot rides the folded read, or the optional
        legacy ``get_actor_queues`` read when ``get_actor_snapshots`` is
        absent.
        """
        await self._refresh()

    async def resolve_actor_queue(self, actor: str, literal_queue: str) -> str:
        """Resolve *actor*'s stored queue, failing closed when unavailable.

        Returns the stored ``actor_config.queue`` when present. Returns
        *literal_queue* only when the latest queue snapshot refresh succeeded
        and the actor has no stored row yet (a rolling deploy where workers
        have not registered, or the in-memory backend). Raises
        :class:`~taskq.exceptions.ActorQueueResolutionUnavailableError` when
        the latest refresh failed, no successful queue snapshot exists, or the
        backend exposes neither ``get_actor_snapshots`` nor
        ``get_actor_queues``. A failed refresh's cause rides ``__cause__``.
        """
        await self._refresh()
        if not self._last_queue_refresh_ok:
            cause = self._last_queue_refresh_error
            reason = (
                "the latest actor_config queue snapshot refresh failed"
                if cause is not None
                else "no successful actor_config queue snapshot is available"
            )
            error = ActorQueueResolutionUnavailableError(actor=actor, reason=reason)
            if cause is not None:
                raise error from cause
            raise error
        queues = self._queues
        if queues is not None and actor in queues:
            return queues[actor]
        return literal_queue

    def snapshot_age(self) -> float | None:
        """How old the CURRENT snapshot's DATA is, in seconds, zero I/O, never raises.

        Computed from the last refresh that actually SUCCEEDED — not from
        the retry-bounding stamp (which also fires on failures, so a
        sustained-failure regime would otherwise report a fresh-looking
        age over arbitrarily old data, the stale-as-fresh mode). ``None``
        when no refresh has EVER succeeded — then the read-side verdict
        is ``unknown`` with its reason and the age's absence is part of
        the same honest story. The clock is the same monotonic one
        :meth:`_refresh` reads, so the age is reliable across system-
        clock steps.
        """
        if self._last_success_at is None:
            return None
        return max(0.0, time.monotonic() - self._last_success_at)

    def peek_queue_caps(self, queue: str) -> dict[str, int | None] | None:
        """The routing actors for *queue* and their stored caps, from the
        CURRENT snapshot — zero I/O, no refresh, no lock, never raises.

        Returns ``None`` when no snapshot is available (no successful
        refresh yet, or a capability-less backend's optional queue read is
        absent or failed) — the caller's fail-open posture reads that as the
        backpressure snapshot's
        ``unknown`` state, never a fabricated verdict. Returns an EMPTY
        dict when the snapshot is live but no ``actor_config`` row
        routes *queue* (the unserved-queue corner,
        :meth:`maybe_warn_unserved_queue`'s predicate). Otherwise the
        routing actor names mapped to their STORED ``max_pending``:
        present with an ``int`` (the operator's cap), ``None`` when the
        row is absent or its column is NULL — both fall back to the
        ``@actor`` literal, which this process cannot see, the caller
        reads that as ``unknown`` for the cap half.

        Why a sync peek: the same shape as :meth:`peek_max_pending` —
        the verdict composes the queue's depth against this cap with no
        I/O of its own; the caller warms the snapshot with one
        :meth:`refresh` call first.
        """
        if not self._has_snapshot or self._queues is None:
            return None
        return {
            actor: self._rows.get(actor)
            for actor, routed in self._queues.items()
            if routed == queue
        }

    async def effective_max_pending(
        self, actor: str, literal: int | None, *, per_call: int | None = None
    ) -> int | None:
        """Return the enforced ``max_pending`` for *actor*.

        *literal* is the ``@actor(max_pending=...)`` declaration; it
        applies whenever no non-NULL stored value exists. *per_call* is
        an explicit ``max_pending=`` argument from the enqueue call
        itself: honored in the tightening direction against a stored cap
        (``min(stored, per_call)``, load-shedding callers are never
        widened), and winning outright against the literal (the
        historical behavior, actor code may loosen its own declaration,
        but never an operator's cap). See the module docstring for the
        full rule. Refreshes lazily when stale.

        Raises :class:`TypeError` if the backend does not implement
        ``get_actor_max_pending``, contract drift fails fast here, at
        first use, rather than degrading silently through the fail-open
        path (see the module docstring).
        """
        self._ensure_backend_checked()
        await self._refresh()
        return self._resolve(actor, literal, per_call)

    def peek_actor_defaults(
        self,
        actor_name: str,
        *,
        literal_priority: int,
        literal_tags: tuple[str, ...],
    ) -> tuple[int, tuple[str, ...]]:
        """Resolve *actor_name*'s effective ``(priority, tags)`` from the
        CURRENT snapshot — zero I/O, no refresh or lock. The first-use backend
        capability check may raise ``TypeError``.

        Under ``actor_defaults="literal"`` this always returns the
        declaration's own values. Under ``"stored"`` a non-NULL stored
        ``default_priority`` (including ``0``) and non-NULL stored
        ``actor_tags`` (including ``()``) win over the declaration, while
        SQL ``NULL``, a missing row, or a cold cache falls back to the
        declaration. Like :meth:`peek_max_pending`, callers warm the
        snapshot with an async resolution or :meth:`refresh` first.
        """
        self._ensure_backend_checked()
        if self._actor_defaults == "literal":
            return (literal_priority, literal_tags)
        snapshot = self._snapshots.get(actor_name)
        if snapshot is None:
            return (literal_priority, literal_tags)
        priority = (
            snapshot.default_priority if snapshot.default_priority is not None else literal_priority
        )
        tags = snapshot.actor_tags if snapshot.actor_tags is not None else literal_tags
        return (priority, tags)

    def peek_max_pending(self, actor: str, literal: int | None) -> int | None:
        """Resolve *actor*'s effective cap from the CURRENT snapshot — zero I/O,
        no refresh or lock. The first-use backend capability check may raise
        ``TypeError``.

        Why a sync variant: :meth:`JobsClient.enqueue_batch_streaming`'s
        atomic arm builds its ``EnqueueArgs`` inside a SYNC generator the
        backend consumes mid-transaction, no ``await`` is possible at
        yield time. The caller warms the snapshot with one
        :meth:`effective_max_pending` call before the generator starts
        (the same single refresh-per-call budget every other arm spends),
        and every actor the stream later introduces resolves from that
        fresh snapshot here, same values as the async method for the
        whole stream. A cold cache (never refreshed) resolves to
        *literal*: the module's documented fail-open fallback, identical
        to a refresh failure on the async path. A snapshot invalidated
        mid-stream keeps serving its last values until the next async
        resolution refreshes it, enforcement never LOOSENS mid-stream,
        it just stays bounded by the last snapshot.
        """
        self._ensure_backend_checked()
        return self._resolve(actor, literal)

    async def resolve_batch_max_pending(
        self,
        refs: Iterable[_ActorCapSpec],
        *,
        effective: dict[str, int | None] | None = None,
    ) -> dict[str, int | None]:
        """Resolve one deterministic strictest effective cap per actor name.

        When a batch contains multiple refs sharing an actor name (for
        instance, ``ActorRef.with_options(max_pending=...)`` variants), every
        ref's effective cap is resolved against the current snapshot and merged
        via :func:`tighten_max_pending` so item order never weakens capacity
        enforcement. A stored operator override in ``actor_config`` still wins
        over every declared literal because :meth:`_resolve` returns the stored
        value regardless of the ref's literal.
        """
        self._ensure_backend_checked()
        await self._refresh()
        return self.resolve_batch_max_pending_sync(refs, effective=effective)

    def resolve_batch_max_pending_sync(
        self,
        refs: Iterable[_ActorCapSpec],
        *,
        effective: dict[str, int | None] | None = None,
    ) -> dict[str, int | None]:
        """Synchronous twin of :meth:`resolve_batch_max_pending` over the current snapshot.

        Used by the atomic streaming generator, which runs mid-transaction
        after the caller has already warmed the snapshot.
        """
        self._ensure_backend_checked()
        resolved = effective if effective is not None else {}
        warned_pairs: set[tuple[str, str]] = set()
        for ref in refs:
            candidate = self.peek_max_pending(ref.name, ref.max_pending)
            if ref.name not in resolved:
                resolved[ref.name] = candidate
            else:
                resolved[ref.name] = tighten_max_pending(resolved[ref.name], candidate)
            pair = (ref.name, ref.queue)
            if pair not in warned_pairs:
                warned_pairs.add(pair)
                self.maybe_warn_unserved_queue(ref.queue, actor=ref.name)
        return resolved

    def _ensure_backend_checked(self) -> None:
        # Check at first use (cached), not per-call, this runs on the hot
        # enqueue path. For the pinned get_actor_max_pending read, hasattr
        # (not callable()) keeps auto-vivifying test doubles working; for
        # the opt-in get_actor_snapshots read, callable() also catches a
        # double that sets the attribute to None.
        if not self._backend_checked:
            if not hasattr(self._backend, "get_actor_max_pending"):
                raise TypeError(
                    f"{type(self._backend).__name__} does not implement get_actor_max_pending "
                    f"(BACKEND_PROTOCOL_VERSION {BACKEND_PROTOCOL_VERSION}). A backend built "
                    "against an older protocol would silently enforce @actor literals "
                    "forever through this cache's fail-open path, failing fast at "
                    "first use instead. Implement the method or upgrade the backend."
                )
            if self._actor_defaults == "stored" and not callable(
                getattr(self._backend, "get_actor_snapshots", None)
            ):
                raise TypeError(
                    f"{type(self._backend).__name__} does not implement get_actor_snapshots, "
                    'which is required when actor_defaults="stored" '
                    f"(BACKEND_PROTOCOL_VERSION {BACKEND_PROTOCOL_VERSION}). Stored actor "
                    "defaults cannot be read through the legacy get_actor_max_pending "
                    "surface. Implement get_actor_snapshots or set "
                    "TASKQ_ACTOR_DEFAULTS=literal."
                )
            self._backend_checked = True

    def _resolve(self, actor: str, literal: int | None, per_call: int | None = None) -> int | None:
        # The module docstring's resolution rule, as one pure function:
        # stored wins over literal; per_call tightens a stored cap and
        # supersedes the literal.
        stored = self._rows.get(actor)
        if stored is not None:
            return min(stored, per_call) if per_call is not None else stored
        return per_call if per_call is not None else literal

    def invalidate(self) -> None:
        """Drop the snapshot; the next read refreshes from the backend.

        Bumps the refresh epoch so a read already in flight is discarded
        on completion rather than re-stamping the pre-invalidation
        snapshot for another full TTL.
        """
        self._refreshed_at = None
        self._epoch += 1
        # The queue snapshot rides the same epoch: a stale assignment set
        # must not survive an explicit invalidation (an operator who just
        # registered the actor calls this to make the note go quiet now).
        self._queues = None
        self._snapshots = {}
        self._last_queue_refresh_ok = False
        self._last_queue_refresh_error = None
        self._unserved_warned_at.clear()
