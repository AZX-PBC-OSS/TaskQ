"""The admin snapshot memo: one short-TTL, single-flight read cache.

The fleet-wide console surfaces (the fleet console and the insights page) ask
for the same six-read snapshot on every render and re-render on a fixed cadence,
so without sharing, N operators watching one process cost N copies of the same
archive-union aggregates per tick. This memo collapses them: one document per
``(pool, schema, surface, window, liveness, per_actor)``, reused for
:data:`FLEET_SNAPSHOT_TTL_S`, and callers that arrive while a read is in flight
wait for that read instead of starting another.

Four rules make it safe to keep on the ``app.state`` lifecycle beside the clock
and Redis caches:

* **The pool is part of the key.** One admin process can front more than one
  database, and ``TaskQ.reload_credentials()`` replaces the pool under a running
  app; an answer read through one pool must never reach a viewer reading through
  another. Entries keep the exact pool object they came from (``is``, never a
  recycled ``id()``) and a lookup through a different pool drops the stale set
  at once, so a rotation leaves neither a stale answer nor a pinned reference
  behind.
* **Failures are never cached.** A failed, timed-out, or cancelled read is the
  caller's error to see and the next caller's to retry; caching one would turn a
  transient database timeout into a TTL-long outage that reports as success.
* **A flight nobody is waiting for is cancelled.** Every waiter is shielded from
  the shared task, so one viewer's disconnect does not cancel the read the
  others are waiting on; when the refcount reaches zero it is cancelled.
* **Teardown orphans in-flight reads.** :meth:`FleetSnapshotMemo.invalidate`
  clears the cache and advances a generation, and a flight stores its answer
  only while the generation it started in is still current. A read that began in
  the lifespan that just ended therefore cannot populate the next one.

The clock is injectable because the TTL is behaviour under test.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from typing import Any, Literal

from taskq.obs import get_logger
from taskq.web._pool import BoundedPool

__all__ = [
    "FLEET_SNAPSHOT_MAX_ENTRIES",
    "FLEET_SNAPSHOT_TTL_S",
    "FleetSnapshot",
    "FleetSnapshotMemo",
    "SnapshotSurface",
]

#: The fleet-wide admin surfaces one memo serves. A document read for one
#: surface is never served to another: the two answer different documents from
#: overlapping reads, and the insights page's wait grouping is a read parameter.
type SnapshotSurface = Literal["fleet", "insights"]

logger = get_logger(__name__)

#: How long one snapshot document is served before the next caller re-reads it.
#: The fleet response reports this as ``cache_ttl_s`` beside the snapshot's age,
#: and the insights page discloses it beside the read instant, so the staleness
#: an operator is looking at is the one the server admits to.
FLEET_SNAPSHOT_TTL_S: float = 5.0

#: How many documents are retained. One admin app serves one pool over the
#: window's closed set (four members): four fleet documents, plus the insights
#: page's four windows in each wait grouping, is twelve. The bound leaves
#: headroom above that so a viewer toggling windows and groupings never evicts a
#: document another viewer is about to ask for.
FLEET_SNAPSHOT_MAX_ENTRIES: int = 16


@dataclass(frozen=True, slots=True)
class FleetSnapshot:
    """One cached snapshot document, the instant it was read, and its pool.

    The document is shared by every reader of one entry, so it is read-only by
    contract: a route copies what it serves (plus the read-time age) into a
    fresh response body and never mutates this one.

    ``pool`` is held strongly so the identity check is exact rather than a
    recycled ``id()``: an inbound pool is compared with ``is``. asyncpg's
    ``Pool`` declares ``__slots__`` without ``__weakref__``, and retention is
    bounded by the memo's own LRU.
    """

    document: dict[str, Any]
    stored_at: float
    pool: object


@dataclass(frozen=True, slots=True)
class _FleetFacts:
    """The facts one document answers for: what a cache hit is keyed by."""

    schema: str
    surface: SnapshotSurface
    window: str
    worker_liveness_seconds: int
    per_actor: bool


@dataclass(frozen=True, slots=True)
class _FleetFlightKey:
    """One in-flight read: the facts, the pool, and the lifespan it began in."""

    generation: int
    pool_id: int
    facts: _FleetFacts


@dataclass(slots=True)
class _FleetFlight:
    """One shared in-flight read and the callers currently waiting on it."""

    task: asyncio.Task[FleetSnapshot]
    pool: object
    waiters: int = 0
    observed: bool = False


def _log_abandoned_failure(
    task: asyncio.Task[Any],
    *,
    schema: str,
    surface: SnapshotSurface,
    window: str,
) -> None:
    """Retrieve an abandoned flight's outcome, logging any real failure once.

    When every waiter cancels before receiving the flight's result or error,
    nobody awaits the task afterwards. Retrieving ``task.exception()`` avoids
    asyncio's GC-time "Task exception was never retrieved" warning while
    keeping real read failures visible in structured logs.
    """
    try:
        exc = task.exception()
    except asyncio.CancelledError:
        return
    if exc is not None:
        logger.warning(
            "fleet-snapshot-abandoned-read-failed",
            schema=schema,
            surface=surface,
            window=window,
            error_type=type(exc).__name__,
            error=repr(exc),
            exc_info=exc,
        )


class FleetSnapshotMemo:
    """Short-TTL single-flight sharing of the admin's fleet-wide snapshot reads.

    One instance belongs to one admin app (see :class:`~taskq.web.admin.AdminBundle`):
    sharing a document between two apps in one process would hand one host's
    operators another host's database.
    """

    __slots__ = ("_clock", "_entries", "_generation", "_inflight", "_max_entries", "_ttl_seconds")

    def __init__(
        self,
        *,
        ttl_seconds: float = FLEET_SNAPSHOT_TTL_S,
        max_entries: int = FLEET_SNAPSHOT_MAX_ENTRIES,
        clock: Callable[[], float],
    ) -> None:
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        self._clock = clock
        self._generation = 0
        self._entries: OrderedDict[_FleetFacts, FleetSnapshot] = OrderedDict()
        self._inflight: dict[_FleetFlightKey, _FleetFlight] = {}

    @property
    def ttl_seconds(self) -> float:
        """Configured freshness bound for cached snapshots, in seconds."""
        return self._ttl_seconds

    def invalidate(self) -> None:
        """Drop every cached document and orphan any in-flight read.

        The generation advance is the half that outlives this call: an answer
        that finishes after it belongs to the lifespan that ended, so it is
        never stored. In-flight reads are not cancelled here, because their
        waiters (requests of the ending lifespan) own their own cancellation.
        """
        self._generation += 1
        self._entries.clear()
        self._inflight.clear()

    async def snapshot(
        self,
        pool: BoundedPool,
        *,
        schema: str,
        window: str,
        worker_liveness_seconds: int,
        load: Callable[[BoundedPool], Awaitable[dict[str, Any]]],
        surface: SnapshotSurface = "fleet",
        per_actor: bool = False,
    ) -> tuple[dict[str, Any], float]:
        """The document for these facts, and its age in seconds.

        A fresh entry is served directly; otherwise the caller joins (or starts)
        the one in-flight read for those facts. ``load`` is the read itself,
        passed in so this module stays free of SQL and of the documents' shape.
        """
        facts = _FleetFacts(
            schema=schema,
            surface=surface,
            window=window,
            worker_liveness_seconds=worker_liveness_seconds,
            per_actor=per_actor,
        )
        raw_pool = pool.pool
        cached = self._fresh(raw_pool, facts)
        if cached is not None:
            return cached.document, self._age(cached)

        key = _FleetFlightKey(generation=self._generation, pool_id=id(raw_pool), facts=facts)
        flight = self._inflight.get(key)
        # A flight leaves the table before its task completes, on success and on
        # cancellation alike, so a flight found here is still wanted; the pool
        # identity is re-checked because two pools can share a recycled id().
        if flight is None or flight.pool is not raw_pool:
            flight = self._start(key, pool, raw_pool, load)
        flight.waiters += 1
        try:
            snapshot = await asyncio.shield(flight.task)
            flight.observed = True
        except Exception:
            flight.observed = True
            raise
        finally:
            flight.waiters -= 1
            if flight.waiters == 0 and not flight.observed:
                # Nobody is waiting for this answer any more: stop advertising
                # it before requesting cancellation so a caller arriving before
                # cancellation lands cannot join a doomed task. Retrieve any
                # abandoned failure once instead of letting asyncio warn at GC.
                current = self._inflight.get(key)
                if current is flight:
                    del self._inflight[key]
                log_failure = partial(
                    _log_abandoned_failure,
                    schema=facts.schema,
                    surface=facts.surface,
                    window=facts.window,
                )
                if not flight.task.done():
                    flight.task.add_done_callback(log_failure)
                    flight.task.cancel()
                else:
                    log_failure(flight.task)
        return snapshot.document, self._age(snapshot)

    def _start(
        self,
        key: _FleetFlightKey,
        pool: BoundedPool,
        raw_pool: object,
        load: Callable[[BoundedPool], Awaitable[dict[str, Any]]],
    ) -> _FleetFlight:
        """Begin the shared read for *key* and register it as the one to join."""
        task: asyncio.Task[FleetSnapshot] = asyncio.ensure_future(
            self._load(key, pool, raw_pool, load)
        )
        flight = _FleetFlight(task=task, pool=raw_pool)
        self._inflight[key] = flight
        return flight

    async def _load(
        self,
        key: _FleetFlightKey,
        pool: BoundedPool,
        raw_pool: object,
        load: Callable[[BoundedPool], Awaitable[dict[str, Any]]],
    ) -> FleetSnapshot:
        """Run one shared read, then store it only if this lifespan still owns it."""
        try:
            document = await load(pool)
        finally:
            # De-register before the task completes, so a later caller never
            # joins a finished (or cancelled) flight. No await sits between this
            # and completion, so the table and the task cannot disagree.
            current = self._inflight.get(key)
            if current is not None and current.task is asyncio.current_task():
                del self._inflight[key]
        snapshot = FleetSnapshot(document=document, stored_at=self._clock(), pool=raw_pool)
        if key.generation == self._generation:
            self._store(key.facts, snapshot)
        return snapshot

    def _fresh(self, raw_pool: object, facts: _FleetFacts) -> FleetSnapshot | None:
        """The cached document for *facts*, if it is fresh and from this pool."""
        if any(entry.pool is not raw_pool for entry in self._entries.values()):
            # The first lookup through a rotated pool drops the whole stale set,
            # even when this particular fact set was never cached. Otherwise old
            # entries survive beside new ones and a later rotation check evicts
            # a valid document from the new pool too.
            self._entries.clear()
        entry = self._entries.get(facts)
        if entry is None:
            return None
        if self._clock() - entry.stored_at >= self._ttl_seconds:
            return None
        self._entries.move_to_end(facts)
        return entry

    def _store(self, facts: _FleetFacts, snapshot: FleetSnapshot) -> None:
        """Cache one document, evicting the least recently used beyond the bound."""
        self._entries[facts] = snapshot
        self._entries.move_to_end(facts)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def _age(self, snapshot: FleetSnapshot) -> float:
        """Seconds since *snapshot* was read, floored at zero.

        Computed at read time rather than stored, so a cached document is served
        to concurrent readers without ever being mutated.
        """
        return max(0.0, self._clock() - snapshot.stored_at)
