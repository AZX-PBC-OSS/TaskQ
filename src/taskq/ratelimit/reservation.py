"""Concurrency reservation primitive using pre-allocated slot rows.

PG-only, no Redis fast path. Slot rows live in ``taskq.reservation_slots``;
acquisition uses a ``FOR UPDATE SKIP LOCKED`` CTE that, on the denial
branch, reports the earliest held lease's expiry as the retry hint in the
same statement. The heartbeat loop (``src/taskq/worker/heartbeat.py``)
already extends ``reservation_slots.lease_expires_at`` in the same
transaction as job locks; this module does not modify the heartbeat.

Every row-writing statement here (ensure_slots, acquire, release) also
stamps the fleet-reclaim bookkeeping on ``reservation_slots``: the
``keyed`` mark (set at materialisation by
:class:`ConcurrencyReservation`'s ``keyed`` flag) and the
``last_used_at`` staleness stamp, refreshed by the very UPDATE/INSERT
that already touches the row, coupling staleness tracking to the row
modification that drives progress. The maintenance leader's
``sweep_idle_keyed_rows`` deletes keyed rows unused past the operator
horizon, closing the residual where a keyed bucket's rows orphan when
the worker that materialised them dies (the in-process registry
bookkeeping that would otherwise name them dies with the process).

The in-memory backend (``_InMemorySlotTable``) is the unit-test substitute for
PG and mirrors the slot-row model as a ``dict[str, dict[int, _SlotState]]``
where each ``(bucket_name, slot_index)`` pair is a persistent key, matching
the PG primary key. Thread-safe via ``threading.Lock`` with ``Clock``
injection for deterministic lease expiry.
"""

import asyncio
import threading
from collections.abc import Container, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import structlog

from taskq.backend._protocol import ConnLike
from taskq.backend.clock import Clock
from taskq.constants import (
    DEFAULT_RESERVATION_BACKOFF,
    RESERVATION_RETRY_HINT_MARGIN,
    require_schema,
)
from taskq.exceptions import ReservationUnavailable

if TYPE_CHECKING:
    import asyncpg

logger = structlog.get_logger("taskq.ratelimit.reservation")

# One statement, one row set, two conflict-arm rules. The stamp rule:
# re-materialisation over rows that survived (the registry's re-resolve
# path after an idle eviction whose rows outlived the pending-reclaim
# drain, held by another worker's live leases) restarts the horizon ,
# ensure_slots' contract promises the bucket a fresh ``last_used_at``,
# and a bucket that just came back into a live registry must not read
# as idle past the horizon on staleness that predates its
# re-materialisation, or the leader tick between the ensure and the
# acquire's first stamp deletes the whole bucket out from under the
# acquiring worker. The mark rule: ``keyed = existing and EXCLUDED`` ,
# the mark may be born true (the INSERT arm) or driven to false, never
# resurrected. A keyed=false row is a static claim, and the registry's
# concrete-name collision guard is process-local: another process's
# registry can legally hold a static declaration whose concrete name
# equals this keyed ref's, and flipping those rows true would hand the
# fleet sweep a static reservation's rows (no keyed lifecycle, no heal,
# no re-materialisation, every later acquisition on that worker denies
# forever). The reverse direction stays: a static bootstrap ensure over
# former keyed rows retires the mark (never-sweep again). The conflict
# arm never touches the holder/lease columns, held state is untouched.
#
# The conflict arm's WHERE is what keeps a static bucket from churning: a
# bucket whose rows are all keyed=false and whose ensure is also static
# (the common boot path, every worker, every restart) has nothing to
# converge and no staleness to refresh (static rows are never swept), so the
# UPDATE is skipped and the table - fillfactor 70, so an update leaves a
# dead tuple behind - records no dead tuple per boot.
_ENSURE_SLOTS_SQL_TEMPLATE = """\
INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index, keyed, last_used_at)
SELECT $1, generate_series(0, $2 - 1), $3, clock_timestamp()
ON CONFLICT (bucket_name, slot_index) DO UPDATE SET
    keyed = reservation_slots.keyed AND EXCLUDED.keyed,
    last_used_at = clock_timestamp()
WHERE reservation_slots.keyed OR EXCLUDED.keyed"""

# One statement, one row, both outcomes. The acquire branch is the
# original CTE untouched except for the last_used_at stamp. The denial
# branch rides the same round trip:
# ``earliest_held`` is an aggregate (exactly one row even over zero
# matches), so the LEFT JOIN yields one row whose acquired fields are
# NULL when nothing was acquired, the Python side reads the hint off
# that row instead of issuing a second statement.
#
# The acquirability predicate below, ``job_id is NULL or
# lease_expires_at < clock_timestamp()``, is the definition of a free
# slot, and it has coupled readers: the dispatch claim's
# reservation-headroom gate (taskq/backend/_dispatch_sql.py's
# reservation_holdings / reservation_headroom CTEs) clamps an actor's
# admission to the free count of the buckets its running jobs hold,
# using this same predicate (on statement_timestamp(), the claim's
# two-clock doctrine) - though reservation_holdings counts a holder only
# when it is worker-leased (``held_by_worker_id IS NOT NULL``), since a
# durable non-worker hold is not something a claim can ever compete for;
# ``sync_slots``' statement deletes the excess rows
# it admits (``_SYNC_SLOTS_SQL_TEMPLATE``) and its in-memory twin
# (``_SlotState.is_free``) classifies the same way; and ``peek`` counts
# free rows with it. If this definition ever changes, those copies must
# change with it or the claim's damper drifts from the acquire's
# authority and a shrink's report drifts from the cap it enforces.
#
# The hint is computed server-side (``clock_timestamp()``, the same
# clock the leases are stamped with and the free-slot predicate reads)
# so app↔DB clock skew cannot stretch or shrink it. It is NULL when no
# live-held row exists, every row free but row-locked by a peer acquire
# (the skip locked case), or the anomalous held-without-lease state ,
# and the caller substitutes the flat constant. greatest clamps the
# microsecond skew between the WHERE's and the SELECT's own
# ``clock_timestamp()`` evaluations inside this one statement.
#
# The last_used_at stamp rides the acquired arm's UPDATE, the same
# statement that modifies the row also refreshes its staleness mark,
# avoiding a dedicated stamping round trip. Only the acquired row is
# stamped; the fleet reclaim sweep groups by bucket and decides on
# max(last_used_at), so one fresh slot row keeps the whole bucket
# live.
_ACQUIRE_SQL_TEMPLATE = """\
WITH free_slot AS (
    SELECT slot_index FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
      AND (job_id IS NULL OR lease_expires_at < clock_timestamp())
    ORDER BY slot_index
    LIMIT 1
    FOR UPDATE SKIP LOCKED
),
acquired AS (
    UPDATE "{schema}".reservation_slots
    SET job_id            = $2,
        held_by_worker_id = $3,
        acquired_at       = clock_timestamp(),
        lease_expires_at  = clock_timestamp() + $4 * INTERVAL '1 second',
        last_used_at      = clock_timestamp()
    WHERE (bucket_name, slot_index) IN (SELECT $1, slot_index FROM free_slot)
    RETURNING slot_index, acquired_at
),
earliest_held AS (
    SELECT min(lease_expires_at) AS earliest_expires_at
    FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
      AND job_id IS NOT NULL
      AND lease_expires_at >= clock_timestamp()
)
SELECT a.slot_index,
       a.acquired_at,
       CASE
           WHEN h.earliest_expires_at IS NULL THEN NULL
           ELSE GREATEST(EXTRACT(EPOCH FROM (h.earliest_expires_at - clock_timestamp())), 0)
       END::float8 AS retry_after_seconds
FROM earliest_held h LEFT JOIN acquired a ON true"""

# The last_used_at stamp rides the release exactly as it rides the
# acquire: the row the release frees is the row whose staleness must
# reset (a just-released bucket is mid-workflow, not idle), and the
# UPDATE already touches it.
_RELEASE_SQL_TEMPLATE = """\
UPDATE "{schema}".reservation_slots
SET job_id            = NULL,
    held_by_worker_id = NULL,
    acquired_at       = NULL,
    lease_expires_at  = NULL,
    last_used_at      = clock_timestamp()
WHERE bucket_name       = $1
  AND slot_index        = $2
  AND held_by_worker_id = $3"""

# Fenced form: only the lease that stamped ``acquired_at`` may free the slot.
# Built from the unfenced template so the two can never drift apart.
_RELEASE_FENCED_SQL_TEMPLATE = (
    _RELEASE_SQL_TEMPLATE
    + """
  AND acquired_at       = $4"""
)

_SYNC_EXISTING_SQL_TEMPLATE = """\
SELECT slot_index FROM "{schema}".reservation_slots
WHERE bucket_name = $1
ORDER BY slot_index"""

# One statement, one bucket, three row sets: pre-statement rows, true inserts,
# and deleted excess rows. The upsert attempts EVERY desired row in slot order,
# matching ensure_slots: it reports inserts, converges ``keyed`` toward false,
# and refreshes staleness whenever either side is keyed.
#
# The conflict arm is also the concurrency guard. Every production grower (this
# statement and ensure_slots) locks existing rows, so a grower either commits
# before reclaim's locking read (which then sees its latest marks/stamps) or
# waits behind reclaim and re-inserts the complete configured set afterwards.
# A snapshot-only UPDATE or DO-NOTHING insert cannot provide that invariant.
#
# Desired-row upserts and excess-row deletes are disjoint. The delete uses one
# statement_timestamp() for consistent EPQ re-checks; ``existing`` remains the
# pre-statement snapshot used for the held-excess report.
_SYNC_SLOTS_SQL_TEMPLATE = """\
WITH snapshot AS (
    SELECT coalesce(array_agg(slot_index), array[]::int[]) AS existing
    FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
),
upserted AS (
    INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index, keyed, last_used_at)
    SELECT $1, generate_series(0, $2::int - 1), $3::bool, clock_timestamp()
    ON CONFLICT (bucket_name, slot_index) DO UPDATE SET
        keyed = reservation_slots.keyed AND EXCLUDED.keyed,
        last_used_at = clock_timestamp()
    WHERE reservation_slots.keyed OR EXCLUDED.keyed
    RETURNING slot_index, OLD.slot_index IS NULL AS was_inserted
),
deleted AS (
    DELETE FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
      AND slot_index >= $2
      AND (job_id IS NULL OR lease_expires_at < statement_timestamp())
    RETURNING slot_index
)
SELECT snapshot.existing,
       (SELECT coalesce(array_agg(slot_index), array[]::int[])
        FROM upserted WHERE was_inserted) AS inserted,
       (SELECT coalesce(array_agg(slot_index), array[]::int[]) FROM deleted) AS deleted
FROM snapshot"""

# Reclaim a bounded name slice WHOLE or not at all. ``expected`` makes
# SKIP LOCKED safe: any skipped row vetoes the bucket instead of letting free
# siblings look like a complete set. ``bool_and`` also requires keyed ownership
# and every row free or explicitly expired (never a NULL-leased hold).
#
# The delete joins on the primary key, not ctid, so EPQ can follow a row moved
# by a concurrent release. Production growers upsert and lock every desired row
# (see sync_slots/ensure_slots), which serialises growth with this statement
# without a second verification round trip.
_RECLAIM_SLICE_DELETE_SQL_TEMPLATE = """\
WITH expected AS MATERIALIZED (
    SELECT bucket_name, count(*) AS total_rows
    FROM "{schema}".reservation_slots
    WHERE bucket_name = ANY($1)
    GROUP BY bucket_name
),
locked AS MATERIALIZED (
    SELECT bucket_name, slot_index, job_id, lease_expires_at, keyed
    FROM "{schema}".reservation_slots
    WHERE bucket_name = ANY($1)
    ORDER BY bucket_name, slot_index
    FOR UPDATE SKIP LOCKED
),
reclaimable AS MATERIALIZED (
    SELECT l.bucket_name
    FROM locked l
    JOIN expected e ON e.bucket_name = l.bucket_name
    GROUP BY l.bucket_name, e.total_rows
    HAVING count(*) = e.total_rows
       AND bool_and(l.keyed)
       AND bool_and(
             l.job_id IS NULL
             OR (l.lease_expires_at IS NOT NULL AND l.lease_expires_at < clock_timestamp())
           )
)
DELETE FROM "{schema}".reservation_slots r
USING reclaimable c, locked l
WHERE r.bucket_name = l.bucket_name
  AND r.slot_index = l.slot_index
  AND l.bucket_name = c.bucket_name
RETURNING r.bucket_name, r.slot_index"""

# Rotate only LIVE worker-leased survivors: release or lease expiry can make
# their next pass succeed. Durable holds, expired leases, static vetoes, and
# lock-skipped buckets leave the local rotation and defer to the fleet sweep.
_RECLAIM_SLICE_EXISTING_SQL_TEMPLATE = """\
SELECT DISTINCT bucket_name FROM "{schema}".reservation_slots
WHERE bucket_name = ANY($1)
  AND held_by_worker_id IS NOT NULL
  AND job_id IS NOT NULL
  AND (lease_expires_at IS NULL OR lease_expires_at >= clock_timestamp())"""


class SlotLease(int):
    """A slot index that also carries the fence identifying its exact lease.

    The value IS the ``slot_index``, it subclasses ``int`` so every existing
    use (ordering, equality, ``$N`` binding, dict keys, logging) is unchanged
    and the token rides along the acquire→release round trip untouched, even
    through :class:`~taskq.ratelimit.composition.ReservationHandle`, which
    stores it as its ``slot_index``.

    ``acquired_at`` is the slot row's own acquisition timestamp, stamped by the
    same clock that stores it (``clock_timestamp()`` on PG, the injected
    :class:`~taskq.backend.clock.Clock` in memory).  It identifies the LEASE
    rather than the holder: a job id cannot, because a retry reuses the same
    job row, and a worker id cannot, because the same worker is a plausible
    target for the redispatch.  A slot can only be re-acquired after it was
    released (``acquired_at`` goes NULL) or after its lease expired (so the new
    ``acquired_at`` is strictly later than ``lease_expires_at``, itself later
    than the old ``acquired_at``), in both cases the old fence can no longer
    match.  Under a frozen ``FakeClock`` a release-then-reacquire within the
    same instant is the one case two leases can share a fence; real time never
    stands still, and the zombie case this fences against requires expiry,
    which requires the clock to have moved.
    """

    # No __slots__: CPython rejects a nonempty __slots__ on a subtype of int
    # (int is variable-length), so instances carry a __dict__.  One dict per
    # in-flight reservation slot is not a budget anyone will notice.
    acquired_at: datetime

    def __new__(cls, slot_index: int, acquired_at: datetime) -> "SlotLease":
        lease = super().__new__(cls, slot_index)
        lease.acquired_at = acquired_at
        return lease

    def __repr__(self) -> str:
        return f"SlotLease({int(self)}, acquired_at={self.acquired_at!r})"


def _fence_of(slot_index: int) -> "datetime | None":
    """The lease fence carried by *slot_index*, if it carries one.

    A plain ``int`` (a hand-rolled release, e.g. from an admin tool or a test)
    has no fence and releases on the holder gate alone, exactly as before.
    """
    return slot_index.acquired_at if isinstance(slot_index, SlotLease) else None


@dataclass(frozen=True, slots=True)
class SyncResult:
    """Result of a ``sync_slots`` call."""

    inserted: list[tuple[str, int]]
    deleted: list[tuple[str, int]]
    skipped_held: list[tuple[str, int]]


@dataclass(frozen=True, slots=True)
class SlotSyncPlan:
    """One bucket's slot-reconciliation outcome.

    ``insert`` are the desired indices the bucket is missing, ``delete``
    the excess rows the caller's knowledge does not keep, and
    ``skipped_held`` the excess rows it does. All three are ascending, so
    a backend's report and log are stable.
    """

    insert: tuple[int, ...]
    delete: tuple[int, ...]
    skipped_held: tuple[int, ...]


def _excess_indices(existing: Iterable[int], desired_slots: int) -> list[int]:
    """The slot indices at or above *desired_slots*, ascending.

    The one definition of "excess": both the planner and the PG path's
    shrink report read it, so a shrink's boundary cannot drift between the two
    backends.
    """
    return sorted(i for i in set(existing) if i >= desired_slots)


def plan_slot_sync(
    existing: Iterable[int],
    kept: Container[int],
    desired_slots: int,
) -> SlotSyncPlan:
    """The one slot-reconciliation rule: keep, delete, or skip-held.

    *existing* are the slot indices in the bucket snapshot, *kept* the
    excess indices that survive, and *desired_slots* the registered cap.
    Indices below the cap are kept as they are, and missing desired
    indices are inserted without shifting the persistent keys. Indices at
    or above the cap are excess: a kept one is reported ``skipped_held``,
    the rest are deleted. A live holder is never preempted, so a shrink
    below the in-flight count takes effect as holders drain.

    Expiry is what makes a leaked slot deletable: an expired lease is
    abandonment (the acquire statement hands that row to the next job), so
    a dead worker's rows cannot defeat a shrink indefinitely while still
    being admitted.

    ``kept`` is what the CALLER knows about survival, which is all that
    differs between the two backends: the in-memory table names the excess
    rows a live lease holds, while the PG statement applies the delete
    itself in one round trip and then names the excess rows its delete did
    not remove (:func:`skipped_held_after_delete`). Everything else - the
    excess boundary, what counts as excess at all, and the report the caller
    gets - is this function's, so the two backends cannot drift apart on
    which rows a shrink leaves alone.
    """
    indices = set(existing)
    excess = _excess_indices(indices, desired_slots)
    return SlotSyncPlan(
        insert=tuple(i for i in range(desired_slots) if i not in indices),
        delete=tuple(i for i in excess if i not in kept),
        skipped_held=tuple(i for i in excess if i in kept),
    )


def skipped_held_after_delete(
    existing: Iterable[int],
    deleted: Iterable[int],
    desired_slots: int,
) -> tuple[int, ...]:
    """The excess rows a delete left in place (the PG path's shrink report).

    The PG statement applies the delete itself and returns what it removed, so
    the rows it did *not* remove are the ones still holding capacity back: a
    row a concurrent acquire won under the statement (EPQ re-checked and
    skipped) and, transiently, one a concurrent reconcile already deleted.
    Reading the report this way needs none of the planner's insert list - the
    statement has already done the insert.
    """
    removed = set(deleted)
    return tuple(i for i in _excess_indices(existing, desired_slots) if i not in removed)


@dataclass(frozen=True, slots=True)
class _SlotState:
    """Single slot row in the in-memory table.

    ``keyed`` mirrors the PG ``reservation_slots.keyed`` column (migration
    01.00.10_02): rows materialised by a keyed reservation carry the
    fleet-reclaimable mark. Preserved by every state-rebuilding statement
    below exactly as PG's statements preserve it, acquire/release/extend
    never flip the mark, only ``ensure_slots(keyed=...)`` stamps it at
    materialisation.
    """

    job_id: UUID | None = None
    worker_id: UUID | None = None
    acquired_at: datetime | None = None
    lease_expires_at: datetime | None = None
    keyed: bool = False

    def is_free(self, now: datetime) -> bool:
        """Whether the acquire statement's free predicate admits this row.

        The one in-memory definition of "free": no holder, or a lease that
        has expired (expiry is abandonment, the acquire CTE hands the same
        row to the next job). ``acquire``, ``peek_slots`` and
        ``sync_slots`` all read it, so the three cannot disagree about
        which rows the bucket can still admit work from.
        """
        if self.job_id is None:
            return True
        return self.lease_expires_at is not None and self.lease_expires_at < now


class _InMemorySlotTable:
    """In-memory slot table for unit tests.

    ``dict[str, dict[int, _SlotState]]`` keyed by ``bucket_name``. Each bucket
    is a ``dict[int, _SlotState]`` mapping persistent ``slot_index`` → slot
    state, mirroring the PG model where ``(bucket_name, slot_index)`` is a
    primary key. Thread-safe via ``threading.Lock``. Uses ``Clock`` injection
    for deterministic lease-expiry so ``FakeClock`` tests don't require real
    time passage.
    """

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, dict[int, _SlotState]] = {}

    def ensure_slots(self, bucket_name: str, slots: int, *, keyed: bool = False) -> None:
        """Materialise *slots* rows, stamping the keyed mark on new rows only.

        Existing rows are untouched (the PG ``ensure_slots`` conflict arm
        never touches holder state or an existing row's mark).
        """
        with self._lock:
            bucket = self._buckets.setdefault(bucket_name, {})
            for i in range(slots):
                if i not in bucket:
                    bucket[i] = _SlotState(keyed=keyed)

    def acquire(
        self,
        bucket_name: str,
        job_id: UUID,
        worker_id: UUID,
        lease: timedelta,
    ) -> SlotLease:
        now = self._clock.now()
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                raise ReservationUnavailable(bucket_name, DEFAULT_RESERVATION_BACKOFF)

            for i in sorted(bucket):
                slot = bucket[i]
                if slot.is_free(now):
                    bucket[i] = _SlotState(
                        job_id=job_id,
                        worker_id=worker_id,
                        acquired_at=now,
                        lease_expires_at=now + lease,
                        keyed=slot.keyed,
                    )
                    return SlotLease(i, now)

            # Every slot is held with a live lease: the honest re-attempt
            # time is the earliest expiry, the capacity that can actually
            # free, plus the safety margin, mirroring the PG arm's
            # denial-branch hint. A slot whose job_id is set but whose
            # lease is NULL (no production path stamps this) or past (an
            # expired lease is acquirable above, so it never reaches the
            # denial) contributes no expiry; with none at all the flat
            # constant is the fallback, as it is on PG for the skip
            # locked case. The live filter guarantees expiry >= now, so
            # no clamp is needed here, the PG statement's greatest
            # covers the microsecond skew between its own two
            # clock_timestamp() reads, which a single clock read has none
            # of.
            live_expiries = [
                slot.lease_expires_at
                for slot in bucket.values()
                if slot.job_id is not None
                and slot.lease_expires_at is not None
                and slot.lease_expires_at >= now
            ]
            if live_expiries:
                retry_after = min(live_expiries) - now + RESERVATION_RETRY_HINT_MARGIN
            else:
                retry_after = DEFAULT_RESERVATION_BACKOFF
            raise ReservationUnavailable(bucket_name, retry_after)

    def release(
        self,
        bucket_name: str,
        slot_index: int,
        worker_id: UUID,
    ) -> bool:
        """Free the slot held by *worker_id*.  Fenced when *slot_index* is a
        :class:`SlotLease`: a stale lease's release frees nothing.
        """
        fence = _fence_of(slot_index)
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return False
            slot = bucket.get(slot_index)
            if slot is None or slot.worker_id != worker_id:
                return False
            if fence is not None and slot.acquired_at != fence:
                return False
            bucket[slot_index] = _SlotState(keyed=slot.keyed)
            return True

    def extend_leases(self, worker_id: UUID, lock_lease: timedelta) -> int:
        now = self._clock.now()
        count = 0
        with self._lock:
            for bucket in self._buckets.values():
                for i, slot in bucket.items():
                    if slot.worker_id == worker_id and slot.job_id is not None:
                        bucket[i] = _SlotState(
                            job_id=slot.job_id,
                            worker_id=slot.worker_id,
                            acquired_at=slot.acquired_at,
                            lease_expires_at=now + lock_lease,
                            keyed=slot.keyed,
                        )
                        count += 1
        return count

    def get_slot(self, bucket_name: str, slot_index: int) -> _SlotState | None:
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return None
            return bucket.get(slot_index)

    def get_slot_count(self, bucket_name: str) -> int:
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return 0
            return len(bucket)

    def get_slot_indices(self, bucket_name: str) -> list[int]:
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return []
            return sorted(bucket)

    def peek_slots(self, bucket_name: str) -> tuple[int, int]:
        """Return ``(free_count, held_count)`` for *bucket_name*."""
        now = self._clock.now()
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return (0, 0)
            free = 0
            held = 0
            for slot in bucket.values():
                if slot.is_free(now):
                    free += 1
                else:
                    held += 1
            return (free, held)

    def sync_slots(
        self,
        bucket_name: str,
        desired_slots: int,
        *,
        keyed: bool,
    ) -> SyncResult:
        """In-memory equivalent of the PG ``sync_slots`` function.

        Same plan as the PG statement (:func:`plan_slot_sync`): insert the
        desired indices the bucket is missing (filling gaps from prior
        held-slot-preserving shrinks), delete excess free slots, and report
        the excess rows a live lease holds. Slot indices are persistent
        keys and never shift, matching the PG model. *keyed* is the bucket's
        lifecycle class, stamped on every slot this call creates. Existing
        rows below the cap keep their mark on a keyed sync and converge to
        false on every static sync, matching the PG upsert.
        """
        now = self._clock.now()
        with self._lock:
            bucket = self._buckets.setdefault(bucket_name, {})
            plan = plan_slot_sync(
                bucket.keys(),
                {i for i, slot in bucket.items() if not slot.is_free(now)},
                desired_slots,
            )
            if not keyed:
                for i in range(desired_slots):
                    slot = bucket.get(i)
                    if slot is not None and slot.keyed:
                        bucket[i] = _SlotState(
                            job_id=slot.job_id,
                            worker_id=slot.worker_id,
                            acquired_at=slot.acquired_at,
                            lease_expires_at=slot.lease_expires_at,
                            keyed=False,
                        )
            for i in plan.insert:
                bucket[i] = _SlotState(keyed=keyed)
            for i in plan.delete:
                del bucket[i]

        return SyncResult(
            inserted=[(bucket_name, i) for i in plan.insert],
            deleted=[(bucket_name, i) for i in plan.delete],
            skipped_held=[(bucket_name, i) for i in plan.skipped_held],
        )


def _validate_schema(schema: str) -> None:
    require_schema(schema)


class ConcurrencyReservation:
    """Concurrency reservation using pre-allocated slot rows.

    Raises :class:`ValueError` if ``slots < 1`` or ``lease <= 0``.
    Raises :class:`ReservationUnavailable` when no slot is available.

    ``keyed`` (default ``False``) marks a reservation materialised from a
    :class:`~taskq.ratelimit.refs.KeyedReservationRef`: its slot rows
    carry the fleet-reclaimable ``keyed`` flag and a ``last_used_at``
    stamp (refreshed by this class's acquire/release/ensure statements),
    so the maintenance leader's ``sweep_idle_keyed_rows`` can reclaim
    them after the OWNING PROCESS dies, the in-process registry
    bookkeeping that would otherwise name them dies with it. A
    statically declared reservation keeps the default: its rows are
    never fleet-reclaimable (there is no keyed lifecycle, no acquire-path
    heal, and no re-materialisation, a sweep that deleted them would
    leave a permanently denying limiter).
    """

    __slots__ = (
        "_acquire_sql",
        "_ensure_sql",
        "_keyed",
        "_lease",
        "_lock_lease",
        "_name",
        "_release_fenced_sql",
        "_release_sql",
        "_schema",
        "_slots",
        "_table",
    )

    def __init__(
        self,
        name: str,
        slots: int,
        lease: timedelta | float,
        lock_lease: timedelta | None = None,
        *,
        clock: Clock | None = None,
        schema: str = "taskq",
        keyed: bool = False,
    ) -> None:
        if slots < 1:
            raise ValueError(f"slots must be >= 1, got {slots}")

        if isinstance(lease, timedelta):
            if lease <= timedelta(0):
                raise ValueError(f"lease must be > 0, got {lease!r}")
            lease_td = lease
        else:
            if lease <= 0:
                raise ValueError(f"lease must be > 0, got {lease}")
            lease_td = timedelta(seconds=lease)

        self._name = name
        self._slots = slots
        self._lease = lease_td
        self._lock_lease = lock_lease
        self._schema = schema
        self._keyed = keyed

        if lock_lease is not None and lease_td < lock_lease:
            logger.warning(
                "reservation-lease-shorter-than-lock-lease",
                bucket_name=name,
                lease_seconds=lease_td.total_seconds(),
                lock_lease_seconds=lock_lease.total_seconds(),
            )

        _validate_schema(schema)
        self._ensure_sql = _ENSURE_SLOTS_SQL_TEMPLATE.format(schema=schema)
        self._acquire_sql = _ACQUIRE_SQL_TEMPLATE.format(schema=schema)
        self._release_sql = _RELEASE_SQL_TEMPLATE.format(schema=schema)
        self._release_fenced_sql = _RELEASE_FENCED_SQL_TEMPLATE.format(schema=schema)

        if clock is not None:
            self._table: _InMemorySlotTable | None = _InMemorySlotTable(clock)
        else:
            self._table = None

    @property
    def schema(self) -> str:
        """The PG schema this reservation's slot table lives in.

        A
        declaration is constructed at module import — before any settings
        exist — so its schema is the import-time default, not the
        deployment's; the worker's bootstrap registration rebinds the
        live entry to the settings schema at the REGISTER step (a
        pre-registered raw instance included), so a resolved registry's
        entries are always settings-schema-bound. The declaration's own
        schema matters only for registry-less, direct ``acquire()`` use
        (the docs' own-registry pattern): there the constructor's value
        is the slot table's address, and it must match the deployment's
        schema or the acquire reads another schema's rows.
        """
        return self._schema

    def rebind_schema(self, schema: str) -> "ConcurrencyReservation":
        """A COPY of this reservation bound to *schema* — the declaration
        object is never mutated (a module-level declaration may be
        registered by many processes and many deployments; the declaring
        module's own reference must not drift).

        A
        workflow-declared reservation is constructed at module import —
        before any settings exist — so it cannot know the deployment's
        schema; the bootstrap rebinds the live one at registration. The
        in-memory face (``clock=``) is preserved by SHARING the same
        slot table: the copy is the same gate at a different schema
        address, and forking the table would fork the gate's state.
        """
        copy = ConcurrencyReservation(
            self._name,
            self._slots,
            self._lease,
            self._lock_lease,
            schema=schema,
            keyed=self._keyed,
        )
        if self._table is not None:
            copy._table = self._table
        return copy

    @property
    def keyed(self) -> bool:
        """Whether this reservation was keyed-materialised.

        Carried on the instance so the row-writing statements can stamp
        the fleet-reclaimable mark without every call site re-deriving
        it, the constructor is the single point that knows the
        reservation's lifecycle origin.
        """
        return self._keyed

    @property
    def lock_lease(self) -> timedelta | None:
        """The lock-lease passthrough the declaration carried (``None``
        when unset — the heartbeat's own default governs). Part of the
        reservation's identity: the dedup comparisons read it."""
        return self._lock_lease

    @property
    def name(self) -> str:
        return self._name

    @property
    def slots(self) -> int:
        return self._slots

    @property
    def lease(self) -> timedelta:
        return self._lease

    @property
    def bucket_name(self) -> str:
        return self._name

    @property
    def table(self) -> _InMemorySlotTable:
        """The in-memory slot table (requires ``clock`` at construction)."""
        if self._table is None:
            raise RuntimeError("in-memory table not available, pass clock= at construction")
        return self._table

    async def ensure_slots(
        self,
        pool: "asyncpg.Pool",
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire(timeout=...); the bound is the forwarded driver kwarg, not an enclosing asyncio.timeout scope.
    ) -> None:
        """Idempotent pre-allocation of slot rows.

        *timeout* bounds the pool acquire (forwarded to
        ``asyncpg.Pool.acquire``): ``None``, the historical default, waits
        unboundedly under pool starvation, which is how a bootstrap startup
        could hang forever on a contended dispatcher pool. Callers in
        bounded contexts (the bootstrap's ensure-slots loop passes its
        ``dispatcher_command_timeout`` budget) must pass it.

        Inserts the bucket's full slot row set with this reservation's
        fleet-reclaimable mark and a fresh ``last_used_at``; the conflict
        arm (rows already present, re-materialisation over survivors,
        or another process's earlier materialisation) refreshes
        ``last_used_at`` whenever either side is keyed and converges the
        ``keyed`` mark toward immortality without ever touching the
        holder/lease columns (held state is untouched):

        - a keyed materialisation (or its heal) re-marks rows that are
          already keyed and refreshes their staleness, re-materialised
          survivors restart the horizon;
        - a keyed materialisation over rows marked ``keyed=false``
          leaves them false: that mark is a STATIC claim (born false,
          possibly declared in a process whose registry this worker's
          process-local collision guard cannot see), and a static
          reservation has no acquire-path heal, swept rows would deny
          forever;
        - a later static declaration of the same name (the bootstrap's
          startup ensure) retires keyed rows to ``keyed=false`` ,
          never-sweep again, the immortality direction a live static
          declaration owns.

        The conflict arm's ``WHERE reservation_slots.keyed OR
        EXCLUDED.keyed`` skips the write entirely when a static ensure meets
        static rows: nothing would change, and the skipped UPDATE leaves no
        dead tuple behind on a table every worker boot hits.

        Callers that ALREADY hold a connection (and often a transaction) must
        use :meth:`ensure_slots_on` instead: checking a second connection out of
        the same pool while holding one turns pool saturation into a
        self-deadlock bounded only by the checkout's timeout.
        """
        async with pool.acquire(timeout=timeout) as conn:
            await self.ensure_slots_on(conn)

    async def ensure_slots_on(self, conn: "asyncpg.Connection | ConnLike") -> None:
        """The same idempotent pre-allocation on a connection the caller owns.

        The caller owns the bound (its ``command_timeout``/statement timeout) and
        the transaction, so this method neither checks a connection out nor
        commits: a caller inside a transaction gets the materialisation in that
        transaction, and a saturated pool can never deadlock against a
        connection the caller is holding.
        """
        await conn.execute(self._ensure_sql, self._name, self._slots, self._keyed)

    async def slot_rows_exist(
        self,
        pool: "asyncpg.Pool",
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire(timeout=...); same forward contract as ensure_slots.
    ) -> bool:
        """Whether any ``reservation_slots`` row exists for this bucket.

        The acquire-path heal for keyed reservations uses this to
        distinguish a bucket whose rows were deleted out from under it
        (zero rows, re-materialise via :meth:`ensure_slots`) from
        ordinary contention (rows present, all held, deny). A read-only
        existence probe: it never writes. *timeout* bounds the pool
        acquire exactly as:meth:`ensure_slots`' does.
        """
        async with pool.acquire(timeout=timeout) as conn:
            return (
                await conn.fetchval(
                    _SYNC_EXISTING_SQL_TEMPLATE.format(schema=self._schema),
                    self._name,
                )
                is not None
            )

    async def acquire(
        self,
        job_id: UUID,
        worker_id: UUID,
        pool: "asyncpg.Pool | None" = None,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire(timeout=...); same forward contract as ensure_slots.
    ) -> SlotLease:
        """Acquire a slot. Returns the acquired ``slot_index``.

        The return value is a :class:`SlotLease`, an ``int`` that also
        carries the fence :meth:`release` needs to tell this lease apart from
        an earlier, expired one on the same slot.  Pass it back to
        :meth:`release` (which is what ``ReservationHandle`` does) to get that
        protection.

        When *pool* is ``None``, the in-memory table (``clock=`` at
        construction) is used.  Raises :class:`ReservationUnavailable` when
        no slot is available.

        *timeout* bounds the pool acquire (forwarded to
        ``asyncpg.Pool.acquire``; ``None``, the default, waits
        unboundedly under pool starvation, the shape). Callers that
        already run under their own budget wrapper can leave it unset;
        callers with a budget in hand should pass it.
        """
        if pool is None:
            if self._table is None:
                raise RuntimeError(
                    "pool=None but no in-memory table, pass clock= at "
                    "construction for in-memory acquire, or supply a PG pool"
                )
            # The keyed mark rides the materialisation exactly as the PG
            # ensure_slots statement stamps it (the fleet-reclaimable mark
            # is born on the rows the keyed lifecycle creates).
            self._table.ensure_slots(self._name, self._slots, keyed=self._keyed)
            slot_index = self._table.acquire(
                self._name,
                job_id,
                worker_id,
                self._lease,
            )
            logger.debug(
                "reservation-acquired",
                bucket_name=self._name,
                slot_index=slot_index,
                job_id=str(job_id),
                worker_id=worker_id,
                backend="memory",
            )
            return slot_index

        # No explicit transaction: the acquire is one data-modifying-CTE
        # statement, atomic on its own, its FOR UPDATE SKIP LOCKED row
        # lock lives exactly as long as the statement, so begin/COMMIT
        # would be two extra round trips per reserved job.
        async with pool.acquire(timeout=timeout) as conn:
            row = await conn.fetchrow(
                self._acquire_sql,
                self._name,
                job_id,
                worker_id,
                self._lease.total_seconds(),
            )

        if row is None or row["slot_index"] is None:
            # Denial branch of the acquire statement: the acquired fields
            # are NULL and the hint column carries the earliest held
            # lease's remaining seconds (NULL when no live-held row was
            # readable). The margin is added client-side so both arms ,
            # this and the in-memory twin, share one definition of it.
            hint_seconds = row["retry_after_seconds"] if row is not None else None
            retry_after = (
                timedelta(seconds=float(hint_seconds)) + RESERVATION_RETRY_HINT_MARGIN
                if hint_seconds is not None
                else DEFAULT_RESERVATION_BACKOFF
            )
            logger.info(
                "reservation-unavailable",
                bucket_name=self._name,
                retry_after_seconds=retry_after.total_seconds(),
            )
            raise ReservationUnavailable(self._name, retry_after)

        slot_lease = SlotLease(row["slot_index"], row["acquired_at"])
        logger.debug(
            "reservation-acquired",
            bucket_name=self._name,
            slot_index=int(slot_lease),
            job_id=str(job_id),
            worker_id=worker_id,
        )
        return slot_lease

    async def release(
        self,
        slot_index: int,
        worker_id: UUID,
        pool: "asyncpg.Pool | None" = None,
    ) -> None:
        """Release slot. No-op if ``worker_id`` mismatch.

        Also a no-op when *slot_index* is a :class:`SlotLease` whose fence no
        longer matches the slot row, i.e. the caller is releasing a lease that
        has since expired and been re-acquired.  Without that gate a zombie
        attempt (heartbeats stalled, job reclaimed and redispatched, original
        coroutine never cancelled) frees the slot its own LIVE successor
        holds, and the bucket silently exceeds ``max_concurrent``: the job id
        cannot discriminate, because a retry reuses the same job row, and
        neither can the worker id, because the redispatch commonly lands on
        the same worker.  A plain ``int`` releases unfenced, as before.

        When *pool* is ``None``, the in-memory table is used.
        """
        if pool is None:
            if self._table is None:
                raise RuntimeError(
                    "pool=None but no in-memory table, pass clock= at "
                    "construction for in-memory release, or supply a PG pool"
                )
            self._table.release(self._name, slot_index, worker_id)
            logger.debug(
                "reservation-released",
                bucket_name=self._name,
                slot_index=slot_index,
                worker_id=worker_id,
                backend="memory",
            )
            return

        fence = _fence_of(slot_index)
        async with pool.acquire() as conn:
            if fence is None:
                await conn.execute(
                    self._release_sql,
                    self._name,
                    slot_index,
                    worker_id,
                )
            else:
                await conn.execute(
                    self._release_fenced_sql,
                    self._name,
                    int(slot_index),
                    worker_id,
                    fence,
                )
        logger.debug(
            "reservation-released",
            bucket_name=self._name,
            slot_index=slot_index,
            worker_id=worker_id,
        )

    async def peek(self, pool: "asyncpg.Pool | None" = None) -> dict[str, object]:
        """Return ``{"free_count": int, "total_slots": int}`` for the bucket.

        When *pool* is ``None``, the in-memory table is used.
        """
        if pool is None:
            if self._table is None:
                raise RuntimeError(
                    "pool=None but no in-memory table, pass clock= at "
                    "construction for in-memory peek, or supply a PG pool"
                )
            free, held = self._table.peek_slots(self._name)
            return {"free_count": free, "total_slots": self._slots, "held_count": held}

        require_schema(self._schema)
        schema = self._schema

        # Schema-name interpolation ; schema_name is
        # pre-validated against _IDENT_RE at WorkerSettings load time.
        peek_sql = (
            f"SELECT count(*) FILTER (WHERE job_id IS NULL OR lease_expires_at < clock_timestamp()) AS free_count, "  # noqa: S608
            f"count(*) AS total_slots, "
            f"count(*) FILTER (WHERE job_id IS NOT NULL AND (lease_expires_at IS NULL OR lease_expires_at >= clock_timestamp())) AS held_count "
            f'FROM "{schema}".reservation_slots WHERE bucket_name = $1'
        )
        async with pool.acquire() as conn:
            row = await conn.fetchrow(peek_sql, self._name)

        if row is None:
            return {"free_count": self._slots, "total_slots": self._slots, "held_count": 0}

        return {
            "free_count": int(row["free_count"]),
            "total_slots": int(row["total_slots"]),
            "held_count": int(row["held_count"]),
        }


async def sync_slots(
    reservations: list[ConcurrencyReservation],
    pool: "asyncpg.Pool",
    *,
    schema: str = "taskq",
    timeout: "float | None" = None,  # noqa: ASYNC109  # Why: the bound is a per-call deadline the caller passes, not an enclosing asyncio.timeout scope.
) -> SyncResult:
    """Synchronise slot rows to match the registered reservation config.

    For each reservation: insert missing slots (filling gaps from prior
    held-slot-preserving shrinks), delete excess free slots, and report
    held slots that could not be deleted.

    *timeout* bounds the WHOLE pass, one connection checkout and ONE
    statement per reservation, so a call costs O(reservations) round trips
    and a wedged store must not park the caller past the bound. Raises
    :class:`TimeoutError` when it fires (a reservation whose statement
    already committed stays synced; the pass is safe to re-run). ``None``
    (the default) keeps the unbounded shape for callers that manage their
    own deadline.

    "Free" / "held" use the same definition as the acquire CTE: a slot row
    with an EXPIRED lease is acquirable, hence deletable; only rows with a
    live (unexpired) lease are reported as ``skipped_held``. The anomalous
    ``job_id not NULL / lease_expires_at NULL`` state (no code path
    produces it, but the nullable schema permits it) is conservatively
    reported as held rather than deleted, matching the in-memory table.
    Treating expired-lease rows as held would let a dead worker's leaked slots
    defeat a shrink indefinitely, the rows stay acquirable, so the old
    larger cap would keep being honored. Deleting an expired-lease row is
    safe: lease expiry is the design's abandonment signal (the acquire CTE
    would hand the same slot to a new job anyway), and a late release by
    the old holder is a harmless no-op (``worker_id`` mismatch or missing
    row). A row acquired concurrently with the delete is protected by its
    row lock: the delete blocks, then re-evaluates its predicate against
    the post-acquire row (``job_id`` now set, lease in the future) and
    skips it, reported as ``skipped_held`` rather than silently dropped.

    ``skipped_held`` therefore names the excess rows THIS call left in
    place, which is the statement's own outcome: a row an acquire won
    under the delete, and also - transiently, until the next sync reports
    the clean table - one a concurrent reconcile of the same bucket had
    already removed. The report never hides a row that is genuinely
    holding capacity back, which is the direction an operator acts on.
    """
    _validate_schema(schema)
    sync_sql = _SYNC_SLOTS_SQL_TEMPLATE.format(schema=schema)

    async def _sync_all() -> SyncResult:
        if not reservations:
            # Bootstrap calls this unconditionally, including workers with no
            # reservations. Zero buckets means zero database work (and no new
            # startup dependency on a pool checkout), exactly as the per-bucket
            # loop provided before the shared-checkout optimization.
            return SyncResult(inserted=[], deleted=[], skipped_held=[])
        all_inserted: list[tuple[str, int]] = []
        all_deleted: list[tuple[str, int]] = []
        all_skipped: list[tuple[str, int]] = []

        # One checkout for the whole pass. Each statement is its own implicit
        # transaction, so holding the connection across the loop costs nothing
        # and saves the pool's per-acquire reset round trip on every
        # reservation but the first.
        async with pool.acquire() as conn:
            for res in reservations:
                # Exactly one row: the snapshot CTE is an ungrouped aggregate.
                (row,) = await conn.fetch(sync_sql, res.name, res.slots, res.keyed)

                existing = [int(i) for i in row["existing"]]
                inserted = sorted(int(i) for i in row["inserted"])
                deleted = sorted(int(i) for i in row["deleted"])
                # The statement applied the delete, so what survived it is the
                # shrink's report: the excess rows this call left in place. The
                # insert list is the statement's own outcome too, so the PG path
                # needs none of the planner's tuple (only its excess boundary,
                # via skipped_held_after_delete).
                skipped = list(skipped_held_after_delete(existing, deleted, res.slots))

                all_inserted.extend((res.name, i) for i in inserted)
                all_deleted.extend((res.name, i) for i in deleted)
                all_skipped.extend((res.name, i) for i in skipped)

                logger.debug(
                    "reservation-sync-slots",
                    bucket_name=res.name,
                    inserted=len(inserted),
                    deleted=len(deleted),
                    skipped=len(skipped),
                )

        return SyncResult(
            inserted=all_inserted,
            deleted=all_deleted,
            skipped_held=all_skipped,
        )

    if timeout is not None:
        return await asyncio.wait_for(_sync_all(), timeout=timeout)
    return await _sync_all()
