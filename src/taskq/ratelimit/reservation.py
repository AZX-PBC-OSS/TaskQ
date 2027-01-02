"""Concurrency reservation primitive using pre-allocated slot rows.

PG-only, no Redis fast path. Slot rows live in ``taskq.reservation_slots``;
acquisition uses a ``FOR UPDATE SKIP LOCKED`` CTE over the free slot and
runs a second, denial-only hint statement on the same connection checkout
to report the earliest held lease's expiry as the retry hint. The
heartbeat loop (``src/taskq/worker/heartbeat.py``)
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

A queue's ``max_concurrent`` cap is stored as one reserved bucket of these
rows, so shrinking or clearing it is a slot reconciliation like any other:
rows the cap no longer covers are marked ``draining`` (DB-authoritative, so a
stale worker that still believes the old slot count honours it) and are
deleted when their holder finishes or their lease expires, while a cap that
grows back over them clears the mark. Every reader that decides capacity -
the acquire, the retry hint, ``peek``, the dispatch headroom fold and the
crash-expiry sweep - treats ``draining`` as "not capacity".
"""

import asyncio
import threading
from collections.abc import Container, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import structlog

from taskq.backend._protocol import ConnLike
from taskq.backend.clock import Clock
from taskq.connections import (
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the shared bounded pool checkout; a local copy would drift from the release discipline.
)
from taskq.constants import (
    DEFAULT_RESERVATION_BACKOFF,
    QUEUE_CONCURRENCY_PREFIX,
    RESERVATION_RETRY_HINT_MARGIN,
    queue_partition_queue_of,
    require_schema,
)
from taskq.exceptions import (
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
    ReservationUnavailable,
)
from taskq.ratelimit._config_validation import require_positive_duration, require_positive_int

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

# One statement, one row when a slot was acquired, zero rows on denial.
# The free-slot seek takes the first acquirable row under FOR UPDATE SKIP
# LOCKED and the UPDATE stamps it, returning the acquired slot index and
# acquisition time. A denial returns nothing, keeping the bucket-wide
# retry-hint aggregate off the successful acquire path entirely; the
# caller runs _DENIAL_HINT_SQL_TEMPLATE only when no row came back.
#
# The acquirability predicate below, ``job_id is NULL or
# lease_expires_at < clock_timestamp()`` AND ``NOT draining``, is the
# definition of a free slot, and it has coupled readers: the dispatch
# claim's reservation-headroom gate (taskq/backend/_dispatch_sql.py's
# reservation_holdings / reservation_headroom / queue_cap_headroom
# CTEs) clamps an actor's admission to the acquirable count of the
# buckets its running jobs hold, using this same predicate (on
# statement_timestamp(), the claim's two-clock doctrine) - though
# reservation_holdings counts a holder only when it is worker-leased
# (``held_by_worker_id IS NOT NULL``), since a durable non-worker hold is
# not something a claim can ever compete for; ``sync_slots``' statement
# classifies excess rows with the holder half of it
# (``_SYNC_SLOTS_SQL_TEMPLATE``) and its in-memory twin
# (``_SlotState.is_free`` / ``is_acquirable``) splits the same two
# questions; and ``peek`` counts free rows with it. If this definition
# ever changes, those copies must change with it or the claim's damper
# drifts from the acquire's authority and a shrink's report drifts from
# the cap it enforces.
#
# ``draining`` is the cap's own verdict on a row (a shrink below its slot
# index, or a cleared cap): the slot is no longer part of the queue's
# capacity even though the row persists until its current holder releases
# it. Excluding it here is what makes a cap change bind a STALE worker -
# one whose registered reservation still believes the old slot count -
# because the truth lives on the row, not in the process.
#
# The last_used_at stamp rides the acquiring UPDATE, the same
# statement that modifies the row also refreshes its staleness mark,
# avoiding a dedicated stamping round trip. Only the acquired row is
# stamped; the fleet reclaim sweep groups by bucket and decides on
# max(last_used_at), so one fresh slot row keeps the whole bucket
# live.
_ACQUIRE_SQL_TEMPLATE = """\
WITH free_slot AS (
    SELECT slot_index FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
      AND NOT draining
      AND (job_id IS NULL OR lease_expires_at < clock_timestamp())
    ORDER BY slot_index
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE "{schema}".reservation_slots
SET job_id            = $2,
    held_by_worker_id = $3,
    acquired_at       = clock_timestamp(),
    lease_expires_at  = clock_timestamp() + $4 * INTERVAL '1 second',
    last_used_at      = clock_timestamp()
WHERE bucket_name = $1
  AND slot_index = (SELECT slot_index FROM free_slot)
RETURNING slot_index, acquired_at"""

# The denial-only retry hint, run on the same connection checkout only when
# _ACQUIRE_SQL_TEMPLATE acquired nothing. Its earliest held expiry is
# computed server-side (``clock_timestamp()``, the same clock the leases
# are stamped with and the free-slot predicate reads) so app↔DB clock skew
# cannot stretch or shrink it. It is NULL when no live-held row exists -
# slots freed between the acquire and this statement, every row free but
# row-locked by a peer acquire (the skip locked case), or a durable
# run-coupled hold - and the caller substitutes the flat constant.
# greatest clamps the microsecond skew between the WHERE's and the
# SELECT's own ``clock_timestamp()`` evaluations inside this one statement.
# Draining rows are excluded from the hint for the same reason they are
# excluded from the acquire: their holder releases into deletion, so its
# expiry frees no capacity and a hint computed from it would promise a
# retry that cannot succeed.
_DENIAL_HINT_SQL_TEMPLATE = """\
WITH live AS (
    SELECT min(lease_expires_at) AS earliest_expires_at
    FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
      AND job_id IS NOT NULL
      AND NOT draining
      AND lease_expires_at >= clock_timestamp()
)
SELECT CASE
           WHEN earliest_expires_at IS NULL THEN NULL
           ELSE GREATEST(EXTRACT(EPOCH FROM (earliest_expires_at - clock_timestamp())), 0)
       END::float8 AS retry_after_seconds
FROM live"""

# The last_used_at stamp rides the release exactly as it rides the
# acquire: the row the release frees is the row whose staleness must
# reset (a just-released bucket is mid-workflow, not idle).
#
# A draining row is the cap's surplus: the release DELETES it instead of
# freeing it, so a shrink that ran while the row was held leaves no
# reacquirable residue once its holder finishes (the cap cannot grow back
# behind the operator's back). ``locked`` classifies the row under its row
# lock: when a concurrent shrink commits while the release waits, EPQ returns
# the marked version and the delete arm runs. The two write arms are disjoint
# on that locked classification, so one statement safely carries both.
#
# The lease fence is a bound value, not a second statement: $4 is the
# lease's ``acquired_at`` when the caller holds a :class:`SlotLease` and
# NULL for a hand-rolled release (a plain ``int`` carries no fence). The
# locked selection tests it before either arm, so a zombie release can
# neither free its old slot nor delete a draining slot another worker has
# since re-acquired, and the fenced and unfenced cases cannot drift apart.
_RELEASE_SQL_TEMPLATE = """\
WITH locked AS MATERIALIZED (
    SELECT slot_index, draining
    FROM "{schema}".reservation_slots
    WHERE bucket_name       = $1
      AND slot_index        = $2
      AND held_by_worker_id = $3
      AND ($4::timestamptz IS NULL OR acquired_at = $4)
    FOR UPDATE
),
purged AS (
    DELETE FROM "{schema}".reservation_slots r
    USING locked l
    WHERE r.bucket_name = $1
      AND r.slot_index = l.slot_index
      AND l.draining
    RETURNING r.slot_index
)
UPDATE "{schema}".reservation_slots r
SET job_id            = NULL,
    held_by_worker_id = NULL,
    acquired_at       = NULL,
    lease_expires_at  = NULL,
    last_used_at      = clock_timestamp()
FROM locked l
WHERE r.bucket_name = $1
  AND r.slot_index = l.slot_index
  AND NOT l.draining"""

_SYNC_EXISTING_SQL_TEMPLATE = """\
SELECT slot_index FROM "{schema}".reservation_slots
WHERE bucket_name = $1
ORDER BY slot_index"""

# Rolling-shrink-safe bucket shape check, one statement for every requested
# bucket. A bucket is usable iff every desired index ``0..N-1`` exists and is
# NOT draining, and no row is negative or a non-draining excess index. The
# excess rows a shrink could not preempt are marked ``draining`` by
# ``sync_slots`` and fall into neither count, so a live shrink passes while its
# holders finish; a bare ``count(*) = slots`` check false-fails that same
# healthy shrink while reading a lost or draining desired row as normal.
# ``targets`` is the caller's already-deduplicated input, so the LEFT JOIN can
# never multiply a bucket's rows (which would inflate both counts).
_VERIFY_SLOT_SHAPES_SQL_TEMPLATE = """\
WITH targets AS MATERIALIZED (
    SELECT bucket_name, desired_slots
    FROM unnest(
        $1::text[],
        $2::int[]
    ) AS t(bucket_name, desired_slots)
),
shapes AS (
    SELECT
        t.bucket_name,
        t.desired_slots,
        count(r.slot_index) FILTER (
            WHERE r.slot_index >= 0
              AND r.slot_index < t.desired_slots
              AND NOT r.draining
        ) AS usable_desired_slots,
        count(r.slot_index) FILTER (
            WHERE r.slot_index < 0
               OR (
                   r.slot_index >= t.desired_slots
                   AND NOT r.draining
               )
        ) AS conflicting_slots
    FROM targets AS t
    LEFT JOIN "{schema}".reservation_slots AS r
      ON r.bucket_name = t.bucket_name
    GROUP BY t.bucket_name, t.desired_slots
)
SELECT
    bucket_name,
    desired_slots,
    usable_desired_slots,
    conflicting_slots
FROM shapes
WHERE usable_desired_slots <> desired_slots
   OR conflicting_slots <> 0
ORDER BY bucket_name"""

# One statement, one bucket, three row sets: true inserts, held (marked)
# excess rows, and deleted excess rows. The upsert attempts EVERY desired row
# in slot order, matching ensure_slots: it reports inserts, converges
# ``keyed`` toward false, clears a stale ``draining`` mark when the cap grows
# back over a row (held or free), and refreshes staleness whenever either
# side is keyed.
#
# The conflict arm is also the concurrency guard. Every production grower (this
# statement and ensure_slots) locks existing rows, so a grower either commits
# before reclaim's locking read (which then sees its latest marks/stamps) or
# waits behind reclaim and re-inserts the complete configured set afterwards.
# A snapshot-only UPDATE or DO-NOTHING insert cannot provide that invariant.
#
# ``excess`` takes the row lock on every excess row BEFORE classifying it, and
# that is what makes a shrink race-safe: an acquire that commits while this
# statement waits is re-read under the lock as HELD, so it is marked
# (``marked``) rather than deleted, and survives as held AND draining. Doing
# the mark and the delete as two arms of one statement is safe because the
# classification makes them disjoint - a row is either releasable or not - so
# their execution order (which SQL does not promise) cannot change the
# outcome; two unconditional arms over the same rows could not, because a
# DELETE that finds a row this same command already updated is silently
# skipped. ``ORDER BY slot_index`` takes the locks in ascending slot order,
# the same order the upsert arm walks the desired indices, so two concurrent
# reconcilers of one bucket cannot deadlock each other.
#
# ``$2 = 0`` is the cleared-cap state: no desired row exists, so every row is
# excess, all oversize rows are marked draining and the free ones deleted.
# Desired-row upserts and excess rows are disjoint by index, so the upsert
# never contends with the two excess arms.
_SYNC_SLOTS_SQL_TEMPLATE = """\
WITH authority AS MATERIALIZED (
    -- A queue-scoped bucket is fenced by the stored budget it read. Locking that
    -- row makes a concurrent operator write either win before this statement
    -- (which then reports the bucket stale and changes nothing) or land after
    -- it, never be overwritten by stale capacity. FOR SHARE, not FOR UPDATE:
    -- every tenant's bucket on one queue reconciles against the same row and
    -- those reconciles are independent, so they run in parallel while an
    -- operator's write still serializes behind them. Ordinary reservations pass
    -- $4 = NULL and bypass this guard.
    SELECT q.max_concurrent, q.max_concurrent_per_key
    FROM "{schema}".queues q
    WHERE $4::text IS NOT NULL
      AND q.name = $4
      -- Only a round_robin queue can own a partition budget. Asking here, the
      -- same way the admission path's own cap read does, keeps one definition
      -- of "this queue has a partition budget" instead of leaving the mode to
      -- an inference from the column's CHECK constraint.
      AND (NOT $5::bool OR q.mode = 'round_robin')
    FOR SHARE
),
authorized AS MATERIALIZED (
    -- $5 selects which stored budget the bucket is measured against: a queue
    -- cap against max_concurrent, a queue-partition bucket against
    -- max_concurrent_per_key. A queue-cap drain remains fenced against a
    -- replacement cap: a worker that read a clear must not drain a later
    -- re-cap's rows. An ordinary partition drain stays authorized after its
    -- budget vanished; $6 narrows an admission-driven retirement drain to that
    -- still-absent budget, so it cannot drain a replacement cap's new rows.
    SELECT $4::text IS NULL OR (
        $2::int = 0 AND (
            CASE WHEN $5::bool
                 THEN NOT $6::bool
                      OR (SELECT a.max_concurrent_per_key FROM authority a) IS NULL
                 ELSE (SELECT a.max_concurrent FROM authority a) IS NULL
            END
        )
    ) OR (
        $2::int > 0
        AND EXISTS (SELECT 1 FROM authority)
        AND (
            CASE WHEN $5::bool
                 THEN (SELECT a.max_concurrent_per_key FROM authority a)
                 ELSE (SELECT a.max_concurrent FROM authority a)
            END
        ) IS NOT DISTINCT FROM NULLIF($2::int, 0)
    ) AS matches
),
excess AS MATERIALIZED (
    SELECT slot_index,
           -- Releasable = the row holds nothing a survivor needs: unheld, or a
           -- lease that has expired (expiry is abandonment, the acquire hands
           -- that row to the next job). A holder with NO lease is a durable
           -- run-coupled hold, and ``NULL < now`` must not read as "expired"
           -- here: that is what kept a shrunken bucket's run holds unmarked
           -- and reacquirable after their release.
           job_id IS NULL
             OR (lease_expires_at IS NOT NULL
                 AND lease_expires_at < statement_timestamp()) AS releasable
    FROM "{schema}".reservation_slots
    WHERE bucket_name = $1
      AND slot_index >= $2::int
      AND (SELECT matches FROM authorized)
    ORDER BY slot_index
    FOR UPDATE
),
marked AS (
    UPDATE "{schema}".reservation_slots r
    SET draining = true
    FROM excess e
    WHERE r.bucket_name = $1
      AND r.slot_index = e.slot_index
      AND NOT e.releasable
      AND NOT r.draining
),
deleted AS (
    DELETE FROM "{schema}".reservation_slots r
    USING excess e
    WHERE r.bucket_name = $1
      AND r.slot_index = e.slot_index
      AND e.releasable
    RETURNING r.slot_index
),
upserted AS (
    INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index, keyed, last_used_at)
    SELECT $1, generate_series(0, $2::int - 1), $3::bool, clock_timestamp()
    WHERE (SELECT matches FROM authorized)
    ON CONFLICT (bucket_name, slot_index) DO UPDATE SET
        keyed = reservation_slots.keyed AND EXCLUDED.keyed,
        draining = false,
        last_used_at = clock_timestamp()
    WHERE reservation_slots.keyed OR EXCLUDED.keyed OR reservation_slots.draining
    RETURNING slot_index, OLD.slot_index IS NULL AS was_inserted
)
SELECT (SELECT coalesce(array_agg(slot_index ORDER BY slot_index), array[]::int[])
        FROM upserted WHERE was_inserted) AS inserted,
       (SELECT coalesce(array_agg(slot_index ORDER BY slot_index), array[]::int[])
        FROM deleted) AS deleted,
       (SELECT coalesce(array_agg(slot_index ORDER BY slot_index), array[]::int[])
        FROM excess WHERE NOT releasable) AS skipped_held,
       (SELECT matches FROM authorized) AS authorized"""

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
    """Result of a ``sync_slots`` call.

    ``stale_buckets`` names the queue-scoped targets whose stored budget no
    longer matched the one the call asked for, so the statement changed nothing
    in them (the authority fence). A caller reconciling a cap it just read must
    re-read and re-resolve rather than acquire against capacity the database
    refused; the boot-time and static-reservation callers have no such input
    and see it empty.
    """

    inserted: list[tuple[str, int]]
    deleted: list[tuple[str, int]]
    skipped_held: list[tuple[str, int]]
    stale_buckets: frozenset[str] = frozenset()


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
    rows a live lease holds, while the PG statement locks and classifies
    every excess row itself and reports the non-releasable ones directly.
    Everything else - the excess boundary, what counts as excess at all,
    and the report the caller gets - is this function's, so the two
    backends cannot drift apart on which rows a shrink leaves alone.

    ``skipped_held`` is what the caller marks ``draining``: a live holder is
    never preempted, but its slot stops being capacity the moment the cap
    dropped below it. ``delete`` rows need no mark - they leave the table.
    """
    indices = set(existing)
    excess = _excess_indices(indices, desired_slots)
    return SlotSyncPlan(
        insert=tuple(i for i in range(desired_slots) if i not in indices),
        delete=tuple(i for i in excess if i not in kept),
        skipped_held=tuple(i for i in excess if i in kept),
    )


@dataclass(frozen=True, slots=True)
class SlotSyncTarget:
    """One bucket's desired slot set for a reconcile pass.

    The reconcile's input, and deliberately not a
    :class:`ConcurrencyReservation`: an operator clears a queue's cap with
    ``max_concurrent = NULL``, and the drained state that leaves behind has
    no reservation to acquire from (``slots=0`` is rejected at construction
    because a limiter that can never admit is a configuration bug, while a
    cleared capability is a legitimate operator action).

    ``slots=0`` therefore means "drained": every existing row is excess, so
    a reconcile marks the held ones non-reacquirable and deletes the free
    ones. It is the same statement path a shrink takes, and it keeps the
    persistent slot keys while dropping their capacity.
    """

    name: str
    slots: int
    keyed: bool = False
    require_absent_partition_budget: bool = False

    @classmethod
    def of(cls, reservation: "ConcurrencyReservation") -> "SlotSyncTarget":
        """The target a registered reservation asks its bucket to hold."""
        return cls(name=reservation.name, slots=reservation.slots, keyed=reservation.keyed)

    @classmethod
    def drained(
        cls, name: str, *, require_absent_partition_budget: bool = False
    ) -> "SlotSyncTarget":
        """The target for a bucket whose cap was cleared: it keeps no slot.

        The explicit clear-to-unlimited path: no ``ConcurrencyReservation``
        can express it (``slots >= 1`` is a construction invariant), and the
        reconcile it feeds marks every row draining and deletes the free
        ones.

        ``require_absent_partition_budget`` is the admission retirement fence:
        drain only while the queue still has no partition budget. A replacement
        budget makes the statement a stale no-op instead of draining its rows.
        """
        return cls(
            name=name,
            slots=0,
            require_absent_partition_budget=require_absent_partition_budget,
        )


@dataclass(frozen=True, slots=True)
class _SlotState:
    """Single slot row in the in-memory table.

    ``keyed`` mirrors the PG ``reservation_slots.keyed`` column (migration
    01.00.10_02): rows materialised by a keyed reservation carry the
    fleet-reclaimable mark. Preserved by every state-rebuilding statement
    below exactly as PG's statements preserve it, acquire/release/extend
    never flip the mark, only ``ensure_slots(keyed=...)`` stamps it at
    materialisation.

    ``draining`` mirrors ``reservation_slots.draining`` (migration
    01.00.50_01): the row is surplus to a cap that shrank below its slot
    index, or to a cap that was cleared. It stays occupied until its holder
    releases it, and the release then deletes it rather than freeing it, so
    the old larger cap cannot creep back.
    """

    job_id: UUID | None = None
    worker_id: UUID | None = None
    acquired_at: datetime | None = None
    lease_expires_at: datetime | None = None
    keyed: bool = False
    draining: bool = False

    def is_free(self, now: datetime) -> bool:
        """Whether the row holds no live claim: unheld, or lease expired.

        The one in-memory definition of "free": no holder, or a lease that
        has expired (expiry is abandonment, the acquire CTE hands the same
        row to the next job). ``sync_slots`` reads it to classify excess
        rows, and it deliberately ignores ``draining`` - a draining row that
        lost its holder is still free, so a reconcile deletes it instead of
        preserving it forever. Whether a free row can actually be acquired
        is :meth:`is_acquirable`'s question, and the two cannot disagree
        about which rows the bucket can still admit work from.
        """
        if self.job_id is None:
            return True
        return self.lease_expires_at is not None and self.lease_expires_at < now

    def is_acquirable(self, now: datetime) -> bool:
        """Whether the acquire statement's free-slot predicate admits this row.

        Free AND not draining, exactly the PG acquire CTE's
        ``NOT draining AND (job_id IS NULL OR lease_expires_at < ...)``.
        """
        return not self.draining and self.is_free(now)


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
                if slot.is_acquirable(now):
                    bucket[i] = _SlotState(
                        job_id=job_id,
                        worker_id=worker_id,
                        acquired_at=now,
                        lease_expires_at=now + lease,
                        keyed=slot.keyed,
                    )
                    return SlotLease(i, now)

            # Every slot is held with a live lease, or draining: the honest
            # re-attempt time is the earliest expiry among the holders whose
            # release can actually free capacity, plus the safety margin,
            # mirroring the PG denial hint statement. A draining row's
            # release deletes it instead of freeing it, so its expiry can
            # never admit a new job and contributes no hint (PG excludes the
            # same rows from its live-lease aggregate). A durable workflow run hold
            # has no lease, and an expired lease is acquirable above, so
            # neither contributes an expiry; with none at all the
            # flat constant is the fallback, as it is on PG for the skip
            # locked case. The live filter guarantees expiry >= now, so no
            # clamp is needed here, the PG statement's greatest covers the
            # microsecond skew between its own two clock_timestamp() reads,
            # which a single clock read has none of.
            live_expiries = [
                slot.lease_expires_at
                for slot in bucket.values()
                if slot.job_id is not None
                and not slot.draining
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
        """Free the slot held by *worker_id*, deleting it when it drains.

        Fenced when *slot_index* is a :class:`SlotLease`: a stale lease's
        release frees (and deletes) nothing. A draining row is surplus to a
        cap that shrank below it, so freeing it would hand the old cap back
        one slot at a time; it leaves the table instead, exactly as the PG
        release's delete arm does.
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
            if slot.draining:
                del bucket[slot_index]
                return True
            bucket[slot_index] = _SlotState(keyed=slot.keyed)
            return True

    def extend_leases(self, worker_id: UUID, lock_lease: timedelta) -> int:
        now = self._clock.now()
        count = 0
        with self._lock:
            for bucket in self._buckets.values():
                for i, slot in bucket.items():
                    if slot.worker_id == worker_id and slot.job_id is not None:
                        # A draining slot keeps its mark across a heartbeat: an
                        # extended lease must not turn surplus capacity back
                        # into capacity (the mirror of the PG lease UPDATE,
                        # which touches no other column).
                        bucket[i] = replace(slot, lease_expires_at=now + lock_lease)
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

    def bucket_exists(self, bucket_name: str) -> bool:
        """Whether the bucket exists, including an explicitly drained empty one."""
        with self._lock:
            return bucket_name in self._buckets

    def get_slot_indices(self, bucket_name: str) -> list[int]:
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return []
            return sorted(bucket)

    def peek_slots(self, bucket_name: str) -> tuple[int, int]:
        """Return ``(free_count, held_count)`` for *bucket_name*.

        ``free_count`` is the acquirable count (draining rows excluded) and
        ``held_count`` its complement, so the two always sum to the row
        count: a row held out by the drain is capacity the bucket is not
        offering, which is what an operator reading the two needs to see.
        """
        now = self._clock.now()
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return (0, 0)
            free = sum(1 for slot in bucket.values() if slot.is_acquirable(now))
            return (free, len(bucket) - free)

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
        held-slot-preserving shrinks), delete excess free slots, and mark
        the excess rows a live lease holds ``draining``. Slot indices are
        persistent keys and never shift, matching the PG model. *keyed* is
        the bucket's lifecycle class, stamped on every slot this call
        creates. Existing rows below the cap keep their mark on a keyed sync
        and converge to false on every static sync, matching the PG upsert,
        and a cap that grows back over a row clears its ``draining`` mark
        whether the row is held or free.

        ``desired_slots=0`` is the cleared-cap state, exactly as in the PG
        statement: every row is excess, so the held ones are marked and the
        free ones deleted.
        """
        now = self._clock.now()
        with self._lock:
            bucket = self._buckets.setdefault(bucket_name, {})
            plan = plan_slot_sync(
                bucket.keys(),
                {i for i, slot in bucket.items() if not slot.is_free(now)},
                desired_slots,
            )
            # Held rows the cap no longer covers stay allocated and stop
            # being capacity; their release deletes them.
            for i in plan.skipped_held:
                bucket[i] = replace(bucket[i], draining=True)
            for i in plan.delete:
                del bucket[i]
            for i in plan.insert:
                bucket[i] = _SlotState(keyed=keyed)
            for i, slot in list(bucket.items()):
                if i < desired_slots and (slot.draining or slot.keyed != keyed):
                    bucket[i] = replace(slot, draining=False, keyed=slot.keyed and keyed)

        return SyncResult(
            inserted=[(bucket_name, i) for i in plan.insert],
            deleted=[(bucket_name, i) for i in plan.delete],
            skipped_held=[(bucket_name, i) for i in plan.skipped_held],
        )


def _validate_schema(schema: str) -> None:
    require_schema(schema)


class ConcurrencyReservation:
    """Concurrency reservation using pre-allocated slot rows.

    Raises :class:`ValueError` if ``slots`` is not an integer ``>= 1`` or
    ``lease`` is not a positive ``timedelta``/finite numeric seconds
    representable as a positive ``timedelta``. ``bool``, non-integral, and
    non-finite values are rejected rather than coerced.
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
        "_denial_hint_sql",
        "_ensure_sql",
        "_keyed",
        "_lease",
        "_lock_lease",
        "_name",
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
        slots = require_positive_int(slots, field="slots")
        lease_td = require_positive_duration(lease, field="lease")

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
        self._denial_hint_sql = _DENIAL_HINT_SQL_TEMPLATE.format(schema=schema)
        self._release_sql = _RELEASE_SQL_TEMPLATE.format(schema=schema)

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
        async with _bounded_checkout(
            pool, "reservation_ensure_slots", acquire_timeout=timeout
        ) as conn:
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
        async with _bounded_checkout(
            pool, "reservation_slot_rows_exist", acquire_timeout=timeout
        ) as conn:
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
            # Materialise a static bucket on first use only. Re-ensuring an
            # existing bucket would recreate rows deleted by a shrink and
            # resurrect capacity a stale caller no longer owns. Keyed buckets
            # retain their empty-bucket self-heal, matching the registry's PG
            # recovery path after fleet reclamation.
            if (
                self._table.get_slot_count(self._name) == 0
                if self._keyed
                else not self._table.bucket_exists(self._name)
            ):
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

        # No explicit transaction: a successful acquire is one autocommit
        # data-modifying-CTE statement whose FOR UPDATE SKIP LOCKED row
        # lock lives exactly as long as that statement, and a denial adds
        # one hint read on the same checkout; begin/COMMIT would only add
        # round trips per reserved job.
        slot_lease: SlotLease | None = None
        hint_seconds: float | None = None
        async with _bounded_checkout(pool, "reservation_acquire", acquire_timeout=timeout) as conn:
            row = await conn.fetchrow(
                self._acquire_sql,
                self._name,
                job_id,
                worker_id,
                self._lease.total_seconds(),
            )
            if row is not None:
                slot_lease = SlotLease(row["slot_index"], row["acquired_at"])
            else:
                # Denial only: read the earliest live non-draining held
                # lease on the same connection checkout. NULL when no such
                # row is readable (slots freed since the acquire, skip
                # locked, durable holds); the flat constant is the fallback.
                hint_row = await conn.fetchrow(self._denial_hint_sql, self._name)
                if hint_row is not None:
                    hint_seconds = hint_row["retry_after_seconds"]

        if slot_lease is None:
            # The margin is added client-side so both arms, this and the
            # in-memory twin, share one definition of it.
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
            await conn.execute(
                self._release_sql,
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
        """Return ``{"free_count": int, "total_slots": int, "held_count": int}``.

        ``free_count`` is what the bucket can still admit (draining rows
        excluded) and ``held_count`` is every other row, so the two always
        sum to the stored row count. When *pool* is ``None``, the in-memory
        table is used.
        """
        if pool is None:
            if self._table is None:
                raise RuntimeError(
                    "pool=None but no in-memory table, pass clock= at "
                    "construction for in-memory peek, or supply a PG pool"
                )
            free, held = self._table.peek_slots(self._name)
            return {"free_count": free, "total_slots": free + held, "held_count": held}

        require_schema(self._schema)
        schema = self._schema

        # Schema-name interpolation ; schema_name is
        # pre-validated against _IDENT_RE at WorkerSettings load time.
        peek_sql = (
            f"SELECT count(*) FILTER (WHERE NOT draining AND (job_id IS NULL OR lease_expires_at < clock_timestamp())) AS free_count, "  # noqa: S608
            f"count(*) AS total_slots, "
            f"count(*) FILTER (WHERE draining OR (job_id IS NOT NULL AND (lease_expires_at IS NULL OR lease_expires_at >= clock_timestamp()))) AS held_count "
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


# One queue's stored per-partition budget, read on the admission path when a
# bucket's fenced reconcile was rejected: the caller re-resolves against what
# the database holds now rather than against the snapshot that was refused.
# Absent row, a strict_fifo queue, or a cleared cap all read as "no partition
# budget", which is exactly the caller's one branch.
_QUEUE_PARTITION_CAP_SQL_TEMPLATE = """\
SELECT max_concurrent_per_key
FROM "{schema}".queues
WHERE name = $1
  AND mode = 'round_robin'"""


def _authority_of(bucket_name: str) -> tuple[str, bool] | None:
    """The ``queues`` row a bucket is fenced against, and which budget measures it.

    ``(queue, False)`` for a queue's fleet-wide cap (measured against
    ``max_concurrent``), ``(queue, True)`` for a queue-partition bucket
    (measured against ``max_concurrent_per_key``), and ``None`` for every
    bucket nothing fences: a static or keyed reservation, whose configured slot
    count is its own authority.
    """
    partition_queue = queue_partition_queue_of(bucket_name)
    if partition_queue is not None:
        return partition_queue, True
    if bucket_name.startswith(QUEUE_CONCURRENCY_PREFIX):
        return bucket_name.removeprefix(QUEUE_CONCURRENCY_PREFIX), False
    return None


async def read_queue_partition_cap(
    conn: "asyncpg.Connection | ConnLike",
    queue: str,
    *,
    schema: str,
) -> int | None:
    """*queue*'s stored per-partition budget, or ``None`` when it has none.

    One row, one round trip, called only where the admission path must
    re-resolve against the database: a fenced reconcile was rejected as stale,
    or a partition bucket's rows vanished and the heal must re-materialize
    against the current budget rather than the snapshot it was holding. Both
    callers treat "no budget" as retirement, so an absent row, a queue flipped
    to ``strict_fifo``, and a cleared cap share one answer.
    """
    require_schema(schema)
    row = await conn.fetchrow(_QUEUE_PARTITION_CAP_SQL_TEMPLATE.format(schema=schema), queue)
    if row is None:
        return None
    cap = row["max_concurrent_per_key"]
    return None if cap is None else int(cap)


async def sync_slots_with_conn(
    conn: "asyncpg.Connection | ConnLike",
    targets: Iterable[SlotSyncTarget],
    *,
    schema: str = "taskq",
) -> SyncResult:
    """Reconcile each target bucket's slot rows on a connection the caller owns.

    The one slot-reconciliation seam: the operator setters run it in the same
    transaction as the ``queues`` write they belong to, the bootstrap runs it
    on a checked-out connection, the partition-admission path runs it to fence a
    bucket against the stored per-partition budget, and :func:`sync_slots` is
    the pool-shaped wrapper. One statement per bucket (see
    ``_SYNC_SLOTS_SQL_TEMPLATE``), each atomic on its own, so a caller inside a
    transaction gets the whole pass in that transaction and a concurrent reader
    never observes a half-reconciled bucket. Queue-scoped targets (a queue's
    fleet-wide cap and a queue partition's budget) are additionally fenced
    against the current ``queues`` row under that row's share lock, so a
    reconcile based on a stale read changes nothing and reports itself in
    :attr:`SyncResult.stale_buckets` rather than overwriting a newer budget.

    A *target* with ``slots=0`` drains its bucket (a cleared cap): every
    existing row is excess, so held rows are marked ``draining`` and free ones
    leave. A queue-cap drain is refused if a replacement cap has appeared;
    an ordinary partition drain remains authorized after its budget vanishes.
    ``require_absent_partition_budget`` applies that same replacement fence to
    an admission-driven partition retirement. Empty *targets* mean no database
    work at all.

    "Free" / "held" use the same definition as the acquire CTE: a slot row
    with an EXPIRED lease is acquirable, hence deletable; rows with a live
    lease or a durable run-coupled hold are marked ``draining`` and reported
    as ``skipped_held``. Such a hold (``job_id`` set,
    ``lease_expires_at IS NULL``) is kept and marked rather than deleted,
    matching the in-memory table. Treating expired-lease rows as held would
    let a dead worker's leaked slots defeat a shrink indefinitely, the rows
    stay acquirable, so the old larger cap would keep being honored.

    ``skipped_held`` therefore names the excess rows THIS call marked and
    left in place - the ``excess`` rows the statement's own locked
    classification found non-releasable - a row an acquire won under the
    statement's row lock (it is reported held, and marked draining, so it
    can never be re-acquired once released). The report never hides a row
    that is genuinely holding capacity back, which is the direction an
    operator acts on.
    """
    targets = list(targets)
    if not targets:
        return SyncResult(inserted=[], deleted=[], skipped_held=[])
    _validate_schema(schema)
    sync_sql = _SYNC_SLOTS_SQL_TEMPLATE.format(schema=schema)
    all_inserted: list[tuple[str, int]] = []
    all_deleted: list[tuple[str, int]] = []
    all_skipped: list[tuple[str, int]] = []
    stale: set[str] = set()
    for target in targets:
        authority = _authority_of(target.name)
        # Exactly one row: the final SELECT is a FROM-less aggregate.
        (row,) = await conn.fetch(
            sync_sql,
            target.name,
            target.slots,
            target.keyed,
            None if authority is None else authority[0],
            False if authority is None else authority[1],
            target.require_absent_partition_budget,
        )

        inserted = sorted(int(i) for i in row["inserted"])
        deleted = sorted(int(i) for i in row["deleted"])
        # The statement classified every excess row under its row lock, so
        # the ones it marked rather than deleted are the shrink's report -
        # no pre-statement snapshot is needed to derive them.
        skipped = sorted(int(i) for i in row["skipped_held"])
        if not row["authorized"]:
            # Nothing was written: the fence found a different stored budget.
            stale.add(target.name)

        all_inserted.extend((target.name, i) for i in inserted)
        all_deleted.extend((target.name, i) for i in deleted)
        all_skipped.extend((target.name, i) for i in skipped)

        logger.debug(
            "reservation-sync-slots",
            bucket_name=target.name,
            inserted=len(inserted),
            deleted=len(deleted),
            skipped=len(skipped),
            stale=not row["authorized"],
        )

    return SyncResult(
        inserted=all_inserted,
        deleted=all_deleted,
        skipped_held=all_skipped,
        stale_buckets=frozenset(stale),
    )


async def sync_slots(
    reservations: list[ConcurrencyReservation],
    pool: "asyncpg.Pool",
    *,
    schema: str = "taskq",
    timeout: "float | None" = None,  # noqa: ASYNC109  # Why: the bound is a per-call deadline the caller passes, not an enclosing asyncio.timeout scope.
) -> SyncResult:
    """Synchronise slot rows to match the registered reservation config.

    The pool-shaped wrapper around :func:`sync_slots_with_conn`, for callers
    that own no connection: one checkout for the whole pass.

    *timeout* bounds the WHOLE pass, one connection checkout and one
    statement per reservation, so a call costs O(reservations) round trips
    and a wedged store must not park the caller past the bound. Raises
    :class:`TimeoutError` when it fires (a reservation whose statement
    already committed stays synced; the pass is safe to re-run). ``None``
    (the default) keeps the unbounded shape for callers that manage their
    own deadline.
    """
    _validate_schema(schema)
    targets = [SlotSyncTarget.of(res) for res in reservations]

    async def _sync_all() -> SyncResult:
        if not targets:
            # Bootstrap calls this unconditionally, including workers with no
            # reservations. Zero buckets means zero database work (and no new
            # startup dependency on a pool checkout), exactly as the per-bucket
            # loop provided before the shared-checkout optimization.
            return SyncResult(inserted=[], deleted=[], skipped_held=[])
        # One checkout for the whole pass. Each statement is its own implicit
        # transaction, so holding the connection across the loop costs nothing
        # and saves the pool's per-acquire reset round trip on every
        # reservation but the first.
        async with pool.acquire() as conn:
            return await sync_slots_with_conn(conn, targets, schema=schema)

    if timeout is not None:
        return await asyncio.wait_for(_sync_all(), timeout=timeout)
    return await _sync_all()


def _desired_slots_by_bucket(
    reservations: Sequence[ConcurrencyReservation],
) -> dict[str, int]:
    """One desired slot count per bucket, in bucket-name order.

    A reservation shared by a vanilla actor and a workflow node reaches the
    worker's registry once per declaration, so the same bucket is commonly
    requested twice. The verification statement joins its targets against the
    slot rows, so a repeated target would multiply that bucket's counts and
    fail a healthy bucket; each name is therefore checked once. Two different
    counts for one bucket name are a caller error - a bucket has exactly one
    slot set - and are rejected before the database is touched.
    """
    desired_slots: dict[str, int] = {}
    for reservation in reservations:
        known = desired_slots.setdefault(reservation.bucket_name, reservation.slots)
        if known != reservation.slots:
            raise ValueError(
                f"conflicting slot counts for reservation bucket "
                f"{reservation.bucket_name!r}: {known} and {reservation.slots}"
            )
    return dict(sorted(desired_slots.items()))


async def verify_reservation_slots(
    reservations: Sequence[ConcurrencyReservation],
    pool: "asyncpg.Pool",
    *,
    schema: str = "taskq",
    timeout: "float | None" = None,  # noqa: ASYNC109  # Why: the bound is a per-call deadline the caller passes, not an enclosing asyncio.timeout scope.
) -> None:
    """Verify that every requested bucket's stored slot rows can serve its cap.

    Raises :class:`~taskq.exceptions.ReservationSlotShapeError` naming every
    bucket whose stored rows cannot serve the indices ``0..N-1``: a missing
    desired index, a desired index marked ``draining``, a negative index, or an
    excess index that is not ``draining``. Held rows pass - a bucket's usable
    shape is its row set, not its current occupancy - and so do the draining
    excess rows an active rolling shrink leaves behind (``slot_index >= N``
    marked ``draining`` by :func:`sync_slots`), which is what makes this check
    safe to run against a shrinking fleet.

    All buckets are verified in ONE set-based statement, so a pass costs one
    connection checkout and one round trip however many reservations are
    requested; an empty *reservations* performs no database work at all.
    Duplicate entries are verified once (a reservation shared across actors is
    collected once per declaration), and two different slot counts for one
    bucket name raise :class:`ValueError` before the database is touched.

    *timeout* bounds the whole pass - the pool checkout and the statement - and
    raises :class:`TimeoutError` when it fires, so a wedged table lock or a
    starved pool cannot park the caller. ``None`` (the default) keeps the
    unbounded shape for callers that manage their own deadline.
    """
    _validate_schema(schema)
    desired_slots = _desired_slots_by_bucket(reservations)
    if not desired_slots:
        return

    async def _verify() -> list[ReservationSlotShapeViolation]:
        sql = _VERIFY_SLOT_SHAPES_SQL_TEMPLATE.format(schema=schema)
        async with pool.acquire() as conn:
            rows = await conn.fetch(sql, list(desired_slots), list(desired_slots.values()))
        return [
            ReservationSlotShapeViolation(
                bucket_name=str(row["bucket_name"]),
                desired_slots=int(row["desired_slots"]),
                usable_slots=int(row["usable_desired_slots"]),
                conflicting_slots=int(row["conflicting_slots"]),
            )
            for row in rows
        ]

    if timeout is not None:
        violations = await asyncio.wait_for(_verify(), timeout=timeout)
    else:
        violations = await _verify()
    if violations:
        raise ReservationSlotShapeError(violations)
