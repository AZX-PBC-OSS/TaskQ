"""Shared state for the maintenance leader: sweep context, constants, and
prune/archive-expiry primitives.

Canonical home for everything ``leader.py`` and ``_leader_sweeps.py`` both
need, so neither module has to reach into the other. ``leader.py`` imports
from here to build its public re-exports; ``_leader_sweeps.py`` imports from
here for the sweep loops' shared helpers and SQL. This module must not import
from either of them.
"""

import asyncio
import contextlib
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import Final
from uuid import UUID

import asyncpg
import structlog

from taskq._advisory import (
    ADVISORY_XACT_LOCK_SHARED_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the archive writer window's shared acquire on the same hashtextextended key convention; a local copy would drift from the exclusive twin it must pair with.
    ADVISORY_XACT_LOCK_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the one transaction-scoped advisory-acquire statement on the shared hashtextextended key convention, the twin the unlock template already lives there for; a local copy would drift from the convention it mirrors.
)
from taskq._reaper import cancel_and_reap_tasks
from taskq.actor_config import normalize_retention_days
from taskq.backend._batch_sql import open_member_where
from taskq.backend._protocol import Backend, ConnLike
from taskq.backend._retention_floor import (
    RetentionPolicyProbe,
    probe_retention_policy_with_availability,
    retention_policy_floor,
)
from taskq.backend._sql_fragments import effective_routing_queue_sql
from taskq.backend._sql_templates import COPY_FROM_COLUMNS
from taskq.backend._sweeps import (
    SweepBatchSizer,
    _existing_wf_relations,  # pyright: ignore[reportPrivateUsage]  # Why: the shared privilege-blind catalog probe; the prune's disabled-holds warning must not require wf_* grants, which is exactly the deployment shape it warns about.
    _run_bounded_batch,  # pyright: ignore[reportPrivateUsage]  # Why: the prune family runs its batches through the same bounded-batch machinery as the backend sweeps (the transaction, the SET LOCAL batch-timeout, the failure arms); importing the runner (rather than restating its epilogue) is what keeps the two from drifting.
)
from taskq.backend.clock import Clock
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining
    _RESTORE_SUFFIX,  # pyright: ignore[reportPrivateUsage]  # Why: the crashed-swap relation-name contract the disable's census and this module's orphan-cleanup parent population share; one definition in the shared constants home.
    _TRASH_SUFFIX,  # pyright: ignore[reportPrivateUsage]  # Why: as _RESTORE_SUFFIX.
    ARCHIVE_COPY_WINDOW_LOCK_PURPOSE,
    ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_PRUNE_BATCH_SIZE,
    DEFAULT_PRUNE_RETENTION,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    WF_ON_TERMINAL_PENDING_KEY,
    require_schema,
    schema_lock_name,
    validate_positive,
)
from taskq.dlq import (
    _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE as _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: re-exported so the sweep's statement bundle stays in one place; the definition lives in the driver-free taskq.dlq so the backend read and taskq.insights execute the same text.
)
from taskq.obs import (
    get_logger,
    record_archived_jobs,
    record_expired_archive_jobs,
    record_pruned_jobs,
    record_sweep_batch_size,
    record_sweep_batch_size_configured,
    record_sweep_duration,
    record_sweep_rows,
)
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import WorkerSettings
from taskq.types import ArchiveExpiryResult, PruneResult
from taskq.worker.deps import WorkerDeps

__all__ = [
    "ArchiveExpiryResult",
    "PruneResult",
    "SweepContext",
    "archive_expiry_sweep",
    "cleanup_orphan_archive_attempts",
    "cleanup_stale_workers",
    "complete_stale_batches",
    "prune_terminal_jobs",
]

log: structlog.stdlib.BoundLogger = get_logger(__name__)


async def _wait_for_any(
    *events: asyncio.Event,
    timeout: float | None = None,  # noqa: ASYNC109  # Why: per-call bounded wait matching the leader loop's established wait-helper shape.
) -> None:
    """Wait until any of *events* is set or *timeout* elapses, reaping waiters.

    Waiter tasks are always created and awaited through ``asyncio.wait`` so
    callers still yield to the event loop when an event is already set or
    *timeout* is non-positive. Callers re-read their gate after the return
    because events are wake signals, never decisions. Every exit path cancels
    and reaps all pending waiter tasks before returning or propagating the
    caller's own cancellation.
    """
    waiters = [asyncio.create_task(event.wait()) for event in events]
    try:
        await asyncio.wait(waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
    finally:
        await cancel_and_reap_tasks(waiters)


async def _park_while_not_leading(  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    deps: WorkerDeps,
    shutdown: asyncio.Event,
    *,
    liveness_name: str | None = None,
) -> None:
    """Park a leader-gated loop until this pod leads again, or shutdown.

    ``liveness_name`` drops the loop's detector-2 registration so a parked
    follower is never mistaken for a stale loop. A set ``is_leader`` with a
    lapsed term waits one election stand-down cadence instead of spinning on an
    already-set event while the election loop clears the flag. Once shutdown
    has begun (``shutdown_start_event``), the pod will never lead again, so
    the park waits directly on the worker-wide ``shutdown`` and returns -
    parked loops neither spin nor wake on a still-set ``is_leader``.
    """
    if liveness_name is not None:
        deps.liveness.forget(liveness_name)
    if deps.shutdown_start_event.is_set():
        await shutdown.wait()
        return
    if shutdown.is_set():
        return
    if deps.is_leader.is_set():
        # Flag-up / trust-lapsed window: wait one election stand-down cadence
        # rather than spinning on an already-set event.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(shutdown.wait(), timeout=1.0)
        return
    await _wait_for_any(deps.is_leader, shutdown)


_TERMINAL_NOT_IN = "NOT IN (" + ",".join(f"'{s}'" for s in TERMINAL_STATUSES) + ")"

_EK1 = "scheduled_wake_backend_unimplemented"
_EK2 = "sweep_expired_locks_backend_unimplemented"
_EK3 = "sweep_deadline_exceeded_backend_unimplemented"

# Split so a timed-out sweep call can record its duration without a row
# sample: the row count is bound by the awaited call the deadline aborted,
# and a 0-row sample would be indistinguishable from a healthy empty sweep.


def _metric_duration(name: str, start: float) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    record_sweep_duration(name, (time.monotonic() - start) * 1000.0)


def _metric_rows(name: str, count: int) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    record_sweep_rows(name, count)


def _dbg(ev: str, ki: str, co: int, st: float) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    log.debug(ev, kind=ki, rows_affected=co, duration_ms=int((time.monotonic() - st) * 1000))


def _err(ev: str, ki: str, wi: UUID, ex: Exception) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    log.error(ev, kind=ki, worker_id=str(wi), error=repr(ex))


@dataclass(frozen=True, slots=True)
class SweepContext:
    """The subset of ``MaintenanceLeader`` state the sweep loops need.

    Built once by ``MaintenanceLeader`` and passed into the module-level
    sweep-loop functions in ``_leader_sweeps.py`` so those functions do not
    depend on the ``MaintenanceLeader`` type (which would reintroduce the
    circular import this module exists to avoid).
    """

    deps: WorkerDeps
    backend: Backend
    clock: Clock
    worker_id: UUID
    # The worker's resolved rate-limit registry, consumed by the de-gated
    # keyed-eviction block in ``_sweep_loop`` (every worker sweeps its own
    # registry each tick, leader or not); None for ad-hoc SweepContext
    # constructions outside worker bootstrap → module-singleton fallback.
    rate_limit_registry: RateLimitRegistry | None = None
    # Process-local mutex shared with ``MaintenanceLeader._wf_emit_capacity_drain_once``
    # so the periodic ``wf_emit_intent_drain`` fallback never runs concurrently
    # with the event/backfill drain arm on the same leader (avoiding duplicate
    # pending-intent scans, ``wf_emit_intent_rotation`` races, and lock-stealing
    # between multi-chunk transactions).
    wf_emit_drain_lock: asyncio.Lock | None = None


_HHMM_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def _schedule_utc_to_cron(hhmm: str) -> str:  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    m = _HHMM_RE.match(hhmm)
    if m is None:
        raise ValueError(f"invalid HH:MM schedule: {hhmm!r}")
    minute, hour = int(m.group(2)), int(m.group(1))
    return f"{minute} {hour} * * *"


def _build_retention_per_status(  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    settings: WorkerSettings,
) -> dict[str, timedelta]:
    return {
        "succeeded": settings.prune_retention_succeeded,
        "failed": settings.prune_retention_failed,
        "cancelled": settings.prune_retention_cancelled,
        "crashed": settings.prune_retention_abandoned,
        "abandoned": settings.prune_retention_abandoned,
    }


_ACTOR_RETENTION_SQL = (
    "SELECT actor, metadata->>'retention_days' AS retention_days "
    'FROM "{schema}".actor_config '
    "WHERE metadata ? 'retention_days'"
)


async def _load_actor_retention_overrides(  # pyright: ignore[reportUnusedFunction]  # Why: imported by leader.py and _leader_sweeps.py
    conn: ConnLike,
    schema: str = "taskq",
) -> dict[str, timedelta]:
    if not _IDENT_RE.match(schema):
        return {}
    sql = _ACTOR_RETENTION_SQL.format(schema=schema)
    rows = await conn.fetch(sql)
    result: dict[str, timedelta] = {}
    for row in rows:
        actor: str = row["actor"]
        try:
            days = normalize_retention_days(row["retention_days"])
        except ValueError as exc:
            log.warning(
                "actor-retention-override-invalid",
                kind="actor_retention_override_invalid",
                actor=actor,
                reason=str(exc),
            )
            continue
        result[actor] = timedelta(days=days)
    return result


_CLEANUP_STALE_WORKERS_SQL = """\
-- Bounded batch + MATERIALIZED, same rationale as the bounded sweeps in
-- taskq.backend._sweeps: LIMIT $3 caps how many workers one call may
-- delete, and because the DDL ON DELETE clauses fan out per deleted
-- worker (maintenance_leader cascade, job_attempts SET NULL rewrites),
-- the window is what bounds the referential rewrite set per
-- transaction; MATERIALIZED stops the planner from inlining the
-- LIMIT-ed CTE into the DELETE in a way that could delete more rows
-- than the LIMIT. No ORDER BY: the workers table is a small membership
-- table (one row per live worker), so the snap's scan is cheap however
-- it plans, and every windowed row is deleted by this same statement,
-- so the stale set shrinks monotonically per committed batch.
-- statement_timestamp() (STABLE) rather than clock_timestamp() (VOLATILE)
-- lets workers_last_seen_idx serve the staleness bound as an Index Cond
-- instead of a post-scan filter, same derivation as the sweep snaps in
-- taskq.backend._sweeps (see that module's docstring for the measured
-- plans); harmless here at membership-table scale, uniform with the
-- sweeps, and it keeps this snap correct-by-shape if workers ever grows.
WITH stale AS MATERIALIZED (
    SELECT id
    FROM "{schema}".workers
    WHERE last_seen_at < statement_timestamp() - $1::interval
      AND id != $2
    LIMIT $3
)
DELETE FROM "{schema}".workers w
USING stale
WHERE w.id = stale.id"""


async def cleanup_stale_workers(
    conn: ConnLike,
    *,
    worker_id: UUID,
    staleness: timedelta,
    schema: str = "taskq",
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
) -> int:
    """Delete worker rows whose ``last_seen_at`` exceeds *staleness*, one
    bounded batch per call.

    One call deletes at most ``batch_size`` workers in one short
    transaction; repeated calls drain the stale set a batch at a time.
    The caller's *worker_id* is never deleted. Returns the number of
    worker rows removed by this call. Worker-level cascade
    (``maintenance_leader``, ``job_attempts``) is handled by the DDL
    ``ON DELETE`` clauses, no extra sweeping needed, and the window
    bounds workers per call, which bounds that per-worker fan-out per
    transaction: a whole-fleet crash drains in committed batches instead
    of one transaction rewriting every stale worker's attempt history.
    """
    require_schema(schema)
    sql = _CLEANUP_STALE_WORKERS_SQL.format(schema=schema)
    tag = await conn.execute(sql, staleness, worker_id, batch_size)
    return int(tag.rsplit(" ", 1)[-1]) if tag else 0


_ROUTED_QUEUE_SQL = effective_routing_queue_sql("j", "ac")
_ROUTED_ACTOR_JOIN_SQL = (
    'LEFT JOIN LATERAL (SELECT ac.queue FROM "{schema}".actor_config ac '
    "WHERE ac.actor = j.actor) ac "
    "ON j.assignment_routed AND j.queue_override IS NULL "
)

_QUERY_QUEUE_DEPTH_SQL_TEMPLATE = (
    'SELECT __ROUTED_QUEUE__ AS queue, count(*) FROM "{schema}".jobs j '
    + _ROUTED_ACTOR_JOIN_SQL
    + "WHERE j.status IN ('pending', 'scheduled') GROUP BY __ROUTED_QUEUE__"
).replace("__ROUTED_QUEUE__", _ROUTED_QUEUE_SQL)

#: Queue pause state: one row per configured queue, the flag and the
#: seconds since it was paused (NULL while running). Read in the same tick
#: and on the same connection as the depth gauges so an operator can join
#: ``taskq.queue.paused`` against ``taskq.queue.depth`` on ``queue`` and
#: read one moment. The age is computed server-side: subtracting this
#: process's clock from a database timestamp measures the clock skew
#: between the leader pod and Postgres, not the pause.
#:
#: Only configured queues appear (a queue with no row runs on the
#: defaults), which is the same population every other queue-config read
#: in TaskQ uses. statement_timestamp() (stable) for the same reason as
#: the sibling samplers: one tick is one moment.
_QUERY_QUEUE_PAUSED_SQL_TEMPLATE = (
    "SELECT name, CASE WHEN paused_at IS NULL THEN 0 ELSE 1 END AS paused, "
    "EXTRACT(EPOCH FROM (statement_timestamp() - paused_at))::float8 AS paused_age_seconds "
    'FROM "{schema}".queues'
)

#: Due-now depth per queue — the dispatch index's own population (pending
#: and scheduled_at <= statement_timestamp()): the work a worker could
#: claim this instant. This is the depth numerator
#: :func:`taskq.insights.fetch_queue_imbalance`'s ``utilization`` column
#: divides by effective capacity, and the utilization gauge must divide
#: the same population or the ratio's threshold semantics drift from the
#: SQL contract: a big future-armed wave inflates the pending+scheduled
#: ``taskq.queue.depth`` gauge without any queue being starved.
#: statement_timestamp() (stable), not clock_timestamp(), so the bound
#: stays an Index Cond on jobs_dispatch_idx (queue, priority desc,
#: scheduled_at) WHERE status = 'pending' — the same two-clock rule as
#: every sibling sampler here.
_QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE = (
    'SELECT __ROUTED_QUEUE__ AS queue, count(*) FROM "{schema}".jobs j '
    + _ROUTED_ACTOR_JOIN_SQL
    + "WHERE j.status = 'pending' AND j.scheduled_at <= statement_timestamp() "
    "GROUP BY __ROUTED_QUEUE__"
).replace("__ROUTED_QUEUE__", _ROUTED_QUEUE_SQL)
#: The length of the reserved tenant-partition prefix, pinned beside the
#: predicates that repeat it verbatim (a partial index serves a query only
#: when the planner can prove the query implies its predicate).
_PARTITION_PREFIX_LENGTH = len(QUEUE_PARTITION_CONCURRENCY_PREFIX)

#: The complement of the tenant-partition namespace prefix, as the SQL
#: predicate the non-partition index over ``reservation_slots`` carries.
_NON_PARTITION_BUCKET_PREFIX_EXPR = (
    f"left(bucket_name, {_PARTITION_PREFIX_LENGTH}) <> '{QUEUE_PARTITION_CONCURRENCY_PREFIX}'"
)

#: In-use reservation slots per bucket, the population of
#: ``taskq.reservation.slots_used{bucket}``. The tenant-partition namespace is
#: EXCLUDED: its bucket names are minted per ``(queue, fairness key)``, so one
#: row per tenant on this gauge would mint an unbounded series set under a
#: noisy-neighbour population - the exact cardinality class the queue-label cap
#: exists to prevent. Partitions are reported queue-only by the partition
#: gauges instead (``taskq.queue.partition_*``), and a user-declared keyed
#: bucket keeps its own series as before.
_QUERY_RESERVATION_SLOTS_SQL_TEMPLATE = (
    'SELECT bucket_name, count(*) FROM "{schema}".reservation_slots '
    "WHERE job_id IS NOT NULL "
    f"AND {_NON_PARTITION_BUCKET_PREFIX_EXPR} "
    "GROUP BY bucket_name"
)

#: One keyset batch of tenant-partition buckets, ordered by queue and bucket.
#: ``$1`` and ``$2`` are the previous batch's queue and bucket cursors (both
#: empty for the first batch), and ``$3`` bounds the batch in PARTITIONS. A
#: queue may span batches; the caller accumulates it locally and publishes only
#: after the whole pass, so bounding the read never publishes a partial queue.
#:
#: The four conjuncts of the held-slot predicate are repeated verbatim from
#: ``reservation_slots_partition_held_idx``. A recursive loose index scan finds
#: up to ``$3`` distinct ``(queue, bucket_name)`` pairs with one ``LIMIT 1``
#: row-comparison seek per partition (preventing planner underestimation on the
#: expression cursor from flipping a deep batch to a whole-suffix bitmap scan
#: and sort), and the correlated lateral aggregates each chosen bucket through
#: an exact two-column equality seek on the same index. A bucket whose lease
#: has expired is acquirable capacity awaiting reclaim, so it is not load.
#: ``held_slots`` counts every live lease, while ``occupied_in_cap`` counts
#: only rows below the queue's current budget: live surplus left by a shrink is
#: still work, but it does not suppress new claims.
_QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE = (
    "WITH RECURSIVE bucket_batch AS ("
    "("
    "SELECT split_part(rs.bucket_name, ':', 4) AS queue, "
    "rs.bucket_name, 1 AS n "
    'FROM "{schema}".reservation_slots rs '
    "WHERE rs.keyed "
    "AND rs.job_id IS NOT NULL "
    "AND rs.held_by_worker_id IS NOT NULL "
    f"AND left(rs.bucket_name, {_PARTITION_PREFIX_LENGTH}) "
    f"= '{QUEUE_PARTITION_CONCURRENCY_PREFIX}' "
    "AND (rs.lease_expires_at IS NULL OR rs.lease_expires_at >= statement_timestamp()) "
    "AND (split_part(rs.bucket_name, ':', 4), rs.bucket_name) > ($1::text, $2::text) "
    "ORDER BY split_part(rs.bucket_name, ':', 4), rs.bucket_name "
    "LIMIT 1"
    ") UNION ALL "
    "SELECT nxt.queue, nxt.bucket_name, cur.n + 1 "
    "FROM bucket_batch cur "
    "CROSS JOIN LATERAL ("
    "SELECT split_part(rs.bucket_name, ':', 4) AS queue, "
    "rs.bucket_name "
    'FROM "{schema}".reservation_slots rs '
    "WHERE rs.keyed "
    "AND rs.job_id IS NOT NULL "
    "AND rs.held_by_worker_id IS NOT NULL "
    f"AND left(rs.bucket_name, {_PARTITION_PREFIX_LENGTH}) "
    f"= '{QUEUE_PARTITION_CONCURRENCY_PREFIX}' "
    "AND (rs.lease_expires_at IS NULL OR rs.lease_expires_at >= statement_timestamp()) "
    "AND (split_part(rs.bucket_name, ':', 4), rs.bucket_name) > (cur.queue, cur.bucket_name) "
    "ORDER BY split_part(rs.bucket_name, ':', 4), rs.bucket_name "
    "LIMIT 1"
    ") nxt "
    "WHERE cur.n < $3::int"
    ") SELECT bb.queue, bb.bucket_name, s.held_slots, s.occupied_in_cap, "
    "q.max_concurrent_per_key "
    "FROM bucket_batch bb "
    'LEFT JOIN "{schema}".queues q ON q.name = bb.queue '
    "CROSS JOIN LATERAL ("
    "SELECT count(*)::int AS held_slots, "
    "count(*) FILTER (WHERE rs.slot_index < q.max_concurrent_per_key)::int "
    "AS occupied_in_cap "
    'FROM "{schema}".reservation_slots rs '
    "WHERE rs.keyed "
    "AND rs.job_id IS NOT NULL "
    "AND rs.held_by_worker_id IS NOT NULL "
    f"AND left(rs.bucket_name, {_PARTITION_PREFIX_LENGTH}) "
    f"= '{QUEUE_PARTITION_CONCURRENCY_PREFIX}' "
    "AND split_part(rs.bucket_name, ':', 4) = bb.queue "
    "AND rs.bucket_name = bb.bucket_name "
    "AND (rs.lease_expires_at IS NULL OR rs.lease_expires_at >= statement_timestamp())"
    ") s "
    "ORDER BY bb.queue, bb.bucket_name"
)

#: Per-(queue, status) depth: the depth read's own GROUP BY extended with
#: ``status`` — the joinable status split. Sampled by the leader in the
#: same tick (and on the same connection) as the depth gauge, so the two
#: describe one moment. Kept on a separate instrument
#: (``taskq.queue.depth_by_status``) rather than relabeling
#: ``taskq.queue.depth`` because the shipped alert set
#: (``TaskqqueueUnserved``'s ``on(queue)`` join) and the cardinality
#: proofs pin the depth gauge's one-series-per-queue label set.
#: statement_timestamp() vs clock_timestamp(): no time bound here (the
#: two statuses are the population), matching the depth read above.
_QUERY_QUEUE_DEPTH_BY_STATUS_SQL_TEMPLATE = (
    'SELECT __ROUTED_QUEUE__ AS queue, j.status, count(*) FROM "{schema}".jobs j '
    + _ROUTED_ACTOR_JOIN_SQL
    + "WHERE j.status IN ('pending', 'scheduled') GROUP BY __ROUTED_QUEUE__, j.status"
).replace("__ROUTED_QUEUE__", _ROUTED_QUEUE_SQL)

#: The retry ladder's per-actor read: one grouped aggregate over the
#: non-terminal population past its first attempt, producing both haunt
#: gauges' inputs — ``retrying`` (the population count) and
#: ``min_headroom`` (min(max_attempts - attempt), how close the actor's
#: worst live row is to its ceiling). The three live statuses are
#: served by their per-status partial indexes (the same serving path
#: the exact by_status counts use); ``attempt > 0`` is a post-scan
#: Filter over that already-bounded live population — bounded by the
#: fleet's outstanding work, never by history, which is the exactness
#: contract the by-status sampler's design note pins for its alert
#: operands. NULL min over an empty set cannot occur (GROUP BY emits no
#: row for an empty population).
_QUERY_JOBS_RETRYING_SQL_TEMPLATE = (
    "SELECT actor, count(*) AS retrying, "
    "min(max_attempts - attempt)::int AS min_headroom "
    'FROM "{schema}".jobs '
    "WHERE status IN ('pending', 'scheduled', 'running') AND attempt > 0 "
    "GROUP BY actor"
)

#: Non-terminal jobs with a cancel in flight: the durable cancel
#: surface a scrape can see. cancel_phase is not NULL default 0, and
#: only the cancel ladder's writes move it off 0, so the count is the
#: number of rows the protocol owes a terminal write. The status bound
#: keeps a hypothetical terminal row with a stale phase (none exists
#: today; the terminal writes clear the ladder) from pinning the gauge.
#: The partial cancel indexes serve the running share.
_QUERY_CANCEL_PENDING_SQL_TEMPLATE = (
    'SELECT count(*) FROM "{schema}".jobs '
    "WHERE cancel_phase > 0 "
    "AND status IN ('pending', 'scheduled', 'running')"
)

#: The scheduled wave's horizon: max(scheduled_at) over the scheduled
#: population minus now, in seconds. statement_timestamp() (stable) for
#: the two-clock rule every sampler here follows; the measured
#: difference itself stays on the server clock (one expression, one
#: moment). NULL over an empty population — the caller expresses "no
#: scheduled work" as 0.0, the same convention oldest_due_age follows.
_QUERY_SCHEDULED_HORIZON_SQL_TEMPLATE = (
    "SELECT EXTRACT(EPOCH FROM (MAX(scheduled_at) - statement_timestamp()))::float8 "
    'FROM "{schema}".jobs '
    "WHERE status = 'scheduled'"
)

#: The closed-episode prune backlog, one statement so the two states and the
#: oldest age describe the same moment (``$1`` is
#: ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1``, ``$2`` the closed-episode retention).
#:
#: Deliberately its own statement, not folded into the open sample above: the
#: open pair is the triage queue every deployment owes, while this pair reads
#: 01.00.52's verdict column and the retention parameter — folding them would
#: blank out ``TaskQDeadLetterDepthHigh`` / ``TaskQDeadLetterAgeHigh`` whenever
#: this additional read failed (for example, on post-boot schema drift).
#:
#: Each count arm rides its own 01.00.52_04 partial index and stops at the
#: ``LIMIT``, so a deep backlog costs one tick O(cap) per state and the gauge
#: saturates at ``cap + 1``. The ``ORDER BY closed_at`` mirrors the prune's
#: own candidate window (oldest first), and the state predicates are repeated
#: from the index definitions exactly: the planner can only use a partial
#: index when it proves this query's quals imply its predicate, so the two
#: must stay the same expression (the lockstep note
#: ``backend/_dlq.py::_prune_ready_sql`` carries).
#:
#: The age arm is ``LEAST`` over two bare ``min(closed_at)`` scalar
#: subqueries — the MIN/MAX index optimization only applies to a bare
#: aggregate target — so each is one index tuple. ``LEAST`` ignores NULL
#: operands and returns NULL when both populations are empty, which the
#: caller publishes as no data point: "nothing is owed a prune" is the
#: absent state, never a fabricated age (the empty-not-zero convention the
#: open pair follows).
_QUERY_DEAD_LETTER_PRUNE_BACKLOG_SQL_TEMPLATE = (
    "SELECT "
    "(SELECT count(*) FROM ("
    'SELECT 1 FROM "{schema}".dead_letter_entries '
    "WHERE ("
    "state IN ('discarded', 'source_reopened') "
    "OR (state = 'redriven' AND source_in_hot_jobs IS FALSE)"
    ") "
    "AND closed_at IS NOT NULL "
    "AND closed_at < statement_timestamp() - $2::interval "
    "ORDER BY closed_at "
    "LIMIT $1) AS capped) AS ready, "
    "(SELECT count(*) FROM ("
    'SELECT 1 FROM "{schema}".dead_letter_entries '
    "WHERE state = 'redriven' "
    "AND source_in_hot_jobs IS NULL "
    "AND closed_at IS NOT NULL "
    "AND closed_at < statement_timestamp() - $2::interval "
    "ORDER BY closed_at "
    "LIMIT $1) AS capped) AS unverified, "
    "EXTRACT(EPOCH FROM (statement_timestamp() - LEAST("
    "(SELECT min(closed_at) FROM "
    '"{schema}".dead_letter_entries '
    "WHERE ("
    "state IN ('discarded', 'source_reopened') "
    "OR (state = 'redriven' AND source_in_hot_jobs IS FALSE)"
    ") "
    "AND closed_at < statement_timestamp() - $2::interval), "
    "(SELECT min(closed_at) FROM "
    '"{schema}".dead_letter_entries '
    "WHERE state = 'redriven' "
    "AND source_in_hot_jobs IS NULL "
    "AND closed_at < statement_timestamp() - $2::interval)"
    ")))::float8 AS oldest_age_seconds"
)

# Explicit (not `j.*` / `ja.*`) column lists for the jobs -> jobs_archive and
# job_attempts -> job_attempts_archive INSERTs below. `jobs_archive` mirrors
# every `jobs` column plus two archive-only trailing columns (archived_at,
# expire_at); `job_attempts_archive` mirrors `job_attempts` column-for-column.
# Postgres ALTER TABLE ADD COLUMN always appends at the end of a table's own
# column order, so a new column added to one side of a mirrored pair (e.g.
# `jobs.idempotency_scope`) lands in a different relative position than on
# the other side once mirrored there, a bare `SELECT source.*` relies on
# the two tables' column orders staying in lockstep, which a future
# single-table ALTER TABLE ADD COLUMN silently breaks. Naming every column
# explicitly on both sides makes this correct regardless of physical order.
_JOBS_COLUMNS_CSV = ", ".join(COPY_FROM_COLUMNS)
_JOBS_COLUMNS_QUALIFIED_CSV = ", ".join(f"j.{c}" for c in COPY_FROM_COLUMNS)

_JOB_ATTEMPTS_COLUMNS: tuple[str, ...] = (
    "job_id",
    "attempt",
    "started_at",
    "finished_at",
    "outcome",
    "error_class",
    "error_message",
    "error_traceback",
    "duration_ms",
    "worker_id",
    "metadata",
    # 01.00.20_04: the archive twin mirrors every job_attempts column
    # (explicit lists, never source.* - see the block comment above).
    "due_at",
)
_JOB_ATTEMPTS_COLUMNS_CSV = ", ".join(_JOB_ATTEMPTS_COLUMNS)
_JOB_ATTEMPTS_COLUMNS_QUALIFIED_CSV = ", ".join(f"ja.{c}" for c in _JOB_ATTEMPTS_COLUMNS)

# Two clocks, one candidate window. The selection bound is
# statement_timestamp() (stable, the database's wall clock at this
# statement's start): a volatile clock_timestamp() comparison cannot be a
# btree index condition, so the candidate scan degrades to a post-scan
# Filter that walks jobs_finished_at_idx's whole terminal population per
# batch, measured on a 70k-terminal-row corpus (PG 18, EXPLAIN ANALYZE,
# buffers): 1,757 buffers / ~11 ms per drained-state call vs 2 buffers /
# ~0.05 ms when the stable bound is an Index Cond that terminates at the
# range boundary (pinned, including the server-prepared form a
# long-lived connection runs past five same-statement executions, by
# tests/test_index_audit.py). The write side, the archived_at/expire_at
# stamps in _ARCHIVE_CTE_SQL below, stays clock_timestamp(): the same
# clock that wrote finished_at, so a skewed worker host cannot silently
# extend or shorten retention, and the stamps cannot disagree with the
# clock domain of the rows they annotate. With the window and the write
# split into two statements, the selection bound is the candidate
# statement's statement_timestamp() (its statement start, before the
# batch's rows are known), and the write statement re-verifies the age
# against its own statement_timestamp() at lock time: a row dropped
# between the two instants only ever tightens the cutoff by the two
# statements' own execution time (microseconds against a days-scale
# retention cutoff); a stamp written is never older than the cutoff
# the candidate window used.
#
# Why the candidate window is its own statement, and why it carries no
# row locks: measured on the same corpus, any lock-bearing arm inside
# the same statement (a FOR UPDATE on this window, or a lock-by-id CTE
# joined beside it) pushes the statement's custom-plan cost estimate
# past the generic plan's (the lock prices heap fetches, and the arm's
# own join prices a whole-table scan against the batch's probe count).
# Past five executions the plancache then flips the statement to the
# generic plan, and the generic form cannot prove the partial index's
# predicate for bound parameters: the candidate scan degrades into a
# bitmap-plus-sort population walk (measured: the prepared pin fails
# with LockRows atop the window). As its own statement the window's
# custom plan is the index-only LIMIT-terminated scan at a fraction of
# its generic form's estimate, so the plancache keeps the custom plan
# and the window stays bounded in every plan form (pinned, prepared
# form included, by tests/test_index_audit.py). The race fence this
# window deliberately does not carry lives on the write statement
# below, which locks the small batch by primary key.
# The candidate windows' shared predicate: one terminal status past its
# retention, the age bound carried by the candidate statement's
# statement_timestamp() (the clock contract above). Both windows below
# compose this fragment verbatim, so the selection predicate cannot
# drift between the fleet-wide and per-actor forms; the plan pins bind
# the composed statements (tests/test_index_audit.py), so a composition
# that changed the executed text fails on arrival.
# The terminal-status SQL literal — the statement-side twin of
# statemachine.TERMINAL_STATUSES (the same derivation the engine's
# TERMINAL_SQL_SET pin covers; the import rides taskq.backend — the import
# law binds taskq.workflows only, and backend is the engine's own layer).
_TERMINAL_SQL_LITERAL = "('" + "','".join(sorted(TERMINAL_STATUSES)) + "')"

# The non-terminal status SQL literal — the root hold-back's "still live
# child" set: exactly statemachine.ACTIVE_STATUSES (the valid transitions
# minus the terminal set), so a status the state machine adds is covered
# here the day it is added.
_ACTIVE_SQL_LITERAL = "('" + "','".join(sorted(ACTIVE_STATUSES)) + "')"

# The base candidate predicate: terminal status + the retention age.
_ARCHIVE_CANDIDATE_PREDICATE_BASE_SQL = (
    'SELECT id FROM "{schema}".jobs'
    ' WHERE status = $1::"{schema}".job_status'
    "   AND finished_at < statement_timestamp() - $2::interval"
)

# retention must not prune a parent row of a non-terminal run -- the sweep's
# ledger recount (the lock-first re-derive) reads parent rows as truth; a
# pruned parent mid-run breaks the recount (the recount's count is corrupted by
# the missing row). A row that is no parent (no wf_edge row points at it)
# prunes on the normal schedule, and the parent leg releases a run's rows once
# the run is terminal (the separate root hold below still applies while live
# children or undelivered intents remain). The parent guard is liveness-scoped,
# not a retention exemption -- the over-hold shape is its own defect variant,
# the pin rides it. Index-backed: the guard's probe rides wf_edge_parent_idx + the flow
# root's primary key, one bounded probe per candidate. The rolling-deploy
# tolerance composes it away (see _compose_candidate_sql): a pre-workflow
# schema has no wf_edge table, and a guard that cannot resolve is the prune's
# death -- the fallback is the unguarded predicate, which is semantically exact
# there (no workflow tables = no liveness to protect); the fallback is logged
# once per process (a stuck fallback would otherwise mute the guard silently; a
# per-batch line would be noise during a deploy).
_WORKFLOW_LIVENESS_GUARD_SQL = (
    "   AND NOT EXISTS ("
    '       SELECT 1 FROM "{schema}".wf_edge e'
    '       JOIN "{schema}".jobs fl ON fl.id = e.flow_id'
    '       WHERE e.parent_id = "{schema}".jobs.id'
    "         AND fl.status NOT IN " + _TERMINAL_SQL_LITERAL + ")"
    # THE ROOT HOLD-BACK: the parent leg above protects terminal PARENT NODES
    # of a live run; a finished run ROOT is nobody's parent edge and is itself
    # terminal, so nothing held it while a non-terminal child still sat in
    # jobs. Pruning that root leaves the child in the live table with no run
    # root to resolve: it fails the claim/probe fences' root-existence leg
    # forever, the worker's execution-door release has no root stamp to run
    # the body from, and the stranded auditor reads root-missing corruption
    # the prune itself produced. So a terminal-aged ``__flow__`` candidate is
    # withheld while any non-terminal child of its flow remains -- the same
    # hold the sweep's step-ledger retention already applies to a run's other
    # capacity rows. An UNDELIVERED wf_outbox intent is live work too:
    # terminal effects and loop escalations commit that intent with the
    # terminal transition, then the drain materializes their child on the
    # already-terminal root; holding the root across that handoff preserves
    # the durable delivery, and archiving it first makes the drain's root join
    # insert nothing.
    #
    # The held set is computed once by the ``held`` CTE (see
    # ``_workflow_root_hold_cte``) and excluded here. ``NOT EXISTS`` rather
    # than ``NOT IN``: the planner builds an anti-join directly, and
    # ``NOT IN`` carries the NULL trap - one NULL id in the held set would
    # make it exclude every candidate instead of none.
    "   AND NOT EXISTS ("
    '       SELECT 1 FROM held h WHERE h.id = "{schema}".jobs.id)'
)


# THE ROOT HOLD-BACK'S SET, stated once and shared by the candidate windows
# (retention ``$2``) and the archive write's lock arm (retention ``$4``):
# terminal-aged ``__flow__`` roots that still own live work.
#
# WHY A CTE INSTEAD OF A PER-CANDIDATE OR. The obvious shape -- an
# ``AND (step_key IS DISTINCT FROM '__flow__' OR <child probe>)`` conjunct --
# keeps the vanilla short-circuit but makes every candidate row carry the
# child predicate. Postgres prices a correlated scalar subplan once per
# SCANNED row even when the OR short-circuits at runtime, so the drained
# candidate window's estimate crossed ``jit_above_cost`` (measured 106k on the
# shipped 70k-row pin corpus, where the same window without the hold costs
# ~6k) and JIT compiled a statement that executes in microseconds. Restricting
# the child probe to candidate ROOTS inside this materialized CTE keeps the
# per-row work on that tiny set, keeps the outer window an index-only scan
# (``jobs_finished_at_idx``, whose only outer reference is ``id``), and holds
# the estimate near 5k. The roots themselves are served by the partial
# ``jobs_wf_root_retention_idx`` (``WHERE step_key = '__flow__'``), so the
# held-set scan never walks the vanilla population.
#
# THE VANILLA SHORT-CIRCUIT survives as an execution property: with no root
# rows in the CTE, both the child probe and the undelivered-intent scan are
# ``never executed`` on a vanilla-only prune backlog (pinned by
# tests/test_index_audit.py).
#
# THE CHILD LEG is a correlated scalar ``LIMIT 1`` subquery, deliberately not
# an ``EXISTS`` sharing the CTE's filter with the outbox set: an ``EXISTS`` in
# that position can be decorrelated into a hashed ``= ANY`` set built from the
# ENTIRE live workflow population (the regression this shape exists to
# prevent). The scalar cannot: it is one bounded seek on
# ``jobs_wf_flow_nodes_idx`` (the uuid-cast expression, ``status``; partial on
# ``step_key IS NOT NULL AND metadata ? 'flow_id'``) per held-candidate root.
# ``metadata ? 'flow_id'`` and ``step_key IS NOT NULL`` are the clauses that
# make that partial index provable. The ``step_key <> '__flow__'`` test is
# omitted deliberately: a candidate root is terminal and its own row is
# excluded by the active-status leg, so any row the probe matches is a genuine
# child, and leaving the test out keeps the probe on the index instead of the
# heap.
#
# THE OUTBOX LEG stays the uncorrelated ``IN`` form: the undelivered set is
# hashed once per statement (``wf_outbox.flow_id`` is NOT NULL, so no NULL
# trap) and the retention hold keeps that set near-empty in steady state.
def _workflow_root_hold_cte(retention_param: str) -> str:
    """The held-root CTE body (a ``WITH`` item) for one retention parameter.

    *retention_param* is the candidate statement's ``$2`` or the archive
    write's ``$4`` -- the two statements bind the same values in different
    positions. ``{schema}`` is rendered by the caller's ``.format``.
    """
    # The run-level terminal hook's hold: a terminal root whose hook has not been
    # settled yet carries live evidence -- the event it owes, and the root's own
    # template to build it from -- so archiving it first would lose the hook
    # entirely. Uncorrelated on purpose, like the outbox leg beside it: a hashed
    # set off a tiny partial unsettled-hook index -- either
    # ``jobs_wf_on_terminal_pending_idx`` or ``jobs_wf_on_terminal_pending_status_idx``
    # (identical partial predicates, both covering ``id``), never a
    # ``metadata`` predicate on the outer ``jobs_wf_root_retention_idx`` scan.
    # Settlement strips the flag, which releases the root.
    hook_hold_sql = (
        "          OR r.id IN ("
        '              SELECT wf_hook.id FROM "{schema}".jobs wf_hook'
        "              WHERE wf_hook.step_key = '__flow__'"
        "                AND wf_hook.status IN "
        + _TERMINAL_SQL_LITERAL
        # The marker is the settlement writer's own key (``taskq.constants``);
        # the doubled braces are this template's, which ``.format`` collapses.
        + "                AND wf_hook.metadata @> '{{\""
        + WF_ON_TERMINAL_PENDING_KEY
        + "\": true}}'::jsonb)"
        "      )"
    )
    return (
        "held AS MATERIALIZED ("
        "    SELECT r.id"
        '    FROM "{schema}".jobs r'
        "    WHERE r.step_key = '__flow__'"
        '      AND r.status = $1::"{schema}".job_status'
        "      AND r.finished_at < statement_timestamp() - " + retention_param + "::interval"
        "      AND ("
        '          (SELECT 1 FROM "{schema}".jobs wf_ch'
        "           WHERE (wf_ch.metadata->>'flow_id')::uuid = r.id"
        "             AND wf_ch.metadata ? 'flow_id'"
        "             AND wf_ch.step_key IS NOT NULL"
        "             AND wf_ch.status IN "
        + _ACTIVE_SQL_LITERAL
        + "           LIMIT 1) IS NOT NULL"
        "          OR r.id IN ("
        '              SELECT wf_ob.flow_id FROM "{schema}".wf_outbox wf_ob'
        "              WHERE NOT wf_ob.delivered)" + hook_hold_sql + ")"
    )


#: The rolling-deploy fallback: logged once per process, never per batch.
_workflow_guard_fallback_logged = False


def _log_workflow_guard_fallback_once() -> None:
    """The fallback's log-once latch (one home — the fleet-wide arm and
    the per-actor arm both fall back through this)."""
    global _workflow_guard_fallback_logged
    if not _workflow_guard_fallback_logged:
        log.warning(
            "prune-workflow-guard-fallback",
            kind="prune_workflow_guard_fallback",
            reason="wf_edge does not exist (the workflow round "
            "has not applied) — the candidate runs unguarded",
        )
        _workflow_guard_fallback_logged = True


def _unguarded_candidate_sql(schema: str) -> str:
    """The UNGUARDED candidate window (the fallback's statement): the
    base predicate + the caller's tail — semantically exact on a schema
    the workflow round has not applied (no wf_edge table = no liveness to
    protect). The schema identifier is the only interpolation
    (require_schema-validated by every caller)."""
    require_schema(schema)
    return (
        _ARCHIVE_CANDIDATE_PREDICATE_BASE_SQL.format(schema=schema)
        + " ORDER BY finished_at"
        + " LIMIT $3"
    )


def _unguarded_candidate_actor_sql(schema: str) -> str:
    """The per-actor variant of the same fallback: the base predicate +
    the actor equality (the actor filter rides along as a Filter, like
    status)."""
    require_schema(schema)
    return (
        _ARCHIVE_CANDIDATE_PREDICATE_BASE_SQL.format(schema=schema)
        + "   AND actor = $4"
        + " ORDER BY finished_at"
        + " LIMIT $3"
    )


#: The composed candidate windows: the guarded predicate is the shipped
#: shape (the guard rides every candidate read — the prune and the
#: per-actor variant compose the same guard). The root hold-back's set
#: rides a materialized CTE ahead of the window (see
#: ``_workflow_root_hold_cte``); the candidate statement's retention binds
#: ``$2``.
_ARCHIVE_CANDIDATE_PREDICATE_SQL = (
    "WITH "
    + _workflow_root_hold_cte("$2")
    + " "
    + _ARCHIVE_CANDIDATE_PREDICATE_BASE_SQL
    + _WORKFLOW_LIVENESS_GUARD_SQL
)

_ARCHIVE_CANDIDATE_SQL = _ARCHIVE_CANDIDATE_PREDICATE_SQL + " ORDER BY finished_at" + " LIMIT $3"

# The per-actor-retention candidate window: the same selection shape
# plus an actor equality (the actor filter rides along as a Filter, like
# status; the plan pins cover this form too).
_ARCHIVE_CANDIDATE_ACTOR_SQL = (
    _ARCHIVE_CANDIDATE_PREDICATE_SQL + "   AND actor = $4" + " ORDER BY finished_at" + " LIMIT $3"
)

# The archive write: one statement per batch, fed the candidate ids the
# candidate window (above) selected in the same transaction. The
# materialized fence keeps the lock arm from being inlined into the
# data-modifying statements that join it, the same contract every
# windowed sweep in backend/_sweeps.py pins: without it the planner may
# fold the lock scan into the INSERT/DELETE joins and lock rows beyond
# the batch the candidate window selected.
#
# `locked` is the lock-time re-read, and the ghost fence: the write
# statement takes the batch's row locks here, by primary key over the
# id array (a pkey probe per candidate, bounded in every plan form,
# custom and generic), and the scan's quals re-evaluate at lock time
# (EvalPlanQual), against the row version the lock sees, not the
# statement snapshot. All three candidate predicates are re-verified: the
# terminal status, the retention age, and the root hold-back (a child
# re-pended or an intent written between the candidate fetch and this lock
# must not leave a non-terminal workflow row without its ``__flow__``
# root). The age re-check is what a
# full retry-then-re-run cycle between the two statements needs: a
# retried job that re-terminalizes in that gap is terminal again (the
# status check alone would pass) but zero seconds old, and archiving
# it would remove a just-finished job from the live tables without
# serving its retention; the age qual fails on the fresh finished_at
# and the row drops out here, to re-enter a later window when it has
# actually aged. The re-checks ride the pkey-probed batch (at most
# LIMIT ids), so they cannot reintroduce the population walk the
# candidate statement exists to prevent (pinned by
# tests/test_index_audit.py). A retry_job that committed between the
# candidate window's snapshot and this lock makes the row live; the
# status re-check fails and the row drops out here, before anything is
# archived. A retry still in flight is skipped (skip locked) and keeps
# its own commit. Without this arm, `moved`'s status re-check reads
# the statement snapshot alone: a row archived while a retry left it
# live is a ghost, and when the retried job re-terminalizes and
# re-enters the prune window, `moved` hits jobs_archive's primary key:
# a non-transient error that aborts every batch containing that row,
# the wedge that stops the drain at the head of the window forever.
#
# The moved/deleted arms re-read the rows `locked` already holds; their
# join shape is the planner's choice (a hash join over a Seq Scan is
# legitimately priced when the batch is a large fraction of the table)
# and is not a bound: the write set is exactly `locked`'s rows whatever
# the join shape, and `locked` itself is pkey-probed in every plan form
# (pinned by tests/test_index_audit.py).
#
# The candidate ids bind as an array ($3::uuid[]), so the lock rides
# the primary key: the plan stays index-bounded whatever the plancache
# picks (pinned, prepared form included, by tests/test_index_audit.py).
_ARCHIVE_CTE_CORE_SQL = (
    "WITH locked AS MATERIALIZED ("
    "  SELECT j.id"
    '  FROM "{schema}".jobs j'
    "  WHERE j.id = ANY($3::uuid[])"
    '  AND j.status = $1::"{schema}".job_status'
    "  AND j.finished_at < statement_timestamp() - $4::interval"
    "  FOR UPDATE SKIP LOCKED"
    "), moved AS ("
    f'  INSERT INTO "{{schema}}".jobs_archive ({_JOBS_COLUMNS_CSV}, archived_at, expire_at)'
    f"  SELECT {_JOBS_COLUMNS_QUALIFIED_CSV}, clock_timestamp(), clock_timestamp() + $2"
    '  FROM "{schema}".jobs j'
    "  JOIN locked l ON j.id = l.id"
    # Only a row this transaction locked and verified terminal a moment
    # ago is archived; the re-check is retained as belt and braces (the
    # locks just taken guarantee the version cannot have moved).
    '  AND j.status = $1::"{schema}".job_status'
    # The archive-once guard: a job id that already holds an archive row
    # is never archived again (the NOT EXISTS probe rides the archive's
    # id-leading index in every mode). This is what lets the optional
    # hypertable mode widen the archive's uniqueness from PRIMARY KEY
    # (id) to UNIQUE (id, finished_at) - a hypertable requires the
    # partition column in every unique constraint, so bare-id uniqueness
    # is inexpressible there - without changing the re-archive
    # semantics: on vanilla Postgres the same shape met the primary key
    # as a loud non-transient error that wedged every later batch, the
    # guard replaces the wedge with a fold (the existing archive row
    # stands) in both modes, so the prune converges identically and the
    # semantics are pinned by the same tests in both.
    #
    # Stated edge (pinned by tests/test_timescale_retention_interplay.py):
    # this guard's witness is the archive row's existence, so "archived at
    # most once" holds only while that row lives. On the hypertable mode a
    # retention-policy chunk drop can remove the witness while vanilla
    # still holds the row (expire_at is always later than the
    # partition-column drop age), so a retried job's re-prune re-archives:
    # fresh archived_at/expire_at stamps, the live payload wins. Pinning
    # the invariant structurally would need bare-id uniqueness, which a
    # hypertable forbids; the once-only archive is thus bounded by the
    # archive chunk's lifetime, not absolute.
    '  AND NOT EXISTS (SELECT 1 FROM "{schema}".jobs_archive a WHERE a.id = j.id)'
    "  RETURNING id, actor, status"
    "), moved_attempts AS ("
    f'  INSERT INTO "{{schema}}".job_attempts_archive ({_JOB_ATTEMPTS_COLUMNS_CSV})'
    f"  SELECT {_JOB_ATTEMPTS_COLUMNS_QUALIFIED_CSV}"
    '  FROM "{schema}".job_attempts ja'
    "  JOIN moved m ON ja.job_id = m.id"
    "), verified AS MATERIALIZED ("
    # Every candidate row this statement locked and still verified
    # terminal, whether or not the INSERT above folded it into an
    # existing archive row: the delete arm removes the live row either
    # way, so a folded id converges (exactly one archive row, no live
    # row) instead of re-entering the window forever. The folded edge
    # loses only the retried job's post-ghost attempts; the standing
    # archive row is the pre-retry version.
    '  SELECT j.id FROM "{schema}".jobs j'
    "  JOIN locked l ON j.id = l.id"
    '  AND j.status = $1::"{schema}".job_status'
    "), cascaded_events AS MATERIALIZED ("
    # The events this statement's delete is about to cascade away
    # (job_events.job_id REFERENCES jobs ON DELETE CASCADE, there is no
    # job_events_archive). Read from the statement snapshot: the delete
    # arm's effects are invisible to a sibling CTE, so the max is the
    # pre-delete truth, whatever order the executor picks. Fed into the
    # prune watermark (migration 01.00.20_02) so the cascade deleter
    # advances the same bound the retention sweep does: a watch_reclaims
    # consumer resuming a cursor strictly below it has lost undelivered
    # events to this statement, and the poll side fails visible on it.
    "  SELECT COALESCE(max(e.id), 0) AS max_id"
    '  FROM "{schema}".job_events e'
    "  WHERE e.job_id IN (SELECT id FROM verified)"
    "), event_watermark AS ("
    '  INSERT INTO "{schema}".job_events_prune_state'
    "    (singleton, pruned_through_id, updated_at)"
    "  SELECT true, max_id, clock_timestamp() FROM cascaded_events"
    "  WHERE max_id > 0"
    "  ON CONFLICT (singleton) DO UPDATE"
    "  SET pruned_through_id = GREATEST("
    "          job_events_prune_state.pruned_through_id, EXCLUDED.pruned_through_id"
    "      ),"
    "      updated_at = EXCLUDED.updated_at"
    "), deleted AS ("
    '  DELETE FROM "{schema}".jobs'
    "  WHERE id IN (SELECT id FROM verified)"
    # The lock-time re-check's second line of defense: the row version
    # this statement deletes must still be the terminal one it archived.
    # Rows were locked and verified in `locked`, so a version change
    # between the arms cannot occur; the guard stays so the delete never
    # removes a row its own statement did not verify.
    '  AND status = $1::"{schema}".job_status'
    "  RETURNING id, actor, status"
    ") SELECT actor, status, count(*) AS cnt"
    "  FROM deleted GROUP BY actor, status"
)

# The guarded write: the core statement plus the root hold at both seats — the
# ``held`` CTE (the candidate windows' own set, at retention ``$4``) and the
# lock-time exclusion. A child re-pended or an intent written between the
# candidate fetch and this lock drops the root out of the batch instead of
# archiving it beneath live work.
_ARCHIVE_CTE_SQL = _ARCHIVE_CTE_CORE_SQL.replace(
    "  FOR UPDATE SKIP LOCKED",
    "  AND NOT EXISTS (SELECT 1 FROM held h WHERE h.id = j.id)\n  FOR UPDATE SKIP LOCKED",
    1,
).replace(
    "WITH locked AS MATERIALIZED (",
    "WITH " + _workflow_root_hold_cte("$4") + ", locked AS MATERIALIZED (",
    1,
)

_DB_NOW_SQL = "SELECT clock_timestamp()"

#: Mirrored columns added after the 01.00.24_01 workflow-column shape. The
#: archive write mirrors the intersection of these with the columns both
#: tables actually carry, selected from pg_catalog before execution: a schema
#: in the 01.00.31-01.00.37 era already has the budget trio, 01.00.38-01.00.40
#: also carries required_worker_schema, 01.00.41-01.00.60 adds run_epoch, and
#: 01.00.61 adds queue_override. Omitting a present column would silently NULL
#: it (or false budget_paused) on archived rows.
_ARCHIVE_OPTIONAL_COLUMNS: frozenset[str] = frozenset(
    {
        "budget_deadline",
        "budget_paused",
        "budget_remaining_ms",
        "required_worker_schema",
        "run_epoch",
        "queue_override",
    }
)
_ARCHIVE_BASE_COLUMNS = tuple(c for c in COPY_FROM_COLUMNS if c not in _ARCHIVE_OPTIONAL_COLUMNS)
_ARCHIVE_BASE_COLUMN_SET: frozenset[str] = frozenset(_ARCHIVE_BASE_COLUMNS)

#: The order the compatibility retry drops optional columns in when an
#: unexpected miss reaches execution despite the catalog selection: newest
#: column group first, budget last, matching the rolling-deploy release order.
_ARCHIVE_OPTIONAL_DROP_ORDER: tuple[tuple[str, ...], ...] = (
    ("queue_override",),
    ("run_epoch",),
    ("required_worker_schema",),
    ("budget_deadline", "budget_paused", "budget_remaining_ms"),
)

_ARCHIVE_COMPATIBILITY_ERRORS: tuple[type[Exception], ...] = (
    asyncpg.UndefinedTableError,
    asyncpg.UndefinedColumnError,
)

#: Privilege-blind catalog probe: pg_catalog reads need no table grants, the
#: same property the workflow warning's to_regclass probe relies on. One
#: statement returns both relation presence and the mirrored column list.
_ARCHIVE_CATALOG_SQL = (
    "SELECT c.relname, a.attname "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_catalog.pg_attribute a "
    "  ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped "
    "WHERE n.nspname = $1 AND c.relname = ANY($2::text[])"
)


@lru_cache(maxsize=64)
def _archive_write_sql(columns: tuple[str, ...], *, workflow_guarded: bool) -> str:
    """Render the archive write CTE for *columns*.

    The explicit column lists keep the mirror law: the INSERT names exactly
    the columns the live and archive tables both carry, in the canonical
    COPY_FROM_COLUMNS order. Workflow-enabled schemas keep the liveness holds
    on every column variant; only the relation probe chooses guarded vs core.
    """
    template = _ARCHIVE_CTE_SQL if workflow_guarded else _ARCHIVE_CTE_CORE_SQL
    sql = template.replace(
        _JOBS_COLUMNS_QUALIFIED_CSV,
        ", ".join(f"j.{c}" for c in columns),
    )
    return sql.replace(_JOBS_COLUMNS_CSV, ", ".join(columns))


async def _archive_catalog_state(
    conn: ConnLike, *, schema: str, include_workflow_relations: bool
) -> tuple[frozenset[str], list[str]]:
    require_schema(schema)
    relations = (
        ("jobs", "jobs_archive", "wf_edge", "wf_outbox")
        if include_workflow_relations
        else ("jobs", "jobs_archive")
    )
    rows = await conn.fetch(_ARCHIVE_CATALOG_SQL, schema, list(relations))
    by_relation: dict[str, set[str]] = {"jobs": set(), "jobs_archive": set()}
    present: set[str] = set()
    for row in rows:
        relation = str(row["relname"])
        present.add(relation)
        if relation in by_relation and row["attname"] is not None:
            by_relation[relation].add(str(row["attname"]))
    existing_wf = (
        [relation for relation in ("wf_edge", "wf_outbox") if relation in present]
        if include_workflow_relations
        else []
    )
    return frozenset(by_relation["jobs"] & by_relation["jobs_archive"]), existing_wf


# The expire_at bound is statement_timestamp() (stable) for the same
# index-cond reason as the archive CTEs above: jobs_archive_expire_at_idx
# serves the bound as an Index Cond instead of a post-scan Filter over
# the whole archive population (measured on a 30k-row jobs_archive:
# 2,039 buffers / ~6.7 ms vs 2 buffers / ~0.03 ms in the drained steady
# state; the server-prepared form a long-lived connection runs past five
# same-statement executions degrades worst, flipping to a generic plan
# that walks the entire population under a Filter, pinned, with the
# eligible-backlog state, by tests/test_index_audit.py). No write side
# here: the CTE only selects and deletes. The materialized fence on the
# LIMIT-ed window is the same essential anti-inlining pin as every
# sibling sweep's.
_EXPIRY_CTE_SQL = (
    "WITH expired AS MATERIALIZED ("
    '  SELECT id FROM "{schema}".jobs_archive'
    "  WHERE expire_at < statement_timestamp()"
    "  ORDER BY expire_at"
    "  LIMIT $1"
    "), deleted AS ("
    '  DELETE FROM "{schema}".jobs_archive'
    "  WHERE id IN (SELECT id FROM expired)"
    "  RETURNING id, status"
    ") SELECT status, count(*) AS cnt FROM deleted GROUP BY status"
)

# The retention-policy floor's conjunct (archive expiry variant): the
# policy's clock is finished_at — the chunk alignment column — so the
# floor bounds finished_at, while expire_at stays the row-precise
# predicate inside the window. Composed by anchored .replace (the
# {name}-fragment mechanism _SWEEP_1_SQL uses, not str.format: the
# no-floor rendering must stay byte-identical for every existing
# .format(schema=...) caller — tests/test_index_audit.py and the
# benchmark — and an un-substituted format field here would KeyError those
# callers).
_EXPIRY_WINDOW_ANCHOR = "WHERE expire_at < statement_timestamp()"
_EXPIRY_DELETE_ANCHOR = "WHERE id IN (SELECT id FROM expired)"
_EXPIRY_FLOOR_PRED = " AND finished_at >= $2::timestamptz"


def _apply_expiry_floor(sql: str, floor: datetime | None) -> str:
    """Apply the optional policy-floor conjunct to both expiry arms."""
    if floor is None:
        return sql
    assert _EXPIRY_WINDOW_ANCHOR in sql, "expiry floor window anchor drifted"
    assert _EXPIRY_DELETE_ANCHOR in sql, "expiry floor write anchor drifted"
    sql = sql.replace(_EXPIRY_WINDOW_ANCHOR, _EXPIRY_WINDOW_ANCHOR + _EXPIRY_FLOOR_PRED, 1)
    return sql.replace(_EXPIRY_DELETE_ANCHOR, _EXPIRY_DELETE_ANCHOR + _EXPIRY_FLOOR_PRED, 1)


def _compose_expiry_sql(schema: str, floor: datetime | None) -> str:
    """Render ``_EXPIRY_CTE_SQL`` with the optional policy floor.

    *floor* is None on vanilla Postgres / policy-less hypertables:
    byte-identical to the bare constant. With a floor, the window gains
    ``and finished_at >= $2`` — rows older than the policy's own horizon
    are chunk-dropped by the policy anyway, and re-deleting them row by
    row pays the chunk-fan-out tax for deletions that are not ours to
    make. The bound is a parameter (a timestamptz), an eligible btree
    Index Cond by the same STABLE-bound rule the expire_at bound follows.

    The write arm repeats the same bound on the same ``$2``. TimescaleDB
    prunes — and therefore only locks — the chunks a statement's
    partition-column constraint admits, and the ``id IN (...)`` arm alone
    constrains nothing: without it the DELETE takes RowExclusiveLock on,
    and decompresses, every policy-owned chunk still on disk, colliding
    with the retention worker's chunk drops. Both arms carry the same
    predicate, so the deleted set is unchanged.

    Chunk exclusion for the parameterized ``$2`` floor only holds under a
    custom plan: after five prepared executions under ``plan_cache_mode =
    auto``, PostgreSQL can choose a generic plan that re-expands the DELETE
    across all chunks. Callers running the floor-composed statement must
    therefore pin ``SET LOCAL plan_cache_mode = 'force_custom_plan'`` for
    the batch (``force_custom_plan=True`` on :func:`_run_prune_batch`).
    """
    return _apply_expiry_floor(_EXPIRY_CTE_SQL.format(schema=schema), floor)


# The no-foreign-key expiry batch is THREE statements in one transaction,
# not the FK shape's single CTE: the candidate window below, a row-bounded
# drain of the windowed parents' attempts, and a parent DELETE whose
# attempt-free guard (see _compose_expiry_no_fk_delete_sql) removes only
# parents whose attempts this transaction already deleted. The attempts
# drain FIRST, bounded by the same batch size that bounds parents: a parent
# with a long retry history (the attempts table permits 32,767 per job)
# must not turn one bounded parent batch into an oversized attempt-row
# transaction, whose statement-timeout abort would roll the parent delete
# back with it and re-select the same oversized batch forever. Because a
# parent leaves jobs_archive only after its attempts are gone, an
# aborted batch leaves the parent in place, a crash after commit removes
# both sides, and no commit can leave a parentless attempt. Every committed
# batch's attempt deletes stay committed, so the drain keeps making bounded
# progress across batches.
# The drain and the guard carry no started_at floor: a cross-floor attempt
# (started below the attempts policy's horizon while its parent expires
# above the jobs_archive floor) leaves with its parent instead of becoming
# a disable-blocking orphan the floor-bounded automatic orphan scan skips.


def _compose_expiry_window_ids_sql(schema: str, floor: datetime | None) -> str:
    """The no-FK batch's expired-parent candidate window, as its own statement.

    The same selection as ``_EXPIRY_CTE_SQL``'s ``expired`` CTE (the stable
    ``statement_timestamp()`` bound ``jobs_archive_expire_at_idx`` serves,
    oldest-first, ``LIMIT``-terminated), split out so the attempt drain can
    run between the selection and the parent delete. The window carries the
    policy floor; the statements it feeds stay floor-free on the attempt
    side (see the block comment above). ``finished_at`` rides along because
    ``jobs_archive_expire_at_idx`` is a single-column index - the id already
    pays the heap fetch, so the hypertable partition key costs nothing extra
    and lets the parent delete pin the windowed parents' chunk envelope.
    """
    require_schema(schema)
    sql = (
        f'SELECT id, finished_at FROM "{schema}".jobs_archive'
        " WHERE expire_at < statement_timestamp()"
        " ORDER BY expire_at"
        " LIMIT $1"
    )
    if floor is not None:
        sql = sql.replace(_EXPIRY_WINDOW_ANCHOR, _EXPIRY_WINDOW_ANCHOR + _EXPIRY_FLOOR_PRED, 1)
    return sql


def _compose_expiry_remaining_sql(schema: str, floor: datetime | None) -> str:
    """One bounded existence probe for expired parents after a short/empty batch."""
    require_schema(schema)
    floor_pred = " AND finished_at >= $1::timestamptz" if floor is not None else ""
    return (
        'SELECT EXISTS (SELECT 1 FROM "{schema}".jobs_archive'
        " WHERE expire_at < statement_timestamp()" + floor_pred + ") AS remaining"
    ).format(schema=schema)


#: The archive-attempt foreign key and hypertable unique key names, mirroring
#: `taskq.timescale` / migration 01.00.44. Probed from pg_catalog only. A
#: NOT VALID foreign key still cascades new deletes, but proves nothing about
#: rows that predated it: treat it as the no-validated-key shape so expiry
#: keeps its bounded explicit drain and existing orphans still get cleaned.
_ARCHIVE_ATTEMPTS_PARENT_FK = "job_attempts_archive_job_id_fkey"
_ARCHIVE_ATTEMPTS_TRIPLE_UNIQUE = "job_attempts_archive_job_attempt_started_at_uniq"

#: The jobs_archive crash-recovery relations a crashed hypertable disable can
#: leave beside the live table, composed from the same swap-name suffixes
#: `taskq.timescale` builds its census population from. The orphan cleanup's
#: parent-existence guard spans every extant one of them: convergence absorbs
#: their rows into the live table twin-first, so a parent that survives only
#: in a copy still counts as its parent. This is the population contract the
#: disable's own census and remediation SQL state.
#:
#: The population is stable under a slice's shape-read-to-delete window
#: through two different mechanisms. The restore heap (``jobs_archive__restore``)
#: becomes visible inside the disable's staging transaction, which takes the
#: schema's archive copy-window advisory lock (see
#: :data:`taskq.constants.ARCHIVE_COPY_WINDOW_LOCK_PURPOSE`) before its
#: leftover-heap drop and ``CREATE TABLE ... AS SELECT`` and holds it to
#: commit; each orphan slice holds the same lock across the shape read that
#: enumerates these copies and the guarded DELETE that spans them, so no
#: restore heap can be staged inside that window. The trash
#: (``jobs_archive__hypertable_trash``) appears through the metadata swap's
#: ``ALTER TABLE ... RENAME``, which does not take the copy-window lock; the
#: slice's root ``ACCESS SHARE`` table lock on ``jobs_archive`` (held from
#: before the shape read to commit) conflicts with the rename's
#: ``ACCESS EXCLUSIVE`` lock, so the rename either commits before the slice
#: takes that lock (the shape read sees the trash) or waits for the slice to
#: commit. Crash convergence's absorption of a copy is not serialized by
#: either mechanism: if a copy is absorbed away between the shape read and
#: the guarded DELETE, the DELETE fails loudly on the rendered reference and
#: the undefined-table error propagates through the shared failure arms and
#: breaker accounting; the next pass performs a fresh shape read.
_ARCHIVE_PARENT_RECOVERY_COPIES: Final[tuple[str, ...]] = (
    f"jobs_archive{_TRASH_SUFFIX}",
    f"jobs_archive{_RESTORE_SUFFIX}",
)

_ARCHIVE_ATTEMPT_SHAPE_SQL = (
    "SELECT "
    "EXISTS ("
    "  SELECT 1 FROM pg_catalog.pg_constraint c"
    "  JOIN pg_catalog.pg_class t ON t.oid = c.conrelid"
    "  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace"
    "  WHERE c.conname = $1 AND c.contype = 'f' AND c.convalidated"
    "    AND n.nspname = $2 AND t.relname = 'job_attempts_archive'"
    ") AS has_parent_fk, "
    "EXISTS ("
    "  SELECT 1 FROM pg_catalog.pg_constraint c"
    "  JOIN pg_catalog.pg_class t ON t.oid = c.conrelid"
    "  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace"
    "  WHERE c.conname = $3 AND c.contype = 'u'"
    "    AND n.nspname = $2 AND t.relname = 'job_attempts_archive'"
    ") AS has_triple_key, "
    "(SELECT coalesce(array_agg(candidate.name ORDER BY candidate.ord),"
    " ARRAY[]::text[])"
    " FROM unnest($4::text[], $5::text[]) WITH ORDINALITY"
    " AS candidate(name, qualified, ord)"
    " WHERE to_regclass(candidate.qualified) IS NOT NULL"
    ") AS parent_recovery_copies"
)


def _compose_expiry_attempt_drain_sql(schema: str, *, triple_key: bool) -> str:
    """One row-bounded delete of the windowed expired parents' attempts.

    The doomed window walks the windowed parent ids (``unnest``) and seeks
    each parent's attempts down the table's own leading unique key
    (``(job_id, attempt)`` on plain tables, ``(job_id, attempt, started_at)``
    on converted hypertables) under a per-parent ``LIMIT`` capped again by
    the statement-level ``LIMIT`` - so every plan node is bounded whatever
    the retry histories behind the windowed parents hold: one parent cannot
    exceed the budget (the per-parent limit), the batch cannot exceed it
    either (the outer limit), and no node scans the attempts population (an
    equality seek per windowed parent, ``ORDER BY`` the index's own key
    order, ``MATERIALIZED`` so the ``DELETE`` cannot inline the join). The
    ``USING`` match on those exact keys makes the deleted set the window's
    rows and nothing more. No ``started_at`` floor: the drain is keyed by
    the window's parent ids (the floor already bounded the window), and a
    cross-floor attempt must leave with its parent rather than wait for the
    chunk policy.
    """
    require_schema(schema)
    if triple_key:
        inner_cols = "a.attempt, a.started_at"
        outer_cols = "ja.attempt, ja.started_at"
        match = "t.job_id = d.job_id AND t.attempt = d.attempt AND t.started_at = d.started_at"
    else:
        inner_cols = "a.attempt"
        outer_cols = "ja.attempt"
        match = "t.job_id = d.job_id AND t.attempt = d.attempt"
    return (
        "WITH doomed AS MATERIALIZED ("
        "SELECT k.job_id, " + outer_cols + " "
        "FROM unnest($1::uuid[]) AS k(job_id) "
        "CROSS JOIN LATERAL ("
        f'SELECT {inner_cols} FROM "{{schema}}".job_attempts_archive a '
        "WHERE a.job_id = k.job_id "
        f"ORDER BY {inner_cols} "
        "LIMIT $2"
        ") ja "
        "LIMIT $2"
        f') DELETE FROM "{{schema}}".job_attempts_archive t'
        " USING doomed d"
        f" WHERE {match}"
    ).format(schema=schema)


def _compose_expiry_no_fk_delete_sql(
    schema: str,
    floor: datetime | None,
    *,
    finished_at_range: bool = False,
) -> str:
    """The no-FK batch's parent delete: the windowed ids, re-verified.

    The id-keyed delete re-checks the expiry bound at write time (the same
    discipline every windowed write here carries) and the attempt-free
    guard, so a parent only leaves ``jobs_archive`` once this transaction's
    drain removed its last attempt - the invariant that keeps an
    interrupted no-FK batch from ever committing a parentless attempt.

    The attempt-free guard probes per windowed parent id, never the
    attempts population: ``remaining_attempts`` is ``MATERIALIZED`` over
    ``unnest`` joined to a ``CROSS JOIN LATERAL (... LIMIT 1)`` seek down
    the table's own leading unique key (the proven shape of
    :func:`_compose_expiry_attempt_drain_sql`), so the planner cannot fold
    the guard into a hash anti join whose probe side would sequentially
    scan every ``job_attempts_archive`` chunk. The probe stays floor-free
    on ``started_at`` so a cross-floor attempt still blocks its parent's
    delete.

    ``finished_at_range`` (converted hypertables, whose partition key
    ``finished_at`` is NOT NULL) replaces the policy-floor conjunct with
    the windowed parents' ``finished_at`` envelope bound - two scalar
    inequalities, ``>= $2 AND <= $3``, never the ``= ANY(...)`` array form
    whose constraint exclusion stops at 100 elements. The envelope drives
    TimescaleDB's ``ModifyHypertable`` chunk exclusion so the delete
    touches only the chunks the windowed parents live in instead of every
    parent chunk on disk; the caller's low bound never drops below the
    policy floor, preserving the floor's ownership guarantee. Plain tables
    keep the id-keyed shape (their ``finished_at`` is nullable, their only
    key the primary key).
    """
    require_schema(schema)
    if finished_at_range:
        bound_pred = " AND p.finished_at >= $2::timestamptz AND p.finished_at <= $3::timestamptz"
    else:
        bound_pred = _EXPIRY_FLOOR_PRED if floor is not None else ""
    return (
        "WITH remaining_attempts AS MATERIALIZED ("
        "SELECT k.job_id "
        "FROM unnest($1::uuid[]) AS k(job_id) "
        "CROSS JOIN LATERAL ("
        'SELECT 1 FROM "{schema}".job_attempts_archive ja '
        "WHERE ja.job_id = k.job_id "
        "LIMIT 1"
        ") probe "
        ") "
        'DELETE FROM "{schema}".jobs_archive p'
        " WHERE p.id = ANY($1::uuid[])"
        " AND p.expire_at < statement_timestamp()" + bound_pred + " AND NOT EXISTS ("
        "SELECT 1 FROM remaining_attempts r WHERE r.job_id = p.id)"
        " RETURNING p.id, p.status"
    ).format(schema=schema)


def _orphan_attempts_slice_sql(schema: str, *, triple_key: bool, with_floor: bool = False) -> str:
    """Render one bounded keyset slice of ``job_attempts_archive``.

    The slice seeks along the table's existing leading unique key
    (``(job_id, attempt)`` on plain tables, ``(job_id, attempt, started_at)``
    on converted hypertables) and returns at most the limit's rows in index
    order. The caller binds one row beyond its processed slice size as
    lookahead, probes ``jobs_archive`` for the processed slice's distinct job
    ids, and advances the cursor only to the processed slice's last key.
    """
    require_schema(schema)
    if triple_key:
        cols = "job_id, attempt, started_at"
        cursor = "(job_id, attempt, started_at) > ($1::uuid, $2::smallint, $3::timestamptz)"
        floor = " AND started_at >= $4::timestamptz" if with_floor else ""
        limit = "$5" if with_floor else "$4"
    else:
        if with_floor:
            raise ValueError("an attempts floor requires the hypertable triple-key shape")
        cols = "job_id, attempt"
        cursor = "(job_id, attempt) > ($1::uuid, $2::smallint)"
        floor = ""
        limit = "$3"
    return (
        f'SELECT {cols} FROM "{schema}".job_attempts_archive'
        f" WHERE {cursor}{floor}"
        f" ORDER BY {cols}"
        f" LIMIT {limit}"
    )


_ORPHAN_PARENT_PROBE_LOW_SLACK: Final[timedelta] = timedelta(hours=1)
_ORPHAN_PARENT_PROBE_HIGH_SLACK: Final[timedelta] = timedelta(days=1)
"""Slack around the slice's own ``started_at`` span for the fast-path parent
probe on a converted hypertable.

Writers legitimately stamp ``attempt.started_at > parent.finished_at``
(deadline-exceeded and abandoned NULL-``started_at`` rows insert a
``clock_timestamp()`` strictly after the parent's ``finished_at``; a backward
wall-clock step does the same), so the low slack absorbs the routine gap and
one chunk boundary, while the high slack covers a parent that outlived its
last attempt's start by up to a day. Both are fast-path tuning only: any
candidate outside the window is re-verified unconditionally by the floor-free
parent-absence guard in :func:`_orphan_attempts_delete_sql` before a row is
deleted, so no slack value can cause a false delete.
"""

_PROBE_BOUND_MIN: Final[datetime] = datetime.min.replace(tzinfo=UTC)
_PROBE_BOUND_MAX: Final[datetime] = datetime.max.replace(tzinfo=UTC)


def _orphan_parent_probe_bounds(
    earliest_start: datetime, latest_start: datetime
) -> tuple[datetime, datetime]:
    """The jobs_archive ``finished_at`` window the fast-path probe binds.

    ``[earliest_start - low slack, latest_start + high slack]``, clamped to
    the representable range so an extreme ``started_at`` cannot underflow or
    overflow the timestamptz bind. Never clamped toward the attempts floor:
    a live parent whose ``finished_at`` sits below the floor (a
    horizon-straddling chunk row) must stay reachable by the probe.
    """
    low = (
        _PROBE_BOUND_MIN
        if earliest_start <= _PROBE_BOUND_MIN + _ORPHAN_PARENT_PROBE_LOW_SLACK
        else earliest_start - _ORPHAN_PARENT_PROBE_LOW_SLACK
    )
    high = (
        _PROBE_BOUND_MAX
        if latest_start >= _PROBE_BOUND_MAX - _ORPHAN_PARENT_PROBE_HIGH_SLACK
        else latest_start + _ORPHAN_PARENT_PROBE_HIGH_SLACK
    )
    return low, high


def _orphan_attempts_parent_probe_sql(schema: str, *, parent_window: bool = False) -> str:
    """Probe jobs_archive for the slice's distinct job ids.

    On a converted hypertable (*parent_window*) the probe binds both ends of
    the window :func:`_orphan_parent_probe_bounds` derives from the slice's
    own ``started_at`` span, so TimescaleDB excludes both older and newer
    jobs_archive chunks: a time-clustered slice reads only the few chunks
    around its own dates wherever it sits in the oldest-first keyset scan,
    and a healthy slice never reaches the DELETE at all. The window is a
    fast path, never a safety claim - because writers legitimately stamp
    ``attempt.started_at > parent.finished_at``, any candidate the window
    misses (a genuine orphan, a large backward clock step, a parent that
    outlived the slack) is re-verified unconditionally by the floor-free
    parent-absence guard in :func:`_orphan_attempts_delete_sql` before a row
    is deleted. Plain tables are unchunked and keep the unbounded id probe.

    The probe deliberately reads only the live table, never the crash-
    recovery copies: a copy-parented attempt simply becomes a candidate the
    exact guard spares, while probing the indexless copies would tax every
    healthy slice during a crash window for candidates the guard re-verifies
    anyway.
    """
    require_schema(schema)
    window = (
        " AND p.finished_at >= $2::timestamptz AND p.finished_at <= $3::timestamptz"
        if parent_window
        else ""
    )
    return f'SELECT p.id AS id FROM "{schema}".jobs_archive p WHERE p.id = ANY($1::uuid[]){window}'


def _orphan_attempts_delete_sql(
    schema: str, *, triple_key: bool, parent_copies: tuple[str, ...] = ()
) -> str:
    """Delete exactly the orphan keys bound by one slice.

    The parent-absence predicate is repeated on the DELETE itself, and it is
    exact: ``present_parents`` is ``MATERIALIZED`` over ``p.id = ANY($1)``
    and consumed through ``NOT EXISTS``, so every surviving jobs_archive
    chunk is checked once per slice with no ``finished_at`` bound of any
    kind. That boundlessness is the safety contract - no SQL predicate on
    jobs_archive can prove a candidate parentless while excluding chunks, so
    the fast-path window lives only in the probe and the DELETE trusts
    nothing but the table itself.

    The statement's own snapshot is not enough to spare a parent
    re-archived concurrently: a commit landing after this statement's
    snapshot is taken and before its rows are deleted is invisible to the
    predicate. The slice therefore holds the schema's archive writer-window
    advisory lock exclusively from before its first read through commit, and
    ordinary prune archive writer batches take the same lock shared as the
    first statement of their bounded batch transaction. A normal prune
    re-archive thus either commits before the slice's window opens, leaving
    its parent visible to this statement's snapshot, or waits for the slice
    to commit. The boundary is cooperative: direct-SQL writers and archive
    writers from older versions do not take the advisory lock, the same
    boundary the recovery-copy staging window carries, so against them this
    predicate still spares a parent already committed when the statement
    runs but cannot see one committing during it.

    *parent_copies* are the jobs_archive crash-recovery relations a crashed
    disable left extant (see :data:`_ARCHIVE_PARENT_RECOVERY_COPIES`); the
    guard spans every extant one because convergence absorbs their rows into
    the live table, so a parent that survives only in a copy still counts as
    its parent - the same population the disable's orphan census spans.
    Judging the live table alone would delete an attempt before the parent
    returns. The copies are read here and never in the fast-path probe: they
    carry no usable id index (the swap strips the trash's indexes and the
    restore heap is a plain copy), so any orphan-bearing slice that reaches
    this DELETE scans each extant copy; a healthy slice with no orphan
    candidates never reaches it and stays probe-cheap.

    The population is a stable base, not a point-in-time guess, through two
    different mechanisms. The restore heap becomes visible inside the
    disable's staging transaction, which takes the schema's archive
    copy-window advisory lock before its leftover-heap drop and ``CREATE
    TABLE ... AS SELECT`` and holds it to commit, and the slice holds the
    same lock across its shape-read-to-delete window, so no restore heap
    can be staged inside that window. The trash becomes visible through the
    metadata swap's ``ALTER TABLE ... RENAME``, which does not take the
    copy-window lock; it is serialized instead by the slice's root ``ACCESS
    SHARE`` table lock on ``jobs_archive`` (held from before the shape read
    through commit), which conflicts with the rename's ``ACCESS EXCLUSIVE``
    lock: the rename either commits before the slice takes that table lock,
    leaving the trash visible to the shape read, or waits for the slice to
    commit. A copy that crash convergence or the disable's row return
    absorbs away mid-window is not serialized by either mechanism: it drops
    the relation after the shape read, so this DELETE fails loudly on the
    rendered reference and the undefined-table error propagates through the
    shared failure arms and breaker accounting. The next pass performs a
    fresh shape read; there is no same-batch retry. It never deletes against
    a stale population.
    """
    require_schema(schema)
    if triple_key:
        unnest = (
            "unnest($1::uuid[], $2::smallint[], $3::timestamptz[])"
            " AS o(job_id, attempt, started_at)"
        )
        match = "t.job_id = o.job_id AND t.attempt = o.attempt AND t.started_at = o.started_at"
    else:
        unnest = "unnest($1::uuid[], $2::smallint[]) AS o(job_id, attempt)"
        match = "t.job_id = o.job_id AND t.attempt = o.attempt"
    population_branches = [
        f'SELECT p.id AS job_id FROM "{schema}".jobs_archive p WHERE p.id = ANY($1::uuid[])'
    ]
    for name in parent_copies:
        population_branches.append(
            f'SELECT p.id AS job_id FROM "{schema}"."{name}" p WHERE p.id = ANY($1::uuid[])'
        )
    population = " UNION ALL ".join(population_branches)
    return (
        "WITH present_parents AS MATERIALIZED ("
        f"{population}"
        ") "
        f'DELETE FROM "{schema}".job_attempts_archive t'
        f" USING {unnest}"
        f" WHERE {match}"
        " AND NOT EXISTS (SELECT 1 FROM present_parents r WHERE r.job_id = t.job_id)"
        " RETURNING t.job_id"
    )


_EXPIRY_DRAIN_MAX_ATTEMPTS: int = 1000
"""Bounded parent-expiry batches before reporting non-exhaustion.

A zero/short batch over compressed chunks can trail the chunk's compression
state by one execution, so the drain retries while an existence probe still
sees expired rows; the cap keeps a persistent zero-row state from hot-looping.
"""
_ORPHAN_DRAIN_MAX_ATTEMPTS: int = 1000
"""Bounded keyset slices one automatic orphan scan pass may run.

The automatic phase keeps an in-process cursor across runs, so a capped pass
resumes on the next run instead of rescanning the same prefix. The standalone
helper drains the full range in bounded slices until the archive is scanned or
its drain gate stops.
"""

#: The per-batch statement counts the bounded batch helpers declare to
#: ``bounded_batch_gucs`` (which derives the transaction's cumulative
#: ``transaction_timeout`` from the count,
#: ``taskq.backend._txn_gucs._derive_transaction_timeout_ms``). Named once
#: here so the retention loops' drain-gate liveness periods can derive from
#: the same single source of truth instead of restating the counts.
_PRUNE_ARCHIVE_BATCH_STATEMENTS: Final[int] = 3
_EXPIRY_BATCH_STATEMENTS: Final[int] = 5
_ORPHAN_SLICE_STATEMENTS: Final[int] = 7
_ORPHAN_SLICE_POLICY_PROBED_STATEMENTS: Final[int] = 10
#: The worst-case statement count between two drain-gate ticks of each
#: retention drain. The prune drain's ``run_batch`` iteration pairs the
#: catalog selection (outside the bounded transaction) with one
#: ``_PRUNE_ARCHIVE_BATCH_STATEMENTS`` batch; the archive-expiry drain's
#: batches and orphan slices each run inside one bounded transaction of at
#: most ``_ORPHAN_SLICE_POLICY_PROBED_STATEMENTS`` statements.
_PRUNE_DRAIN_MAX_STATEMENTS: Final[int] = _PRUNE_ARCHIVE_BATCH_STATEMENTS
_ARCHIVE_EXPIRY_DRAIN_MAX_STATEMENTS: Final[int] = _ORPHAN_SLICE_POLICY_PROBED_STATEMENTS


@dataclass(frozen=True, slots=True)
class _ArchiveAttemptShape:
    """Catalog facts the archive-expiry path needs about the archive family.

    ``has_parent_fk`` means a VALIDATED parent key. A NOT VALID key takes the
    explicit no-FK path, which is safe beside its cascade and also remediates
    orphan rows that were present when the key was added.

    ``parent_recovery_copies`` names the jobs_archive crash-recovery relations
    (``__hypertable_trash`` / ``__restore``) a crashed disable left extant at
    this read. Only the orphan cleanup consumes it, to span its parent-
    existence guard over the same population the disable's census spans; the
    expiry batches read the same statement and ignore the column.
    """

    has_parent_fk: bool
    has_triple_key: bool
    parent_recovery_copies: tuple[str, ...] = ()


async def _archive_attempt_shape(conn: ConnLike, *, schema: str) -> _ArchiveAttemptShape:
    copy_names = _ARCHIVE_PARENT_RECOVERY_COPIES
    rows = await conn.fetch(
        _ARCHIVE_ATTEMPT_SHAPE_SQL,
        _ARCHIVE_ATTEMPTS_PARENT_FK,
        schema,
        _ARCHIVE_ATTEMPTS_TRIPLE_UNIQUE,
        list(copy_names),
        [f'"{schema}"."{name}"' for name in copy_names],
    )
    if not rows:
        raise RuntimeError("archive attempt shape probe returned no row")
    row = rows[0]
    return _ArchiveAttemptShape(
        has_parent_fk=bool(row["has_parent_fk"]),
        has_triple_key=bool(row["has_triple_key"]),
        parent_recovery_copies=tuple(str(name) for name in (row["parent_recovery_copies"] or ())),
    )


_ORPHAN_SCAN_INITIAL_JOB_ID = UUID(int=0)
_ORPHAN_SCAN_INITIAL_ATTEMPT = -32768
_ORPHAN_SCAN_INITIAL_STARTED_AT = datetime.min.replace(tzinfo=UTC)


@dataclass(slots=True)
class _OrphanScanProgress:
    """In-process keyset cursor state for the automatic no-FK orphan scan.

    Owned by ``_archive_expiry_loop`` for the process lifetime so each bounded
    automatic pass continues after the last committed slice. A new process or
    loop starts from the initial cursor (best-effort failover reset; durable
    cross-failover state would need a migration).

    Cursor advances only past a committed slice and resets on pass completion,
    validated-FK-present shape, key-shape change, and policy floor activation, removal,
    or widening. An active floor horizon that moves forward preserves the
    cursor because the newly excluded prefix is still behind it.
    """

    cursor_job_id: UUID = _ORPHAN_SCAN_INITIAL_JOB_ID
    cursor_attempt: int = _ORPHAN_SCAN_INITIAL_ATTEMPT
    cursor_started_at: datetime = _ORPHAN_SCAN_INITIAL_STARTED_AT
    has_triple_key: bool | None = None
    floor_horizon: datetime | None = None

    def reset_cursor(self) -> None:
        self.cursor_job_id = _ORPHAN_SCAN_INITIAL_JOB_ID
        self.cursor_attempt = _ORPHAN_SCAN_INITIAL_ATTEMPT
        self.cursor_started_at = _ORPHAN_SCAN_INITIAL_STARTED_AT

    def reset(self) -> None:
        self.reset_cursor()
        self.has_triple_key = None
        self.floor_horizon = None


def _orphan_scan_needs_cursor_reset(
    progress: _OrphanScanProgress,
    *,
    triple_key: bool,
    floor_horizon: datetime | None,
) -> bool:
    """Whether the observed shape/floor invalidates the saved cursor.

    A key-shape change, floor activation, floor removal, or floor widening
    (an older horizon that admits keys the cursor already passed) requires a
    restart from the initial key. An active floor whose horizon is unchanged
    or moves forward keeps the cursor.
    """
    if progress.has_triple_key is not None and progress.has_triple_key != triple_key:
        return True
    previous = progress.floor_horizon
    if previous is None:
        return floor_horizon is not None
    if floor_horizon is None:
        return True
    return floor_horizon < previous


@dataclass(frozen=True, slots=True)
class _OrphanSliceOutcome:
    slice_rows: int
    deleted_rows: int
    has_more: bool = False
    has_parent_fk: bool = False
    last_job_id: UUID | None = None
    last_attempt: int | None = None
    last_started_at: datetime | None = None
    has_triple_key: bool = False
    attempts_floor: datetime | None = None
    policy_ambiguous: bool = False


@dataclass(frozen=True, slots=True)
class _OrphanDrainOutcome:
    deleted: int
    reached_end: bool
    attempts: int
    capped: bool = False
    gate_stopped: bool = False
    policy_ambiguous: bool = False
    has_parent_fk: bool = False


def _record_orphan_slice(progress: _OrphanScanProgress, outcome: _OrphanSliceOutcome) -> None:
    """Apply a committed slice outcome to the in-process scan cursor."""
    if outcome.has_parent_fk:
        progress.reset()
        return
    if outcome.policy_ambiguous:
        return
    progress.has_triple_key = outcome.has_triple_key
    progress.floor_horizon = outcome.attempts_floor
    if not outcome.has_more:
        progress.reset_cursor()
        return
    assert outcome.last_job_id is not None and outcome.last_attempt is not None
    progress.cursor_job_id = outcome.last_job_id
    progress.cursor_attempt = outcome.last_attempt
    if outcome.has_triple_key:
        assert outcome.last_started_at is not None
        progress.cursor_started_at = outcome.last_started_at
    else:
        progress.cursor_started_at = _ORPHAN_SCAN_INITIAL_STARTED_AT


async def _run_orphan_attempts_slice(
    conn: ConnLike,
    *,
    schema: str,
    progress: _OrphanScanProgress,
    attempts_floor: datetime | None,
    limit: int,
    statement_timeout_ms: int,
    sizer: SweepBatchSizer | None,
    policy_probe: Callable[[], Awaitable[RetentionPolicyProbe]] | None,
) -> _OrphanSliceOutcome:
    async def work() -> _OrphanSliceOutcome:
        nonlocal attempts_floor

        # The archive copy-window advisory lock (see
        # :data:`taskq.constants.ARCHIVE_COPY_WINDOW_LOCK_PURPOSE`) is held
        # transaction-scoped, acquired before this slice takes any table
        # lock, and serializes this slice's shape-read-to-delete window
        # against the disable's recovery-copy staging: staging takes the same
        # lock before its leftover-heap drop/CTAS and holds it to commit, so
        # no ``jobs_archive__restore`` heap can become visible between the
        # shape read below and the guarded DELETE. The
        # ``jobs_archive__hypertable_trash`` appears through the metadata
        # swap's ``ALTER TABLE ... RENAME``, which does not take this
        # advisory lock; the root ``ACCESS SHARE`` table lock below conflicts
        # with the rename's ``ACCESS EXCLUSIVE`` lock, so the rename either
        # commits before that LOCK (the shape read sees the trash) or waits
        # for this slice to commit. Either way the shape's copy population is
        # stable across the rendered guard for an appearing copy. Crash
        # convergence's absorption of a copy is not serialized by either
        # window: if it drops a copy mid-slice this rendered reference no
        # longer exists, the guarded DELETE fails loudly with an
        # undefined-table error that propagates through the shared failure
        # arms and breaker accounting, and the next pass re-reads the shape
        # fresh (no same-batch retry). The acquire precedes the table lock so
        # this slice never waits on staging while holding table locks (no
        # lock cycle through the advisory queue). Ordinary archive writers do
        # not take this copy-window lock: only staging and cleanup slices pay
        # it, so staging never blocks archive inserts or deletes. The wait
        # is bounded by the batch's statement timeout and fails loudly
        # through the shared arms, the same discipline the conversion-fencing
        # table lock below follows when a disable's DDL holds the roots.
        await conn.execute(
            ADVISORY_XACT_LOCK_SQL,
            schema_lock_name(ARCHIVE_COPY_WINDOW_LOCK_PURPOSE, schema),
        )
        # The archive writer window is mutually exclusive with this slice's
        # read-to-delete window. Ordinary prune archive writer batches take
        # the schema's writer-window advisory lock shared as the first
        # statement of their bounded batch transaction (see
        # :data:`taskq.constants.ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE`), while
        # this slice holds it exclusively from before its first read through
        # commit. A normal prune re-archive therefore either commits before
        # this acquire (its parent is visible to the guarded DELETE below)
        # or waits for this slice to commit, so no parent can land between
        # the slice's probe and the DELETE. The slice's bounded transaction is
        # opened READ COMMITTED when it owns the transaction (see the
        # isolation argument to _run_bounded_batch), so a session, database,
        # or role default stable snapshot cannot freeze the view before the
        # advisory wait; an explicit caller transaction has already been
        # checked for READ COMMITTED by _require_orphan_cleanup_read_committed.
        # The acquire sits after the copy-window lock and before LOCK TABLE,
        # so neither advisory queue waits on the other while holding a table
        # lock, and staging never requests this lock so its copy window cannot
        # cycle with archive writers. The contract is cooperative: direct-SQL
        # or older-version archive writers do not take this lock, the same
        # boundary the staging window carries. The wait is bounded by the
        # batch's statement timeout and fails loudly through the shared arms.
        await conn.execute(
            ADVISORY_XACT_LOCK_SQL,
            schema_lock_name(ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE, schema),
        )
        # Conversion DDL must not land between the catalog decision and this
        # slice's read/delete. The same parent-first, root-only ACCESS SHARE
        # the expiry batch takes: the roots are what the conversion's
        # FK-parent-first DDL lock takes exclusively, so this slice and the
        # DDL serialize without a lock cycle (an attempts-first lock here
        # would cycle against the conversion through the parent probe's
        # jobs_archive read), while ONLY keeps every chunk lock with the
        # row-level statements themselves - the slice's floor-bounded reads,
        # never the chunks the attempts retention policy owns. This root
        # ACCESS SHARE lock is also what serializes the metadata swap's
        # trash rename (ACCESS EXCLUSIVE) against the shape read and DELETE.
        await conn.execute(
            f'LOCK TABLE ONLY "{schema}".jobs_archive, ONLY "{schema}".job_attempts_archive '
            "IN ACCESS SHARE MODE"
        )
        shape = await _archive_attempt_shape(conn, schema=schema)
        if shape.has_parent_fk:
            return _OrphanSliceOutcome(slice_rows=0, deleted_rows=0, has_parent_fk=True)
        if policy_probe is not None:
            probe = await policy_probe()
            if probe.ambiguous:
                return _OrphanSliceOutcome(
                    slice_rows=0,
                    deleted_rows=0,
                    policy_ambiguous=True,
                )
            attempts_floor = probe.horizon
            # Keep the key choice current across the policy await too. The
            # lock makes this a single DDL-stable slice, not a stale decision
            # followed by a write under a different schema shape.
            shape = await _archive_attempt_shape(conn, schema=schema)
            if shape.has_parent_fk:
                return _OrphanSliceOutcome(slice_rows=0, deleted_rows=0, has_parent_fk=True)

        triple_key = shape.has_triple_key
        if _orphan_scan_needs_cursor_reset(
            progress, triple_key=triple_key, floor_horizon=attempts_floor
        ):
            cursor_job_id = _ORPHAN_SCAN_INITIAL_JOB_ID
            cursor_attempt = _ORPHAN_SCAN_INITIAL_ATTEMPT
            cursor_started_at = _ORPHAN_SCAN_INITIAL_STARTED_AT
        else:
            cursor_job_id = progress.cursor_job_id
            cursor_attempt = progress.cursor_attempt
            cursor_started_at = progress.cursor_started_at
        with_floor = attempts_floor is not None
        slice_sql = _orphan_attempts_slice_sql(schema, triple_key=triple_key, with_floor=with_floor)
        parent_probe_sql = _orphan_attempts_parent_probe_sql(schema, parent_window=triple_key)
        # The exact guard spans every extant crash-recovery parent copy the
        # shape read found under this slice's table lock, so an attempt whose
        # parent only a copy holds is spared for convergence to absorb.
        delete_sql = _orphan_attempts_delete_sql(
            schema, triple_key=triple_key, parent_copies=shape.parent_recovery_copies
        )
        # One-row bounded lookahead: the extra row proves more keys exist, so
        # an exact multiple of the slice size does not force an empty extra
        # slice to discover the end of the range.
        fetch_limit = limit + 1
        if triple_key:
            args: tuple[object, ...] = (cursor_job_id, cursor_attempt, cursor_started_at)
            if with_floor:
                args += (attempts_floor,)
            args += (fetch_limit,)
        else:
            args = (cursor_job_id, cursor_attempt, fetch_limit)
        fetched = await conn.fetch(slice_sql, *args)
        has_more = len(fetched) > limit
        rows = list(fetched[:limit])
        if not rows:
            return _OrphanSliceOutcome(
                slice_rows=0,
                deleted_rows=0,
                has_more=False,
                has_triple_key=triple_key,
                attempts_floor=attempts_floor,
            )
        job_ids = list(dict.fromkeys(row["job_id"] for row in rows))
        probe_args: tuple[object, ...] = (job_ids,)
        if triple_key:
            # The fast-path window spans the slice's own started_at envelope
            # plus slack on both ends, never clamped toward the attempts
            # floor: any candidate it misses is exactly what the floor-free
            # DELETE guard below re-verifies across every surviving chunk
            # and every extant crash-recovery parent copy.
            earliest_start = min(row["started_at"] for row in rows)
            latest_start = max(row["started_at"] for row in rows)
            probe_args += _orphan_parent_probe_bounds(earliest_start, latest_start)
        parent_rows = await conn.fetch(parent_probe_sql, *probe_args)
        present = {row["id"] for row in parent_rows}
        orphan_rows = [row for row in rows if row["job_id"] not in present]
        deleted = 0
        if orphan_rows:
            if triple_key:
                delete_args: tuple[object, ...] = (
                    [row["job_id"] for row in orphan_rows],
                    [row["attempt"] for row in orphan_rows],
                    [row["started_at"] for row in orphan_rows],
                )
            else:
                delete_args = (
                    [row["job_id"] for row in orphan_rows],
                    [row["attempt"] for row in orphan_rows],
                )
            deleted_rows = await conn.fetch(delete_sql, *delete_args)
            deleted = len(deleted_rows)
        if triple_key:
            last = max(rows, key=lambda r: (r["job_id"], r["attempt"], r["started_at"]))
        else:
            last = max(rows, key=lambda r: (r["job_id"], r["attempt"]))
        return _OrphanSliceOutcome(
            slice_rows=len(rows),
            deleted_rows=deleted,
            has_more=has_more,
            last_job_id=last["job_id"],
            last_attempt=int(last["attempt"]),
            last_started_at=last["started_at"] if triple_key else None,
            has_triple_key=triple_key,
            attempts_floor=attempts_floor,
        )

    return await _run_bounded_batch(
        conn,
        work,
        statement_timeout_ms=statement_timeout_ms,
        # Copy-window and writer-window advisory locks + LOCK + shape + slice
        # + optional parent probe/delete, plus the first automatic slice's
        # two policy reads and second shape read.
        statement_count=_ORPHAN_SLICE_POLICY_PROBED_STATEMENTS
        if policy_probe is not None
        else _ORPHAN_SLICE_STATEMENTS,
        sweep_name="archive_expiry",
        sizer=sizer,
        # The converted-hypertable fast-path parent probe carries a
        # parameterized two-sided finished_at window (the slice's own
        # started_at envelope plus slack). Pin custom planning so the
        # plancache's generic-plan flip cannot re-expand every parent chunk.
        force_custom_plan=True,
        # The guarded slice must see a parent commit that lands while it waits
        # on the copy or writer advisory window, even when the session,
        # database, or role default isolation is stable-snapshot. Only
        # applies when this slice owns its transaction; an explicit caller
        # transaction is validated by _require_orphan_cleanup_read_committed.
        isolation="read_committed",
    )


async def _require_orphan_cleanup_read_committed(conn: ConnLike) -> None:
    """Refuse a caller snapshot that could hide a concurrent parent restore.

    Orphan discovery and the guarded delete must see commits that land between
    slices and during crash convergence. A stable caller snapshot cannot
    provide that contract even with the copy-window advisory lock, so reject
    it before the first orphan batch rather than risking a silent delete. When
    a slice owns its transaction (an autocommit connection), the bounded slice
    explicitly opens READ COMMITTED instead of inheriting a session, database,
    or role default stable snapshot.
    """
    if not conn.is_in_transaction():
        return
    isolation = await conn.fetchval("SELECT pg_catalog.current_setting('transaction_isolation')")
    if isolation != "read committed":
        raise RuntimeError(
            "orphan archive cleanup requires a read committed caller transaction: "
            f"the connection is in a {isolation} transaction. Commit or roll back, "
            "then run cleanup in autocommit or in a read committed transaction."
        )


async def _drain_orphan_archive_attempts(
    conn: ConnLike,
    *,
    schema: str,
    batch_size: int,
    progress: _OrphanScanProgress,
    max_attempts: int | None,
    drain_gate: Callable[[], bool] | None,
    statement_timeout_ms: int,
    sizer: SweepBatchSizer | None,
    attempts_floor: datetime | None = None,
    policy_probe: Callable[[], Awaitable[RetentionPolicyProbe]] | None = None,
) -> _OrphanDrainOutcome:
    require_schema(schema)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if sizer is None:
        validate_positive("batch_size", batch_size)
    await _require_orphan_cleanup_read_committed(conn)
    deleted = 0
    attempts = 0
    while True:
        if drain_gate is not None and not drain_gate():
            return _OrphanDrainOutcome(
                deleted=deleted,
                reached_end=False,
                attempts=attempts,
                gate_stopped=True,
            )
        size = _effective_prune_batch_size(batch_size, sizer)
        _record_prune_batch_size("archive_expiry", size, sizer)
        attempts += 1
        outcome = await _run_orphan_attempts_slice(
            conn,
            schema=schema,
            progress=progress,
            attempts_floor=attempts_floor,
            limit=size,
            statement_timeout_ms=statement_timeout_ms,
            sizer=sizer,
            policy_probe=policy_probe,
        )
        if outcome.policy_ambiguous:
            return _OrphanDrainOutcome(
                deleted=deleted,
                reached_end=False,
                attempts=attempts,
                policy_ambiguous=True,
            )
        if outcome.has_parent_fk:
            progress.reset()
            return _OrphanDrainOutcome(
                deleted=deleted,
                reached_end=True,
                attempts=attempts,
                has_parent_fk=True,
            )
        if policy_probe is not None:
            attempts_floor = outcome.attempts_floor
            policy_probe = None
        _record_orphan_slice(progress, outcome)
        deleted += outcome.deleted_rows
        if not outcome.has_more:
            return _OrphanDrainOutcome(
                deleted=deleted,
                reached_end=True,
                attempts=attempts,
            )
        if max_attempts is not None and attempts >= max_attempts:
            return _OrphanDrainOutcome(
                deleted=deleted,
                reached_end=False,
                attempts=attempts,
                capped=True,
            )


async def cleanup_orphan_archive_attempts(
    conn: ConnLike,
    *,
    schema: str = "taskq",
    batch_size: int = DEFAULT_PRUNE_BATCH_SIZE,
    drain_gate: Callable[[], bool] | None = None,
    statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    sizer: SweepBatchSizer | None = None,
) -> int:
    """Delete pre-existing orphaned ``job_attempts_archive`` rows in bounded slices.

    A direct remediation entry point: it ignores any active retention-policy
    floor (full-range) and drains resumed keyset slices until the archive is
    scanned or *drain_gate* stops the run, summing deletes. Every slice runs
    under the shared batch timeout/breaker machinery, so per-slice work stays
    bounded while a large backlog converges. Each invocation starts at the
    beginning because no cursor is persisted across calls. The automatic
    orphan phase inside :func:`archive_expiry_sweep` respects the policy floor,
    caps each run, and keeps its cursor in process memory; its cap or a probe
    ambiguity does not mark the archive-expiry day incomplete.

    Parent existence is judged against the live ``jobs_archive`` plus any
    crash-recovery copy of it a crashed hypertable disable left extant (the
    same population the disable's census spans), so an attempt whose parent
    only a copy holds is spared until convergence absorbs the parent. A
    restore heap staged while this helper drains waits for the in-flight
    slice instead of appearing inside its shape-read-to-delete window: each
    slice and the disable's restore-heap staging share the schema's archive
    copy-window advisory lock, so later slices see the heap through their own
    shape read. The ``jobs_archive__hypertable_trash`` appears through the
    metadata swap's ``ALTER TABLE ... RENAME``, which does not take that
    advisory lock; each slice's root ``ACCESS SHARE`` table lock conflicts
    with the rename's ``ACCESS EXCLUSIVE`` lock, so the trash is either
    visible to the slice's shape read or waits for the slice to commit. A
    copy absorbed away mid-slice (crash convergence and the disable's row
    return drop copies outside both windows) fails that slice's guarded
    DELETE loudly on the rendered reference; the error propagates through
    the shared failure arms and breaker accounting and the next pass re-reads
    the shape fresh rather than retrying in the same batch. A parent
    re-archived from the live table is likewise serialized against the
    slice: each slice holds the schema's archive writer-window advisory
    lock exclusively from before its first read through commit, and ordinary
    prune archive writer batches take that lock shared as the first
    statement of their bounded batch transaction, so a normal prune
    re-archive either commits before the slice's window (the guarded DELETE
    sees the parent and spares the attempt) or waits for the slice to
    commit. The boundary is cooperative: direct-SQL writers and archive
    writers from older versions do not take the writer-window advisory
    lock, the same boundary the copy-window staging contract carries, and
    against them the DELETE's own snapshot check only spares a parent
    already committed when the statement runs. Because the copies are
    unindexed, every orphan-bearing slice that reaches the guarded DELETE
    scans each extant copy; a healthy slice skips that scan. While a disable
    is staging copies, a slice's copy-window wait is bounded by its statement
    timeout and a timed-out slice fails loudly through the shared breaker
    arms and is retried - it is never reported as a successful empty scan.
    The helper still deletes only from the live attempt table; cleaning the
    copies themselves stays the disable's remediation statements' work.
    When the helper owns each slice's transaction (an autocommit connection),
    the bounded slice forces READ COMMITTED rather than inheriting a session,
    database, or role default isolation, so a parent committed while the
    slice waits on an advisory window is visible to its DELETE. A
    caller-owned transaction must use READ COMMITTED isolation so each slice
    can see parents restored or copies converged by other sessions;
    stable-snapshot transactions are refused before the first orphan batch.
    """
    require_schema(schema)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if sizer is None:
        validate_positive("batch_size", batch_size)
    progress = _OrphanScanProgress()
    outcome = await _drain_orphan_archive_attempts(
        conn,
        schema=schema,
        batch_size=batch_size,
        progress=progress,
        max_attempts=None,
        drain_gate=drain_gate,
        statement_timeout_ms=statement_timeout_ms,
        sizer=sizer,
    )
    if outcome.gate_stopped:
        log.info(
            "archive-orphan-cleanup-incomplete",
            kind="archive_orphan_cleanup",
            schema=schema,
            deleted_attempts=outcome.deleted,
            attempts=outcome.attempts,
            reason="drain_gate",
        )
    else:
        log.info(
            "archive-orphans-cleaned",
            kind="archive_orphan_cleanup",
            schema=schema,
            deleted_attempts=outcome.deleted,
            attempts=outcome.attempts,
            reached_end=outcome.reached_end,
        )
    return outcome.deleted


_PRUNE_DRAIN_MAX_ATTEMPTS: int = 1000
"""Bounded batches one prune arm may run before reporting non-exhaustion.

A short or empty write over a full candidate window means concurrent locks or
lock-time re-checks skipped rows, so the arm keeps draining to see whether the
window converges; a row held forever must not turn that into a hot loop. 1000
batches is 10,000,000 rows at the default batch size - far past a realistic
daily backlog - and a capped attempt returns ``exhausted=False`` so the loop
finishes the remainder on its retry ladder instead of stamping the day done.
"""


def _effective_prune_batch_size(batch_size: int, sizer: SweepBatchSizer | None) -> int:
    """The tier one batch uses: the breaker's when draining breaker-wrapped,
    the explicit bound for direct (sizer-less) calls."""
    return sizer.effective_size() if sizer is not None else batch_size


def _record_prune_batch_size(sweep_name: str, size: int, sizer: SweepBatchSizer | None) -> None:
    """Record the used and configured batch-size gauges for one
    prune-family batch, the same label pair ``_run_bounded_sweep`` emits
    for the backend sweeps, so the gauge-to-gauge sweep-degraded alert
    covers the prune family too."""
    record_sweep_batch_size(sweep_name, size)
    record_sweep_batch_size_configured(
        sweep_name, sizer.default_size if sizer is not None else size
    )


async def _run_prune_batch(
    conn: ConnLike,
    sql: str,
    *args: object,
    statement_timeout_ms: int,
    sweep_name: str,
    sizer: SweepBatchSizer | None,
    force_custom_plan: bool = False,
) -> Sequence[asyncpg.Record]:
    """Run one prune-family batch statement under the shared batch machinery.

    The batch runs inside one short transaction with a server-side
    ``statement_timeout`` and a cumulative ``transaction_timeout`` derived
    from it and the statement count, the shared
    :func:`taskq.backend._txn_gucs.bounded_batch_gucs` discipline every
    bounded backend sweep in :mod:`taskq.backend._sweeps` applies, so the
    prune family gets the identical guarantee: one committed,
    server-bounded statement per batch, whatever the backlog behind it.

    Every aborted batch counts against *sizer* when given, and re-raises:
    a deadline-family abort (``QueryCanceledError`` from the server-side
    timeout, ``TimeoutError`` from a client-side one) counts as today,
    and so does any other exception - the reduced tier is the safety net
    for the next unknown failure mode, so an archive
    UniqueViolation-class error must count toward the same failure
    threshold too, not leave the breaker unlatched while every retry
    re-runs the same full-size batch. The caller's failure path retries
    later at the latched reduced tier, and every batch this call already
    committed stays committed, a stopped drain is a pause, not a
    rollback. A non-deadline abort also lands on
    ``record_sweep_unexpected_error`` under *sweep_name*, the metric
    plane the deadline family's ``sweep_timeouts`` counter leaves silent.
    All of that is :func:`taskq.backend._sweeps._run_bounded_batch`'s one
    body - the transaction, the timeout bind/restore and the failure
    arms this module used to state twice.
    """
    return await _run_bounded_batch(
        conn,
        lambda: conn.fetch(sql, *args),
        statement_timeout_ms=statement_timeout_ms,
        statement_count=1,
        sweep_name=sweep_name,
        sizer=sizer,
        force_custom_plan=force_custom_plan,
    )


@dataclass(frozen=True, slots=True)
class _PruneArchiveBatch:
    """One archive batch's candidate window size and deleted grouped rows.

    The drain needs both halves to tell an exhausted window (nothing selected,
    or every selected row written) from a window that yielded fewer writes than
    candidates because rows were locked or dropped at lock time.
    """

    candidate_count: int
    rows: Sequence[asyncpg.Record]


async def _run_prune_archive_batch(
    conn: ConnLike,
    *,
    schema: str,
    candidate_sql: str,
    write_sql: str,
    status: str,
    retention: timedelta,
    size: int,
    archive_interval: timedelta,
    actor: str | None,
    statement_timeout_ms: int,
    sweep_name: str,
    sizer: SweepBatchSizer | None,
    ignored_errors: tuple[type[Exception], ...] = (),
) -> _PruneArchiveBatch:
    """Run one archive batch: the writer-window shared lock, the candidate
    window, then the lock-bearing write, inside one transaction.

    The first statement of the batch transaction takes the schema's archive
    writer-window advisory lock shared (see
    :data:`taskq.constants.ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE`) before the
    candidate fetch and before any table lock, so ordinary prune batches run
    in parallel with one another while still excluding a maintenance
    orphan-cleanup slice, which holds the same lock exclusively from before
    its first read through commit. A re-archived parent thus commits either
    before the slice's window opens (its parent is visible to the slice's
    guarded DELETE) or waits for the slice to commit, never landing between
    the slice's probe and its DELETE. The boundary is cooperative: direct-SQL
    or older-version archive writers do not take this lock.

    The candidate and write statements stay split for the plancache (see the
    comment above ``_ARCHIVE_CANDIDATE_SQL``: a lock-bearing arm priced into
    the same statement flips it to the generic plan past five executions, and
    the generic form walks the terminal population), but they keep the
    single-batch guarantees: the candidate window is a bounded
    LIMIT-terminated read, the write statement locks the batch by
    primary key and re-checks all three candidate predicates (terminal
    status, retention age, and the root hold-back) at lock time, and all
    three statements run in the transaction this helper opens, so the batch
    commits or not as a unit under the same server-side ``statement_timeout``
    machinery :func:`_run_prune_batch` applies.

    Wall-clock bound: the transaction spans THREE batch statements, each
    under its own ``statement_timeout``, plus the capture/bound statement, so
    one batch can take up to 4x ``statement_timeout_ms`` (plus the commit
    margin) - that is what the derived ``transaction_timeout``
    (``4 * statement_timeout_ms`` plus a fixed margin) admits. Callers
    sizing outer deadlines against a prune loop must budget the 4x bound,
    not one statement's.

    Failure accounting mirrors :func:`_run_prune_batch`: every aborted
    batch (deadline family and any other exception alike) counts against
    *sizer* when given, a non-deadline abort lands on
    ``record_sweep_unexpected_error`` under *sweep_name*, and the
    exception re-raises - the shared
    :func:`taskq.backend._sweeps._run_bounded_batch` body with the
    candidate window + write as its *work*. Expected archive compatibility
    exceptions passed via *ignored_errors* propagate without breaker or
    unexpected-error accounting; every other aborted batch keeps that
    failure accounting.

    Returns the candidate window's size alongside the write statement's
    deleted groups (empty when the window found nothing eligible, and
    empty when every candidate dropped out at lock time: a row a
    concurrent retry made live, or a batch another transaction is
    already moving).
    """

    async def work() -> _PruneArchiveBatch:
        # Take the archive writer window shared as the first statement of the
        # bounded batch transaction, before the candidate fetch and before
        # any table lock. Cleanup slices hold the same lock exclusively from
        # before their first read through commit, so this batch either commits
        # before a slice's window opens (the slice's guarded DELETE sees the
        # archived parent) or waits for the slice to commit, and it can never
        # commit a parent between a slice's probe and its DELETE. The wait is
        # bounded by the batch's statement timeout and fails through the
        # shared batch arms.
        await conn.execute(
            ADVISORY_XACT_LOCK_SHARED_SQL,
            schema_lock_name(ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE, schema),
        )
        candidate_args: tuple[object, ...] = (status, retention, size)
        if actor is not None:
            candidate_args += (actor,)
        candidates = await conn.fetch(candidate_sql, *candidate_args)
        if not candidates:
            return _PruneArchiveBatch(candidate_count=0, rows=())
        ids = [row["id"] for row in candidates]
        rows = await conn.fetch(write_sql, status, archive_interval, ids, retention)
        return _PruneArchiveBatch(candidate_count=len(candidates), rows=rows)

    return await _run_bounded_batch(
        conn,
        work,
        statement_timeout_ms=statement_timeout_ms,
        statement_count=_PRUNE_ARCHIVE_BATCH_STATEMENTS,
        sweep_name=sweep_name,
        sizer=sizer,
        ignored_errors=ignored_errors,
    )


@dataclass(frozen=True, slots=True)
class _ArchiveSqlSelection:
    candidate_sql: str
    write_sql: str
    columns: tuple[str, ...]
    workflow_guarded: bool
    supported: bool


def _archive_variant_name(selection: _ArchiveSqlSelection) -> str:
    if not selection.supported:
        return "unsupported"
    if selection.columns == COPY_FROM_COLUMNS:
        return "current"
    dropped = {c for c in COPY_FROM_COLUMNS if c not in selection.columns}
    if "budget_deadline" in dropped:
        return "pre-budget"
    if "required_worker_schema" in dropped:
        return "pre-required-worker-schema"
    if "run_epoch" in dropped:
        return "pre-run-epoch"
    if "queue_override" in dropped:
        return "pre-queue-override"
    return "compatibility"


async def _select_archive_sql(
    conn: ConnLike,
    *,
    schema: str,
    workflows_enabled: bool,
    actor: str | None,
    excluded_columns: frozenset[str] = frozenset(),
) -> _ArchiveSqlSelection:
    """Select the archive candidate and write for the current catalog state.

    Column compatibility and relation compatibility are independent: the
    relation probe decides whether the workflow liveness holds can run, while
    the column intersection names exactly the mirrored columns both tables
    carry. A schema older than the supported 01.00.24_01 floor keeps the full
    write so the missing column surfaces loudly instead of silently dropping
    stored values.
    """
    common, existing_wf = await _archive_catalog_state(
        conn, schema=schema, include_workflow_relations=workflows_enabled
    )
    workflow_guarded = len(existing_wf) == 2
    if workflows_enabled and not workflow_guarded:
        _log_workflow_guard_fallback_once()
    if workflow_guarded:
        candidate_template = (
            _ARCHIVE_CANDIDATE_ACTOR_SQL if actor is not None else _ARCHIVE_CANDIDATE_SQL
        )
        candidate_sql = candidate_template.format(schema=schema)
    else:
        candidate_sql = (
            _unguarded_candidate_actor_sql(schema)
            if actor is not None
            else _unguarded_candidate_sql(schema)
        )
    supported = common >= _ARCHIVE_BASE_COLUMN_SET
    if supported:
        columns = tuple(c for c in COPY_FROM_COLUMNS if c in common and c not in excluded_columns)
    else:
        columns = COPY_FROM_COLUMNS
    write_sql = _archive_write_sql(columns, workflow_guarded=workflow_guarded).format(schema=schema)
    return _ArchiveSqlSelection(
        candidate_sql=candidate_sql,
        write_sql=write_sql,
        columns=columns,
        workflow_guarded=workflow_guarded,
        supported=supported,
    )


class _ArchiveCompatibilityRunner:
    """Own archive compatibility selection and retries for one prune run.

    Selection probes the catalog per batch so a mid-drain migration is picked
    up without dropping the workflow holds. An execution-time compatibility
    miss (catalog raced with DDL) retries with the next narrower column set;
    because the selection is expected on a rolling-deploy schema, those misses
    are excluded from the breaker and unexpected-error accounting.
    """

    def __init__(self, *, schema: str, workflows_enabled: bool) -> None:
        self._schema = schema
        self._workflows_enabled = workflows_enabled
        self._logged: set[tuple[tuple[str, ...], bool]] = set()

    def _log_variant_once(self, selection: _ArchiveSqlSelection) -> None:
        key = (selection.columns, selection.workflow_guarded)
        if key in self._logged:
            return
        self._logged.add(key)
        dropped = [c for c in COPY_FROM_COLUMNS if c not in selection.columns]
        compatibility = (
            not selection.supported
            or selection.columns != COPY_FROM_COLUMNS
            or (self._workflows_enabled and not selection.workflow_guarded)
        )
        log_fn = log.info if compatibility else log.debug
        log_fn(
            "prune-archive-variant",
            kind="prune_archive_variant",
            schema=self._schema,
            variant=_archive_variant_name(selection),
            workflow_holds=selection.workflow_guarded,
            dropped_columns=dropped,
        )

    async def _next_excluded(
        self,
        conn: ConnLike,
        *,
        actor: str | None,
        selection: _ArchiveSqlSelection,
        excluded: frozenset[str],
    ) -> frozenset[str] | None:
        reprobed = await _select_archive_sql(
            conn,
            schema=self._schema,
            workflows_enabled=self._workflows_enabled,
            actor=actor,
            excluded_columns=excluded,
        )
        if (reprobed.candidate_sql, reprobed.write_sql) != (
            selection.candidate_sql,
            selection.write_sql,
        ):
            return excluded
        for group in _ARCHIVE_OPTIONAL_DROP_ORDER:
            if any(c in selection.columns and c not in excluded for c in group):
                return excluded | frozenset(group)
        return None

    async def run_batch(
        self,
        conn: ConnLike,
        *,
        status: str,
        retention: timedelta,
        size: int,
        archive_interval: timedelta,
        actor: str | None,
        statement_timeout_ms: int,
        sweep_name: str,
        sizer: SweepBatchSizer | None,
        drain_gate: Callable[[], bool] | None = None,
    ) -> _PruneArchiveBatch | None:
        excluded: frozenset[str] = frozenset()
        first = True
        while True:
            if not first and drain_gate is not None and not drain_gate():
                return None
            first = False
            selection = await _select_archive_sql(
                conn,
                schema=self._schema,
                workflows_enabled=self._workflows_enabled,
                actor=actor,
                excluded_columns=excluded,
            )
            # The catalog read is an await: leadership can end while it is in
            # flight. Re-check here, after that read and before the candidate
            # window/delete batch, not only at the caller's earlier boundary.
            if drain_gate is not None and not drain_gate():
                return None
            self._log_variant_once(selection)
            ignored = _ARCHIVE_COMPATIBILITY_ERRORS if selection.supported else ()
            try:
                return await _run_prune_archive_batch(
                    conn,
                    schema=self._schema,
                    candidate_sql=selection.candidate_sql,
                    write_sql=selection.write_sql,
                    status=status,
                    retention=retention,
                    size=size,
                    archive_interval=archive_interval,
                    actor=actor,
                    statement_timeout_ms=statement_timeout_ms,
                    sweep_name=sweep_name,
                    sizer=sizer,
                    ignored_errors=ignored,
                )
            except (asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError):
                if not selection.supported:
                    raise
                # A compatibility retry is another committed batch, not a
                # free continuation of the failed one. Honor the drain's
                # stop/demotion boundary before its catalog re-probe and again
                # before the retry batch above; None tells the owning arm that
                # it stopped without proving exhaustion.
                if drain_gate is not None and not drain_gate():
                    return None
                next_excluded = await self._next_excluded(
                    conn,
                    actor=actor,
                    selection=selection,
                    excluded=excluded,
                )
                if next_excluded is None:
                    raise
                excluded = next_excluded


async def prune_terminal_jobs(
    conn: ConnLike,
    *,
    retention_per_status: dict[str, timedelta],
    archive_retention: timedelta,
    batch_size: int = DEFAULT_PRUNE_BATCH_SIZE,
    schema: str = "taskq",
    actor_overrides: dict[str, timedelta] | None = None,
    drain_gate: Callable[[], bool] | None = None,
    statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    sizer: SweepBatchSizer | None = None,
    workflows_enabled: bool = True,
) -> PruneResult:
    """Archive-and-delete terminal jobs past their retention, one bounded,
    self-committing batch at a time.

    Each batch is one transaction of three statements (the writer-window
    shared advisory lock, the bounded candidate window, then the lock-bearing
    ``_ARCHIVE_CTE_SQL`` write: jobs → jobs_archive, job_attempts →
    job_attempts_archive, jobs DELETE), committed before the next batch runs.
    The writer-window lock is taken shared before the candidate fetch and
    before any table lock, so a maintenance orphan-cleanup slice holding the
    same lock exclusively across its discovery-to-delete window either sees
    this batch's archived parent before deleting an attempt or this batch
    waits for the slice to commit; direct-SQL or older-version archive writers
    do not take this advisory lock, the same cooperative boundary the
    recovery-copy staging window carries. The batch runs under
    a server-side ``statement_timeout`` (the
    :data:`~taskq.constants.DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS`
    derivation), and when *sizer* is given its latched tier, not
    *batch_size*, sizes every window, so a database that keeps aborting
    batches is retried at a reduced tier instead of the same one.

    *drain_gate* is called before every batch; a ``False`` return stops
    the drain (committed batches stay committed; the remainder waits for
    the next attempt). The prune loop passes a gate that returns False on
    shutdown and ticks detector-2 liveness between batches.

    Each status arm keeps draining while its candidate window is full or
    yields fewer writes than candidates (rows locked by a concurrent
    transaction or dropped at lock time), up to a bounded attempt cap. A
    drain that reaches the cap or is stopped by *drain_gate* before an empty
    or short, fully written window returns ``PruneResult.exhausted == False`` so the
    caller retries the remainder; an empty window or a short window with zero
    skipped rows returns ``exhausted == True``.

    The archive predicate's clock is the database's own
    (``statement_timestamp()`` in the candidate statement, re-verified
    at lock time by the write statement's), and the reported cutoffs are
    anchored to a database-side ``clock_timestamp()`` read, see the
    "Anchored to the database clock" comment in the body below.
    """
    require_schema(schema)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if sizer is None:
        validate_positive("batch_size", batch_size)
    if not workflows_enabled:
        # Once per invocation (the prune schedule bounds it, daily by
        # default), never per batch, and no process-level latch: unlike
        # the expiry sweep the prune is not on a 30s tick. The probe is
        # privilege-blind, so the least-privilege role this flag exists
        # for still gets the warning when the schema carries workflow
        # relations - the state where the disabled holds can silently
        # drop live workflow data.
        existing_wf = await _existing_wf_relations(
            conn, schema=schema, relations=("wf_edge", "wf_outbox")
        )
        if existing_wf:
            log.warning(
                "prune-workflow-holds-disabled",
                kind="prune_workflow_holds_disabled",
                schema=schema,
                workflow_tables=existing_wf,
                reason=(
                    "workflow relations exist in this schema but workflows_enabled=False "
                    "disabled the root/liveness retention holds - rows held only by "
                    "workflow liveness (a run's __flow__ root, undelivered wf_outbox "
                    "intents) may be pruned from under live runs. "
                    "TASKQ_WORKFLOWS_ENABLED=false is for plain-actor deployments "
                    "whose role has no wf_* grants; a schema with live workflow runs "
                    "must keep it enabled."
                ),
            )
    start = time.monotonic()
    total_deleted = 0
    total_archived = 0
    by_actor: dict[str, int] = {}
    by_status: dict[str, int] = {}
    cutoffs: dict[str, datetime] = {}
    archive_interval = archive_retention
    failed = False
    exhausted = True
    archive_compat = _ArchiveCompatibilityRunner(schema=schema, workflows_enabled=workflows_enabled)

    async def drain_arm(*, status: str, retention: timedelta, actor: str | None) -> bool:
        """Drain one status (or actor-override status) arm to an exhausted window.

        Returns whether the arm exhausted its eligible windows. A full window
        (``candidate_count == size``) can write fewer rows because rows were
        locked (``FOR UPDATE SKIP LOCKED``) or dropped at lock time, so an arm
        is exhausted only when the window was empty or every candidate was
        written; otherwise it keeps draining up to the attempt cap and reports
        non-exhaustion if the cap is reached.
        """
        nonlocal total_deleted, total_archived
        attempts = 0
        while True:
            if drain_gate is not None and not drain_gate():
                return False
            size = _effective_prune_batch_size(batch_size, sizer)
            _record_prune_batch_size("prune", size, sizer)
            attempts += 1
            batch = await archive_compat.run_batch(
                conn,
                status=status,
                retention=retention,
                size=size,
                archive_interval=archive_interval,
                actor=actor,
                statement_timeout_ms=statement_timeout_ms,
                sweep_name="prune",
                sizer=sizer,
                drain_gate=drain_gate,
            )
            if batch is None:
                return False
            batch_total = 0
            for row in batch.rows:
                actor_name: str = row["actor"]
                row_status: str = row["status"]
                cnt: int = row["cnt"]
                batch_total += cnt
                by_actor[actor_name] = by_actor.get(actor_name, 0) + cnt
                by_status[row_status] = by_status.get(row_status, 0) + cnt
                record_pruned_jobs(actor_name, row_status, cnt)
                record_archived_jobs(row_status, cnt)
            total_deleted += batch_total
            total_archived += batch_total
            if batch.candidate_count == 0 or (
                batch.candidate_count < size and batch_total == batch.candidate_count
            ):
                return True
            if attempts >= _PRUNE_DRAIN_MAX_ATTEMPTS:
                log.warning(
                    "prune-drain-arm-capped",
                    kind="prune",
                    schema=schema,
                    status=status,
                    actor=actor,
                    attempts=attempts,
                    candidates=batch.candidate_count,
                    written=batch_total,
                    skipped=batch.candidate_count - batch_total,
                )
                return False

    try:
        # Anchored to the database clock, not this process's: the archive
        # predicate is server-side (statement_timestamp() - $2::interval in
        # _ARCHIVE_CTE_SQL), and the caller derives `prune_old_batches`'
        # DELETE cutoff from `max(cutoffs.values())`, so these are not
        # display-only, and a Python `now` here would compare an app-clock
        # instant against DB-written `completed_at` values, pruning batches
        # early or late by the skew.
        db_now: datetime = await conn.fetchval(_DB_NOW_SQL)

        for status in TERMINAL_STATUSES:
            retention = retention_per_status.get(status, DEFAULT_PRUNE_RETENTION)
            cutoffs[status] = db_now - retention
            if not await drain_arm(status=status, retention=retention, actor=None):
                exhausted = False

        if actor_overrides:
            for actor_name, actor_retention in actor_overrides.items():
                for status in TERMINAL_STATUSES:
                    if actor_retention >= retention_per_status.get(status, DEFAULT_PRUNE_RETENTION):
                        continue
                    if not await drain_arm(
                        status=status,
                        retention=actor_retention,
                        actor=actor_name,
                    ):
                        exhausted = False

        duration_ms = int((time.monotonic() - start) * 1000)
        return PruneResult(
            total_deleted=total_deleted,
            archived=total_archived,
            by_actor=by_actor,
            by_status=by_status,
            cutoffs=cutoffs,
            duration_ms=duration_ms,
            exhausted=exhausted,
        )
    except BaseException:
        failed = True
        raise
    finally:
        record_sweep_duration("prune", (time.monotonic() - start) * 1000.0)
        if total_deleted > 0 or not failed:
            record_sweep_rows("prune", total_deleted)


@dataclass(frozen=True, slots=True)
class _ExpiryBatch:
    rows: Sequence[asyncpg.Record]
    attempt_shape: _ArchiveAttemptShape


async def _run_expiry_batch(
    conn: ConnLike,
    *,
    schema: str,
    cascade_parent_sql: str,
    no_fk_window_sql: str,
    size: int,
    floor: datetime | None,
    statement_timeout_ms: int,
    sizer: SweepBatchSizer | None,
    force_custom_plan: bool,
) -> _ExpiryBatch:
    """Delete one bounded parent batch against the key shape it actually has.

    ``enable_hypertables`` drops the archive-attempt foreign key while workers
    remain active. Holding ``ACCESS SHARE`` on both archive tables across the
    catalog probe and the batch's statements blocks that drop until this batch
    commits: a confirmed key therefore still supplies its cascade at the write.
    Parent-first lock order matches the conversion, so the two paths cannot
    deadlock each other. The lock is compatible with ordinary reads and
    writes and never runs outside the batch's bounded transaction.

    The validated-FK shape is one statement: the cascade ``DELETE`` removes
    parents and their attempts together. The no-validated-FK shape is three,
    in one transaction:
    the candidate window (expired parents, bounded by *size*), a row-bounded
    drain of those parents' attempts (bounded by *size* again, no
    ``started_at`` floor so cross-floor attempts leave with their parents),
    and the parent ``DELETE``, whose attempt-free guard restricts it to
    parents whose attempts this transaction already removed - so one batch
    deletes at most *size* parents and *size* attempt rows, and a parent
    never leaves without its attempts (an aborted batch leaves the parent
    in place, never a parentless attempt). On the converted-hypertable
    shape the parent ``DELETE`` additionally pins the windowed parents'
    ``finished_at`` envelope (see
    :func:`_compose_expiry_no_fk_delete_sql`) so TimescaleDB excludes every
    chunk the window does not touch.
    """

    async def work() -> _ExpiryBatch:
        # ONLY the table roots, never the chunk descendants: the conversion's
        # DDL takes ACCESS EXCLUSIVE on these same roots (its FK-parent-first
        # LOCK statement), so a parent-first ACCESS SHARE here serializes the
        # two flows without a lock cycle - while leaving every chunk lock to
        # the row-level statements themselves, which the policy floor bounds
        # away from the chunks the retention policy owns (an unqualified
        # LOCK would propagate ACCESS SHARE to every jobs_archive chunk and
        # collide with the policy worker's chunk drops).
        await conn.execute(
            f'LOCK TABLE ONLY "{schema}".jobs_archive, ONLY "{schema}".job_attempts_archive '
            "IN ACCESS SHARE MODE"
        )
        attempt_shape = await _archive_attempt_shape(conn, schema=schema)
        # The cascade statement and the no-FK window share one bind shape:
        # the batch size (their LIMIT) and, under a policy floor, the floor.
        parent_args: tuple[object, ...] = (size,) if floor is None else (size, floor)
        if attempt_shape.has_parent_fk:
            rows = await conn.fetch(cascade_parent_sql, *parent_args)
            return _ExpiryBatch(rows=rows, attempt_shape=attempt_shape)
        window_rows = await conn.fetch(no_fk_window_sql, *parent_args)
        ids = [row["id"] for row in window_rows]
        no_fk_rows: Sequence[asyncpg.Record] = ()
        if ids:
            drain_sql = _compose_expiry_attempt_drain_sql(
                schema, triple_key=attempt_shape.has_triple_key
            )
            await conn.execute(drain_sql, ids, size)
            # The parent delete's bind shape follows the key shape the same
            # probe resolved: the converted hypertable (triple key,
            # NOT NULL finished_at) pins the windowed parents' finished_at
            # envelope for chunk exclusion, with the low bound never below
            # the policy floor; every other shape keeps the plain id-keyed
            # delete under the floor conjunct.
            finished: list[datetime] = (
                [
                    value
                    for value in (row["finished_at"] for row in window_rows)
                    if isinstance(value, datetime)
                ]
                if attempt_shape.has_triple_key
                else []
            )
            if attempt_shape.has_triple_key and len(finished) == len(ids):
                low = min(finished)
                if floor is not None and floor > low:
                    low = floor
                delete_sql = _compose_expiry_no_fk_delete_sql(schema, None, finished_at_range=True)
                delete_args = (ids, low, max(finished))
            else:
                delete_sql = _compose_expiry_no_fk_delete_sql(schema, floor)
                delete_args = (ids,) if floor is None else (ids, floor)
            no_fk_rows = await conn.fetch(delete_sql, *delete_args)
        return _ExpiryBatch(rows=no_fk_rows, attempt_shape=attempt_shape)

    return await _run_bounded_batch(
        conn,
        work,
        statement_timeout_ms=statement_timeout_ms,
        # LOCK + shape probe + (the FK shape's one cascade DELETE) or (the
        # no-FK window + attempt drain + guarded parent DELETE).
        statement_count=_EXPIRY_BATCH_STATEMENTS,
        sweep_name="archive_expiry",
        sizer=sizer,
        force_custom_plan=force_custom_plan,
    )


async def _expiry_rows_remaining(
    conn: ConnLike,
    *,
    schema: str,
    floor: datetime | None,
    statement_timeout_ms: int,
    sizer: SweepBatchSizer | None,
) -> bool:
    sql = _compose_expiry_remaining_sql(schema, floor)
    args: tuple[object, ...] = (floor,) if floor is not None else ()
    rows = await _run_prune_batch(
        conn,
        sql,
        *args,
        statement_timeout_ms=statement_timeout_ms,
        sweep_name="archive_expiry",
        sizer=sizer,
        force_custom_plan=floor is not None,
    )
    return bool(rows[0]["remaining"])


async def archive_expiry_sweep(
    conn: ConnLike,
    *,
    batch_size: int = DEFAULT_PRUNE_BATCH_SIZE,
    schema: str = "taskq",
    drain_gate: Callable[[], bool] | None = None,
    statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    sizer: SweepBatchSizer | None = None,
) -> ArchiveExpiryResult:
    """Hard-delete expired ``jobs_archive`` rows, one bounded,
    self-committing batch at a time.

    Each batch is one ``_EXPIRY_CTE_SQL`` statement on the validated
    foreign-key shape, where the cascade removes each deleted parent's
    attempts with it. On a shape without a validated FK (converted
    hypertables, or a key left ``NOT VALID`` by a failed disable) each batch
    is three bounded statements in one transaction: the same expired-parent
    window, a row-bounded drain
    of those parents' attempts (no ``started_at`` floor, so cross-floor
    attempts leave with their parents), and the parent delete, which only
    removes parents whose attempts are already gone - so ``batch_size``
    bounds attempt rows as tightly as parent rows, and an aborted batch
    leaves the parent in place, never a parentless attempt. Every batch
    commits before the next runs, under the same server-side
    ``statement_timeout`` and breaker semantics as :func:`prune_terminal_jobs`.
    *drain_gate* is called before every batch; a ``False`` return stops the
    drain with the batches already committed.

    A zero or short batch does not end the drain while an existence probe
    still sees expired parents: a compressed chunk can trail its compression
    state by one execution. The drain retries up to its bounded attempt cap
    and reports ``exhausted=False`` if capped with expired rows still present.

    On shapes without a validated FK the automatic orphan-attempt phase runs
    after parent expiry: an ambiguity-preserving ``job_attempts_archive``
    policy probe restricts the keyset cleanup to ``started_at >= floor`` when an armed
    policy horizon exists, runs full-range when the answer is a clean
    no-policy, and skips the phase with zero orphan deletes when the probe is
    ambiguous. This public entry point performs one stateless bounded pass
    with a fresh cursor. The leader loop owns a process-lifetime cursor
    instead, so capped automatic passes resume after the last committed key.
    Orphan cap and policy ambiguity do not affect ``exhausted`` or the
    archive-expiry day latch; only the expired-parent cap or a drain-gate stop
    (including during the automatic orphan phase) reports non-exhaustion.
    The orphan phase forces READ COMMITTED on each slice's own transaction
    when this entry point owns it (autocommit), rather than inheriting a
    session, database, or role default stable snapshot. Inside a
    caller-owned transaction the caller owns isolation and READ COMMITTED is
    required; a stable snapshot is refused before orphan deletion because it
    can hide a parent restored by convergence.

    The POLICY FLOOR (hypertable deployments only): when the connected
    server has a ``policy_retention`` job registered against
    ``jobs_archive`` (:func:`taskq.backend._retention_floor.retention_policy_floor`,
    probed once per run and failing open to None on any probe error), rows
    older than the policy's own ``drop_after`` horizon gain the ``and
    finished_at >= $floor`` conjunct and are left to the policy. The floor's
    clock is ``finished_at`` (the chunk alignment column) and its value is
    the policy's own horizon. On vanilla Postgres the probe fails open to
    None and this sweep runs full-range, byte-identical to the no-floor
    behavior.
    """
    return await _archive_expiry_sweep_with_progress(
        conn,
        batch_size=batch_size,
        schema=schema,
        drain_gate=drain_gate,
        statement_timeout_ms=statement_timeout_ms,
        sizer=sizer,
        orphan_progress=_OrphanScanProgress(),
    )


async def _archive_expiry_sweep_with_progress(
    conn: ConnLike,
    *,
    batch_size: int = DEFAULT_PRUNE_BATCH_SIZE,
    schema: str = "taskq",
    drain_gate: Callable[[], bool] | None = None,
    statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    sizer: SweepBatchSizer | None = None,
    orphan_progress: _OrphanScanProgress,
) -> ArchiveExpiryResult:
    """Run one bounded archive-expiry sweep with a caller-owned orphan cursor."""
    require_schema(schema)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if sizer is None:
        validate_positive("batch_size", batch_size)
    start = time.monotonic()
    total_deleted = 0
    by_status: dict[str, int] = {}
    failed = False
    exhausted = True
    try:
        # Reported on the result for observability; the DELETE predicate itself
        # is server-side (`expire_at < statement_timestamp()` in _EXPIRY_CTE_SQL).
        # Read from the database anyway so the reported instant stays in the
        # predicate's own clock domain.
        expire_before: datetime = await conn.fetchval(_DB_NOW_SQL)
        # One probe per sweep run, anchored to the clock domain the reported
        # cutoff above already uses (the database's), never per batch.
        floor = await retention_policy_floor(
            conn, schema, "jobs_archive", "finished_at", now=expire_before
        )
        cascade_expiry_sql = _compose_expiry_sql(schema, floor)
        no_fk_window_sql = _compose_expiry_window_ids_sql(schema, floor)
        shape: _ArchiveAttemptShape | None = None

        attempts = 0
        gate_stopped = False
        capped = False
        while True:
            if drain_gate is not None and not drain_gate():
                gate_stopped = True
                exhausted = False
                break
            size = _effective_prune_batch_size(batch_size, sizer)
            _record_prune_batch_size("archive_expiry", size, sizer)
            attempts += 1
            batch = await _run_expiry_batch(
                conn,
                schema=schema,
                cascade_parent_sql=cascade_expiry_sql,
                no_fk_window_sql=no_fk_window_sql,
                size=size,
                floor=floor,
                statement_timeout_ms=statement_timeout_ms,
                sizer=sizer,
                # Always custom-planned, the no-floor leg included: the
                # converted-hypertable parent delete's parameterized
                # finished_at envelope drives ModifyHypertable chunk
                # exclusion, which a generic plan (the plancache's flip
                # after five prepared executions) silently drops. The GUC
                # capture bounded_batch_gucs already runs per batch, so
                # pinning the mode adds no round trip.
                force_custom_plan=True,
            )
            shape = batch.attempt_shape
            rows = batch.rows
            batch_counts: dict[str, int] = {}
            if shape.has_parent_fk:
                batch_total = 0
                for row in rows:
                    row_status: str = row["status"]
                    cnt: int = row["cnt"]
                    batch_total += cnt
                    batch_counts[row_status] = batch_counts.get(row_status, 0) + cnt
            else:
                batch_total = len(rows)
                for row in rows:
                    row_status = row["status"]
                    batch_counts[row_status] = batch_counts.get(row_status, 0) + 1
            for row_status, cnt in batch_counts.items():
                by_status[row_status] = by_status.get(row_status, 0) + cnt
                record_expired_archive_jobs(row_status, cnt)
            total_deleted += batch_total
            if batch_total >= size:
                if attempts >= _EXPIRY_DRAIN_MAX_ATTEMPTS:
                    capped = True
                    break
                continue
            if drain_gate is not None and not drain_gate():
                gate_stopped = True
                exhausted = False
                break
            remaining = await _expiry_rows_remaining(
                conn,
                schema=schema,
                floor=floor,
                statement_timeout_ms=statement_timeout_ms,
                sizer=sizer,
            )
            if not remaining:
                break
            if attempts >= _EXPIRY_DRAIN_MAX_ATTEMPTS:
                capped = True
                break

        if not gate_stopped and drain_gate is not None and not drain_gate():
            gate_stopped = True
            exhausted = False

        if capped:
            log.warning(
                "archive-expiry-batch-capped",
                kind="archive_expiry",
                schema=schema,
                attempts=attempts,
                deleted_so_far=total_deleted,
            )
            exhausted = False

        if shape is not None and not gate_stopped:
            # Each orphan slice probes the current shape under its bounded
            # table lock. The policy read is deferred until that slice proves
            # the FK absent, so vanilla keeps its no-orphan-scan fast path and
            # conversion cannot invalidate the decision before the write.
            orphan_outcome = await _drain_orphan_archive_attempts(
                conn,
                schema=schema,
                batch_size=batch_size,
                progress=orphan_progress,
                max_attempts=_ORPHAN_DRAIN_MAX_ATTEMPTS,
                drain_gate=drain_gate,
                statement_timeout_ms=statement_timeout_ms,
                sizer=sizer,
                policy_probe=lambda: probe_retention_policy_with_availability(
                    conn,
                    schema,
                    "job_attempts_archive",
                    "started_at",
                    now=expire_before,
                ),
            )
            if orphan_outcome.gate_stopped:
                # A stop during the automatic orphan phase is still an
                # interrupted attempt; committed slices keep their cursor.
                exhausted = False
                log.info(
                    "archive-orphan-cleanup-incomplete",
                    kind="archive_expiry",
                    schema=schema,
                    attempts=orphan_outcome.attempts,
                    deleted_attempts=orphan_outcome.deleted,
                    reason="drain_gate",
                )
            if orphan_outcome.policy_ambiguous:
                log.warning(
                    "archive-orphan-policy-probe-ambiguous",
                    kind="archive_expiry",
                    schema=schema,
                    table="job_attempts_archive",
                    reason=(
                        "retention-policy probe ambiguous; skipping automatic orphan cleanup "
                        "this run"
                    ),
                )
            else:
                if orphan_outcome.deleted:
                    log.info(
                        "archive-orphans-cleaned",
                        kind="archive_expiry",
                        schema=schema,
                        deleted_attempts=orphan_outcome.deleted,
                        attempts=orphan_outcome.attempts,
                        reached_end=orphan_outcome.reached_end,
                    )
                if orphan_outcome.capped:
                    log.warning(
                        "archive-orphan-cleanup-capped",
                        kind="archive_expiry",
                        schema=schema,
                        attempts=orphan_outcome.attempts,
                        deleted_attempts=orphan_outcome.deleted,
                    )

        duration_ms = int((time.monotonic() - start) * 1000)
        return ArchiveExpiryResult(
            total_deleted=total_deleted,
            by_status=by_status,
            expire_before=expire_before,
            duration_ms=duration_ms,
            exhausted=exhausted,
        )
    except BaseException:
        failed = True
        raise
    finally:
        record_sweep_duration("archive_expiry", (time.monotonic() - start) * 1000.0)
        if total_deleted > 0 or not failed:
            record_sweep_rows("archive_expiry", total_deleted)


_COMPLETE_STALE_BATCHES_SQL = """\
-- MATERIALIZED is essential: without it the planner may inline the
-- LIMIT-ed CTE into the UPDATE and run it as a nested loop, completing
-- more batches than the LIMIT; the window-then-update-by-id shape bounds
-- one call to batch_size rows.
WITH candidate AS MATERIALIZED (
    SELECT b.id
    FROM "{schema}".batches b
    WHERE b.status = 'active'
      AND NOT EXISTS (
        SELECT 1 FROM "{schema}".jobs
        WHERE {open_member}
      )
    LIMIT $1
),
completed AS (
    UPDATE "{schema}".batches b
    SET status = 'complete', completed_at = clock_timestamp()
    FROM candidate c
    WHERE b.id = c.id AND b.status = 'active'
    RETURNING b.id
)
SELECT count(*)::int FROM completed"""


async def complete_stale_batches(
    conn: ConnLike,
    *,
    schema: str = "taskq",
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
) -> int:
    """Safety net: mark active batches with zero non-terminal jobs as complete.

    Covers batches whose completion hook was lost (consumer crash) and
    intentionally-empty batches (expected_size=0, no jobs at all). One call
    is one bounded batch: at most *batch_size* completions, committed, so
    the sweep loop drains the remainder one call per tick.
    """
    completed: int = await conn.fetchval(complete_stale_batches_sql(schema), batch_size)
    return completed


def complete_stale_batches_sql(schema: str) -> str:
    """The sweep's statement for *schema*; the member probe is the same
    index-served open-member predicate every terminal write's completion
    probe uses (``open_member_where``), correlated on the candidate row."""
    require_schema(schema)
    return _COMPLETE_STALE_BATCHES_SQL.format(
        schema=schema, open_member=open_member_where("b.id::text")
    )
