"""Operator surface for reading and tuning stored `{schema}.actor_config` rows.

Complements :func:`taskq.worker.startup.sync_actor_config`: under the
default ``capacity_owner="operator"`` that function only *seeds* a row's
capacity fields (``max_concurrent``, ``max_pending``, ``result_ttl``) on
first registration and otherwise leaves them untouched; under code
ownership, declared caps and ``result_ttl`` converge on boot. This module
is how an operator
changes them on a live deployment, without a code change or a worker
restart. All three are re-read by the engine without a restart:

* ``max_concurrent``, the dispatch query joins ``actor_config`` fresh
  on every dispatch cycle (``taskq/backend/_dispatch_sql.py``); a change
  is effective immediately.
* ``result_ttl``, the terminal-write UPDATE recomputes
  ``result_expires_at`` from the stored value for every completing job
  (``taskq/backend/_sql_templates.py::mark_succeeded``); a change is
  effective for jobs completing after the write.
* ``max_pending``, enqueue-side processes hold a TTL-bounded cache of
  this table (``taskq/client/_capacity.py``, default 5s staleness); a
  change is effective fleet-wide within seconds, with no redeploy.

Clearing semantics differ by field on purpose. ``--clear-max-concurrent``
writes NULL, which the dispatch SQL reads as *unlimited*, the SQL
cannot see the code literal once the row exists. ``--clear-max-pending``
and ``--clear-result-ttl`` write NULL, which their enforcement paths
read as *fall back to the ``@actor(...)`` literal*, clearing reverts an
override to the code default.

This module also provides :func:`deregister_actor`, the transactional
removal of an ``actor_config`` row with safety checks for active jobs
and enabled schedules, optional forced cancellation of pending/scheduled
jobs, optional disabling of cron schedules, and optional purging of
orphaned queues. See :class:`DeregisterResult` for the return contract.

Finally, :func:`move_actor_queue` is the one-step queue move: the source
queue's dispatch configuration is carried to the target first (when the target
has none), then the actor's pending/scheduled backlog is rewritten onto it as
bounded committed batches, then one final transaction locks and flips the
stored assignment, so no moved row is claimable under a configuration the
target did not inherit, old-queue strays drain through the target's
consumers, and worker boot stays consistent at every intermediate state of
the rolling deploy. The actor's left-behind running rows are
untouched; each finishes on the worker that claimed it, and any re-pend
of a non-override row (failure retry, lease/heartbeat reclaim, operator retry)
keeps the row's queue label as an audit trail while dispatch routes it by the
actor's CURRENT assignment (``taskq/backend/_dispatch_sql.py``'s routing
contract), so the running-job tail drains through the target's consumers
rather than stranding on the retired source queue. A mid-drain abort
re-raises after the ``actor-queue-move-aborted`` event names the
committed-so-far count. See :class:`ActorQueueMoveResult` for the
return contract.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID

from taskq._json import loads
from taskq.actor_config import UNSET, Unset
from taskq.backend._fence_probes import (
    committed_retiring_queue,
    snapshot_isolated,
)
from taskq.backend._protocol import (
    ConnLike,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy here would drift from the reservation-namespace ban it encodes
)
from taskq.backend._records import jsonb_param
from taskq.backend._sql import INSERT_EVENTS_DETAIL_BATCH_SQL
from taskq.backend._sql_fragments import (
    WORKFLOW_CANCEL_EXCLUDED_ROW_SQL,
    effective_routing_queue_sql,
)
from taskq.backend._txn_gucs import bounded_batch_gucs
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.constants import (
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ERROR_CLASS_ACTOR_DEREGISTERED,
    require_schema,
    validate_positive,
)
from taskq.exceptions import (
    ActorHasActiveJobsError,
    ActorHasEnabledSchedulesError,
    ActorNotFoundError,
    QueueRetiringError,
)
from taskq.obs import get_logger
from taskq.queue_retirement import (
    ACTOR_ASSIGNMENT_LOCK_SQL,
    QUEUE_RETIREMENT_LOCKS_SQL,
    actor_assignment_lock_key,
    queue_retiring_error_from,
)

if TYPE_CHECKING:
    import asyncpg

logger = get_logger(__name__)

__all__ = [
    "UNSET",
    "ActorConfigRow",
    "ActorQueueMoveResult",
    "DeregisterResult",
    "Unset",
    "deregister_actor",
    "get_actor_config",
    "list_actor_configs",
    "list_actor_summaries",
    "move_actor_queue",
    "set_actor_config_capacity",
]


@dataclass(frozen=True, slots=True)
class ActorConfigRow:
    """Snapshot of one `{schema}.actor_config` row."""

    actor: str
    max_concurrent: int | None
    max_pending: int | None
    queue: str
    result_ttl: float | None
    metadata: dict[str, object]
    updated_at: str
    # The actor's synced enqueue defaults. ``None`` is SQL ``NULL``, "no boot
    # that declares defaults has synced this row", which is a different state
    # from an authoritative ``0`` priority or empty tag tuple: those are real
    # declarations a ``TASKQ_ACTOR_DEFAULTS=stored`` enqueue path applies.
    default_priority: int | None = None
    actor_tags: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class DeregisterResult:
    """Outcome of a ``deregister_actor`` call.

    ``actor_config_deleted`` is always ``True``, if the row is not found,
    ``deregister_actor`` raises :class:`ActorNotFoundError` instead of
    returning a result with ``False``. The field is retained for API
    contract clarity and consumer assertions.
    """

    actor: str
    queue: str
    actor_config_deleted: bool
    schedules_disabled: int
    jobs_cancelled: int
    terminal_jobs_remaining: int
    queue_purged: bool


_LIST_ACTOR_CONFIG_SQL = """
SELECT actor, max_concurrent, max_pending, queue, result_ttl,
       default_priority, actor_tags,
       metadata::text AS metadata, updated_at::text AS updated_at
  FROM "{schema}".actor_config
 ORDER BY actor
""".strip()

_GET_ACTOR_CONFIG_SQL = """
SELECT actor, max_concurrent, max_pending, queue, result_ttl,
       default_priority, actor_tags,
       metadata::text AS metadata, updated_at::text AS updated_at
  FROM "{schema}".actor_config
 WHERE actor = $1
""".strip()

# Each capacity column is only overwritten when its paired boolean
# "touch" flag is true; otherwise the case expression preserves the
# current value. This lets one statement express "set to N", "clear to
# NULL", and "leave alone" for all three fields without dynamic SQL.
_SET_ACTOR_CONFIG_CAPACITY_SQL = """
UPDATE "{schema}".actor_config
   SET max_concurrent = CASE WHEN $2 THEN $3 ELSE max_concurrent END,
       max_pending    = CASE WHEN $4 THEN $5 ELSE max_pending END,
       result_ttl     = CASE WHEN $6 THEN $7 ELSE result_ttl END,
       updated_at     = clock_timestamp()
 WHERE actor = $1
RETURNING actor, max_concurrent, max_pending, queue, result_ttl,
          default_priority, actor_tags,
          metadata::text AS metadata, updated_at::text AS updated_at
""".strip()


def _row_to_dataclass(row: asyncpg.Record) -> ActorConfigRow:
    return ActorConfigRow(
        actor=row["actor"],
        max_concurrent=row["max_concurrent"],
        max_pending=row["max_pending"],
        queue=row["queue"],
        result_ttl=row["result_ttl"],
        metadata=loads(row["metadata"]),
        updated_at=row["updated_at"],
        default_priority=row["default_priority"],
        actor_tags=tuple(row["actor_tags"]) if row["actor_tags"] is not None else None,
    )


async def list_actor_configs(conn: ConnLike, *, schema: str = "taskq") -> list[ActorConfigRow]:
    """Return every stored `{schema}.actor_config` row, ordered by actor name."""
    require_schema(schema)
    rows = await conn.fetch(_LIST_ACTOR_CONFIG_SQL.format(schema=schema))
    return [_row_to_dataclass(row) for row in rows]


_ACTOR_SUMMARIES_SQL = """
SELECT ac.actor, ac.max_concurrent, ac.max_pending, ac.queue,
       ac.updated_at::text AS updated_at,
       (SELECT count(*) FROM "{schema}".jobs j
        WHERE j.actor = ac.actor
        AND j.status = ANY($1::"{schema}".job_status[])) AS active_job_count,
       (SELECT count(*) FROM "{schema}".cron_schedules cs
        WHERE cs.actor = ac.actor AND cs.enabled = true) AS enabled_schedule_count
  FROM "{schema}".actor_config ac
 ORDER BY ac.actor
""".strip()


async def list_actor_summaries(conn: ConnLike, *, schema: str = "taskq") -> list[dict[str, object]]:
    """Return actor_config rows with active job and schedule counts for display."""
    require_schema(schema)
    rows = await conn.fetch(
        _ACTOR_SUMMARIES_SQL.format(schema=schema),
        list(ACTIVE_STATUSES),
    )
    return [dict(r) for r in rows]


async def get_actor_config(
    conn: ConnLike, actor: str, *, schema: str = "taskq"
) -> ActorConfigRow | None:
    """Return the stored row for *actor*, or ``None`` if it has never been synced."""
    require_schema(schema)
    row = await conn.fetchrow(_GET_ACTOR_CONFIG_SQL.format(schema=schema), actor)
    return _row_to_dataclass(row) if row is not None else None


def _validate_int_field(name: str, value: int | Unset | None) -> None:
    """Reject the two shapes that slip past ``isinstance(x, int) and x < 0``:
    ``bool`` (an ``int`` subclass, ``False`` would be written as 0, flooring
    the dispatch residual ``GREATEST(cap - in_flight, 0)`` and silently
    pausing the actor) and negative values."""
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a non-negative integer; got {value!r} (bool)")
    if isinstance(value, int) and value < 0:
        raise ValueError(f"{name} must be a non-negative integer; got {value!r}")


def _validate_result_ttl(value: float | Unset | None) -> None:
    """Reject bool, negative, non-finite, and non-numeric ``result_ttl``.

    NaN sails through ``value < 0`` (NaN compares False) and then breaks
    every completion for the actor, ``clock_timestamp() + NaN * interval
    '1 second'`` raises ``interval out of range`` in the terminal-write
    UPDATE. ±inf is rejected on the same grounds (``interval out of range``
    / meaningless expiry). A non-numeric value (a str that crossed an
    untyped CLI/env boundary) is rejected here rather than at the driver:
    asyncpg's ``DataError`` names the argument position ($7), not the
    operator's mistake."""
    if isinstance(value, bool):
        raise ValueError(
            f"result_ttl must be a non-negative number of seconds; got {value!r} (bool)"
        )
    if isinstance(value, (int, float)):
        if not math.isfinite(value):
            raise ValueError(f"result_ttl must be finite; got {value!r}")
        if value < 0:
            raise ValueError(f"result_ttl must be a non-negative number of seconds; got {value!r}")
    elif not isinstance(value, Unset) and value is not None:
        raise ValueError(f"result_ttl must be a number of seconds; got {type(value).__name__!r}")


async def set_actor_config_capacity(
    conn: ConnLike,
    actor: str,
    *,
    max_concurrent: int | Unset | None = UNSET,
    max_pending: int | Unset | None = UNSET,
    result_ttl: float | Unset | None = UNSET,
    schema: str = "taskq",
) -> ActorConfigRow | None:
    """Update capacity fields on an existing `{schema}.actor_config` row.

    Only fields passed as something other than :data:`UNSET` are
    changed. Pass ``None`` explicitly to clear a field, precisely what
    that means depends on the field's enforcement path: clearing
    ``max_concurrent`` makes the actor *unlimited* (the dispatch SQL
    reads a stored NULL as no cap), while clearing ``max_pending`` or
    ``result_ttl`` reverts enforcement to the ``@actor(...)`` literal
    (those paths can still see the code default). Returns ``None`` if
    *actor* has no stored row, a row is only created by
    :func:`taskq.worker.startup.sync_actor_config` at worker startup, so
    an actor must have been registered by at least one worker before its
    capacity can be tuned here.

    Raises :class:`ValueError` if ``max_concurrent`` or ``max_pending``
    is a negative integer or a ``bool``, the same guard ``@actor(...)``
    applies at decoration time (``taskq/actor.py``), plus the bool case
    (``False`` is an ``int`` and would be written as 0). Without these,
    an operator typo here (e.g. ``--max-concurrent -5``) would write
    silently into the dispatch CTE's ``GREATEST(ac.max_concurrent -
    in_flight, 0)`` residual calculation, floor to zero, and pause the
    actor indefinitely with no error anywhere in the path. ``result_ttl``
    is likewise rejected when negative, non-finite, or ``bool``, a
    negative TTL would set ``result_expires_at`` to a past timestamp in
    the terminal-write UPDATE (silently expiring every result the moment
    it is written), and NaN/±inf raise ``interval out of range`` in that
    same UPDATE, failing every completion for the actor.
    """
    require_schema(schema)
    _validate_int_field("max_concurrent", max_concurrent)
    _validate_int_field("max_pending", max_pending)
    _validate_result_ttl(result_ttl)

    row = await conn.fetchrow(
        _SET_ACTOR_CONFIG_CAPACITY_SQL.format(schema=schema),
        actor,
        not isinstance(max_concurrent, Unset),
        None if isinstance(max_concurrent, Unset) else max_concurrent,
        not isinstance(max_pending, Unset),
        None if isinstance(max_pending, Unset) else max_pending,
        not isinstance(result_ttl, Unset),
        None if isinstance(result_ttl, Unset) else result_ttl,
    )
    return _row_to_dataclass(row) if row is not None else None


# ── move_actor_queue ────────────────────────────────────────────────────

# Preflight read (no lock): ActorNotFoundError takes precedence over every
# other outcome, exactly as deregister's exists-check does, so callers get
# the right error for an actor that was never registered.
_MOVE_GET_ASSIGNMENT_SQL = """
SELECT queue FROM "{schema}".actor_config WHERE actor = $1
""".strip()

# The assignment lock is taken in the final transaction, after the backlog
# drain, and before the flip, so a concurrent move/deregister/boot-upsert
# for the same actor serializes there instead of interleaving with the
# write. Keyed single row by the table's primary key.
_MOVE_LOCK_ASSIGNMENT_SQL = """
SELECT queue FROM "{schema}".actor_config WHERE actor = $1 FOR UPDATE
""".strip()

# Fill-in, never overwrite: the INSERT .. SELECT carries the source queue's
# whole dispatch configuration (mode + max_concurrent + max_concurrent_per_key +
# paused_at) when the target has no row; dropping the pause would silently
# resume the moved work, and dropping the per-partition budget would silently
# uncap every tenant of the destination.
# ON CONFLICT DO NOTHING keeps a configured target standing, and makes the
# write idempotent so a re-run after an aborted move lands on the row the
# first attempt carried. A source queue with no row inserts nothing, leaving
# the target on the defaults, the correct carry of "unconfigured" too. Runs
# BEFORE the drain: each committed batch publishes rows the target's consumers
# can claim, so the inherited configuration, pause included, must be in place
# before the first of them lands.
#
# The mode and the per-partition cap travel together or not at all: the
# queues_partition_cap_requires_round_robin check constraint rejects a carried
# cap on a non-round-robin row, and this SELECT copies both columns from the
# same source row, so the pair copied is always one the source row was allowed
# to hold.
_MOVE_CARRY_QUEUE_ROW_SQL = """
INSERT INTO "{schema}".queues (name, mode, max_concurrent, paused_at, max_concurrent_per_key)
SELECT $2, q.mode, q.max_concurrent, q.paused_at, q.max_concurrent_per_key
  FROM "{schema}".queues q
 WHERE q.name = $1
ON CONFLICT (name) DO NOTHING
""".strip()

# The backlog rewrite: bounded committed batches, the deregister force-drain
# doctrine verbatim (this module's own precedent for an actor-scoped
# backlog rewrite). materialized is essential, without it the planner
# may inline the LIMIT-ed matching CTE into the UPDATE as a nested loop and
# update more rows than the LIMIT admits. The repeated queue/status
# predicate on the UPDATE re-evaluates rows concurrently modified since the
# snapshot (epq-safe): a dispatcher claiming a windowed row between the
# statement's snapshot and its lock is dropped from the affected count, and
# the drain terminates on the window count (matched_count), never the
# affected count, so an epq drop cannot end it early with matching rows
# beyond the window. No job_events row is written: a queue re-label is a
# routing change, not a state change, the row stays pending/scheduled and
# the event kinds that are written (state_change | cancel_request |
# progress) have no member for it.
_MOVE_BACKLOG_BATCH_SQL = """
WITH matching AS MATERIALIZED (
    SELECT id
      FROM "{schema}".jobs
     WHERE actor = $1 AND queue = $2 AND status IN ('pending', 'scheduled')
       AND queue_override IS NULL
     ORDER BY id
     LIMIT $4
),
moved AS (
    UPDATE "{schema}".jobs AS j
       SET queue = $3
      FROM matching AS m
     WHERE j.id = m.id
       AND j.queue = $2
       AND j.status IN ('pending', 'scheduled')
       AND j.queue_override IS NULL
    RETURNING j.id
)
SELECT
    (SELECT count(*)::int FROM matching) AS matched_count,
    (SELECT count(*)::int FROM moved) AS moved_count
""".strip()

_MOVE_SELECT_TARGET_RETIRING_AT_SQL = """
SELECT retiring_at FROM "{schema}".queues WHERE name = $1
""".strip()

_MOVE_COUNT_RUNNING_SQL = """
SELECT count(*) FROM "{schema}".jobs WHERE actor = $1 AND status = 'running'
""".strip()

# The producer-side residual, read in the flip transaction so the count is
# consistent with the assignment it is reported alongside. Rows a stale
# producer placed on the source queue during the drain land here; they are
# served by the source queue's consumers, and this is the only supported
# way for an operator to know when that queue can stop being consumed.
# Override rows are excluded: they are pinned by their durable override,
# reported separately in `override_jobs_on_old_queue`, and the move never
# rewrites them.
_MOVE_COUNT_PENDING_ON_OLD_QUEUE_SQL = """
SELECT count(*) FROM "{schema}".jobs
 WHERE actor = $1 AND queue = $2 AND status IN ('pending', 'scheduled')
   AND queue_override IS NULL
""".strip()

# The actor's pinned rows left on the source queue, read in the flip
# transaction. A move never rewrites a durable override, so the operator
# needs this count to see the work the move deliberately did not carry.
_MOVE_COUNT_OVERRIDE_ON_OLD_QUEUE_SQL = """
SELECT count(*) FROM "{schema}".jobs
 WHERE actor = $1 AND queue_override = $2
""".strip()

# Keyed single row by the table's primary key.
_MOVE_SET_ASSIGNMENT_SQL = """
UPDATE "{schema}".actor_config
   SET queue = $2, updated_at = clock_timestamp()
 WHERE actor = $1
""".strip()


def _affected_count(status: str | None) -> int:
    """Row count from an asyncpg command-status tag (``"UPDATE 3"`` → 3)."""
    if not status:
        return 0
    return int(status.split()[-1])


@dataclass(frozen=True, slots=True)
class ActorQueueMoveResult:
    """Outcome of a ``move_actor_queue`` call.

    ``jobs_moved`` counts the actor's pending+scheduled rows rewritten onto
    the target queue by THIS call (the backlog that now drains through the
    target's consumers; a re-run after an aborted move counts only the
    remainder it moved itself). ``running_jobs_left`` counts the actor's
    running rows, which are deliberately untouched, each finishes on the
    worker that claimed it — except a ``wf`` flow root, which is never
    claimed and finishes when its run terminalizes — and a non-override row that
    instead re-pends (a failure
    retry, a lease/heartbeat reclaim, an operator retry) keeps its
    original queue label as an audit trail but is ROUTED, at dispatch, by
    the actor's current stored assignment: the tail drains through the
    target queue's consumers and never strands on the retired source
    queue. ``queues_row_carried`` is ``True`` only when the target queue
    had no row and inherited the source queue's mode, both concurrency caps,
    and pause; a configured target stands unchanged.

    ``pending_jobs_on_old_queue`` counts the actor's non-override pending
    rows still carrying the SOURCE queue label after the flip, the
    irreducible producer-side residual. The move deliberately does not
    chase these: a producer still running the old literal keeps placing
    rows there, and producer placement governs a never-claimed row's
    routing, so they stay served by the source queue's consumers. That
    trade-off is only safe while it is visible, because the operator's
    decision of when to stop consuming the retired queue depends on this
    count rather than on a guess.

    ``override_jobs_on_old_queue`` counts the actor's hot rows pinned to the
    source queue by a durable ``queue_override``. A move never rewrites or
    carries an override row; the operator retargets or clears them with
    ``taskq queues retarget-overrides`` before retiring the source queue.
    """

    actor: str
    from_queue: str
    to_queue: str
    jobs_moved: int
    running_jobs_left: int
    queues_row_carried: bool
    pending_jobs_on_old_queue: int = 0
    override_jobs_on_old_queue: int = 0


async def move_actor_queue(
    conn: ConnLike,
    actor: str,
    new_queue: str,
    *,
    schema: str = "taskq",
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> ActorQueueMoveResult:
    """Move an actor to a different queue in one operator action.

    This is the one-step replacement for the four-write lockstep (code
    literal + stored row + consumed-queue set + target ``queues`` row)
    whose fail-closed half refused worker boot mid-move. Three steps:

    * **The carry** commits first, on its own: the target queue's row
      inherits the source queue's ``mode``, ``max_concurrent``,
      ``max_concurrent_per_key``, and ``paused_at`` when (and only when) the
      target has no row, otherwise
      a round_robin queue's move silently degraded the actor to
      strict_fifo, dropped its cap, and a paused source resumed its work
      as it moved; a configured target is never overwritten, and the
      source queue's row is never touched (other actors may still live
      there). It runs before the drain because every drain batch publishes
      rows the target's consumers can claim the moment that batch commits:
      a worker polling between that commit and the flip must already find
      the inherited configuration, pause included, on the target. The
      write is idempotent (``ON CONFLICT DO NOTHING``), so a re-run after
      an aborted move is a no-op here.
    * **The backlog drain** then runs as bounded committed batches (the
      deregister force-drain doctrine: MATERIALIZED window CTE with a
      LIMIT, per-batch server-side ``statement_timeout`` with the sweeps'
      capture/restore discipline, termination on the WINDOW count so an
      EPQ drop cannot end it early). Each batch rewrites up to
      ``batch_size`` of the actor's own pending/scheduled rows onto the
      target queue, the actor predicate keeps a neighbor's rows on the
      source queue, so they drain through the target's consumers. Running
      rows are untouched: each finishes on the worker that claimed it, and
      a non-override row that instead re-pends keeps its original queue label as an
      audit trail but is routed at dispatch by the actor's CURRENT
      assignment (``taskq/backend/_dispatch_sql.py``'s routing contract:
      ``assignment_routed`` rows follow ``actor_config.queue``), so
      the running-job tail drains through the target's consumers too. A
      crash mid-drain leaves the carried row and the batches already
      committed as partial progress; a re-run continues where it stopped
      (the drain's queue predicate skips rows earlier batches moved, and
      the carry is a no-op the second time), and the abort itself is
      observable, the ``actor-queue-move-aborted`` event carries the
      committed-so-far count.
    * **The flip** lands in one final transaction: the assignment row is
      locked and validated first (``FOR UPDATE``), then the actor's
      EXCLUSIVE assignment advisory lock, then both queues' lifecycle
      locks in advisory-key order (the vacated queue EXCLUSIVE, the target
      SHARED — the one lock order every writer takes, so the flip can
      never hold an advisory lock while waiting for a row lock), the
      target's retirement is re-checked inside the transaction (a fresh
      read for ``READ COMMITTED`` callers, the committed-marker probe for
      snapshot-isolated ones, so a snapshot that predates a retirement
      cannot hide it), the actor's running count and the producer-side
      residual are read, and the stored assignment is rewritten. Capacity
      fields, ``max_attempts``/``retry_kind``, and metadata are untouched.
      The cron leader's fires follow the stored queue, so they land on the
      target from the flip on.

    The carry and the drain both land before the flip so a crash before it
    leaves a re-runnable state (the stored assignment still names the
    source queue, so a re-run re-carries, re-drains, and re-flips); a
    crash after the flip means the move was already complete. Any failure
    after the carry, the drain's own aborts (a per-batch
    ``statement_timeout``, a lost connection) and the flip's races alike,
    is re-raised after the ``actor-queue-move-aborted`` event logs the
    durable state: *actor*, *from_queue*, *to_queue*, *jobs_moved* (this
    call's committed count), *drain_batches* (committed drain batches),
    *queues_row_carried* (whether the target's queue row was carried
    over), and *error_class*. That progress is real:
    rows already on the target, and, when the target had no row, the
    configuration the carry gave it (pause included), so an abandoned move
    leaves the target held rather than quietly serving. The event and the
    typed ``QueueRetiringError``'s committed-progress fields are the
    operator's evidence that a re-run continues rather than restarts.
    Preflight refusals (unknown actor,
    same-queue no-op, invalid queue name) raise before any write and log
    nothing. Jobs a stale producer enqueues to the source queue after the
    flip are served by source-queue consumers (see the rolling-deploy note
    below), never stranded, and never served by the target's: producer
    placement governs a never-claimed row's routing, which is exactly what
    keeps the stray contract distinguishable from the re-pended tail's.

    Rolling deploys: run this before, during, or after deploying the
    matching ``@actor(queue=...)`` literal, in any order. At every
    intermediate state the stored row names one queue and a differing
    literal only logs ``actor-config-queue-override`` at boot, so workers
    on either side of the window boot, and the startup UPSERT preserves
    the stored assignment so neither side can undo the move. Keep workers
    consuming the source queue until every producer carries the new
    literal, then drop it.

    Raises :class:`ActorNotFoundError` when the actor has no stored row
    (nothing to move, a row only exists after a worker has synced it),
    :class:`ValueError` when *new_queue* equals the current assignment (a
    move onto itself is a no-op the operator should be told about, not
    silently executed), when *new_queue* is not a valid queue name (the
    same rule every producer's queue name follows), or when the assignment
    changed concurrently mid-move (a second operator's move or a
    deregister won the race). :class:`QueueRetiringError` refuses a retiring
    target before the carry or at the final flip; a placement-fence refusal
    during the drain can leave earlier batches committed and safe to re-run.
    """

    require_schema(schema)
    _validate_queue_name(new_queue)
    # LIMIT 0 would stall the drain forever; a zero statement_timeout
    # disables the batch's safety net outright (deregister's guards).
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)

    # Preflight, no lock: error precedence before any work, an unknown
    # actor must not drain zero rows and then fail confusingly at the flip.
    from_queue = await conn.fetchval(
        _MOVE_GET_ASSIGNMENT_SQL.format(schema=schema),
        actor,
    )
    if from_queue is None:
        raise ActorNotFoundError(actor)
    if new_queue == from_queue:
        raise ValueError(
            f"actor {actor!r} is already assigned to queue {new_queue!r}; "
            "a move onto the same queue is a no-op"
        )
    from asyncpg.exceptions import UndefinedColumnError

    try:
        async with conn.transaction():
            target_retiring_at = await conn.fetchval(
                _MOVE_SELECT_TARGET_RETIRING_AT_SQL.format(schema=schema), new_queue
            )
    except UndefinedColumnError:
        # Pre-01.00.61_02 schema: retirement does not exist yet, so the
        # preflight and final flip have no visible fence to read.
        target_retiring_at = None
    if target_retiring_at is not None:
        if not await snapshot_isolated(conn):
            raise QueueRetiringError(new_queue)
        # A fixed snapshot can still show a retirement that a committed
        # unretire already cleared. Use the committed marker for this early
        # refusal too; the final flip repeats it under the lifecycle locks.
        # This preflight probe only avoids partial progress, so a retirement
        # that commits after it is still caught by that final locked proof.
        from asyncpg.exceptions import UndefinedTableError

        try:
            committed_retiring = await committed_retiring_queue(conn, [new_queue], schema=schema)
        except UndefinedTableError:
            # Pre-01.00.61_03 schema: the visible read is the best proof.
            committed_retiring = new_queue
        if committed_retiring is not None:
            raise QueueRetiringError(new_queue)

    # The carry, the drain, and the flip run under one abort reporter: every
    # failure after the first committed write leaves durable partial progress
    # (the carry and each drain batch commit on their own; a flip failure
    # rolls back only the flip). The structured event and a translated
    # QueueRetiringError's committed-progress fields carry that state so a
    # re-run continues rather than restarts. The preflight refusals above raised before any
    # write, so they correctly never reach this handler.
    jobs_moved = 0
    drain_batches = 0
    # False until Step 1's carry commits a target queue row, so an abort
    # during the carry itself reports no row carried.
    queues_row_carried = False
    try:
        # Step 1, the carry: the target inherits the source's dispatch
        # configuration before the drain publishes the first claimable row
        # onto it (see _MOVE_CARRY_QUEUE_ROW_SQL).
        carry_status = await conn.execute(
            _MOVE_CARRY_QUEUE_ROW_SQL.format(schema=schema),
            from_queue,
            new_queue,
        )
        queues_row_carried = _affected_count(carry_status) > 0
        if queues_row_carried:
            # The carry commits a queue-state write outside the queue-ops
            # module; workers holding the target's pre-carry state would keep
            # polling it on the old defaults until their TTL expired.
            # lazy-imported so taskq.testing stays free of transitive asyncpg
            # imports.
            from taskq.backend._dispatch import invalidate_queue_state_caches

            invalidate_queue_state_caches()

        # Step 2, the bounded backlog drain.
        while True:
            try:
                async with bounded_batch_gucs(
                    conn, statement_timeout_ms=statement_timeout_ms, statement_count=1
                ):
                    row = await conn.fetchrow(
                        _MOVE_BACKLOG_BATCH_SQL.format(schema=schema),
                        actor,
                        from_queue,
                        new_queue,
                        batch_size,
                    )
            except Exception as exc:
                translated = queue_retiring_error_from(
                    exc,
                    queue=new_queue,
                    committed_rows=jobs_moved,
                    committed_batches=drain_batches,
                    queues_row_carried=queues_row_carried,
                )
                if translated is not None:
                    raise translated from exc
                raise
            matched = int(row["matched_count"]) if row is not None else 0
            # Affected rows only, an epq-dropped row is never reported as moved.
            jobs_moved += int(row["moved_count"]) if row is not None else 0
            if matched > 0:
                drain_batches += 1
            if matched < batch_size:
                break

        # Step 3, the flip, in one transaction.
        async with conn.transaction():
            # The one lock order every writer takes: the actor_config row
            # lock first (R_ac), then the actor-scoped EXCLUSIVE assignment
            # lock (L_a), then both endpoint queues' lifecycle locks (L_q,
            # the vacated queue EXCLUSIVE and the destination SHARED, in
            # hashtextextended order). The assignment row is locked and
            # validated BEFORE any advisory lock so the flip can never hold
            # a queue lock while waiting for an actor_config row a peer
            # writer (boot sync, a raw UPDATE) holds; the marker trigger's
            # own lock requests inside the UPDATE below are re-entrant
            # under these pre-acquisitions, zero-wait.
            locked_from: str | None = await conn.fetchval(
                _MOVE_LOCK_ASSIGNMENT_SQL.format(schema=schema),
                actor,
            )
            if locked_from is None:
                # The concurrent-delete race (a deregister won between the
                # preflight and this lock), same handling as deregister's
                # DELETE-zero-rows case.
                raise ActorNotFoundError(actor)
            if locked_from != from_queue:
                detail = (
                    "the same move completed concurrently"
                    if locked_from == new_queue
                    else f"it now names {locked_from!r}"
                )
                raise ValueError(
                    f"actor {actor!r}'s assignment changed while the move was "
                    f"draining ({detail}); re-run against the current assignment"
                )
            await conn.execute(
                ACTOR_ASSIGNMENT_LOCK_SQL,
                actor_assignment_lock_key(schema, actor),
            )
            await conn.execute(QUEUE_RETIREMENT_LOCKS_SQL, schema, [from_queue], [new_queue])
            try:
                async with conn.transaction():
                    locked_retiring_at = await conn.fetchval(
                        _MOVE_SELECT_TARGET_RETIRING_AT_SQL.format(schema=schema),
                        new_queue,
                    )
            except UndefinedColumnError:
                locked_retiring_at = None
            if await snapshot_isolated(conn):
                # The caller's fixed snapshot can hide a retirement that
                # committed after it began (the read above cannot see it)
                # and can equally show one a committed unretire already
                # cleared, so the committed-marker probe decides instead,
                # the database fence trigger's own split. A unique-index
                # conflict is checked against committed rows, not the
                # caller's snapshot.
                # Why: imported here rather than at module level so
                # importing taskq.worker stays asyncpg-free (the
                # lean-import invariant); the probe's degradation is this
                # flip's only driver dependency.
                from asyncpg.exceptions import UndefinedTableError

                try:
                    committed_retiring = await committed_retiring_queue(
                        conn, [new_queue], schema=schema
                    )
                except UndefinedTableError:
                    # Pre-01.00.61_03 schema: no marker to probe; the read
                    # above is the best fence that schema can offer.
                    committed_retiring = None
                if committed_retiring is not None:
                    raise QueueRetiringError(
                        new_queue,
                        committed_rows=jobs_moved,
                        committed_batches=drain_batches,
                        queues_row_carried=queues_row_carried,
                    )
            elif locked_retiring_at is not None:
                # READ COMMITTED: the read above is a fresh statement read
                # taken while holding the target queue's lifecycle lock.
                raise QueueRetiringError(
                    new_queue,
                    committed_rows=jobs_moved,
                    committed_batches=drain_batches,
                    queues_row_carried=queues_row_carried,
                )

            running_left = await conn.fetchval(
                _MOVE_COUNT_RUNNING_SQL.format(schema=schema),
                actor,
            )

            residual_on_old = await conn.fetchval(
                _MOVE_COUNT_PENDING_ON_OLD_QUEUE_SQL.format(schema=schema),
                actor,
                from_queue,
            )

            override_on_old = await conn.fetchval(
                _MOVE_COUNT_OVERRIDE_ON_OLD_QUEUE_SQL.format(schema=schema),
                actor,
                from_queue,
            )

            await conn.execute(
                _MOVE_SET_ASSIGNMENT_SQL.format(schema=schema),
                actor,
                new_queue,
            )
    except BaseException as exc:
        # Log-then-reraise, never swallow: the count names writes that are
        # already committed and that the raised exception cannot carry.
        # error_class only (not the message): the exception text leaves the
        # trust boundary for whatever telemetry backend is configured, and
        # asyncpg str() appends the server's detail quoting row values.
        logger.error(
            "actor-queue-move-aborted",
            actor=actor,
            from_queue=from_queue,
            to_queue=new_queue,
            jobs_moved=jobs_moved,
            drain_batches=drain_batches,
            queues_row_carried=queues_row_carried,
            error_class=type(exc).__name__,
        )
        raise

    return ActorQueueMoveResult(
        actor=actor,
        from_queue=from_queue,
        to_queue=new_queue,
        jobs_moved=jobs_moved,
        running_jobs_left=int(running_left or 0),
        queues_row_carried=queues_row_carried,
        pending_jobs_on_old_queue=int(residual_on_old or 0),
        override_jobs_on_old_queue=int(override_on_old or 0),
    )


# ── deregister_actor ────────────────────────────────────────────────────

_RUNNING_STATUS: str = "running"

_DEREGISTER_CHECK_ACTOR_EXISTS_SQL = """
SELECT 1 FROM "{schema}".actor_config WHERE actor = $1
""".strip()

_DEREGISTER_CHECK_ACTIVE_JOBS_SQL = """
SELECT status, count(*) AS cnt
  FROM "{schema}".jobs
 WHERE actor = $1 AND status = ANY($2::"{schema}".job_status[])
 GROUP BY status
""".strip()

_DEREGISTER_CHECK_ACTIVE_WORKFLOW_JOBS_SQL = """
SELECT status, count(*) AS cnt
  FROM "{schema}".jobs
 WHERE actor = $1
   AND status = ANY($2::"{schema}".job_status[])
   AND {workflow_excluded}
 GROUP BY status
""".strip().replace("{workflow_excluded}", WORKFLOW_CANCEL_EXCLUDED_ROW_SQL)

_DEREGISTER_CHECK_SCHEDULES_SQL = """
SELECT id::text FROM "{schema}".cron_schedules
 WHERE actor = $1 AND enabled = true
""".strip()

# The window CTE plus an id-restricted UPDATE over it (the same shape
# backend/_cancel_bulk.py's two drains use, and for the same reason): the CTE
# fixes which batch-sized set of rows this pass may touch, the repeated status
# predicate on the target re-evaluates rows concurrently modified since the
# snapshot (epq-safe), and the pre-cancel status comes out of the UPDATE's own
# OLD row, the row version the lock actually handed the write. materialized is
# essential: without it the planner may inline the LIMIT-ed matching CTE into
# the UPDATE as a nested loop and update more rows than the LIMIT admits.
# `j.id = ANY (<array>)` is a RESTRICTION clause on jobs alone, which the
# planner answers with one primary-key probe per id (measured on a 50k-row
# jobs table with a 1000-row batch: 9.7 ms); spelling the id correspondence as
# `FROM matching WHERE j.id = matching.id` makes it a JOIN qualifier instead,
# and at that size the planner picks a Seq Scan of jobs hash-joined against the
# batch (16.8 ms, and the scan cost tracks the table rather than the batch), so
# every batch re-visits the whole table. The final SELECT aggregates from both
# CTEs so the same statement returns the window count (``matched_count``) as
# well as the affected rows, the drain terminates on the window count, never
# the affected count, which an epq drop shorts while matching rows remain
# beyond the window.
_DEREGISTER_CANCEL_PENDING_SQL = (
    """
WITH matching AS MATERIALIZED (
    SELECT id
      FROM "{schema}".jobs
     WHERE actor = $1
       AND status IN ('pending', 'scheduled')
       AND NOT {workflow_excluded}
     ORDER BY id
     LIMIT $2
),
batch_ids AS MATERIALIZED (
    SELECT array_agg(id) AS ids
    FROM matching
),
cancelled AS (
    UPDATE "{schema}".jobs AS j
       SET status = 'cancelled',
           finished_at = clock_timestamp(),
           error_class = '{actor_deregistered_class}',
           error_message = 'Job cancelled by actor deregistration (force=True)',
           -- Remove any held emit-width reservation in the same winning
           -- terminal write.
           metadata = j.metadata - 'wf_emit_reservation'
     WHERE j.id = ANY ((SELECT ids FROM batch_ids)::uuid[])
       AND j.status IN ('pending', 'scheduled')
       AND NOT {workflow_excluded}
    -- OLD is the locked row as the UPDATE found it, so prev_status is the
    -- status the deregistration actually replaced. Reading it off the
    -- matching CTE's snapshot would report the status the row carried before
    -- a concurrent wake/re-pend committed, until the row lock is re-read
    -- under READ COMMITTED.
    RETURNING j.id, OLD.status AS prev_status
)
SELECT
    (SELECT count(*)::int FROM matching) AS matched_count,
    (SELECT count(*)::int FROM cancelled) AS cancelled_directly,
    (SELECT array_agg(id ORDER BY id) FROM cancelled) AS cancelled_ids,
    (SELECT array_agg(prev_status ORDER BY id) FROM cancelled) AS cancelled_prev_statuses
""".strip()
    .replace("{actor_deregistered_class}", ERROR_CLASS_ACTOR_DEREGISTERED)
    .replace("{workflow_excluded}", WORKFLOW_CANCEL_EXCLUDED_ROW_SQL)
)

# A deregistration disable is operator intent (the CLI/admin action), so the
# rows carry disabled_by='operator': the ownership marker the worker's startup
# registration pass reads to never revert a deliberate disable. See
# worker/_bootstrap.py for the re-enable rules.
_DEREGISTER_DISABLE_SCHEDULES_SQL = """
UPDATE "{schema}".cron_schedules
   SET enabled = false, disabled_by = 'operator'
 WHERE actor = $1 AND enabled = true
""".strip()

_DEREGISTER_DELETE_ACTOR_CONFIG_SQL = """
DELETE FROM "{schema}".actor_config WHERE actor = $1
RETURNING queue
""".strip()

# Level 3 of the one lock order on the purge path: the queues row lock,
# taken BEFORE the actor DELETE's statement trigger requests the queue's
# lifecycle advisory lock. retire_queue takes this same row-then-advisory
# order (its upsert locks the row, the queue sync trigger takes the
# advisory lock), so the purge can never hold the advisory lock while
# waiting for the row lock a concurrent retirement already holds.
_DEREGISTER_LOCK_QUEUE_ROW_SQL = """
SELECT name FROM "{schema}".queues WHERE name = $1 FOR UPDATE
""".strip()

# The jobs guard exists because jobs.actor/jobs.queue are plain text with no
# FK: jobs enqueued to unregistered actors (an expected state, the CLI warns
# about them) are invisible to the actor_config-only guard, yet still depend
# on the queue row's max_concurrent cap and dispatch mode. A missing row
# means uncapped + strict_fifo, so purging under them silently changes both.
# Hot override rows pinned to the queue (any status, including terminal rows
# an operator can retry) and active non-override rows effectively routed there
# are also blockers: deleting the queue row would silently discard its
# retirement state and future retry targeting.
_DEREGISTER_PURGE_QUEUE_SQL = """
DELETE FROM "{schema}".queues
 WHERE name = $1
   AND NOT EXISTS (
       SELECT 1 FROM "{schema}".actor_config WHERE queue = $1
   )
   AND NOT EXISTS (
       SELECT 1 FROM "{schema}".jobs AS j
        WHERE j.queue_override = $1
   )
   AND NOT EXISTS (
       SELECT 1 FROM "{schema}".jobs AS j
         LEFT JOIN "{schema}".actor_config AS ac ON ac.actor = j.actor
        WHERE j.queue_override IS NULL
          AND j.status = ANY($2::"{schema}".job_status[])
          AND {effective_routing_queue} = $1
   )
RETURNING name
""".strip().replace("{effective_routing_queue}", effective_routing_queue_sql("j", "ac"))

_DEREGISTER_COUNT_TERMINAL_SQL = """
SELECT count(*) FROM "{schema}".jobs
 WHERE actor = $1 AND status = ANY($2::"{schema}".job_status[])
""".strip()


async def _finalize_deregister(
    conn: ConnLike,
    actor: str,
    *,
    purge_queue: bool,
    schema: str,
) -> tuple[str, int, bool]:
    """Delete the ``actor_config`` row and gather the tail of the result.

    Runs inside the caller's transaction: the DELETE with its
    ``ActorNotFoundError``-on-zero-rows race handling, the terminal-history
    count, and the optional queue purge, each an individually bounded
    statement, so the whole tail fits one small transaction however large
    the actor's backlog was.

    On the purge path the locks follow the one total order every writer
    takes: the ``actor_config`` row lock (R_ac, an explicit
    ``SELECT ... FOR UPDATE`` that also resolves the queue to purge and
    races the concurrent-delete check up front), the actor's EXCLUSIVE
    assignment advisory lock (L_a), the ``queues`` row lock (R_q, only when
    the row exists), and only then the DELETE — whose statement trigger
    requests L_a and the queue's EXCLUSIVE lifecycle lock (L_q) re-entrantly
    under the pre-acquisitions. The purge itself runs only when the level-3
    row lock actually found a row: a queue row that appears concurrently
    after that read is not ours to purge, and chasing it would take R_q
    after L_q, inverting against ``retire_queue``.
    """
    queue_name: str | None = None
    locked_queue_row: asyncpg.Record | None = None
    if purge_queue:
        # R_ac first: lock the assignment row, resolve the purged queue, and
        # raise the concurrent-delete race before any advisory lock is taken.
        locked_queue: str | None = await conn.fetchval(
            _MOVE_LOCK_ASSIGNMENT_SQL.format(schema=schema),
            actor,
        )
        if locked_queue is None:
            raise ActorNotFoundError(actor)
        # L_a: the actor's whole assignment stream, through commit.
        await conn.execute(
            ACTOR_ASSIGNMENT_LOCK_SQL,
            actor_assignment_lock_key(schema, actor),
        )
        # R_q: the queue row, when it exists, before the DELETE's trigger
        # takes the queue's lifecycle advisory lock.
        locked_queue_row = await conn.fetchrow(
            _DEREGISTER_LOCK_QUEUE_ROW_SQL.format(schema=schema),
            locked_queue,
        )
        queue_name = locked_queue

    deleted_rows = await conn.fetch(
        _DEREGISTER_DELETE_ACTOR_CONFIG_SQL.format(schema=schema),
        actor,
    )
    if not deleted_rows:
        # Handles the concurrent-delete race: under read committed, a
        # concurrent transaction could delete the row between our
        # preflight check and this DELETE.
        raise ActorNotFoundError(actor)

    if not purge_queue:
        queue_name = str(deleted_rows[0]["queue"])
    assert (
        queue_name is not None
    )  # Why: one of the two branches above always assigns it; narrows the Optional for pyright.

    terminal_count = await conn.fetchval(
        _DEREGISTER_COUNT_TERMINAL_SQL.format(schema=schema),
        actor,
        list(TERMINAL_STATUSES),
    )

    queue_purged = False
    if purge_queue and locked_queue_row is not None:
        # Only when the level-3 row lock found the queues row: the DELETE
        # below re-enters that held row lock, never taking it after the
        # lifecycle advisory lock the DELETE's own trigger just took.
        purged_name = await conn.fetchval(
            _DEREGISTER_PURGE_QUEUE_SQL.format(schema=schema),
            queue_name,
            list(ACTIVE_STATUSES),
        )
        queue_purged = purged_name is not None

    return queue_name, int(terminal_count or 0), queue_purged


async def deregister_actor(
    conn: ConnLike,
    actor: str,
    *,
    force: bool = False,
    purge_queue: bool = False,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    schema: str = "taskq",
) -> DeregisterResult:
    """Deregister an actor: delete its ``actor_config`` row with safety checks.

    **Default (force=False):**
      1. Refuse if any non-terminal jobs (pending/scheduled/running) reference
         the actor, raises :class:`ActorHasActiveJobsError`.
      2. Refuse if any enabled cron schedules reference the actor, raises
         :class:`ActorHasEnabledSchedulesError`.
      3. Delete the ``actor_config`` row.
      4. Optionally purge the orphaned queue (if ``purge_queue=True``, no
          other ``actor_config`` row assigns the queue, no hot job carries
          ``queue_override`` pointing at it in any status, and no pending,
          scheduled, or running non-override job is effectively routed to it;
          ``jobs.actor`` and ``jobs.queue`` are plain text with no FK, so jobs
          enqueued to unregistered actors are invisible to the
          actor_config-only guard).

    **force=True:**
      1. Refuse if any active workflow graph nodes or ``__flow__`` roots
         reference the actor, raising :class:`ActorHasActiveJobsError`
         with ``workflow_jobs=True`` (workflow runs must be cancelled via
         ``cancel_workflow_run`` or ``taskq flows cancel``).
      2. Refuse if any remaining running jobs reference the actor, raising
         :class:`ActorHasActiveJobsError`.
      3. Cancel non-workflow (and post-terminal-effect) pending/scheduled
         jobs for this actor.
      4. Re-verify no active workflow jobs arrived mid-drain, then disable
         enabled cron schedules for this actor.
      5. Delete the ``actor_config`` row.
      6. Optionally purge the orphaned queue (same guards as above: no
         actor assignment, no hot override row pointing at it, and no pending,
         scheduled, or running non-override row effectively routed to it).

    Terminal job history is never deleted or modified. With ``force=False``
    the whole operation runs inside a single ``conn.transaction()`` block;
    with ``force=True`` the cancel drains as bounded committed batches
    (``batch_size`` driving rows per transaction, each carrying a
    server-side ``statement_timeout`` bound with ``SET LOCAL`` semantics ,
    the same capture/restore discipline the maintenance sweeps use)
    followed by one final transaction for the schedule disable, the
    delete, the terminal count, and the optional purge, so a mid-drain
    failure leaves the batches already committed as partial progress, and
    a re-run continues where it stopped (the cancel's EPQ predicates skip
    the rows earlier batches already cancelled). The drain terminates on
    the WINDOW count the driving statement returns from its own
    MATERIALIZED ``matching`` CTE, never the UPDATE's affected-row count:
    an EPQ drop (a dispatcher claiming a windowed row between the
    statement's snapshot and its row lock) shorts the affected count
    while matching rows remain beyond the window, and terminating on it
    would delete the ``actor_config`` row with uncancelled pending jobs
    still stranded against it. ``jobs_cancelled`` counts only affected
    rows. If the actor has no stored ``actor_config`` row, raises
    :class:`ActorNotFoundError`.

    .. warning::
       **Concurrent enqueue / dispatch race (TOCTOU).** The transaction
       uses READ COMMITTED isolation. Callers must quiesce the actor first
      , stop enqueuing, disable cron schedules, and wait for running jobs
       to reach a terminal state, before calling deregister.

       **Concurrent worker startup (sync_actor_config)** can re-create the
       ``actor_config`` row after this function returns, with capacity fields
       reset to ``@actor(...)`` defaults. Stop all workers for this actor
       before calling deregister.

        A job dispatched between the running check and the cancel UPDATE
        (force=True) will be left running with no ``actor_config`` row.
        When its lock expires, the leader sweep's retry branch returns it
        to **pending** with a short backoff (only jobs with no attempts
        remaining, or a cancel request still in flight, transition to a
        terminal crashed/cancelled state). Because dispatch candidates
        are drawn from ``actor_config``, that pending job is then
        stranded: it is never dispatched while the actor stays
        unregistered, and the leader's stranded-jobs detector warns about
        it on its interval. If the actor name is ever re-registered
        (e.g. a redeploy reintroduces it), the stranded job silently
        dispatches against the new code, cancel or retry it manually if
        that is not wanted.

       A cron schedule that fires between the disable UPDATE and the
       ``actor_config`` DELETE will enqueue a job that can never be
       dispatched (same stranding as enqueue-during-deregister).

       Concurrent deregistration of the last two actors sharing a queue
       may leave the queue row orphaned (both transactions see the
       other's ``actor_config`` row as still present under READ
       COMMITTED). The queue can be manually deleted if needed.
    """
    require_schema(schema)
    # LIMIT 0 is a legal rowless query that would otherwise stall the
    # force drain forever (an empty window never falls below it); a zero
    # statement_timeout disables the batch's safety net outright.
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)

    # Actor-exists check first, as its own statement on the caller's
    # connection, ActorNotFoundError takes precedence over all other
    # checks so callers don't get misleading errors for actors that are
    # already deregistered but have stranded jobs.
    exists = await conn.fetchval(
        _DEREGISTER_CHECK_ACTOR_EXISTS_SQL.format(schema=schema),
        actor,
    )
    if not exists:
        raise ActorNotFoundError(actor)

    if not force:
        # Every statement in this branch is small and bounded, one
        # transaction keeps the refusal checks and the delete atomic.
        async with conn.transaction():
            active_rows = await conn.fetch(
                _DEREGISTER_CHECK_ACTIVE_JOBS_SQL.format(schema=schema),
                actor,
                list(ACTIVE_STATUSES),
            )
            if active_rows:
                status_counts: dict[str, int] = {
                    str(row["status"]): int(row["cnt"]) for row in active_rows
                }
                active_count = sum(status_counts.values())
                raise ActorHasActiveJobsError(actor, active_count, status_counts)

            schedule_rows = await conn.fetch(
                _DEREGISTER_CHECK_SCHEDULES_SQL.format(schema=schema),
                actor,
            )
            if schedule_rows:
                schedule_ids = [row["id"] for row in schedule_rows]
                raise ActorHasEnabledSchedulesError(actor, schedule_ids)

            schedules_disabled = 0
            jobs_cancelled = 0
            queue_name, terminal_count, queue_purged = await _finalize_deregister(
                conn, actor, purge_queue=purge_queue, schema=schema
            )
    else:
        # Workflow graph nodes and __flow__ roots belong to cancel_workflow_run
        # (never generic force-deregistration), so check them BEFORE generic
        # running jobs: a running workflow node must report workflow_jobs=True
        # and direct operators to cancel_workflow_run rather than cancel_job.
        workflow_rows = await conn.fetch(
            _DEREGISTER_CHECK_ACTIVE_WORKFLOW_JOBS_SQL.format(schema=schema),
            actor,
            list(ACTIVE_STATUSES),
        )
        if workflow_rows:
            wf_counts: dict[str, int] = {
                str(row["status"]): int(row["cnt"]) for row in workflow_rows
            }
            wf_active_count = sum(wf_counts.values())
            raise ActorHasActiveJobsError(
                actor, wf_active_count, wf_counts, force=True, workflow_jobs=True
            )

        running_rows = await conn.fetch(
            _DEREGISTER_CHECK_ACTIVE_JOBS_SQL.format(schema=schema),
            actor,
            [_RUNNING_STATUS],
        )
        if running_rows:
            running_counts: dict[str, int] = {
                str(row["status"]): int(row["cnt"]) for row in running_rows
            }
            active_count = sum(running_counts.values())
            raise ActorHasActiveJobsError(actor, active_count, running_counts, force=True)

        # Bounded drain: each batch commits its driving UPDATE plus the
        # state_change events describing it, so no transaction holds row
        # locks on more than batch_size jobs, and each batch carries a
        # server-side statement_timeout (SET LOCAL semantics, the sweeps'
        # capture/restore discipline) so the event INSERT-to-COMMIT span
        # is enforced, not merely hoped, inside the
        # RECLAIM_EVENT_VISIBILITY_DELAY margin. Termination keys on the
        # window count the statement returns from its own materialized
        # matching CTE, never the UPDATE's affected-row count, which an
        # epq drop (a dispatcher claiming a windowed row mid-statement)
        # shorts while matching rows remain beyond the window. The
        # affected count drives only jobs_cancelled, so an epq-dropped
        # row is never reported as cancelled.
        event_batch_sql = INSERT_EVENTS_DETAIL_BATCH_SQL.format(schema=schema)
        jobs_cancelled = 0
        while True:
            # The driving UPDATE plus one batched event INSERT size the
            # batch's cumulative transaction_timeout.
            async with bounded_batch_gucs(
                conn, statement_timeout_ms=statement_timeout_ms, statement_count=2
            ):
                row = await conn.fetchrow(
                    _DEREGISTER_CANCEL_PENDING_SQL.format(schema=schema),
                    actor,
                    batch_size,
                )
                count = int(row["cancelled_directly"]) if row is not None else 0
                if row is not None and count:
                    batch_ids: list[UUID] = list(row["cancelled_ids"] or [])
                    prev_statuses: dict[UUID, str] = dict(
                        zip(batch_ids, list(row["cancelled_prev_statuses"] or []), strict=True)
                    )
                    await conn.execute(
                        event_batch_sql,
                        batch_ids,
                        [
                            jsonb_param(
                                {
                                    # The row's real prior status, not a
                                    # 'pending_or_scheduled' placeholder ,
                                    # same contract as _cancel_bulk.py.
                                    "from_state": prev_statuses[jid],
                                    "to_state": "cancelled",
                                    "reason": "actor_deregistered",
                                }
                            )
                            for jid in batch_ids
                        ],
                        "state_change",
                    )
                    # Counted only now, after the batch's event write
                    # succeeded: an aborted batch contributes no phantom
                    # cancellations.
                    jobs_cancelled += count
            matched_count = int(row["matched_count"]) if row is not None else 0
            if matched_count < batch_size:
                break

        async with conn.transaction():
            # Re-verify no workflow graph/root rows arrived mid-drain before
            # deleting actor_config or disabling schedules.
            workflow_rows = await conn.fetch(
                _DEREGISTER_CHECK_ACTIVE_WORKFLOW_JOBS_SQL.format(schema=schema),
                actor,
                list(ACTIVE_STATUSES),
            )
            if workflow_rows:
                wf_counts = {str(row["status"]): int(row["cnt"]) for row in workflow_rows}
                raise ActorHasActiveJobsError(
                    actor,
                    sum(wf_counts.values()),
                    wf_counts,
                    force=True,
                    workflow_jobs=True,
                )
            disable_result = await conn.execute(
                _DEREGISTER_DISABLE_SCHEDULES_SQL.format(schema=schema),
                actor,
            )
            schedules_disabled = int(disable_result.split()[-1]) if disable_result else 0
            queue_name, terminal_count, queue_purged = await _finalize_deregister(
                conn, actor, purge_queue=purge_queue, schema=schema
            )

    if queue_purged:
        # Deleting the row restores the queue's default mode; lazy-imported so
        # taskq.testing stays free of transitive asyncpg imports.
        from taskq.backend._dispatch import invalidate_queue_state_caches

        invalidate_queue_state_caches()

    return DeregisterResult(
        actor=actor,
        queue=queue_name,
        actor_config_deleted=True,
        schedules_disabled=schedules_disabled,
        jobs_cancelled=jobs_cancelled,
        terminal_jobs_remaining=terminal_count,
        queue_purged=queue_purged,
    )
