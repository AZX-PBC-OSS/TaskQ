"""Driver-free value types, lock identity, and the bounded status reads for queue retirement.

The operator surface in :mod:`taskq.worker.queue_ops` and the in-memory
parity helpers under :mod:`taskq.testing` both return and consume the value
types below. They live in this small driver-free module so the testing
package can import them without pulling ``asyncpg`` through the operator
surface's backend imports. The grouped retirement-status read lives here
for the mirror-image boundary: the admin web package and doctor must not
import the worker package just to read retirement state.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, cast

from taskq.backend._protocol import (
    ConnLike,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy would drift from the reservation-namespace ban it encodes.
)
from taskq.backend._txn_gucs import bounded_batch_gucs
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import (
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    require_schema,
    validate_positive,
)
from taskq.exceptions import QueueRetiringError

if TYPE_CHECKING:
    import asyncpg

__all__ = [
    "ACTOR_ASSIGNMENT_LOCK_SQL",
    "ACTOR_ASSIGNMENT_SHARED_LOCKS_SQL",
    "ACTOR_ASSIGNMENT_SHARED_LOCK_SQL",
    "QUEUE_RETIREMENT_BLOCKER_CAP",
    "QUEUE_RETIREMENT_LOCKS_SQL",
    "QUEUE_RETIREMENT_LOCK_SQL",
    "QUEUE_RETIREMENT_SHARED_LOCK_SQL",
    "OverrideRetargetResult",
    "QueueRetirementStatus",
    "actor_assignment_lock_key",
    "actor_queue_move_lock_key",
    "actor_queue_move_target_lock_key",
    "normalize_status_queue_filter",
    "queue_retirement_lock_key",
    "queue_retirement_status",
    "queue_retirement_statuses",
    "queue_retiring_error_from",
    "retiring_queue_from_detail",
    "validate_retarget_arguments",
]

QUEUE_RETIREMENT_BLOCKER_CAP: Final[int] = 1000
"""Default per-category row cap for a bounded queue-retirement status read.

Each blocker category stops counting at ``cap + 1`` rows, which is enough to
prove that a category is non-empty (and therefore that the queue is not safe
to stop consuming) without scanning an arbitrarily deep backlog. The reported
category value is clamped to ``cap`` and flagged ``capped``; a reported
``blocking == 0`` remains exact because the probe reads one row past the cap.
"""

QUEUE_RETIREMENT_LOCK_SQL: Final[str] = (
    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))"
)
"""Transaction-scoped advisory lock serializing placement and queue lifecycle.

Retirement writes and ``move_actor_queue``'s final assignment flip take the
lock exclusively; the jobs placement-fence trigger takes its shared twin on
the same key. An accepted but uncommitted placement therefore finishes before
retirement can mark the queue, and a placement that arrives after retirement
waits and then reads the committed fence. The queue row may not exist yet, so
an advisory lock keyed by schema and queue name is the serialization point all
flows can always take. Operator locks are held only for the short
preflight/flip transaction, never across a backlog drain.
"""

QUEUE_RETIREMENT_SHARED_LOCK_SQL: Final[str] = (
    "SELECT pg_catalog.pg_advisory_xact_lock_shared(pg_catalog.hashtextextended($1, 0))"
)
"""Transaction-scoped shared advisory lock held across a placement preflight.

Callers whose effective target depends on actor assignment take this before
reading retirement state and hold it through the insert, so retirement cannot
move the target between the check and the write.
"""

QUEUE_RETIREMENT_LOCKS_SQL: Final[str] = """\
SELECT CASE WHEN k.exclusive
            THEN pg_catalog.pg_advisory_xact_lock(
                     pg_catalog.hashtextextended(k.key, 0))
            ELSE pg_catalog.pg_advisory_xact_lock_shared(
                     pg_catalog.hashtextextended(k.key, 0))
       END
  FROM (
      SELECT pg_catalog.format('taskq:queue_retirement:%s:%s', $1::text, q) AS key,
             true AS exclusive
        FROM unnest($2::text[]) AS q
      UNION ALL
      SELECT pg_catalog.format('taskq:queue_retirement:%s:%s', $1::text, q), false
        FROM unnest($3::text[]) AS q
  ) AS k
 ORDER BY pg_catalog.hashtextextended(k.key, 0), k.key, k.exclusive
""".strip()
"""Batch queue-lifecycle advisory locks in the one global order.

Every writer takes its row locks (actor_config, queues, jobs, and
dead_letter_entries) before the actor-scoped and then the queue-lifecycle
advisory locks; the jobs fence triggers and the bulk DLQ redrive's
hot-source FOR UPDATE both follow that row-before-advisory order.

$2 names the queues to lock EXCLUSIVELY, $3 the queues to lock SHAREDLY
(either may be empty). Both ride one statement whose rows are sorted by
``hashtextextended(key, 0)`` - the total order every queue-lifecycle
acquirer uses, for BOTH modes, because PostgreSQL's lock-manager FIFO
fairness queues a later SHARED request behind an already-waiting EXCLUSIVE
one and out-of-order shared acquisitions could otherwise close a cycle
with ``retire_queue`` and ``move_actor_queue``. The sort sits below the
projection, so the lock calls execute in sorted order. Python callers
pre-acquire through this statement so the re-entrant requests the
``actor_config`` fence triggers make inside their writes are zero-wait.
"""

ACTOR_ASSIGNMENT_LOCK_SQL: Final[str] = (
    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))"
)
"""Transaction-scoped actor-scoped assignment advisory lock, EXCLUSIVE.

Every writer that creates, moves, or removes an actor's assignment holds
this through commit (the ``actor_config`` fence triggers take it
themselves), so a reader holding the SHARED twin freezes the actor's whole
assignment stream - including a proved absence - across its proof and
write.
"""

ACTOR_ASSIGNMENT_SHARED_LOCK_SQL: Final[str] = (
    "SELECT pg_catalog.pg_advisory_xact_lock_shared(pg_catalog.hashtextextended($1, 0))"
)
"""The SHARED twin of :data:`ACTOR_ASSIGNMENT_LOCK_SQL`, for resolving readers."""

ACTOR_ASSIGNMENT_SHARED_LOCKS_SQL: Final[str] = """\
SELECT pg_catalog.pg_advisory_xact_lock_shared(
           pg_catalog.hashtextextended(
               pg_catalog.format('taskq:actor_assignment:%s:%s', $1::text, a), 0))
  FROM unnest($2::text[]) AS a
""".strip()
"""Batch actor-scoped SHARED assignment locks, one statement.

$2 must already be sorted in ascending ``COLLATE "C"`` order (Python's
``sorted`` over the actor names - UTF-8 codepoint order): ``unnest``
emits the array in order, so the locks are acquired in the one global
actor order the EXCLUSIVE writers (the ``actor_config`` fence triggers,
``move_actor_queue``, ``deregister_actor``) use.
"""


def queue_retirement_lock_key(schema: str, queue: str) -> str:
    """The advisory-lock key for one schema's queue lifecycle."""
    return f"taskq:queue_retirement:{schema}:{queue}"


def actor_assignment_lock_key(schema: str, actor: str) -> str:
    """The advisory-lock key for one schema's actor assignment stream."""
    return f"taskq:actor_assignment:{schema}:{actor}"


def actor_queue_move_lock_key(schema: str, actor: str) -> str:
    """The advisory-lock key serializing one actor's queue moves.

    Distinct from :func:`actor_assignment_lock_key` so a long-lived move lock
    never collides with or inverts the short flip lock order, and never blocks
    dispatch, enqueue, or worker boot.
    """
    return f"taskq:actor_queue_move:{schema}:{actor}"


def actor_queue_move_target_lock_key(schema: str, queue: str) -> str:
    """The advisory-lock key marking one queue as an in-flight move's target.

    A move holds it SHARED from its carry to its assignment flip, so the
    configuration its committed drain batches rely on cannot be removed
    mid-move; a deregistration's queue purge takes the EXCLUSIVE twin for its
    removal decision, and refuses the purge piece when a move holds the slot.
    Distinct from :func:`queue_retirement_lock_key` so placements and
    retirements never contend with it, and shared between moves so concurrent
    moves onto one queue do not serialize.
    """
    return f"taskq:actor_queue_move_target:{schema}:{queue}"


_RETIRING_QUEUE_DETAIL_RE: Final[re.Pattern[str]] = re.compile(
    r"queue: ([A-Za-z0-9_][A-Za-z0-9_.-]*)"
)
"""Fullmatch read of the fence's structured queue channel.

The queue token accepts exactly the charset every enqueue path validates,
mirroring the exclusion-detail oracle's parse discipline, so a value that
does not match refuses attribution instead of naming the wrong queue.
"""


def normalize_status_queue_filter(queues: Sequence[str] | None) -> list[str] | None:
    """Validate and deduplicate the optional queue filter of a status read."""
    if queues is None:
        return None
    if isinstance(queues, (str, bytes)):
        msg = "queues must be a sequence of queue names, not a single string"
        raise ValueError(msg)
    names = list(dict.fromkeys(queues))
    for name in names:
        _validate_queue_name(name)
    return names


def retiring_queue_from_detail(exc: BaseException) -> str | None:
    """The queue named by the placement fence's structured DETAIL, if any.

    The ``01.00.61_13`` fence raises its refusal with
    ``DETAIL = 'queue: <name>'`` - a machine-readable field the trigger
    sets, never the human-facing message prose - so a caller can attribute
    the queue the trigger *actually proved*, which an assignment created
    or moved after the caller's own selection can have moved off the
    stored label. The value is accepted only when it matches the
    queue-name charset every enqueue path validates, so an exotic raw-SQL
    label yields ``None`` and the caller keeps its own attribution.
    """
    detail = str(getattr(exc, "detail", "") or "")
    matched = _RETIRING_QUEUE_DETAIL_RE.fullmatch(detail)
    if matched is None:
        return None
    return matched.group(1)


def queue_retiring_error_from(
    exc: BaseException,
    *,
    queue: str | None = None,
    committed_rows: int = 0,
    committed_batches: int = 0,
    queues_row_carried: bool = False,
) -> QueueRetiringError | None:
    """Translate a placement-fence check violation into QueueRetiringError.

    The trigger's constraint name is the only signal read; server message text
    is never parsed. Callers that know the target queue pass it so the typed
    error attributes it; otherwise the bounded trigger message is carried.
    The single-row write paths that need the fence's own - possibly
    discovered - target attribute it with :func:`retiring_queue_from_detail`
    before falling back here; a multi-row operator verb (an override clear)
    deliberately leaves the attribution unset, so this helper never reads
    the detail channel. The optional committed-progress fields forward the
    mid-run counts a bounded operator verb already committed when its batch
    triggered the refusal, so the typed error a caller catches distinguishes
    a resumable partial run from a zero-write preflight refusal.
    """
    if getattr(exc, "constraint_name", None) != QueueRetiringError.constraint_name:
        return None
    if queue is not None:
        if committed_rows or committed_batches or queues_row_carried:
            return QueueRetiringError(
                queue,
                committed_rows=committed_rows,
                committed_batches=committed_batches,
                queues_row_carried=queues_row_carried,
            )
        return QueueRetiringError(queue)
    if committed_rows or committed_batches or queues_row_carried:
        return QueueRetiringError(
            message=str(getattr(exc, "message", exc)),
            committed_rows=committed_rows,
            committed_batches=committed_batches,
            queues_row_carried=queues_row_carried,
        )
    return QueueRetiringError(message=str(getattr(exc, "message", exc)))


def validate_retarget_arguments(
    *,
    from_queue: str,
    to_queue: str | None,
    clear: bool,
    batch_size: int,
    statement_timeout_ms: int,
) -> None:
    """Validate an override-retarget request before any database work."""
    _validate_queue_name(from_queue)
    if not isinstance(clear, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: public operator boundary; an untyped truthy value must not silently select clear mode.
        msg = "clear must be a boolean"
        raise ValueError(msg)
    if clear and to_queue is not None:
        msg = "pass either to_queue or clear=True, not both"
        raise ValueError(msg)
    if not clear and to_queue is None:
        msg = "pass to_queue or clear=True"
        raise ValueError(msg)
    if to_queue is not None:
        _validate_queue_name(to_queue)
        if to_queue == from_queue:
            msg = (
                f"from_queue and to_queue are both {from_queue!r}; "
                "retargeting a queue onto itself is a no-op"
            )
            raise ValueError(msg)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)


@dataclass(frozen=True, slots=True)
class QueueRetirementStatus:
    """Bounded retirement-readiness report for one queue.

    Every count category is independently capped at ``queue_retirement``'s
    ``cap``. ``blocking`` sums the disjoint blocker classes: actor
    assignments, every hot override row (pending/scheduled, running, and
    operator-retryable terminal), non-override producer strays, and
    pending/scheduled non-override assignment-routed rows whose actor still
    routes to this queue. ``active_routed_rows`` is the wider live-routing total (all
    pending/scheduled/running rows whose shared effective routing target is
    this queue, overrides included) for operator context and is not added to
    ``blocking`` a second time.
    """

    queue: str
    retiring_at: datetime | None
    actor_assignments: int
    override_pending_scheduled: int
    override_running: int
    override_terminal_retryable: int
    producer_pending_scheduled: int
    assignment_pending_scheduled: int
    assignment_running: int
    active_routed_rows: int
    capped: bool = False

    @property
    def override_rows(self) -> int:
        """Every hot override row pinned to this queue, in any status."""
        return (
            self.override_pending_scheduled
            + self.override_running
            + self.override_terminal_retryable
        )

    @property
    def blocking(self) -> int:
        """Blocker rows and actor assignments still preventing consumer stop."""
        return (
            self.actor_assignments
            + self.override_pending_scheduled
            + self.override_running
            + self.override_terminal_retryable
            + self.producer_pending_scheduled
            + self.assignment_pending_scheduled
        )

    @property
    def safe_to_stop_consumers(self) -> bool:
        """True only for a retiring queue whose bounded proof found zero
        blockers: an open queue with zero blockers is still accepting new
        placements, so stopping its consumers would strand them."""
        return self.retiring_at is not None and self.blocking == 0


@dataclass(frozen=True, slots=True)
class OverrideRetargetResult:
    """Outcome of one bounded ``retarget_queue_overrides`` run.

    ``taken`` counts the rows matched by every processed batch window,
    ``retargeted`` counts the rows actually updated (an EPQ-dropped row is
    taken but not retargeted), ``remaining`` counts rows still carrying the
    source override after the run (clamped to the blocker cap), and ``batches``
    counts the non-empty batch windows that committed.
    """

    from_queue: str
    to_queue: str | None
    cleared: bool
    taken: int
    retargeted: int
    remaining: int
    batches: int


# The shared status SQL core: one bounded read shape backs both the grouped
# read and the single-queue wrapper. Each category is a `LIMIT cap + 1`
# probe under the caller's statement timeout, so a deep backlog costs at most
# cap + 1 index entries per category while `blocking == 0` stays exact.
_RETIREMENT_STATUS_COUNT_FIELDS: tuple[str, ...] = (
    "actor_assignments",
    "override_pending_scheduled",
    "override_running",
    "override_terminal_retryable",
    "producer_pending_scheduled",
    "assignment_pending_scheduled",
    "assignment_running",
    "active_routed_rows",
)


def _render_retirement_status_sql(*, schema: str) -> str:
    """Render the grouped status read over the bound target-name array."""
    targets = (
        "SELECT r.name AS name, q.retiring_at AS retiring_at "
        "FROM unnest($1::text[]) AS r(name) "
        'LEFT JOIN "{schema}".queues AS q ON q.name = r.name'
    ).replace("{schema}", schema)
    # The bound target array gives every queue-keyed jobs arm an index-level
    # access condition; s.name then attributes the row to this target. Each
    # union arm is independently capped so the outer cap never requires an
    # unbounded scan of another arm. Every queue-keyed arm also ORDER BYs its
    # serving index's own keys, so the ordered index path wins at the cap: a
    # seq scan's LIMIT early-stop model looks cheapest to the planner exactly
    # when the queue's rows are concentrated in other shapes (the
    # retiring-queue shape: terminal history here, a deep producer or routed
    # backlog elsewhere), and then it walks the whole heap rejecting rows. The
    # override arms order by (queue_override, status, id) - every key of
    # jobs_queue_override_status_idx (01.00.61_16). The bound keys fold to
    # constants per probe, so the residual id order is what makes the ORDER
    # BY non-vacuous: without it a single-status probe's order folds away
    # entirely and the planner may pick a cheap scan of the wider population
    # (the global running rows, say) that filters past the cap. For the same
    # reason override_running binds its single status as a one-element array
    # (a ScalarArrayOp the planner cannot fold into an equality). The
    # unpinned arms - pending over jobs_unpinned_queue_backlog_idx
    # (01.00.61_14), running over jobs_unpinned_queue_running_idx
    # (01.00.61_17) - order by (assignment_routed, id), the residual keys
    # after the queue equality. An id-ordered override probe over jobs_pkey
    # would walk it rejecting rows of every other status, the original
    # defect, so no order rides the primary key.
    body = (
        "WITH targets AS (__TARGETS__) "
        "SELECT s.name AS queue, s.retiring_at AS retiring_at, "
        "(SELECT count(*)::int FROM (SELECT 1 FROM "
        '"{schema}".actor_config AS ac WHERE ac.queue = s.name '
        "LIMIT __CAP_LIMIT__) AS bounded) AS actor_assignments, "
        "(SELECT count(*)::int FROM (SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue_override = s.name '
        "AND j.queue_override IS NOT NULL "
        "AND j.status IN ('pending', 'scheduled') "
        "ORDER BY j.queue_override, j.status, j.id LIMIT __CAP_LIMIT__) AS bounded) AS override_pending_scheduled, "
        "(SELECT count(*)::int FROM (SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue_override = s.name '
        "AND j.queue_override IS NOT NULL "
        "AND j.status = ANY(ARRAY['running']::\"{schema}\".job_status[]) "
        "ORDER BY j.queue_override, j.status, j.id LIMIT __CAP_LIMIT__) AS bounded) AS override_running, "
        "(SELECT count(*)::int FROM (SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue_override = s.name '
        "AND j.queue_override IS NOT NULL "
        'AND j.status = ANY(__TERMINAL_BIND__::"{schema}".job_status[]) '
        "ORDER BY j.queue_override, j.status, j.id LIMIT __CAP_LIMIT__) AS bounded) AS override_terminal_retryable, "
        "(SELECT count(*)::int FROM (SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue = ANY(ARRAY[s.name]::text[]) '
        "AND j.queue_override IS NULL AND NOT j.assignment_routed "
        "AND j.status IN ('pending', 'scheduled') "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) AS bounded) AS producer_pending_scheduled, "
        "(SELECT count(*)::int FROM ("
        "(SELECT 1 FROM "
        '"{schema}".actor_config AS ac '
        'CROSS JOIN LATERAL (SELECT 1 FROM "{schema}".jobs AS j '
        "WHERE j.actor = ac.actor AND j.assignment_routed "
        "AND j.queue_override IS NULL AND j.status IN ('pending', 'scheduled') "
        "LIMIT __CAP_LIMIT__) AS j WHERE ac.queue = s.name) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j LEFT JOIN "{schema}".actor_config AS ac '
        "ON ac.actor = j.actor WHERE j.queue = ANY(ARRAY[s.name]::text[]) "
        "AND j.assignment_routed AND j.queue_override IS NULL AND ac.actor IS NULL "
        "AND j.status IN ('pending', 'scheduled') "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) "
        "LIMIT __CAP_LIMIT__) AS bounded) AS assignment_pending_scheduled, "
        "(SELECT count(*)::int FROM ("
        "(SELECT 1 FROM "
        '"{schema}".actor_config AS ac '
        'CROSS JOIN LATERAL (SELECT 1 FROM "{schema}".jobs AS j '
        "WHERE j.actor = ac.actor AND j.assignment_routed "
        "AND j.queue_override IS NULL AND j.status = 'running' "
        "LIMIT __CAP_LIMIT__) AS j WHERE ac.queue = s.name) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j LEFT JOIN "{schema}".actor_config AS ac '
        "ON ac.actor = j.actor WHERE j.queue = ANY(ARRAY[s.name]::text[]) "
        "AND j.assignment_routed AND j.queue_override IS NULL AND ac.actor IS NULL "
        "AND j.status = 'running' "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) "
        "LIMIT __CAP_LIMIT__) AS bounded) AS assignment_running, "
        "(SELECT count(*)::int FROM ("
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue_override = s.name '
        "AND j.queue_override IS NOT NULL "
        "AND j.status IN ('pending', 'scheduled', 'running') "
        "ORDER BY j.queue_override, j.status, j.id LIMIT __CAP_LIMIT__) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue = ANY(ARRAY[s.name]::text[]) '
        "AND j.queue_override IS NULL AND NOT j.assignment_routed "
        "AND j.status IN ('pending', 'scheduled') "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j WHERE j.queue = ANY(ARRAY[s.name]::text[]) '
        "AND j.queue_override IS NULL AND NOT j.assignment_routed "
        "AND j.status = 'running' "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".actor_config AS ac '
        'CROSS JOIN LATERAL (SELECT 1 FROM "{schema}".jobs AS j '
        "WHERE j.actor = ac.actor AND j.assignment_routed "
        "AND j.queue_override IS NULL "
        "AND j.status IN ('pending', 'scheduled') "
        "LIMIT __CAP_LIMIT__) AS j WHERE ac.queue = s.name) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".actor_config AS ac '
        'CROSS JOIN LATERAL (SELECT 1 FROM "{schema}".jobs AS j '
        "WHERE j.actor = ac.actor AND j.assignment_routed "
        "AND j.queue_override IS NULL "
        "AND j.status = 'running' "
        "LIMIT __CAP_LIMIT__) AS j WHERE ac.queue = s.name) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j LEFT JOIN "{schema}".actor_config AS ac '
        "ON ac.actor = j.actor WHERE j.queue = ANY(ARRAY[s.name]::text[]) "
        "AND j.assignment_routed AND j.queue_override IS NULL AND ac.actor IS NULL "
        "AND j.status IN ('pending', 'scheduled') "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) "
        "UNION ALL "
        "(SELECT 1 FROM "
        '"{schema}".jobs AS j LEFT JOIN "{schema}".actor_config AS ac '
        "ON ac.actor = j.actor WHERE j.queue = ANY(ARRAY[s.name]::text[]) "
        "AND j.assignment_routed AND j.queue_override IS NULL AND ac.actor IS NULL "
        "AND j.status = 'running' "
        "ORDER BY j.assignment_routed, j.id LIMIT __CAP_LIMIT__) "
        "LIMIT __CAP_LIMIT__) AS bounded) AS active_routed_rows "
        "FROM targets AS s ORDER BY s.name"
    )
    return (
        body.replace("__TARGETS__", targets)
        .replace("{schema}", schema)
        .replace("__CAP_LIMIT__", "$2")
        .replace("__TERMINAL_BIND__", "$3")
        .replace(
            "j.queue = ANY(ARRAY[s.name]::text[])",
            "(j.queue = ANY($1::text[]) AND j.queue = s.name)",
        )
    )


def _bounded_count(record: asyncpg.Record, field: str, cap: int) -> tuple[int, bool]:
    raw = int(cast("int", record[field]) or 0)
    return (cap, True) if raw > cap else (raw, False)


def _status_from_record(record: asyncpg.Record, *, cap: int) -> QueueRetirementStatus:
    counts: dict[str, int] = {}
    capped = False
    for field in _RETIREMENT_STATUS_COUNT_FIELDS:
        value, field_capped = _bounded_count(record, field, cap)
        counts[field] = value
        capped = capped or field_capped
    return QueueRetirementStatus(
        queue=cast("str", record["queue"]),
        retiring_at=cast("datetime | None", record["retiring_at"]),
        actor_assignments=counts["actor_assignments"],
        override_pending_scheduled=counts["override_pending_scheduled"],
        override_running=counts["override_running"],
        override_terminal_retryable=counts["override_terminal_retryable"],
        producer_pending_scheduled=counts["producer_pending_scheduled"],
        assignment_pending_scheduled=counts["assignment_pending_scheduled"],
        assignment_running=counts["assignment_running"],
        active_routed_rows=counts["active_routed_rows"],
        capped=capped,
    )


async def queue_retirement_statuses(
    conn: ConnLike,
    queues: Sequence[str] | None = None,
    *,
    schema: str = "taskq",
    cap: int = QUEUE_RETIREMENT_BLOCKER_CAP,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> dict[str, QueueRetirementStatus]:
    """Bounded retirement-status reads for a queue set or every retiring queue.

    ``queues=None`` reports every stored queue with ``retiring_at`` set;
    an explicit sequence reports exactly those queues (including absent ones,
    which read as never-retiring with their current live counts). All counts
    arrive in one grouped SQL statement after at most one constant target-list
    read, so the query count does not grow with the number of queues. Archived
    rows are excluded: only ``jobs`` is read.
    """
    require_schema(schema)
    validate_positive("cap", cap)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    names = normalize_status_queue_filter(queues)
    if names is not None and not names:
        return {}
    fetch_limit = cap + 1
    sql = _render_retirement_status_sql(schema=schema)
    async with bounded_batch_gucs(
        conn,
        statement_timeout_ms=statement_timeout_ms,
        statement_count=2 if names is None else 1,
    ):
        if names is None:
            target_rows = await conn.fetch(
                f'SELECT name FROM "{schema}".queues WHERE retiring_at IS NOT NULL ORDER BY name'  # noqa: S608  # Why: schema is validated above; no values are interpolated.
            )
            names = [cast("str", row["name"]) for row in target_rows]
            if not names:
                return {}
        rows = await conn.fetch(sql, names, fetch_limit, list(TERMINAL_STATUSES))
    return {cast("str", row["queue"]): _status_from_record(row, cap=cap) for row in rows}


async def queue_retirement_status(
    conn: ConnLike,
    queue: str,
    *,
    schema: str = "taskq",
    cap: int = QUEUE_RETIREMENT_BLOCKER_CAP,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> QueueRetirementStatus:
    """Bounded retirement-status read for one queue (the grouped read's wrapper)."""
    require_schema(schema)
    _validate_queue_name(queue)
    statuses = await queue_retirement_statuses(
        conn,
        [queue],
        schema=schema,
        cap=cap,
        statement_timeout_ms=statement_timeout_ms,
    )
    return statuses[queue]
