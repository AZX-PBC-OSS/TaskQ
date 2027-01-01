"""Operator surface for reading and configuring `{schema}.queues` rows.

The `queues` table drives five features that are otherwise unreachable:

* ``mode`` selects the dispatch ordering. It defaults to ``strict_fifo``,
  and round-robin fairness engages only when it is ``round_robin`` -- so
  a job's ``fairness_key`` is carried through the dispatch CTE and then
  discarded unless a row here says otherwise.
* ``max_concurrent`` is the per-queue leased-slot concurrency cap, read by
  every worker at startup and re-read live on each queue-control
  notification (see ``taskq.worker.queue_caps``), so setting or clearing it
  reaches a running fleet without a restart.
* ``max_concurrent_per_key`` is the per-partition budget of a round-robin
  queue: how many leased slots one fairness-key partition (tenant) may hold
  at once. It is only representable together with ``mode = 'round_robin'``
  (the table's ``queues_partition_cap_requires_round_robin`` check and this
  module's mode switch enforce the pair), and it is read by admission, never
  by a per-job write.
* ``paused_at`` stops new claims on the queue without touching the jobs
  already running (``NULL`` = running, non-``NULL`` = paused since that
  instant). The dispatch statement reads the column itself, so a pause is
  honoured by the next round in every worker whether or not its listener
  heard the queue-control notification.
* ``retiring_at`` fences new job placements into the queue while existing
  rows drain (``NULL`` = accepting placements, non-``NULL`` = retiring since
  that instant). The placement fence reads the column under READ COMMITTED
  and its transactionally synchronized marker under snapshot isolation, so
  retirement holds for raw SQL and rolling-deploy writers too.

Pause scope, stated honestly: it gates the **fleet dispatch path**. Work
claimed through :meth:`Backend.dispatch_batch` -- an ordinary worker's
round, and a workflow node executed by the fleet
(``taskq.workflows.run(..., execute=False)``) -- honours it. The default
in-process workflow driver (``taskq.workflows.run(..., execute=True)``)
claims its nodes directly in-process and does **not** read
``queues.paused_at``, so a DAG run on the in-process driver keeps
advancing while its queue is paused. Gating that path is a product
decision about mid-DAG pause semantics, not an oversight.

No migration seeds this table and no bootstrap step creates rows; the actor
queue move separately carries an existing row to its target, and actor
deregistration can purge an orphaned row. Before this module the only
documented remedy was raw SQL, and the form the docs gave --
``UPDATE "taskq".queues SET mode = 'round_robin' WHERE name = 'x'`` --
silently affects **zero rows** when the row does not exist, which it
never does by default. That is why configuring fairness appeared to
succeed and then did nothing.

:func:`set_queue_mode`, :func:`set_queue_max_concurrent`,
:func:`set_queue_paused` and :func:`set_queue_retiring` therefore UPSERT
rather than UPDATE, so configuring a queue works on a fresh deployment.

:func:`set_queue_max_concurrent_per_key` is the deliberate exception: a
per-partition budget only means anything on a queue that already exists in
``round_robin`` mode, so it updates that row and never invents one. A queue
with no row runs strict FIFO with no cap, which is exactly the state a
clear-on-absent call asks for.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, cast
from uuid import UUID

from taskq.backend._dispatch import (
    set_queue_max_concurrent as _set_queue_max_concurrent_sql,
)
from taskq.backend._dispatch import (
    set_queue_max_concurrent_per_key as _set_queue_max_concurrent_per_key_sql,
)
from taskq.backend._dispatch import (
    set_queue_mode as _set_queue_mode_sql,
)
from taskq.backend._dispatch import (
    set_queue_paused as _set_queue_paused_sql,
)
from taskq.backend._dispatch import (
    set_queue_retiring as _set_queue_retiring_sql,
)
from taskq.backend._fence_probes import (
    committed_assignment_exists,
    committed_retiring_queue,
    snapshot_isolated,
    stable_current_assignment,
)
from taskq.backend._protocol import (
    DEFAULT_QUEUE_MODE,
    QUEUE_MODES,
    ConnLike,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy here would drift from the reservation-namespace ban it encodes
)
from taskq.backend._sql import WAKE_NOTIFY_QUEUES_SQL, WAKE_NOTIFY_SQL
from taskq.backend._txn_gucs import bounded_batch_gucs
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    wake_channel,
)
from taskq.exceptions import (
    QueueRetirementBlockedError,
    QueueRetirementSchemaError,
    QueueRetiringError,
)
from taskq.obs import get_logger
from taskq.queue_retirement import (
    ACTOR_ASSIGNMENT_SHARED_LOCKS_SQL,
    QUEUE_RETIREMENT_BLOCKER_CAP,
    QUEUE_RETIREMENT_LOCKS_SQL,
    OverrideRetargetResult,
    QueueRetirementStatus,
    queue_retirement_status,
    queue_retirement_statuses,
    queue_retiring_error_from,
    validate_retarget_arguments,
)

if TYPE_CHECKING:
    import asyncpg

logger = get_logger(__name__)

__all__ = [
    "DEFAULT_QUEUE_MODE",
    "QUEUE_MODES",
    "QUEUE_RETIREMENT_BLOCKER_CAP",
    "OverrideRetargetResult",
    "QueueRetirementStatus",
    "QueueRow",
    "get_queue",
    "list_queues",
    "queue_retirement_status",
    "queue_retirement_statuses",
    "retarget_queue_overrides",
    "retire_queue",
    "set_queue_max_concurrent",
    "set_queue_max_concurrent_per_key",
    "set_queue_mode",
    "set_queue_paused",
    "set_queue_retiring",
    "unretire_queue",
]

# ``DEFAULT_QUEUE_MODE`` and ``QUEUE_MODES`` are re-exported from
# taskq.backend._protocol, where the QueueMode Literal lives, so the write
# validation, the CLI's mode help and the type cannot drift apart.


@dataclass(frozen=True, slots=True)
class QueueRow:
    """One stored `{schema}.queues` row.

    ``max_concurrent_per_key`` is the queue's per-partition budget (NULL when
    the queue has none); ``retiring_at`` is the retirement instant (NULL when
    the queue still accepts placements). Both are trailing defaulted fields so
    positional constructions written against the earlier row keep compiling.
    """

    name: str
    mode: str
    max_concurrent: int | None
    paused_at: datetime | None
    max_concurrent_per_key: int | None = None
    retiring_at: datetime | None = None


_QUEUE_SELECT_COLS = "name, mode, max_concurrent, paused_at, max_concurrent_per_key, retiring_at"


def _absent_queue_view(name: str) -> QueueRow:
    """The view of a queue that has no stored row: the table's defaults."""
    return QueueRow(
        name=name,
        mode=DEFAULT_QUEUE_MODE,
        max_concurrent=None,
        paused_at=None,
        max_concurrent_per_key=None,
        retiring_at=None,
    )


def _row_view(record: "asyncpg.Record") -> QueueRow:
    """Build a :class:`QueueRow` from a fetched record (never aliased)."""
    return QueueRow(
        name=cast("str", record["name"]),
        mode=cast("str", record["mode"]),
        max_concurrent=cast("int | None", record["max_concurrent"]),
        paused_at=cast("datetime | None", record["paused_at"]),
        max_concurrent_per_key=cast("int | None", record["max_concurrent_per_key"]),
        retiring_at=cast("datetime | None", record["retiring_at"]),
    )


def _check_schema(schema: str) -> None:
    if not _IDENT_RE.match(schema):
        msg = f"invalid schema name: {schema!r}"
        raise ValueError(msg)


def _check_queue_name(name: str) -> None:
    """Reject a name the rest of TaskQ would reject, before the UPSERT.

    These upserts are the only write path in TaskQ that can put an
    arbitrary operator-supplied string into ``queues.name``; every other
    producer of a queue name goes through :data:`QueueName`. An
    unvalidated ":" name is inert rather than exploitable today -- the
    cap bootstrap matches ``WHERE name = any($1)`` against the validated
    ``settings.queues`` -- but it stores a row that can never match
    anything, which is a trap for whoever finds it later.
    """
    _validate_queue_name(name)


async def list_queues(conn: ConnLike, *, schema: str = "taskq") -> list[QueueRow]:
    """Every stored queue row, ordered by name."""
    _check_schema(schema)
    rows = await conn.fetch(
        f'SELECT {_QUEUE_SELECT_COLS} FROM "{schema}".queues ORDER BY name'  # noqa: S608  # Why: schema validated against _IDENT_RE above and double-quoted; no user values interpolated.
    )
    return [_row_view(r) for r in rows]


async def get_queue(conn: ConnLike, name: str, *, schema: str = "taskq") -> QueueRow | None:
    """One stored queue row, or ``None`` when the queue has never been configured.

    ``None`` is not "the queue does not exist" -- queues are implicit, created
    by enqueueing onto them. It means the queue runs on the defaults
    (``strict_fifo``, no concurrency cap, neither paused nor retiring).
    """
    _check_schema(schema)
    row = await conn.fetchrow(
        f'SELECT {_QUEUE_SELECT_COLS} FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: schema validated against _IDENT_RE above and double-quoted; name is $1-bound.
        name,
    )
    if row is None:
        return None
    return _row_view(row)


async def set_queue_mode(
    conn: ConnLike, name: str, mode: str, *, schema: str = "taskq"
) -> QueueRow:
    """Set a queue's dispatch ordering mode, creating the row if absent.

    UPSERT, not UPDATE: a plain UPDATE is a silent no-op on a fresh
    deployment, because nothing in TaskQ ever inserts a `queues` row.

    Raises :class:`ValueError` when the queue still carries a
    ``max_concurrent_per_key`` cap and the requested mode is ``strict_fifo``:
    a per-partition budget only binds under round-robin dispatch, so the cap
    must be cleared first. The cap is never cleared on the caller's behalf.
    """
    row = await _set_queue_mode_sql(conn, name, mode, schema=schema)
    return _row_view(row)


async def set_queue_max_concurrent(
    conn: ConnLike,
    name: str,
    max_concurrent: int | None,
    *,
    schema: str = "taskq",
    if_unset: bool = False,
) -> QueueRow:
    """Set (or clear, with ``None``) a queue's leased-slot concurrency cap.

    ``None`` is the uncapped state; a 0 "emergency drain" belongs to
    ``actor_config.max_concurrent`` (per-actor), which legitimately allows
    it, so the backend helper rejects ``0`` before the table's CHECK would
    answer with a raw asyncpg ``CheckViolationError``.

    Pass ``if_unset=True`` for race-free seeding when absent or currently
    ``NULL``: inserts or populates ``max_concurrent`` whenever the row is
    absent or currently ``NULL`` (including a previously cleared unlimited
    row), while preserving any existing non-``NULL`` cap. Syncs slots against
    the actual stored cap when seeded and warns on drift when an existing
    non-``NULL`` cap differs. ``if_unset=True`` with ``max_concurrent=None``
    raises :class:`ValueError`.

    The backend helper owns the whole write
    (``taskq.backend._dispatch.set_queue_max_concurrent``): the ``queues``
    row and the queue's slot bucket in one transaction, the name rule, the
    cap guard, and the process cache invalidation. The cap is enforced from
    the slot rows themselves, so it also binds a worker whose registered
    reservation still carries the old slot count.
    """
    row = await _set_queue_max_concurrent_sql(
        conn, name, max_concurrent, schema=schema, if_unset=if_unset
    )
    return _row_view(row)


async def set_queue_max_concurrent_per_key(
    conn: ConnLike,
    name: str,
    max_concurrent_per_key: int | None,
    *,
    schema: str = "taskq",
) -> QueueRow:
    """Set (or clear, with ``None``) a queue's per-partition concurrency cap.

    The cap bounds how many leased slots one fairness-key partition (tenant)
    of a round-robin queue may hold at once; ``None`` removes the bound. It is
    not a queue-wide cap: ``max_concurrent`` stays the row's own budget, and a
    partition cap above it simply never binds.

    A non-``None`` cap is only admissible on a queue that already has a
    ``queues`` row in ``round_robin`` mode; an absent queue runs strict FIFO by
    default, where fairness keys are inert. Raises :class:`ValueError` for
    that case, for a value outside ``1..MAX_QUEUE_MAX_CONCURRENT``, and for a
    ``bool`` (which would otherwise pass an ``isinstance(..., int)`` check).

    Clearing on a queue with no row is an idempotent no-op that creates
    nothing: the queue already runs on the defaults, and a fabricated row
    would report a configuration nobody made. The returned row is then the
    default view (``strict_fifo``, no caps, not paused).

    The backend helper owns the write
    (``taskq.backend._dispatch.set_queue_max_concurrent_per_key``): the name
    rule, the cap domain, the round-robin requirement enforced by the write
    itself, and the process cache invalidation. A cap change owns no slot
    bucket here; partition buckets are materialised lazily by admission.
    """
    row = await _set_queue_max_concurrent_per_key_sql(
        conn, name, max_concurrent_per_key, schema=schema
    )
    return _absent_queue_view(name) if row is None else _row_view(row)


async def set_queue_paused(
    conn: ConnLike, name: str, paused: bool, *, schema: str = "taskq"
) -> QueueRow:
    """Pause (or resume) a queue, creating the row if absent.

    Pause stops **new claims** only: jobs already running keep their lease,
    finish normally, and record their outcomes. Cron keeps firing and
    advancing schedules onto a paused queue (the fire path is a producer, not
    a claim), so a paused queue's backlog can still grow while it is paused --
    deliberately, an operator pausing a queue to protect a downstream system
    wants the upstream work preserved, not dropped.

    "New claims" means the fleet dispatch path: an ordinary worker round and
    a workflow node the fleet executes (``execute=False``) both claim through
    ``dispatch_batch`` and both honour this. The default in-process workflow
    driver (``execute=True``) claims its nodes itself and does not read the
    column - see the module docstring.

    A repeated pause keeps the original instant, so the pause age the admin UI
    and ``taskq.queue.paused_age_seconds`` report never resets under a
    controller that re-asserts the state; a resume clears it. A pause is
    honoured on the next dispatch round even without a notification, because
    the claim statement reads the column. A resume wakes listening workers
    immediately; if that notification is missed, a warm all-paused cache can
    withhold the queue until its 30-second TTL forces an authoritative re-read.
    """
    _check_schema(schema)
    _check_queue_name(name)
    # The backend helper owns the UPSERT, the name rule and the process cache
    # invalidation (taskq.backend._dispatch.set_queue_paused), so the CLI,
    # the admin UI and the protocol seam all write one shape of row and none
    # of them can forget to empty its own dispatch loop's cache.
    row = await _set_queue_paused_sql(conn, name, paused, schema=schema)
    return _row_view(row)


async def set_queue_retiring(
    conn: ConnLike, name: str, retiring: bool, *, schema: str = "taskq"
) -> QueueRow:
    """Mark a queue retiring (or clear its retirement), creating the row if absent.

    Retirement closes new placements into the queue while existing rows drain.
    The database placement fence trigger enforces it for every insert and
    queue/queue_override update, including raw SQL; re-pend updates that do not
    touch those columns keep succeeding. A repeated retirement preserves the
    original instant; unretiring clears it.

    This is the low-level marker write. Operator code should normally call
    :func:`retire_queue`, which also refuses while actors remain assigned
    and on schemas without the assignment fence (it refuses here too when
    the schema predates ``retiring_at`` itself, so migrate before marking).
    """
    _check_schema(schema)
    _check_queue_name(name)
    row = await _set_queue_retiring_sql(conn, name, retiring, schema=schema)
    return _row_view(row)


# ── queue retirement lifecycle and override retargeting ─────────────────


async def retire_queue(conn: ConnLike, name: str, *, schema: str = "taskq") -> QueueRow:
    """Mark a queue retiring after proving no actor is still assigned there.

    The proof needs the ``01.00.61_12`` assignment fence and refuses with
    :class:`QueueRetirementSchemaError` on a schema without it: the fence's
    trigger is what serializes every ``actor_config`` writer with the queue
    lifecycle lock, and its marker table is what gives a snapshot-isolated
    caller a committed-state probe. On the rolling-deploy pre-phase schema
    the previous release's boot sync takes no lifecycle lock, so its
    uncommitted assignment INSERT is invisible to any count the schema can
    offer and neither writer waits for the other. A guard that cannot prove
    must refuse rather than retire on a visible count.

    An early actor-assignment read refuses a ``READ COMMITTED`` caller before
    any write. A snapshot-isolated caller instead defers both the early and
    in-transaction visible counts to the committed-marker proof, because its
    visible assignment may already have moved away. The retiring write takes
    the queue-lifecycle advisory lock through its queue sync trigger, and the
    in-transaction proof splits by the caller's isolation,
    the database fence trigger's own split: a ``READ COMMITTED`` caller's
    count is a fresh statement read under that lock and is authoritative,
    while a ``REPEATABLE READ`` or ``SERIALIZABLE`` caller's count reads the
    transaction's fixed snapshot and can miss an assignment committed after
    it, so the count is backed by a committed-state probe of the
    assignment-fence marker (a unique-index conflict is checked against
    committed rows, not the caller's snapshot). ``actor_assignments``
    reports the visible count, and at least one when only the committed
    probe found the assignment - the lower bound a snapshot-isolated caller
    can prove. Taking the queue row lock before the advisory lock also
    matches raw SQL retirement writers. A repeated retirement preserves the
    original ``retiring_at`` instant; ``unretire_queue`` clears it.

    A ``READ COMMITTED`` caller that proves ``assigned_count == 0`` under
    the exclusive lifecycle lock also self-heals a stale assignment marker
    (the row a snapshot-isolated assignment removal left behind, which its
    own trigger run could not safely delete). Least privilege follows from
    the DELETE: a retirement role needs ``DELETE`` on
    ``queue_assignment_fences`` in addition to ``INSERT`` (the
    snapshot-isolated probes) - PostgreSQL privilege-checks the statement
    even when no stale row exists.
    """
    _check_schema(schema)
    _check_queue_name(name)
    # The assignment fence is the proof's enforcement, so its absence is a
    # refusal before any write: the pre-fence schema (the rolling-deploy pre
    # window) offers no serialization with the previous release's unlocked
    # boot writers. to_regclass is privilege-blind (it resolves through the
    # catalogs, not the table), so the gate demands no marker-table grant.
    fence_present = await conn.fetchval(
        "SELECT to_regclass($1) IS NOT NULL",
        f'"{schema}"."queue_assignment_fences"',
    )
    if not fence_present:
        raise QueueRetirementSchemaError(name, schema=schema)
    assigned_sql = f'SELECT count(*)::int FROM "{schema}".actor_config WHERE queue = $1'  # noqa: S608  # Why: schema validated above; queue is $1-bound.
    assigned = await conn.fetchval(assigned_sql, name)
    assigned_count = int(assigned or 0)
    if assigned_count > 0 and not await snapshot_isolated(conn):
        raise QueueRetirementBlockedError(name, assigned_count)
    async with conn.transaction():
        row = await _set_queue_retiring_sql(conn, name, True, schema=schema)
        assigned = await conn.fetchval(assigned_sql, name)
        assigned_count = int(assigned or 0)
        if not await snapshot_isolated(conn):
            if assigned_count > 0:
                raise QueueRetirementBlockedError(name, assigned_count)
            # READ COMMITTED: the count above is a fresh statement read
            # taken while holding the queue's exclusive lifecycle lock, so
            # it is the whole proof - including the proof that a stale
            # assignment marker (left by a snapshot-isolated removal whose
            # trigger run skipped its own DELETE) no longer names a live
            # assignment.
            await conn.execute(
                f'DELETE FROM "{schema}".queue_assignment_fences WHERE queue = $1',  # noqa: S608  # Why: schema validated above; queue is $1-bound.
                name,
            )
            return _row_view(row)
        assignment_committed = await committed_assignment_exists(conn, name, schema=schema)
        if assignment_committed:
            # The marker is committed and this caller's count cannot see
            # past its own snapshot, so the assignment it names may be
            # invisible here: refuse with the lower bound. (A marker left
            # stale by a snapshot-isolated assignment removal refuses the
            # same way; a READ COMMITTED retry, which the count proves
            # authoritatively, then retires.)
            raise QueueRetirementBlockedError(name, max(assigned_count, 1))
    return _row_view(row)


async def unretire_queue(conn: ConnLike, name: str, *, schema: str = "taskq") -> QueueRow:
    """Clear a queue's retirement state (idempotent; creates no stale state)."""
    _check_schema(schema)
    _check_queue_name(name)
    row = await _set_queue_retiring_sql(conn, name, False, schema=schema)
    return _row_view(row)


# Keyset progression is essential: re-selecting the first matching window
# after every commit re-walks the prefix already retargeted, while spelling
# the id correspondence as a join lets PostgreSQL choose a sequential scan of
# jobs for every batch. The cursor plus the id = ANY restriction keep total
# work linear in the rows visited; the final remaining read catches rows that
# arrived behind the cursor while this run was in progress. The cursor is a
# bound parameter, so the batch pins a custom plan: a generic plan cannot
# fold the NULL check and turns the cursor into a post-scan filter that
# re-walks the retargeted prefix.
_RETARGET_BATCH_SQL = """\
WITH matching AS MATERIALIZED (
    SELECT id
      FROM "{schema}".jobs
     WHERE queue_override = $1
       AND ($4::uuid IS NULL OR id > $4)
     ORDER BY id
     LIMIT $3
),
batch_ids AS MATERIALIZED (
    SELECT array_agg(id) AS ids
    FROM matching
),
updated AS (
    UPDATE "{schema}".jobs AS j
       SET queue_override = $2
     WHERE j.id = ANY ((SELECT ids FROM batch_ids)::uuid[])
       AND j.queue_override = $1
    RETURNING j.id
)
SELECT
    (SELECT count(*)::int FROM matching) AS matched_count,
    (SELECT count(*)::int FROM updated) AS updated_count,
    (SELECT id FROM matching ORDER BY id DESC LIMIT 1) AS last_id
""".strip()

_RETARGET_REMAINING_SQL = """\
SELECT count(*)::int
  FROM (
      SELECT 1
        FROM "{schema}".jobs
       WHERE queue_override = $1
       LIMIT $2
  ) AS bounded
""".strip()

# The --clear batch window, keyset-selected over the retarget index: the
# (id, actor, queue) triples name every advisory lock and label the staged
# clear below must pre-acquire, and FOR UPDATE locks the window's jobs rows
# before any advisory lock. That row-before-advisory order is the one global
# order every writer follows, matching the bulk DLQ redrive's source-row
# lock and the trigger-driven jobs writes, so the two paths cannot close a
# waits-for cycle with retirement or an actor move.
_RETARGET_CLEAR_WINDOW_SQL = """\
SELECT id, actor, queue
  FROM "{schema}".jobs
 WHERE queue_override = $1
   AND ($3::uuid IS NULL OR id > $3)
 ORDER BY id
 LIMIT $2
 FOR UPDATE
""".strip()

# The --clear batch write: the id array is the window the keyset select
# fixed, and the repeated queue_override predicate is the epq-safe re-check
# (a row a concurrent writer re-pinned between the window and this UPDATE
# is left for the next window rather than silently cleared).
_RETARGET_CLEAR_UPDATE_SQL = """\
UPDATE "{schema}".jobs AS j
   SET queue_override = NULL
 WHERE j.id = ANY($1::uuid[])
   AND j.queue_override = $2
""".strip()

_SELECT_QUEUE_RETIRING_AT_SQL = """\
SELECT retiring_at FROM "{schema}".queues WHERE name = $1
""".strip()

_SELECT_ACTOR_QUEUES_SQL = """\
SELECT actor, queue FROM "{schema}".actor_config WHERE actor = ANY($1::text[])
""".strip()


async def retarget_queue_overrides(
    conn: ConnLike,
    from_queue: str,
    *,
    to_queue: str | None = None,
    clear: bool = False,
    schema: str = "taskq",
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> OverrideRetargetResult:
    """Retarget or clear durable overrides in bounded committed batches.

    Exactly one of ``to_queue`` or ``clear=True`` must be supplied.
    ``to_queue`` rewrites only ``jobs.queue_override`` across every hot
    status, preserving the row's ``jobs.queue`` placement label; ``clear``
    sets it to NULL so rows return to ordinary label/assignment routing.
    The target queue is refused if it is retiring before any batch runs.
    Each batch commits independently under a per-batch statement timeout and the
    loop terminates on the window count, so an EPQ drop cannot end it early.
    A ``--clear`` batch is staged: the keyset window is selected and its
    jobs rows locked ``FOR UPDATE`` first, then the window's actor-scoped
    and queue-lifecycle locks are pre-acquired in the one global order
    (actors in ``COLLATE "C"`` order, queues in ``hashtextextended`` order),
    the actors' committed queues are resolved under the held actor locks,
    and only then does the UPDATE run. Every writer takes its row locks
    before the actor-scoped and queue-lifecycle advisory locks, matching the
    bulk DLQ redrive's source-row lock, so the two operator paths cannot
    close a waits-for cycle with a concurrent retirement or actor move.
    Every per-row jobs-fence lock request inside the UPDATE is a zero-wait
    re-entry, and the fresh post-lock resolution cannot miss a move that
    committed while the batch waited. After the batches commit, the target queue is woken
    (or a broadcast wake is sent on clear). A mid-run failure logs
    ``queue-overrides-retarget-aborted`` with the committed count and
    re-raises; a re-run continues from the durable progress.
    """
    _check_schema(schema)
    validate_retarget_arguments(
        from_queue=from_queue,
        to_queue=to_queue,
        clear=clear,
        batch_size=batch_size,
        statement_timeout_ms=statement_timeout_ms,
    )

    if to_queue is not None:
        retiring_at = await conn.fetchval(
            _SELECT_QUEUE_RETIRING_AT_SQL.format(schema=schema), to_queue
        )
        if retiring_at is not None:
            if not await snapshot_isolated(conn):
                raise QueueRetiringError(to_queue)
            # The visible row can predate a committed unretire. This early
            # probe avoids refusing that reopened target; each batch's jobs
            # trigger remains the locked authority if retirement races later.
            from asyncpg.exceptions import UndefinedTableError

            try:
                committed_retiring = await committed_retiring_queue(conn, [to_queue], schema=schema)
            except UndefinedTableError:
                # Pre-01.00.61_03 schema: the visible read is the best proof.
                committed_retiring = to_queue
            if committed_retiring is not None:
                raise QueueRetiringError(to_queue)

    target_override = None if clear else to_queue
    batch_sql = _RETARGET_BATCH_SQL.format(schema=schema)
    clear_window_sql = _RETARGET_CLEAR_WINDOW_SQL.format(schema=schema)
    clear_update_sql = _RETARGET_CLEAR_UPDATE_SQL.format(schema=schema)
    actor_locks_sql = ACTOR_ASSIGNMENT_SHARED_LOCKS_SQL
    queue_locks_sql = QUEUE_RETIREMENT_LOCKS_SQL
    taken = 0
    retargeted = 0
    batches = 0
    cursor: UUID | None = None
    try:
        while True:
            try:
                # Both keyset windows bind the optional cursor as a parameter
                # and run under a custom plan so the cursor stays an index
                # condition instead of becoming a post-scan filter.
                if clear:
                    # The staged clear: the window SELECT FOR UPDATE locks
                    # the batch's jobs rows before any advisory lock, the
                    # same row-before-advisory order the bulk DLQ redrive's
                    # source-row lock takes, so neither operator path can
                    # close a waits-for cycle with retirement or a move.
                    # Each batch's target resolutions then read a fresh
                    # statement snapshot taken strictly AFTER the
                    # actor-scoped shared locks are held, so a move that
                    # commits while this batch waits on an actor lock is
                    # visible to the resolution (a single CTE that resolves
                    # and locks in one statement would read one pre-lock
                    # statement snapshot and could miss it). Every
                    # actor-scoped and queue-lifecycle lock the per-row jobs
                    # fence requests inside the UPDATE is pre-acquired here
                    # in the one global order (actors in COLLATE "C" order,
                    # queues in hashtextextended order), so the trigger's
                    # requests are zero-wait re-entries.
                    async with bounded_batch_gucs(
                        conn,
                        statement_timeout_ms=statement_timeout_ms,
                        statement_count=5,
                        force_custom_plan=True,
                    ):
                        window = await conn.fetch(clear_window_sql, from_queue, batch_size, cursor)
                        if not window:
                            break
                        window_actors = sorted({str(r["actor"]) for r in window})
                        await conn.execute(actor_locks_sql, schema, window_actors)
                        if await snapshot_isolated(conn):
                            # Resolve each distinct actor's committed current
                            # queue under the held actor locks: the
                            # per-actor marker probe, with the window row's
                            # own label as the candidate. Pre-marker schemas
                            # read the visible assignment inside the resolver.
                            window_labels: dict[str, str] = {}
                            for window_row in window:
                                window_labels.setdefault(
                                    str(window_row["actor"]), str(window_row["queue"])
                                )
                            resolved: dict[str, str | None] = {}
                            for window_actor in window_actors:
                                resolved[window_actor] = await stable_current_assignment(
                                    conn,
                                    window_actor,
                                    fallback=window_labels[window_actor],
                                    schema=schema,
                                    # The batch already holds every window
                                    # actor's shared lock and answered the
                                    # isolation question above, so each
                                    # per-actor probe pays neither again.
                                    is_snapshot_isolated=True,
                                    lock_held=True,
                                )
                        else:
                            # READ COMMITTED: one fresh bulk read under the
                            # held actor locks is authoritative.
                            resolved = {
                                str(r["actor"]): str(r["queue"])
                                for r in await conn.fetch(
                                    _SELECT_ACTOR_QUEUES_SQL.format(schema=schema),
                                    window_actors,
                                )
                            }
                        window_queues = {str(r["queue"]) for r in window}
                        for actor_queue in resolved.values():
                            if actor_queue is not None:
                                window_queues.add(actor_queue)
                        await conn.execute(queue_locks_sql, schema, [], sorted(window_queues))
                        status = await conn.execute(
                            clear_update_sql,
                            [r["id"] for r in window],
                            from_queue,
                        )
                        updated = int(status.split()[-1]) if status else 0
                        matched = len(window)
                        cursor = cast("UUID", window[-1]["id"])
                else:
                    async with bounded_batch_gucs(
                        conn,
                        statement_timeout_ms=statement_timeout_ms,
                        statement_count=1,
                        force_custom_plan=True,
                    ):
                        row = await conn.fetchrow(
                            batch_sql, from_queue, target_override, batch_size, cursor
                        )
                    matched = int(row["matched_count"]) if row is not None else 0
                    updated = int(row["updated_count"]) if row is not None else 0
                    cursor = cast("UUID | None", row["last_id"]) if row is not None else None
            except Exception as exc:
                translated = queue_retiring_error_from(
                    exc,
                    queue=to_queue,
                    committed_rows=retargeted,
                    committed_batches=batches,
                )
                if translated is not None:
                    raise translated from exc
                raise
            taken += matched
            retargeted += updated
            if matched > 0:
                batches += 1
            if matched < batch_size:
                break
        remaining_raw = await conn.fetchval(
            _RETARGET_REMAINING_SQL.format(schema=schema),
            from_queue,
            QUEUE_RETIREMENT_BLOCKER_CAP + 1,
        )
        remaining = min(int(remaining_raw or 0), QUEUE_RETIREMENT_BLOCKER_CAP)
        if retargeted > 0:
            channel = wake_channel(schema)
            if clear:
                await conn.execute(WAKE_NOTIFY_SQL, channel)
            else:
                assert (
                    to_queue is not None
                )  # Why: validated above; narrows the Optional for pyright.
                await conn.execute(WAKE_NOTIFY_QUEUES_SQL, channel, [to_queue])
    except BaseException as exc:
        logger.error(
            "queue-overrides-retarget-aborted",
            from_queue=from_queue,
            to_queue=to_queue,
            cleared=clear,
            taken=taken,
            retargeted=retargeted,
            batches=batches,
            error_class=type(exc).__name__,
        )
        raise
    return OverrideRetargetResult(
        from_queue=from_queue,
        to_queue=to_queue,
        cleared=clear,
        taken=taken,
        retargeted=retargeted,
        remaining=remaining,
        batches=batches,
    )
