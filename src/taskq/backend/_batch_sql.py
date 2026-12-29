"""Batch SQL constants and asyncpg helpers for PostgresBackend.

Canonical home for batch-related SQL so it stays grep-able and
unit-testable independent of the PostgresBackend class.  Following the
companion-module pattern (``_dispatch_sql.py``, ``_enqueue.py``,
``_terminal.py``, ``_schedules.py``).

Schema identifier is baked into pre-rendered SQL strings at render time
via :func:`render_batch_sql`.  All user-supplied values use asyncpg
``$N`` positional parameter binding, no f-string interpolation of user
data.  The schema identifier is validated against ``_IDENT_RE`` before
formatting (defence-in-depth).
"""

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Final
from uuid import UUID

import asyncpg
import structlog
from asyncpg.exceptions import LockNotAvailableError, UniqueViolationError

from taskq._advisory import (
    _LOCK_TIMEOUT_READ_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the one implementation of the lock_timeout GUC statements, shared with the advisory and bounded-wait machinery, a local copy would drift from the discipline it mirrors.
    _LOCK_TIMEOUT_SET_SQL,  # pyright: ignore[reportPrivateUsage]
)
from taskq._json import dumps_str
from taskq.backend._batch_atomic import run_atomic_batch_plan
from taskq.backend._cancel_bulk import (
    _UUID_MIN,  # pyright: ignore[reportPrivateUsage]  # Why: the keyset-cursor sentinel the bulk-cancel drain defines; a local copy would let the two drains' cursors drift.
)
from taskq.backend._cursor import decode_batch_cursor
from taskq.backend._enqueue import _enqueue_batch
from taskq.backend._protocol import (
    BatchCounts,
    BatchFilter,
    BatchFound,
    BatchLookup,
    BatchMembersRetained,
    BatchNotRetained,
    BatchRow,
    ConnLike,
    EnqueueArgs,
    JobRow,
    validate_batch_lookup_bounds,
)
from taskq.backend._reads import (
    _statement_timeout_ms,  # pyright: ignore[reportPrivateUsage]  # Why: the shared seconds-to-int4 statement_timeout conversion the bounded reads use; a local copy would drift from its floor and clamp rules.
)
from taskq.backend._records import _batch_row_from_record
from taskq.backend._sql_fragments import WORKFLOW_CANCEL_EXCLUDED_ROW_SQL
from taskq.backend._sql_templates import SqlTemplates
from taskq.backend._txn_gucs import bounded_batch_gucs, deadlock_backoff_seconds
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.connections import (
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage] # Why: the one implementation of the bounded pool checkout (release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises); a local copy would drift from the discipline it documents.
)
from taskq.constants import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    ERROR_CLASS_BATCH_ABORTED,
    require_schema,
    validate_positive,
)
from taskq.obs import get_logger, record_sweep_rows

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

__all__ = [
    "BatchSql",
    "abort_batch",
    "complete_batch",
    "count_batch_non_terminal",
    "create_batch",
    "enqueue_batch_atomic",
    "get_batch",
    "increment_batch_failures",
    "list_batches",
    "lookup_batch",
    "prune_old_batches",
    "render_batch_sql",
    "reset_batch_failures",
]

# ── SQL template constants ──────────────────────────────────────────
# ``{schema}`` is interpolated via ``.format`` at render time (schema is
# validated against _IDENT_RE by render_batch_sql), keeping the surface
# free of f-string S608 noise.

# Build the terminal-status not in clause from the canonical
# TERMINAL_STATUSES set so the SQL never drifts when a new status is
# added to the state machine.
_TERMINAL_NOT_IN = "NOT IN (" + ",".join(f"'{s}'" for s in TERMINAL_STATUSES) + ")"

_ACTIVE_IN = "IN (" + ", ".join(f"'{s}'" for s in sorted(ACTIVE_STATUSES)) + ")"


def open_member_where(batch_id: str) -> str:
    """The open-member probe: "a member of the batch whose id (as text)
    is *batch_id* that is not terminal". *batch_id* is a SQL expression ,
    a bound parameter (``"$2"``) or a correlated column
    (``"b.id::text"``).

    Spelled so jobs_batch_open_members_idx (01.00.13_03) serves it: the
    batch id is the index's expression key, and the positive, sorted
    status list is the index predicate's exact text, which is what lets
    the planner prove the partial index applies. Every question about
    open members, the per-terminal-write probes here and the leader's
    stale-batch sweep, goes through this one predicate; the
    ``metadata @>`` containment form stays only for the statements that
    must touch terminal members too (abort's cancel, prune,
    the wait-for-batch poll and completion status in taskq.batch); the
    batches-list counts group once over ``metadata->>'batch_id'`` instead
    (see ``_LIST_BATCHES_BASE_SQL``).
    """
    return f"(metadata->>'batch_id') = {batch_id}\n      AND status {_ACTIVE_IN}"


_CREATE_BATCH_SQL = """\
INSERT INTO "{schema}".batches
(id, queue, expected_size, failure_threshold, finalizer_job_id, originating_actor)
VALUES ($1, $2, $3, $4, $5, $6)"""

_GET_BATCH_SQL = """\
SELECT id, queue, status, expected_size, consecutive_failures,
       failure_threshold, finalizer_job_id, originating_actor,
       created_at, completed_at, metadata
FROM "{schema}".batches
WHERE id = $1"""

# The batch lookup's member probes, run only after the batches primary-key
# read misses. The hot probe uses the containment form served by
# jobs_metadata_gin_idx; the archive probe repeats the expression, key check,
# and 36-byte guard of jobs_archive_batch_id_idx (01.00.60_01) verbatim so the
# partial index matches. The archive predicate stays plain text and never
# casts metadata->>'batch_id' to uuid, so legacy malformed or oversized values
# cannot break the read.
_LOOKUP_BATCH_HOT_MEMBER_SQL = """\
SELECT 1
FROM "{schema}".jobs
WHERE metadata @> $1::jsonb
LIMIT 1"""

_LOOKUP_BATCH_ARCHIVE_MEMBER_SQL = """\
SELECT 1
FROM "{schema}".jobs_archive
WHERE metadata->>'batch_id' = $1
  AND metadata ? 'batch_id'
  AND octet_length(metadata->>'batch_id') = 36
LIMIT 1"""

# Both counter writes run on every batched job's terminal write, so the
# member count they return must not walk the batch: the lateral probe is
# the open-member predicate, which jobs_batch_open_members_idx serves as
# one index range over the members still open, never the terminal
# history, so its cost tracks what remains, not what the batch was.
# The lateral only executes for the rows the UPDATE returned: a batch
# that is missing or no longer active costs one empty-scan of `updated`,
# never the member probe.
#
# The batches row these UPDATEs take is contended from two sides: other
# members' terminal-write tails (short, milliseconds) and a streaming
# append's membership lock (_lock_batch_membership in _enqueue.py: a
# whole-stream atomic append holds the row from its first chunk to its
# commit, unbounded). The bare UPDATE parks behind either for as long
# as the holder pleases, on the terminal-write path. The wait is
# bounded instead: the callers run these statements through
# _bounded_batches_row_wait, which scopes a savepoint plus a
# transaction-local lock_timeout around the UPDATE and skips the count
# when the budget expires. A short holder (another terminal-write tail,
# a per-chunk append transaction) releases well within the budget, so
# benign contention still counts; the skip fires for the unbounded
# holder, and there the skipped increment is the documented best-effort
# loss (M7). The failure stays recorded on the job row by the terminal
# write, the streak is frozen rather than reset, the next uncontended
# terminal write resumes counting, and the stale-batch sweep remains
# the safety net for batch status.
_INCREMENT_BATCH_FAILURES_SQL = """\
WITH updated AS (
    UPDATE "{schema}".batches
    SET consecutive_failures = consecutive_failures + 1
    WHERE id = $1 AND status = 'active'
    RETURNING consecutive_failures, failure_threshold
)
SELECT u.consecutive_failures, u.failure_threshold, c.remaining
FROM updated u
LEFT JOIN LATERAL (
    SELECT count(*)::int AS remaining
    FROM "{schema}".jobs
    WHERE {open_member}
) c ON true"""

_RESET_BATCH_FAILURES_SQL = """\
WITH updated AS (
    UPDATE "{schema}".batches
    SET consecutive_failures = 0
    WHERE id = $1 AND status = 'active' AND consecutive_failures <> 0
    RETURNING 1
)
SELECT c.remaining FROM updated u
LEFT JOIN LATERAL (
    SELECT count(*)::int AS remaining
    FROM "{schema}".jobs
    WHERE {open_member}
) c ON true"""

_ABORT_BATCH_JOBS_SQL = """\
-- ONE keyset window of the abort drain, not the whole member set: the
-- _cancel_bulk.py shape (its pending/scheduled arm, same table, same
-- membership predicate). Bounding matters even though the membership set
-- is batch-scoped: a huge batch aborted in one statement takes row locks
-- over every pending/scheduled member in one transaction, parking
-- concurrent dispatch behind that write set for its whole duration.
-- MATERIALIZED is essential: without it the planner may inline the
-- LIMIT-ed matching CTE into the UPDATE and abort more rows than the
-- LIMIT admits.
-- The window is a keyset page, not a fresh scan: `id > $2` starts each
-- pass where the previous one stopped and ORDER BY id gives the cursor
-- its meaning; without it every pass re-walks the rows earlier pages
-- already moved to 'cancelled' and the drain is quadratic in member
-- count. `j.id = ANY (...)` is a RESTRICTION clause on jobs alone (no
-- join to reorder), so each page is one primary-key probe per windowed
-- id, never a Seq Scan (see _cancel_bulk.py's arm comment for the
-- measured plan shapes).
WITH matching AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE metadata @> $1::jsonb
      AND status IN ('pending', 'scheduled')
      AND NOT {workflow_excluded}
      AND id > $2::uuid
    ORDER BY id
    LIMIT $3
),
batch_ids AS MATERIALIZED (
    -- The last id this page windowed is the drain's next cursor, and the
    -- scalar tail read names it directly. NOT `max(id)`: PostgreSQL 18 and
    -- 19 ship no max(uuid) aggregate (pg_proc has no uuid min/max), and
    -- `max(id::text)` would walk and cast every windowed row to avoid
    -- reading the one it wants. NULL on an empty page, which ends the drain.
    SELECT array_agg(id ORDER BY id) AS ids,
           (SELECT id FROM matching ORDER BY id DESC LIMIT 1) AS last_id
    FROM matching
),
aborted AS (
    UPDATE "{schema}".jobs AS j
    SET status = 'cancelled',
        finished_at = clock_timestamp(),
        error_class = '{batch_aborted_class}',
        error_message = 'Batch aborted due to consecutive failures',
        cancel_requested_at = clock_timestamp(),
        cancel_phase = 2,
        -- Remove any held emit-width reservation in the same winning
        -- terminal write.
        metadata = metadata - 'wf_emit_reservation'
    WHERE j.id = ANY ((SELECT ids FROM batch_ids)::uuid[])
      AND j.status IN ('pending', 'scheduled')
      AND NOT {workflow_excluded}
    RETURNING j.id
)
SELECT
    (SELECT count(*)::int FROM matching) AS matched_count,
    (SELECT last_id FROM batch_ids) AS last_id,
    (SELECT count(*)::int FROM aborted) AS aborted_count""".replace(
    "{batch_aborted_class}", ERROR_CLASS_BATCH_ABORTED
).replace("{workflow_excluded}", WORKFLOW_CANCEL_EXCLUDED_ROW_SQL)

_ABORT_BATCH_ROW_SQL = """\
UPDATE "{schema}".batches
SET status = 'aborted', completed_at = clock_timestamp()
WHERE id = $1 AND status = 'active'"""

# The NOT EXISTS guard arbitrates completion server-side, in this
# statement's own snapshot: the increment/reset counts CTE runs in its
# statement's read committed snapshot, which after a batches-row lock
# wait can predate a concurrent member's terminal write, so a count of
# zero from the caller is never the completion decision. The guard shape is
# the one complete_stale_batches already uses (worker/_leader_shared.py);
# the status = 'active' sibling condition keeps abort-wins-over-complete
# intact. The probe itself is the open-member predicate served by
# jobs_batch_open_members_idx, so the guard costs one index seek however
# many members the batch has.
#
# The statement runs while the caller holds the batches row lock
# (complete_batch's bounded handshake) -- it is the guard + completion
# write, not the whole arbitration body.
#
# Why the caller's handshake BLOCKS (bounded) instead of a FOR UPDATE
# skip locked membership CTE: a skip-fast grant does not sequence a
# batch's terminal writers — the last committer's attempt snapshots
# before its peers commit, vetoes on members it saw open, and no attempt
# exists after the final commit, so an all-terminal batch stays 'active'
# until the sweep (the lost-wakeup hole). The rule "the attempt after
# the last terminal write is the one that lands" needs the
# serialization the counter reset's lock handoff provides: grant means
# every earlier holder committed, so the
# grantee's guard (this statement's fresh read committed snapshot) sees
# their terminal writes and the tail's last seeker lands. The bounded
# wait keeps the no-parking constraint the skip enforced: the completer
# may run inside a caller's open transaction (the ``connection=`` arm,
# the shape the terminal-outcome hook uses), and parking behind an
# unbounded holder -- the streaming appender's membership lock, the
# conflict the skip existed for (see _enqueue.py's _lock_batch_membership)
# -- would hold a terminal write for the appender's whole stream. The
# bounded wait times out into the same disclosed delay the skip produced;
# a nowait refusal (raw 55P03) is equally unusable, the enclosing
# transaction would abort even once caught. The lock is held to the
# caller's commit, so an appender arriving after the grant serializes
# behind the completion instead of racing it.
_COMPLETE_BATCH_SQL = """\
UPDATE "{schema}".batches
SET status = 'complete', completed_at = clock_timestamp()
WHERE id = $1 AND status = 'active'
  AND NOT EXISTS (
    SELECT 1
    FROM "{schema}".jobs
    WHERE {open_member}
  )
RETURNING id"""

# The completion handshake's seat-taking statement: complete_batch holds
# the batches row from this grant through the completion write's own
# commit -- the grant and _COMPLETE_BATCH_SQL run inside one transaction
# (the caller's on the transactional-caller shape, the bounded wait's on
# the autonomous shape), so the write's read committed statement
# snapshot postdates the grant and no appender can take the row between
# the two statements — the property the guarded counter reset's queue
# provides (see _COMPLETE_BATCH_SQL's and
# complete_batch's docstrings).
_LOCK_BATCH_ROW_SQL = """\
SELECT id FROM "{schema}".batches
WHERE id = $1
FOR UPDATE"""

_COUNT_BATCH_NON_TERMINAL_SQL = """\
SELECT count(*)::int FROM "{schema}".jobs
WHERE {open_member}"""

# One grouped aggregation over the member population, joined to the
# batches rows -- not a per-batch probe. The lateral shape this replaced
# correlated the member scan onto the batches row
# (``metadata @> jsonb_build_object('batch_id', b.id::text)``), so every
# page of the batches list paid one gin bitmap + heap recheck + aggregate
# per batch row: measured on postgres:18, 500 batches x 24 members cost
# ~220 ms and 45 000 buffers, the bitmap searches alone 33 000. Grouping
# once over ``metadata->>'batch_id'`` and joining the aggregate turns the
# page into one pass over the member population (a Hash Aggregate joined
# to the batches scan): the same corpus renders in single-digit
# milliseconds. The counts and their statuses are unchanged -- ``total``
# is every member row, ``pending`` the non-terminal ones
# ({terminal_not_in}), and one filter per terminal status -- so no
# consumer sees a column or value change; batches with no members keep
# their row via the LEFT JOIN's COALESCE zeros, exactly as the LATERAL's
# empty aggregate did.
#
# The join key is the extracted text on both sides
# (``metadata->>'batch_id' = b.id::text``), the same member-identity
# rule the in-memory twin applies (``metadata.get("batch_id") ==
# str(batch_id)`` in testing/_batch.py) and the batch drilldown's
# member queries are bound by. Text equality cannot match a member the
# old containment form matched: ``batches.id`` is a uuid PRIMARY KEY,
# so ``b.id::text`` is always the canonical 36-char hex+dash form, and
# no text PostgreSQL extracts from a JSONB value of any other type can
# equal it -- numbers extract to decimal/exponent notation, booleans to
# ``true``/``false``, arrays and objects to text with a leading bracket
# or brace -- only a JSON string holding exactly that batch id joins,
# which is a genuine member under both forms; the twin's rule and
# SQL's agree by construction, not by containment.
_LIST_BATCHES_BASE_SQL = """\
SELECT b.id, b.queue, b.status, b.expected_size, b.consecutive_failures,
       b.failure_threshold, b.finalizer_job_id, b.originating_actor,
       b.created_at, b.completed_at, b.metadata,
       COALESCE(j.total, 0) AS total,
       COALESCE(j.pending, 0) AS pending,
       COALESCE(j.succeeded, 0) AS succeeded,
       COALESCE(j.failed, 0) AS failed,
       COALESCE(j.cancelled, 0) AS cancelled,
       COALESCE(j.crashed, 0) AS crashed,
       COALESCE(j.abandoned, 0) AS abandoned
FROM "{schema}".batches b
LEFT JOIN (
    SELECT j.metadata->>'batch_id' AS batch_id,
           count(*) AS total,
           count(*) FILTER (WHERE status {terminal_not_in}) AS pending,
           count(*) FILTER (WHERE status = 'succeeded') AS succeeded,
           count(*) FILTER (WHERE status = 'failed') AS failed,
           count(*) FILTER (WHERE status = 'cancelled') AS cancelled,
           count(*) FILTER (WHERE status = 'crashed') AS crashed,
           count(*) FILTER (WHERE status = 'abandoned') AS abandoned
    FROM "{schema}".jobs j
    WHERE j.metadata->>'batch_id' IS NOT NULL
    GROUP BY j.metadata->>'batch_id'
) j ON j.batch_id = b.id::text
WHERE 1=1"""

# Bounded batch + materialized, the _COMPLETE_STALE_BATCHES_SQL shape
# (worker/_leader_shared.py, same table family, same correlated NOT EXISTS
# member-probe): LIMIT $2 caps one call's DELETE, and MATERIALIZED stops the
# planner from inlining the LIMIT-ed CTE into the DELETE in a way that could
# remove more rows than the LIMIT. No ORDER BY: any qualifying completed batch
# may be deleted in any order. The outer DELETE filters on
# `id = ANY (ARRAY(SELECT id FROM candidate))` (the _dlq.py / _cancel_bulk.py
# restriction form) so PostgreSQL probes batches_pkey for only the windowed
# ids instead of hash-semi-joining a sequential scan of batches. The count
# comes from a COUNT over the DELETE's RETURNING set rather than materialising
# ids the caller only counts.
_PRUNE_OLD_BATCHES_SQL = """\
WITH candidate AS MATERIALIZED (
    SELECT id
    FROM "{schema}".batches
    WHERE completed_at IS NOT NULL
      AND completed_at < $1
      AND NOT EXISTS (
        SELECT 1 FROM "{schema}".jobs j
        WHERE j.metadata @> jsonb_build_object('batch_id', batches.id::text)
      )
    LIMIT $2
),
deleted AS (
    DELETE FROM "{schema}".batches
    WHERE id = ANY (ARRAY(SELECT id FROM candidate))
    RETURNING id
)
SELECT count(*)::int FROM deleted"""


@dataclass(frozen=True, slots=True)
class BatchSql:
    """Pre-rendered SQL strings for the batches table."""

    create_batch: str
    get_batch: str
    lookup_batch_hot_member: str
    lookup_batch_archive_member: str
    increment_batch_failures: str
    reset_batch_failures: str
    abort_batch_jobs: str
    abort_batch_row: str
    complete_batch: str
    lock_batch_row: str
    count_batch_non_terminal: str
    list_batches_base: str
    prune_old_batches: str


def render_batch_sql(schema: str) -> BatchSql:
    """Render all batch SQL templates for *schema*.

    Validates *schema* against the canonical identifier regex before
    formatting.
    """
    require_schema(schema)
    return BatchSql(
        create_batch=_CREATE_BATCH_SQL.format(schema=schema),
        get_batch=_GET_BATCH_SQL.format(schema=schema),
        lookup_batch_hot_member=_LOOKUP_BATCH_HOT_MEMBER_SQL.format(schema=schema),
        lookup_batch_archive_member=_LOOKUP_BATCH_ARCHIVE_MEMBER_SQL.format(schema=schema),
        increment_batch_failures=_INCREMENT_BATCH_FAILURES_SQL.format(
            schema=schema, open_member=open_member_where("$2")
        ),
        reset_batch_failures=_RESET_BATCH_FAILURES_SQL.format(
            schema=schema, open_member=open_member_where("$2")
        ),
        abort_batch_jobs=_ABORT_BATCH_JOBS_SQL.format(schema=schema),
        abort_batch_row=_ABORT_BATCH_ROW_SQL.format(schema=schema),
        complete_batch=_COMPLETE_BATCH_SQL.format(
            schema=schema, open_member=open_member_where("$2")
        ),
        lock_batch_row=_LOCK_BATCH_ROW_SQL.format(schema=schema),
        count_batch_non_terminal=_COUNT_BATCH_NON_TERMINAL_SQL.format(
            schema=schema, open_member=open_member_where("$1")
        ),
        list_batches_base=_LIST_BATCHES_BASE_SQL.format(
            schema=schema, terminal_not_in=_TERMINAL_NOT_IN
        ),
        prune_old_batches=_PRUNE_OLD_BATCHES_SQL.format(schema=schema),
    )


# ── Record conversion helpers ───────────────────────────────────────

#: The batches-row lock wait budget for the counter writes, in
#: milliseconds. Same order as the enqueue lock budgets' five-second
#: convention, but tighter: these run on the terminal-write path, where
#: a parked write holds a worker slot. A holder outliving the budget is
#: a streaming append (see the counter statements' comment), and the
#: skip it buys is M7's best-effort loss class.
_BATCH_COUNTER_LOCK_TIMEOUT_MS: Final[float] = 2000.0

#: Deadlock retries per abort-drain page on a connection we own, the
#: same discipline _drain_cancel_batches applies per batch: the retried
#: page re-reads a clean snapshot, its predicate skips rows an earlier
#: committed page cancelled, nothing counts twice.
_ABORT_DRAIN_RETRIES: Final = 3

#: The tail-shape gate on the completion handshake (``complete_batch``): a
#: completion attempt whose snapshot sees more than this many open members
#: is mid-drain -- it would veto anyway, so it returns after one cheap
#: member-count probe and never seeks the batches row (seeking would
#: re-create the per-job row-lock queue the guarded counter reset
#: removed). At most this many members are open, the members' terminal
#: writes are in flight in peer transactions committing within a
#: terminal-write duration, so the attempt joins the lock queue and the
#: last committer's grant sequences its guard after every peer's commit --
#: the "attempt after the last terminal write lands" invariant. Sized one
#: power of two above the fleet profile's 8 concurrent terminal writers;
#: a tail wider than this falls back to the members' own hooks and the
#: leader's sweep, the reconciliation the single-shot shape had. The
#: handshake itself waits on the same budget as the counter writes
#: (``_BATCH_COUNTER_LOCK_TIMEOUT_MS``): the queue it must outlast is the
#: tail depth times a holder's commit window -- up to ~16 holders, whose
#: commits inflate under load (a 100 ms bound measurably expired under a
#: 2.4x-slower box and left an all-terminal batch 'active') -- and the
#: appender-hold case it must not park for is the same holder class the
#: counter writes already disclose on expiry (M7's best-effort loss).
_COMPLETE_TAIL_RECHECK_MAX_OPEN: Final[int] = 16


async def _bounded_batches_row_wait[T](
    conn: ConnLike,
    write: Callable[[], Awaitable[T]],
    *,
    timeout_ms: float = _BATCH_COUNTER_LOCK_TIMEOUT_MS,
) -> T:
    """Run one batches-row write under a bounded wait for the row.

    A savepoint scopes a transaction-local ``lock_timeout`` around
    *write*: on a bare connection it is a real short transaction (the
    GUC span must own a transaction for ``SET LOCAL`` to apply), inside
    a caller's transaction it is a savepoint. On expiry the statement
    raises :class:`asyncpg.exceptions.LockNotAvailableError`; the
    savepoint's rollback has already restored the caller's scope to
    usable (a raw 55P03 leaves a transaction aborted even when caught),
    and the exception propagates for the caller to convert to its skip
    shape. On success the prior ``lock_timeout`` is restored before the
    savepoint's RELEASE: ``SET LOCAL`` persists through it, so skipping
    the restore would leak the wait bound onto every later statement of
    the caller's transaction and clobber a caller-set bound. The
    restore must not run on the timeout path (the scope is aborted; any
    statement in it would fail), which the linear structure below gives
    for free. *timeout_ms* overrides the counter-write budget (a caller
    with a different holder class passes its own bound).
    """
    nested = conn.is_in_transaction()
    async with conn.transaction():
        prior_lock_timeout: str | None = None
        if nested:
            prior_lock_timeout = await conn.fetchval(_LOCK_TIMEOUT_READ_SQL)
        await conn.execute(_LOCK_TIMEOUT_SET_SQL, f"{round(timeout_ms)}ms")
        result = await write()
        if nested:
            await conn.execute(_LOCK_TIMEOUT_SET_SQL, str(prior_lock_timeout))
        return result


def _batch_counts_from_record(rec: "asyncpg.Record") -> BatchCounts:
    """Convert count fields from a list_batches query result into :class:`BatchCounts`."""
    return BatchCounts(
        total=rec["total"],
        pending=rec["pending"],
        succeeded=rec["succeeded"],
        failed=rec["failed"],
        cancelled=rec["cancelled"],
        crashed=rec["crashed"],
        abandoned=rec["abandoned"],
    )


def _batch_filter_json(batch_id: UUID) -> str:
    """Serialize a batch_id filter for the ``@>`` jsonb operator."""
    return dumps_str({"batch_id": str(batch_id)})


# ── Module-level async functions ────────────────────────────────────


async def create_batch(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
    queue: str,
    expected_size: int,
    failure_threshold: int | None,
    finalizer_job_id: UUID | None,
    originating_actor: str | None,
) -> None:
    """Insert a row into ``batches``.

    Raises :class:`ValueError` when *failure_threshold* is not ``None`` and
    is less than 1 (matches the ``CHECK (failure_threshold >= 1)`` constraint
    on the table).

    Raises :class:`~taskq.exceptions.BatchIdExistsError` when *batch_id*
    already exists (typed domain error instead of raw
    ``UniqueViolationError``).
    """
    if failure_threshold is not None and failure_threshold < 1:
        raise ValueError(f"failure_threshold must be >= 1 when set, got {failure_threshold}")
    try:
        await conn.execute(
            sql.create_batch,
            batch_id,
            queue,
            expected_size,
            failure_threshold,
            finalizer_job_id,
            originating_actor,
        )
    except UniqueViolationError as exc:
        from taskq.exceptions import BatchIdExistsError

        raise BatchIdExistsError(batch_id) from exc


async def get_batch(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
) -> BatchRow | None:
    """Fetch a single batch row by ID, or ``None`` if not found."""
    rec = await conn.fetchrow(sql.get_batch, batch_id)
    if rec is None:
        return None
    return _batch_row_from_record(rec)


async def lookup_batch(
    pool: asyncpg.Pool,
    sql: BatchSql,
    batch_id: UUID,
    *,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes SET LOCAL statement_timeout inside the transaction, the server-side bound an enclosing asyncio.timeout() cannot provide.
) -> BatchLookup:
    """Bounded three-probe batch lookup on one snapshot (see
    ``Backend.lookup_batch``).

    One ``REPEATABLE READ READ ONLY`` transaction on one bounded checkout
    probes the batches row, then live member containment, then archive member
    text, stopping at the first hit. Driver timeout and cancellation errors
    propagate unchanged; they are never converted to ``BatchNotRetained``.
    """
    validate_batch_lookup_bounds(timeout=timeout)
    statement_timeout_ms = _statement_timeout_ms(timeout)
    async with _bounded_checkout(  # noqa: SIM117  # Why: the transaction context needs the connection this checkout binds; the two cannot be flattened.
        pool, "lookup_batch", acquire_timeout=timeout
    ) as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            # set_config binds; SET LOCAL cannot. Both settings are
            # transaction-local, so neither outlives this read.
            await conn.execute(
                "SELECT set_config('statement_timeout', $1, true), "
                "set_config('plan_cache_mode', 'force_custom_plan', true)",
                f"{statement_timeout_ms}ms",
            )
            row = await get_batch(conn, sql, batch_id)
            if row is not None:
                return BatchFound(row=row)
            hot_member = await conn.fetchval(
                sql.lookup_batch_hot_member, _batch_filter_json(batch_id)
            )
            if hot_member is not None:
                return BatchMembersRetained(batch_id, tier="live")
            archived_member = await conn.fetchval(sql.lookup_batch_archive_member, str(batch_id))
            if archived_member is not None:
                return BatchMembersRetained(batch_id, tier="archive")
            return BatchNotRetained(batch_id)


async def increment_batch_failures(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
) -> tuple[int, int | None, int]:
    """Atomically increment consecutive_failures and return the new count,
    the batch's failure_threshold, and the number of non-terminal member jobs.

    Returns ``(0, None, 0)`` if the batch row does not exist. The member
    count is the same index-served probe as :func:`count_batch_non_terminal`.

    The batches-row wait is bounded (see :func:`_bounded_batches_row_wait`
    and the counter statements' comment): when the budget expires against
    a long-held row, the increment is SKIPPED and ``(0, None, 0)`` is
    returned, the same shape as a missing row. The hook reads a ``None``
    threshold and makes no decision on it, the failure stays recorded on
    the job row by the terminal write, and the streak resumes with the
    next uncontended terminal write. It is a skip and not a bare NOWAIT
    because a raw 55P03 aborts the enclosing transaction even when
    caught, and not SKIP LOCKED because a zero-wait refusal would drop
    the count under the short benign contention (another member's
    terminal-write tail) that the threshold contract has to keep
    counting.
    """
    try:
        rec = await _bounded_batches_row_wait(
            conn,
            lambda: conn.fetchrow(sql.increment_batch_failures, batch_id, str(batch_id)),
        )
    except LockNotAvailableError:
        logger.debug(
            "batch-counter-lock-timeout",
            kind="batch",
            batch_id=str(batch_id),
            write="increment",
        )
        return (0, None, 0)
    if rec is None:
        return (0, None, 0)
    return (rec["consecutive_failures"], rec["failure_threshold"], rec["remaining"])


async def reset_batch_failures(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
) -> int:
    """Reset consecutive_failures to 0 and return the number of non-terminal
    member jobs.

    The write carries a ``consecutive_failures <> 0`` guard: when the
    counter is already 0 - every successful job of a healthy batch pays
    this statement, and none of them has anything to reset - the UPDATE
    matches no row, so no batches-row lock is taken (the per-job terminal
    writes of a batch's concurrent members never queue on the row) and
    the LATERAL member count, hanging off the UPDATE's returned rows,
    never executes. Such a skipped reset returns ``0``.

    Returns ``0`` if the batch row does not exist or is not active. The
    member count is the same index-served probe as
    :func:`count_batch_non_terminal`.

    The bounded-wait semantics are :func:`increment_batch_failures`':
    when the batches row is held past the budget, the reset is SKIPPED
    and ``0`` returned, so the streak is frozen rather than zeroed and
    the caller's terminal write is never parked behind a long holder.
    """
    try:
        rec = await _bounded_batches_row_wait(
            conn,
            lambda: conn.fetchrow(sql.reset_batch_failures, batch_id, str(batch_id)),
        )
    except LockNotAvailableError:
        logger.debug(
            "batch-counter-lock-timeout",
            kind="batch",
            batch_id=str(batch_id),
            write="reset",
        )
        return 0
    if rec is None:
        return 0
    return rec["remaining"]


async def abort_batch(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
    *,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> int:
    """Cancel all pending/scheduled member jobs and mark the batch as aborted.

    Returns the number of jobs cancelled.

    The member cancel runs as a keyset drain (the
    ``_cancel_bulk.py`` discipline): bounded ``LIMIT``-ed pages of one
    fixed statement, each page under its own ``statement_timeout``
    (:func:`taskq.backend._txn_gucs.bounded_batch_gucs`, the sweeps'
    discipline, cumulative ``transaction_timeout`` included)
    and its own plan-cache pin, instead of one UPDATE taking row locks
    over the whole member set for a transaction's length. Pages commit
    one at a time on a connection we own, so a mid-drain failure leaves
    partial progress a re-run continues (already-cancelled members no
    longer match the page predicate and the cursor resumes past them),
    the same deliberately non-atomic contract the bulk-cancel drain
    documents; on a caller-supplied connection already inside a
    transaction (the terminal-outcome hook path) the pages ride that
    transaction as savepoints and a deadlock propagates to the caller,
    whose transaction is dead regardless, so the retry below is
    meaningless there and is skipped. Deadlocks on an owned connection
    retry per page (3 attempts, exponential backoff with jitter), the
    same discipline ``_drain_cancel_batches`` uses: the page re-runs on
    a clean snapshot, its predicate no longer matches rows an earlier
    committed page cancelled, and nothing is counted twice.

    The batches row flips to ``'aborted'`` first, before the drain:
    every completion path (the terminal hook's ``complete_batch`` and
    the leader's stale-batch sweep) guards on ``status = 'active'``, so
    the flip is what decides abort-wins-over-complete for the whole
    call. Flipping after the drain would expose every committed page's
    cancellations to a concurrent completion arbiter through the pages'
    commits, a race the single-statement form never had (its
    cancellations were invisible until the one transaction committed).

    The flip itself is bounded: it runs through the same
    :func:`_bounded_batches_row_wait` wrapper the counter writes use (a
    savepoint-scoped ``lock_timeout``, the counter budget). The row is
    contended from the same two sides (other members' terminal-write
    tails, a streaming append's membership lock) and the flip runs on the
    same terminal-write path (the threshold hook), so an unbounded park
    here would hold a worker slot behind exactly the holder the counter
    writes skip. When the budget expires the abort is DELAYED, not
    failed: the call returns 0 having written nothing, because draining
    members behind a still-``'active'`` row would expose every committed
    page's cancellations to a concurrent completion arbiter, the race the
    flip-first order exists to close. The batch stays ``'active'`` for
    the next threshold-triggered abort or the stale-batch sweep to
    re-arbitrate, and the caller's transaction (the hook path) survives
    the raw 55P03 the bounded wait raised under it, the same savepoint
    discipline the counter skips document.

    *batch_size* pages the drain (the bulk-cancel path's page size,
    :data:`taskq.constants.DEFAULT_EVENT_WRITER_BATCH_SIZE`).
    """
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    filter_json = _batch_filter_json(batch_id)

    # The batches-row flip first: see the docstring. One small
    # transaction (a real one on an owned connection, a savepoint inside
    # a caller's), the same wrapper the pages below use and the same
    # bounded batches-row wait the counter writes get: the bare execute
    # this replaced parked unbounded behind a streaming append's
    # membership lock on the terminal-write path.
    try:
        await _bounded_batches_row_wait(conn, lambda: conn.execute(sql.abort_batch_row, batch_id))
    except LockNotAvailableError:
        # The flip is delayed: the row stays 'active', the savepoint
        # rollback already restored the caller's scope to usable, and
        # the abort must not proceed without the flip (the docstring's
        # flip-first rationale), so the call writes nothing and returns
        # 0. The next threshold-triggered abort or the stale-batch sweep
        # re-arbitrates. Debug, not warning: the same optimistic-CAS
        # miss class the delayed completion and the counter skips log at,
        # an expected outcome under concurrency that reconciliation
        # covers; the event keeps the delay traceable to its cause.
        logger.debug(
            "batch-abort-row-lock-timeout",
            kind="batch",
            batch_id=str(batch_id),
            write="abort_row",
        )
        return 0

    async def _one_page(cursor: UUID) -> asyncpg.Record | None:
        """One committed (or savepoint-scoped) windowed cancel page."""
        # statement_count=1 is the page statement. The derivation separately
        # charges the fused capture/bound (plan-cache pin included); a nested
        # page's fused restore is excluded by the same contract.
        async with bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=1,
            force_custom_plan=True,
        ):
            return await conn.fetchrow(sql.abort_batch_jobs, filter_json, cursor, batch_size)

    total = 0
    cursor = _UUID_MIN
    while True:
        rec: asyncpg.Record | None = None
        # On a caller's transaction a deadlock aborts it for good: there
        # is nothing to retry into, so the exception propagates (the
        # caller's rollback also discards the flip above, restoring the
        # pre-call state whole).
        attempts = 1 if conn.is_in_transaction() else _ABORT_DRAIN_RETRIES
        for attempt in range(attempts):
            try:
                rec = await _one_page(cursor)
                break
            except asyncpg.DeadlockDetectedError:
                if attempt == attempts - 1:
                    raise
                await asyncio.sleep(deadlock_backoff_seconds(attempt))
        # Termination keys on the window count, not the aborted count:
        # a row windowed by the CTE that a dispatcher claims
        # (pending -> running) between the snapshot and the row lock
        # fails the epq re-check and drops out of `aborted`, so an
        # aborted-count termination could abandon the tail of a full
        # window. A window under the page size is the drained end.
        matched = int(rec["matched_count"]) if rec is not None else 0
        total += int(rec["aborted_count"]) if rec is not None else 0
        if matched < batch_size:
            break
        last_id = rec["last_id"] if rec is not None else None
        # A full window always carries a cursor (matched_count ==
        # batch_size implies a non-empty array); the None branch keeps
        # the type checker honest rather than ever re-walking from the
        # bottom of the key space.
        if last_id is None:  # pragma: no cover - full windows always carry one
            break
        cursor = last_id
    return total


async def complete_batch(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
) -> bool:
    """Mark a batch as complete.  No-op if the batch is already terminal
    or any member job is still non-terminal.

    Returns ``True`` when the attempt arbitrated (it sought the batches
    row and ran -- or was granted/delayed on -- the completion write) and
    ``False`` when it gated out at the tail-shape probe without touching
    the row; see the closing docstring paragraph for why the distinction
    matters on the transactional-caller shape.

    Completion is arbitrated against the batches row, in this statement's
    own snapshot: a caller acting on a stale count (two members
    terminating concurrently can each read the other as non-terminal) can
    delay completion but never complete prematurely -- the guard in
    ``_COMPLETE_BATCH_SQL`` re-checks open members in its own snapshot --
    an optimistic attempt after any terminal member is always safe, and
    the attempt that runs after the last member turns terminal lands.

    The attempt is TAIL-GATED first: one cheap open-member count, and a
    mid-drain snapshot (more than ``_COMPLETE_TAIL_RECHECK_MAX_OPEN``
    members open) returns immediately without touching the row -- the
    attempt would veto anyway, and seeking the batches row there would
    re-create the per-job row-lock queue the guarded counter reset
    removed. A gated-out attempt is UNORDERED with its caller's own
    commit (the transactional-caller shape, ``connection=`` inside an
    open transaction): the caller's terminal write is not yet committed,
    so no later attempt's snapshot is ordered after it either, and the
    transactional caller owes the batch a post-commit re-arbitration --
    the backend surfaces the gate-out to its caller, and the caller
    honors it by calling ``complete_batch(batch_id)`` again (no
    ``connection=``) once its transaction has ended: that attempt's
    snapshot postdates every commit, so the last committer's reissue
    lands. On the autonomous shape (no open transaction -- the
    consumer's hook runs after ``consume_one_job``'s transaction has
    committed) no reissue is owed: the last hook to execute postdates
    every writer's commit, its probe sees zero open members, and it
    lands.

    A tail-shaped attempt takes the batches row lock with a BOUNDED
    BLOCKING wait (a savepoint scopes a transaction-local
    ``lock_timeout``, the counter writes' machinery): the grant sequences
    the completion write's fresh snapshot after every earlier holder's
    commit -- the counter reset's lock handoff provides this
    ordering, and it is what makes the attempt after the last
    terminal write land instead of leaving an all-terminal batch
    'active' for the sweep. On expiry -- the streaming appender holding
    the membership lock across its chunks (see _enqueue.py's
    _lock_batch_membership), the one unbounded holder class -- the
    attempt is a DELAY, not an error: a READ COMMITTED snapshot cannot
    see the appender's uncommitted member INSERT, so completing now
    would be precisely the premature completion the guard exists to
    prevent. The row stays ``'active'``, the append commits, and the
    next terminal hook or the leader's ``complete_stale_batches`` sweep
    re-arbitrates against the now-visible membership. Nothing raises, so
    the handshake is safe inside a caller's open transaction: a lock
    refusal that raised would leave that transaction aborted and roll
    back the terminal write beside it. The lock is held to the
    completion write's own commit -- the lock and the write run inside
    one transaction (the caller's own on the transactional-caller
    shape, the bounded wait's on the autonomous shape), so an appender
    arriving after the grant serializes behind the completion instead
    of racing it. Running the write OUTSIDE the wait's transaction (the
    autonomous shape's former shape: the handshake's commit released
    the row before the write ran) re-opens the premature completion the
    handshake exists to close -- an appender that takes the row in the
    gap holds it past the write's snapshot, and the post-wait EPQ
    re-check re-evaluates the guard against that original snapshot, so
    the just-committed member is invisible and the batch flips
    'complete' holding a pending member (pinned red-then-green by
    test_review_terminal_batches_pg.py's grant-gap test). It also parks
    the write unbounded behind exactly the holder class the bounded
    wait exists for.

    Returns ``True`` when the attempt ARBITRATED -- it sought the row and
    ran (or was granted/delayed on) the completion write -- and ``False``
    when it gated out at the tail-shape probe (mid-drain, more than
    ``_COMPLETE_TAIL_RECHECK_MAX_OPEN`` members open) without touching
    the row. The distinction matters for the transactional-caller shape
    (``connection=`` inside an open transaction): a gated-out attempt is
    not ordered against the caller's own still-uncommitted terminal
    write, so the caller's commit escapes every attempt's snapshot and
    the transactional caller owes the batch one post-commit
    re-arbitration (see ``PostgresBackend.complete_batch``, which
    surfaces the gate-out as its ``True`` reissue-owed return). An
    attempt that arbitrated is ordered by the row lock (its grant
    postdates every earlier holder's commit) or was a veto/delay the
    guard's own snapshot produced, which the remaining members' hooks
    re-arbitrate.
    """
    open_members: int | None = await conn.fetchval(sql.count_batch_non_terminal, str(batch_id))
    if open_members is None or open_members > _COMPLETE_TAIL_RECHECK_MAX_OPEN:
        return False

    async def _lock_then_complete() -> asyncpg.Record | None:
        # The seat-taking grant and the guarded completion write in the
        # wait's own transaction: the row lock spans both statements, so
        # the write's snapshot postdates the grant and no appender can
        # take the row between them (see the docstring's gap paragraph).
        locked: asyncpg.Record | None = await conn.fetchrow(sql.lock_batch_row, batch_id)
        if locked is None:
            return None
        return await conn.fetchrow(sql.complete_batch, batch_id, str(batch_id))

    try:
        locked = await _bounded_batches_row_wait(
            conn,
            _lock_then_complete,
        )
    except LockNotAvailableError:
        # Debug, not warning: the same optimistic-CAS miss class as the
        # guard's own veto (a concurrent writer won the arbitration),
        # an expected outcome under concurrency that reconciliation
        # already covers; the log line exists so a delayed completion is
        # traceable to its cause when someone asks why a batch with all
        # terminal members is still 'active'.
        logger.debug(
            "complete_batch_delayed_membership_lock",
            kind="batch",
            batch_id=str(batch_id),
        )
        return True
    if locked is None:
        # Either the row vanished between the probe and the grant (pruned)
        # or the completion write's own guard vetoed on an open member.
        # Both wrote nothing; the attempt still arbitrated (True), and the
        # remaining members' hooks or the stale-batch sweep re-arbitrate.
        return True
    return True


async def count_batch_non_terminal(
    conn: ConnLike,
    sql: BatchSql,
    batch_id: UUID,
) -> int:
    """Count non-terminal member jobs for a batch."""
    return await conn.fetchval(sql.count_batch_non_terminal, str(batch_id))


async def list_batches(
    conn: ConnLike,
    sql: BatchSql,
    filter: BatchFilter,
) -> list[tuple[BatchRow, BatchCounts]]:
    """List batches with live job-count aggregates, filtered by the given
    :class:`BatchFilter`.

    Keyset-paginated on ``(created_at, id)`` DESC via ``filter.cursor``
    (see :func:`~taskq.backend._cursor.encode_batch_cursor`), mirroring
    ``_list_jobs``. Both columns are ordered in the same direction, so
    the seam is one row-wise comparison and the ordering is total --
    ``created_at`` alone is not, because it defaults to ``now()``, the
    transaction timestamp.
    """
    parts: list[str] = []
    params: list[object] = []
    idx = 1

    if filter.queue is not None:
        parts.append(f"AND b.queue = ${idx}")
        params.append(filter.queue)
        idx += 1

    if filter.active is not None:
        if filter.active:
            parts.append("AND b.status = 'active'")
        else:
            parts.append("AND b.status IN ('complete', 'aborted')")

    if filter.batch_id is not None:
        parts.append(f"AND b.id = ${idx}")
        params.append(filter.batch_id)
        idx += 1

    if filter.cursor is not None:
        # Why a row-wise comparison and not `created_at < $n OR (= AND id <
        # $m)`: one tuple compare is what stays correct once `id` is ordered
        # with the primary column rather than against it, which is the shape
        # the admin keyset settled on in 2569da5. `id` is UUIDv7 and
        # therefore time-ordered, so `id DESC` agrees with `created_at DESC`
        # instead of fighting it -- the tiebreaker only decides rows written
        # inside one transaction, where `now()` stamps them all identically.
        #
        # decode_batch_cursor returns a datetime and a UUID, never the raw
        # text: asyncpg types each placeholder from its `::` cast and refuses
        # a str for timestamptz/uuid, the DataError that 500'd every admin
        # job-list page turn before that same fix.
        cursor_created_at, cursor_id = decode_batch_cursor(filter.cursor)
        parts.append(f"AND (b.created_at, b.id) < (${idx}::timestamptz, ${idx + 1}::uuid)")
        params.extend([cursor_created_at, cursor_id])
        idx += 2

    parts.append(f"ORDER BY b.created_at DESC, b.id DESC LIMIT ${idx}")
    params.append(filter.limit)

    full_sql = sql.list_batches_base + " " + " ".join(parts)
    rows = await conn.fetch(full_sql, *params)
    return [(_batch_row_from_record(r), _batch_counts_from_record(r)) for r in rows]


async def prune_old_batches(
    conn: ConnLike,
    sql: BatchSql,
    cutoff: datetime,
    *,
    drain_gate: Callable[[], bool] | None = None,
    statement_timeout_ms: int | None = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    batch_size: int = DEFAULT_CHUNK_SIZE,
) -> int:
    """Delete completed batches older than *cutoff* that have no remaining
    member jobs, one bounded batch at a time, and return the total number
    of rows deleted.

    Each call of the underlying statement deletes at most *batch_size*
    rows (the ``_COMPLETE_STALE_BATCHES_SQL`` windowing shape); this
    function drains the eligible set by repeating it until a window comes
    back short, so one call still reports the whole day's deletion count.
    Every statement is self-committing, so a drain stopped by an error
    keeps its progress and the next call resumes the remainder. The count
    comes from the statement itself (a COUNT over its RETURNING set), not
    from materialising ids only to count them.

    *drain_gate* is called before every batch, the first included; a
    ``False`` return stops the drain between batches (committed batches
    stay committed) and returns the partial total. A stopped drain is
    deliberately not an error: the caller owns whether the remainder is
    retried.

    *statement_timeout_ms* defaults to
    :data:`~taskq.constants.DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS` and runs each
    batch inside the shared :func:`taskq.backend._txn_gucs.bounded_batch_gucs`
    scope (``statement_count=1``), so one committed batch cannot outlive the
    server-side bound whatever the backlog behind it. Pass ``None`` explicitly
    to opt out and run each batch autocommit without setting a statement
    timeout.

    The drain reports its committed row count and duration on every exit
    path, a partial or aborted drain included: the operator sees how far a
    stopped prune got, not only whether the final call succeeded.
    """
    validate_positive("batch_size", batch_size)
    if statement_timeout_ms is not None:
        validate_positive("statement_timeout_ms", statement_timeout_ms)
    started = time.monotonic()
    total = 0
    drained = False
    failed = False
    try:
        while True:
            if drain_gate is not None and not drain_gate():
                break
            if statement_timeout_ms is None:
                count: int = await conn.fetchval(sql.prune_old_batches, cutoff, batch_size)
            else:
                async with bounded_batch_gucs(
                    conn,
                    statement_timeout_ms=statement_timeout_ms,
                    statement_count=1,
                ):
                    count = await conn.fetchval(sql.prune_old_batches, cutoff, batch_size)
            total += count
            if count < batch_size:
                drained = True
                break
    except BaseException:
        failed = True
        raise
    finally:
        # A failed call with no commits emits no fabricated zero-row sample;
        # committed partial progress is always countable on the metric plane.
        if total > 0 or not failed:
            record_sweep_rows("batch_prune", total)
        # A failure summary is an anomaly, not a happy-path completion:
        # its own event keeps the partial count visible in every event stream.
        (logger.warning if failed else logger.info)(
            "batch-prune-aborted" if failed else "batches pruned",
            kind="batch",
            rows=total,
            drained=drained,
            duration_ms=int((time.monotonic() - started) * 1000),
        )
    return total


async def enqueue_batch_atomic(
    pool: "asyncpg.Pool",
    schema: str,
    sql: SqlTemplates,
    batch_sql: BatchSql,
    items: Iterable[EnqueueArgs],
    *,
    batch_id: UUID,
    batch_row: BatchRow | None,
    finalizer_args: EnqueueArgs | None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    connection: ConnLike | None = None,
) -> list[JobRow]:
    """Enqueue all items in one transaction scope, stamping each with
    ``metadata.batch_id``.  Optionally insert a batch row and enqueue a
    finalizer job.

    *connection* joins the caller's transaction scope instead of checking
    a pool connection out: ``async with connection.transaction()`` is a
    nested ``SAVEPOINT`` when the caller already has a transaction open,
    so a refusal here rolls back only this call's rows and leaves the
    caller's transaction usable, and it is a real transaction on a bare
    caller connection. With no *connection* the same core runs on a
    bounded pool checkout.

    Write order follows what the batch row already knows. A sized batch
    (``expected_size > 0``) writes the finalizer, then the batch row, then
    the member chunks, so a duplicate ``batch_id`` refuses before any
    member admission or insert work runs. A streaming batch
    (``expected_size == 0``, or no batch row) writes the members first,
    because its final size is only known once the iterable is drained.
    Either way the rows come back as ``[*members, finalizer]``: the
    positional contract ``JobsClient`` slices member handles and the
    finalizer handle from.

    The finalizer is not stamped with ``batch_id`` metadata to prevent
    deadlocks.

    Consumes the iterable lazily in chunks of *chunk_size*, never
    materializes the full list.  On any exception (including generator
    failure mid-stream) the scope is rolled back and the exception
    re-raised.
    """
    if connection is not None:
        return await _enqueue_batch_atomic_scoped(
            pool,
            connection,
            schema,
            sql,
            batch_sql,
            items,
            batch_id=batch_id,
            batch_row=batch_row,
            finalizer_args=finalizer_args,
            chunk_size=chunk_size,
        )
    async with _bounded_checkout(pool, "enqueue_batch_atomic") as conn:
        return await _enqueue_batch_atomic_scoped(
            pool,
            conn,
            schema,
            sql,
            batch_sql,
            items,
            batch_id=batch_id,
            batch_row=batch_row,
            finalizer_args=finalizer_args,
            chunk_size=chunk_size,
        )


async def _enqueue_batch_atomic_scoped(
    pool: "asyncpg.Pool",
    conn: ConnLike,
    schema: str,
    sql: SqlTemplates,
    batch_sql: BatchSql,
    items: Iterable[EnqueueArgs],
    *,
    batch_id: UUID,
    batch_row: BatchRow | None,
    finalizer_args: EnqueueArgs | None,
    chunk_size: int,
) -> list[JobRow]:
    """The connection-bound core of :func:`enqueue_batch_atomic`.

    *conn* is the caller's connection or a pool checkout, and the
    transaction scope entered here is the whole call's atomic unit. *pool*
    only feeds the chunk inserts' own pool fallback; every statement of
    this call runs on *conn*. The sized/streaming write order, chunk
    coordinates and finalizer linkage are the shared driver-free plan in
    :mod:`taskq.backend._batch_atomic`; this function supplies the two
    PostgreSQL pieces: committed chunks on *conn* and the SQL batch-row
    insert with its unique-violation translation.
    """

    async def _write_chunk(chunk: list[EnqueueArgs], index_base: int) -> list[JobRow]:
        return await _enqueue_atomic_chunk(pool, conn, sql, schema, chunk, index_base=index_base)

    async def _write_batch_row(
        row: BatchRow, expected_size: int, finalizer_job_id: UUID | None
    ) -> None:
        await _create_atomic_batch_row(
            conn, batch_sql, row, expected_size=expected_size, finalizer_job_id=finalizer_job_id
        )

    async with conn.transaction():
        return await run_atomic_batch_plan(
            items,
            batch_id=batch_id,
            batch_row=batch_row,
            finalizer_args=finalizer_args,
            chunk_size=chunk_size,
            enqueue_chunk=_write_chunk,
            create_batch_row=_write_batch_row,
        )


async def _enqueue_atomic_chunk(
    pool: "asyncpg.Pool",
    conn: ConnLike,
    sql: SqlTemplates,
    schema: str,
    chunk: list[EnqueueArgs],
    *,
    index_base: int,
) -> list[JobRow]:
    """Insert one chunk of an atomic batch on the call's own connection.

    *index_base* is the chunk's stream-global coordinate for the bulk
    core's per-item annotations.
    """
    return await _enqueue_batch(
        pool,
        sql,
        schema,
        chunk,
        connection=conn,
        # Explicit, not defaulted: these chunks share the atomic
        # transaction, so per-chunk admission accumulates to the true
        # aggregate, a default flip must not silently disarm it.
        enforce_max_pending=True,
        # Why whole-call refusal: every chunk runs inside one shared
        # transaction, so the partition's insert-then-raise would insert
        # this chunk's admitted items only for the wrapper's rollback to
        # discard them, a misleading non-admission. All-or-nothing is the
        # atomic path's documented contract; the refusal raises here as
        # plain MaxPendingExceededError before any INSERT, and the rollback
        # discards earlier chunks. A capped finalizer actor takes the same
        # arm: it must abort the whole batch, not raise a one-item
        # partition refusal.
        refuse_whole_batch_on_cap=True,
        index_base=index_base,
    )


async def _create_atomic_batch_row(
    conn: ConnLike,
    batch_sql: BatchSql,
    batch_row: BatchRow,
    *,
    expected_size: int,
    finalizer_job_id: UUID | None,
) -> None:
    """Write the atomic call's ``batches`` row.

    *finalizer_job_id* names the row that actually landed: an idempotency
    collision returns the stored holder's id, not the never-inserted
    ``finalizer_args.id`` (the shared plan resolves it).
    """
    await create_batch(
        conn,
        batch_sql,
        batch_row.id,
        batch_row.queue,
        expected_size,
        batch_row.failure_threshold,
        finalizer_job_id,
        batch_row.originating_actor,
    )
