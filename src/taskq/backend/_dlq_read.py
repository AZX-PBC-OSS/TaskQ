"""Dead-letter queue read seams for :class:`PostgresBackend`.

The paged open list, the keyed get, the bounded open-queue summary, the
locked entry read the redrive CAS uses, and the query builders both this
module and the mutating ``_dlq.py`` share. Splitting reads from the
redrive/discard/prune writers keeps each module single-responsibility and
mirrors the ``_reads.py`` / ``_terminal.py`` layout the rest of the backend
uses.

The open-queue sample statement lives here rather than in the worker's
leader-sweep bundle so the backend read and the leader's depth/age gauges
execute one statement (``taskq.backend`` may not import ``taskq.worker``).

Every page is a keyset range over the partial indexes, so a filtered page
is one index scan with no sort: the predicates and the ``(entered_at,
dead_letter_id)`` tuple are the exact shape of the open indexes in
``01.00.48_01``.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Final, cast
from uuid import UUID

import asyncpg

from taskq.backend._protocol import ConnLike, JobId, validate_dead_letter_summary_bounds
from taskq.backend._reads import (
    _POSTGRES_MAX_LIMIT,  # pyright: ignore[reportPrivateUsage]  # Why: the shared int8 LIMIT bound the sibling operational reads clamp their look-ahead to; a local copy would drift.
    _statement_timeout_ms,  # pyright: ignore[reportPrivateUsage]  # Why: the shared seconds-to-int4 statement_timeout conversion; a local copy would drift from the sibling reads' floor/clamp rules.
)
from taskq.connections import (
    CheckoutPool,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the shared bounded pool checkout; a local copy would drift from the release discipline.
)
from taskq.constants import require_schema
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    decode_dead_letter_cursor,
    encode_dead_letter_cursor,
    parse_dead_letter_owner_kind,
    parse_dead_letter_reason,
    parse_dead_letter_source_status,
    parse_dead_letter_state,
)

__all__ = [
    "_QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE",
    "_dead_letter_summary",
    "_entry_from_record",
    "_filter_conditions",
    "_get_dead_letter",
    "_list_dead_letters",
    "_load_entry_for_update",
    "_page_query",
]

#: TaskQ's first migration key: its presence proves the schema is a TaskQ
#: installation rather than an unrelated schema that happens to be missing
#: the episode table.
_INITIAL_MIGRATION_KEY: Final = "01.00.00_01:pre"

#: The migration that creates ``dead_letter_entries``. A ledger without it is
#: a supported pre-``01.00.48`` installation; a ledger with it and no table is
#: schema drift, which must surface rather than masquerade as "not installed".
_DEAD_LETTER_MIGRATION_KEY: Final = "01.00.48_01:pre"

#: The open dead-letter queue's depth and oldest-episode age, one statement
#: so both readings describe the same moment (``$1`` is the caller's
#: ``sample_cap`` plus one look-ahead row).
#:
#: BOTH scalar subqueries are served by ``dead_letter_entries_open_entered_idx``
#: (partial on ``state = 'open'``, keyed ``entered_at DESC, dead_letter_id DESC``)
#: and read a bounded number of index tuples: the depth arm stops at the
#: ``LIMIT`` and the age arm is a ``min()`` the planner answers with one
#: backward index tuple. The explicit ``ORDER BY`` on the depth arm's index
#: keys is load-bearing, not decoration: without it the planner answers the
#: bare ``WHERE state = 'open'`` with a sequential scan once the open
#: population looks cheap to walk, exactly the unbounded read the cap exists
#: to prevent (``tests/test_dlq_leader_observability.py`` pins the plan).
#:
#: The age arm wraps ``min()`` in a scalar subquery rather than selecting the
#: aggregate beside the depth count: the MIN/MAX index optimization only
#: applies to a bare aggregate target, so a same-level
#: ``EXTRACT(... - min(entered_at))`` would walk the whole open index to
#: compute the minimum. ``statement_timestamp()`` (stable) is the same
#: two-clock rule the sibling samplers follow, and the subtraction itself is
#: one server-side expression, so the age is measured on the database clock.
#: ``min()`` over an empty population is NULL, which the caller publishes as
#: no open episode (never a fabricated age).
_QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE = (
    "SELECT "
    "(SELECT count(*) FROM ("
    'SELECT 1 FROM "{schema}".dead_letter_entries '
    "WHERE state = 'open' "
    "ORDER BY entered_at DESC, dead_letter_id DESC "
    "LIMIT $1) AS capped) AS depth, "
    "EXTRACT(EPOCH FROM (statement_timestamp() - ("
    'SELECT min(entered_at) FROM "{schema}".dead_letter_entries '
    "WHERE state = 'open')))::float8 AS oldest_age_seconds"
)

_SELECT_COLUMNS: Final = """
dead_letter_id, source_job_id, source_attempt, source_finished_at,
actor, queue, error_class, original_status, dlq_reason, owner_kind,
flow_id, step_key, has_batch_id, entered_at, state, request_id,
redriven_job_id, closed_at, closed_by, close_reason
"""


def _entry_from_record(rec: asyncpg.Record) -> DeadLetterEntry:
    return DeadLetterEntry(
        dead_letter_id=rec["dead_letter_id"],
        source_job_id=JobId(rec["source_job_id"]),
        source_attempt=int(rec["source_attempt"]),
        source_finished_at=rec["source_finished_at"],
        actor=rec["actor"],
        queue=rec["queue"],
        error_class=rec["error_class"],
        original_status=parse_dead_letter_source_status(rec["original_status"]),
        dlq_reason=parse_dead_letter_reason(rec["dlq_reason"]),
        owner_kind=parse_dead_letter_owner_kind(rec["owner_kind"]),
        flow_id=rec["flow_id"],
        step_key=rec["step_key"],
        has_batch_id=bool(rec["has_batch_id"]),
        entered_at=rec["entered_at"],
        state=parse_dead_letter_state(rec["state"]),
        request_id=rec["request_id"],
        redriven_job_id=rec["redriven_job_id"],
        closed_at=rec["closed_at"],
        closed_by=rec["closed_by"],
        close_reason=rec["close_reason"],
    )


def _filter_conditions(filters: DeadLetterFilter) -> tuple[list[str], list[object]]:
    """Render the filter predicates, numbered from ``$1``.

    The ``state = 'open'`` predicate is added by the caller: it is the
    surface's scope, not a caller-selectable filter.
    """
    conditions: list[str] = []
    params: list[object] = []

    def add(column: str, value: object) -> None:
        params.append(value)
        conditions.append(f"{column} = ${len(params)}")

    if filters.actor is not None:
        add("actor", filters.actor)
    if filters.queue is not None:
        add("queue", filters.queue)
    if filters.error_class is not None:
        add("error_class", filters.error_class)
    if filters.dlq_reason is not None:
        add("dlq_reason", filters.dlq_reason)
    if filters.owner_kind is not None:
        add("owner_kind", filters.owner_kind)
    if filters.source_job_id is not None:
        add("source_job_id", filters.source_job_id)
    return conditions, params


def _page_query(
    *,
    schema: str,
    conditions: list[str],
    params: list[object],
    limit: int,
    cursor: tuple[object, ...] | None,
    for_update: bool,
) -> tuple[str, list[object]]:
    """Render one keyset page of open entries, newest first.

    The row-wise ``(entered_at, dead_letter_id) <`` predicate is the exact
    shape of every partial open index, so a page is an index range read
    rather than a sort over the queue.
    """
    bound = list(params)
    if cursor is not None:
        ts, dead_letter_id = cursor
        bound.append(ts)
        bound.append(dead_letter_id)
        conditions = [
            *conditions,
            f"(entered_at, dead_letter_id) < (${len(bound) - 1}::timestamptz, ${len(bound)}::uuid)",
        ]
    bound.append(limit)
    limit_slot = len(bound)
    where = " AND ".join(conditions) if conditions else "TRUE"
    lock = " FOR UPDATE SKIP LOCKED" if for_update else ""
    sql = (
        f'SELECT {_SELECT_COLUMNS} FROM "{schema}".dead_letter_entries '  # Why: only the validated schema identifier is interpolated; every value is a $N bind.
        f"WHERE {where} "
        "ORDER BY entered_at DESC, dead_letter_id DESC "
        f"LIMIT ${limit_slot}{lock}"
    )
    return sql, bound


async def _list_dead_letters(
    pool: CheckoutPool,
    schema: str,
    filters: DeadLetterFilter,
    *,
    limit: int,
    cursor: str | None,
) -> DeadLetterPage:
    require_schema(schema)
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")
    conditions, params = _filter_conditions(filters)
    conditions = ["state = 'open'", *conditions]
    decoded = None if cursor is None else decode_dead_letter_cursor(cursor)
    sql, bound = _page_query(
        schema=schema,
        conditions=conditions,
        params=params,
        limit=limit,
        cursor=decoded,
        for_update=False,
    )
    async with _bounded_checkout(pool, "list_dead_letters") as conn:
        records = await conn.fetch(sql, *bound)
    entries = [_entry_from_record(rec) for rec in records]
    next_cursor = (
        encode_dead_letter_cursor(entries[-1].entered_at, entries[-1].dead_letter_id)
        if entries and len(entries) == limit
        else None
    )
    return DeadLetterPage(entries=entries, next_cursor=next_cursor)


async def _dead_letter_summary(
    pool: asyncpg.Pool,
    schema: str,
    *,
    sample_cap: int,
    timeout: float,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes SET LOCAL statement_timeout inside the transaction, the server-side bound an enclosing asyncio.timeout() cannot provide.
) -> DeadLetterSummary:
    """Bounded open-queue snapshot (see ``Backend.dead_letter_summary``).

    One ``READ ONLY`` transaction with a server-side ``statement_timeout``
    wraps a single sample statement: the capped depth stops one row past the
    caller's ``sample_cap`` (so truncation is distinguishable from an
    exactly-at-cap population) and the oldest-open age is a separate bounded
    index read, so the age stays exact even when the depth is truncated. The
    same *timeout* budget bounds pool acquisition and the server-side statement.

    A missing ``dead_letter_entries`` table is classified against the
    migration ledger before it is tolerated: only a TaskQ schema that recorded
    its initial migration and not the one that creates the table is a
    supported pre-``01.00.48`` installation (``installed=False``). An
    unmigrated/wrong schema and a post-``01.00.48`` schema whose table went
    missing re-raise, so the client's ``SchemaNotMigratedError`` translation
    and the missing-table diagnostic are preserved rather than masked as a
    healthy empty queue.
    """
    validate_dead_letter_summary_bounds(sample_cap=sample_cap, timeout=timeout)
    require_schema(schema)
    sample_sql = _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE.format(schema=schema)
    # One row past the cap makes "at cap" distinguishable from "over cap".
    fetch_limit = min(sample_cap + 1, _POSTGRES_MAX_LIMIT)
    statement_timeout_ms = _statement_timeout_ms(timeout)
    async with _bounded_checkout(  # noqa: SIM117  # Why: the transaction context needs the connection this checkout binds; the two cannot be flattened.
        pool, "dead_letter_summary", acquire_timeout=timeout
    ) as conn:
        async with conn.transaction(readonly=True):
            # set_config binds; SET LOCAL cannot. force_custom_plan replans
            # against the tables' CURRENT shape, so a generic plan formed while
            # the open population was small cannot outlive it. A practically
            # unbounded LIMIT otherwise prices a bitmap scan plus sort above
            # the ordered index walk; disable both alternatives for this
            # transaction. The sort pin also keeps time-ordered UUIDv7 ids on
            # the open-entered index rather than the narrower open-source one.
            # All four GUCs reset with the transaction.
            await conn.execute(
                "SELECT set_config('statement_timeout', $1, true), "
                "set_config('plan_cache_mode', 'force_custom_plan', true), "
                "set_config('enable_bitmapscan', 'off', true), "
                "set_config('enable_sort', 'off', true)",
                f"{statement_timeout_ms}ms",
            )
            try:
                # The savepoint is what makes the missing-table classification
                # possible: the failed statement aborts its own subtransaction,
                # leaving the outer transaction clean for the ledger read.
                async with conn.transaction():
                    sample = await conn.fetchrow(sample_sql, fetch_limit)
            except asyncpg.UndefinedTableError:
                if not await _predates_dead_letter_table(conn, schema):
                    raise
                return DeadLetterSummary(
                    installed=False,
                    open_count=0,
                    truncated=False,
                    sample_cap=sample_cap,
                    oldest_open_age_seconds=None,
                )
    assert sample is not None  # the two-scalar SELECT always answers one row
    depth = int(sample["depth"])
    oldest_age = sample["oldest_age_seconds"]
    truncated = depth > sample_cap
    return DeadLetterSummary(
        installed=True,
        open_count=sample_cap if truncated else depth,
        truncated=truncated,
        sample_cap=sample_cap,
        oldest_open_age_seconds=None if oldest_age is None else float(oldest_age),
    )


async def _predates_dead_letter_table(conn: ConnLike, schema: str) -> bool:
    """Whether *schema* is a migrated TaskQ installation predating the DLQ.

    True only when the ledger records TaskQ's initial migration and not the
    one that creates ``dead_letter_entries``. A missing ledger table, an
    empty ledger, an unrelated ledger, and a post-``01.00.48`` ledger are all
    ``False``: the caller re-raises the original ``UndefinedTableError`` so
    the missing table is never reported as a healthy, empty queue.
    """
    # Function-local: the migration runner is not part of the backend import
    # surface, and this path only runs when the episode table is missing; its
    # ledger reader already answers "no table" as an empty applied set.
    from taskq.migrate import list_applied

    applied = await list_applied(cast("asyncpg.Connection", conn), schema)
    return _INITIAL_MIGRATION_KEY in applied and _DEAD_LETTER_MIGRATION_KEY not in applied


async def _get_dead_letter(
    pool: CheckoutPool,
    schema: str,
    dead_letter_id: UUID,
) -> DeadLetterEntry | None:
    require_schema(schema)
    async with _bounded_checkout(pool, "get_dead_letter") as conn:
        rec = await conn.fetchrow(_get_entry_sql(schema), dead_letter_id)
    return None if rec is None else _entry_from_record(rec)


async def _load_entry_for_update(
    conn: ConnLike, schema: str, dead_letter_id: UUID
) -> DeadLetterEntry | None:
    rec = await conn.fetchrow(_load_entry_for_update_sql(schema), dead_letter_id)
    return None if rec is None else _entry_from_record(rec)


@lru_cache(maxsize=64)
def _get_entry_sql(schema: str) -> str:
    return (
        f'SELECT {_SELECT_COLUMNS} FROM "{schema}".dead_letter_entries '  # Why: only the validated schema identifier is interpolated; the id is a $1 bind.
        "WHERE dead_letter_id = $1"
    )


@lru_cache(maxsize=64)
def _load_entry_for_update_sql(schema: str) -> str:
    return (
        f'SELECT {_SELECT_COLUMNS} FROM "{schema}".dead_letter_entries '  # Why: only the validated schema identifier is interpolated; the id is a $1 bind.
        "WHERE dead_letter_id = $1 FOR UPDATE"
    )
