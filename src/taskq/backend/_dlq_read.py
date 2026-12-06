"""Dead-letter queue read seams for :class:`PostgresBackend`.

The paged open list, the keyed get, the locked entry read the redrive CAS
uses, and the query builders both this module and the mutating
``_dlq.py`` share. Splitting reads from the redrive/discard/prune writers
keeps each module single-responsibility and mirrors the
``_reads.py`` / ``_terminal.py`` layout the rest of the backend uses.

Every page is a keyset range over the partial indexes, so a filtered page
is one index scan with no sort: the predicates and the ``(entered_at,
dead_letter_id)`` tuple are the exact shape of the open indexes in
``01.00.48_01``.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Final
from uuid import UUID

import asyncpg

from taskq.backend._protocol import ConnLike, JobId
from taskq.connections import (
    CheckoutPool,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the shared bounded pool checkout; a local copy would drift from the release discipline.
)
from taskq.constants import require_schema
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    decode_dead_letter_cursor,
    encode_dead_letter_cursor,
    parse_dead_letter_owner_kind,
    parse_dead_letter_reason,
    parse_dead_letter_source_status,
    parse_dead_letter_state,
)

__all__ = [
    "_entry_from_record",
    "_filter_conditions",
    "_get_dead_letter",
    "_list_dead_letters",
    "_load_entry_for_update",
    "_page_query",
]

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
