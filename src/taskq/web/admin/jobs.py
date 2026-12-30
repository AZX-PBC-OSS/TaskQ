"""Job detail admin page: full state, attempt history, event log.

Also includes the /jobs list page with live/archived tabs
to ensure route registration order (static paths before {job_id}).
"""

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncGenerator, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, cast
from urllib.parse import urlencode

import asyncpg
import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from jinja2 import Environment

from taskq._close import CLOSE_TIMEOUT_SECS
from taskq._json import dumps_str as _json_dumps_str
from taskq._query import InvalidQueryError
from taskq._shield import shield_with_retrieval
from taskq._text import truncate_with_dropped_count
from taskq.backend._cursor import CursorValue, JobOrdering, SortColumn
from taskq.backend._protocol import (
    BulkCancelResult,
    JobId,
    OperatorSnoozeRefusal,
    validate_operator_snooze_delay,
)
from taskq.backend._sql_fragments import (
    workflow_cancel_excluded_row,
    workflow_retry_excluded_row,
)
from taskq.constants import ADMIN_SNOOZE_MAX_SECONDS, MIN_DEFERRAL_INTERVAL
from taskq.exceptions import WorkflowCancellationRequiredError
from taskq.obs import record_sse_connection_closed, record_sse_listen_degraded, safe_str
from taskq.obs._redact_exc import mask_credentials_only
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool, pool_acquire_timeout
from taskq.web._sse_limit import (
    ADMIN_SSE_BUDGET_KEY,
    ADMIN_SSE_RETRY_AFTER,
    ManagedEventSourceResponse,
    SlotLease,
    acquire_pool_listen_slot,
    acquire_sse_slot,
    session_gate,
)
from taskq.web.admin._audit import (
    ACTION_JOB_BULK_CANCEL,
    ACTION_JOB_CANCEL,
    ACTION_JOB_SNOOZE,
    REASON_MAX_LENGTH,
    TARGET_TYPE_JOB,
    fold_principal_into_cancel_event,
    principal_subject,
    record_admin_action,
    record_admin_action_safe,
)
from taskq.web.admin._bounded_read import (
    PAGE_READ_DEADLINE_S,
    SINGLE_READ_DEADLINE_S,
    BoundedReader,
    bounded_reads,
)
from taskq.web.admin._bulk_cancel import (
    BULK_CANCEL_FILTER_PARAMS,
    BULK_CANCEL_FORM_FIELDS,
    BULK_CANCEL_MAPPED_PARAMS,
    BulkCancelTarget,
    bulk_cancel_review_digest,
    parse_bulk_cancel_target,
    parse_reviewed_digest,
    record_bulk_cancel_failure,
    record_bulk_cancel_summary,
)
from taskq.web.admin._constants import (
    _ACTIVE_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _ALL_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _FETCH_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _PAGE_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _TERMINAL_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    MAX_STREAM_CONSECUTIVE_FAILURES,
    form_text,
    parse_job_statuses,
    parse_job_tags,
    parse_text_filter,
    parse_time_filter,
    reject_unknown_form_fields,
    reject_unknown_query_params,
)
from taskq.web.admin._error_handling import PG_UNAVAILABLE_FAMILY
from taskq.web.admin._factory import (
    AdminRouter,
    get_admin_pool,
    get_backend,
    get_base_path,
    get_csrf_token,
    get_pg_pool,
    get_principal,
    get_realtime_ctx,
    get_schema,
    get_session_verifier,
    get_settings,
    get_stream_pool,
    get_templates,
    has_dedicated_stream_pool,
    live_admin_pool_resolver,
    require_actions_enabled,
    require_bulk_cancel_enabled,
    validate_csrf,
)
from taskq.web.admin._jsonb import decode_jsonb
from taskq.web.admin._pool_backend import AdminMutationBackend
from taskq.web.admin._state import AdminPoolUnavailableError

logger = structlog.get_logger("taskq.web.admin.jobs")

# ── Jobs list page constants ─────────────────────────────────────────────

# Sortable columns per tab, as the same :class:`SortColumn` the backend's
# ``list_jobs`` orderings are built from, so the admin's keyset and the
# client's page through one implementation instead of two that drift.
# ``descending`` here is a placeholder: the request's ``order`` supplies
# it in _build_order.  ``nullable`` marks the columns that take nulls
# last placement and therefore have a NULL range to page through.
_SORTABLE_LIVE: dict[str, SortColumn] = {
    "created_at": SortColumn("created_at", "ts", descending=True),
    "started_at": SortColumn("started_at", "ts", descending=True, nullable=True),
    "actor": SortColumn("actor", "text", descending=True),
    "queue": SortColumn("queue", "text", descending=True),
    "status": SortColumn("status", "text", descending=True),
    "attempt": SortColumn("attempt", "int", descending=True),
}
_SORTABLE_ARCHIVE: dict[str, SortColumn] = {
    "finished_at": SortColumn("finished_at", "ts", descending=True, nullable=True),
    "created_at": SortColumn("created_at", "ts", descending=True),
    "started_at": SortColumn("started_at", "ts", descending=True, nullable=True),
    "actor": SortColumn("actor", "text", descending=True),
    "queue": SortColumn("queue", "text", descending=True),
    "status": SortColumn("status", "text", descending=True),
    "attempt": SortColumn("attempt", "int", descending=True),
}

_TIME_RANGE_MAP: dict[str, timedelta] = {
    "5m": timedelta(minutes=5),
    "15m": timedelta(minutes=15),
    "1h": timedelta(hours=1),
    "6h": timedelta(hours=6),
    "24h": timedelta(hours=24),
    "7d": timedelta(days=7),
    "30d": timedelta(days=30),
}

# The filters both jobs routes honour. The count route accepts exactly these
# (the page's rows and its header count must describe one set), and the list
# route adds only its own paging/sort/toggle fields on top: one declaration,
# so a filter can never reach the page while the header count ignores it.
_FILTER_PARAMS: tuple[str, ...] = (
    "tab",
    "status",
    "actor",
    "queue",
    "error_class",
    "time_range",
    "time_from",
    "time_to",
    "identity_key",
    "fairness_key",
    "search",
    "tags",
)
_LIST_PARAMS: tuple[str, ...] = (
    *_FILTER_PARAMS,
    "cursor_at",
    "cursor_id",
    "cursor_dir",
    "sort",
    "order",
    "live",
)

_LIVE_COLS = (
    "id, actor, queue, status, created_at, scheduled_at, started_at, finished_at, "
    "CASE WHEN started_at IS NOT NULL AND finished_at IS NOT NULL "
    "  THEN extract(epoch from finished_at - started_at) * 1000 "
    "  ELSE NULL END AS duration_ms, "
    # The live twin of duration_ms: a running row has no finished_at, so
    # duration_ms is NULL while it runs and the Duration cell rendered a
    # dash for exactly the rows an operator most needs a number on. The
    # elapsed span is computed server-side against the database clock,
    # the same single-arbiter shape as lease_expired below it: started_at
    # is database-written, so measuring it against this process's clock
    # would skew the span by the app-to-database offset. clock_timestamp()
    # (volatile) is fine here because this is a projection over the ≤
    # page-size fetched rows, not a WHERE bound, so there is no index
    # condition to lose. Rendered only while status='running'; it
    # disappears the row transition terminal, where duration_ms takes
    # over as the settled value.
    "CASE WHEN status = 'running' AND started_at IS NOT NULL "
    "  THEN extract(epoch from clock_timestamp() - started_at) * 1000 "
    "  ELSE NULL END AS running_for_ms, "
    # retry_kind travels with max_attempts so the Attempt cell can mark the
    # ceiling inert on an indefinite-kind row instead of advertising a
    # budget the job is not enforcing (see docs/guides/retries.md).
    "attempt, max_attempts, retry_kind, priority, identity_key, fairness_key, "
    # The lease columns: lock_expires_at for display, and lease_expired
    # computed server-side against the database clock, the lease is
    # written by that clock, so "is it past" is a stored predicate, not a
    # Python-clock guess (the same domain-mixing rule _build_where applies
    # to time windows). The zombie-running shape (running, lease past)
    # must be visible on this page, not only on the gauge. Rows with a
    # cancel in flight are carved out the same way
    # taskq.jobs.running.lease_expired carves them: the reclaim sweep
    # deliberately waits out the cancel grace ladder for them, so a lease
    # expiring mid-cancel is the protocol working, not a zombie.
    "locked_by_worker, lock_expires_at, "
    "CASE WHEN status = 'running' AND cancel_phase = 0 "
    "  AND lock_expires_at < clock_timestamp() "
    "  THEN true ELSE false END AS lease_expired, "
    # error_message is deliberately not selected: the list renders no
    # error text (the status column and the detail page carry it), and
    # the column is actor-derived text with no storage bound - one
    # poisoned row (an actor raising ValueError("a" * 10_000_000)) would
    # otherwise toast its value through and make every list page view
    # drag the whole message out of toast per row, per fetch, for as
    # long as the row lives. The detail page bounds it at render
    # (_TRACEBACK_DISPLAY_LIMIT); the list refuses the transfer outright.
    "cancel_requested_at, progress_state, "
    # error_class IS selected: it is the short classifier name the Error
    # cell badges and the error_class filter matches - inline, unlike the
    # unbounded message above, so triage pays nothing for the text.
    "error_class, "
    "tags"
)

_ARCHIVE_COLS = (
    "id, actor, queue, status, created_at, scheduled_at, started_at, finished_at, "
    "CASE WHEN started_at IS NOT NULL AND finished_at IS NOT NULL "
    "  THEN extract(epoch from finished_at - started_at) * 1000 "
    "  ELSE NULL END AS duration_ms, "
    # retry_kind: same inert-ceiling marker as the live tab (jobs_archive
    # carries the column too).
    "attempt, max_attempts, retry_kind, priority, identity_key, fairness_key, "
    # error_message: not selected, same bound as _LIVE_COLS above.
    # error_class: selected for the same triage badge/filter reason.
    "error_class, archived_at, tags"
)

# ── The filtered-total contract ──────────────────────────────────────────
# Both the page header's "of N" and /jobs/count answer from one capped count.
# A whole-table ``COUNT(*)`` over an unindexed ILIKE filter is unbounded work at
# this page's cadence (every render, HTMX swap, poll tick, and scripted count),
# so the statement stops one row past the cap and the total is reported as a
# lower bound: at or below the cap it is exact, above it the page renders
# ``1,000+`` and the JSON says ``capped: true``.
_TOTAL_CAP: int = 1000
_TOTAL_COUNT_LIMIT: int = _TOTAL_CAP + 1

_CAPPED_COUNT_SQL = (
    f"SELECT count(*) FROM (SELECT 1 FROM {{table}} WHERE {{where}} LIMIT {_TOTAL_COUNT_LIMIT}) sub"
)

_TRACEBACK_DISPLAY_LIMIT: int = 2000
_SNOOZE_MIN_SECONDS: int = int(MIN_DEFERRAL_INTERVAL.total_seconds())

# The per-refusal operator text for an operator snooze, keyed by the
# OperatorSnoozeRefusal label the backend reports. The redirect's error code is
# derived from this map, so the job page's banner and the backend's refusal set
# cannot drift apart.
_SNOOZE_REFUSAL_MESSAGES: dict[OperatorSnoozeRefusal, str] = {
    "terminal": (
        "Snooze was not applied: the job has already finished, so there is nothing left to defer."
    ),
    "running": (
        "Snooze was not applied: the job is running. Cancel it, or let the "
        "actor defer itself with Snooze."
    ),
    "workflow": (
        "Snooze was not applied: the job belongs to a workflow run, which the "
        "workflow engine schedules."
    ),
    "deps_pending": (
        "Snooze was not applied: the job is waiting on upstream results, and "
        "the workflow engine wakes it when they land."
    ),
    "cancelling": (
        "Snooze was not applied: a cancel request is already in flight and outranks the deferral."
    ),
    "deadline": (
        "Snooze was not applied: the requested delay would land past the "
        "job's schedule_to_close deadline."
    ),
    "already_deferred_later": (
        "Snooze was not applied: the job is already scheduled at or after the "
        "requested time, and a deferral never moves a job earlier."
    ),
    "stale_state": (
        "Snooze was not applied: the deferral failed a final safety guard. "
        "Reload the page and try again."
    ),
}

# The refusal banners the mutation redirects key to. A refused op must be
# named where the operator lands (the refused-op contract): the message
# says what the write refused and what state the row is actually in, so
# the operator re-reads the page's DB truth instead of guessing.
_ERROR_MESSAGES: dict[str, str] = {
    "cancel-not-applied": (
        "Cancel was not applied: the job left its cancellable state before the "
        "request landed (it finished, or a cancel is already in flight). "
        "The status below is the database's."
    ),
    # One banner per snooze refusal, composed from the map above. A missing job
    # answers 404 rather than this banner, so ``not_found`` has no entry.
    **{f"snooze-{refusal}": text for refusal, text in _SNOOZE_REFUSAL_MESSAGES.items()},
}


def _parse_snooze_delay(raw: object) -> int:
    """Parse the snooze form's delay field as strict integer seconds.

    Strict on purpose: a browser number input is a hint, not a contract, and a
    delay that silently degraded (a float truncated, a negative value clamped)
    would defer a job for a time nobody asked for. Anything that is not ASCII
    digits fails with a 400, and the supported window is enforced by the same
    validator both backends apply.
    """
    text = raw if isinstance(raw, str) else ""
    if not (text.isascii() and text.isdigit()):
        raise HTTPException(
            status_code=400,
            detail="Snooze delay must be a whole number of seconds",
        )
    try:
        delay_seconds = int(text)
    except ValueError as exc:
        # Python bounds decimal-string conversion. Treat that limit as the
        # same client refusal as every other unusable delay, never a 500.
        raise HTTPException(
            status_code=400,
            detail="Snooze delay must be a whole number of seconds in the supported range",
        ) from exc
    try:
        validate_operator_snooze_delay(delay_seconds)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return delay_seconds


_JOB_SQL = 'SELECT * FROM "{schema}".jobs WHERE id = $1'

_JOB_ARCHIVE_SQL = 'SELECT * FROM "{schema}".jobs_archive WHERE id = $1'

_ATTEMPTS_SQL = 'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1 ORDER BY attempt'

_ATTEMPTS_ARCHIVE_SQL = (
    'SELECT * FROM "{schema}".job_attempts_archive WHERE job_id = $1 ORDER BY attempt'
)

_EVENTS_SQL = 'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at'

# The per-job audit trail: admin-UI operator mutations targeting this job.
# target_id is text (no FK to jobs on purpose: the trail outlives the
# pruned/archived target), so the UUID binds as its canonical text form.
_AUDIT_SQL = (
    "SELECT occurred_at, principal_subject, action, reason, detail "
    'FROM "{schema}".admin_audit '
    "WHERE target_type = 'job' AND target_id = $1 "
    "ORDER BY occurred_at, id"
)

# ── Jobs list page helpers ───────────────────────────────────────────────


def _build_where(
    statuses: list[str],
    actor: str | None,
    queue: str | None,
    time_from: datetime | None,
    time_to: datetime | None,
    identity_key: str | None,
    fairness_key: str | None,
    search: str | None,
    tags: list[str] | None = None,
    *,
    error_class: str | None = None,
    within: timedelta | None = None,
) -> tuple[str, list[Any]]:
    """Build the WHERE clause and its positional parameters.

    ``within`` is the relative "last N" filter and is evaluated against
    ``clock_timestamp()`` server-side rather than against a Python
    ``datetime.now(UTC)`` bound: ``created_at`` is written by the database
    clock, so anchoring the window in this process's clock would shift the
    whole window by the app-to-database skew and silently drop rows written
    in the last few seconds. ``time_from``/``time_to`` stay absolute --
    those are the caller's explicit instants, not a "now" of ours -- and
    arrive already parsed to ``datetime`` instances
    (:func:`parse_time_filter`): asyncpg's timestamptz encoder accepts
    only datetimes, so the raw query strings must never reach this bind.
    """
    clauses: list[str] = ["status = ANY($1)"]
    params: list[Any] = [statuses]
    idx = 2
    if actor:
        clauses.append(f"actor ILIKE '%' || ${idx} || '%'")
        params.append(actor)
        idx += 1
    if queue:
        clauses.append(f"queue = ${idx}")
        params.append(queue)
        idx += 1
    if error_class:
        # Exact equality, parameterized: triage names the whole classifier
        # label, and a substring match would return rows it did not ask for.
        clauses.append(f"error_class = ${idx}")
        params.append(error_class)
        idx += 1
    if within is not None:
        clauses.append(f"created_at >= clock_timestamp() - ${idx}::interval")
        params.append(within)
        idx += 1
    if time_from:
        clauses.append(f"created_at >= ${idx}::timestamptz")
        params.append(time_from)
        idx += 1
    if time_to:
        clauses.append(f"created_at <= ${idx}::timestamptz")
        params.append(time_to)
        idx += 1
    if identity_key:
        clauses.append(f"identity_key = ${idx}")
        params.append(identity_key)
        idx += 1
    if fairness_key:
        clauses.append(f"fairness_key = ${idx}")
        params.append(fairness_key)
        idx += 1
    if search:
        clauses.append(f"(id::text ILIKE '%' || ${idx} || '%' OR actor ILIKE '%' || ${idx} || '%')")
        params.append(search)
        idx += 1
    if tags:
        clauses.append(f"tags && ${idx}::text[]")
        params.append(tags)
        idx += 1
    return " AND ".join(clauses), params


def _is_descending(order: str) -> bool:
    """Single source of truth for the sort direction.

    ``_build_order`` and the keyset predicate must agree exactly: a
    predicate derived independently of the ORDER BY is how ascending Next
    ended up filtering backwards. Unknown values fail closed with 400.
    """
    if order not in ("asc", "desc"):
        raise HTTPException(
            status_code=400,
            detail=f"invalid order {order!r}; expected one of: asc, desc",
        )
    return order == "desc"


def _build_order(sort: str, order: str, sortable: dict[str, SortColumn]) -> JobOrdering:
    """Resolve the requested sort to the ordering that pages it.

    ``id`` is appended in the same direction as the primary column, never
    against it: the keyset predicate is a row-wise tuple comparison, which
    can only describe a page seam when every column of the tuple sorts the
    same way.  ``id`` is UUIDv7 and therefore time-ordered, so ordering it
    with the primary column reorders nothing in practice. An empty ``sort``
    selects the tab's default column; an unknown column name fails closed
    with 400.
    """
    if sort == "":
        col = next(iter(sortable.values()))
    else:
        col = sortable.get(sort)
        if col is None:
            valid = ", ".join(sortable)
            raise HTTPException(
                status_code=400,
                detail=f"invalid sort {sort!r}; expected one of: {valid}",
            )
    descending = _is_descending(order)
    return JobOrdering(
        (
            replace(col, descending=descending),
            SortColumn("id", "uuid", descending=descending),
        )
    )


def _cursor_values(
    ordering: JobOrdering, cursor_at: str | None, cursor_id: str | None
) -> tuple[CursorValue, ...] | None:
    """Parse the query-string cursor to the columns' own Python types.

    The cursor round-trips through the query string as text, but asyncpg
    infers each placeholder's type from its ``::`` cast and refuses a
    ``str`` for a ``timestamptz``/``uuid``/``int`` parameter -- so a raw
    hand-off raised ``DataError`` and 500'd every timestamp page turn.

    An empty ``cursor_at`` on a nullable column is not a missing cursor:
    it is a seam *inside* the NULL range (``finished_at DESC NULLS last``
    ends in the unfinished rows), and parses to ``None``.  A malformed
    cursor -- hand-edited URL, stale bookmark, or an empty value on a
    column that has no NULL range -- returns ``None`` so the caller falls
    back to the unpaged first page rather than surfacing a driver error;
    the caller must then treat the page as not paged-into (no cursor was
    applied, so there is no page before it) whatever the query string said.
    """
    if not cursor_id:
        return None
    try:
        return (ordering.columns[0].parse(cursor_at or ""), ordering.columns[-1].parse(cursor_id))
    except ValueError:
        return None


def _display_slice(rows: list[asyncpg.Record], *, forward: bool) -> list[asyncpg.Record]:
    """The page's display rows from one fetch, direction-aware.

    A forward fetch serves its first ``_PAGE_SIZE`` rows: the overfetch
    marker is the FARTHEST row, which the slice correctly leaves
    unserved.  A backward ("prev") fetch is the ``_FETCH_SIZE`` rows
    NEAREST the cursor, re-sorted into forward display order -- the
    overfetch row sits at the END of that list (it is the row nearest
    the cursor), so the page is its last ``_PAGE_SIZE`` rows.  Truncating
    from the front on a backward fetch drops the row closest to the
    cursor: exactly one row stranded on every full prev-page turn
    (backward from ``reference[95]`` served ``reference[44:94]``,
    stranding ``reference[94]``).
    """
    return list(rows[:_PAGE_SIZE] if forward else rows[-_PAGE_SIZE:])


def _build_paginated_sql(
    schema: str,
    table: str,
    cols: str,
    sortable: dict[str, SortColumn],
    where: str,
    params: list[Any],
    cursor_at: str | None,
    cursor_id: str | None,
    cursor_dir: str,
    sort: str,
    order: str,
) -> tuple[str, list[Any]]:
    """Build a keyset-paginated SELECT for the given table and column list.

    See :func:`_paginated_page` for the direction and cursor semantics; this
    is the SQL half of it, kept separate so the statement shape can be
    asserted on its own.
    """
    page = _paginated_page(sortable, cursor_at, cursor_id, cursor_dir, sort, order)
    ordering = page.ordering
    from_clause = f'SELECT {cols} FROM "{schema}".{table}'

    cursor_clause = ""
    union_shape = False
    if page.cursor is not None:
        # The forward walk past a value cursor on a nullable leading column
        # is rendered as TWO ordered branches UNION ALL'd, not one
        # or-wrapped predicate. The single-statement shape renders
        # `(lead IS NULL OR row-compare)`; the or defeats the planner's
        # index-condition extraction (a row-wise compare alone extracts as
        # Index Cond; the or turns it into a Filter), so every cursor page
        # filter-scanned the index from its start -- page cost linear in
        # the walked depth, the keyset walk quadratic (measured on
        # PostgreSQL 18.6, a 100k archive, the tab's own page statement:
        # 23.9 ms per cursor page, 58k rows removed by filter, where the
        # bare compare seeks at 0.13 ms -- the full A/B series in
        # benchmarks/results/archive-scale-before.json, the 10M-scale
        # extension in archive-scale.json's pagination_pathology). The
        # split restores the seek without changing the rows:
        # under nulls last the NULL range is wholly after the values, so
        # rows strictly past a value cursor are exactly {tuple-compare}
        # union {NULL range} -- branch one seeks the values past the
        # cursor, branch two seeks the index's NULL range, and the
        # appended order IS the ordering. Outer ORDER BY re-asserts it
        # over the at-most-2x-page-size union (a deterministic total
        # order: id is unique). A cursor inside the NULL range (cursor
        # value None) keeps the single-statement seam shape: there is no
        # value tail past it.
        lead = ordering.columns[0]
        union_shape = page.forward and lead.nullable and page.cursor[0] is not None
        predicate, cursor_params = ordering.sql_after(
            page.cursor,
            len(params) + 1,
            forward=page.forward,
            null_tail=not union_shape,
        )
        cursor_clause = f" AND {predicate}"
        params = [*params, *cursor_params]

    outer_order = ordering.order_by_sql()
    if not page.forward:
        inner = (
            f"{from_clause} WHERE {where} {cursor_clause} "
            f"ORDER BY {ordering.order_by_sql(forward=False)} LIMIT {_FETCH_SIZE}"
        )
        return f"SELECT * FROM ({inner}) sub ORDER BY {outer_order}", params
    if union_shape:
        lead = ordering.columns[0]
        inner = (
            f"({from_clause} WHERE {where} {cursor_clause} "
            f"ORDER BY {outer_order} LIMIT {_FETCH_SIZE}) "
            f"UNION ALL "
            f"({from_clause} WHERE {where} AND {lead.name} IS NULL "
            f"ORDER BY {outer_order} LIMIT {_FETCH_SIZE})"
        )
        return f"SELECT * FROM ({inner}) sub ORDER BY {outer_order} LIMIT {_FETCH_SIZE}", params
    sql = f"{from_clause} WHERE {where} {cursor_clause} ORDER BY {outer_order} LIMIT {_FETCH_SIZE}"
    return sql, params


@dataclass(frozen=True, slots=True)
class _PaginatedPage:
    """How one jobs-list request is positioned in its result set.

    ``cursor`` is the applied keyset cursor (``None`` on the unpaged first
    page - absent or malformed in the query string), and ``forward`` is the
    walk direction that was actually used.  Both the SQL builder and the
    handler's has_prev / has_next derivation read these so they can never
    disagree about whether a cursor was applied.
    """

    ordering: JobOrdering
    cursor: tuple[CursorValue, ...] | None
    forward: bool

    @property
    def paged_in(self) -> bool:
        return self.cursor is not None


def _paginated_page(
    sortable: dict[str, SortColumn],
    cursor_at: str | None,
    cursor_id: str | None,
    cursor_dir: str,
    sort: str,
    order: str,
) -> _PaginatedPage:
    """Resolve the ordering, the applied cursor and the walk direction.

    "next" walks the ORDER BY forwards and "prev" walks it backwards.  The
    ordering renders both the reversed comparison and the reversed NULLS
    placement from that one flag -- reversing only the directions would
    strand the NULL range at the wrong end of a "prev" page.

    A "prev" walk needs a cursor to walk back from: with none applied the
    request is the unpaged first page and is walked forwards, whatever the
    query string said -- a reversed unpaged query would serve the TAIL of
    the result set as if it were the first page.
    """
    ordering = _build_order(sort, order, sortable)
    cursor = _cursor_values(ordering, cursor_at, cursor_id)
    forward = cursor is None or cursor_dir != "prev"
    return _PaginatedPage(ordering=ordering, cursor=cursor, forward=forward)


def _parse_time_range(
    time_range: str | None,
    time_from: datetime | None,
    time_to: datetime | None,
) -> tuple[datetime | None, datetime | None, timedelta | None]:
    """Resolve the time filter to ``(time_from, time_to, within)``.

    An explicit from/to bound (already parsed to datetimes by
    :func:`parse_time_filter`) is passed through as absolute instants --
    and either bound is valid ALONE: each is its own open-ended window
    (from-only = "everything after X", to-only = "everything before X"),
    the same independent-predicate shape ``_build_where`` binds them with
    and the client surface's ``JobFilter.created_before`` exposes. A
    partial *cursor* 400s elsewhere in this admin (history.py, queues.py)
    because its halves encode one seam that no subset can describe; a
    time bound is a filter, and one side of a filter still narrows.
    Silently ignoring a lone bound would read the operator's "show me
    everything since Tuesday" as "show me everything".

    A named range ("1h", "7d", ...) resolves to a ``timedelta`` that
    :func:`_build_where` evaluates against the database clock -- see its
    docstring for why this is not resolved to an absolute bound here. An
    explicit absolute bound (either side) wins over a named range, the
    precedence the pair always had: the caller's explicit instants are
    the more specific ask.
    """
    if time_range and time_range not in _TIME_RANGE_MAP:
        valid = ", ".join(_TIME_RANGE_MAP)
        raise HTTPException(
            status_code=400,
            detail=f"invalid time_range {time_range!r}; expected one of: {valid}",
        )
    if time_from is not None or time_to is not None:
        return time_from, time_to, None
    if time_range:
        return None, None, _TIME_RANGE_MAP[time_range]
    return None, None, None


def _normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    for key, val in row.items():
        if isinstance(val, datetime):
            row[key] = val.isoformat()
        elif isinstance(val, uuid.UUID):
            row[key] = str(val)
        elif key == "tags" and isinstance(val, list):
            # asyncpg returns text[] as list; pass through as-is for template
            pass
    return row


@dataclass(frozen=True)
class _FilteredTotal:
    """One filtered set's size, bounded at :data:`_TOTAL_CAP`.

    ``count`` is the exact size when the count saw the whole set and the cap
    otherwise; ``capped`` says which, so no reader has to infer a lower bound
    from a suspiciously round number.
    """

    count: int
    capped: bool

    @property
    def display(self) -> str:
        """The total as an operator reads it: exact, or an explicit lower bound."""
        return f"{_TOTAL_CAP:,}+" if self.capped else f"{self.count:,}"


def _jobs_table(schema: str, tab: str) -> str:
    """The table one tab's rows and its total both read."""
    return f'"{schema}".jobs' if tab == "live" else f'"{schema}".jobs_archive'


async def _filtered_total(
    reads: BoundedReader, table: str, where: str, params: Sequence[Any]
) -> _FilteredTotal:
    """Count one filtered set, never reading more than one row past the cap.

    The single definition of the jobs total: the page header and the JSON
    count route both read it, so the two surfaces cannot disagree about what
    the number means or where it stops.
    """
    raw = int(
        await reads.fetchval(_CAPPED_COUNT_SQL.format(table=table, where=where), *params) or 0
    )
    if raw > _TOTAL_CAP:
        return _FilteredTotal(count=_TOTAL_CAP, capped=True)
    return _FilteredTotal(count=raw, capped=False)


def _cursor_field(value: Any) -> str:
    """Render a row value as the ``cursor_at`` query parameter.

    A NULL sort value is an empty parameter, never the string ``"None"``:
    under NULLS last the unfinished rows are a real range that has to be
    paged through, and ``str(None)`` made its seam unparseable, the page
    turn then silently re-served the page the operator was already on.
    """
    return "" if value is None else str(value)


def _truncate_traceback(tb: str | None) -> str | None:
    if tb is None:
        return None
    # The marker rides its own line for a traceback, and its width is part of
    # the bound: the count it reports is the text it actually dropped
    # (:func:`taskq._text.truncate_with_dropped_count`), never the naive
    # ``len - limit`` that under-reports by the marker's own width.
    return truncate_with_dropped_count(tb, _TRACEBACK_DISPLAY_LIMIT, marker_prefix="\n")


def _masked_traceback_for_display(tb: Any) -> str | None:
    """Credential-mask a stored traceback before its display bound applies.

    The mask must run before :func:`_truncate_traceback` cuts at
    ``_TRACEBACK_DISPLAY_LIMIT``: a URI credential straddling the cut loses
    the delimiter the mask anchors on, and the raw secret reaches the page
    through the shortened text. Legacy rows (written before the durable
    columns were scrubbed) are the payload this guards. Postgres ``DETAIL:``
    lines are kept -- the authenticated detail page is inside the trust
    boundary and the durable traceback's retention policy keeps them -- and
    ``None`` stays ``None`` so the template still renders its empty marker.
    """
    return None if tb is None else mask_credentials_only(tb)


def _blob_display_text(value: Any) -> str | None:
    """Render a decoded jsonb blob as the bounded text the Data section shows.

    The jsonb size settings (``result_max_bytes`` and siblings) are *storage*
    caps a deployment can raise, so a stored blob of any size can reach this
    page; the render gets the same display bound ``error_traceback`` gets ,
    one number for how much stored text an operator page renders, reporting
    the dropped character count so the operator can tell truncation from an
    actually-small value.
    """
    if value is None:
        return None
    return _truncate_traceback(value if isinstance(value, str) else str(value))


_LINEAGE_INCOMPLETE_MESSAGES: dict[str, str] = {
    "missing_parent": "Lineage incomplete: an ancestor job is missing from the live jobs table.",
    "archived_parent": "Lineage incomplete: an ancestor job has been archived.",
    "depth_limit": "Lineage truncated at the depth limit; more distant ancestors or descendants are not shown.",
    "node_limit": "Lineage truncated at the node limit; additional jobs are not shown.",
    "cycle": "Lineage truncated: a parent cycle was detected.",
}


def _lineage_incomplete_text(reason: str | None, truncated: bool) -> str | None:
    if reason is not None:
        return _LINEAGE_INCOMPLETE_MESSAGES.get(reason, f"Lineage incomplete: {reason}.")
    if truncated:
        return "Lineage truncated; additional jobs are not shown."
    return None


def _lineage_node_view(node: Any) -> dict[str, object]:
    return {
        "job_id": str(node.job_id),
        "actor": node.actor,
        "queue": node.queue,
        "status": node.status,
        "step_key": node.step_key,
        "attempt": node.attempt,
        "max_attempts": node.max_attempts,
    }


def _decision_view(decision: Any) -> dict[str, object]:
    data_text = (
        None if decision.data is None else _blob_display_text(_json_dumps_str(decision.data))
    )
    return {
        "event_id": decision.event_id,
        "occurred_at": decision.occurred_at.isoformat(),
        "origin": decision.origin,
        "name": decision.name,
        "outcome": decision.outcome,
        "reason": decision.reason,
        "alternatives": list(decision.alternatives),
        "correlation_key": decision.correlation_key,
        "step_key": decision.step_key,
        "map_index": decision.map_index,
        "attempt": decision.attempt,
        "iteration": decision.iteration,
        "data_text": data_text,
    }


async def _resolve_filter_args(
    schema: str,
    *,
    tab: str,
    raw_statuses: list[str],
    raw_actor: str | None,
    raw_queue: str | None,
    time_range: str | None,
    raw_time_from: str | None,
    raw_time_to: str | None,
    raw_identity_key: str | None = None,
    raw_fairness_key: str | None = None,
    raw_search: str | None = None,
    raw_tags: str | None = None,
    raw_error_class: str | None = None,
) -> tuple[str, list[Any], str, list[str]]:
    """Parse the /jobs filter query the same way for the page and the count.

    Both routes answer from one WHERE (the page's rows and the header's
    "of N" must describe the same set), so the parse lives here: the NUL
    guards, the closed-set status parse, the time-window parse, and the
    shared ``_build_where``. Returns ``(where, params, resolved_tab)``.
    """
    if tab not in ("live", "archived"):
        raise HTTPException(
            status_code=400,
            detail=f"invalid tab {tab!r}; expected one of: live, archived",
        )
    actor = parse_text_filter(raw_actor, "actor")
    queue = parse_text_filter(raw_queue, "queue")
    identity_key = parse_text_filter(raw_identity_key, "identity_key")
    fairness_key = parse_text_filter(raw_fairness_key, "fairness_key")
    search = parse_text_filter(raw_search, "search")
    # A blank form field is "no filter", not an equality against '': the
    # submitted-but-empty input is the operator clearing the filter.
    error_class = parse_text_filter(raw_error_class, "error_class") or None
    t_from = parse_text_filter(raw_time_from, "time_from")
    t_to = parse_text_filter(raw_time_to, "time_to")
    default_statuses = sorted(_ALL_STATUSES if tab == "live" else _TERMINAL_STATUSES)
    statuses = (
        parse_job_statuses(raw_statuses, default=default_statuses)
        if raw_statuses
        else default_statuses
    )
    t_from, t_to, within = _parse_time_range(
        time_range,
        parse_time_filter(t_from, "time_from"),
        parse_time_filter(t_to, "time_to"),
    )
    tag_list: list[str] | None = parse_job_tags(raw_tags)
    where, params = _build_where(
        statuses,
        actor,
        queue,
        t_from,
        t_to,
        identity_key,
        fairness_key,
        search,
        tags=tag_list,
        error_class=error_class,
        within=within,
    )
    return where, params, tab, statuses


async def _read_cancel_residual_post_commit(
    backend: AdminMutationBackend,
    target: BulkCancelTarget,
    *,
    limit: int,
    reviewed_digest: str,
    result: BulkCancelResult,
) -> tuple[Sequence[uuid.UUID] | None, bool]:
    """Re-probe remaining cancel candidates after a committed bulk cancel.

    Once the drain has committed, a saturated pool or transient database read
    failure must not replace the committed counts with a bare error response.
    Log the committed outcome and return ``(None, True)`` so the page renders
    the summary in an explicit ``residual_unavailable`` state.
    """
    try:
        residual = await backend.list_cancel_candidates(target.job_filter, limit=limit + 1)
    except HTTPException as exc:
        if exc.status_code != 503:
            raise
        logger.warning(
            "admin-job-bulk-cancel-residual-unavailable",
            action=ACTION_JOB_BULK_CANCEL,
            target_id=target.target_id,
            limit=limit,
            reviewed_digest=reviewed_digest,
            cancelled_directly=result.cancelled_directly,
            cancel_requested=result.cancel_requested,
            cap_reached=result.cap_reached,
            error_type=type(exc).__name__,
            detail=str(exc.detail),
        )
        return None, True
    except (*PG_UNAVAILABLE_FAMILY, asyncpg.PostgresError, AdminPoolUnavailableError) as exc:
        logger.warning(
            "admin-job-bulk-cancel-residual-unavailable",
            action=ACTION_JOB_BULK_CANCEL,
            target_id=target.target_id,
            limit=limit,
            reviewed_digest=reviewed_digest,
            cancelled_directly=result.cancelled_directly,
            cancel_requested=result.cancel_requested,
            cap_reached=result.cap_reached,
            error_type=type(exc).__name__,
            error=safe_str(exc),
        )
        return None, True
    return residual, False


def _render_bulk_cancel_review(
    tmpl: Environment,
    *,
    base_path: str,
    csrf_token: str,
    target: BulkCancelTarget,
    limit: int,
    candidates: Sequence[uuid.UUID] | None,
    backend_configured: bool,
    summary: BulkCancelResult | None = None,
    residual_unavailable: bool = False,
) -> HTMLResponse:
    """Render the bulk-cancel review page for one target, and its outcome.

    *candidates* is the bounded probe's answer through the configured backend
    (``None`` when no backend is configured or when a post-commit follow-up
    probe degraded with *residual_unavailable* set). ``len(candidates) >
    limit`` reads as "at least that many, over the cap" rather than a total:
    the probe stops at ``limit + 1`` on purpose, and the page renders the
    capped number so it never states a figure the probe did not actually
    count. The digest binds the page's form to the exact eligible set the
    review probed; the POST compares it with a fresh probe before starting the
    non-atomic, write-capped drain.
    """
    over_limit = candidates is not None and len(candidates) > limit
    counted = min(len(candidates), limit) if candidates is not None else None
    digest = bulk_cancel_review_digest(candidates) if candidates is not None else None
    query = urlencode([*target.operands, *target.dropped_operands])
    html = tmpl.get_template("bulk_cancel.html").render(
        csrf_token=csrf_token,
        predicates=target.predicates,
        dropped=target.dropped,
        operands=[*target.operands, *target.dropped_operands],
        limit=limit,
        counted=counted,
        over_limit=over_limit,
        digest=digest,
        backend_configured=backend_configured,
        residual_unavailable=residual_unavailable,
        summary=summary,
        back_url=f"{base_path}/jobs?{query}",
        review_url=f"{base_path}/jobs/bulk-cancel?{query}",
        # This page owns typed confirmation input and a one-shot post-run
        # summary; a meta refresh would wipe the form or reload the bare POST
        # URL into a 400.
        suppress_refresh=True,
    )
    return HTMLResponse(content=html)


def register(router: AdminRouter) -> None:
    """Attach job list, count, detail, cancel, snooze, bulk cancel, and SSE routes to *router*."""

    # ── Jobs list page ──────────────────────────────────────────────────
    # Must be registered before /jobs/{job_id} to avoid route conflicts.

    @router.get("/jobs", response_class=HTMLResponse)
    async def jobs_list(  # pyright: ignore[reportUnusedFunction]  # Why: FastAPI decorator pattern prevents pyright from seeing registration via router.get().
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        backend: AdminMutationBackend | None = Depends(get_backend),
        settings: TaskQSettings = Depends(get_settings),
        tab: str = Query(default="live"),
        status: list[str] = Query(default=[]),
        actor: str | None = Query(default=None, max_length=128),
        queue: str | None = Query(default=None),
        error_class: str | None = Query(default=None, max_length=128),
        time_range: str | None = Query(default=None),
        time_from: str | None = Query(default=None),
        time_to: str | None = Query(default=None),
        identity_key: str | None = Query(default=None),
        fairness_key: str | None = Query(default=None),
        # Capped like `actor` above: `search` drives two unanchored ILIKEs,
        # one of them against a cast `id::text`, evaluated per row.
        search: str | None = Query(default=None, max_length=128),
        tags: str | None = Query(default=None),
        cursor_at: str | None = Query(default=None),
        cursor_id: str | None = Query(default=None),
        cursor_dir: str = Query(default="next"),
        sort: str = Query(default=""),
        order: str = Query(default="desc"),
        live: str = Query(default="on"),
    ) -> HTMLResponse:
        # The undeclared-param refusal first: FastAPI would drop any key
        # this signature does not name, and a dropped filter renders the
        # page 200-unfiltered -- the ask silently ignored.
        reject_unknown_query_params(request, _LIST_PARAMS)
        # The page's filters and the header's count parse through one
        # resolver (the count endpoint's too), so the "of N" always
        # describes the same set the table's rows came from.
        where, params, tab, statuses = await _resolve_filter_args(
            schema,
            tab=tab,
            raw_statuses=status,
            raw_actor=actor,
            raw_queue=queue,
            time_range=time_range,
            raw_time_from=time_from,
            raw_time_to=time_to,
            raw_identity_key=identity_key,
            raw_fairness_key=fairness_key,
            raw_search=search,
            raw_tags=tags,
            raw_error_class=error_class,
        )

        sortable = _SORTABLE_LIVE if tab == "live" else _SORTABLE_ARCHIVE
        if tab == "live":
            query_sql, query_params = _build_paginated_sql(
                schema,
                "jobs",
                _LIVE_COLS,
                _SORTABLE_LIVE,
                where,
                params,
                cursor_at,
                cursor_id,
                cursor_dir,
                sort,
                order,
            )
        else:
            query_sql, query_params = _build_paginated_sql(
                schema,
                "jobs_archive",
                _ARCHIVE_COLS,
                _SORTABLE_ARCHIVE,
                where,
                params,
                cursor_at,
                cursor_id,
                cursor_dir,
                sort,
                order,
            )

        # The row page and the header's total are separate statements, each in
        # its own READ ONLY transaction under the 2 s statement bound, and both
        # under this page's one aggregate deadline: a plan that goes wrong
        # answers 503 instead of pinning a pooled connection.
        async with bounded_reads(
            pool,
            operation="jobs-page",
            deadline_s=PAGE_READ_DEADLINE_S,
            schema=schema,
            tab=tab,
        ) as reads:
            rows = await reads.fetch(query_sql, *query_params)
            # The header's "of N": the filtered set's size, from the same
            # where the page's rows came from (the /jobs/count route builds
            # its total from this same resolver and helper - one filter
            # parse, one count contract).
            total = await _filtered_total(reads, _jobs_table(schema, tab), where, params)

        # The walk direction resolves once, before the display truncation,
        # because the truncation itself is direction-aware -- see
        # :func:`_display_slice`.
        page = _paginated_page(sortable, cursor_at, cursor_id, cursor_dir, sort, order)
        overfetched = len(rows) > _PAGE_SIZE
        display_rows = [_normalize_row(dict(r)) for r in _display_slice(rows, forward=page.forward)]

        # `overfetched` only tells us whether more rows exist on the side of
        # the result set we just queried (the direction actually walked).
        # A page reached via "prev" already knows a "next" page exists (we
        # came from it), and vice versa, so has_next/has_prev must be
        # direction-aware rather than both derived from the same flag.
        #
        # Paged-into means a cursor was applied, which is what the resolved
        # page reports: the query string alone cannot say so, because a
        # malformed cursor is dropped and the first page served, and on a
        # nulls last column the seam value itself is legitimately empty.
        # (``page`` was resolved above the display truncation -- the
        # truncation reads its direction.)
        cursor_dir = "next" if page.forward else "prev"
        if not page.forward:
            has_prev = overfetched
            has_next = True
        else:
            has_next = overfetched
            has_prev = page.paged_in

        next_cursor_at: str = ""
        next_cursor_id: str = ""
        prev_cursor_at: str = ""
        prev_cursor_id: str = ""
        if display_rows:
            # Derive the cursor column directly from the validated ordering.
            cursor_col = page.ordering.columns[0].name
            last = display_rows[-1]
            next_cursor_at = _cursor_field(last.get(cursor_col))
            next_cursor_id = str(last["id"])
            first = display_rows[0]
            prev_cursor_at = _cursor_field(first.get(cursor_col))
            prev_cursor_id = str(first["id"])

        realtime_mode, mode_label = realtime_ctx
        is_htmx = request.headers.get("HX-Request") == "true"

        # The bulk-cancel entry point carries the applied filters so its review
        # page can name the ones it cannot apply. Only an EXPLICIT status choice
        # travels: the list's default live statuses are a rendering convenience,
        # not an operator predicate, and carrying them would let a bulk cancel
        # act on a status set nobody picked.
        bulk_cancel_pairs: list[tuple[str, str]] = [
            (name, value)
            for name, value in (
                ("queue", queue),
                ("identity_key", identity_key),
                ("tags", tags),
                ("actor", actor),
                ("search", search),
                ("error_class", error_class),
                ("fairness_key", fairness_key),
                ("time_range", time_range),
                ("time_from", time_from),
                ("time_to", time_to),
            )
            if value
        ]
        bulk_cancel_pairs.extend(("status", chosen) for chosen in status)

        context = {
            "jobs": display_rows,
            "tab": tab,
            "statuses": statuses,
            "all_statuses": sorted(_ALL_STATUSES if tab == "live" else _TERMINAL_STATUSES),
            "active_statuses": sorted(_ACTIVE_STATUSES),
            "terminal_statuses": sorted(_TERMINAL_STATUSES),
            "actor_filter": actor or "",
            "queue_filter": queue or "",
            "time_range": time_range or "",
            # The caller's own strings, not the parsed datetimes: the form
            # field round-trips what the operator submitted.
            "time_from": time_from or "",
            "time_to": time_to or "",
            "identity_key": identity_key or "",
            "fairness_key": fairness_key or "",
            "search": search or "",
            "tags_filter": tags or "",
            "error_class": error_class or "",
            "live": live,
            "has_next": has_next,
            "has_prev": has_prev,
            "next_cursor_at": next_cursor_at,
            "next_cursor_id": next_cursor_id,
            "prev_cursor_at": prev_cursor_at,
            "prev_cursor_id": prev_cursor_id,
            # A full render can itself be a deep-linked cursor page (HTMX
            # pushes these URLs). Seed only a cursor the server actually
            # applied; a malformed one already fell back to page one. The
            # nullable parser treats an omitted value as the empty NULL seam.
            "current_cursor_at": (cursor_at or "") if page.paged_in else None,
            "current_cursor_id": cursor_id if page.paged_in else None,
            "current_cursor_dir": cursor_dir if page.paged_in else None,
            "cursor_dir": cursor_dir,
            "sort": sort,
            "order": order,
            "total_rows": len(display_rows),
            "total_count": total.count,
            # The header, the fragment's data attribute, and the JSON island
            # all carry whether that total is a lower bound; the no-JS render
            # and the component both spell it the same way from this.
            "total_count_capped": total.capped,
            "total_display": total.display,
            "realtime_mode": realtime_mode,
            "mode_label": mode_label,
            "suppress_refresh": True,
            # The bulk-cancel entry point: both opt-ins and a backend that can
            # serve the write, so the link never leads to a page (or a form)
            # whose only answer is 403 or 503. It is also offered only from the
            # live tab, and only when the applied filters include an operand the
            # bulk write can express: a link to an empty target could only be
            # refused, and archived rows are terminal, so neither is a link.
            "bulk_cancel_query": (
                urlencode(bulk_cancel_pairs)
                if tab == "live"
                and settings.admin_actions_enabled
                and settings.admin_ui_allow_bulk_cancel
                and backend is not None
                and any(name in BULK_CANCEL_MAPPED_PARAMS for name, _value in bulk_cancel_pairs)
                else None
            ),
        }

        if is_htmx:
            html = tmpl.get_template("_partials/job_table.html").render(**context)
        else:
            html = tmpl.get_template("jobs.html").render(**context)

        return HTMLResponse(content=html)

    # ── Job count endpoint ────────────────────────────────────────────

    @router.get("/jobs/count")
    async def jobs_count(  # pyright: ignore[reportUnusedFunction]  # Why: FastAPI decorator pattern prevents pyright from seeing registration via router.get().
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tab: str = Query(default="live"),
        status: list[str] = Query(default=[]),
        # Same 128-char cap the /jobs and /history routes already put on this
        # parameter. It feeds an unanchored `actor ILIKE '%' || $n || '%'` in
        # _build_where, which no index can serve, so an uncapped pattern is
        # matched against every row of a full scan.
        actor: str | None = Query(default=None, max_length=128),
        queue: str | None = Query(default=None),
        error_class: str | None = Query(default=None, max_length=128),
        time_range: str | None = Query(default=None),
        time_from: str | None = Query(default=None),
        time_to: str | None = Query(default=None),
        identity_key: str | None = Query(default=None),
        fairness_key: str | None = Query(default=None),
        search: str | None = Query(default=None, max_length=128),
        tags: str | None = Query(default=None),
    ) -> dict[str, Any]:
        # Fail closed on the same allowlist the page declares: a parameter
        # this route does not count with (a table-only toggle, or a mistyped
        # filter) cannot be honoured here, and silently dropping it would
        # return an unfiltered count that reads as the answer to the ask.
        reject_unknown_query_params(request, _FILTER_PARAMS)
        # /jobs/count shares _resolve_filter_args with /jobs, so the count
        # always describes the same set the page's rows come from: every
        # filter /jobs itself honours must narrow the count too. The jobs
        # page's header reads the filtered total the swapped table fragment
        # carries (data-total); this route is the documented JSON surface
        # for the same number, for scripted readers.
        where, params, tab, _statuses = await _resolve_filter_args(
            schema,
            tab=tab,
            raw_statuses=status,
            raw_actor=actor,
            raw_queue=queue,
            time_range=time_range,
            raw_time_from=time_from,
            raw_time_to=time_to,
            raw_identity_key=identity_key,
            raw_fairness_key=fairness_key,
            raw_search=search,
            raw_tags=tags,
            raw_error_class=error_class,
        )
        # One statement, so the outer budget is the single-read deadline: the
        # count itself is already bounded to one row past the cap.
        async with bounded_reads(
            pool,
            operation="jobs-count",
            deadline_s=SINGLE_READ_DEADLINE_S,
            schema=schema,
            tab=tab,
        ) as reads:
            total = await _filtered_total(reads, _jobs_table(schema, tab), where, params)
        # ``count`` stays the integer a script already reads; ``capped`` is
        # what tells it the number is a floor rather than the whole set.
        return {"count": total.count, "capped": total.capped}

    # ── Bulk cancel ───────────────────────────────────────────────────
    # Both routes are registered before /jobs/{job_id}: FastAPI matches in
    # registration order, so a later registration would have /jobs/bulk-cancel
    # parsed as a job id and answered 422 instead of the review page.

    # The write's allowlist: what the operation declares plus the host's own
    # tolerated names, fixed once at registration.
    bulk_cancel_fields = BULK_CANCEL_FORM_FIELDS | router.extra_form_fields

    @router.get("/jobs/bulk-cancel", response_class=HTMLResponse)
    async def job_bulk_cancel_review(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _bulk_cancel_gate: None = Depends(require_bulk_cancel_enabled),
        csrf_token: str = Depends(get_csrf_token),
        tmpl: Environment = Depends(get_templates),
        backend: AdminMutationBackend | None = Depends(get_backend),
        base_path: str = Depends(get_base_path),
        settings: TaskQSettings = Depends(get_settings),
        tab: str = Query(default="live"),
        status: list[str] = Query(default=[]),
        queue: str | None = Query(default=None),
        identity_key: str | None = Query(default=None),
        tags: str | None = Query(default=None),
        # Carried from the jobs list only so the page can name what it drops.
        # Capped exactly as /jobs caps them: they reach an unanchored ILIKE there.
        actor: str | None = Query(default=None, max_length=128),
        search: str | None = Query(default=None, max_length=128),
        error_class: str | None = Query(default=None, max_length=128),
        fairness_key: str | None = Query(default=None),
        time_range: str | None = Query(default=None),
        time_from: str | None = Query(default=None),
        time_to: str | None = Query(default=None),
    ) -> HTMLResponse:
        """Review the jobs a filter would cancel before writing anything.

        The page probes the target through the configured backend's own
        review read (bounded at the cap plus one), so the population it
        shows is the population the write would touch in that backend's
        store, never a count of some other pool that happens to be mounted.
        It names every filter it cannot carry, and refuses to offer the
        confirmation when the target is over the cap or no backend can
        serve the write. Both opt-in gates guard it: a page whose only
        action would answer 403 is worse than no page.
        """
        reject_unknown_query_params(request, BULK_CANCEL_FILTER_PARAMS)
        if tab != "live":
            # Archived rows are terminal: nothing in the archive is cancellable,
            # and a review page there could only mislead.
            raise HTTPException(
                status_code=400,
                detail=(
                    "Bulk cancel reviews live jobs only: the archived tab holds finished "
                    "rows, which have nothing left to cancel."
                ),
            )
        target = parse_bulk_cancel_target(
            {
                "queue": queue or "",
                "identity_key": identity_key or "",
                "tags": tags or "",
                "actor": actor or "",
                "search": search or "",
                "error_class": error_class or "",
                "fairness_key": fairness_key or "",
                "time_range": time_range or "",
                "time_from": time_from or "",
                "time_to": time_to or "",
            },
            status,
        )
        limit = settings.admin_bulk_cancel_max
        candidates = (
            await backend.list_cancel_candidates(target.job_filter, limit=limit + 1)
            if backend is not None
            else None
        )
        return _render_bulk_cancel_review(
            tmpl,
            base_path=base_path,
            csrf_token=csrf_token,
            target=target,
            limit=limit,
            candidates=candidates,
            backend_configured=backend is not None,
        )

    @router.post("/jobs/bulk-cancel", response_class=HTMLResponse)
    async def job_bulk_cancel(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _bulk_cancel_gate: None = Depends(require_bulk_cancel_enabled),
        _csrf: None = Depends(validate_csrf),
        csrf_token: str = Depends(get_csrf_token),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        backend: AdminMutationBackend | None = Depends(get_backend),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        """Cancel the reviewed job set, once, up to the configured cap.

        Gate order is configuration first, then the token, then the form: an
        operator who reaches a deployment that never opted in hears the setting
        name, never a CSRF error that reads as a bug. The preflight re-probes
        the target through the same bounded backend read the review page used
        and refuses with 409 while nothing has been written, so an over-limit
        run costs zero writes. The confirmed form carries a digest of the
        reviewed eligible set, and the POST re-derives the current digest from
        its own probe: the reviewed set - not merely its count - must still be
        the eligible set, so a target that changed after review in any way
        needs a fresh decision. The write then carries the configured cap
        itself (``max_affected``) so rows that appear between the probe and
        the write cannot push it over.
        """
        form = await request.form()
        reject_unknown_form_fields(form, bulk_cancel_fields)
        values = {
            name: form_text(form.get(name), name) or ""
            for name in BULK_CANCEL_FILTER_PARAMS
            if name not in {"tab", "status"}
        }
        statuses = [form_text(value, "status") or "" for value in form.getlist("status")]
        target = parse_bulk_cancel_target(values, statuses)
        reason = parse_text_filter(form_text(form.get("reason"), "reason"), "reason")
        if reason is not None and len(reason) > REASON_MAX_LENGTH:
            # One reason is copied onto every affected job's cancel_request
            # event, so an unbounded form value is multiplied by the cap. The
            # bound is the audit column's own shape law (the job-detail forms
            # carry the same maxlength), refused rather than truncated: the
            # operator must see that what they wrote did not fit.
            raise HTTPException(
                status_code=400,
                detail=f"reason must be at most {REASON_MAX_LENGTH} characters",
            )
        limit = settings.admin_bulk_cancel_max
        # An HTML checkbox omits the field when unchecked and sends this exact
        # value when checked; any other value is not consent.
        if form_text(form.get("confirm"), "confirm") != "on":
            raise HTTPException(
                status_code=422,
                detail=(
                    "Confirm the bulk cancel before submitting: the check box records "
                    "that the reviewed target is the one you intend to cancel."
                ),
            )
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )

        candidates = await backend.list_cancel_candidates(target.job_filter, limit=limit + 1)
        if len(candidates) > limit:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"This filter matches more than {limit} cancellable jobs "
                    f"(TASKQ_ADMIN_BULK_CANCEL_MAX), so nothing was cancelled. Narrow the "
                    "filter to a set you can review, then run it again."
                ),
            )
        reviewed_digest = parse_reviewed_digest(form.get("reviewed_digest"))
        if bulk_cancel_review_digest(candidates) != reviewed_digest:
            raise HTTPException(
                status_code=409,
                detail=(
                    "The bulk-cancel target changed after review, so nothing was "
                    "cancelled. Review the current jobs and confirm again."
                ),
            )

        started = time.monotonic()
        try:
            result = await backend.cancel_where(target.job_filter, reason, max_affected=limit)
        except Exception as exc:
            duration_ms = round((time.monotonic() - started) * 1000.0, 1)
            # The drain commits bounded batches non-atomically, so a failure may
            # land before the first write or between batches. Record what is
            # knowable (the target, reviewed digest, elapsed duration, and error
            # type), then re-raise: a bounded checkout's own 503 is the honest
            # cause and carries the operator's next step, so it is never
            # replaced with a generic message.
            await record_bulk_cancel_failure(
                pool,
                schema=schema,
                principal=principal,
                target=target,
                limit=limit,
                reason=reason,
                reviewed_digest=reviewed_digest,
                duration_ms=duration_ms,
                error=exc,
            )
            logger.warning(
                "admin-job-bulk-cancel-failed",
                action=ACTION_JOB_BULK_CANCEL,
                target_id=target.target_id,
                limit=limit,
                reviewed_digest=reviewed_digest,
                duration_ms=duration_ms,
                error_type=type(exc).__name__,
                error=safe_str(exc),
            )
            if isinstance(exc, HTTPException):
                raise
            raise HTTPException(
                status_code=503,
                detail=(
                    "The bulk cancel failed. Earlier batches may already have been "
                    "cancelled, and this response cannot tell you how far it got: check "
                    "the jobs list before retrying. This failure was logged."
                ),
            ) from exc

        duration_ms = round((time.monotonic() - started) * 1000.0, 1)
        if result.total_affected:
            await record_bulk_cancel_summary(
                pool,
                schema=schema,
                principal=principal,
                target=target,
                limit=limit,
                reason=reason,
                reviewed_digest=reviewed_digest,
                duration_ms=duration_ms,
                result=result,
            )
        # Re-probe rather than re-render the pre-write set: the page after a
        # run must show what the filter matches NOW (the residual a re-run would
        # act on), not the set this run already consumed. Degrade cleanly if
        # this follow-up read fails so committed counts are never replaced by a
        # generic error response.
        residual, residual_unavailable = await _read_cancel_residual_post_commit(
            backend,
            target,
            limit=limit,
            reviewed_digest=reviewed_digest,
            result=result,
        )
        return _render_bulk_cancel_review(
            tmpl,
            base_path=base_path,
            csrf_token=csrf_token,
            target=target,
            limit=limit,
            candidates=residual,
            backend_configured=True,
            summary=result,
            residual_unavailable=residual_unavailable,
        )

    # ── Job detail ─────────────────────────────────────────────────────

    @router.get("/jobs/{job_id}", response_class=HTMLResponse)
    async def job_detail(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: uuid.UUID,
        request: Request,
        error: str | None = None,
        decisions_cursor: str | None = None,
        csrf_token: str = Depends(get_csrf_token),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        backend: AdminMutationBackend | None = Depends(get_backend),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        job_sql = _JOB_SQL.format(schema=schema)
        attempts_sql = _ATTEMPTS_SQL.format(schema=schema)
        events_sql = _EVENTS_SQL.format(schema=schema)

        is_archived = False
        archived_at: datetime | None = None

        audit_entries: list[dict[str, Any]] = []
        async with pool.acquire() as conn:
            job: asyncpg.Record | None = await conn.fetchrow(job_sql, job_id)
            if job is not None:
                attempts = await conn.fetch(attempts_sql, job_id)
                events = await conn.fetch(events_sql, job_id)
            else:
                job_archive_sql = _JOB_ARCHIVE_SQL.format(schema=schema)
                job = await conn.fetchrow(job_archive_sql, job_id)
                if job is None:
                    raise HTTPException(status_code=404, detail="Job not found")
                is_archived = True
                archived_at = job["archived_at"]
                attempts_archive_sql = _ATTEMPTS_ARCHIVE_SQL.format(schema=schema)
                attempts = await conn.fetch(attempts_archive_sql, job_id)
                # Events read from the same ledger the live arm reads -- and
                # in production that read comes back empty: the archive
                # sweep's DELETE FROM jobs cascades job_events away (the
                # sweep's own comment names the cascade; there is no
                # job_events_archive), so a job the archive arm can serve has
                # no events left. The read stays so the arm renders whatever
                # the ledger holds if an event archive ever lands; the
                # template renders the empty case honestly (removed at
                # archive), never as "No events recorded." -- that phrasing
                # misreads as the job never emitted any.
                events = await conn.fetch(events_sql, job_id)
            # The audit trail is queried for live and archived jobs: the
            # whole point of the no-FK design is that the record of who
            # cancelled what outlives the row. A schema the migration has
            # not reached yet renders the page without the section rather
            # than 500ing (the same degrade the schedules page shows for a
            # missing cron_schedules).
            try:
                audit_rows = await conn.fetch(_AUDIT_SQL.format(schema=schema), str(job_id))
                audit_entries = [_normalize_row(dict(r)) for r in audit_rows]
                for e in audit_entries:
                    e["detail"] = _blob_display_text(decode_jsonb(e.get("detail")))
            except asyncpg.exceptions.UndefinedTableError:
                audit_entries = []

        job_dict = _normalize_row(dict(job))
        job_dict["error_traceback"] = _truncate_traceback(
            _masked_traceback_for_display(job_dict.get("error_traceback"))
        )
        for _jsonb_key in ("progress_state", "payload", "metadata", "result"):
            job_dict[_jsonb_key] = decode_jsonb(job_dict.get(_jsonb_key))
        # Every blob this page renders as text is display-bounded; the
        # mappings the template reads structurally stay decoded ,
        # progress_state feeds the Progress timeline, and metadata feeds the
        # Batch section, whose text render uses the parallel
        # ``metadata_display`` key instead of the mapping.
        job_dict["payload"] = _blob_display_text(job_dict["payload"])
        job_dict["result"] = _blob_display_text(job_dict["result"])
        job_dict["metadata_display"] = _blob_display_text(job_dict["metadata"])
        # Workflow rows are cancelled as a run, never as a node: the page
        # must offer the run's own door instead of a generic cancel form
        # whose POST would be refused. Classified from the same predicate the
        # backend's refusal applies (pinned equal against PostgreSQL), so the
        # page and the write can never disagree about which rows those are.
        raw_metadata = job_dict["metadata"]
        metadata_map: dict[str, Any] | None = (
            cast("dict[str, Any]", raw_metadata) if isinstance(raw_metadata, dict) else None
        )
        workflow_node = workflow_cancel_excluded_row(
            job_dict.get("step_key"),  # pyright: ignore[reportUnknownArgumentType]  # Why: SELECT * projection, its shape is the row's own.
            metadata_map,
        )
        # A workflow row is also re-run as a node, never generically: the same
        # row set (minus the loop escalation row) is withheld from the Retry
        # form so the page never offers a POST the backend refuses. The retry
        # partition is a subset of the cancel one, so the run link computed
        # below is present whenever this is true.
        workflow_retry_required = workflow_retry_excluded_row(
            job_dict.get("step_key"),  # pyright: ignore[reportUnknownArgumentType]  # Why: SELECT * projection, its shape is the row's own.
            metadata_map,
        )
        workflow_run_id: str | None = None
        if workflow_node:
            metadata_flow_id = metadata_map.get("flow_id") if metadata_map is not None else None
            # A `__flow__` root owns itself, so its own id names the run when
            # metadata carries no flow link — the same fallback the backend's
            # refusal message uses.
            workflow_run_id = (
                metadata_flow_id if isinstance(metadata_flow_id, str) else str(job_dict["id"])
            )
        attempts_list = [_normalize_row(dict(a)) for a in attempts]
        for a in attempts_list:
            a["error_traceback"] = _truncate_traceback(
                _masked_traceback_for_display(a.get("error_traceback"))
            )
        events_list = [_normalize_row(dict(e)) for e in events]
        for e in events_list:
            e["detail"] = _blob_display_text(decode_jsonb(e.get("detail")))

        from taskq.inspection import JobInspector

        inspector = JobInspector(pool, schema, acquire_timeout=pool_acquire_timeout(pool))
        lineage_view: dict[str, object] | None = None
        if not is_archived:
            try:
                tree = await inspector.get_job_tree(job_id)
                if tree is not None:
                    nodes_by_id = {node.job_id: node for node in tree.nodes}
                    requested = next(
                        (node for node in tree.nodes if str(node.job_id) == str(job_id)), None
                    )
                    parent_id: str | None = None
                    if requested is not None and requested.parent_id is not None:
                        parent_id = str(requested.parent_id)
                    elif isinstance(job_dict.get("parent_id"), str):
                        parent_id = job_dict["parent_id"]
                    parent_node = next(
                        (node for node in tree.nodes if str(node.job_id) == parent_id), None
                    )
                    root_node = nodes_by_id.get(tree.root_job_id)
                    connector_ids = {str(connector_id) for connector_id, _ in tree.connector_links}
                    children_page = await inspector.list_children(job_id)
                    lineage_view = {
                        "parent_id": parent_id,
                        "parent": _lineage_node_view(parent_node)
                        if parent_node is not None
                        else None,
                        "parent_is_workflow_connector": parent_id in connector_ids,
                        "root_job_id": str(tree.root_job_id),
                        "root": _lineage_node_view(root_node) if root_node is not None else None,
                        "children": [_lineage_node_view(node) for node in children_page.items],
                        "children_truncated": children_page.next_cursor is not None,
                        "lineage_complete": tree.lineage_complete,
                        "truncated": tree.truncated,
                        "incomplete_reason": tree.incomplete_reason,
                        "incomplete_reason_text": _lineage_incomplete_text(
                            tree.incomplete_reason, tree.truncated
                        ),
                    }
            except (
                asyncpg.exceptions.UndefinedColumnError,
                asyncpg.exceptions.UndefinedTableError,
            ):
                lineage_view = None
        active_decisions_cursor = decisions_cursor or None
        try:
            decisions_page = await inspector.list_decisions(job_id, cursor=active_decisions_cursor)
        except InvalidQueryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except (asyncpg.exceptions.UndefinedColumnError, asyncpg.exceptions.UndefinedTableError):
            decisions_view: list[dict[str, object]] = []
            decisions_possibly_pruned = False
            decisions_next_cursor: str | None = None
            decisions_truncated = False
            decisions_has_prev = False
        else:
            decisions_view = [_decision_view(decision) for decision in decisions_page.items]
            decisions_possibly_pruned = decisions_page.decisions_possibly_pruned
            decisions_next_cursor = decisions_page.next_cursor
            decisions_truncated = decisions_next_cursor is not None
            decisions_has_prev = active_decisions_cursor is not None

        realtime_mode, mode_label = realtime_ctx

        # The mutation-refusal banner: keyed to the mutation redirects'
        # error codes, an unknown or absent code renders nothing (the
        # banner must never call a clean page a refusal).
        error_text: str | None = _ERROR_MESSAGES.get(error) if error else None

        html = tmpl.get_template("job_detail.html").render(
            job=job_dict,
            attempts=attempts_list,
            events=events_list,
            audit_entries=audit_entries,
            terminal_statuses=_TERMINAL_STATUSES,
            is_archived=is_archived,
            archived_at=archived_at,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
            csrf_token=csrf_token,
            admin_actions_enabled=settings.admin_actions_enabled,
            backend_configured=backend is not None,
            snooze_min_seconds=_SNOOZE_MIN_SECONDS,
            snooze_max_seconds=ADMIN_SNOOZE_MAX_SECONDS,
            error_text=error_text,
            lineage=lineage_view,
            decisions=decisions_view,
            decisions_possibly_pruned=decisions_possibly_pruned,
            decisions_truncated=decisions_truncated,
            decisions_next_cursor=decisions_next_cursor,
            decisions_has_prev=decisions_has_prev,
            workflow_cancel_required=workflow_node,
            workflow_retry_required=workflow_retry_required,
            workflow_run_id=workflow_run_id,
            # realtime.js is this page's transport in every mode (the
            # script block below: the stream in real-time mode, the state
            # poll everywhere else). The meta refresh alongside it was the
            # The double-fetch defect on this page - a full-document reload
            # racing the driver's own poll every interval.
            suppress_refresh=True,
        )
        return HTMLResponse(content=html)

    @router.post("/jobs/{job_id}/cancel")
    async def job_cancel(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        backend: AdminMutationBackend | None = Depends(get_backend),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )

        # reason is the one mutation text this route binds: it reaches the        # job_events ``detail`` jsonb insert via write_cancel_request, and
        # PostgreSQL rejects \u0000 in jsonb strings, the same
        # opaque-driver-error class the list filters reject with
        # parse_text_filter, so reason gets the same clean 400 here.
        #
        # reason is a form field now, not a query parameter: the cancel
        # form on the job detail page collects it (the operator is being
        # asked why, the browser should show the box, not the URL bar),
        # and the audit trail records what was submitted.
        form = await request.form()
        raw_reason = form.get("reason")
        reason = parse_text_filter(raw_reason if isinstance(raw_reason, str) else None, "reason")

        job = await backend.get(JobId(job_id))
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        if job.status in _TERMINAL_STATUSES:
            raise HTTPException(status_code=409, detail="Job is already in a terminal state")

        try:
            written = await backend.write_cancel_request(JobId(job_id), reason)
        except WorkflowCancellationRequiredError as exc:
            # The row is a node of a running flow (or the flow's root): a
            # generic cancel would strand the run around its ledger, so the
            # backend refuses. Report the refusal as a conflict and stop here:
            # nothing was written, so neither the audit row nor the folded
            # principal may claim a cancel that did not happen.
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not written:
            # The write refused: the row left its cancellable state between
            # the pre-check above and the write (a worker terminalised it),
            # or a cancel is already in flight (cancel_phase >= 1). The
            # refused-op contract: the operator must hear the refusal where
            # they land, not read a bare redirect as a landed cancel. The
            # job page renders the banner keyed to this redirect.
            return RedirectResponse(
                url=f"{base_path}/jobs/{job_id}?error=cancel-not-applied",
                status_code=303,
            )

        if written:
            # The backend committed its own transaction (the cancel stamp
            # plus the cancel_request/state_change event rows), so the
            # audit row rides a separate bounded checkout: record it, and
            # fold the operator principal into the cancel_request event's
            # detail so the per-job event log on this page carries who
            # acted, not only the admin_audit table. Both degrade loudly
            # rather than failing a cancel that already landed.
            await record_admin_action_safe(
                pool,
                schema=schema,
                principal=principal,
                action=ACTION_JOB_CANCEL,
                target_type=TARGET_TYPE_JOB,
                target_id=str(job_id),
                reason=reason,
            )
            await fold_principal_into_cancel_event(
                pool, schema=schema, job_id=job_id, principal=principal
            )

        # The redirect must carry base_path: a relative ../../ URL only
        # resolves back to the job page when the router is mounted at the
        # root, under a host prefix it climbs out of the mount and 404s
        # (or lands in the host's own routes).
        return RedirectResponse(url=f"{base_path}/jobs/{job_id}", status_code=303)

    @router.post("/jobs/{job_id}/snooze")
    async def job_snooze(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        backend: AdminMutationBackend | None = Depends(get_backend),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        """Defer one queued job by an operator-chosen number of seconds.

        The gates run in the cheapest-first order (actions enabled, CSRF, form
        parsing, backend presence), and there is deliberately no
        ``backend.get()`` preflight: the guarded write classifies the row under
        its own lock, so a read here would only add a second, staler view (and,
        on a ``pg_pool=`` mount, a read on a different pool than the write).

        The job row, its ``job_events`` row and the ``admin_audit`` row commit
        in ONE transaction on the admin pool, so an operator never sees a
        deferral whose event or audit record is missing. There is no
        ``isinstance`` branch: every backend runs the caller-supplied-connection
        form, and the in-memory twin acknowledges the connection and mutates its
        own store.
        """
        form = await request.form()
        delay_seconds = _parse_snooze_delay(form.get("delay_seconds"))
        raw_reason = form.get("reason")
        reason = (
            parse_text_filter(raw_reason if isinstance(raw_reason, str) else None, "reason") or None
        )
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )

        operator_subject = principal_subject(principal)
        async with pool.acquire() as conn, conn.transaction():
            outcome = await backend.snooze_job_with_conn(
                conn,
                JobId(job_id),
                delay_seconds=delay_seconds,
                operator_subject=operator_subject,
                operator_reason=reason,
            )
            if outcome.applied:
                # Same transaction as the deferral: an audit write that cannot
                # land rolls the reschedule back with it, so the trail can
                # never be short of the write it describes.
                await record_admin_action(
                    conn,
                    schema=schema,
                    principal=principal,
                    action=ACTION_JOB_SNOOZE,
                    target_type=TARGET_TYPE_JOB,
                    target_id=str(job_id),
                    reason=reason,
                    detail={
                        "requested_delay_seconds": delay_seconds,
                        "scheduled_at": (
                            outcome.scheduled_at.isoformat()
                            if outcome.scheduled_at is not None
                            else None
                        ),
                    },
                )

        if outcome.refusal == "not_found":
            raise HTTPException(status_code=404, detail="Job not found")
        if outcome.refusal is not None:
            # The refused-op contract: the operator lands on the job page with
            # the refusal named, not on a bare redirect that reads as a landed
            # deferral.
            return RedirectResponse(
                url=f"{base_path}/jobs/{job_id}?error=snooze-{outcome.refusal}",
                status_code=303,
            )
        return RedirectResponse(url=f"{base_path}/jobs/{job_id}", status_code=303)

    if router.workflows_enabled:
        # The flow progress stream rides the workflow surface: with the
        # workflow UI switched off there is no run page to consume it, so the
        # path stays unregistered and answers 404 like the other workflow
        # routes. The per-job progress routes this module and the nested
        # progress router register are not workflow surface and are untouched.
        _register_flow_progress_stream(router)


def _register_flow_progress_stream(router: APIRouter) -> None:
    """Register the workflow progress stream: the SSE face's HTTP mapping.

    The admin mount registers it only while the workflow surface is enabled
    (see :func:`register`), so a job-queue-only deployment serves no stream
    for a ledger nothing renders.
    """

    @router.get("/api/flow/{flow_id}/progress/stream")
    async def flow_progress_stream(  # pyright: ignore[reportUnusedFunction, reportUntypedFunctionDecorator]  # Why: registered via FastAPI decorator; pyright cannot see the route registration, and the router's `.get` is the untyped decorator shape the file's other registrations already carry their ignores for.
        flow_id: uuid.UUID,
        request: Request,
        last_event_id: int | None = Query(default=None),
    ) -> Any:
        """The run's progress stream: the seq-cursor replay over the one
        workflow stream, mapped onto SSE.

        A ``display`` frame first (the LEDGER + the state
        channel — the node states are ledger-derived, never stream-derived:
        the progress-lie fence), then ``progress`` frames in seq order
        (``id:`` the seq — the browser ``EventSource``'s reconnect contract),
        and — when the ring pruned past the reconnecting cursor — the NAMED
        ``resync`` frame (the partial mode + the state payload) before the
        tail, never a silent empty-success.

        The transport splits in two: the optional ``ProgressListener`` is a
        LISTEN consumer and takes its connection from the stream pool (a
        dedicated ``stream_pool`` when the host wired one), while every poll's
        short-lived read stays on the bounded *primary* pool, re-resolved per
        iteration so the stream follows a credential rotation. On a dedicated
        mode rotation the LISTEN side stays on the host-owned stream pool and
        only the reads move.

        The session law (the shared ``session_gate``): the admin's
        ``session_verifier`` re-runs before the LISTEN consumer exists and
        before the first display read, then once per poll tick inside the
        generator, so a revoked (or unverifiable) session is refused at the
        door or ends at the next tick — active or idle — before any further
        frame or query.

        The workflows imports are lazy — this module
        never imports ``taskq.workflows`` at module scope.
        """
        # Resolved here on the event loop, not via sync ``Depends``: each is
        # an O(1) ``app.state`` lookup, and a sync ``Depends`` costs a
        # ``run_in_threadpool`` hop per connection — two more on top of the
        # router-level cache dependency's own, spent under exactly the
        # SSE-connect bursts the budget exists to bound.
        stream_pool = get_stream_pool(request)
        schema = get_schema(request)
        settings = get_settings(request)

        from sse_starlette.event import ServerSentEvent

        from taskq.workflows._progress_read import progress_stream_generator
        from taskq.workflows.engine import render_workflow_sql

        # The cursor: the header wins (whatwg SSE §9.2.1 — the browser sends
        # it on reconnect); the query param is the curl/debugging convenience.
        header_val = request.headers.get("Last-Event-ID")
        cursor = 0
        if header_val is not None:
            try:
                cursor = int(header_val)
            except ValueError:
                raise HTTPException(
                    status_code=400,
                    detail="Last-Event-ID must be a non-negative integer sequence number",
                ) from None
            if cursor < 0:
                raise HTTPException(
                    status_code=400,
                    detail="Last-Event-ID must be a non-negative integer sequence number",
                )
        elif last_event_id is not None:
            if last_event_id < 0:
                raise HTTPException(
                    status_code=400,
                    detail="last_event_id must be a non-negative integer sequence number",
                )
            cursor = last_event_id

        wsql = render_workflow_sql(schema)

        # The admin's primary pool is authoritative for this stream's read side:
        # a closed client refuses it before any permit is taken, exactly as it
        # refuses the pages, instead of opening a 200 stream that ends at once.
        get_pg_pool(request)

        # The session re-check every admin SSE family keeps, bound once per
        # stream: it runs before the LISTEN consumer exists and before the
        # first display read, then once per poll tick inside the generator so a
        # quiet flow enforces revocation without a wasted query.
        session_verifier = get_session_verifier(request)
        session_still_valid = session_gate(
            (lambda: session_verifier(request)) if session_verifier is not None else None,
            logger,
            revoked_warning="flow-progress-session-revoked",
            timeout_warning="flow-progress-session-recheck-timeout",
            log_fields={"flow_id": str(flow_id)},
        )

        # All admin SSE routes share one global concurrency budget so concurrent
        # streams cannot multiply across endpoints. Every permit below is a
        # SlotLease released exactly once: by this handler's except-arm on the
        # exits that never returned a response, or by the managed response's
        # finalizer once ASGI owns it.
        leases: list[SlotLease] = []
        try:
            sse_semaphore = await acquire_sse_slot(
                ADMIN_SSE_BUDGET_KEY,
                settings.admin_max_sse_connections,
                surface="admin",
                status_code=503,
                headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
                metric_topic="flow-progress-stream",
            )
            sse_lease = SlotLease(
                sse_semaphore,
                on_release=lambda: record_sse_connection_closed("admin", "flow-progress-stream"),
            )
            leases.append(sse_lease)
            # ProgressListener is an optional latency accelerator on top of
            # progress_stream_generator's 1s bounded poll. Its LISTEN connection
            # is the stream pool's (a dedicated stream_pool may spend its whole
            # max_size on streams); only reserve one when the pool has safe
            # headroom, otherwise the acquire degrades loudly to the polling
            # reads alone, with zero held connections across idle ticks.
            listen_lease = await acquire_pool_listen_slot(
                request.app.state,
                stream_pool,
                topic="flow-progress-stream",
                fail_fast=False,
                dedicated=has_dedicated_stream_pool(request),
            )
            if listen_lease is not None:
                leases.append(listen_lease)

            read_pool = live_admin_pool_resolver(request)

            async def _frames() -> AsyncGenerator[ServerSentEvent, None]:
                listener: Any = None

                async def _stop_listener() -> None:
                    nonlocal listener
                    active = listener
                    listener = None
                    if active is None:
                        return
                    try:
                        await shield_with_retrieval(
                            asyncio.wait_for(active.stop(), timeout=CLOSE_TIMEOUT_SECS)
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.warning(
                            "flow-progress-listener-stop-failed",
                            flow_id=str(flow_id),
                            error_type=type(exc).__name__,
                            error=str(exc),
                        )

                async def _drop_listener_and_release_lease() -> None:
                    try:
                        await _stop_listener()
                    finally:
                        if listen_lease is not None:
                            listen_lease.release()
                        record_sse_listen_degraded(
                            "flow-progress-stream", reason="listener_stopped"
                        )

                if not await session_still_valid():
                    # Refused at the door: no LISTEN consumer, no display read,
                    # no frame. The managed response's finalizer hands both
                    # permits back.
                    return

                try:
                    if listen_lease is not None:
                        from taskq.workflows.api._progress_listen import ProgressListener

                        listener = ProgressListener(
                            stream_pool,
                            schema,
                            flow_id=JobId(flow_id),
                            max_consecutive_failures=MAX_STREAM_CONSECUTIVE_FAILURES,
                            resolve_pool=lambda: get_stream_pool(request),
                        )
                        await listener.start()
                    async with contextlib.aclosing(
                        progress_stream_generator(
                            read_pool(),
                            wsql,
                            flow_id=JobId(flow_id),
                            last_event_id=cursor,
                            listener=listener,
                            resolve_pool=read_pool,
                            on_listener_closed=_drop_listener_and_release_lease,
                            should_continue=session_still_valid,
                        )
                    ) as frames:
                        async for frame in frames:
                            yield ServerSentEvent(
                                event=frame["event"], id=frame["id"], data=frame["data"]
                            )
                except HTTPException as exc:
                    if exc.status_code == 503:
                        logger.warning("flow-progress-stream-pool-exhausted", flow_id=str(flow_id))
                        return
                    raise
                except AdminPoolUnavailableError as exc:
                    # Post-headers: no live pool can serve this stream again
                    # (a closed client, an unbound deferred wiring). End it
                    # rather than crash the ASGI call.
                    logger.warning(
                        "flow-progress-stream-no-pool",
                        flow_id=str(flow_id),
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
                except PG_UNAVAILABLE_FAMILY as exc:
                    # The database is unreachable mid-stream: the client's
                    # EventSource reconnects and either resumes or gets the
                    # route's own 503. Ending the stream cleanly here keeps
                    # the outage out of the ASGI error log.
                    logger.warning(
                        "flow-progress-stream-degraded",
                        flow_id=str(flow_id),
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
                finally:
                    # Bounded and shielded: the pump stop is what returns the
                    # dedicated LISTEN connection, so it must survive any
                    # cancellation landing on teardown. The managed response's
                    # innermost finally releases all remaining leases even if
                    # stop times out.
                    await _stop_listener()

            return ManagedEventSourceResponse(
                _frames(),
                leases=leases,
                headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
            )
        except BaseException:
            for lease in leases:
                lease.release()
            raise
