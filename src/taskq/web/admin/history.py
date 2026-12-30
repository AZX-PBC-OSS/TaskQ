"""Historical job list and per-actor metrics for live and archived jobs."""

import time
import uuid
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import asyncpg
import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from jinja2 import Environment

from taskq._json_response import orjson_response_class
from taskq.obs import safe_str
from taskq.web._pool import BoundedPool
from taskq.web.admin._actor_stats import fetch_actor_stats, resolve_stats_window
from taskq.web.admin._bounded_read import (
    PAGE_READ_DEADLINE_S,
    SINGLE_READ_DEADLINE_S,
    BoundedReader,
    bounded_reads,
)
from taskq.web.admin._constants import (
    _ALL_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _FETCH_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _PAGE_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    _TERMINAL_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: shared terminal status set used to describe the default /history scope.
    parse_cursor_timestamp,
    parse_job_statuses,
    parse_text_filter,
    reject_unknown_query_params,
)
from taskq.web.admin._error_handling import PG_UNAVAILABLE_FAMILY
from taskq.web.admin._factory import (
    get_admin_pool,
    get_realtime_ctx,
    get_schema,
    get_templates,
)

logger = structlog.get_logger("taskq.web.admin.history")

#: How many matching rows the summary cards count, and the one-row overfetch
#: that proves there are more. Row 1,001 is a sentinel only: it decides whether
#: the window was cut and is never counted, so the cards and the success rate
#: always describe exactly the same rows.
_SUMMARY_WINDOW: int = 1000
_SUMMARY_LIMIT: int = _SUMMARY_WINDOW + 1

_CURSOR_NULL_SENTINEL: str = "__NULL__"
_CURSOR_FAR_FUTURE: datetime = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)

#: Every query parameter the page declares. FastAPI drops the rest, so an
#: undeclared key (``actorr`` typed for ``actor``) would render the page
#: unfiltered and read as the answer to the operator's ask; the guard below
#: refuses it instead. The route signature below must name every entry here;
#: keeping the signature and allow-list adjacent makes that drift visible.
_ACCEPTED_QUERY_PARAMS: tuple[str, ...] = (
    "status",
    "actor",
    "queue",
    "error_class",
    "cursor_at",
    "cursor_id",
    "cursor_created",
    "cursor_dir",
)

# JSON responses render through orjson (taskq._json), never stdlib json ,
# byte-identical bodies to starlette's stdlib JSONResponse for these payloads.
_OrjsonJSONResponse: "type[JSONResponse]" = orjson_response_class()

# ── History list SQL ────────────────────────────────────────────────────

# Shared column list, both tables have identical core columns.
# retry_kind feeds the attempt_budget macro: an indefinite row's stored
# max_attempts is inert, and a column the query never fetches can never be
# rendered (the jobs-list pin's shape). error_class is the short classifier
# name the Error cell badges - inline in the row, unlike the unbounded,
# actor-derived error_message/error_traceback text, which these list queries
# never read (a TOASTed value per row, per page turn).
_SELECT_COLS = (
    "id, actor, queue, status, finished_at, created_at, started_at, "
    "CASE WHEN started_at IS NOT NULL AND finished_at IS NOT NULL "
    "  THEN extract(epoch from finished_at - started_at) * 1000 "
    "  ELSE NULL END AS duration_ms, "
    "attempt, max_attempts, retry_kind, error_class, "
    "true AS is_archived"
)
_SELECT_COLS_LIVE = (
    "id, actor, queue, status, finished_at, created_at, started_at, "
    "CASE WHEN started_at IS NOT NULL AND finished_at IS NOT NULL "
    "  THEN extract(epoch from finished_at - started_at) * 1000 "
    "  ELSE NULL END AS duration_ms, "
    "attempt, max_attempts, retry_kind, error_class, "
    "false AS is_archived"
)

# The walk's sort key, stated once: the ORDER BY and the keyset cursor
# predicate must be the same tuple or the seam is not a seam -- the row-wise
# comparison can only describe "strictly after the last row shown" when it
# covers every column the ordering uses. The finished NULL range is pinned
# to the walk's top by the same COALESCE ceiling the cursor compares, so a
# NULL-finished row can never sit on the far side of a seam its cursor
# cannot describe. Ordering by a status_priority case the
# cursor never carried, dropping created_at from the predicate entirely,
# would replay the previous page and skip
# rows no page ever served: id order and created_at order disagree
# wherever a worker's clock is skewed (id is the
# enqueuing worker's UUIDv7 clock, created_at is the database clock).
#
# The ordering cannot sit as a bare ORDER BY over the UNION ALL --
# PostgreSQL rejects an ORDER BY that is not an output column of the set
# operation ("invalid UNION/INTERSECT/EXCEPT ORDER BY clause") -- so the
# union is wrapped and the sort applied to the wrapper, the same shape the
# jobs list's reversed prev pages use.
#
# The wrapper sort is also where the naive walk's cost lives: a sort
# over a set operation cannot be served by index order (the planner does
# not propagate pathkeys through computed set-operation output columns),
# so sorting the union directly makes every page turn read and top-N
# sort every matching row of the
# archive, 18 ms at a 100k-row archive and growing linearly with
# retention. The walk therefore sorts and limits each branch (the
# per-branch ORDER BY is the same tuple over a bare table, which the
# seam indexes 01.00.20_01 serves as an index scan that starts at the
# seam and stops at the branch limit) and the outer sort only merges the
# two branches' pages, at most 2 * limit rows: same total order, same
# seam, the page's cost independent of the archive's size.
_HISTORY_SEAM_PREDICATE = (
    "  AND (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz), "
    "created_at, id) < ($5, $6, $7)"
)

# The prev walk's arms: the reversed seam and ordering (the walk moves
# from the cursor toward the top of the desc display order), the wrapper
# re-sorted into the display order - the same direction-aware pair the
# jobs page walks with.
_HISTORY_SEAM_PREDICATE_BACKWARD = (
    "  AND (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz), "
    "created_at, id) > ($5, $6, $7)"
)

_HISTORY_ORDER_BY = (
    "ORDER BY COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz) DESC, "
    "created_at DESC, id DESC"
)

_HISTORY_ORDER_BY_BACKWARD = (
    "ORDER BY COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz) ASC, "
    "created_at ASC, id ASC"
)

_HISTORY_UNION_TEMPLATE = """\
SELECT * FROM (
  (SELECT {cols}
      FROM "{schema}".jobs_archive
      WHERE status = ANY($1)
        AND ($2::text IS NULL OR actor ILIKE '%' || $2 || '%')
        AND ($3::text IS NULL OR queue = $3)
        AND ($4::text IS NULL OR error_class = $4){seam}
      {order_by}
      LIMIT {limit})
UNION ALL
  (SELECT {cols_live}
      FROM "{schema}".jobs
      WHERE status = ANY($1)
        AND ($2::text IS NULL OR actor ILIKE '%' || $2 || '%')
        AND ($3::text IS NULL OR queue = $3)
        AND ($4::text IS NULL OR error_class = $4){seam}
      {order_by}
      LIMIT {limit})
) sub
{order_by}
LIMIT {limit}"""

# The backward (prev) fetch: each branch takes the rows nearest the
# cursor in the reversed order ({branch_order_by} asc), and the wrapper
# re-sorts into the display (newest-first) order ({wrapper_order_by}
# desc) - two different orders, bound separately. No outer limit: the
# branches are already limited to the fetch, and the display truncation
# takes the page from the end of the re-sorted list (the overfetch row is
# the one nearest the cursor).
_HISTORY_UNION_TEMPLATE_BACKWARD = """\
SELECT * FROM (
  (SELECT {cols}
      FROM "{schema}".jobs_archive
      WHERE status = ANY($1)
        AND ($2::text IS NULL OR actor ILIKE '%' || $2 || '%')
        AND ($3::text IS NULL OR queue = $3)
        AND ($4::text IS NULL OR error_class = $4){seam}
      {branch_order_by}
      LIMIT {limit})
UNION ALL
  (SELECT {cols_live}
      FROM "{schema}".jobs
      WHERE status = ANY($1)
        AND ($2::text IS NULL OR actor ILIKE '%' || $2 || '%')
        AND ($3::text IS NULL OR queue = $3)
        AND ($4::text IS NULL OR error_class = $4){seam}
      {branch_order_by}
      LIMIT {limit})
) sub
{wrapper_order_by}"""


def _history_list_sql(schema: str, *, cursor: bool, limit: int, backward: bool = False) -> str:
    """Return the history list SELECT for *schema*, paged or not.

    ``cursor=True`` binds the keyset seam ($5 finished-or-ceiling, $6
    created_at, $7 id) into both sides' WHERE; each branch's ORDER BY is
    exactly the tuple that predicate compares, so the seam can neither
    replay nor skip a row the ordering places on one side of it. Each
    branch is sorted and limited to the page itself, and the outer sort
    merges the two pages under the same tuple -- the union of the two
    branches' top-``limit`` rows contains the global top-``limit`` rows,
    so the page is identical to sorting the whole union.

    ``backward=True`` walks from the cursor TOWARD the top of the display
    order (the prev turn): the seam and the per-branch ordering reverse
    together, the wrapper re-sorts into the display order, and the
    caller's display truncation takes the page from the END of the fetch
    (the overfetch row is the one nearest the cursor).
    """
    if backward:
        seam = f"\n{_HISTORY_SEAM_PREDICATE_BACKWARD}" if cursor else ""
        union = _HISTORY_UNION_TEMPLATE_BACKWARD.format(
            schema=schema,
            seam=seam,
            cols=_SELECT_COLS,
            cols_live=_SELECT_COLS_LIVE,
            branch_order_by=_HISTORY_ORDER_BY_BACKWARD,
            wrapper_order_by=_HISTORY_ORDER_BY,
            limit=limit,
        )
        return union
    seam = f"\n{_HISTORY_SEAM_PREDICATE}" if cursor else ""
    union = _HISTORY_UNION_TEMPLATE.format(
        schema=schema,
        seam=seam,
        cols=_SELECT_COLS,
        cols_live=_SELECT_COLS_LIVE,
        order_by=_HISTORY_ORDER_BY,
        limit=limit,
    )
    return union


#: The summary's projection: the ordering tuple plus the one column the cards
#: count. Nothing here renders a row, so the list's display columns (duration,
#: retry budget, error_class) would be read and thrown away.
_SUMMARY_COLS = "status, finished_at, created_at, id"


def _history_summary_sql(schema: str) -> str:
    """The most recent matching rows, in the history list's own order.

    Built from the same two-tier template as the list query, so the cards can
    only describe rows the table itself would serve first: each tier is ordered
    and limited to the window plus its one sentinel row, and the outer merge
    re-sorts the two pages under the same tuple. A bare ``LIMIT`` over an
    unordered ``UNION ALL`` would instead let the planner fill the limit from
    arbitrary archive pages, hiding the newest live failures the page exists to
    show.
    """
    return _HISTORY_UNION_TEMPLATE.format(
        schema=schema,
        seam="",
        cols=_SUMMARY_COLS,
        cols_live=_SUMMARY_COLS,
        order_by=_HISTORY_ORDER_BY,
        limit=_SUMMARY_LIMIT,
    )


# ── Error-class facet (the filter's suggestion list) ────────────────────

#: How many distinct classes the facet suggests: each branch returns at most
#: this many groups, so the ANSWER cannot grow with the number of distinct
#: labels a schema accumulates. The bound caps output groups, not scan work:
#: with fewer than 50 distinct classes the plan's ``Unique`` must walk every
#: non-null index entry before concluding no more groups exist, so the read's
#: cost scales with the distinct-class cardinality and the non-null failure
#: density, not with the table's row count alone. On the error_class-leading
#: partial indexes that walk is an ordered index-only read; the 30-second
#: cache below keeps it to one read per window, not per request.
_ERROR_CLASS_FACET_LIMIT: int = 50

#: Both populated branches, not just the archive: a class recorded only on
#: live terminal rows is exactly the one an operator triaging now wants.
_ERROR_CLASS_FACET_SQL = (
    f'(SELECT DISTINCT error_class FROM "{{schema}}".jobs_archive'
    f" WHERE error_class IS NOT NULL ORDER BY 1 LIMIT {_ERROR_CLASS_FACET_LIMIT})"
    f" UNION "
    f'(SELECT DISTINCT error_class FROM "{{schema}}".jobs'
    f" WHERE error_class IS NOT NULL ORDER BY 1 LIMIT {_ERROR_CLASS_FACET_LIMIT})"
    f" ORDER BY 1 LIMIT {_ERROR_CLASS_FACET_LIMIT}"
)

#: What the optional facet read degrades on: the admin's Postgres-unreachable
#: family (the shapes a required read answers 503 with) plus SQL errors, which
#: the family deliberately excludes - a broken facet query is a missing
#: suggestion list, not a page the operator cannot triage from.
_FACET_DEGRADED_FAMILY: tuple[type[BaseException], ...] = (
    asyncpg.PostgresError,
    *PG_UNAVAILABLE_FAMILY,
)

#: How long one facet answer is shared before it is queried again. Thirty
#: seconds of staleness is acceptable for suggestions, and the cache makes the
#: read behind them a once-per-window cost instead of a per-request one.
_ERROR_CLASS_FACET_TTL_S: float = 30.0

#: One entry per (database, schema) pair the router serves. An admin process
#: mounts one or two; the bound keeps a sequence of rotated pools from growing
#: the memo without limit.
_ERROR_CLASS_FACET_MAX_ENTRIES: int = 16


@dataclass(slots=True)
class _FacetEntry:
    """One cached facet answer: its classes, when they were read, and by which pool."""

    stored_at: float
    classes: tuple[str, ...]
    pool: object


#: ``(id(pool), schema)``: the axes a facet answer is valid for.
type _FacetKey = tuple[int, str]


class _ErrorClassFacetMemo:
    """A router's short-TTL cache of the bounded error-class facet.

    Keyed on the RAW pool behind the per-request ``BoundedPool`` wrapper and
    on the schema, and served only while the entry's pool is still the same
    object (``is``: a recycled ``id()`` names a different database). One
    router instance owns one memo, so two apps - or two parallel tests - never
    answer each other's classes, and a pool rotation starts from its own
    query instead of a sibling's answer. Entries are bounded and evicted
    oldest-first; a failed query never reaches :meth:`store`, so it cannot
    poison the window. The clock is injectable because the TTL is the
    behaviour under test.
    """

    __slots__ = ("_clock", "_entries", "_max_entries", "_ttl")

    def __init__(
        self,
        *,
        ttl: float,
        clock: Callable[[], float],
        max_entries: int = _ERROR_CLASS_FACET_MAX_ENTRIES,
    ) -> None:
        self._ttl = ttl
        self._clock = clock
        self._max_entries = max_entries
        self._entries: OrderedDict[_FacetKey, _FacetEntry] = OrderedDict()

    def fresh(self, pool: BoundedPool, schema: str) -> tuple[str, ...] | None:
        """The cached classes for this pool and schema, or ``None`` on a miss."""
        raw_pool = pool.pool
        key = (id(raw_pool), schema)
        entry = self._entries.get(key)
        if entry is None or self._clock() - entry.stored_at >= self._ttl:
            return None
        if entry.pool is not raw_pool:
            return None
        self._entries.move_to_end(key)
        return entry.classes

    def store(self, pool: BoundedPool, schema: str, classes: Iterable[str]) -> None:
        """Remember *classes* for this pool and schema for one TTL window."""
        raw_pool = pool.pool
        key = (id(raw_pool), schema)
        self._entries[key] = _FacetEntry(
            stored_at=self._clock(), classes=tuple(classes), pool=raw_pool
        )
        self._entries.move_to_end(key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)


# ── Stats SQL ───────────────────────────────────────────────────────────
# The per-actor aggregate lives in _actor_stats.py, shared with the
# actors page; the endpoint below is a thin wrapper over it.


def _compute_success_rate(summary: dict[str, int]) -> float | None:
    terminal = sum(summary.get(s, 0) for s in ("succeeded", "failed", "crashed", "abandoned"))
    if terminal == 0:
        return None
    return round(summary.get("succeeded", 0) / terminal * 100, 1)


def _history_scope_label(statuses: Iterable[str]) -> str:
    """Header subtitle matching the statuses this query actually reads."""
    selected = frozenset(statuses)
    if selected == _ALL_STATUSES:
        return "Live and archived jobs in all statuses, newest first"
    if selected == _TERMINAL_STATUSES:
        return (
            "Terminal live and archived jobs by default "
            "(filter status for active jobs), newest first"
        )
    return "Filtered live and archived jobs, newest first"


async def _load_error_class_facet(
    reads: BoundedReader,
    memo: _ErrorClassFacetMemo,
    pool: BoundedPool,
    *,
    schema: str,
) -> tuple[str, ...]:
    """Read the bounded error-class facet and remember it for one TTL window.

    The facet only fills the filter's suggestion list, so a read that fails is
    a logged degrade to no suggestions rather than a page the operator cannot
    triage from: the exact-match filter keeps working from a typed class. The
    failure is deliberately not stored, so the next render retries - and not
    cached, so it cannot serve an empty list for the whole window.
    """
    try:
        classes = tuple(
            row["error_class"]
            for row in await reads.fetch(_ERROR_CLASS_FACET_SQL.format(schema=schema))
        )
    except _FACET_DEGRADED_FAMILY as exc:
        logger.warning(
            "admin-history-facet-degraded",
            schema=schema,
            error_type=type(exc).__name__,
            error=safe_str(exc),
        )
        return ()
    memo.store(pool, schema, classes)
    return classes


def register(router: APIRouter) -> None:
    """Attach history list and stats routes to *router*."""

    # The facet memo belongs to this router instance: two apps, two schemas, or
    # two parallel tests never answer from each other's cached classes (see
    # _ErrorClassFacetMemo).
    facet_memo = _ErrorClassFacetMemo(ttl=_ERROR_CLASS_FACET_TTL_S, clock=time.monotonic)

    @router.get("/history", response_class=HTMLResponse)
    async def history_list(  # pyright: ignore[reportUnusedFunction]  # Why: FastAPI decorator pattern prevents pyright from seeing registration via router.get().
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        status: list[str] = Query(default=[]),
        actor: str | None = Query(default=None, max_length=128),
        queue: str | None = Query(default=None),
        error_class: str | None = Query(default=None, max_length=128),
        cursor_at: str | None = Query(default=None),
        cursor_id: str | None = Query(default=None),
        cursor_created: str | None = Query(default=None),
        cursor_dir: str = Query(default="next"),
    ) -> HTMLResponse:
        # The undeclared-param refusal first: FastAPI would drop any key this
        # signature does not name, and a dropped filter renders the page
        # 200-unfiltered - the operator's ask silently ignored.
        reject_unknown_query_params(request, _ACCEPTED_QUERY_PARAMS)
        if actor == "":
            actor = None
        if queue == "":
            queue = None
        if error_class == "":
            error_class = None
        if cursor_at == "":
            cursor_at = None
        if cursor_id == "":
            cursor_id = None
        if cursor_created == "":
            cursor_created = None

        # NUL guard before the text binds ($2-$4): asyncpg rejects a NUL in
        # a text parameter with an opaque 22021, the same class the jobs
        # list filters guard against via parse_text_filter.
        actor = parse_text_filter(actor, "actor")
        queue = parse_text_filter(queue, "queue")
        error_class = parse_text_filter(error_class, "error_class")

        statuses = parse_job_statuses(status)

        parsed_at: datetime | None = None
        parsed_id: uuid.UUID | None = None
        parsed_created: datetime | None = None
        if cursor_at is not None or cursor_id is not None or cursor_created is not None:
            # All three keys of the walk's sort tuple travel together: a
            # cursor carrying any two of them cannot describe a seam (the
            # missing key would silently re-admit rows the ordering puts
            # before it), so a partial cursor is the same clean 400 the
            # page's malformed-cursor contract already answers with.
            if cursor_at is None or cursor_id is None or cursor_created is None:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "cursor_at, cursor_created and cursor_id must all be provided together"
                    ),
                )
            if cursor_at == _CURSOR_NULL_SENTINEL:
                parsed_at = _CURSOR_FAR_FUTURE
            else:
                parsed_at = parse_cursor_timestamp(cursor_at, "cursor_at")
            parsed_created = parse_cursor_timestamp(cursor_created, "cursor_created")
            try:
                parsed_id = uuid.UUID(cursor_id)
            except (ValueError, TypeError):
                raise HTTPException(
                    status_code=400,
                    detail=f"cursor_id is not a valid UUID: {cursor_id!r}",
                ) from None

        # The walk resolves once: a cursor-less request is the unpaged
        # first page and walks forwards whatever the query string said (a
        # reversed unpaged query would serve the tail as page one).
        backward = parsed_at is not None and cursor_dir == "prev"
        list_first_sql = _history_list_sql(schema, cursor=False, limit=_FETCH_SIZE)
        list_cursor_sql = _history_list_sql(
            schema, cursor=True, limit=_FETCH_SIZE, backward=backward
        )
        summary_sql = _history_summary_sql(schema)
        # A fresh facet short-circuits the read; a miss is fetched on the same
        # checkout the page already holds (no second checkout to wait on).
        facet = facet_memo.fresh(pool, schema)

        async with bounded_reads(
            pool,
            operation="history-page",
            deadline_s=PAGE_READ_DEADLINE_S,
            schema=schema,
        ) as reads:
            if parsed_at is not None and parsed_id is not None and parsed_created is not None:
                rows = await reads.fetch(
                    list_cursor_sql,
                    statuses,
                    actor,
                    queue,
                    error_class,
                    parsed_at,
                    parsed_created,
                    parsed_id,
                )
            else:
                rows = await reads.fetch(list_first_sql, statuses, actor, queue, error_class)
            summary_rows = await reads.fetch(summary_sql, statuses, actor, queue, error_class)
            if facet is None:
                facet = await _load_error_class_facet(reads, facet_memo, pool, schema=schema)

        overfetched = len(rows) > _PAGE_SIZE
        # Direction-aware display truncation (the jobs page's
        # _display_slice shape): a forward fetch serves its first page
        # worth of rows; a backward fetch is the rows nearest the cursor
        # in display order, so the page is the last page-worth of the
        # fetch. Backward fetches arrive re-sorted into display order by
        # the wrapper.
        display_rows = list(rows[:_PAGE_SIZE] if not backward else rows[-_PAGE_SIZE:])

        # Direction-aware page flags: a forward page knows a next page
        # exists iff it overfetched and has a previous iff a cursor was
        # applied; a backward page mirrors both.
        paged_in = parsed_at is not None and parsed_id is not None and parsed_created is not None
        if backward:
            has_prev = overfetched
            has_next = True
        else:
            has_next = overfetched
            has_prev = paged_in

        next_cursor_at: str | None = None
        next_cursor_id: str | None = None
        next_cursor_created: str | None = None
        prev_cursor_at: str | None = None
        prev_cursor_id: str | None = None
        prev_cursor_created: str | None = None
        if display_rows:
            last = display_rows[-1]
            next_cursor_at = (
                _CURSOR_NULL_SENTINEL
                if last["finished_at"] is None
                else last["finished_at"].isoformat()
            )
            next_cursor_created = last["created_at"].isoformat()
            next_cursor_id = str(last["id"])
            first = display_rows[0]
            prev_cursor_at = (
                _CURSOR_NULL_SENTINEL
                if first["finished_at"] is None
                else first["finished_at"].isoformat()
            )
            prev_cursor_created = first["created_at"].isoformat()
            prev_cursor_id = str(first["id"])

        # Row 1,001 only proves the window was cut; the cards count exactly
        # the first _SUMMARY_WINDOW rows, so the totals, the per-status cards
        # and the success rate can never disagree about how many rows they
        # describe (an exact answer at or below the window). The window size is
        # formatted once here and rendered into both the badge and the labels,
        # so the page cannot claim a window it did not measure.
        summary_capped = len(summary_rows) > _SUMMARY_WINDOW
        window_rows = summary_rows[:_SUMMARY_WINDOW]
        summary: dict[str, int] = Counter(r["status"] for r in window_rows)
        summary_window_label = f"{_SUMMARY_WINDOW:,}"
        total_display = f"{summary_window_label}+" if summary_capped else f"{len(window_rows):,}"
        success_rate = _compute_success_rate(summary)

        jobs = [dict(r) for r in display_rows]
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("history.html").render(
            # A filter-driven page: a meta refresh would wipe filter text the
            # operator is typing and close the status combobox mid-selection.
            suppress_refresh=True,
            jobs=jobs,
            statuses=statuses,
            all_statuses=sorted(_ALL_STATUSES),
            scope_label=_history_scope_label(statuses),
            actor_filter=actor,
            queue_filter=queue,
            error_class_filter=error_class,
            error_class_facet=facet,
            has_next=has_next,
            has_prev=has_prev,
            next_cursor_at=next_cursor_at,
            next_cursor_created=next_cursor_created,
            next_cursor_id=next_cursor_id,
            prev_cursor_at=prev_cursor_at,
            prev_cursor_created=prev_cursor_created,
            prev_cursor_id=prev_cursor_id,
            cursor_dir="prev" if backward else "next",
            summary=summary,
            summary_capped=summary_capped,
            summary_window_label=summary_window_label,
            total_display=total_display,
            success_rate=success_rate,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)

    @router.get("/api/history/stats")
    async def history_stats(  # pyright: ignore[reportUnusedFunction]  # Why: FastAPI decorator pattern prevents pyright from seeing registration via router.get().
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        window: str | None = Query(default=None),
    ) -> JSONResponse:
        # Same closed-set window selector the actors page renders as a
        # toggle; None / "all" is the documented default. One statement, so the
        # outer budget is the single-read one rather than the page deadline.
        window_delta = resolve_stats_window(window)
        async with bounded_reads(
            pool,
            operation="history-stats",
            deadline_s=SINGLE_READ_DEADLINE_S,
            schema=schema,
            window=window,
        ) as reads:
            data: list[dict[str, Any]] = await reads.read(
                fetch_actor_stats, schema=schema, per_queue=True, window=window_delta
            )
        return _OrjsonJSONResponse(content={"actors": data})
