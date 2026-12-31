"""Queue overview and queue detail admin pages with keyset pagination."""

import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from urllib.parse import quote

import asyncpg
import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from jinja2 import Environment

from taskq.backend._dispatch import (
    set_queue_max_concurrent,  # pyright: ignore[reportPrivateUsage]  # Why: the operator-grade queue-cap seam (name rule, cap guard, row + slot-bucket transaction and cache invalidation live with the write); the worker's wrapper would violate the admin package's import boundary.
    set_queue_max_concurrent_per_key,  # pyright: ignore[reportPrivateUsage]  # Why: the operator-grade per-partition cap seam (the round-robin requirement is enforced by the write itself); the worker's wrapper would violate the admin package's import boundary.
    set_queue_paused,  # pyright: ignore[reportPrivateUsage]  # Why: the operator-grade queue-pause seam (validation + cache invalidation live with the row write); importing the worker's wrapper instead would violate the admin package's import boundary.
)
from taskq.backend._protocol import _validate_queue_name  # pyright: ignore[reportPrivateUsage]  # Why: the HTTP boundary applies the canonical queue-name rule before checking out a connection.
from taskq.backend._sql_fragments import (
    assignment_routed_unpinned_predicate_sql,
    effective_routing_queue_sql,
    queue_cap_slot_counts_sql,
    row_routed_queue_sql,
)
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT, QUEUE_PARTITION_DIGEST_LOG_CHARS
from taskq.insights import fetch_queue_partitions
from taskq.queue_retirement import (
    QueueRetirementStatus,
    queue_retirement_status,
    queue_retirement_statuses,
)
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin._audit import (
    ACTION_QUEUE_PAUSE,
    ACTION_QUEUE_RESUME,
    ACTION_QUEUE_SET_MAX_CONCURRENT,
    ACTION_QUEUE_SET_MAX_CONCURRENT_PER_KEY,
    TARGET_TYPE_QUEUE,
    record_admin_action,
)
from taskq.web.admin._bounded_read import PAGE_READ_DEADLINE_S, bounded_reads
from taskq.web.admin._constants import (
    parse_cursor_timestamp,
    parse_text_filter,
    reject_unknown_query_params,
)
from taskq.web.admin._factory import (
    get_admin_pool,
    get_base_path,
    get_csrf_token,
    get_principal,
    get_realtime_ctx,
    get_schema,
    get_settings,
    get_templates,
    require_actions_enabled,
    validate_csrf,
)

logger = structlog.get_logger("taskq.web.admin.queues")

_ALLOWED_STATUSES: frozenset[str] = frozenset(
    {"pending", "scheduled", "running", "failed", "crashed", "abandoned", "cancelled", "succeeded"}
)
_PAGE_SIZE: int = 100
_FETCH_SIZE: int = _PAGE_SIZE + 1

# The queue detail page renders one page of the queue's active partitions. The
# read is keyset-paginated over complete partitions (the insights layer's own
# bound and ceiling apply), so a busy tenant population pages rather than
# stretches the page.
_QUEUE_PARTITIONS_PAGE_SIZE: int = 20

# A read-only page with no filters bounds each roll-up's row count like
# the batches page: one row per queue, capped. The overview GROUP BY takes
# the same cap: high queue-label cardinality is unbounded otherwise.
_QUEUE_ROW_CAP: int = 200

# The shared live routing target on every admin queue projection. Terminal
# history stays keyed on the recorded ``jobs.queue`` placement label.
_ROUTED_QUEUE_SQL = effective_routing_queue_sql("j", "ac")

# The configured-queue census: one row per CONFIGURED queue, paused first.
# Read separately from the jobs-derived census below because the two
# populations differ both ways: a configured queue may hold no active jobs (it
# still has a pause state and a cap an operator must be able to see and
# change), and a queue with jobs may have no row at all (it runs on the
# defaults, unpaused and uncapped). The two are merged by name below.
#
# PAUSED FIRST, alphabetical within each half: this read is capped, and a
# plain name order let 200 idle unpaused configured rows push a paused queue
# (and its Resume control) off the page entirely - the one state on this
# page an operator must be able to clear. The merged list below applies its
# own active/paused-first ranking for the same reason.
_QUEUE_CONFIG_SQL = (
    'SELECT name, paused_at FROM "{schema}".queues ORDER BY (paused_at IS NULL), name LIMIT {cap}'
)

# The stored state of exactly the queues the merged list will render. The
# census above is bounded and contributes the population (and the pause state
# that ranks it); this read is what the page actually shows, keyed by the
# displayed names, so a queue that fell outside the census still renders its
# real pause state and caps instead of a default that disagrees with the table.
# retiring_at rides the projection so both the overview and the detail page
# can scope their retirement-status reads to the queues that are actually
# retiring (an open queue has no blocker verdict to fetch).
_QUEUE_STATE_SQL = (
    "SELECT name, paused_at, max_concurrent, max_concurrent_per_key, retiring_at "
    'FROM "{schema}".queues WHERE name = ANY($1::text[])'
)

# Occupancy of those queues' cap buckets. A cap IS a leased-slot bucket named
# by ``queue_concurrency_reservation_name``, so this read is keyed by those
# bucket names (equality on the reservation_slots primary key's leading
# column) rather than by parsing a prefix back out of ``bucket_name``. One
# grouped read for the whole page - a per-queue query would be N+1 against the
# same table. No LIMIT: the bucket-name bind is already bounded by the page's
# own cap, so the grouped result cannot exceed it.
#
# ``held_count`` is capacity in use; ``draining_count`` is the subset that a
# shrunken or cleared cap has marked non-reacquirable. They are reported
# separately because they mean opposite things to an operator: a held slot is
# work running under the cap, a draining slot is work running ABOVE the new
# cap that retires as it finishes. A free marked row (its holder released
# before the next reconcile deleted it) is not capacity and never counts here.
_QUEUE_CAP_SLOTS_SQL = (
    "SELECT bucket_name, "
    f"{queue_cap_slot_counts_sql(held_as='held_count', draining_as='draining_count')} "
    'FROM "{schema}".reservation_slots '
    "WHERE bucket_name = ANY($1::text[]) "
    "AND (job_id IS NOT NULL OR draining) "
    "GROUP BY bucket_name"
)

# Live pending/scheduled/running counts resolve the effective target (the
# queue whose workers serve the row); only the terminal failed arm keeps
# the placement label, so terminal history never joins current actor
# configuration.
_QUEUE_OVERVIEW_SQL = (
    "SELECT queue, "
    "count(*) FILTER (WHERE status = 'pending') AS pending_count, "
    "count(*) FILTER (WHERE status = 'scheduled') AS scheduled_count, "
    "count(*) FILTER (WHERE status = 'running') AS running_count, "
    "count(*) FILTER (WHERE status = 'failed') AS failed_count "
    "FROM ("
    "SELECT __ROUTED_QUEUE__ AS queue, j.status "
    'FROM "{schema}".jobs j '
    'LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor '
    "WHERE j.status IN ('pending', 'scheduled', 'running') "
    "UNION ALL "
    "SELECT j.queue, j.status FROM "
    '"{schema}".jobs j '
    "WHERE j.status IN ('failed')"
    ") routed "
    "GROUP BY queue ORDER BY queue "
    f"LIMIT {_QUEUE_ROW_CAP}"
).replace("__ROUTED_QUEUE__", _ROUTED_QUEUE_SQL)

# Live workers for the queues selected to render - the leader's queue-depth
# sampler read (worker/_leader_sweeps.py, _QUERY_QUEUE_LIVE_WORKERS_SQL_TEMPLATE),
# scoped by $2 so an independent global cut cannot hide a rendered queue's workers:
# statement_timestamp() (stable) so the liveness bound stays a btree
# condition on workers_last_seen_idx, and the admin UI's own liveness
# window, so this page, the orphan banner and the stranded-jobs detector
# all agree on which worker counts as alive.
_QUEUE_LIVE_WORKERS_SQL = (
    "SELECT q AS queue, count(*) AS worker_count "
    'FROM "{schema}".workers w, unnest(w.queues) AS q '
    "WHERE q = ANY($2::text[]) "
    "AND w.last_seen_at > statement_timestamp() - make_interval(secs => $1) "
    "GROUP BY q "
    "ORDER BY q "
    f"LIMIT {_QUEUE_ROW_CAP}"
)

# Stranded pending/scheduled rows per routing queue, grouped by the queue
# dispatch routes on instead of by actor. This read mirrors only the
# stranded-jobs detector's two dispatch-invisible routing legs (no
# actor_config row; unserved queue). It does not implement the dead-stamp leg
# (stamp_unresolved is not a routing condition) or the run-scoped
# workflow_root_missing detector, so its comment and UI text must not claim
# the whole detector. The routing discriminator (a durable override first, then
# the actor's stored assignment for an unpinned re-pended row, then the row's
# own label) and the mutual exclusion of the two strand shapes are the
# detector's own: a row whose actor has no actor_config row counts once in the
# no-config shape and is never tested against the live queue set. The
# pending/scheduled predicate can use jobs_dispatch_idx and
# jobs_scheduled_wake_idx (the partial indexes the dispatch CTE uses) when it
# is selective; the planner may still choose a sequential scan when
# overwhelmingly many rows match it. The live queue set is materialized once
# from workers_last_seen_idx and joined by routing queue, and actor_config is
# probed once per row. No terminal row enters the read.
_QUEUE_STRANDED_SQL = f"""\
WITH live_queues AS MATERIALIZED (
    SELECT DISTINCT served.queue
    FROM "{{schema}}".workers w
    CROSS JOIN LATERAL unnest(w.queues) AS served(queue)
    WHERE w.last_seen_at > statement_timestamp() - make_interval(secs => $1)
)
SELECT r.routing_queue AS queue, count(*) AS stranded_count
FROM (
    SELECT __ROUTED_QUEUE__ AS routing_queue,
           ac.actor IS NULL AS no_actor_config
    FROM "{{schema}}".jobs j
    LEFT JOIN "{{schema}}".actor_config ac ON ac.actor = j.actor
    WHERE j.status IN ('pending', 'scheduled')
      AND __ROUTED_QUEUE__ = ANY($2::text[])
) r
LEFT JOIN live_queues lq ON lq.queue = r.routing_queue
WHERE r.no_actor_config OR lq.queue IS NULL
GROUP BY r.routing_queue
ORDER BY stranded_count DESC, queue ASC
LIMIT {_QUEUE_ROW_CAP}""".replace("__ROUTED_QUEUE__", _ROUTED_QUEUE_SQL)

# Tied to _QUEUE_ROW_CAP: both the jobs overview census and this read are
# ordered by queue name, and every orphan queue with pending jobs is a subset
# of the jobs census, so keeping the banner cap equal to the table cap
# guarantees every rendered orphan row carries its Pending badge. The SQL's
# overfetch (cap + 1) proves more orphans exist and drives the banner notice.
_ORPHAN_QUEUES_LIMIT: int = _QUEUE_ROW_CAP

_ORPHAN_QUEUES_SQL = f"""\
WITH live_queues AS MATERIALIZED (
    SELECT DISTINCT served.queue
    FROM "{{schema}}".workers w
    CROSS JOIN LATERAL unnest(w.queues) AS served(queue)
    WHERE w.last_seen_at > statement_timestamp() - make_interval(secs => $1)
)
SELECT DISTINCT __ROUTED_QUEUE__ AS queue
FROM "{{schema}}".jobs j
LEFT JOIN "{{schema}}".actor_config ac ON ac.actor = j.actor
LEFT JOIN live_queues lq ON lq.queue = __ROUTED_QUEUE__
WHERE j.status IN ('pending', 'scheduled')
  AND lq.queue IS NULL
ORDER BY queue
LIMIT {_ORPHAN_QUEUES_LIMIT + 1}""".replace("__ROUTED_QUEUE__", _ROUTED_QUEUE_SQL)

_QUEUE_HAS_ALIVE_WORKER_SQL = (
    "SELECT EXISTS ("
    '    SELECT 1 FROM "{schema}".workers w '
    "    WHERE $1 = ANY(w.queues) "
    "    AND w.last_seen_at > statement_timestamp() - make_interval(secs => $2)"
    ")"
)

_QUEUE_DETAIL_COL_NAMES = (
    "id",
    "queue",
    "actor",
    "status",
    "scheduled_at",
    "attempt",
    "max_attempts",
    "retry_kind",
    "created_at",
)
_QUEUE_DETAIL_COLS = ", ".join(_QUEUE_DETAIL_COL_NAMES)
_QUEUE_DETAIL_JOB_COLS = ", ".join(f"j.{name}" for name in _QUEUE_DETAIL_COL_NAMES)
#: The statuses whose rows route through the provenance arms (the page's
#: live population). Running rides with them so a queue's running tab
#: lists the rows its workers serve, agreeing with the overview's running
#: count; every other status is terminal history and keeps the label arm.
_LIVE_ROUTE_STATUSES_SQL = "('pending', 'scheduled', 'running')"
_ROW_ROUTED_QUEUE_SQL = row_routed_queue_sql("j")
_ASSIGNMENT_ROUTED_UNPINNED_SQL = assignment_routed_unpinned_predicate_sql("j")

# Selective provenance arms keep the queue page's keyset seek targeted. A
# single CASE over a jobs/actor_config join filters only after reading every
# row of the requested status. Split the disjoint routing cases instead:
# override, producer, assigned, and assignment-without-config rows can each
# use their own queue or actor index. Terminal rows keep the placement-label
# read and never join current actor configuration.
_QUEUE_DETAIL_ROUTED_FROM = (
    "FROM ("
    f"SELECT {_QUEUE_DETAIL_JOB_COLS}, j.queue AS routing_queue "
    'FROM "{schema}".jobs j '
    "WHERE j.queue = $1 AND j.status = $2 "
    f"AND j.status NOT IN {_LIVE_ROUTE_STATUSES_SQL} "
    "UNION ALL "
    f"SELECT {_QUEUE_DETAIL_JOB_COLS}, {_ROW_ROUTED_QUEUE_SQL} AS routing_queue "
    'FROM "{schema}".jobs j '
    "WHERE j.queue_override = $1 AND j.status = $2 "
    f"AND j.status IN {_LIVE_ROUTE_STATUSES_SQL} "
    "UNION ALL "
    f"SELECT {_QUEUE_DETAIL_JOB_COLS}, {_ROW_ROUTED_QUEUE_SQL} AS routing_queue "
    'FROM "{schema}".jobs j '
    "WHERE j.queue = $1 AND j.status = $2 "
    "AND j.queue_override IS NULL AND NOT j.assignment_routed "
    f"AND j.status IN {_LIVE_ROUTE_STATUSES_SQL} "
    "UNION ALL "
    f"SELECT {_QUEUE_DETAIL_JOB_COLS}, {_ROUTED_QUEUE_SQL} AS routing_queue "
    'FROM "{schema}".actor_config ac '
    "CROSS JOIN LATERAL ("
    f"SELECT {_QUEUE_DETAIL_JOB_COLS}, j.queue_override, j.assignment_routed FROM "
    '"{schema}".jobs j '
    f"WHERE j.actor = ac.actor AND {_ASSIGNMENT_ROUTED_UNPINNED_SQL} "
    "AND j.status = $2 "
    f"AND j.status IN {_LIVE_ROUTE_STATUSES_SQL}"
    ") j "
    "WHERE ac.queue = $1 "
    "UNION ALL "
    f"SELECT {_QUEUE_DETAIL_JOB_COLS}, {_ROUTED_QUEUE_SQL} AS routing_queue "
    'FROM "{schema}".jobs j '
    'LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor '
    f"WHERE {_ASSIGNMENT_ROUTED_UNPINNED_SQL} AND ac.actor IS NULL "
    "AND j.queue = $1 AND j.status = $2 "
    f"AND j.status IN {_LIVE_ROUTE_STATUSES_SQL}"
    ") routed "
)

_QUEUE_DETAIL_SQL_FIRST = (
    f"SELECT {_QUEUE_DETAIL_COLS} "
    + _QUEUE_DETAIL_ROUTED_FROM
    + "ORDER BY scheduled_at, id LIMIT {limit}"
)

# The forward (next) fetch past a cursor.
_QUEUE_DETAIL_SQL_CURSOR = (
    f"SELECT {_QUEUE_DETAIL_COLS} "
    + _QUEUE_DETAIL_ROUTED_FROM
    + "WHERE (scheduled_at, id) > ($3, $4) "
    "ORDER BY scheduled_at, id LIMIT {limit}"
)

# The backward (prev) fetch: the reversed seam and ordering take the rows
# nearest the cursor from the other side; the wrapper re-sorts into the
# page's display (asc) order and the caller's truncation keeps the last
# page-worth (the overfetch row is the one nearest the cursor).
_QUEUE_DETAIL_SQL_CURSOR_BACKWARD = (
    "SELECT * FROM ("
    f"SELECT {_QUEUE_DETAIL_COLS} "
    + _QUEUE_DETAIL_ROUTED_FROM
    + "WHERE (scheduled_at, id) < ($3, $4) "
    "ORDER BY scheduled_at DESC, id DESC LIMIT {limit}"
    ") sub ORDER BY scheduled_at, id"
)


def _overview_rank(row: dict[str, Any]) -> tuple[int, int, str]:
    """Display-and-priority rank for one merged overview row: rows that are
    ACTIVE (any live job) or PAUSED first, then idle list-only rows; paused
    ahead of active inside the first tier; alphabetical within each tier.

    One key for both jobs - the display order and the ``_QUEUE_ROW_CAP`` cut -
    so the page can never show a differently-ordered subset than it kept.
    """
    active = any(
        int(row[key] or 0) > 0
        for key in ("pending_count", "scheduled_count", "running_count", "failed_count")
    )
    paused = row.get("paused_at") is not None
    return (0 if (active or paused) else 1, 0 if paused else 1, str(row["queue"]))


def _merge_queue_rows(
    job_rows: Sequence[asyncpg.Record],
    config_rows: Sequence[asyncpg.Record],
) -> tuple[list[dict[str, Any]], bool]:
    """The page's one queue list, merged, ranked and cut to ``_QUEUE_ROW_CAP``.

    Two populations: queues with active jobs, and configured queues that hold
    none (their pause state and cap are why an operator opened the page). The
    census's pause state rides each row because the RANK reads it; the caller
    replaces both stored fields with the exact read for the rows it keeps.

    Returns the rows that will render and whether a cap bit. The cut keeps the
    rows an operator came for: active job-bearing queues and paused queues rank
    ahead of idle unpaused configured rows, so 200 idle configured queues
    cannot bury a backlog or a Resume control. Residual bound, stated: the jobs
    census is itself ``ORDER BY queue LIMIT _QUEUE_ROW_CAP``, so this ranks two
    populations of at most the cap each - it does not promise that more than
    the cap simultaneously active queues fit on one page.
    """
    queues = [dict(r) for r in job_rows]
    paused_by_queue: dict[str, datetime | None] = {
        str(r["name"]): r["paused_at"] for r in config_rows
    }
    seen = {str(q["queue"]) for q in queues}
    for name in paused_by_queue:
        if name not in seen:
            queues.append(
                {
                    "queue": name,
                    "pending_count": 0,
                    "scheduled_count": 0,
                    "running_count": 0,
                    "failed_count": 0,
                }
            )
    for q in queues:
        q["paused_at"] = paused_by_queue.get(str(q["queue"]))
    truncated = (
        len(job_rows) == _QUEUE_ROW_CAP
        or len(config_rows) == _QUEUE_ROW_CAP
        or len(queues) > _QUEUE_ROW_CAP
    )
    return sorted(queues, key=_overview_rank)[:_QUEUE_ROW_CAP], truncated


def _parse_cap_form(form: Mapping[str, Any], *, field: str, label: str) -> int | None:
    """The cap the operator submitted in *field*, or ``None`` for clear.

    ``None`` is only ever the explicit ``action=clear`` button, never an empty
    field: raising a cap to unlimited is a capacity increase that can overwhelm
    whatever the cap was protecting, so it must be a deliberate click rather
    than the shape of a half-filled form.

    Deliberately stricter than :func:`int`: only a bounded ASCII digit string
    inside the practical leased-slot ceiling
    (:data:`~taskq.constants.MAX_QUEUE_MAX_CONCURRENT`) is a cap, so ``+8``,
    ``8.0``, ``1_0``, unicode digits and values too large to materialise as
    slot rows are 400s rather than silently coerced values or a driver
    error. The bound is checked before the conversion because CPython
    refuses to convert a very long digit string (``ValueError``, i.e. a
    500) rather than returning a number.

    *field* and *label* are the submitted field's name and the form's own name
    for it: the queue cap and the per-partition cap are the same shape of
    input with the same ceiling, and their error messages must name the field
    the operator actually filled in.
    """
    action = form.get("action")
    if action == "clear":
        return None
    if action != "set":
        raise HTTPException(
            status_code=400,
            detail=f"unsupported {label} action; submit action=set or action=clear",
        )
    raw = form.get(field)
    text = raw.strip() if isinstance(raw, str) else ""
    if text.isascii() and text.isdigit() and len(text) <= len(str(MAX_QUEUE_MAX_CONCURRENT)):
        cap = int(text)
        if 1 <= cap <= MAX_QUEUE_MAX_CONCURRENT:
            return cap
    shown = text if len(text) <= 32 else f"{text[:32]}..."
    raise HTTPException(
        status_code=400,
        detail=(
            f"{field} must be a whole number between 1 and {MAX_QUEUE_MAX_CONCURRENT} "
            f"(got {shown!r}); use the Unlimited button to remove the cap"
        ),
    )


def register(router: APIRouter) -> None:
    """Attach queue overview and queue detail routes to *router*."""

    @router.get("/queues", response_class=HTMLResponse)
    async def queue_overview(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        settings: TaskQSettings = Depends(get_settings),
        csrf_token: str = Depends(get_csrf_token),
    ) -> HTMLResponse:
        # The page declares no filters: any query param is undeclared, and
        # an undeclared param is refused, never silently dropped.
        reject_unknown_query_params(request, ())
        if request.headers.get("HX-Request") == "true" and realtime_ctx[0] == "polling-degraded":
            # A fragment cannot install the full page's meta refresh. Navigate
            # once so Redis degradation does not silently stop later refreshes.
            return HTMLResponse(
                content="",
                headers={"HX-Redirect": quote(f"{base_path}/queues", safe=":/%#?=@[]!$&'()*+,;")},
            )
        overview_sql = _QUEUE_OVERVIEW_SQL.format(schema=schema)
        orphan_sql = _ORPHAN_QUEUES_SQL.format(schema=schema)
        live_workers_sql = _QUEUE_LIVE_WORKERS_SQL.format(schema=schema)
        stranded_sql = _QUEUE_STRANDED_SQL.format(schema=schema)
        config_sql = _QUEUE_CONFIG_SQL.format(schema=schema, cap=_QUEUE_ROW_CAP)
        state_sql = _QUEUE_STATE_SQL.format(schema=schema)
        cap_slots_sql = _QUEUE_CAP_SLOTS_SQL.format(schema=schema)
        rows: list[asyncpg.Record] = []
        orphan_rows: list[asyncpg.Record] = []
        worker_rows: list[asyncpg.Record] = []
        stranded_rows: list[asyncpg.Record] = []
        config_rows: list[asyncpg.Record] = []
        state_rows: list[asyncpg.Record] = []
        cap_slot_rows: list[asyncpg.Record] = []
        retirement_by_queue: dict[str, QueueRetirementStatus] = {}
        # All reads run through the shared bounded-read contract: each
        # statement in its own READ ONLY transaction under a transaction-local
        # 2 s statement_timeout, the whole sequence under one aggregate 6 s
        # deadline, so a slow or wedged read answers 503 instead of pinning a
        # pooled connection. Seven statements always run; the grouped
        # retirement-status read joins them only when at least one rendered
        # queue is retiring (its own nested savepoint inside the bounded-read
        # wrapper).
        async with bounded_reads(
            pool,
            operation="queues-overview",
            deadline_s=PAGE_READ_DEADLINE_S,
            schema=schema,
        ) as reads:
            rows = await reads.fetch(overview_sql)
            config_rows = await reads.fetch(config_sql)
            # Merge, rank and cut BEFORE the remaining reads: the state and
            # occupancy reads below are keyed by exactly the queues that will
            # render, so the page cannot show a capped queue as unlimited (or
            # a paused one as running) just because a census capped out.
            queues, truncated = _merge_queue_rows(rows, config_rows)
            names = [str(q["queue"]) for q in queues]
            if names:
                state_rows = await reads.fetch(state_sql, names)
                cap_slot_rows = await reads.fetch(
                    cap_slots_sql,
                    [queue_concurrency_reservation_name(name) for name in names],
                )
                # The grouped retirement-status read runs only when at least
                # one rendered queue is actually retiring: an open queue has
                # no blocker verdict to fetch, and the grouped read's cost is
                # the one read this page can skip entirely on a healthy
                # fleet. Non-retiring queues take retiring_at straight from
                # the state rows and read as zero-blocker/not-capped.
                retiring_names = [
                    str(r["name"]) for r in state_rows if r["retiring_at"] is not None
                ]
                if retiring_names:
                    retirement_by_queue = await reads.read(
                        queue_retirement_statuses, retiring_names, schema=schema
                    )
            orphan_rows = await reads.fetch(orphan_sql, settings.admin_worker_liveness_seconds)
            worker_rows = await reads.fetch(
                live_workers_sql, settings.admin_worker_liveness_seconds, names
            )
            stranded_rows = await reads.fetch(
                stranded_sql, settings.admin_worker_liveness_seconds, names
            )
        state_by_queue: dict[str, asyncpg.Record] = {str(r["name"]): r for r in state_rows}
        cap_slots_by_bucket: dict[str, asyncpg.Record] = {
            str(r["bucket_name"]): r for r in cap_slot_rows
        }
        # The rows that render carry the stored state the tables actually hold.
        # A queue with no stored row runs on the defaults: unpaused, uncapped.
        for q in queues:
            name = str(q["queue"])
            state = state_by_queue.get(name)
            q["paused_at"] = state["paused_at"] if state is not None else None
            q["max_concurrent"] = state["max_concurrent"] if state is not None else None
            q["max_concurrent_per_key"] = (
                state["max_concurrent_per_key"] if state is not None else None
            )
            slots = cap_slots_by_bucket.get(queue_concurrency_reservation_name(name))
            q["held_count"] = int(slots["held_count"]) if slots is not None else 0
            q["draining_count"] = int(slots["draining_count"]) if slots is not None else 0
            retirement = retirement_by_queue.get(name)
            q["retiring_at"] = (
                retirement.retiring_at
                if retirement is not None
                else (state["retiring_at"] if state is not None else None)
            )
            q["retirement_blocking"] = retirement.blocking if retirement is not None else 0
            q["retirement_capped"] = retirement.capped if retirement is not None else False
        # The orphan banner names at most the read's display cap: row cap + 1
        # existed only to prove there were more. The cut is deterministic (the
        # read's own ORDER BY queue), and the banner says when it happened, so
        # a partial orphan list never renders as the whole picture.
        orphan_queues_truncated = len(orphan_rows) > _ORPHAN_QUEUES_LIMIT
        if orphan_queues_truncated:
            orphan_rows = orphan_rows[:_ORPHAN_QUEUES_LIMIT]
        orphan_queues: frozenset[str] = frozenset(str(r["queue"]) for r in orphan_rows)
        live_by_queue: dict[str, int] = {
            str(r["queue"]): int(r["worker_count"]) for r in worker_rows
        }
        stranded_by_queue: dict[str, int] = {
            str(r["queue"]): int(r["stranded_count"]) for r in stranded_rows
        }
        for q in queues:
            q["live_workers"] = live_by_queue.get(str(q["queue"]), 0)
            q["stranded_count"] = stranded_by_queue.get(str(q["queue"]), 0)
        realtime_mode, mode_label = realtime_ctx
        # The jobs page's partial-poll pattern, split by mode so both
        # refresh transports never fire at once (the double-fetch defect: both
        # transports firing re-fetched the page) and the polling contract
        # keeps its teeth
        # (test_web_admin_integration pins it): polling mode renders the
        # meta refresh - the page stays live without JS - and the htmx
        # poll is off; realtime mode suppresses the meta refresh and the
        # htmx poll is the page's only refresh. A poll tick renders the
        # table partial alone, never the whole document.
        context = {
            "queues": queues,
            "orphan_queues": orphan_queues,
            "orphan_queues_truncated": orphan_queues_truncated,
            "orphan_queue_cap": _ORPHAN_QUEUES_LIMIT,
            "truncated": truncated,
            "page_size": _QUEUE_ROW_CAP,
            "realtime_mode": realtime_mode,
            "mode_label": mode_label,
            "suppress_refresh": realtime_mode == "realtime",
            "csrf_token": csrf_token,
            "admin_actions_enabled": settings.admin_actions_enabled,
        }
        if request.headers.get("HX-Request") == "true":
            html = tmpl.get_template("_partials/queue_table.html").render(**context)
        else:
            html = tmpl.get_template("queues.html").render(**context)
        return HTMLResponse(content=html)

    async def _set_paused(
        queue: str,
        *,
        paused: bool,
        pool: BoundedPool,
        schema: str,
        base_path: str,
        principal: Any,
    ) -> RedirectResponse:
        """Apply a pause/resume and record it, in one transaction.

        One transaction for the same reason actor deregistration uses one: a
        queue must never change state with the record of who changed it
        missing, or the reverse. ``set_queue_paused`` is the operator seam
        the CLI uses too, so both surfaces write the same row shape and
        preserve a repeated pause's original instant.
        """
        # The queue name reaches the audit row's target_id (a text bind)
        # besides the mutation: the same NUL guard every other audited text
        # applies, so a %00 is a clean 400 rather than an opaque driver
        # error swallowed into a trail-less mutation.
        parse_text_filter(queue, "queue")
        # The button is a form POST, the page it came from may be stale, and
        # the endpoint is idempotent by construction: pausing an already
        # paused queue keeps its original instant, resuming a running queue
        # is a no-op write. No precondition to enforce, no 409 to raise.
        action = ACTION_QUEUE_PAUSE if paused else ACTION_QUEUE_RESUME
        async with pool.acquire() as conn, conn.transaction():
            try:
                await set_queue_paused(conn, queue, paused, schema=schema)
            except ValueError as exc:
                # A name the rest of TaskQ would reject: the operator typed
                # or linked something invalid, which is a client error.
                raise HTTPException(status_code=400, detail=str(exc)) from None
            await record_admin_action(
                conn,
                schema=schema,
                principal=principal,
                action=action,
                target_type=TARGET_TYPE_QUEUE,
                target_id=queue,
                # target_id is bounded for the audit index; keep the exact
                # name in the detail too so maximum-length queue names (and
                # names sharing that bounded prefix) remain distinguishable.
                detail={"paused": paused, "queue": queue},
            )
        logger.info(
            "admin-queue-paused" if paused else "admin-queue-resumed",
            kind="admin_queue_pause" if paused else "admin_queue_resume",
            queue=queue,
            paused=paused,
        )
        return RedirectResponse(url=f"{base_path}/queues", status_code=303)

    # Declared before the greedy GET /queues/{queue:path} so a POST is never
    # answered with that route's 405.
    @router.post("/queues/{queue:path}/pause")
    async def queue_pause(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        queue: str,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        return await _set_paused(
            queue,
            paused=True,
            pool=pool,
            schema=schema,
            base_path=base_path,
            principal=principal,
        )

    @router.post("/queues/{queue:path}/resume")
    async def queue_resume(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        queue: str,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        return await _set_paused(
            queue,
            paused=False,
            pool=pool,
            schema=schema,
            base_path=base_path,
            principal=principal,
        )

    @router.post("/queues/{queue:path}/max-concurrent")
    async def queue_set_max_concurrent(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        queue: str,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        """Set or clear a queue's fleet-wide leased-slot cap.

        The write and its audit row commit in ONE transaction: the cap IS its
        slot bucket in ``reservation_slots``, and ``set_queue_max_concurrent``
        reconciles the bucket inside the caller's transaction (its own block is
        a savepoint here), so an audit failure rolls back both the ``queues``
        row and the slot rows. A committed cap whose slots disagree with it, or
        a trail-less cap change, are the two states this shape makes
        unrepresentable.
        """
        # Everything is validated before a connection is checked out, so a
        # malformed submission never reaches the database at all. The queue
        # name reaches the audit row's target_id (a text bind) as well as the
        # mutation: the NUL guard every other audited text applies, and then
        # the canonical queue-name rule - a %00 or a name the rest of TaskQ
        # rejects is a clean 400, never an opaque mirror error.
        parse_text_filter(queue, "queue")
        try:
            _validate_queue_name(queue)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        max_concurrent = _parse_cap_form(
            await request.form(), field="max_concurrent", label="max-concurrent"
        )
        async with pool.acquire() as conn, conn.transaction():
            try:
                await set_queue_max_concurrent(conn, queue, max_concurrent, schema=schema)
            except ValueError as exc:
                # The seam's own cap guard (the same rule, authoritative for
                # every caller): a value this boundary somehow let through is
                # still a client error, and nothing has been written.
                raise HTTPException(status_code=400, detail=str(exc)) from None
            await record_admin_action(
                conn,
                schema=schema,
                principal=principal,
                action=ACTION_QUEUE_SET_MAX_CONCURRENT,
                target_type=TARGET_TYPE_QUEUE,
                target_id=queue,
                # target_id is bounded for the audit index; keep the exact
                # name and the new cap in the detail, so the trail answers
                # "what did this button set" without replaying a later one.
                detail={"max_concurrent": max_concurrent, "queue": queue},
            )
        logger.info(
            "admin-queue-max-concurrent-set",
            kind="admin_queue_set_max_concurrent",
            queue=queue,
            max_concurrent=max_concurrent,
        )
        # Back to the detail page the operator submitted from: it shows the
        # stored cap, held and draining counts, so the change is verifiable in
        # place rather than requiring a second navigation.
        return RedirectResponse(url=f"{base_path}/queues/{quote(queue, safe='')}", status_code=303)

    @router.post("/queues/{queue:path}/max-concurrent-per-key")
    async def queue_set_max_concurrent_per_key(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        queue: str,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        """Set or clear a queue's per-partition (per fairness key) budget.

        A budget only binds under round-robin dispatch, so the seam refuses one
        on an absent or strict-FIFO queue. That refusal is answered as a 400
        naming the fix (set the mode first) rather than surfaced as a 500 or
        silently swallowed: the operator asked for a capacity change that did
        not happen, and only the message can tell them which.

        The write holds no slot rows: partition buckets are materialised lazily
        by admission and reconciled against this stored value, so the change is
        one ``queues`` row update plus its audit row, committed together.
        """
        parse_text_filter(queue, "queue")
        try:
            _validate_queue_name(queue)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        max_concurrent_per_key = _parse_cap_form(
            await request.form(), field="max_concurrent_per_key", label="max-concurrent-per-key"
        )
        async with pool.acquire() as conn, conn.transaction():
            try:
                await set_queue_max_concurrent_per_key(
                    conn, queue, max_concurrent_per_key, schema=schema
                )
            except ValueError as exc:
                # The seam owns the round-robin rule (it decides it in the
                # write itself); the message names the fix, and nothing has
                # been written.
                raise HTTPException(status_code=400, detail=str(exc)) from None
            await record_admin_action(
                conn,
                schema=schema,
                principal=principal,
                action=ACTION_QUEUE_SET_MAX_CONCURRENT_PER_KEY,
                target_type=TARGET_TYPE_QUEUE,
                target_id=queue,
                detail={"max_concurrent_per_key": max_concurrent_per_key, "queue": queue},
            )
        logger.info(
            "admin-queue-max-concurrent-per-key-set",
            kind="admin_queue_set_max_concurrent_per_key",
            queue=queue,
            max_concurrent_per_key=max_concurrent_per_key,
        )
        return RedirectResponse(url=f"{base_path}/queues/{quote(queue, safe='')}", status_code=303)

    @router.get("/queues/{queue:path}", response_class=HTMLResponse)
    async def queue_detail(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        queue: str,
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        settings: TaskQSettings = Depends(get_settings),
        csrf_token: str = Depends(get_csrf_token),
        status: str = Query(default="pending"),
        cursor_at: str | None = Query(default=None),
        cursor_id: str | None = Query(default=None),
        cursor_dir: str = Query(default="next"),
        partitions_after: str | None = Query(default=None),
    ) -> HTMLResponse:
        # The undeclared-param refusal first (the /queues overview's own
        # contract): a param this signature does not name would be dropped
        # and the page served 200 as if the ask did not exist.
        reject_unknown_query_params(
            request, ("status", "cursor_at", "cursor_id", "cursor_dir", "partitions_after")
        )
        # The queue name from the path binds as a text parameter in every
        # query below - the same NUL guard the list filters apply, or a
        # %00 in the URL is an opaque driver 500. The retirement read applies
        # the canonical queue-name domain, so validate it at this HTTP boundary
        # rather than leaking its ValueError as a 500.
        parse_text_filter(queue, "queue")
        try:
            _validate_queue_name(queue)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if status not in _ALLOWED_STATUSES:
            raise HTTPException(status_code=400, detail=f"invalid status filter: {status!r}")

        detail_first_sql = _QUEUE_DETAIL_SQL_FIRST.format(schema=schema, limit=_FETCH_SIZE)
        detail_cursor_sql = (
            _QUEUE_DETAIL_SQL_CURSOR_BACKWARD if cursor_dir == "prev" else _QUEUE_DETAIL_SQL_CURSOR
        ).format(schema=schema, limit=_FETCH_SIZE)
        has_worker_sql = _QUEUE_HAS_ALIVE_WORKER_SQL.format(schema=schema)
        # The overview page's own state and occupancy reads, re-bound to this
        # one queue: the detail page's #queue-capacity section shows the same
        # stored cap, held and draining numbers the overview's Capacity column
        # does, with zero duplicated SQL and zero extra checkouts.
        state_sql = _QUEUE_STATE_SQL.format(schema=schema)
        cap_slots_sql = _QUEUE_CAP_SLOTS_SQL.format(schema=schema)

        if cursor_at == "":
            cursor_at = None
        if cursor_id == "":
            cursor_id = None
        if partitions_after == "":
            # The jobs cursor's own convention: an empty parameter is the
            # link's way of saying "first page", not a cursor the read would
            # otherwise refuse.
            partitions_after = None

        parsed_at: datetime | None = None
        parsed_id: uuid.UUID | None = None

        if cursor_at is not None or cursor_id is not None:
            if cursor_at is None or cursor_id is None:
                raise HTTPException(
                    status_code=400,
                    detail="both cursor_at and cursor_id must be provided together",
                )
            parsed_at = parse_cursor_timestamp(cursor_at, "cursor_at")
            try:
                parsed_id = uuid.UUID(cursor_id)
            except (ValueError, TypeError):
                raise HTTPException(
                    status_code=400,
                    detail=f"cursor_id is not a valid UUID: {cursor_id!r}",
                ) from None

        rows: list[asyncpg.Record] = []
        has_alive_worker: bool = False
        state: asyncpg.Record | None = None
        cap_slots: asyncpg.Record | None = None
        retirement_status: QueueRetirementStatus | None = None
        async with pool.acquire() as conn:
            has_alive_worker = (
                await conn.fetchval(has_worker_sql, queue, settings.admin_worker_liveness_seconds)
                or False
            )
            state = await conn.fetchrow(state_sql, [queue])
            cap_slots = await conn.fetchrow(
                cap_slots_sql, [queue_concurrency_reservation_name(queue)]
            )
            if state is not None and state["retiring_at"] is not None:
                # The blocker breakdown is a retiring queue's question: an
                # open queue has no verdict to fetch, so the read is skipped
                # entirely and the template renders its non-retiring copy.
                retirement_status = await queue_retirement_status(conn, queue, schema=schema)
            if parsed_at is not None and parsed_id is not None:
                rows = await conn.fetch(
                    detail_cursor_sql,
                    queue,
                    status,
                    parsed_at,
                    parsed_id,
                )
            else:
                rows = await conn.fetch(
                    detail_first_sql,
                    queue,
                    status,
                )
            try:
                partitions_page = await fetch_queue_partitions(
                    conn,
                    schema=schema,
                    queue=queue,
                    limit=_QUEUE_PARTITIONS_PAGE_SIZE,
                    after=partitions_after,
                )
            except ValueError as exc:
                # A partition cursor the page cannot have produced (a hand-edited
                # URL, a stale link from another queue) restarts nothing and
                # answers nothing: refusing it is the honest response, and the
                # read is the one place that owns the cursor's shape.
                raise HTTPException(status_code=400, detail=str(exc)) from None

        # Direction-aware truncation and flags (the jobs page's shape): a
        # forward fetch serves its first page-worth; a backward fetch (the
        # wrapper re-sorted it into display order) serves its last, the
        # rows nearest the cursor.
        backward = cursor_dir == "prev"
        overfetched = len(rows) > _PAGE_SIZE
        paged_in = parsed_at is not None and parsed_id is not None
        display_rows = list(rows[:_PAGE_SIZE] if not backward else rows[-_PAGE_SIZE:])
        if backward:
            has_prev = overfetched
            has_next = True
        else:
            has_next = overfetched
            has_prev = paged_in
        next_cursor_at: str | None = None
        next_cursor_id: str | None = None
        prev_cursor_at: str | None = None
        prev_cursor_id: str | None = None
        if display_rows:
            last = display_rows[-1]
            if last["scheduled_at"] is not None:
                next_cursor_at = last["scheduled_at"].isoformat()
                next_cursor_id = str(last["id"])
            first = display_rows[0]
            if first["scheduled_at"] is not None:
                prev_cursor_at = first["scheduled_at"].isoformat()
                prev_cursor_id = str(first["id"])

        jobs = [dict(r) for r in display_rows]
        for j in jobs:
            if isinstance(j.get("id"), uuid.UUID):
                j["id"] = str(j["id"])
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("queue_detail.html").render(
            queue_name=queue,
            status=status,
            jobs=jobs,
            has_next=has_next,
            has_prev=has_prev,
            next_cursor_at=next_cursor_at,
            next_cursor_id=next_cursor_id,
            prev_cursor_at=prev_cursor_at,
            prev_cursor_id=prev_cursor_id,
            cursor_dir="prev" if backward else "next",
            allowed_statuses=sorted(_ALLOWED_STATUSES),
            has_alive_worker=has_alive_worker,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
            paused_at=state["paused_at"] if state is not None else None,
            max_concurrent=state["max_concurrent"] if state is not None else None,
            max_concurrent_per_key=(state["max_concurrent_per_key"] if state is not None else None),
            held_count=int(cap_slots["held_count"]) if cap_slots is not None else 0,
            draining_count=int(cap_slots["draining_count"]) if cap_slots is not None else 0,
            retirement_status=retirement_status,
            partitions=partitions_page.partitions,
            partitions_next_after=partitions_page.next_after,
            partitions_paged=partitions_after is not None,
            # The digest prefix every operator surface shows (the page, the CLI,
            # the partition's log lines): one width, derived from the constant
            # that owns it rather than sliced by a literal in the template.
            partition_digest_chars=QUEUE_PARTITION_DIGEST_LOG_CHARS,
            csrf_token=csrf_token,
            admin_actions_enabled=settings.admin_actions_enabled,
            max_queue_cap=MAX_QUEUE_MAX_CONCURRENT,
            # This page owns the cap editor (a typed input): auto-refresh
            # would destroy focus and text mid-edit, the detail pages'
            # established contract (job_detail, dead_letters, workflows).
            suppress_refresh=True,
        )
        return HTMLResponse(content=html)
