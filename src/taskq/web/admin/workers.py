"""Workers overview, worker detail and leader detail admin pages."""

import uuid
from typing import Any, cast

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from jinja2 import Environment

from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin._constants import reject_unknown_query_params
from taskq.web.admin._factory import (
    get_admin_pool,
    get_realtime_ctx,
    get_schema,
    get_settings,
    get_templates,
)
from taskq.web.admin._jsonb import decode_jsonb

# The workers read is capped like every read-only page (the batches idiom):
# freshest first, so the cap keeps the live fleet and truncates the stale
# corpses a wedge can leave behind.
_WORKERS_PAGE_SIZE = 200

# The worker detail page's two bounded reads: the running rows the worker
# holds right now (one seek per worker over
# jobs_locked_by_worker_running_idx), and the freshest attempts it executed
# (an ordered walk of job_attempts_worker_started_idx, stopped by the LIMIT).
_WORKER_RUNNING_JOBS_LIMIT = 200
_WORKER_RECENT_ATTEMPTS_LIMIT = 50

# The liveness verdict and its age are computed by the database, the same
# single-arbiter shape as queues.py's worker-liveness predicates:
# last_seen_at is written by PG's clock, so only PG can measure its age
# without mixing the admin process's clock into the comparison. $1 is
# settings.admin_worker_liveness_seconds.
_WORKER_LIVENESS_COLS = (
    "(w.last_seen_at > statement_timestamp() - make_interval(secs => $1)) AS is_alive, "
    "extract(epoch from (statement_timestamp() - w.last_seen_at)) AS last_seen_age_s, "
)

# The worker's running population (the population taskq.worker.active_jobs
# counts per process), shared by the overview row and the detail page.
_WORKER_SELECT_HEAD = (
    "SELECT w.*, (ml.worker_id IS NOT NULL) AS is_leader, "
    f"{_WORKER_LIVENESS_COLS}"
    "COALESCE(running.running_jobs, 0) AS running_jobs "
    'FROM "{schema}".workers w '
    "LEFT JOIN LATERAL ("
    "  SELECT count(*)::int AS running_jobs "
    '  FROM "{schema}".jobs j '
    "  WHERE j.locked_by_worker = w.id AND j.status = 'running'"
    ") running ON true "
    'LEFT JOIN "{schema}".maintenance_leader ml ON ml.worker_id = w.id '
)

_WORKERS_SQL = f"{_WORKER_SELECT_HEAD}ORDER BY w.last_seen_at DESC LIMIT {_WORKERS_PAGE_SIZE}"

# A lease reference that outlived its workers row is exactly what an operator
# follows from a job or attempt: the honest answer is that the worker is gone,
# not a blank page.
_WORKER_GONE_DETAIL = "worker no longer registered — stale lease reference"

# $1 is the liveness window from the shared head's predicate; $2 is the
# worker id, so the head's parameter numbering stays fixed across both pages.
_WORKER_DETAIL_SQL = f"{_WORKER_SELECT_HEAD}WHERE w.id = $2"

# Display columns only: error_message and error_traceback are unbounded
# actor-derived text (TOAST-able), and no table on this page renders it.
_WORKER_RUNNING_JOBS_SQL = (
    "SELECT id, actor, queue, attempt, max_attempts, retry_kind, started_at, "
    "lock_expires_at, "
    # The same server-side lease verdict the jobs list renders: the lease is
    # written by the database clock, and a running row whose lease is past is
    # the zombie shape an operator inspects a worker to find. Rows with a
    # cancel in flight are carved out as the jobs list carves them: the
    # reclaim sweep deliberately waits out the cancel grace ladder.
    "CASE WHEN cancel_phase = 0 AND lock_expires_at < clock_timestamp() "
    "  THEN true ELSE false END AS lease_expired "
    'FROM "{schema}".jobs '
    "WHERE locked_by_worker = $1 AND status = 'running' "
    "ORDER BY started_at DESC "
    f"LIMIT {_WORKER_RUNNING_JOBS_LIMIT}"
)

_WORKER_RECENT_ATTEMPTS_SQL = (
    "SELECT job_id, attempt, started_at, finished_at, outcome, duration_ms, error_class "
    'FROM "{schema}".job_attempts '
    "WHERE worker_id = $1 "
    "ORDER BY started_at DESC "
    f"LIMIT {_WORKER_RECENT_ATTEMPTS_LIMIT}"
)

# The watchdog freshness verdict is computed by the server, the same
# single-arbiter shape as queues.py's worker-liveness predicates
# (last_seen_at is written by PG, so only PG can measure its age without
# mixing the admin process's clock into the comparison).
_LEADER_SQL = (
    "SELECT ml.*, w.hostname, w.pid, "
    "w.last_seen_at AS worker_last_seen, "
    # The holder's own lease is the truthful verdict when it wrote one: the
    # expiry it chose is the instant its peers act on, so anything derived
    # from this process's idea of a freshness window would disagree with the
    # fleet. A row without one was written by a pod that does not lease, and
    # only its ping can answer for it.
    "(CASE WHEN ml.expires_at IS NOT NULL THEN ml.expires_at >= clock_timestamp() "
    "ELSE ml.last_seen_at > clock_timestamp() - make_interval(secs => {live_secs}) END) "
    "AS watchdog_healthy "
    'FROM "{schema}".maintenance_leader ml '
    'JOIN "{schema}".workers w ON ml.worker_id = w.id'
)


def format_stall_hotspots(tally: object) -> str:
    """Render a worker's stall tally hottest-first, or ``''`` when empty.

    *tally* is the ``loop_stalls`` value of the workers row metadata:
    ``{actor: {kind: count}}`` as the watchdog's tally holder wrote it.
    Actors sort by total attributed stalls, descending (ties by name);
    each renders as ``actor xN (kinds)`` with the kind counts shown
    plain when there is one kind and ``kind count`` pairs hottest-first
    when there are several. Malformed shapes (metadata written by an
    older worker, or hand-edited) render as empty rather than raising:
    a broken tally must not take down the page that shows it.
    """
    if not isinstance(tally, dict):
        return ""
    tally_map = cast("dict[str, object]", tally)
    entries: list[tuple[int, str, dict[str, int]]] = []
    for actor_name, kinds in tally_map.items():
        if not isinstance(kinds, dict):
            continue
        kind_map = cast("dict[str, object]", kinds)
        kind_counts = {
            str(kind): int(count)
            for kind, count in kind_map.items()
            if isinstance(count, (int, float)) and not isinstance(count, bool)
        }
        if not kind_counts:
            continue
        total = sum(kind_counts.values())
        entries.append((total, str(actor_name), kind_counts))
    entries.sort(key=lambda e: (-e[0], e[1]))
    parts: list[str] = []
    for total, actor_name, kind_counts in entries:
        if len(kind_counts) == 1:
            kinds = next(iter(kind_counts))
        else:
            kinds = ", ".join(
                f"{kind} {count}"
                for kind, count in sorted(kind_counts.items(), key=lambda kv: (-kv[1], kv[0]))
            )
        parts.append(f"{actor_name} x{total} ({kinds})")
    return "; ".join(parts)


def _worker_display_fields(row: dict[str, Any]) -> dict[str, Any]:
    """Decode a workers row's metadata into the fields the pages render.

    The row's ``running_jobs`` (selected by the shared worker SQL) counts the
    worker's own running rows, the same population taskq.worker.active_jobs
    counts per process; ``max_concurrency`` is the registered capacity those
    rows are bounded by. Reserved-but-unclaimed capacity (rate-limit slots,
    in-flight dispatch probes) is deliberately in neither number. A row whose
    metadata is not an object (an older registration, or hand-edited jsonb)
    renders empty values rather than taking the page down.
    """
    metadata = decode_jsonb(row.get("metadata"))
    if isinstance(metadata, dict):
        metadata_map = cast("dict[str, object]", metadata)
        row["max_concurrency"] = metadata_map.get("max_concurrency")
        row["notify_enabled"] = bool(metadata_map.get("notify_enabled", False))
        row["stall_hotspots"] = format_stall_hotspots(metadata_map.get("loop_stalls"))
    else:
        row["max_concurrency"] = None
        row["notify_enabled"] = False
        row["stall_hotspots"] = ""
    return row


def register(router: APIRouter) -> None:
    """Attach workers overview, worker detail and leader detail routes."""

    @router.get("/workers", response_class=HTMLResponse)
    async def workers_overview(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        reject_unknown_query_params(request, ())
        workers_sql = _WORKERS_SQL.format(schema=schema)
        rows: list[asyncpg.Record] = []
        async with pool.acquire() as conn:
            rows = await conn.fetch(workers_sql, settings.admin_worker_liveness_seconds)
        workers = [_worker_display_fields(dict(r)) for r in rows]
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("workers.html").render(
            workers=workers,
            truncated=len(rows) == _WORKERS_PAGE_SIZE,
            page_size=_WORKERS_PAGE_SIZE,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)

    @router.get("/workers/{worker_id}", response_class=HTMLResponse)
    async def worker_detail(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        worker_id: uuid.UUID,
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        reject_unknown_query_params(request, ())
        detail_sql = _WORKER_DETAIL_SQL.format(schema=schema)
        running_sql = _WORKER_RUNNING_JOBS_SQL.format(schema=schema)
        attempts_sql = _WORKER_RECENT_ATTEMPTS_SQL.format(schema=schema)
        async with pool.acquire() as conn:
            row: asyncpg.Record | None = await conn.fetchrow(
                detail_sql, settings.admin_worker_liveness_seconds, worker_id
            )
            if row is None:
                raise HTTPException(status_code=404, detail=_WORKER_GONE_DETAIL)
            running_rows = await conn.fetch(running_sql, worker_id)
            attempt_rows = await conn.fetch(attempts_sql, worker_id)

        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("worker_detail.html").render(
            worker=_worker_display_fields(dict(row)),
            running_jobs=[dict(r) for r in running_rows],
            running_jobs_truncated=len(running_rows) == _WORKER_RUNNING_JOBS_LIMIT,
            running_jobs_limit=_WORKER_RUNNING_JOBS_LIMIT,
            recent_attempts=[dict(r) for r in attempt_rows],
            recent_attempts_limit=_WORKER_RECENT_ATTEMPTS_LIMIT,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)

    @router.get("/leader", response_class=HTMLResponse)
    async def leader_detail(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        leader_sql = _LEADER_SQL.format(
            schema=schema, live_secs=settings.admin_worker_liveness_seconds
        )
        row: asyncpg.Record | None = None
        async with pool.acquire() as conn:
            row = await conn.fetchrow(leader_sql)

        realtime_mode, mode_label = realtime_ctx

        if row is None:
            html = tmpl.get_template("leader.html").render(
                leader=None,
                watchdog_healthy=None,
                realtime_mode=realtime_mode,
                mode_label=mode_label,
            )
            return HTMLResponse(content=html)

        leader = dict(row)
        # watchdog_healthy comes from the SQL (server-side freshness
        # verdict); NULL when the leader has never pinged.
        watchdog_healthy = leader.get("watchdog_healthy")
        html = tmpl.get_template("leader.html").render(
            leader=leader,
            watchdog_healthy=watchdog_healthy,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)
