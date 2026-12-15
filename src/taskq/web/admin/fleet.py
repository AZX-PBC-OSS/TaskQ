"""The fleet console: ``GET /`` renders it, ``GET /api/fleet`` serialises it.

The console is the whole fleet as one bounded snapshot. The HTML page is the
operator's single screen: failure windows and trend, the claim-latency verdict,
the open dead-letter depth, and the bounded per-queue page with its triage
verdicts. The JSON route is the same document for a machine consumer. It writes
no SQL of its own; every number comes from :mod:`taskq.insights`, so a shape
change in that layer cannot drift from this one, and both routes read through
the same memo entry, so a page refresh and an API poll inside one five-second
window are one read.

Three disciplines hold the read inside the constitution's bounds:

* **One checkout, six short transactions.** The six reads run sequentially on a
  single :class:`~taskq.web._pool.BoundedPool` checkout, each inside its own
  ``READ ONLY`` transaction preceded by a transaction-local
  ``statement_timeout``. They are exact aggregates over windows and limits
  rather than row batches: there is no per-row work to commit between, so a
  read that overruns the 2 s bound aborts the whole snapshot instead of
  holding one long transaction open over the fleet.
* **A failure is never a snapshot.** Any read failing, timing out, or being
  cancelled propagates through the memo (which caches successes only) and out
  through the admin error boundary, so a half-read fleet is never served as if
  it were whole.
* **Missing metrics are ``null``, never omitted or zeroed.** A percentile with
  no samples, an age with no row, and a queue with no stored cap all render as
  explicit nulls (or exact zero counts where zero IS the answer), so a consumer
  can tell "no data" from "measured zero".

The snapshot is memoized per app (see :mod:`taskq.web.admin._fleet_memo`). The
``/api/`` prefix classifies the JSON route as machine-readable, so every refusal
on it is a JSON error envelope rather than an HTML page.

The page's ``?live=on|off`` toggle is deliberately outside the memo key: pausing
the page changes only which refresh transport the server renders, never what was
read. ``off`` suppresses both the htmx poll and the ``<meta http-equiv=refresh>``
from server-rendered markup alone, which is what makes WCAG 2.2.2 pause/resume
work with no JavaScript at all.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from fastapi import Depends, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from jinja2 import Environment

from taskq._humantime import humanize_wait
from taskq._json_response import orjson_response_class
from taskq.insights import (
    INSIGHTS_TREND_BUCKETS,
    INSIGHTS_WINDOWS,
    QUEUE_STATUS_COUNTS_LIMIT_CEILING,
    fetch_failure_summary,
    fetch_failure_trend,
    fetch_open_dead_letter_summary,
    fetch_queue_imbalance,
    fetch_queue_status_counts,
    fetch_wait_distribution,
)
from taskq.obs import get_logger
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin._constants import (
    DEFAULT_INSIGHTS_WINDOW,
    reject_unknown_query_params,
    resolve_insights_window,
)
from taskq.web.admin._factory import (
    AdminRouter,
    get_admin_pool,
    get_base_path,
    get_fleet_snapshot_memo,
    get_realtime_ctx,
    get_schema,
    get_settings,
    get_templates,
)
from taskq.web.admin._fleet_memo import FleetSnapshotMemo
from taskq.web.admin._verdicts import queue_verdicts

if TYPE_CHECKING:
    from asyncpg.pool import PoolConnectionProxy

logger = get_logger(__name__)

#: The queue page this snapshot carries: the insights layer's own ceiling, so
#: the fleet view can never ask for a page the read refuses to answer.
_QUEUE_PAGE_LIMIT: int = QUEUE_STATUS_COUNTS_LIMIT_CEILING

#: One statement's bound inside its own read-only transaction. Fleet aggregates
#: are exact and LIMIT/window-bounded, so the failure this catches is a plan
#: that went wrong (a missing index, a hypertable pruned to the wrong chunks),
#: not a backlog that needs draining in batches.
_STATEMENT_TIMEOUT: str = "2000ms"
_STATEMENT_TIMEOUT_SQL: str = "SELECT set_config('statement_timeout', $1, true)"

#: Aggregate deadline across all six sequential reads on one checked-out
#: connection, keeping six near-limit statements or a wedged socket from
#: pinning a pooled connection past one tight wall-clock budget.
_SNAPSHOT_TIMEOUT_S: float = 6.0

#: JSON bodies render through ``taskq._json`` (meteorjson), never stdlib json or
#: orjson: one serializer for every TaskQ module, byte-identical contract.
_FleetJSONResponse: type[JSONResponse] = orjson_response_class()


async def _read[T](
    conn: PoolConnectionProxy,
    fetch: Callable[..., Awaitable[T]],
    /,
    **kwargs: Any,
) -> T:
    """Run one fleet read in its own short read-only transaction."""
    async with conn.transaction(readonly=True):
        await conn.execute(_STATEMENT_TIMEOUT_SQL, _STATEMENT_TIMEOUT)
        return await fetch(conn, **kwargs)


def _latency(segment: Mapping[str, Any] | None) -> dict[str, Any]:
    """One wait segment as the JSON document carries it.

    A segment with no completed attempts in the window says so with an exact
    zero count and null percentiles: a percentile of nothing has no value, and
    a fabricated zero would read as "instant".
    """
    if segment is None:
        return {"count": 0, "p50_s": None, "p95_s": None, "max_s": None}
    return {
        "count": int(segment["count"]),
        "p50_s": segment["p50_wait_s"],
        "p95_s": segment["p95_wait_s"],
        "max_s": segment["max_wait_s"],
    }


def _queue_document(
    census: Mapping[str, Any],
    capacity: Mapping[str, Any] | None,
    waits: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """One queue's page row: configuration, census, capacity, latency, verdicts.

    The two reads own different facts and neither is recomputed here. The status
    census owns the configuration and the status/age counts; the imbalance read
    owns the actor-derived capacity and the live subscriber count. That read
    deliberately omits an idle queue routed only by uncapped actors, while the
    census includes its stored configuration. Absence therefore proves no live
    subscriber and no capped actor, but the routed/uncapped actor counts are
    unknown and must be null rather than fabricated zeroes.
    """
    live_workers = 0 if capacity is None else int(capacity["live_workers"])
    actor_capacity = None if capacity is None else capacity["actor_capacity"]
    effective_capacity = 0 if capacity is None else int(capacity["effective_capacity"])
    utilization = None if capacity is None else capacity["utilization"]
    routed_actor_count = None if capacity is None else int(capacity["routed_actor_count"])
    uncapped_actor_count = None if capacity is None else int(capacity["uncapped_actor_count"])
    due_pending_count = int(census["due_pending_count"])
    due_scheduled_count = int(census["due_scheduled_count"])
    paused_at = census["paused_at"]
    return {
        "queue": census["queue"],
        "mode": census["mode"],
        "paused_at": paused_at,
        "paused_age_s": census["paused_age_s"],
        "max_concurrent": census["max_concurrent"],
        "max_concurrent_per_key": census["max_concurrent_per_key"],
        "held_slots": int(census["held_slots"]),
        "draining_slots": int(census["draining_slots"]),
        "pending_count": int(census["pending_count"]),
        "due_pending_count": due_pending_count,
        "oldest_due_pending_age_s": census["oldest_due_pending_age_s"],
        "scheduled_count": int(census["scheduled_count"]),
        "due_scheduled_count": due_scheduled_count,
        "oldest_due_scheduled_age_s": census["oldest_due_scheduled_age_s"],
        "running_count": int(census["running_count"]),
        "live_workers": live_workers,
        "actor_capacity": actor_capacity,
        "effective_capacity": effective_capacity,
        "utilization": utilization,
        "routed_actor_count": routed_actor_count,
        "uncapped_actor_count": uncapped_actor_count,
        "clean_latency": _latency(waits.get("clean")),
        "deferred_latency": _latency(waits.get("deferred")),
        "verdicts": queue_verdicts(
            paused_at=paused_at,
            due_pending_count=due_pending_count,
            due_scheduled_count=due_scheduled_count,
            oldest_due_scheduled_age_s=census["oldest_due_scheduled_age_s"],
            live_workers=live_workers,
            # A missing row still proves no live worker, which settles the
            # unservable verdict if due work exists. The actor counts themselves
            # stay unknown in the document rather than claiming a zero reading.
            routed_actor_count=0 if routed_actor_count is None else routed_actor_count,
            uncapped_actor_count=(0 if uncapped_actor_count is None else uncapped_actor_count),
            actor_capacity=actor_capacity,
            utilization=utilization,
        ),
    }


def _claim_latency(queues: list[dict[str, Any]]) -> dict[str, Any]:
    """The fleet's claim-latency card from the page's own queue rows.

    The clean p95 is reported as the worst queue's value and names that queue: a
    percentile is not an average, so averaging p95s across queues would invent a
    number no queue has. The two sample counts are exact totals (counts add),
    and the deferred segment keeps its own card because it measures a different
    population.
    """
    worst_queue: str | None = None
    worst_p95: float | None = None
    clean_count = 0
    deferred_count = 0
    for queue in queues:
        clean = queue["clean_latency"]
        clean_count += clean["count"]
        deferred_count += queue["deferred_latency"]["count"]
        p95 = clean["p95_s"]
        if p95 is not None and (worst_p95 is None or p95 > worst_p95):
            worst_queue, worst_p95 = queue["queue"], p95
    return {
        "worst_clean_p95_queue": worst_queue,
        "worst_clean_p95_s": worst_p95,
        "clean_count": clean_count,
        "deferred_count": deferred_count,
    }


async def _read_fleet_snapshot(
    pool: BoundedPool,
    *,
    schema: str,
    window: str,
    window_delta: timedelta,
    worker_liveness_seconds: int,
    cache_ttl_s: float,
) -> dict[str, Any]:
    """Run the six bounded reads and shape them into the snapshot document.

    The document carries everything except ``cache_age_s``, which is derived
    from the memo entry at read time. ``as_of`` is the failure summary's own
    database-clock instant: one read already establishes the snapshot's clock,
    so no seventh clock probe is needed to date it.
    """
    async with pool.acquire() as conn:
        try:
            async with asyncio.timeout(_SNAPSHOT_TIMEOUT_S):
                summary = await _read(
                    conn, fetch_failure_summary, schema=schema, window=window_delta
                )
                trend = await _read(
                    conn,
                    fetch_failure_trend,
                    schema=schema,
                    window=window_delta,
                    bucket=INSIGHTS_TREND_BUCKETS[window],
                )
                census_rows = await _read(
                    conn, fetch_queue_status_counts, schema=schema, limit=_QUEUE_PAGE_LIMIT
                )
                imbalance_rows = await _read(
                    conn,
                    fetch_queue_imbalance,
                    schema=schema,
                    worker_liveness_seconds=worker_liveness_seconds,
                )
                wait_rows = await _read(
                    conn, fetch_wait_distribution, schema=schema, window=window_delta
                )
                dead_letters = await _read(conn, fetch_open_dead_letter_summary, schema=schema)
        except TimeoutError as exc:
            logger.warning(
                "fleet-snapshot-timeout",
                schema=schema,
                window=window,
                timeout_s=_SNAPSHOT_TIMEOUT_S,
            )
            raise TimeoutError(
                f"fleet snapshot timed out after {_SNAPSHOT_TIMEOUT_S:g}s "
                f"(schema={schema}, window={window})"
            ) from exc

    # Truncation is the caller's evidence, so the census is sliced here: the
    # read overfetches one row and leaves the decision with this page.
    queues_truncated = len(census_rows) > _QUEUE_PAGE_LIMIT
    if queues_truncated:
        census_rows = census_rows[:_QUEUE_PAGE_LIMIT]

    capacity_by_queue = {row["queue"]: row for row in imbalance_rows}
    waits_by_queue: dict[str, dict[str, Mapping[str, Any]]] = {}
    for row in wait_rows:
        waits_by_queue.setdefault(row["queue"], {})[row["segment"]] = row

    queues = [
        _queue_document(
            census,
            capacity_by_queue.get(census["queue"]),
            waits_by_queue.get(census["queue"], {}),
        )
        for census in census_rows
    ]

    return {
        "window": window,
        "as_of": summary["as_of"],
        "cache_ttl_s": cache_ttl_s,
        "failures": {
            "current": {
                "failed": int(summary["current_failed"]),
                "crashed": int(summary["current_crashed"]),
            },
            "prior": {
                "failed": int(summary["prior_failed"]),
                "crashed": int(summary["prior_crashed"]),
            },
            "trend": [
                {
                    "bucket_start": bucket["bucket_start"],
                    "failed": int(bucket["failed_count"]),
                    "crashed": int(bucket["crashed_count"]),
                }
                for bucket in trend
            ],
        },
        "claim_latency": _claim_latency(queues),
        "dead_letters": {
            "open_count": int(dead_letters["open_count"]),
            "depth_capped": bool(dead_letters["depth_capped"]),
            "oldest_open_at": dead_letters["oldest_open_at"],
            "oldest_open_age_s": dead_letters["oldest_open_age_s"],
        },
        "queues_truncated": queues_truncated,
        "queues": queues,
    }


def _json_body(document: Mapping[str, Any], cache_age_s: float) -> dict[str, Any]:
    """The JSON body: the cached document in contract order plus its age.

    Spelled out rather than splatted so the documented key set is one readable
    list and every key is always present, however sparse the fleet is.
    """
    return {
        "window": document["window"],
        "as_of": document["as_of"],
        "cache_age_s": cache_age_s,
        "cache_ttl_s": document["cache_ttl_s"],
        "failures": document["failures"],
        "claim_latency": document["claim_latency"],
        "dead_letters": document["dead_letters"],
        "queues_truncated": document["queues_truncated"],
        "queues": document["queues"],
    }


async def _snapshot(
    memo: FleetSnapshotMemo,
    pool: BoundedPool,
    *,
    schema: str,
    settings: TaskQSettings,
    window: str,
    window_delta: timedelta,
) -> tuple[dict[str, Any], float]:
    """The memoized document both fleet routes render from.

    One call site for the memo's key and its loader, so the page and the JSON
    surface cannot disagree about which facts a snapshot is keyed by.
    """
    return await memo.snapshot(
        pool,
        schema=schema,
        window=window,
        worker_liveness_seconds=settings.admin_worker_liveness_seconds,
        load=partial(
            _read_fleet_snapshot,
            schema=schema,
            window=window,
            window_delta=window_delta,
            worker_liveness_seconds=settings.admin_worker_liveness_seconds,
            cache_ttl_s=memo.ttl_seconds,
        ),
    )


def _parse_live(raw: str) -> str:
    """Parse the pause/resume toggle; 400s on anything outside its closed set.

    A mistyped toggle that silently fell back to ``on`` would keep polling a
    page the operator asked to freeze, so it is refused like every other
    undeclared value on the admin surfaces.
    """
    if raw in ("on", "off"):
        return raw
    raise HTTPException(
        status_code=400,
        detail=f"invalid live value: {raw!r}; allowed: on, off",
    )


#: The quantized height steps of one failure-trend bar. The stylesheet defines a
#: rule per step (``.fleet-trend-bar[data-level="n"]``); quantizing the height
#: here keeps the bar's size out of an inline ``style`` attribute, which a strict
#: host ``style-src 'self'`` blocks.
_TREND_LEVELS: int = 8


def _trend_level(total: int, peak: int) -> int:
    """One bar's height step for *total* failures against the trend's *peak*.

    A bucket with failures is always at least one step tall, so a quiet window
    inside a busy trend never renders indistinguishable from an empty one.
    """
    if total <= 0 or peak <= 0:
        return 0
    return max(1, round(_TREND_LEVELS * total / peak))


def _queue_view(queue: Mapping[str, Any]) -> dict[str, Any]:
    """One queue's page row, shaped for the table and its verdict badges."""
    utilization = queue["utilization"]
    return {
        "queue": queue["queue"],
        "mode": queue["mode"],
        "paused_at": queue["paused_at"],
        "max_concurrent": queue["max_concurrent"],
        "max_concurrent_per_key": queue["max_concurrent_per_key"],
        "pending": int(queue["pending_count"]),
        "due_pending": int(queue["due_pending_count"]),
        "scheduled": int(queue["scheduled_count"]),
        "due_scheduled": int(queue["due_scheduled_count"]),
        "running": int(queue["running_count"]),
        "live_workers": int(queue["live_workers"]),
        "effective_capacity": int(queue["effective_capacity"]),
        "utilization": f"{utilization:.0%}" if utilization is not None else None,
        "held_slots": int(queue["held_slots"]),
        "draining_slots": int(queue["draining_slots"]),
        "clean_p95": humanize_wait(queue["clean_latency"]["p95_s"]),
        "verdicts": queue["verdicts"],
    }


def _bucket_label(value: Any) -> str:
    """Format a bucket start as a distinct visible UTC timestamp."""
    if isinstance(value, datetime):
        return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
    return str(value)


def _console_context(
    document: Mapping[str, Any],
    *,
    live: str,
    realtime_mode: str,
    mode_label: str,
) -> dict[str, Any]:
    """The page context, derived from the same document the JSON route serves.

    Only presentation is added here (human durations, percent widths, bar
    levels); every count, age and verdict is the document's own value, so the
    page and the API cannot tell different stories about one snapshot.
    """
    trend = document["failures"]["trend"]
    peak = max((int(bucket["failed"]) + int(bucket["crashed"]) for bucket in trend), default=0)
    queues = [_queue_view(queue) for queue in document["queues"]]
    claim = document["claim_latency"]
    dead_letters = document["dead_letters"]
    return {
        "window": document["window"],
        "windows": list(INSIGHTS_WINDOWS),
        "live": live,
        "as_of": document["as_of"],
        "cache_ttl_s": document["cache_ttl_s"],
        "cache_ttl_label": f"{float(document['cache_ttl_s']):g}s",
        "realtime_mode": realtime_mode,
        "mode_label": mode_label,
        # Both transports are suppressed when the operator pauses (a no-JS
        # WCAG 2.2.2 pause) and the htmx poll is the realtime mode's only
        # transport, so the meta refresh is suppressed there too.
        "suppress_refresh": realtime_mode == "realtime" or live == "off",
        "failures": document["failures"],
        "trend": [
            {
                "bucket_start": bucket["bucket_start"],
                "bucket_label": _bucket_label(bucket["bucket_start"]),
                "failed": int(bucket["failed"]),
                "crashed": int(bucket["crashed"]),
                "level": _trend_level(int(bucket["failed"]) + int(bucket["crashed"]), peak),
            }
            for bucket in trend
        ],
        "claim_latency": {
            "worst_clean_p95_queue": claim["worst_clean_p95_queue"],
            "worst_clean_p95": humanize_wait(claim["worst_clean_p95_s"]),
            "clean_count": int(claim["clean_count"]),
            "deferred_count": int(claim["deferred_count"]),
        },
        "dead_letters": {
            "open_count": int(dead_letters["open_count"]),
            "depth_capped": bool(dead_letters["depth_capped"]),
            "oldest_open_at": dead_letters["oldest_open_at"],
            "oldest_open_age": humanize_wait(dead_letters["oldest_open_age_s"]),
        },
        "queues": queues,
        "queue_count": len(queues),
        "faulty_queue_count": sum(1 for queue in queues if queue["verdicts"]),
        "queues_truncated": document["queues_truncated"],
    }


def register(router: AdminRouter) -> None:
    """Attach the fleet console page and ``GET /api/fleet`` to *router*."""

    @router.get("/", response_class=HTMLResponse, name=router.index_route_name)
    async def fleet_console(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        settings: TaskQSettings = Depends(get_settings),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        base_path: str = Depends(get_base_path),
        memo: FleetSnapshotMemo = Depends(get_fleet_snapshot_memo),
        window: str = Query(default=DEFAULT_INSIGHTS_WINDOW),
        live: str = Query(default="on"),
    ) -> HTMLResponse:
        # The page declares exactly two params: the window and the pause
        # toggle. Anything else is refused rather than dropped, the same
        # undeclared-parameter contract every admin page serves.
        reject_unknown_query_params(request, ("window", "live"))
        window_delta = resolve_insights_window(window)
        live_mode = _parse_live(live)
        realtime_mode, mode_label = realtime_ctx
        htmx_request = request.headers.get("HX-Request") == "true"
        if htmx_request and live_mode == "on" and realtime_mode == "polling-degraded":
            # The active htmx transport cannot turn into a meta refresh inside
            # its own fragment. Navigate once so the full polling-mode page can
            # install that transport instead of swapping in a fragment that
            # silently stops refreshing when Redis degrades.
            return HTMLResponse(
                content="",
                headers={
                    "HX-Redirect": quote(
                        f"{base_path}/?window={window}&live={live_mode}",
                        safe=":/%#?=@[]!$&'()*+,;",
                    )
                },
            )
        document, _cache_age_s = await _snapshot(
            memo,
            pool,
            schema=schema,
            settings=settings,
            window=window,
            window_delta=window_delta,
        )
        html = tmpl.get_template(
            "_partials/fleet_body.html" if htmx_request else "fleet.html"
        ).render(
            **_console_context(
                document,
                live=live_mode,
                realtime_mode=realtime_mode,
                mode_label=mode_label,
            )
        )
        return HTMLResponse(content=html)

    @router.get("/api/fleet")
    async def fleet_api(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        settings: TaskQSettings = Depends(get_settings),
        memo: FleetSnapshotMemo = Depends(get_fleet_snapshot_memo),
        window: str = Query(default=DEFAULT_INSIGHTS_WINDOW),
    ) -> Response:
        # The endpoint declares exactly one parameter. Anything else is refused
        # rather than dropped, the same undeclared-parameter contract every
        # admin route serves.
        reject_unknown_query_params(request, ("window",))
        window_delta = resolve_insights_window(window)
        document, cache_age_s = await _snapshot(
            memo,
            pool,
            schema=schema,
            settings=settings,
            window=window,
            window_delta=window_delta,
        )
        return _FleetJSONResponse(content=_json_body(document, cache_age_s))
