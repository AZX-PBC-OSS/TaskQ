"""``GET /api/fleet``: the whole fleet as one bounded JSON snapshot.

The route is the machine-readable half of the fleet console: one document
carrying the failure windows and trend, the claim-latency verdict, the open
dead-letter depth, and the bounded per-queue page with its triage verdicts. It
writes no SQL of its own; every number comes from :mod:`taskq.insights`, so a
shape change in that layer cannot drift from this one.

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
``/api/`` prefix classifies the route as machine-readable, so every refusal on
it is a JSON error envelope rather than an HTML page.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

from fastapi import Depends, Query, Request, Response
from starlette.responses import JSONResponse

from taskq._json_response import orjson_response_class
from taskq.insights import (
    INSIGHTS_TREND_BUCKETS,
    QUEUE_STATUS_COUNTS_LIMIT_CEILING,
    fetch_failure_summary,
    fetch_failure_trend,
    fetch_open_dead_letter_summary,
    fetch_queue_imbalance,
    fetch_queue_status_counts,
    fetch_wait_distribution,
)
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
    get_fleet_snapshot_memo,
    get_schema,
    get_settings,
)
from taskq.web.admin._fleet_memo import FLEET_SNAPSHOT_TTL_S, FleetSnapshotMemo
from taskq.web.admin._verdicts import queue_verdicts

if TYPE_CHECKING:
    from asyncpg.pool import PoolConnectionProxy

#: The queue page this snapshot carries: the insights layer's own ceiling, so
#: the fleet view can never ask for a page the read refuses to answer.
_QUEUE_PAGE_LIMIT: int = QUEUE_STATUS_COUNTS_LIMIT_CEILING

#: One statement's bound inside its own read-only transaction. Fleet aggregates
#: are exact and LIMIT/window-bounded, so the failure this catches is a plan
#: that went wrong (a missing index, a hypertable pruned to the wrong chunks),
#: not a backlog that needs draining in batches.
_STATEMENT_TIMEOUT: str = "2000ms"
_STATEMENT_TIMEOUT_SQL: str = "SELECT set_config('statement_timeout', $1, true)"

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
    owns the actor-derived capacity and the live subscriber count. A queue the
    census lists but the imbalance read does not is holding no work, routing no
    capped actor, and has no live subscriber, so its capacity facts are the
    honest absences (no worker, no routed actor, no cap) rather than a guess.
    """
    live_workers = 0 if capacity is None else int(capacity["live_workers"])
    actor_capacity = None if capacity is None else capacity["actor_capacity"]
    effective_capacity = 0 if capacity is None else int(capacity["effective_capacity"])
    utilization = None if capacity is None else capacity["utilization"]
    routed_actor_count = 0 if capacity is None else int(capacity["routed_actor_count"])
    uncapped_actor_count = 0 if capacity is None else int(capacity["uncapped_actor_count"])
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
        "oldest_pending_age_s": census["oldest_pending_age_s"],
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
            routed_actor_count=routed_actor_count,
            uncapped_actor_count=uncapped_actor_count,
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
) -> dict[str, Any]:
    """Run the six bounded reads and shape them into the snapshot document.

    The document carries everything except ``cache_age_s``, which is derived
    from the memo entry at read time. ``as_of`` is the failure summary's own
    database-clock instant: one read already establishes the snapshot's clock,
    so no seventh clock probe is needed to date it.
    """
    async with pool.acquire() as conn:
        summary = await _read(conn, fetch_failure_summary, schema=schema, window=window_delta)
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
        wait_rows = await _read(conn, fetch_wait_distribution, schema=schema, window=window_delta)
        dead_letters = await _read(conn, fetch_open_dead_letter_summary, schema=schema)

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
        "cache_ttl_s": FLEET_SNAPSHOT_TTL_S,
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


def _render(document: Mapping[str, Any], cache_age_s: float) -> dict[str, Any]:
    """The response body: the cached document in contract order plus its age.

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


def register(router: AdminRouter) -> None:
    """Attach ``GET /api/fleet`` to *router*."""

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
        document, cache_age_s = await memo.snapshot(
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
            ),
        )
        return _FleetJSONResponse(content=_render(document, cache_age_s))
