"""The ``/insights`` page: the operational-insights SQL layer, rendered.

Every number on the page comes from :mod:`taskq.insights`' own
parameterized statements — this module writes no SQL of its own.  A
hand-copied shape would drift from the module's UNION/window/index
discipline the first time one side changed; the route's whole job is to
bind the page's declared parameters (the window from
:data:`~taskq.insights.INSIGHTS_WINDOWS`' closed set, the per-actor
wait-grouping toggle), hand the module the caller-owned connection, and
render what comes back — including the confounds the module documents:

* the wait distribution's ``clean`` and ``deferred`` segments render
  SEPARATED, with the deferred segment's honesty label (its wait
  measures only the final leg);
* a queue's triage verdicts come from :mod:`taskq.web.admin._verdicts`, the
  same pure helper ``/api/fleet`` reads, so the two views of one queue cannot
  disagree: a paused queue says so and nothing else, an uncapped-actor queue
  with a live worker and due work is NOT unservable (it is unbounded), and a genuinely
  unservable, over-capacity, or promotion-stalled queue renders the relevant
  badges while a healthy queue renders none;
* the overprovisioning verdict names the window it was computed over
  (a single-window TRUE is a hypothesis);
* a drain estimate for a queue whose window carried no traffic says so
  instead of rendering an eta (eta=0 would read as "already drained");
* the cron ledger renders the runaway trend as a badge, which by the
  module's two-window rule can only render when fires outran clearance
  in both the current and the prior window;
* a snapshot is published only after ALL six reads return: a read that fails
  (a legacy schema whose archive drifted) fails the cold request and caches
  nothing, never a half-rendered page that reads as a healthy fleet;
* the two fleet-sized tables (per-actor wait groups, actor backlog) are
  capped at the actors page's ``STATS_LIMIT`` with a visible note; the
  per-queue verdict sections stay uncapped, because a cap there could
  hide the very badge the page exists to show;
* the page resolves the deployment's realtime mode like every sibling
  page — the header badge and the refresh-transport decision tell the
  same story as the rest of the admin UI: real-time mode's transport is
  the page's own htmx poll of its body partial (the queues page's
  partial-poll pattern — the meta refresh would re-run the six
  archive-UNION aggregates every tick), polling mode keeps the meta
  refresh as the no-JS transport.

The six archive-union aggregates cost far more than the two-second poll that
re-renders them, so the reads are memoized: the page is one document per
``(pool, schema, window, per-actor toggle)`` served from
:class:`~taskq.web.admin._fleet_memo.FleetSnapshotMemo` for its five-second TTL,
with concurrent viewers sharing one in-flight read (see that module for the
sharing, rotation and teardown rules). The cached document is data, never HTML:
the realtime mode, the mode label and the full-page-versus-fragment choice are
resolved per request on top of it. Because a poll tick can now show a document
read up to five seconds ago, the body states the instant the snapshot was read
and the TTL it is served under, so the staleness on screen is always the
staleness the server admits to.

The reads themselves run through :func:`~taskq.web.admin._bounded_read.bounded_reads`,
the shared admin contract: one checkout, each statement in its own ``READ ONLY``
transaction under a transaction-local ``statement_timeout``, all six under one
aggregate deadline. A read that fails, times out, or exceeds the deadline aborts
the whole page and caches nothing, so a half-read insights page is never served
as if it were whole.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from jinja2 import Environment

from taskq._humantime import humanize_wait
from taskq.insights import (
    INSIGHTS_WINDOWS,
    fetch_actor_backlog,
    fetch_cron_ledger,
    fetch_drain_estimates,
    fetch_overprovisioning,
    fetch_queue_imbalance,
    fetch_wait_distribution,
)
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin._actor_stats import STATS_LIMIT
from taskq.web.admin._bounded_read import PAGE_READ_DEADLINE_S, bounded_reads
from taskq.web.admin._constants import (
    DEFAULT_INSIGHTS_WINDOW,
    reject_unknown_query_params,
    resolve_insights_window,
)
from taskq.web.admin._factory import (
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


def _parse_per_actor(raw: str) -> bool:
    """Parse the per-actor wait-grouping toggle; 400s on anything its
    closed value space does not name. A mistyped toggle silently rendering
    the OTHER grouping is the undeclared-filter bug in toggle form."""
    if raw in ("true", "1"):
        return True
    if raw in ("false", "0"):
        return False
    raise HTTPException(
        status_code=400,
        detail=f"invalid per_actor value: {raw!r}; allowed: true, false",
    )


def _wait_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The wait-distribution table rows: both segments, humanized."""
    return [
        {
            "queue": r["queue"],
            "actor": r.get("actor"),
            "segment": r["segment"],
            "count": int(r["count"]),
            "p50": humanize_wait(r["p50_wait_s"]),
            "p95": humanize_wait(r["p95_wait_s"]),
            "max": humanize_wait(r["max_wait_s"]),
        }
        for r in rows
    ]


def _imbalance_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The fleet-imbalance rows, with the shared verdict helper's reading.

    The verdicts are fed with the imbalance read's own columns: due depth, the
    live subscriber count, the routed/uncapped actor split, the actor-derived
    capacity, and the pause instant. Nothing is defaulted, so the badge can only
    say what the row says, and ``/api/fleet`` reading the same helper cannot
    tell a different story about the same queue.
    """
    documents: list[dict[str, Any]] = []
    for r in rows:
        depth = int(r["depth"])
        utilization = r["utilization"]
        documents.append(
            {
                "queue": r["queue"],
                "depth": depth,
                "scheduled_depth": int(r["scheduled_depth"]),
                "live_workers": int(r["live_workers"]),
                "effective_capacity": int(r["effective_capacity"] or 0),
                "utilization": f"{utilization:.0%}" if utilization is not None else None,
                "oldest_due": humanize_wait(r["oldest_due_age_s"]),
                "paused_at": r["paused_at"],
                "verdicts": queue_verdicts(
                    paused_at=r["paused_at"],
                    due_pending_count=depth,
                    due_scheduled_count=int(r["due_scheduled_count"]),
                    oldest_due_scheduled_age_s=r["oldest_due_scheduled_age_s"],
                    live_workers=int(r["live_workers"]),
                    routed_actor_count=int(r["routed_actor_count"]),
                    uncapped_actor_count=int(r["uncapped_actor_count"]),
                    actor_capacity=r["actor_capacity"],
                    utilization=utilization,
                ),
            }
        )
    return documents


def _backlog_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The per-(actor, queue) backlog rows."""
    return [
        {
            "actor": r["actor"],
            "queue": r["queue"],
            "backlog": int(r["backlog"]),
            "running": int(r["running"]),
            "max_concurrent": r["max_concurrent"],
            "saturation": (f"{r['saturation']:.0%}" if r["saturation"] is not None else None),
            "unservable": int(r["unservable_backlog"]),
        }
        for r in rows
    ]


def _overprovisioning_rows(rows: Sequence[Mapping[str, Any]], window: str) -> list[dict[str, Any]]:
    """The idle-fleet rows; the badge names the window it is a hypothesis about."""
    return [
        {
            "queue": r["queue"],
            "live_workers": int(r["live_workers"]),
            "depth": int(r["depth"]),
            "terminalisations": int(r["terminalisations"]),
            "flagged": bool(r["overprovisioned"]),
            "badge_label": f"Idle fleet · {window}",
        }
        for r in rows
    ]


def _drain_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The drain-estimate rows; no window traffic means no eta, never eta=0."""
    return [
        {
            "queue": r["queue"],
            "depth": int(r["depth"]),
            "terminalisations": int(r["terminalisations"]),
            "has_traffic": bool(r["has_traffic"]),
            "eta": humanize_wait(r["eta_seconds"]) if r["has_traffic"] else None,
            "scheduled_depth": int(r["scheduled_depth"]),
        }
        for r in rows
    ]


def _ledger_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The cron fan-out ledger rows, both windows and the outstanding backlog."""
    return [
        {
            "actor": r["actor"],
            "cron_expr": r["cron_expr"],
            "enabled": bool(r["enabled"]),
            "fires_window": int(r["fires_window"]),
            "cleared_window": int(r["cleared_window"]),
            "fires_prior": int(r["fires_prior"]),
            "cleared_prior": int(r["cleared_prior"]),
            "outstanding": int(r["outstanding"]),
            "runaway": bool(r["runaway_trending"]),
        }
        for r in rows
    ]


async def _read_insights_snapshot(
    pool: BoundedPool,
    *,
    schema: str,
    window: str,
    window_delta: timedelta,
    worker_liveness_seconds: int,
    per_actor: bool,
) -> dict[str, Any]:
    """Run the six bounded reads and shape them into the cached page document.

    One checkout, six short transactions: all six run under the shared bounded
    read contract (see the module docstring), so a single read that overruns
    aborts the whole snapshot instead of holding the connection open. The
    document carries the read instant, the two facts it answers for, and the
    six sections' page-ready rows; it is never mutated after this returns.
    """
    async with bounded_reads(
        pool,
        operation="insights-snapshot",
        deadline_s=PAGE_READ_DEADLINE_S,
        schema=schema,
        window=window,
        per_actor=per_actor,
    ) as reads:
        wait_rows = await reads.read(
            fetch_wait_distribution, schema=schema, window=window_delta, per_actor=per_actor
        )
        imbalance_rows = await reads.read(
            fetch_queue_imbalance,
            schema=schema,
            worker_liveness_seconds=worker_liveness_seconds,
        )
        backlog_rows = await reads.read(fetch_actor_backlog, schema=schema)
        overprovisioning_rows = await reads.read(
            fetch_overprovisioning,
            schema=schema,
            window=window_delta,
            worker_liveness_seconds=worker_liveness_seconds,
        )
        drain_rows = await reads.read(fetch_drain_estimates, schema=schema, window=window_delta)
        ledger_rows = await reads.read(fetch_cron_ledger, schema=schema, window=window_delta)

    # The render cap, the actors page's STATS_LIMIT discipline: the two
    # fleet-sized tables (per-actor wait groups, actor backlog) grow with the
    # actors, not with the pathology. Uncapped, a 500-actor fleet renders a
    # thousand rows into the operator's browser.  The cap is announced, never
    # silent; the per-queue verdict sections (imbalance, drain,
    # overprovisioning) stay uncapped on purpose, because a cap there could hide
    # the very badge the page exists to show.
    waits = _wait_rows(wait_rows)
    waits_truncated = len(waits) > STATS_LIMIT
    if waits_truncated:
        waits = waits[:STATS_LIMIT]
    backlog = _backlog_rows(backlog_rows)
    backlog_truncated = len(backlog) > STATS_LIMIT
    if backlog_truncated:
        backlog = backlog[:STATS_LIMIT]

    return {
        "window": window,
        "per_actor": per_actor,
        "read_at": datetime.now(UTC),
        "waits": waits,
        "waits_truncated": waits_truncated,
        "imbalance": _imbalance_rows(imbalance_rows),
        "backlog": backlog,
        "backlog_truncated": backlog_truncated,
        "overprovisioning": _overprovisioning_rows(overprovisioning_rows, window),
        "drains": _drain_rows(drain_rows),
        "ledger": _ledger_rows(ledger_rows),
    }


async def _snapshot(
    memo: FleetSnapshotMemo,
    pool: BoundedPool,
    *,
    schema: str,
    settings: TaskQSettings,
    window: str,
    window_delta: timedelta,
    per_actor: bool,
) -> dict[str, Any]:
    """The memoized document both the page and its poll tick render from.

    One call site for the memo's key and its loader, so the full page and the
    fragment cannot disagree about which facts a snapshot is keyed by.
    """
    document, _cache_age_s = await memo.snapshot(
        pool,
        surface="insights",
        schema=schema,
        window=window,
        worker_liveness_seconds=settings.admin_worker_liveness_seconds,
        per_actor=per_actor,
        load=partial(
            _read_insights_snapshot,
            schema=schema,
            window=window,
            window_delta=window_delta,
            worker_liveness_seconds=settings.admin_worker_liveness_seconds,
            per_actor=per_actor,
        ),
    )
    return document


def _read_at_label(read_at: datetime) -> str:
    """The snapshot's read instant as a distinct visible UTC timestamp."""
    return read_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def _page_context(
    document: Mapping[str, Any],
    *,
    cache_ttl_s: float,
    realtime_mode: str,
    mode_label: str,
) -> dict[str, Any]:
    """The template context: the cached document plus request-local facts.

    Everything table-shaped is the document's own rows, so a poll tick renders
    the same data the full page would; only the transport (realtime mode, its
    label, the meta-refresh suppression) and the snapshot's freshness
    disclosure are resolved per request.
    """
    return {
        "window": document["window"],
        "windows": list(INSIGHTS_WINDOWS),
        "per_actor": document["per_actor"],
        "read_at": document["read_at"],
        "read_at_label": _read_at_label(document["read_at"]),
        "cache_ttl_label": f"{cache_ttl_s:g}s",
        "waits": document["waits"],
        "waits_truncated": document["waits_truncated"],
        "backlog": document["backlog"],
        "backlog_truncated": document["backlog_truncated"],
        "render_limit": STATS_LIMIT,
        "imbalance": document["imbalance"],
        "overprovisioning": document["overprovisioning"],
        "drains": document["drains"],
        "ledger": document["ledger"],
        "realtime_mode": realtime_mode,
        "mode_label": mode_label,
        "suppress_refresh": realtime_mode == "realtime",
    }


def register(router: APIRouter) -> None:
    """Attach the insights page to *router*."""

    @router.get("/insights", response_class=HTMLResponse)
    async def insights_page(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        tmpl: Environment = Depends(get_templates),
        settings: TaskQSettings = Depends(get_settings),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        memo: FleetSnapshotMemo = Depends(get_fleet_snapshot_memo),
        window: str = Query(default=DEFAULT_INSIGHTS_WINDOW),
        per_actor: str = Query(default="false"),
    ) -> HTMLResponse:
        # The page declares exactly two params — the window and the
        # per-actor wait toggle. Anything else is refused, never dropped
        # (the same undeclared-param contract every admin page serves).
        reject_unknown_query_params(request, ("window", "per_actor"))
        window_delta = resolve_insights_window(window)
        per_actor_on = _parse_per_actor(per_actor)
        realtime_mode, mode_label = realtime_ctx
        htmx_request = request.headers.get("HX-Request") == "true"
        if htmx_request and realtime_mode == "polling-degraded":
            # A fragment cannot install the full page's meta refresh. Navigate
            # once so Redis degradation does not silently stop later refreshes.
            grouping = "&per_actor=true" if per_actor_on else ""
            return HTMLResponse(
                content="",
                headers={
                    "HX-Redirect": quote(
                        f"{base_path}/insights?window={window}{grouping}",
                        safe=":/%#?=@[]!$&'()*+,;",
                    )
                },
            )

        document = await _snapshot(
            memo,
            pool,
            schema=schema,
            settings=settings,
            window=window,
            window_delta=window_delta,
            per_actor=per_actor_on,
        )
        # A poll tick renders the body partial alone, never the whole document;
        # both templates render the same cached document, so the only difference
        # between them is the document around the body.
        template = "_partials/insights_body.html" if htmx_request else "insights.html"
        html = tmpl.get_template(template).render(
            **_page_context(
                document,
                cache_ttl_s=memo.ttl_seconds,
                realtime_mode=realtime_mode,
                mode_label=mode_label,
            )
        )
        return HTMLResponse(content=html)
