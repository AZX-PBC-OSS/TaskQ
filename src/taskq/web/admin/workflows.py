"""The workflow-run explorer's PAGES:
the runs list (the inventory question) and the run page (the graph, the
holds, the audit trail — all from the rows). The machine routes (the
node panel, the SSE stream, the typed actions) register from
``_wf_actions``; the split is the read/write concern boundary.

No-JS STORY (stated honestly): the estate's admin is JS-dependent
for live views — this page's no-JS surface is the SERVER-RENDERED
INITIAL SNAPSHOT (the state at page load, from the same grouped query
the boot JSON carries); no interactive no-JS mode is invented. The page
sets ``suppress_refresh=True`` — the meta refresh is the killer (it
destroys the live SVG and re-renders from snapshot); the SSE stream is
the live transport.

The boot JSON carries the run's Mermaid text FROM the ROWS
(``_wf_rows.rows_mermaid`` — the live graph is a row fact, not a
definition import); the vendored mermaid renders it once, ``bindSvg``
stamps ``data-node-key``, and every later update is a classList/text
patch on those nodes (the render-once, patch-forever contract).
"""

from __future__ import annotations

import contextlib
import uuid
from typing import Any, Final, cast

import asyncpg
import structlog
from asyncpg.exceptions import UndefinedTableError
from fastapi import Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from jinja2 import Environment

from taskq._io_redact import redact_text
from taskq._json import dumps_str as _json_dumps_str
from taskq._json import loads as _json_loads
from taskq._query import InvalidQueryError
from taskq._text import truncate_with_dropped_count
from taskq.web._pool import BoundedPool, pool_acquire_timeout
from taskq.web.admin._constants import reject_unknown_query_params
from taskq.web.admin._factory import (
    AdminRouter,
    get_admin_pool,
    get_base_path,
    get_csrf_token,
    get_realtime_ctx,
    get_schema,
    get_settings,
    get_templates,
    get_workflow_app,
)
from taskq.web.admin._wf_actions import (
    RERUN_NOT_APPLIED_BANNER,
    RERUN_PARTIAL_BANNER,
    RERUN_RACED_BANNER,
    RERUN_REFUSED_BANNER,
    register_actions,
)
from taskq.web.admin._wf_diff import register_diff_page
from taskq.web.admin._wf_fork import register_fork_action
from taskq.web.admin._wf_rows import (
    NOT_INSTALLED,
    RunView,
    fetch_run_view,
    iso_timestamp,
    rows_mermaid,
    run_state_json,
    status_class,
)

logger = structlog.get_logger("taskq.web.admin.workflows")

#: The runs list's cap (the batches page's read-only pagination idiom:
#: a read-only page with no filters pages badly; cap the render and say
#: when the cap bit).
_RUNS_PAGE_SIZE = 200
#: The workflow detail page's trace render cap and per-event data bound.
_TRACE_PAGE_SIZE = 200
_TRACE_DATA_DISPLAY_LIMIT = 2_000
#: The run page's child-forks list cap (the first page of the indexed lineage
#: query; the page names when more forks exist beyond the visible rows).
_CHILD_FORK_PAGE_SIZE = 50


def _trace_data_text(data: object) -> str | None:
    """The decision data's bounded display text (or None when absent)."""
    if data is None:
        return None
    rendered = _json_dumps_str(data)
    return truncate_with_dropped_count(rendered, _TRACE_DATA_DISPLAY_LIMIT)


def _park_predicate() -> str:
    """Return the shared ``P(j)`` park predicate from the workflows package.

    Imported lazily so admin page loads do not couple unconditionally to the
    workflows package. The renderer emits doubled braces for ``.format``
    templates; collapse them here since the returned string is substituted
    as a format value.
    """
    from taskq.workflows._sql_finalize import park_predicate as _pp

    _wf_emit_park_predicate = _pp

    return _wf_emit_park_predicate("j").replace("{{", "{").replace("}}", "}")


_RUNS_SQL = (
    "SELECT r.id, r.actor, r.status, r.created_at, r.finished_at, r.cancel_requested_at, "
    "r.metadata->>'workflow' AS workflow, "
    # a pathologically deferring run is visible from the inventory — the
    # sitting nodes' count (a node is sitting when it rests 'scheduled' on a
    # live deferral stamp: the stamp's own attempt discriminator, the run
    # page's label law, guarded in SQL so a hostile non-numeric stamp degrades
    # to NULL — never a cast death), the earliest next fire, and the deferral
    # depth (the max snooze count among the sitting rows). one bounded lateral
    # per root row (using the workflow-rows partial index). The discriminator
    # regex admits at most nine digits (int4 max is 2147483647, 10 digits,
    # and attempt ordinals fit in 5 digits) so an overflow-sized stamp
    # degrades to NULL instead of raising a cast error. Doubled braces escape
    # JSONB operators for ``.format``.
    "d.deferring, d.next_fire, d.parked, d.snooze_count "
    'FROM "{schema}".jobs r '
    "LEFT JOIN LATERAL ("
    # Exclude exact-park rows via the shared P(j) predicate so park time
    # renders separately under `parked`, keyed on the park marker rather than
    # `wf_emit_backpressure` (which a re-pended reserved source also carries).
    "    SELECT count(*) FILTER (WHERE NOT ({park_predicate})) AS deferring, "
    "           min(j.scheduled_at) FILTER (WHERE NOT ({park_predicate})) AS next_fire, "
    "           count(*) FILTER (WHERE ({park_predicate})) AS parked, "
    "           max(j.snooze_count) AS snooze_count "
    '    FROM "{schema}".jobs j '
    "    WHERE (j.metadata->>'flow_id')::uuid = r.id AND j.metadata ? 'flow_id' "
    "      AND j.step_key <> '__flow__' "
    "      AND j.status = 'scheduled' AND j.metadata ? 'wf_deferral' "
    "      AND CASE WHEN j.metadata->'wf_deferral'->>'attempt' ~ '^[0-9]{{1,9}}$' "
    "               THEN (j.metadata->'wf_deferral'->>'attempt')::int END = j.attempt"
    ") d ON true "
    "WHERE r.step_key = '__flow__' "
    "ORDER BY r.created_at DESC LIMIT $1"
)

_RUN_EVENTS_SQL = (
    "SELECT id, principal_subject, action, target_id, reason, detail, occurred_at "
    'FROM "{schema}".admin_audit '
    "WHERE (target_type = 'workflow_run' AND target_id = $1) "
    "OR (target_type = 'job' AND target_id LIKE $2) "
    "OR detail->>'run_id' = $1 "
    "ORDER BY id DESC LIMIT 50"
)


def _json_of(raw: object) -> object:
    """The jsonb column's decode for the template (asyncpg hands str for
    untyped jsonb params)."""
    if isinstance(raw, str):
        with contextlib.suppress(ValueError):
            return _json_loads(raw)
    return raw


def _field_of(payload: object, field_name: str) -> str | int | float | bool | None:
    """The hold's reason/tool/args — they ride inside the held row's
    payload jsonb until the deliver overwrites it (the deliver-no-drop
    shape; the panel reads the same rows the knock carries)."""
    doc = _json_of(payload)
    if not isinstance(doc, dict):
        return None
    value: object = cast(dict[str, object], doc).get(field_name)
    return value if isinstance(value, str | int | float | bool) else None


#: The refusal banner's closed vocabulary (the redirect the action
#: routes carry — the operator lands on the DEFINED refused-op state,
#: never a 400 wall: a refusal redirect that the
#: page's own reject_unknown_query_params 400s would teach operators
#: to retry blind). The KEYS live on the action routes
#: (``_wf_actions``) so a route and its copy cannot drift apart.
#: the not-applied refusal names only causes the CAS can actually hit — the
#: attempt ceiling is not one (the ordinal continues; no ceiling is consulted),
#: and the impossible cause is off the record. The root key's own line: the
#: run's root is not a node — its re-run is the run-rerun's concern.
REFUSAL_BANNERS: Final[dict[str, str]] = {
    "cancel-not-applied": (
        "Cancel not applied — the run was already terminal (or a cancel "
        "is in flight); nothing changed."
    ),
    RERUN_NOT_APPLIED_BANNER: (
        "Rerun not applied — nothing was resumable (the node is live, "
        "unknown, not terminal-failed, or the run's own root key — a run "
        "is not its own node; re-run its failed nodes, or start a new run)."
    ),
    RERUN_REFUSED_BANNER: (
        "Rerun refused — the run is cancelled; re-opening it is a second "
        "decision (create a new run, or un-cancel deliberately)."
    ),
    # the race's honest loser — the retry's writers raced, PG killed this one;
    # the winner's own voice is honest and the operator re-checks the settled
    # state. Never a 500 wall.
    RERUN_RACED_BANNER: (
        "Rerun refused — the run's writers raced and PG resolved the "
        "deadlock in another writer's favour; the retry may have landed "
        "OR the run was cancelled by the winner. Reload the page to see "
        "the settled state, then re-run this action if it is still needed."
    ),
}
_REFUSAL_PARAM: Final[str] = "error"
_TRACE_CURSOR_PARAM: Final[str] = "trace_cursor"

#: ``rerun-partial:<rows>:<keys>:<total>`` — the half-rerun's counts ride the
#: closed vocabulary's key.
_RERUN_PARTIAL_PREFIX: Final[str] = RERUN_PARTIAL_BANNER + ":"


def _rerun_partial_copy(value: str) -> str | None:
    """The partial rerun's banner text (the counts parsed back out of the
    redirect key); None when the shape is not the route's own (a hostile
    or malformed param falls through to the generic refusal line). The
    key's shape is ``rerun-partial:<rows>:<keys>:<total>`` — the copy
    speaks ROWS-WHERE-HONEST: when the row and
    key counts agree the plain "N of M" stands; when a map key's grant
    moved several rows the copy names the rows."""
    parts = value.split(":")
    if len(parts) != 4 or not all(p.isdigit() for p in parts[1:]):
        return None
    rows, keys, total = int(parts[1]), int(parts[2]), int(parts[3])
    if rows == keys:
        return (
            f"Rerun partially applied — {rows} of {total} re-opened before the "
            "refusal; the rest is still failed (rerun again to continue, or cancel "
            "the run). The audit trail carries the counts."
        )
    return (
        f"Rerun partially applied — {rows} node rows re-opened across {keys} of "
        f"{total} failed keys before the refusal; the rest is still failed (rerun "
        "again to continue, or cancel the run). The audit trail carries the counts."
    )


def _refusal_banner(request: Request) -> str | None:
    """The refused-op banner's text for the redirect's ``?error=``
    param (None when absent). The VALUE is closed-vocabulary: a known
    key renders its named refusal (the partial rerun's counts parsed
    back out of its key); an unknown value still renders the
    defined refusal line naming the key (autoescaped) — the redirect
    must never dead-end on a 400 wall."""
    value = request.query_params.get(_REFUSAL_PARAM)
    if value is None:
        return None
    if value.startswith(_RERUN_PARTIAL_PREFIX):
        partial = _rerun_partial_copy(value)
        if partial is not None:
            return partial
    known = REFUSAL_BANNERS.get(value)
    if known is not None:
        return known
    return f"The last action was refused ({value}); nothing changed."


def register(router: AdminRouter) -> None:
    """Attach the explorer's pages + the machine routes to *router*.

    A deployment that switched the workflow surface off registers none of it:
    the pages and the ``/api/runs/*`` action routes are absent rather than
    rendered against a ledger it does not use, so every workflow path answers
    ``404`` exactly like any other unmounted route.
    """
    if not router.workflows_enabled:
        return
    register_actions(router)
    register_fork_action(router)
    register_diff_page(router)

    @router.get("/workflows", response_class=HTMLResponse)
    async def workflows_page(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
    ) -> HTMLResponse:
        # The page declares no filters: any query param is undeclared, and
        # an undeclared param is refused, never silently dropped.
        reject_unknown_query_params(request, ())
        installed = True
        rows: list[asyncpg.Record] = []
        async with pool.acquire() as conn:
            try:
                rows = await conn.fetch(
                    _RUNS_SQL.format(schema=schema, park_predicate=_park_predicate()),
                    _RUNS_PAGE_SIZE,
                )
            except UndefinedTableError:
                logger.debug("workflow-tables-missing")
                installed = False
        runs = [
            {
                "id": str(r["id"]),
                "workflow": r["workflow"] or r["actor"],
                "root_status": r["status"],
                "created_at": iso_timestamp(r["created_at"]),
                # the badge's inputs — a run with no sitting deferral reads
                # all-None/0 (the defined absent face). A parked-only run's
                # next_fire is None (a park has no timer): the badge names
                # the parked marker instead of rendering a NULL fire time.
                "deferring": int(r["deferring"] or 0),
                "next_fire": iso_timestamp(r["next_fire"]),
                "parked": int(r["parked"] or 0),
                "snooze_count": int(r["snooze_count"] or 0),
            }
            for r in rows
        ]
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("workflows.html").render(
            runs=runs,
            installed=installed,
            notice_text=NOT_INSTALLED,
            truncated=installed and len(rows) == _RUNS_PAGE_SIZE,
            page_size=_RUNS_PAGE_SIZE,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)

    @router.get("/workflows/{run_id}", response_class=HTMLResponse)
    async def workflow_detail(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        csrf_token: str = Depends(get_csrf_token),
        settings: Any = Depends(get_settings),
        base_path: str = Depends(get_base_path),
        wf_app: Any = Depends(get_workflow_app),
    ) -> HTMLResponse:
        # The refusal banner and trace pagination params are declared so
        # unknown params still fail closed with 400.
        reject_unknown_query_params(request, (_REFUSAL_PARAM, _TRACE_CURSOR_PARAM))
        trace_cursor = request.query_params.get(_TRACE_CURSOR_PARAM) or None
        installed = True
        view: RunView | None = None
        events: list[asyncpg.Record] = []
        async with pool.acquire() as conn:
            try:
                view = await fetch_run_view(conn, schema, run_id)
                if view is not None:
                    events = await conn.fetch(
                        _RUN_EVENTS_SQL.format(schema=schema), str(run_id), f"{run_id}:%"
                    )
            except UndefinedTableError:
                installed = False
        if view is None:
            if not installed:
                html = tmpl.get_template("workflow_detail.html").render(
                    run=None,
                    installed=False,
                    notice_text=NOT_INSTALLED,
                    derived="",
                    nodes=[],
                    holds=[],
                    events=[],
                    trace_events=[],
                    trace_truncated=False,
                    trace_next_cursor=None,
                    trace_has_prev=False,
                    trace_decisions_possibly_pruned=False,
                    boot=None,
                    csrf_token=csrf_token,
                    actions_enabled=False,
                    realtime_mode=realtime_ctx[0],
                    mode_label=realtime_ctx[1],
                )
                return HTMLResponse(content=html)
                # the fetch's early return (no root row) never touched the workflow
            # tables — an uninstalled schema reads as an unknown id and 404s.
            # One bounded probe decides.
            async with pool.acquire() as conn:
                try:
                    await conn.fetchval(f'SELECT 1 FROM "{schema}".wf_signals LIMIT 1')
                except UndefinedTableError:
                    html = tmpl.get_template("workflow_detail.html").render(
                        run=None,
                        installed=False,
                        notice_text=NOT_INSTALLED,
                        derived="",
                        nodes=[],
                        holds=[],
                        events=[],
                        trace_events=[],
                        trace_truncated=False,
                        trace_next_cursor=None,
                        trace_has_prev=False,
                        trace_decisions_possibly_pruned=False,
                        boot=None,
                        csrf_token=csrf_token,
                        actions_enabled=False,
                        realtime_mode=realtime_ctx[0],
                        mode_label=realtime_ctx[1],
                    )
                    return HTMLResponse(content=html)
            raise HTTPException(status_code=404, detail="Workflow run not found")

        from taskq.workflows import RunReviewer

        reviewer = RunReviewer(
            pool,
            schema,
            workflow_app=wf_app,
            acquire_timeout=pool_acquire_timeout(pool),
        )
        try:
            trace_page = await reviewer.get_trace(
                run_id, cursor=trace_cursor, limit=_TRACE_PAGE_SIZE
            )
        except InvalidQueryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        forks_page = await reviewer.list_forks(run_id, limit=_CHILD_FORK_PAGE_SIZE)
        child_forks = [
            {
                "run_id": str(link.run_id),
                "workflow": link.workflow,
                "status": link.status,
                "created_at": link.created_at.isoformat(),
                "finished_at": link.finished_at.isoformat() if link.finished_at else None,
                "overridden_steps": list(link.overridden_steps),
                "from_steps": list(link.from_steps),
                "input_replaced": link.input_replaced,
                "reason": None if link.reason is None else redact_text(link.reason),
            }
            for link in forks_page.items
        ]
        trace_events = [
            {
                "occurred_at": event.occurred_at.isoformat(),
                "kind": event.kind,
                "name": event.name,
                "step_key": event.step_key,
                "map_index": event.map_index,
                "iteration": event.decision.iteration if event.decision is not None else None,
                "status": event.status,
                "origin": event.origin,
                "outcome": event.outcome,
                "reason": event.reason,
                "alternatives": (
                    list(event.decision.alternatives) if event.decision is not None else []
                ),
                "correlation_key": (
                    event.decision.correlation_key if event.decision is not None else None
                ),
                "data_text": _trace_data_text(event.data),
            }
            for event in trace_page.items
        ]

        nodes = [
            {
                "key": n.key,
                "job_id": n.job_id,
                "status": n.status,
                "status_class": status_class(n.status),
                "hold": n.hold is not None,
                "join_wait": n.view().is_join_wait,
                "map_done": n.map_done,
                "map_children": n.map_children,
                "error_class": n.error_class,
                # the label is the row's truth (the stamp's own discriminator),
                # rendered beside the status chip.
                "deferral_label": n.deferral_label,
                # the same row's-truth pattern, rendered beside the deferral
                # line.
                "deadline_label": n.deadline_label,
                "blocking_reason": n.blocking_reason,
                "wf_route": n.wf_route,
                "wf_skip": n.wf_skip,
                "wf_exit": n.wf_exit,
                "wf_loop_outcome": n.wf_loop_outcome,
            }
            # the map children render through their source's hexagon — the
            # page's node projection is the collapsed one, the derivation reads
            # every row.
            for n in view.nodes
            if not n.map_child
        ]
        holds = [
            {
                "hold_id": h["id"],
                "signal": h["signal_name"],
                "node": h["node_key"],
                "epoch": h["hold_epoch"],
                "status": h["status"],
                "payload": _json_of(h["payload"]),
                "payload_schema": _json_of(h["payload_schema"]),
                "reason": _field_of(h["payload"], "reason"),
                "tool": _field_of(h["payload"], "tool"),
                "args": _field_of(h["payload"], "args"),
                "created_at": h["created_at"],
                # the view's holds are already normalized (_normalize_hold's
                # contract — the clocks as ISO text, JSON-safe), so re-deriving
                # them with iso_timestamp() here read a string, answered None,
                # and the page's deadline line rendered the none-face for every
                # hold — the with-deadline face was dead code (the deadline-face
                # pin's defect).
                "expires_at": h["expires_at"],
                "resolved_at": h["resolved_at"],
                # the normalized row's own timer mark (the reserved prefix's
                # derivation) rides the projection — the template branches on
                # the row's truth: a timer renders as a timer, no resolve
                # affordance.
                "is_timer": h.get("is_timer", False),
                "timer_key": h.get("timer_key"),
                "timer_fired_by": h.get("timer_fired_by"),
            }
            for h in view.holds
        ]
        boot = {
            "runId": view.run_id,
            # every URL the JS builds rides the mounted prefix — the stream URL
            # is server-built absolute-with-base-path, and the basePath rides
            # the boot for the JS's own fetches (the node panel's drill-down,
            # the Resolve door).
            "basePath": base_path,
            "mermaid": rows_mermaid(view),
            "state": run_state_json(view, seq=0),
            "streamUrl": f"{base_path}/api/runs/{view.run_id}/stream",
        }
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("workflow_detail.html").render(
            run=view,
            installed=True,
            derived=view.derive(),
            nodes=nodes,
            holds=holds,
            # the cancel route's redirect lands here, on the named refusal —
            # never on a 400 wall.
            refusal_banner=_refusal_banner(request),
            child_forks=child_forks,
            child_forks_truncated=forks_page.next_cursor is not None,
            events=[
                dict(e)
                | {
                    "occurred_at": iso_timestamp(e["occurred_at"]),
                    # The refusal's fact is the row's own content: the
                    # detail's jsonb (asyncpg hands it as str without a
                    # codec) parses here so the template can render what
                    # was refused, not just that a row exists.
                    "reason": (redact_text(e["reason"]) if isinstance(e["reason"], str) else None),
                    "detail": (
                        _json_loads(e["detail"]) if isinstance(e["detail"], str) else e["detail"]
                    ),
                }
                for e in events
            ],
            trace_events=trace_events,
            trace_truncated=trace_page.next_cursor is not None,
            trace_next_cursor=trace_page.next_cursor,
            trace_has_prev=trace_cursor is not None,
            trace_decisions_possibly_pruned=trace_page.decisions_possibly_pruned,
            boot=boot,
            csrf_token=csrf_token,
            actions_enabled=settings.admin_actions_enabled,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
            # the page's live transport is SSE — the full-document reload would
            # destroy the live SVG and re-render from snapshot.
            suppress_refresh=True,
        )
        return HTMLResponse(content=html)
