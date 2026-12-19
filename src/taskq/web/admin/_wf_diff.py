"""The workflow run diff page.

The page is a thin server-rendered view over
:meth:`~taskq.workflows.RunReviewer.diff_runs` and
:meth:`~taskq.workflows.RunReviewer.diff_step`. The default render reads zero
payload or result columns; selecting a step with ``?step=...`` resolves that
step's redacted, walk-budgeted views and bounded structural path diff on
demand. The workflow package stays lazily imported inside the handler so the
admin module import graph never pulls in the workflow engine.
"""

from __future__ import annotations

import uuid
from collections import Counter
from typing import Any, Final
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from jinja2 import Environment

from taskq._json import dumps_str as _json_dumps_str
from taskq._text import truncate_with_dropped_count
from taskq.web._pool import BoundedPool, pool_acquire_timeout
from taskq.web.admin._constants import reject_unknown_query_params
from taskq.web.admin._factory import (
    get_admin_pool,
    get_base_path,
    get_realtime_ctx,
    get_schema,
    get_templates,
    get_workflow_app,
)

_DIFF_VALUE_DISPLAY_LIMIT: Final[int] = 4_000
_DIFF_STEP_PAGE_SIZE: Final[int] = 200
#: Aggregate upstream-hydration budget for one inspected step (matches the
#: standalone HTTP step-diff route and the node panel's bound).
_DIFF_UPSTREAM_TOTAL_BYTES: Final[int] = 2 * 1024 * 1024
_STRUCTURAL_STATUS_ORDER: Final[tuple[str, ...]] = (
    "added",
    "removed",
    "unchanged_seeded",
    "overridden",
    "status_changed",
    "error_changed",
    "route_changed",
    "code_changed",
    "metadata_changed",
    "unchanged",
)
_VALUE_STATUS_ORDER: Final[tuple[str, ...]] = (
    "seeded_identical",
    "equal",
    "different",
    "unknown",
    "unavailable",
    "too_large",
)


def _bounded_json_text(value: object) -> str:
    return truncate_with_dropped_count(_json_dumps_str(value), _DIFF_VALUE_DISPLAY_LIMIT)


def _bounded_view_text(view: Any) -> str | None:
    if view is None:
        return None
    text = _bounded_json_text(view.value)
    if view.note:
        text = f"{text}\n{view.note}"
    return text


def _bounded_error_text(text: str | None) -> str | None:
    if text is None:
        return None
    return truncate_with_dropped_count(text, _DIFF_VALUE_DISPLAY_LIMIT)


def _step_side_context(view: Any) -> dict[str, Any]:
    if view is None:
        return {"present": False}
    return {
        "present": True,
        "job_id": str(view.job_id),
        "status": view.status,
        # The same display bound as the value fields: a hostile or foreign
        # row's multi-megabyte error text never renders whole on this page.
        "error_class": _bounded_error_text(view.error_class),
        "error_message": _bounded_error_text(view.error_message),
        "blocking_reason": view.blocking_reason,
        "input_text": _bounded_view_text(view.input),
        "result_text": _bounded_view_text(view.result),
        "capture_text": _bounded_view_text(view.capture),
        "capture_attempt": view.capture_attempt,
        "capture_status": view.capture_status,
        "capture_suppressed": bool(view.capture_suppressed),
        "capture_pruned": bool(view.capture_pruned),
    }


def _selected_step_context(view: Any) -> dict[str, Any]:
    # Lazy import: the admin package must not pull taskq.workflows in at
    # module import time.
    from taskq.workflows import has_truncated_value

    target = view.target
    ops: list[dict[str, str]] = []
    for op in view.ops:
        a_text = "absent" if op.kind == "added" else _bounded_json_text(op.a_value)
        b_text = "absent" if op.kind == "removed" else _bounded_json_text(op.b_value)
        ops.append({"path": op.path, "kind": op.kind, "a_text": a_text, "b_text": b_text})
    return {
        "step_key": target.step_key,
        "map_index": target.map_index,
        # Two honest truncation signals: the operation limit, and the value
        # walk budget cutting one or more inspected values (identical bounded
        # prefixes do not mean the full values are equal).
        "truncated": bool(view.truncated),
        "value_truncated": has_truncated_value(view.a) or has_truncated_value(view.b),
        "ops": ops,
        "a": _step_side_context(view.a),
        "b": _step_side_context(view.b),
    }


def _status_summary(counter: Counter[str], order: tuple[str, ...]) -> list[dict[str, object]]:
    return [
        {"status": status, "count": counter[status]}
        for status in order
        if counter.get(status, 0) > 0
    ]


def register_diff_page(router: APIRouter) -> None:
    """Attach the ``/workflows/{run_a}/diff/{run_b}`` page to *router*."""

    @router.get("/workflows/{run_a}/diff/{run_b}", response_class=HTMLResponse)
    async def workflow_diff(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_a: uuid.UUID,
        run_b: uuid.UUID,
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        base_path: str = Depends(get_base_path),
        wf_app: Any = Depends(get_workflow_app),
    ) -> HTMLResponse:
        reject_unknown_query_params(request, ("step", "map_index"))
        step_key = request.query_params.get("step")
        raw_map_index = request.query_params.get("map_index")
        selected_target: Any = None
        if raw_map_index is not None and step_key is None:
            raise HTTPException(status_code=400, detail="map_index requires step")
        if step_key is not None:
            from taskq.workflows import StepTarget

            try:
                map_index: int | None = None
                if raw_map_index is not None:
                    try:
                        map_index = int(raw_map_index)
                    except ValueError:
                        raise ValueError("map_index must be an integer") from None
                selected_target = (
                    StepTarget.parse(step_key)
                    if map_index is None
                    else StepTarget.parse((step_key, map_index))
                )
            except (TypeError, ValueError) as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None

        from taskq.workflows import RunReviewer

        reviewer = RunReviewer(
            pool,
            schema,
            workflow_app=wf_app,
            acquire_timeout=pool_acquire_timeout(pool),
        )
        if not await reviewer.run_exists(run_a):
            raise HTTPException(status_code=404, detail="Workflow run not found")
        if run_b != run_a and not await reviewer.run_exists(run_b):
            raise HTTPException(status_code=404, detail="Workflow run not found")

        diff = await reviewer.diff_runs(run_a, run_b)
        structural_counts: Counter[str] = Counter()
        value_counts: Counter[str] = Counter()
        steps: list[dict[str, Any]] = []
        for step in diff.steps:
            structural_counts[step.structural_status] += 1
            value_counts[step.value_status] += 1
            if len(steps) >= _DIFF_STEP_PAGE_SIZE:
                continue
            params = [("step", step.step_key)]
            if step.map_index is not None:
                params.append(("map_index", str(step.map_index)))
            # The fragment targets the section's focus target so the browser
            # scrolls to and focuses the selected diff.
            inspect_href = (
                f"{base_path}/workflows/{run_a}/diff/{run_b}?{urlencode(params)}#step-diff"
            )
            steps.append(
                {
                    "step_key": step.step_key,
                    "map_index": step.map_index,
                    "structural_status": step.structural_status,
                    "value_status": step.value_status,
                    "a_status": step.a_status,
                    "b_status": step.b_status,
                    "a_job_id": None if step.a_job_id is None else str(step.a_job_id),
                    "b_job_id": None if step.b_job_id is None else str(step.b_job_id),
                    "inspect_href": inspect_href,
                    "selected": (
                        selected_target is not None
                        and step.step_key == selected_target.step_key
                        and step.map_index == selected_target.map_index
                    ),
                }
            )

        selected_diff: dict[str, Any] | None = None
        if selected_target is not None:
            step_view = await reviewer.diff_step(
                run_a,
                run_b,
                selected_target,
                max_total_bytes=_DIFF_UPSTREAM_TOTAL_BYTES,
            )
            if step_view.a is None and step_view.b is None:
                raise HTTPException(status_code=404, detail="Step not found in either run")
            selected_diff = _selected_step_context(step_view)

        total_steps = diff.total_steps if diff.total_steps is not None else len(diff.steps)
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("workflow_diff.html").render(
            run_a=str(run_a),
            run_b=str(run_b),
            steps=steps,
            total_steps=total_steps,
            compared_steps=len(diff.steps),
            diff_truncated=diff.truncated,
            diff_steps_truncated=len(steps) < len(diff.steps),
            structural_summary=_status_summary(structural_counts, _STRUCTURAL_STATUS_ORDER),
            value_summary=_status_summary(value_counts, _VALUE_STATUS_ORDER),
            selected_diff=selected_diff,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)
