"""The workflow-run page's audited manual fork door.

The node detail panel exposes this action only on a whole, succeeded step,
and only when both admin actions and mounted workflow definitions are
configured. The fork service enforces the terminal-source rule. Every applied
fork and every audited refusal lands an ``admin_audit`` row; the fork itself is
delegated to :class:`~taskq.workflows.RunReviewer` so the Admin UI never re-implements the
fork transaction, DAG cut, or override validation.
"""

from __future__ import annotations

import uuid
from typing import Any, Final

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Request

from taskq._io_redact import redact_text
from taskq._json import loads as _json_loads
from taskq._text import truncate_with_dropped_count
from taskq.backend._protocol import JobId
from taskq.web._pool import BoundedPool, pool_acquire_timeout
from taskq.web.admin._factory import (
    get_admin_pool,
    get_base_path,
    get_principal,
    get_schema,
    get_workflow_app,
    require_actions_enabled,
    validate_csrf,
)
from taskq.web.admin._wf_actions import DEADLOCK_REFUSAL, RACED_WRITER_ERRORS

_MAX_FORK_ERROR_DETAIL_CHARS: Final[int] = 1024
_SOURCE_LOCK_REFUSAL: Final[str] = "the source run is busy with another writer; retry the fork"


def _safe_fork_detail(exc: Exception | str) -> str:
    """Bound and redact a refusal detail before it reaches the response or audit row."""
    detail = redact_text(str(exc))
    if len(detail) <= _MAX_FORK_ERROR_DETAIL_CHARS:
        return detail
    return truncate_with_dropped_count(detail, _MAX_FORK_ERROR_DETAIL_CHARS)


async def _audit_fork_refusal(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    run_id: uuid.UUID,
    node_key: str,
    reason: str | None,
    refusal: str,
) -> None:
    from taskq.web.admin._audit import record_admin_action

    async with pool.acquire() as conn:
        await record_admin_action(
            conn,
            schema=schema,
            principal=principal,
            action="workflow.fork",
            target_type="workflow_run",
            target_id=str(run_id),
            reason=reason,
            detail={
                "refused": refusal,
                "node": node_key,
                "stage": "admin-fork-action",
                "run_id": str(run_id),
            },
        )


async def _refuse_fork(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    run_id: uuid.UUID,
    node_key: str,
    reason: str | None,
    refusal: str,
    status_code: int,
    headers: dict[str, str] | None = None,
) -> HTTPException:
    detail = _safe_fork_detail(refusal)
    await _audit_fork_refusal(
        pool,
        schema=schema,
        principal=principal,
        run_id=run_id,
        node_key=node_key,
        reason=reason,
        refusal=detail,
    )
    return HTTPException(status_code=status_code, detail=detail, headers=headers)


def _parse_map_index(raw: object) -> int | None:
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str):
        raise ValueError("map_index must be an integer")
    try:
        return int(raw)
    except ValueError:
        raise ValueError("map_index must be an integer") from None


def register_fork_action(router: APIRouter) -> None:
    """Attach the node-panel manual override + fork route to *router*."""

    @router.post("/api/runs/{run_id}/nodes/{node_key}/fork")
    async def node_fork(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: uuid.UUID,
        node_key: str,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
        wf_app: Any = Depends(get_workflow_app),
        base_path: str = Depends(get_base_path),
    ) -> dict[str, Any]:
        """Fork a terminal run, overriding one step with a JSON value."""
        if wf_app is None:
            raise HTTPException(
                status_code=501,
                detail="no workflow definitions mounted (mount the router with "
                "workflow_app=...); the fork refuses to create an untyped override",
            )

        form = await request.form()
        raw_reason = form.get("reason")
        reason = raw_reason if isinstance(raw_reason, str) and raw_reason else None
        raw_override = form.get("override")
        if not isinstance(raw_override, str):
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal="the fork needs an override JSON value",
                status_code=400,
            )
        try:
            override_value: object = _json_loads(raw_override)
        except ValueError:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal="override is not valid JSON",
                status_code=400,
            ) from None

        from taskq.exceptions import BackpressureError
        from taskq.workflows import (
            ForkRequestConflictError,
            ForkSourceNotFoundError,
            ForkSourceNotTerminalError,
            ForkSourceStateError,
            RunReviewer,
            StepOverride,
            StepTarget,
            WorkflowForkError,
        )

        try:
            map_index = _parse_map_index(form.get("map_index"))
            target = (
                StepTarget.parse(node_key)
                if map_index is None
                else StepTarget.parse((node_key, map_index))
            )
            override = StepOverride(target=target, value=override_value)
        except (TypeError, ValueError) as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=str(exc),
                status_code=400,
            ) from None

        from taskq.web.admin._audit import ANONYMOUS_SUBJECT

        fork_principal = principal if principal is not None else ANONYMOUS_SUBJECT
        reviewer = RunReviewer(
            pool,
            schema,
            workflow_app=wf_app,
            acquire_timeout=pool_acquire_timeout(pool),
        )
        try:
            result = await reviewer.fork_run(
                JobId(run_id),
                overrides=[override],
                principal=fork_principal,
                reason=reason,
            )
        except ForkSourceNotFoundError as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=str(exc),
                status_code=404,
            ) from exc
        except (ForkSourceNotTerminalError, ForkSourceStateError, ForkRequestConflictError) as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=str(exc),
                status_code=409,
            ) from exc
        except WorkflowForkError as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=str(exc),
                status_code=422,
            ) from exc
        except BackpressureError as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=str(exc),
                status_code=429,
                headers={"Retry-After": "2"},
            ) from exc
        except asyncpg.LockNotAvailableError as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=_SOURCE_LOCK_REFUSAL,
                status_code=503,
                headers={"Retry-After": "2"},
            ) from exc
        except RACED_WRITER_ERRORS as exc:
            raise await _refuse_fork(
                pool,
                schema=schema,
                principal=principal,
                run_id=run_id,
                node_key=node_key,
                reason=reason,
                refusal=DEADLOCK_REFUSAL,
                status_code=409,
            ) from exc

        flow_id = result.claim.flow_id
        return {
            "status": "forked",
            "run_id": str(flow_id),
            "source_run_id": str(run_id),
            "url": f"{base_path}/workflows/{flow_id}",
        }
