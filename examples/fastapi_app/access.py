"""Bearer-token auth and authorization seams for the FastAPI example app.

The example pins a single tenant and resolves one bearer token per HTTP
surface from the environment, so it needs no identity store:

* ``TASKQ_DEMO_AUTH_TOKEN`` guards the admin UI and the progress bridge.
* ``TASKQ_ENQUEUE_TOKEN`` guards the ``/v1`` enqueue router.
* ``TASKQ_RUNS_TOKEN`` guards the ``/v1`` runs router.
* ``TASKQ_HEALTH_TOKEN`` guards the worker health and metrics routes.

The tokens must be distinct: a leak of one credential must not open another
surface. Outside a development environment every mounted surface whose
matching require-auth setting is enabled fails closed when its token is
missing.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from fastapi import Request

from taskq import JobId, TaskQ
from taskq.settings import TaskQSettings
from taskq.web.admin.auth import token_auth
from taskq.web.runs import RunAction

#: Environment variable carrying the bearer token the admin and progress
#: mounts require. Resolved through TaskQ's dotenv cascade; unset means the
#: mounts run unauthenticated, which the routers only permit in a dev
#: environment.
DEMO_AUTH_ENV = "TASKQ_DEMO_AUTH_TOKEN"

#: Environment variable carrying the enqueue router's bearer token. The
#: enqueue router factory consumes the library's ``TaskQSettings.enqueue_token``
#: field directly; this module resolves the same value to validate distinctness
#: and fail closed outside dev.
ENQUEUE_AUTH_ENV = "TASKQ_ENQUEUE_TOKEN"

#: Environment variable carrying the runs router's bearer token.
RUNS_AUTH_ENV = "TASKQ_RUNS_TOKEN"

#: Environment variable carrying the worker health and metrics bearer token.
HEALTH_AUTH_ENV = "TASKQ_HEALTH_TOKEN"

#: The tenant this demo deployment owns. Jobs are stamped with it at enqueue
#: and progress reads are authorized against it.
DEMO_TENANT = "demo"


@dataclass(frozen=True, slots=True)
class SurfaceAuth:
    """Per-surface bearer gates built from the resolved example tokens."""

    admin: Callable[..., Any] | None
    runs: Callable[..., Any] | None
    health: Callable[..., Any] | None


def _resolve_tokens(settings: TaskQSettings) -> dict[str, str | None]:
    """Resolve every configured surface token in one dotenv pass."""
    cascade = TaskQSettings.resolve_cascade_values((DEMO_AUTH_ENV, RUNS_AUTH_ENV))
    enqueue_token = settings.enqueue_token.get_secret_value() if settings.enqueue_token else None
    health_token = settings.health_token.get_secret_value() if settings.health_token else None
    return {
        DEMO_AUTH_ENV: cascade.get(DEMO_AUTH_ENV) or None,
        ENQUEUE_AUTH_ENV: enqueue_token,
        RUNS_AUTH_ENV: cascade.get(RUNS_AUTH_ENV) or None,
        HEALTH_AUTH_ENV: health_token,
    }


def _require_surface_tokens(
    settings: TaskQSettings,
    tokens: dict[str, str | None],
    *,
    health_mounted: bool,
) -> None:
    """Fail closed outside dev when a required surface has no token."""
    if settings.is_dev_environment:
        return
    missing: list[str] = []
    if not tokens[DEMO_AUTH_ENV] and (
        settings.admin_ui_require_auth or settings.progress_require_auth
    ):
        missing.append(DEMO_AUTH_ENV)
    if not tokens[ENQUEUE_AUTH_ENV] and settings.enqueue_require_auth:
        missing.append(ENQUEUE_AUTH_ENV)
    if not tokens[RUNS_AUTH_ENV] and settings.runs_require_auth:
        missing.append(RUNS_AUTH_ENV)
    if health_mounted and not tokens[HEALTH_AUTH_ENV] and settings.health_require_token:
        missing.append(HEALTH_AUTH_ENV)
    if missing:
        raise RuntimeError(
            "the FastAPI example requires distinct bearer tokens per surface outside a "
            f"development environment; set {', '.join(missing)} in the environment or a "
            ".env file, or explicitly disable the matching require-auth setting"
        )


def _require_distinct_tokens(tokens: dict[str, str | None]) -> None:
    """Refuse one bearer credential shared by two surfaces."""
    by_value: dict[str, list[str]] = {}
    for name, token in tokens.items():
        if token is not None:
            by_value.setdefault(token, []).append(name)
    collisions = [" and ".join(names) for names in by_value.values() if len(names) > 1]
    if collisions:
        raise RuntimeError(
            "the FastAPI example requires a distinct bearer token per surface; "
            f"the configured tokens collide between {', '.join(collisions)}"
        )


def _bearer_gate(token: str | None, field_name: str) -> Callable[..., Any] | None:
    return token_auth(token, field_name=field_name) if token else None


def build_surface_auth(settings: TaskQSettings, *, health_mounted: bool = True) -> SurfaceAuth:
    """Resolve and validate the example's per-surface bearer gates.

    Enqueue remains on the library's ``TASKQ_ENQUEUE_TOKEN`` path: the enqueue
    router factory wraps ``settings.enqueue_token`` itself, so this function
    validates that token alongside the others without handing the router a
    competing ``auth_dependency``.
    """
    tokens = _resolve_tokens(settings)
    _require_surface_tokens(settings, tokens, health_mounted=health_mounted)
    if not health_mounted:
        tokens[HEALTH_AUTH_ENV] = None
    _require_distinct_tokens(tokens)
    return SurfaceAuth(
        admin=_bearer_gate(tokens[DEMO_AUTH_ENV], DEMO_AUTH_ENV),
        runs=_bearer_gate(tokens[RUNS_AUTH_ENV], RUNS_AUTH_ENV),
        health=_bearer_gate(tokens[HEALTH_AUTH_ENV], HEALTH_AUTH_ENV),
    )


async def authorize_tenant_job(request: Request, job_id: UUID) -> bool:
    """Authorize a progress read against the tenant stamped on the job.

    The tenant is server-owned (``DEMO_TENANT``), never client-supplied, so a
    caller cannot name a tenant it does not own. A real multi-tenant host
    reads the tenant from the authenticated principal instead; the progress
    guide covers that form.
    """
    tq: TaskQ = request.app.state.tq
    row = await tq.get_row(JobId(job_id))
    return row is not None and row.metadata.get("tenant") == DEMO_TENANT


async def authorize_run(request: Request, run_id: UUID, action: RunAction) -> bool:
    """Authorize a run action for the demo's single tenant.

    The single ``TASKQ_RUNS_TOKEN`` owns every run in this single-tenant
    deployment, so any caller that cleared the runs bearer gate may read, diff,
    and fork runs directly. Returning ``True`` lets missing run IDs answer
    ``404`` without issuing per-row database queries on ``GET /v1/runs`` or
    fork list pages. In a multi-tenant host, replace this callback with a
    per-run ownership check against the authenticated principal; the router
    wiring keeps both ``authorize_run`` and ``authorize_list_runs`` active from
    day one.
    """
    _ = request, run_id, action
    return True


async def authorize_list_runs(request: Request) -> bool:
    """Authorize listing runs for the demo's single bearer credential.

    The runs router fails closed on ``GET /runs`` when ``authorize_run`` is
    configured without this hook, so both are wired together.
    """
    _ = request
    return True
