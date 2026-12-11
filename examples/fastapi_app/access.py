"""Who may reach the admin mount, and which job a caller may read progress for.

The example pins a single tenant and takes its admin token from the
environment, so it needs no identity store. A real deployment resolves both
from its authenticated principal; the guides linked from the app's README show
those shapes.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from fastapi import Request

from taskq import JobId, TaskQ
from taskq.settings import TaskQSettings
from taskq.web.admin.auth import token_auth

#: Environment variable carrying the bearer token the admin and progress
#: mounts require. Resolved through TaskQ's dotenv cascade; unset means the
#: mounts run unauthenticated, which the routers only permit in a dev
#: environment.
DEMO_AUTH_ENV = "TASKQ_DEMO_AUTH_TOKEN"

#: The tenant this demo deployment owns. Jobs are stamped with it at enqueue
#: and progress reads are authorized against it.
DEMO_TENANT = "demo"


def build_auth_dependency() -> Callable[..., Any] | None:
    """The admin and progress routers' auth gate: a bearer token or nothing.

    Resolved through ``TaskQSettings.resolve_cascade_value`` so ``.env`` files
    and process environment follow the same cascade as ``TaskQSettings.load()``,
    without promoting this application-owned secret into a library setting.
    """
    token = TaskQSettings.resolve_cascade_value(DEMO_AUTH_ENV)
    return token_auth(token, field_name=DEMO_AUTH_ENV) if token else None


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
