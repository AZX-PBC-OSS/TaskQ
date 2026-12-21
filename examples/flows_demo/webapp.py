"""The flows demo's web sidecar: the admin UI beside the runs JSON router.

The app loads its configuration through ``TaskQSettings.load`` and owns its
PostgreSQL pool and ``TaskQ`` client in the lifespan. The admin UI mounts at
``/admin`` with the workflow app attached so its Resolve form delivers typed
``Approval`` payloads, and ``taskq.web.runs.create_router`` mounts at ``/v1``
for run review, trace, decisions, and human-readable lineage reads.

Runs are driven by real TaskQ workers, not by this process. Create one with
``run_demo`` first, then open the admin UI or query ``/v1/runs``:

    TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \\
    TASKQ_SCHEMA_NAME=flows_demo \\
    TASKQ_ENVIRONMENT=dev \\
    TASKQ_MIGRATE_ON_START=true \\
    TASKQ_ADMIN_ACTIONS_ENABLED=true \\
    TASKQ_ADMIN_UI_SECURE_COOKIES=false \\
        uv run uvicorn examples.flows_demo.webapp:app --host 127.0.0.1 --port 8003
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from examples._demo_runtime import close_pool
from examples.flows_demo.app import flows_app
from taskq import TaskQ
from taskq.migrate import apply_pending_locked
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import (
    setup_admin_state,
    teardown_admin_state,
)
from taskq.web.runs import create_router as create_runs_router

ADMIN_BASE_PATH = "/admin"
RUNS_BASE_PATH = "/v1"


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
    """Own the pool, TaskQ client, and mounted routers for one app lifetime."""
    settings = TaskQSettings.load()
    schema = settings.schema_name
    if settings.migrate_on_start:
        await apply_pending_locked(str(settings.resolved_pg_dsn_direct), schema=schema, phase=None)

    pg_pool = await asyncpg.create_pool(
        str(settings.resolved_pg_dsn_direct), min_size=1, max_size=4
    )
    assert pg_pool is not None  # asyncpg.create_pool returns Pool | None only on type overloading
    application.state.flows_demo_pool = pg_pool
    try:
        async with TaskQ(pool=pg_pool, schema=schema) as tq:
            admin_bundle = create_admin_router(
                pg_pool,
                schema=schema,
                redis_client=None,
                auth_dependency=None,
                base_path=ADMIN_BASE_PATH,
                backend=tq.backend,
                workflow_app=flows_app,
                settings=settings,
            )
            runs_router = create_runs_router(
                resolve_pg_pool=lambda: application.state.flows_demo_pool,
                schema=schema,
                settings=settings,
                workflow_app=flows_app,
            )
            setup_admin_state(application, admin_bundle)
            if not getattr(application.state, "flows_demo_routers_mounted", False):
                application.include_router(admin_bundle.router, prefix=ADMIN_BASE_PATH)
                application.include_router(runs_router, prefix=RUNS_BASE_PATH)
                application.state.flows_demo_routers_mounted = True
            try:
                yield
            finally:
                teardown_admin_state(application)
    finally:
        if hasattr(application.state, "flows_demo_pool"):
            delattr(application.state, "flows_demo_pool")
        await close_pool(pg_pool)


def create_app() -> FastAPI:
    """Build the flows demo web app; the lifespan dials PostgreSQL."""
    return FastAPI(title="TaskQ flows demo", lifespan=lifespan)


app = create_app()
