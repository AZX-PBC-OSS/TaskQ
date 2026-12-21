"""FastAPI example app: the canonical TaskQ host assembly.

One app factory and one lifespan own the whole stack: the ``TaskQ`` client
(built from injected ``TaskQSettings``), a dedicated LISTEN pool, the admin
mount, the per-job progress bridge, the versioned enqueue and runs routers,
and the worker health and metrics routers when a real ``WorkerDeps`` is
supplied. Constructing the app performs no I/O, so a unit test can build it
and swap the application's client through ``get_tq``; everything that dials
PostgreSQL lives in the lifespan.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import TYPE_CHECKING, Any, cast

import asyncpg
from fastapi import APIRouter, Depends, FastAPI, Request, params
from starlette.routing import BaseRoute

from examples._demo_runtime import close_pool
from examples.fastapi_app.access import (
    DEMO_TENANT,
    authorize_list_runs,
    authorize_run,
    authorize_tenant_job,
    build_surface_auth,
)
from examples.fastapi_app.actors import process_item
from examples.fastapi_app.routes import router
from examples.fastapi_app.workflows import workflow_app
from taskq import TaskQ, TaskQClient, project_actor_fire_policy
from taskq.connections import pool_lifecycle_kwargs, pool_size_kwargs
from taskq.obs import get_logger
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state, teardown_admin_state
from taskq.web.enqueue import create_router as create_enqueue_router
from taskq.web.progress import create_router as create_progress_router
from taskq.web.runs import create_router as create_runs_router

if TYPE_CHECKING:
    from taskq.worker.deps import WorkerDeps

logger = get_logger("examples.fastapi_app.main")

#: Where the admin UI mounts. Keep in sync with the ``include_router`` call.
ADMIN_BASE_PATH = "/admin"

#: Where the standalone per-job progress bridge mounts for the app's own users.
PROGRESS_BASE_PATH = "/progress"

#: Where the versioned enqueue and runs routers mount.
API_BASE_PATH = "/v1"

#: Prefix the metrics router mounts under beside the health router.
HEALTH_BASE_PATH = "/jobs/health"

#: Seconds to wait for checked-out LISTEN connections to drain on shutdown
#: before terminating the host-owned stream pool.
STREAM_POOL_CLOSE_TIMEOUT_SECS = 5.0


async def _close_stream_pool(pool: asyncpg.Pool) -> None:
    """Close the host-owned LISTEN pool with a bound so shutdown cannot hang."""
    await close_pool(pool, timeout_seconds=STREAM_POOL_CLOSE_TIMEOUT_SECS)


def _resolve_pg_pool(request: Request) -> asyncpg.Pool:
    """Resolve the current lifespan's pool, including after an app restart."""
    return request.app.state.tq.pg_pool


def _resolve_redis_client(request: Request) -> object:
    """Resolve the current lifespan's Redis client, including after a restart."""
    return request.app.state.tq.redis_client


class _TenantStampedClient:
    """Stamp the demo's server-owned tenant onto HTTP enqueue calls.

    Bound directly to one lifespan's ``TaskQ`` client so every job created
    through the versioned enqueue router carries ``DEMO_TENANT`` and passes
    the progress bridge's authorization check.
    """

    def __init__(self, client: TaskQ) -> None:
        self._client = client

    async def enqueue(self, *args: Any, **kwargs: Any) -> Any:
        metadata = dict(kwargs.get("metadata") or {})
        metadata["tenant"] = DEMO_TENANT
        kwargs["metadata"] = metadata
        return await self._client.enqueue(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


def _lifespan_for(
    worker_deps: WorkerDeps | None,
    base_routes: Sequence[BaseRoute],
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        """Own the PostgreSQL stack and every mounted web surface."""
        settings = TaskQSettings.load()
        surface_auth = build_surface_auth(settings, health_mounted=worker_deps is not None)

        # ``settings=`` is the whole connection story: the client resolves the
        # pooled DSN, the schema, and the Redis URL from this one object.
        tq = TaskQ(settings=settings)
        stream_pool: asyncpg.Pool | None = None
        try:
            await tq.open()
            app.state.tq = tq

            # A pool dedicated to the long-lived LISTEN connections behind the
            # admin's SSE feeds and the workflow progress stream, so they cannot
            # consume the client pool's capacity. Session-scoped LISTEN must not
            # traverse a transaction-mode pooler, hence the direct DSN. Its
            # ``max_size`` is the admin's dedicated LISTEN budget; ``init_size=1,
            # min_size=0`` validates the direct endpoint at startup without
            # pinning idle connections, and ``pool_lifecycle_kwargs`` forwards the
            # connect timeout and idle-connection recycling policy.
            stream_pool = await asyncpg.create_pool(
                str(settings.resolved_pg_dsn_direct),
                **pool_lifecycle_kwargs(settings),
                **pool_size_kwargs(1, settings.admin_max_sse_connections, min_size=0),
            )
            assert stream_pool is not None  # asyncpg types create_pool as Pool | None

            # Build all surface routers from the current lifespan's settings and
            # auth gates before mutating ``app.router.routes`` so a constructor
            # failure cannot leave partially mounted routes behind.
            admin_bundle = create_admin_router(
                client=tq,
                settings=settings,
                stream_pool=stream_pool,
                auth_dependency=surface_auth.admin,
                base_path=ADMIN_BASE_PATH,
                login_url="/login",
                home_url="/",
                actor_fire_policies={process_item.name: project_actor_fire_policy(process_item)},
                workflow_app=workflow_app,
            )
            progress_router = create_progress_router(
                resolve_pg_pool=_resolve_pg_pool,
                resolve_redis_client=_resolve_redis_client,
                settings=settings,
                auth_dependency=surface_auth.admin,
                authorize_job=authorize_tenant_job,
            )
            enqueue_client = cast(TaskQClient, _TenantStampedClient(tq))
            enqueue_router = create_enqueue_router(
                client=enqueue_client,
                actors=[process_item],
                settings=settings,
            )
            runs_router = create_runs_router(
                resolve_pg_pool=_resolve_pg_pool,
                settings=settings,
                workflow_app=workflow_app,
                auth_dependency=surface_auth.runs,
                authorize_run=authorize_run,
                authorize_list_runs=authorize_list_runs,
                allow_forks=True,
            )

            health_router: APIRouter | None = None
            metrics_router: APIRouter | None = None
            health_dependencies: list[params.Depends] = []
            if worker_deps is not None:
                # Lazy imports keep producer-only deployments free of the
                # worker health module and the optional prometheus extra.
                from taskq.contrib.prometheus import create_metrics_router
                from taskq.web.health import create_health_router

                health_router = create_health_router(worker_deps)
                metrics_router = create_metrics_router(worker_deps)
                if surface_auth.health is not None:
                    health_dependencies.append(Depends(surface_auth.health))
                else:
                    suppressed_by = (
                        "TASKQ_ENVIRONMENT is a dev environment, so the "
                        "fail-closed startup check did not run"
                        if settings.is_dev_environment
                        else "TASKQ_HEALTH_REQUIRE_TOKEN is false, so the "
                        "fail-closed startup check was suppressed"
                    )
                    logger.warning(
                        "health-router-no-auth",
                        environment=settings.environment,
                        detail=(
                            "the health and metrics routers are being served with no "
                            f"authentication: {suppressed_by}. Set TASKQ_HEALTH_TOKEN "
                            "or restrict these routes to a trusted network."
                        ),
                    )

            app.router.routes[:] = base_routes
            app.include_router(admin_bundle.router, prefix=ADMIN_BASE_PATH)
            app.include_router(progress_router, prefix=PROGRESS_BASE_PATH)
            app.include_router(enqueue_router, prefix=API_BASE_PATH)
            app.include_router(runs_router, prefix=API_BASE_PATH)
            if health_router is not None and metrics_router is not None:
                app.include_router(health_router, dependencies=health_dependencies)
                app.include_router(
                    metrics_router,
                    prefix=HEALTH_BASE_PATH,
                    dependencies=health_dependencies,
                )
            app.openapi_schema = None
            setup_admin_state(app, admin_bundle)
            yield
        finally:
            # Close the client first so active admin LISTEN feeds observe shutdown
            # and release their ``stream_pool`` checkouts before the stream pool
            # drains. Nested ``finally`` blocks ensure every opened handle closes
            # and routes and state reset even on partial startup failure.
            try:
                await tq.close()
            finally:
                try:
                    if stream_pool is not None:
                        await _close_stream_pool(stream_pool)
                finally:
                    try:
                        teardown_admin_state(app)
                    finally:
                        app.router.routes[:] = base_routes
                        app.openapi_schema = None
                        if hasattr(app.state, "tq"):
                            delattr(app.state, "tq")

    return lifespan


def create_app(*, worker_deps: WorkerDeps | None = None) -> FastAPI:
    """Build the app; ``uvicorn examples.fastapi_app.main:create_app --factory``."""
    base_routes: list[BaseRoute] = []
    app = FastAPI(
        title="TaskQ FastAPI example",
        lifespan=_lifespan_for(worker_deps, base_routes),
    )
    app.include_router(router)
    base_routes.extend(app.router.routes)
    return app
