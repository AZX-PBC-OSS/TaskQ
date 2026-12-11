"""FastAPI example app: the canonical TaskQ host assembly.

One app factory and one lifespan own the whole stack: the ``TaskQ`` client
(built from injected ``TaskQSettings``), a dedicated LISTEN pool, the admin
mount, and the per-job progress bridge. Constructing the app performs no I/O,
so a unit test can build it and swap the application's client through
``get_tq``; everything that dials PostgreSQL lives in the lifespan.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request

from examples.fastapi_app.access import authorize_tenant_job, build_auth_dependency
from examples.fastapi_app.actors import process_item
from examples.fastapi_app.routes import router
from taskq import TaskQ, project_actor_fire_policy
from taskq.connections import pool_lifecycle_kwargs, pool_size_kwargs
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state, teardown_admin_state
from taskq.web.progress import create_router as create_progress_router

#: Where the admin UI mounts. Keep in sync with the ``include_router`` call.
ADMIN_BASE_PATH = "/admin"

#: Where the standalone per-job progress bridge mounts for the app's own users.
PROGRESS_BASE_PATH = "/progress"

#: Seconds to wait for checked-out LISTEN connections to drain on shutdown
#: before terminating the host-owned stream pool.
STREAM_POOL_CLOSE_TIMEOUT_SECS = 5.0


async def _close_stream_pool(pool: asyncpg.Pool) -> None:
    """Close the host-owned LISTEN pool with a bound so shutdown cannot hang."""
    try:
        async with asyncio.timeout(STREAM_POOL_CLOSE_TIMEOUT_SECS):
            await pool.close()
    except TimeoutError:
        pool.terminate()


def _resolve_pg_pool(request: Request) -> asyncpg.Pool:
    """Resolve the current lifespan's pool, including after an app restart."""
    return request.app.state.tq.pg_pool


def _resolve_redis_client(request: Request) -> object:
    """Resolve the current lifespan's Redis client, including after a restart."""
    return request.app.state.tq.redis_client


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Own the PostgreSQL stack, the admin mount, and the progress bridge."""
    settings = TaskQSettings.load()
    auth_dependency = build_auth_dependency()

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

        admin_bundle = create_admin_router(
            client=tq,
            settings=settings,
            stream_pool=stream_pool,
            auth_dependency=auth_dependency,
            base_path=ADMIN_BASE_PATH,
            login_url="/login",
            home_url="/",
            actor_fire_policies={process_item.name: project_actor_fire_policy(process_item)},
        )
        # Mount routers once per app (process-lifetime auth dependency);
        # per-lifespan resources refresh through ``setup_admin_state`` and the
        # progress router's resolver callbacks.
        routers_mounted = getattr(app.state, "taskq_example_routers_mounted", False)
        progress_router = None
        if not routers_mounted:
            progress_router = create_progress_router(
                resolve_pg_pool=_resolve_pg_pool,
                resolve_redis_client=_resolve_redis_client,
                settings=settings,
                auth_dependency=auth_dependency,
                authorize_job=authorize_tenant_job,
            )
        setup_admin_state(app, admin_bundle)
        if progress_router is not None:
            app.include_router(admin_bundle.router, prefix=ADMIN_BASE_PATH)
            app.include_router(progress_router, prefix=PROGRESS_BASE_PATH)
            app.state.taskq_example_routers_mounted = True
        yield
    finally:
        # Close the client first so active admin LISTEN feeds observe shutdown
        # and release their ``stream_pool`` checkouts before the stream pool
        # drains. Nested ``finally`` blocks ensure every opened handle closes
        # and admin state is torn down even on partial startup failure.
        try:
            await tq.close()
        finally:
            try:
                if stream_pool is not None:
                    await _close_stream_pool(stream_pool)
            finally:
                teardown_admin_state(app)


def create_app() -> FastAPI:
    """Build the app; ``uvicorn examples.fastapi_app.main:create_app --factory``."""
    app = FastAPI(title="TaskQ FastAPI example", lifespan=lifespan)
    app.include_router(router)
    return app
