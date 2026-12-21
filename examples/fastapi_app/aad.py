"""Azure managed-identity (AAD) deployment scaffold for TaskQ.

This example shows the complete wiring for a web app and worker that
authenticate to Azure Database for PostgreSQL and Azure Cache for Redis
using Microsoft Entra ID managed identities via the ``taskq-py[aad]`` extra.

Prerequisites
-------------

1. Install the extras::

       pip install 'taskq-py[aad,redis,fastapi]'

2. Enable Microsoft Entra authentication on your Azure Database for PostgreSQL
   and Azure Cache for Redis instances (see docs/guides/managed-identities.md).

3. Assign the managed identity to your app's compute (App Service,
   Container Apps, AKS, or similar) and grant it the roles it needs to read
   and write the TaskQ schema and Redis keys.

4. Set environment variables::

       TASKQ_PG_DSN=postgresql://my-mi@my-pg.postgres.database.azure.com:5432/taskq
       TASKQ_REDIS_URL=rediss://my-cache.redis.cache.windows.net:6380
       TASKQ_QUEUES=examples
       TASKQ_ENQUEUE_TOKEN=your-enqueue-token
       # No password in the DSN: the AAD token is injected at connect time.

   ``TASKQ_QUEUES=examples`` matters because ``process_item`` is declared on
   the ``examples`` queue; without it a worker consumes ``default`` only and
   enqueued items stay pending. Outside development, ``POST /enqueue`` requires
   ``Authorization: Bearer <TASKQ_ENQUEUE_TOKEN>``. Development may omit the
   token, which logs an unauthenticated-surface warning.

5. Run this scaffold against real Azure resources; CI imports and exercises
   it with a non-Azure credential provider and never dials Azure.

Run the worker::

    python -m examples.fastapi_app.aad worker

Run the web app::

    python -m examples.fastapi_app.aad serve
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from typing import TYPE_CHECKING, Any

# FastAPI / uvicorn are optional - guard the import so this module is
# import-safe for the worker-only path.
try:
    import uvicorn
except ImportError:  # pragma: no cover
    uvicorn = None  # type: ignore[assignment]

if TYPE_CHECKING:
    from fastapi import FastAPI

from examples.fastapi_app.actors import ItemPayload, process_item
from taskq import ActorRef, TaskQ, TaskQClient, WorkerConnections
from taskq.aad import EntraIdProvider
from taskq.auth import ReloadSchedule, build_worker_connections
from taskq.obs import get_logger
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.worker.run import worker_main

logger = get_logger("examples.fastapi_app.aad")

#: The actor registry this example's worker serves.
ACTORS: dict[str, ActorRef[Any, Any]] = {"process_item": process_item}


def build_connections(settings: WorkerSettings, provider: EntraIdProvider) -> WorkerConnections:
    """Build WorkerConnections with one shared AAD reload cadence for every role."""
    redis_url = str(settings.redis_url) if settings.redis_url else None
    schedule = ReloadSchedule(configured=settings.reload_interval, cap_by_lease=True)
    return build_worker_connections(
        settings,
        pg_provider=provider,
        redis_provider=provider if redis_url else None,
        reload_schedule=schedule,
    )


def main() -> None:
    """Entry point: run the worker or the web app based on argv[1]."""
    import sys

    settings = WorkerSettings.load()
    mode = sys.argv[1] if len(sys.argv) > 1 else "worker"

    if mode == "worker":
        from azure.identity.aio import DefaultAzureCredential

        # worker_main() drives its own asyncio.Runner with a private event
        # loop, so the credential cannot be closed cleanly from here - its
        # aiohttp session is created on that loop, and __aexit__ from a
        # different loop would be a cross-loop close. Construct it plainly
        # and rely on process exit for cleanup.
        cred = DefaultAzureCredential()
        provider = EntraIdProvider(cred)
        # The return value is the container's exit status: 3 means jobs failed
        # during the drain and 4 means idle_max_runtime was exceeded, so a
        # supervisor sees a failed drain instead of a successful one.
        raise SystemExit(
            worker_main(
                settings,
                actor_registry=ACTORS,
                connections=build_connections(settings, provider),
                # This process's next act is its own death, so the worker's
                # teardown may ignore SIGTERM: a redundant stop-signal
                # landing after the drain must not replace the exit status
                # with -15.
                ignore_sigterm_on_exit=True,
            )
        )
    elif mode == "serve":
        try:
            import importlib

            importlib.import_module("fastapi")
        except ImportError as exc:
            raise SystemExit("FastAPI is not installed. pip install 'taskq-py[fastapi]'") from exc
        asyncio.run(_serve(settings))
    else:  # pragma: no cover
        raise SystemExit(f"unknown mode {mode!r}; use 'worker' or 'serve'")


async def _serve(settings: WorkerSettings) -> None:
    """Run the FastAPI web app with an AAD-authenticated TaskQ client."""
    from azure.identity.aio import DefaultAzureCredential

    # One provider instance for both PG and Redis (EntraIdProvider implements
    # both Protocols), and close_credential=True hands its teardown to the
    # provider so a single aclose() releases what this process opened.
    provider = EntraIdProvider(DefaultAzureCredential(), close_credential=True)
    redis_url = str(settings.redis_url) if settings.redis_url else None
    # The client owns the whole chain: close_pg_provider / close_redis_provider
    # delegate the provider's teardown to tq.close(), which drains the pool and
    # the Redis client (whose AAD token rotates on every reconnect) before
    # releasing the provider. The shared ReloadSchedule rebuilds the pools on
    # the configured cadence, tightened to the active credential lease when
    # the issuer grants one. Redis provides pub/sub for tq.stream(); without
    # it, stream() polls PG.
    tq = TaskQ(
        dsn=str(settings.pg_dsn_direct),
        pg_provider=provider,
        reload_schedule=ReloadSchedule(configured=settings.reload_interval, cap_by_lease=True),
        redis_url=redis_url,
        redis_provider=provider if redis_url else None,
        close_pg_provider=True,
        close_redis_provider=redis_url is not None,
        schema=settings.schema_name,
    )
    await tq.open()
    try:
        app = _build_app(tq, settings=settings)
        config = uvicorn.Config(  # type: ignore[union-attr]
            app,
            host="0.0.0.0",  # noqa: S104  # Why: demo app; production deployments override.
            port=8000,
        )
        server = uvicorn.Server(config)  # type: ignore[union-attr]
        await server.serve()
    finally:
        await tq.close()


def _build_app(tq: TaskQClient, *, settings: TaskQSettings) -> FastAPI:
    """Build the FastAPI app with an authenticated ``/enqueue`` route."""
    from fastapi import Depends, FastAPI

    from taskq.web.admin.auth import token_auth

    enqueue_token = settings.enqueue_token.get_secret_value() if settings.enqueue_token else None
    auth_dependency = (
        token_auth(enqueue_token, field_name="TASKQ_ENQUEUE_TOKEN") if enqueue_token else None
    )
    if auth_dependency is None:
        if not settings.is_dev_environment and settings.enqueue_require_auth:
            raise RuntimeError(
                "the AAD scaffold /enqueue route requires TASKQ_ENQUEUE_TOKEN in "
                "non-dev environments (set TASKQ_ENQUEUE_REQUIRE_AUTH=false to "
                "disable the fail-closed startup check explicitly)"
            )
        suppressed_by = (
            "TASKQ_ENVIRONMENT is a dev environment, so the fail-closed startup check did not run"
            if settings.is_dev_environment
            else "TASKQ_ENQUEUE_REQUIRE_AUTH is false, so the fail-closed startup check was suppressed"
        )
        logger.warning(
            "enqueue-router-no-auth",
            environment=settings.environment,
            detail=(
                "the AAD scaffold /enqueue route is being served with no "
                f"authentication: {suppressed_by}. Anyone who can reach this port "
                "can enqueue process_item jobs. Set TASKQ_ENQUEUE_TOKEN or restrict "
                "the route to a trusted network."
            ),
        )
    dependencies = [Depends(auth_dependency)] if auth_dependency is not None else []

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        app.state.tq = tq
        yield

    app = FastAPI(lifespan=lifespan)

    @app.post("/enqueue", status_code=201, dependencies=dependencies)
    async def enqueue(  # pyright: ignore[reportUnusedFunction]  # Why: registered as a route via the decorator, not called by name.
        payload: ItemPayload = ItemPayload(),
    ) -> dict[str, str]:
        handle = await tq.enqueue(process_item, payload)
        return {"job_id": str(handle.job_id)}

    return app


if __name__ == "__main__":
    main()
