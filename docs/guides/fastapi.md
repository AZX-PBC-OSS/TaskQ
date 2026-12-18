# FastAPI integration

This guide shows how to run TaskQ inside a FastAPI application: one app
factory, one lifespan that owns every connection, the admin and progress
mounts, and the single client accessor your own routes use. It also covers
the two testing tiers that prove the setup.

The runnable reference is `examples/fastapi_app/`. Each mounted surface has
its own reference page:

- [Admin UI](admin-ui.md) for every `create_router()` parameter and the
  route table.
- [Progress and streaming](progress.md) for the progress router, SSE, and
  per-job authorization.
- [Language-neutral enqueue](enqueue-contract.md) for the HTTP enqueue
  router's wire contract and the packaged raw SQL contract.
- [SSO](sso.md) for OIDC and SAML session auth.
- [Testing](testing.md) for `InMemoryBackend`, `FakeClock`, and fixtures.

## Start with a factory and a lifespan

Build the app in a factory, never as a module-level `FastAPI()`. The factory
performs no I/O, so the app imports and tests without a database. The
lifespan opens the client, the dedicated LISTEN pool, and both routers, then
closes them in reverse order.

```python no-exec - needs live PostgreSQL and Redis plus host auth helpers
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request

from myapp.actors import process_item
from myapp.auth import authorize_tenant_job, require_operator
from myapp.routes import router
from taskq import TaskQ, project_actor_fire_policy
from taskq.connections import pool_lifecycle_kwargs, pool_size_kwargs
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state, teardown_admin_state
from taskq.web.progress import create_router as create_progress_router

ADMIN_BASE_PATH = "/admin"
POOL_CLOSE_TIMEOUT_SECS = 5.0


async def close_pool_bounded(pool: asyncpg.Pool) -> None:
    try:
        async with asyncio.timeout(POOL_CLOSE_TIMEOUT_SECS):
            await pool.close()
    except TimeoutError:
        pool.terminate()


def resolve_pg_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.tq.pg_pool


def resolve_redis_client(request: Request) -> object:
    return request.app.state.tq.redis_client


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    settings = TaskQSettings.load()
    tq = TaskQ(settings=settings)
    stream_pool: asyncpg.Pool | None = None
    try:
        await tq.open()
        app.state.tq = tq

        # LISTEN connections are session-scoped, so this pool uses the direct
        # DSN and its size is the admin's LISTEN budget.
        stream_pool = await asyncpg.create_pool(
            str(settings.resolved_pg_dsn_direct),
            **pool_lifecycle_kwargs(settings),
            **pool_size_kwargs(1, settings.admin_max_sse_connections, min_size=0),
        )

        bundle = create_admin_router(
            client=tq,
            settings=settings,
            stream_pool=stream_pool,
            auth_dependency=require_operator,
            base_path=ADMIN_BASE_PATH,
            login_url="/login",
            home_url="/",
            actor_fire_policies={process_item.name: project_actor_fire_policy(process_item)},
        )
        progress_router = create_progress_router(
            resolve_pg_pool=resolve_pg_pool,
            resolve_redis_client=resolve_redis_client,
            settings=settings,
            auth_dependency=require_operator,
            authorize_job=authorize_tenant_job,
        )
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix=ADMIN_BASE_PATH)
        app.include_router(progress_router, prefix="/progress")
        yield
    finally:
        try:
            await tq.close()
        finally:
            try:
                if stream_pool is not None:
                    await close_pool_bounded(stream_pool)
            finally:
                teardown_admin_state(app)


def create_app() -> FastAPI:
    app = FastAPI(lifespan=lifespan)
    app.include_router(router)
    return app
```

Mount the routers once per app. If a host or test enters the same app's
lifespan again, rebuild and set up the admin bundle again but do not include
its routes a second time.

## What each piece owns

`client=` is the admin lifecycle. `create_router(client=tq, ...)` reads the
client's schema at construction and serves admin reads and mutations from
the client's live pool, backend, and Redis client. This means you can build
the bundle before `tq.open()`; the client must be open by the time
`setup_admin_state()` runs. Do not pass `backend=` or `redis_client=`
alongside `client=`: the client already owns them. To give the admin its own
read pool, pass `pg_pool=` to `setup_admin_state()`.

`setup_admin_state(app, bundle)` is the readiness boundary. It publishes the
`taskq_*` keys on `app.state` and installs the admin error handlers. Pass
`pg_pool=` and `stream_pool=` when the admin should use pools the host owns.

`teardown_admin_state(app)` is synchronous. Never await it. Call it in the
lifespan's `finally` after the client and pools have closed. It removes the
`taskq_*` keys, restores the host's exception handlers, and never closes a
resource it does not own.

Size the `stream_pool` deliberately. `pool_size_kwargs(1,
settings.admin_max_sse_connections, min_size=0)` aligns the ceiling with
`TASKQ_ADMIN_MAX_SSE_CONNECTIONS`, avoids asyncpg's default connection
floor, and keeps idle recycling. `pool_lifecycle_kwargs(settings)` carries
`TASKQ_PG_CONNECT_TIMEOUT` and `TASKQ_POOL_MAX_INACTIVE_LIFETIME`. Close the
client first so live LISTEN streams release their checkouts, then close the
stream pool with a bounded timeout and a `terminate()` fallback.

The admin router already carries a progress router under
`{base_path}/jobs`. Mount the standalone progress router only when your own
users need per-job progress outside `/admin`.

Both factories fail closed outside dev. They raise `RuntimeError` when
`auth_dependency` is missing unless the matching `*_require_auth` setting is
explicitly disabled. Pass your host dependency from day one.

## Give the admin its own render pool

When admin page traffic competes with job load on the client's pool, give
the admin a separate pool. Admin reads, pool-mediated mutations, audit rows,
and the shared SAML replay store use it, so it must be read-write on the same
database and schema as the client.

```python no-exec - needs live PostgreSQL and Redis, reuses helpers from the first example
import asyncpg
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from taskq import TaskQ
from taskq.connections import pool_lifecycle_kwargs, pool_size_kwargs
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state


def create_app(settings: TaskQSettings) -> FastAPI:
    tq = TaskQ(settings=settings)
    bundle = create_router(
        client=tq,
        settings=settings,
        auth_dependency=require_operator,
        base_path=ADMIN_BASE_PATH,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        render_pool = None
        stream_pool = None
        try:
            await tq.open()
            render_pool = await asyncpg.create_pool(
                str(settings.resolved_pg_dsn_direct),
                **pool_lifecycle_kwargs(settings),
                **pool_size_kwargs(1, 4, min_size=0),
            )
            stream_pool = await asyncpg.create_pool(
                str(settings.resolved_pg_dsn_direct),
                **pool_lifecycle_kwargs(settings),
                **pool_size_kwargs(1, settings.admin_max_sse_connections, min_size=0),
            )
            setup_admin_state(app, bundle, pg_pool=render_pool, stream_pool=stream_pool)
            yield
        finally:
            try:
                await tq.close()
            finally:
                try:
                    if stream_pool is not None:
                        await close_pool_bounded(stream_pool)
                finally:
                    if render_pool is not None:
                        await close_pool_bounded(render_pool)
                    teardown_admin_state(app)

    app = FastAPI(lifespan=lifespan)
    app.include_router(bundle.router, prefix=ADMIN_BASE_PATH)
    return app
```

The client still owns the outage. `tq.close()` turns the admin into branded
503 pages even while the render pool is open, and `tq.open()` restores
service without rewiring. Credential rotation splits by owner:
`tq.reload_credentials()` rotates the client's pool and Redis handle, while
a host-owned render pool is replaced by assigning `app.state.taskq_pg_pool`
(a later repeated `setup_admin_state(app, bundle)` adopts it). To retire
that override, assign `None`.

## Choose the Redis behavior

`TaskQ(settings=settings)` takes the Redis URL from the settings object.
Three cases need an explicit decision:

- **Postgres only.** Pass `enable_redis=False`. The client carries no
  broker, `redis_configured` is `False`, and `redis_client` is `None` while
  open. Combining this with `redis_url=`, `redis_client=`, `redis_factory=`,
  `redis_provider=`, or `redis_protocol=` raises `ValueError`.
- **Rotating credentials.** Pass `redis_provider=provider` with the URL. The
  client owns the Redis client the provider builds and swaps it on
  `tq.reload_credentials()`. Close the provider yourself.
- **Deferred connection.** A custom `redis_factory` that returns a dialing
  client (single connection or cluster) works with `lazy_redis_open=True`:
  `open()` skips the eager `initialize()` and the first command connects.
  `tq.ping_redis()` is the readiness check.

```python no-exec - needs an AAD or Vault provider plus live PostgreSQL and Redis
import redis.asyncio as redis_async

from taskq import TaskQ
from taskq.aad import EntraIdProvider
from taskq.settings import TaskQSettings

settings = TaskQSettings.load()
provider = EntraIdProvider()
try:
    redis_url = str(settings.redis_url) if settings.redis_url else None
    tq = TaskQ(
        settings=settings,
        pg_provider=provider,
        redis_url=redis_url,
        redis_provider=provider if redis_url else None,
    )
    try:
        await tq.open()
        # ...serve...
    finally:
        await tq.close()
finally:
    await provider.aclose()

# A Postgres-only app can share the same settings object:
postgres_only = TaskQ(settings=settings, enable_redis=False)


async def make_single_connection_redis() -> redis_async.Redis:
    return redis_async.Redis.from_url(str(settings.redis_url), single_connection_client=True)


lazy_dialing = TaskQ(
    settings=settings,
    redis_factory=make_single_connection_redis,
    lazy_redis_open=True,
)
```

## Read the client through one typed dependency

Your routes should depend on the `TaskQClient` protocol, not on `TaskQ`.
Lifecycle and transport handles (`open`, `pg_pool`, streams) stay outside
the protocol, and your routes do not own them.

```python no-exec - fragment, names bound by an earlier example
from fastapi import Request

from taskq import TaskQClient


def get_tq(request: Request) -> TaskQClient:
    return request.app.state.tq
```

Routes then take `tq: TaskQClient = Depends(get_tq)`, and an in-memory client
drops in with no other wiring.

Passing `auth_dependency` to `/admin` and `/progress` does not guard your own
router. Attach your deployment's authentication dependency and check job
ownership before returning status, results, or cancelling a job:

```python no-exec - fragment, host auth helpers live in your app
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status

from myapp.auth import CurrentUser, require_user
from taskq import JobId, TaskQClient

router = APIRouter(dependencies=[Depends(require_user)])


@router.get("/jobs/{job_id}")
async def read_job(
    job_id: UUID,
    user: CurrentUser,
    tq: TaskQClient = Depends(get_tq),
) -> dict[str, object]:
    row = await tq.get_row(JobId(job_id))
    if row is None or row.metadata.get("tenant") != user.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    return {"job_id": str(job_id), "status": row.status, "result": row.result}
```

Dependency overrides stop at your routes. An admin bundle completed at
construction time already holds a real PostgreSQL-backed client, so
`app.dependency_overrides[get_tq]` does not change it. Test the admin and
progress mounts against real PostgreSQL; swap only your own client in the
hermetic tier.

## Unit tests without Docker

The factory dials nothing, so build the app and override the one dependency
your routes read. Do not enter the production lifespan here: `ASGITransport`
does not run lifespans anyway, and the overridden client is the only resource
these routes need.

```python
import asyncio
from datetime import UTC, datetime, timedelta

import httpx

from examples.fastapi_app.actors import ItemPayload, process_item
from examples.fastapi_app.main import create_app
from examples.fastapi_app.routes import get_tq
from taskq import FakeClock
from taskq.client import JobsClient
from taskq.testing.in_memory import InMemoryBackend


async def main() -> None:
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    app = create_app()
    app.dependency_overrides[get_tq] = lambda: client

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            created = await http.post("/jobs", json={"name": "widget", "steps": 1})
            assert created.status_code == 201
            job_id = created.json()["job_id"]

            runs_at = clock.now() + timedelta(seconds=30)
            scheduled = await client.enqueue(
                process_item, ItemPayload(name="later", steps=1), scheduled_at=runs_at
            )
            assert (await http.get(f"/jobs/{scheduled.job_id}")).json()["status"] == "scheduled"

            backend.register_stub(
                process_item,
                lambda payload, job_ctx: {
                    "name": payload["name"],
                    "steps_completed": payload["steps"],
                },
            )
            await backend.run_until_drained()

            # run_until_drained advances the FakeClock to the earliest
            # scheduled_at, so the test needs no sleeps.
            assert clock.now() == runs_at
            assert (await http.get(f"/jobs/{job_id}")).json() == {
                "job_id": job_id,
                "status": "succeeded",
                "result": {"name": "widget", "steps_completed": 1},
            }
    finally:
        app.dependency_overrides.pop(get_tq, None)


asyncio.run(main())
```

`InMemoryBackend`, `register_stub`, `FakeClock`, and `run_until_drained` are
documented in [Testing](testing.md).

## Integration tests against real PostgreSQL

The integration tier drives the production lifespan: settings load, the
client opens, the LISTEN pool and both mounts bind, and a real worker runs
what the HTTP API enqueues. Give each test a freshly cloned, migrated
database.

```python no-exec - needs Docker, a template-cloned database, and live Redis
import pytest

from examples.fastapi_app.main import create_app


@pytest.fixture
async def example_app(dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("TASKQ_PG_DSN", dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "taskq")
    monkeypatch.setenv("TASKQ_REDIS_URL", redis_url)
    monkeypatch.setenv("TASKQ_DEMO_AUTH_TOKEN", "test-operator-token")
    monkeypatch.setenv("TASKQ_QUEUES", "examples")
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")

    app = create_app()
    async with app.router.lifespan_context(app):
        yield app
```

Start a live worker beside the app as a background task and wait for its
readiness event. Use `unique_health_sock_path` so parallel test workers do
not collide on the default `/tmp/taskq_health.sock`.

```python no-exec - needs the fixture above
import asyncio

import httpx

from examples.fastapi_app.actors import process_item
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.health import unique_health_sock_path
from taskq.worker.run import worker_main_async


async def test_http_enqueue_runs_on_a_live_worker(example_app) -> None:
    worker_settings = WorkerSettings.load_with_overrides(
        {"health_socket_path": unique_health_sock_path("fastapi_example")}
    )
    ready = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            worker_settings,
            actor_registry={"process_item": process_item},
            cron_registry=[],
            ready_event=ready,
        )
    )
    ready_waiter = asyncio.create_task(ready.wait())
    try:
        done, _ = await asyncio.wait(
            {ready_waiter, worker}, timeout=60.0, return_when=asyncio.FIRST_COMPLETED
        )
        if not ready.is_set():
            if worker.done():
                worker.result()
            raise AssertionError("the worker did not signal readiness within 60s")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=example_app), base_url="http://test"
        ) as http:
            created = await http.post("/jobs", json={"name": "widget", "steps": 1})
            assert created.status_code == 201
            job_id = created.json()["job_id"]

            async def succeeded() -> bool:
                read = await http.get(f"/jobs/{job_id}")
                return bool(read.json()["status"] == "succeeded")

            await wait_for_condition(succeeded, description="the job to succeed", timeout=60.0)
            assert (await http.get(f"/jobs/{job_id}")).json()["result"] == {
                "name": "widget",
                "steps_completed": 1,
            }
    finally:
        ready_waiter.cancel()
        worker.cancel()
        await asyncio.gather(ready_waiter, worker, return_exceptions=True)
```

Keep the worker's lifetime inside the test body. A worker left running across
the call boundary keeps creating waiter tasks that the suite's leaked-task
guard reports.

The admin's CSRF gate is separate from the actions gate. The mount sets the
`taskq_csrf_token` cookie only on a `2xx` GET. A POST without the form token
is refused with `403`:

```python no-exec - needs the fixture above and a pending job
import httpx


async def test_admin_mutation_requires_a_csrf_token(example_app) -> None:
    headers = {"Authorization": "Bearer test-operator-token"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=example_app),
        base_url="http://test",
        follow_redirects=False,
    ) as http:
        created = await http.post("/jobs", json={"steps": 1})
        job_id = created.json()["job_id"]
        cancel_url = f"/admin/jobs/{job_id}/cancel"

        page = await http.get("/admin/jobs", headers=headers)
        assert page.status_code == 200
        csrf_token = page.cookies["taskq_csrf_token"]

        refused = await http.post(cancel_url, headers=headers)
        assert refused.status_code == 403

        applied = await http.post(cancel_url, headers=headers, data={"csrf_token": csrf_token})
        assert applied.status_code == 303
        assert (await http.get(f"/jobs/{job_id}")).json()["status"] == "cancelled"
```

`authorize_job` runs before the progress router subscribes to Redis or takes
an SSE slot. Foreign and missing jobs both answer `403`, so the endpoint does
not reveal whether a job exists:

```python no-exec - needs the fixture above
import httpx

from examples.fastapi_app.access import DEMO_TENANT
from examples.fastapi_app.actors import ItemPayload, process_item


async def test_progress_authorize_job_refuses_a_foreign_tenant(example_app) -> None:
    tq = example_app.state.tq
    owned = await tq.enqueue(
        process_item, ItemPayload(name="owned"), metadata={"tenant": DEMO_TENANT}
    )
    foreign = await tq.enqueue(
        process_item, ItemPayload(name="foreign"), metadata={"tenant": "tenant-b"}
    )

    headers = {"Authorization": "Bearer test-operator-token"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=example_app), base_url="http://test"
    ) as http:
        allowed = await http.get(f"/progress/api/job/{owned.job_id}/state", headers=headers)
        assert allowed.status_code == 200

        denied = await http.get(f"/progress/api/job/{foreign.job_id}/state", headers=headers)
        assert denied.status_code == 403
        assert denied.json() == {"detail": "job not authorized"}
```

## Lifespan and `ASGITransport` caveats

`httpx.ASGITransport` drives the app directly and does not run the lifespan.

- In the unit tier, do not enter the production lifespan; the routes take
  their client from the override. In the integration tier, enter it with
  `async with app.router.lifespan_context(app):` before making requests.
  `TestClient` does this for synchronous tests.
- `ASGITransport` buffers the response body. A terminating SSE stream can be
  read through it:

```python no-exec - needs the fixture above and a finished job
import httpx


async def test_terminal_progress_stream_closes_under_asgi_transport(
    example_app, job_id: str
) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=example_app), base_url="http://test"
    ) as http:
        response = await http.get(
            f"/progress/api/job/{job_id}/progress/stream",
            headers={"Authorization": "Bearer test-operator-token"},
        )
        assert "event: terminal" in response.text
        assert "event: done" in response.text
```

A live, non-terminating stream never ends, so a buffered transport waits
forever. For that case, drive the ASGI scope yourself: send the `http`
scope, read `http.response.body` messages as they arrive, and disconnect on
a bounded condition. The disconnect exercises the generator's unsubscribe
and SSE slot release.

## Checklist before shipping

- The factory performs no I/O. Every connection opens in the lifespan and
  closes in its `finally`.
- `teardown_admin_state(app)` is last, synchronous, and paired with
  `setup_admin_state`.
- Both router mounts receive `auth_dependency`, or their `*_require_auth`
  setting is an explicit, reviewed decision.
- Your own job routes enforce host authentication and per-job ownership on
  enqueue, read, and cancel.
- The dedicated `stream_pool` uses the direct DSN, is sized with
  `pool_size_kwargs` and `pool_lifecycle_kwargs`, and closes with a bounded
  timeout after `tq.close()`.
- Unit tests override only `get_tq` and never enter the production lifespan.
- Integration tests use a disposable migrated database, an isolated health
  socket path, and bounded condition waits instead of sleeps.
