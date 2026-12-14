# FastAPI Integration

This guide owns the cross-cutting part of running TaskQ inside a FastAPI
application: the app factory and lifespan that own the client, the admin mount
and the progress bridge, the one typed dependency your routes read their client
through, and the two testing tiers that prove it all. The deep reference for
each mounted surface lives elsewhere and is linked, not repeated:

- [Admin UI](admin-ui.md#create_router-embedding-in-your-own-fastapi-app) — every
  `create_router()` parameter, the served route table, CSRF primitives.
- [Progress & Streaming](progress.md#mounting-the-router) — the progress
  router's parameters, SSE/ETag semantics, per-job authorization.
- [Testing](testing.md#typing-the-injected-client) — `InMemoryBackend`,
  `FakeClock`, `run_until_drained`, fixtures and template databases.
- [SSO / SAML](sso.md#mounting-into-an-existing-fastapi-app) — real
  OIDC/SAML session auth.

The runnable version of everything below is `examples/fastapi_app/`; its tests
are the executable form of the two tiers.

## The app factory and its lifespan

Build the application in a factory, never as a module-level `FastAPI()`. The
factory performs no I/O; the lifespan owns every resource that dials out. That
split is what makes the app importable and testable without a database.

```python no-exec — needs live PostgreSQL and Redis, plus the host's own auth and ownership checks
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

    # `settings=` is the whole connection story: the client resolves the
    # pooled DSN, the schema, and the Redis URL from this one object.
    tq = TaskQ(settings=settings)
    stream_pool: asyncpg.Pool | None = None
    try:
        await tq.open()
        app.state.tq = tq

        # Long-lived LISTEN connections never traverse a transaction-mode
        # pooler, so the dedicated pool dials the direct DSN. Its `max_size`
        # is the dedicated LISTEN budget; `init_size=1, min_size=0` validates
        # the endpoint at startup without pinning idle connections, and
        # `pool_lifecycle_kwargs` forwards connect timeout and idle recycling.
        # TaskQ never closes this pool: it belongs to this app.
        stream_pool = await asyncpg.create_pool(
            str(settings.resolved_pg_dsn_direct),
            **pool_lifecycle_kwargs(settings),
            **pool_size_kwargs(1, settings.admin_max_sse_connections, min_size=0),
        )
        assert stream_pool is not None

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
        routers_mounted = getattr(app.state, "taskq_example_routers_mounted", False)
        progress_router = None
        if not routers_mounted:
            progress_router = create_progress_router(
                resolve_pg_pool=resolve_pg_pool,
                resolve_redis_client=resolve_redis_client,
                settings=settings,
                auth_dependency=require_operator,
                authorize_job=authorize_tenant_job,
            )
        setup_admin_state(app, bundle)
        if progress_router is not None:
            app.include_router(bundle.router, prefix=ADMIN_BASE_PATH)
            app.include_router(progress_router, prefix="/progress")
            app.state.taskq_example_routers_mounted = True
        yield
    finally:
        # Close the client first so active admin LISTEN feeds observe shutdown
        # and release their `stream_pool` checkouts before the stream pool
        # drains under a bounded timeout. Teardown is last: it releases the
        # admin's references to these live handles, and it is synchronous and
        # safe even if setup never ran.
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

Points that are easy to get wrong:

- **`client=` is the whole admin lifecycle.** `create_router(client=tq, ...)`
  inherits the client's schema and serves admin reads and mutations from its
  live pool, backend, and Redis client. It reads only `client.schema` at
  construction, so building the bundle before `tq.open()` is supported; the
  client must be open by `setup_admin_state()`. Passing `pg_pool=` alongside
  it is the supported primary-pool override described below; `backend=` and
  `redis_client=` stay refused because the client owns them.
- **`setup_admin_state(app, bundle)` is the readiness boundary.** It fails fast
  when nothing is bound, publishes the `taskq_*` state keys, and installs the
  admin error handlers. The complete key inventory is in
  [Host `app.state` isolation](admin-ui.md#host-appstate-isolation-and-openapi-hygiene).
- **Size and close the dedicated `stream_pool` deliberately.** A dedicated
  `stream_pool`'s `max_size` is the admin's LISTEN budget — passing
  `pool_size_kwargs(1, settings.admin_max_sse_connections, min_size=0)` and
  `pool_lifecycle_kwargs(settings)` aligns the pool ceiling with
  `TASKQ_ADMIN_MAX_SSE_CONNECTIONS`, avoids asyncpg's default 10-connection
  floor/cap, and honors `TASKQ_PG_CONNECT_TIMEOUT` and idle recycling without
  passing a duplicate `timeout=` keyword. On shutdown, close `tq` first so live
  admin LISTEN streams observe shutdown and release their checkouts, then close
  `stream_pool` with a bounded timeout and `terminate()` fallback so a stuck
  stream or unreachable PostgreSQL cannot hang process exit.
- **`teardown_admin_state(app)` is synchronous.** Never `await` it. Pair it
  with setup in the lifespan's `finally`, after your own pools and client
  close; it removes the state keys and restores exception dispatch without
  closing anything the host owns. See
  [`teardown_admin_state()`](admin-ui.md#teardown_admin_state-lifespan-shutdown).
- **Register the mounts once per app, not once per lifespan.** A host or test
  can enter the same app's lifespan again with fresh resources. The standalone
  progress router's `resolve_pg_pool` / `resolve_redis_client` callbacks read
  the current client on each request; capturing `tq.pg_pool` directly would
  leave its first routes using a closed pool after a restart. The admin bundle
  is rebuilt and set up each lifespan, while its routes stay registered once.
- **A request-only resolver follows an active rotation.** Both callbacks above
  take exactly `request: Request`, which is the shape the progress router can
  re-invoke after the response has started. An already-open stream re-reads
  them before every broker read (Redis) and every tree reconciliation read
  (PostgreSQL), so `TaskQ.reload_credentials()` moves a live stream onto the
  replacement resources. A resolver with a nested `Depends`, a yield body, an
  injected header, or extra parameters keeps the handle its request resolved
  instead; see [What follows a credential rotation](progress.md#what-follows-a-credential-rotation).
- **An app that holds one `TaskQ` client should pass `client=tq`** to
  `create_progress_router` instead of the two callbacks above. The client
  supplies its live pool, Redis client, readiness check, and schema, which is
  the same rotation behavior with less wiring. The callbacks remain the right
  shape when the app builds its client per lifespan or owns the pool outside
  the client. See
  [Serving from a live `TaskQ` client](progress.md#serving-from-a-live-taskq-client).
- **The admin mount already carries a progress router** at
  `{base_path}/jobs` (`/admin/jobs/api/job/{job_id}/progress/stream`). Mount
  the standalone progress router separately only when your own users need
  per-job progress outside the admin, as above.
- **Auth gates fail closed outside dev.** Both factories raise `RuntimeError`
  when `auth_dependency` is omitted in a non-dev environment unless the
  matching `*_require_auth` setting is explicitly disabled. Pass the host's
  dependency from day one — see
  [Fail-closed by default](admin-ui.md#fail-closed-by-default) and the
  progress router's [fail-closed error contract](progress.md#fail-closed-error-contract).
- **Programmatic settings.** `settings=` on all three surfaces (the client and
  both router factories) accepts a loaded `TaskQSettings` and performs zero
  environment or `.env` reads. That is the seam for a process that serves
  several apps, or cannot configure itself through global environment
  variables — see [Programmatic settings injection](admin-ui.md#programmatic-settings-injection).

## A dedicated admin render pool beside the client

When the admin's page traffic would compete with the application's own job
load on the client's pool, give the admin its own pool. Backend-mediated
mutations other than operator snooze (job cancel/retry, bulk cancel, schedule
run-now, dead-letter redrive/discard) run through the client's pool. Snooze instead runs
its one caller-supplied-connection transaction on `pg_pool=` so the job row,
event, and audit commit together. The override serves every admin read
(pages, `/dead-letters`, nested progress, workflow polls), pool-mediated
mutations, audit rows, cancel-event folds, and the shared SAML replay store,
so it must be read-write on the same database and schema as the client. The
client keeps the schema, the lifecycle, and the rotating Redis handle.

```python no-exec — needs live PostgreSQL and Redis; reuses close_pool_bounded and require_operator from the fences above
import asyncpg
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from taskq import TaskQ
from taskq.connections import pool_lifecycle_kwargs, pool_size_kwargs
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state


def create_app(settings: TaskQSettings) -> FastAPI:
    # The already-loaded settings keep the factory itself free of I/O.
    tq = TaskQ(settings=settings)
    # Built before the pools exist, so the routes are registered once per app
    # and the lifespan's readiness call binds the live client and host pools.
    bundle = create_router(
        client=tq,
        settings=settings,
        auth_dependency=require_operator,
        base_path=ADMIN_BASE_PATH,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        render_pool = stream_pool = None
        try:
            await tq.open()
            # Page-render capacity, sized to your admin concurrency; the admin's
            # pools dial the direct DSN so long-lived sessions never traverse a
            # transaction pooler.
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
            assert render_pool is not None
            assert stream_pool is not None

            setup_admin_state(app, bundle, pg_pool=render_pool, stream_pool=stream_pool)
            yield
        finally:
            # Shutdown order: the client first (its close ends active admin LISTEN
            # streams and returns their stream-pool connections), then the host
            # pools under a bounded close, then the synchronous admin teardown.
            try:
                await tq.close()
            finally:
                try:
                    try:
                        if stream_pool is not None:
                            await close_pool_bounded(stream_pool)
                    finally:
                        if render_pool is not None:
                            await close_pool_bounded(render_pool)
                finally:
                    teardown_admin_state(app)

    app = FastAPI(lifespan=lifespan)
    app.include_router(bundle.router, prefix=ADMIN_BASE_PATH)
    return app
```

- **The client still owns the outage.** `tq.close()` fails the whole admin
  surface closed (branded 503 pages, `postgres_unavailable` on the JSON routes,
  active streams ended) even while `render_pool` is open, and `await tq.open()`
  restores service with no re-wiring. TaskQ never closes either host pool.
- **Rotation and retirement split by owner.** `tq.reload_credentials()` rotates
  the client's pool and Redis handle; a host that rotates its render credential
  does so on its own schedule by assigning `app.state.taskq_pg_pool` (a later
  repeated `setup_admin_state(app, bundle)` adopts it), and `taskq_stream_pool`
  for the LISTEN pool. Passing `pg_pool=None` to a repeated `setup_admin_state()`
  is omission (keeping the active override), not retirement; assign
  `app.state.taskq_pg_pool = None` (or install a rebuilt bundle) to retire the
  override and fall back to the client's pool.
- **Aliases stay in the shared mode they describe.** `pg_pool=tq.pg_pool`
  normalizes to no override, and `stream_pool=render_pool` normalizes to shared
  LISTEN mode under the override. Naming the client's pool as `stream_pool`
  beside a distinct `pg_pool` raises `ValueError` at readiness.

## Redis: opt out, or let the client own the credential

`TaskQ(settings=settings)` takes the Redis URL from that settings object. Three
deployments need one more decision:

- **No Redis (Postgres-only).** Pass `enable_redis=False`. The client then
  carries no broker at all - `redis_configured` is `False`, `redis_client` is
  `None` while open (raising `ClientNotOpenError` before open and after close),
  and a `TASKQ_REDIS_URL` the shared settings (or the environment)
  happen to carry is ignored, without mutating those settings. Combining the
  opt-out with an explicit `redis_url`, `redis_client`, `redis_factory`,
  `redis_provider` or `redis_protocol` raises `ValueError`: the two contradict
  each other. Guard optional Redis with `if tq.redis_configured:` rather than
  catching the `RuntimeError` `ping_redis()` raises when it is unconfigured.
- **Rotating Redis credentials (Entra ID, Vault, and similar).** Pass
  `redis_provider=provider` alongside the URL. The client owns the Redis
  client the provider's factory builds, closes it with `tq.close()`, and swaps
  it with the pool on `tq.reload_credentials()`. Nothing hand-built belongs in
  the lifespan; the provider itself stays yours to close. See
  [Redis credentials on the client](managed-identities.md#redis-credentials-on-the-client).
- **Deferring a dialing `redis_factory` at startup.** By default `open()` calls
  `initialize()` on the owned Redis client. TaskQ-built pooled clients
  (`redis_url`, a supplied `settings` URL, or `redis_provider`) already connect
  on first command because `redis-py`'s pooled `Redis.initialize()` is a no-op,
  so a successful `open()` is never itself proof of Redis readiness (call
  `tq.ping_redis()` for readiness checks). When a custom `redis_factory` returns
  a dialing client such as a single-connection client
  (`single_connection_client=True`) or a cluster and the API must start while
  Redis is unreachable, pass `lazy_redis_open=True`: `open()` skips the eager
  `initialize()`, the first broker command connects, and `tq.ping_redis()`
  reports an outage without closing or replacing the handle. The flag is
  accepted for every owned shape (`redis_url`, a supplied `settings` URL,
  `redis_factory`, or `redis_provider`) and raises `ValueError` beside
  `redis_client=` or `enable_redis=False`. A factory call (and any
  `redis_provider` credential preflight) still runs at `open()`, and
  `reload_credentials()` always initializes replacement clients eagerly.

```python no-exec - needs an AAD/Vault provider and live PostgreSQL and Redis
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
        redis_url=redis_url,  # the endpoint the provider authenticates to
        redis_provider=provider if redis_url else None,
    )
    try:
        await tq.open()
        # ...serve...
    finally:
        await tq.close()
finally:
    await provider.aclose()

# A Postgres-only app sharing the same settings object opts out instead:
postgres_only = TaskQ(settings=settings, enable_redis=False)


# A custom dialing factory (single-connection client or cluster) that defers
# its eager initialize() until first command:
async def make_single_connection_redis() -> redis_async.Redis:
    return redis_async.Redis.from_url(str(settings.redis_url), single_connection_client=True)


lazy_dialing = TaskQ(
    settings=settings,
    redis_factory=make_single_connection_redis,
    lazy_redis_open=True,
)
```

## One typed client for your application's routes

Your application's own routes should depend on the structural `TaskQClient`
protocol, read through a single accessor. Not `TaskQ`: lifecycle and transport
handles (`open`, `pg_pool`, `stream`) are deliberately outside the protocol, and
the app's routes do not own them.

```python no-exec — fragment, names bound by an earlier fence
from fastapi import Request

from taskq import TaskQClient


def get_tq(request: Request) -> TaskQClient:
    """The one accessor every application route reads its client through."""
    return request.app.state.tq
```

Routes then take `tq: TaskQClient = Depends(get_tq)`, and an in-memory client
drops in with no further wiring.

**Protect your application's own job routes.** Passing `auth_dependency` to the
`/admin` and `/progress` mounts does not guard your own `APIRouter`. Attach
your deployment's authentication dependency to the application router and
enforce per-job ownership checks before returning status/results or cancelling
a job (the runnable demo in `examples/fastapi_app/` leaves `/jobs` open only
for interactive walkthroughs, as disclosed in `examples/fastapi_app/README.md`):

```python no-exec — fragment, host auth and ownership helpers live in your app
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

Why the override seam stops at your routes: `app.dependency_overrides[get_tq]`
replaces what your handlers read, but an admin bundle was completed at
construction time with a real Postgres-backed `TaskQ` — its pool, backend, and
Redis client come from that client, not from your dependency. Exercise the
admin and progress mounts in the real-PostgreSQL tier below; swap only your
own client in the hermetic tier.

## Hermetic unit tests: no Docker, no PostgreSQL, no sleeps

The factory dials nothing, so build the production app and override the one
dependency your routes read. The app's lifespan is the production PostgreSQL
stack; do not enter it here — `httpx.ASGITransport` never runs a lifespan on its
own, and the overridden client is the only resource these routes need.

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
                lambda payload, ctx: {
                    "name": payload["name"],
                    "steps_completed": payload["steps"],
                },
            )
            await backend.run_until_drained()

            # run_until_drained advances the FakeClock to the earliest
            # scheduled_at: the schedule folds into the test with zero sleeps.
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
documented in [Testing](testing.md#fakeclock). Here `pop` restores the newly
built app's empty baseline without erasing unrelated overrides. If a shared app
already has a `get_tq` override, save and restore that entry instead.

## Real-PostgreSQL integration tests

The integration tier drives the production lifespan: settings load, `TaskQ`
opens, the dedicated LISTEN pool and both mounts bind, and a real worker runs
what the HTTP API enqueues. Give each test a freshly cloned, migrated database
(the template-database recipe in
[Testing](testing.md#postgresql-template-databases)) and enter the lifespan
explicitly.

```python no-exec — needs Docker: a template-cloned database and a live Redis
import pytest

from examples.fastapi_app.main import create_app


@pytest.fixture
async def example_app(dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch):
    """The production app over a disposable migrated database and a live Redis."""
    monkeypatch.setenv("TASKQ_PG_DSN", dsn)  # this test's template clone
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "taskq")
    monkeypatch.setenv("TASKQ_REDIS_URL", redis_url)
    monkeypatch.setenv("TASKQ_DEMO_AUTH_TOKEN", "test-operator-token")
    monkeypatch.setenv("TASKQ_QUEUES", "examples")
    # Enable admin mutations and allow non-Secure CSRF cookies over plain http.
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")

    app = create_app()
    async with app.router.lifespan_context(app):
        yield app
```

**A live worker beside the app.** Start it as a background task on the same
loop and wait for `ready_event` with `FIRST_COMPLETED` over the event and the
task, so a boot that raises surfaces its own exception instead of parking the
test until the timeout. Mint a unique health socket path with
`unique_health_sock_path` so parallel `pytest -n` workers never collide on the
default `/tmp/taskq_health.sock` (see
[Health-socket isolation under xdist](testing.md#health-socket-isolation-under-xdist)).

```python no-exec — needs the fixtures from the harness above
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
                worker.result()  # re-raises a failed boot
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
the call boundary keeps minting waiter tasks, which the suite's leaked-task
guard cannot distinguish from a test leak.

**The admin's auth and CSRF gate.** The mount mints the `taskq_csrf_token`
cookie only on a `2xx` GET (an error page or redirect carries no form to
submit). The missing-form-token `403` is the CSRF gate, not the actions gate:
`require_actions_enabled` runs first and answers its own distinct `403`, which
is why `TASKQ_ADMIN_ACTIONS_ENABLED=true` belongs in the fixture above.

```python no-exec — needs the harness above and a pending job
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
        assert refused.status_code == 403  # no form token

        applied = await http.post(cancel_url, headers=headers, data={"csrf_token": csrf_token})
        assert applied.status_code == 303
        assert (await http.get(f"/jobs/{job_id}")).json()["status"] == "cancelled"
```

**Per-job authorization.** `authorize_job` runs before the router's own Redis
subscription, SSE-slot acquisition, or snapshot query. The example's hook reads
the job through the app client to make its decision; foreign and missing jobs
both answer `403`, without revealing whether the job exists. The example pins
the tenant server-side, so a caller cannot name a tenant it does not own.

```python no-exec — needs the harness above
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

The hook's contract (timeout bound, `404` versus `403`, mid-stream rechecks) is
[Per-job authorization](progress.md#per-job-authorization-multi-tenant); the
recheck cadence is [heartbeat-bounded](progress.md#heartbeat-bounded-mid-stream-rechecks).

## ASGI lifespan and `ASGITransport` caveats

`httpx.ASGITransport` drives the app directly and **does not run the lifespan**.
Two consequences:

- In the hermetic tier, do not enter the production lifespan: it is the
  PostgreSQL stack, and the routes under test take their client from the
  override. In the integration tier, enter it explicitly
  (`async with app.router.lifespan_context(app):`) before making requests.
  `TestClient`'s context manager does this for synchronous tests.
- `ASGITransport` **buffers the response body**. A terminating SSE stream — a
  terminal job's progress stream, which emits `terminal` and `done` and then
  closes — can be read straight through it:

```python no-exec — needs the harness above and a finished job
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

A **live, non-terminating** stream never ends on its own, so a buffered
transport waits forever. Drive the ASGI scope yourself for that case: send the
`http` scope, read `http.response.body` messages as they arrive, and disconnect
on a bounded condition (the first frame, or a `hold_until` deadline). The
disconnect ends the stream and exercises the generator's unsubscribe and
SSE-slot release paths.

## Checklist before shipping

- The factory performs no I/O; every connection is opened in the lifespan and
  closed (or handed back) in its `finally`.
- `teardown_admin_state(app)` is last, synchronous, and paired with
  `setup_admin_state`.
- Both router mounts receive `auth_dependency` (or their fail-closed
  `*_require_auth` setting is an explicit, reviewed decision).
- Your application's own job routes enforce host authentication and per-job
  ownership checks on every enqueue, read, and cancel endpoint (the runnable
  demo in `examples/fastapi_app/` leaves `/jobs` open only for interactive
  walkthroughs, as disclosed in `examples/fastapi_app/README.md`).
- The dedicated `stream_pool` dials the direct DSN, sizes `max_size` to your
  dedicated LISTEN budget via `pool_size_kwargs` / `pool_lifecycle_kwargs`, and
  closes with a bounded timeout (with `terminate()` fallback) after `tq.close()`.
  A host `pg_pool=` render pool beside the client follows the same sizing and
  closes in the same shutdown step, after the client and before teardown.
- Unit tests override only `get_tq` and never enter the production lifespan.
- Integration tests use a disposable migrated database, a live worker with an
  isolated health socket path, and bounded condition-waits instead of sleeps.
