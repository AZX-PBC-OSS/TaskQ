# Admin UI configuration and embedding

This page covers the parts of the admin UI that change how it behaves rather
than what it shows: write actions, CSRF, dedicated connection pools, mounting
under a path or sub-application, content security, and programmatic settings.

For the quick start, the views, and authentication, see
[Admin UI](../admin-ui.md). For run review, decisions, actor lineage, and the
standalone JSON API, see
[Run review, decisions, and actor lineage](../run-review-and-lineage.md).

## Enabling write actions

The admin is read-only until you opt in. Each write surface has its own
switch:

| Setting | Default | Enables |
|---|---|---|
| `TASKQ_ADMIN_ACTIONS_ENABLED` | `false` | job cancel, retry, snooze, bulk cancel, schedule run-now, dead-letter discard, queue pause/resume, queue caps, actor deregister |
| `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET` | `false` | rate-limit bucket reset |
| `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` | `false` | dead-letter redrive |
| `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` | `false` | the review-then-cancel bulk flow |

The checks run before CSRF, so a deployment that never opted in answers `403`
naming the setting rather than a token error. Buttons are not rendered when the
deployment cannot serve them.

The workflow run page's manual JSON override and Fork action requires both
`TASKQ_ADMIN_ACTIONS_ENABLED` and a mounted `workflow_app`. With actions
disabled the route answers `403`; with actions enabled but no `workflow_app` it
answers `501`, and the node panel hides the control in either case.

The standalone `taskq ui serve` command builds one `PostgresBackend` over its
admin pool when actions are enabled, so all backend-mediated routes work there.
An embedded mount gets them when you pass `backend=` or `client=`. A mount with
actions enabled but no backend answers `503 Backend not configured for admin
operations`.

Backend-mediated means job cancel, retry, bulk cancel, schedule run-now, and
dead-letter redrive/discard. Snooze runs its transaction on the admin pool so
the job row, event, and audit row commit together. Queue, schedule, and actor
mutations use the pool directly.

The backend resolves the live pool from `app.state.taskq_pg_pool` when it runs,
so a credential rotation is followed without rebuilding the backend.

## CSRF and extra form fields

Every admin mutation uses a synchronizer token:

- A successful `GET` for a page sets the `taskq_csrf_token` cookie and exposes
  the same value to templates through `get_csrf_token`.
- A `POST` handler declares `validate_csrf`, which compares the cookie against
  the submitted `csrf_token` form field.
- A missing or mismatched pair is refused with `403`.
- `validate_csrf` is CSRF protection only. Authentication stays with
  `auth_dependency`.

The cookie is `HttpOnly`, `SameSite=Strict`, and `Secure` according to
`TASKQ_ADMIN_UI_SECURE_COOKIES`.

### Host form fields on the bulk forms

Three routes reject any form field they do not declare: `POST
/jobs/bulk-cancel`, `POST /dead-letters/redrive`, and `POST
/dead-letters/discard`. If your host page submits an extra hidden field, for
example a session-bound token, declare its name:

```python no-exec - needs the host pool and auth dependency
bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_operator,
    base_path="/admin",
    extra_form_fields=("host_csrf_token",),
)
```

What the declaration does:

- It widens what a submission may carry, never what TaskQ checks. Your token
  does not replace `csrf_token`.
- The extra field's value is ignored: it is not parsed into a target, rendered,
  logged, or written to the audit row.
- The name appears in the `accepted:` list of an unknown-field `400`, so typos
  stay clear.

The router snapshots the names at construction. A bare string, a non-string
entry, or a name with whitespace or control characters raises an error at
construction. Prefer a host-namespaced name so a future TaskQ field cannot
collide.

### Custom CSRF-protected routes

`get_csrf_token` and `validate_csrf` are public. Register custom routes on
`bundle.router` before mounting it when the bundle comes from `create_router()`.
A bundle from `AdminBlueprint.bind()` shares a frozen router, so register
independent host routes on a separate `APIRouter` and mount that alongside the
admin router instead. Use `create_router()` when a custom route needs the
admin's own authentication, framing, and CSRF-cookie policy; a separate router
uses the host's policy instead.

```python no-exec - needs a live pool and a running server
from contextlib import asynccontextmanager
from html import escape

import asyncpg
import uvicorn
from fastapi import Depends, FastAPI
from fastapi.responses import HTMLResponse, PlainTextResponse

from taskq.web.admin import (
    create_router,
    get_csrf_token,
    setup_admin_state,
    teardown_admin_state,
    validate_csrf,
)

bundle = create_router(
    base_path="/admin",
    auth_dependency=None,  # dev only; pass a dependency outside dev
)


@bundle.router.get("/broadcast")
def broadcast_form(token=Depends(get_csrf_token)) -> HTMLResponse:
    return HTMLResponse(
        '<form method="post" action="/admin/broadcast">'
        f'<input type="hidden" name="csrf_token" value="{escape(token)}">'
        '<label for="broadcast-message">Message</label>'
        '<input id="broadcast-message" name="message">'
        '<button type="submit">Announce</button></form>'
    )


@bundle.router.post("/broadcast")
async def broadcast(_csrf=Depends(validate_csrf)) -> PlainTextResponse:
    return PlainTextResponse("announced")


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await asyncpg.create_pool("postgresql://user:pass@localhost:5432/taskq")
    try:
        setup_admin_state(app, bundle, pg_pool=pool)
        yield
    finally:
        try:
            await pool.close()
        finally:
            teardown_admin_state(app)


app = FastAPI(lifespan=lifespan)
app.include_router(bundle.router, prefix="/admin")

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8090)
```

Escape the token for its attribute context when you build HTML yourself.
Jinja's autoescaping does this for template-rendered forms.

Custom routes run by your own policy. `TASKQ_ADMIN_ACTIONS_ENABLED` gates the
admin's own mutations only.

## Embedding with `create_router()`

```python no-exec - needs a live pool and a host auth dependency
from taskq.web.admin import create_router, project_actor_fire_policy

bundle = create_router(
    pg_pool,
    schema="taskq",
    redis_client=None,
    auth_dependency=require_operator,
    base_path="/admin",
    backend=None,
    actor_fire_policies={name: project_actor_fire_policy(ref) for name, ref in actors.items()},
    include_in_schema=False,
    redirect_bare_prefix=False,
)
```

The parameters that matter most:

| Parameter | Default | Purpose |
|---|---|---|
| `pg_pool` | `None` | admin primary pool for reads and pool-mediated writes. Required unless `client=` is wired. |
| `client` | `None` | serve from a `TaskQ` client: inherits schema, live pool, backend, and Redis handle. Cannot be combined with `backend=` or `redis_client=`. |
| `schema` | client schema or settings `schema_name` | schema the admin serves. Must match the identifier grammar. |
| `auth_dependency` | `None` | FastAPI dependency on every dynamic route. `/static/*` stays exempt. |
| `dependencies` | `None` | extra `Depends` or `Security` entries that run after auth and before cache dependencies |
| `base_path` | `""` | browser-visible mount prefix used to build template URLs |
| `backend` | `None` | pre-built backend for mutations. `None` means mutation routes answer `503`. |
| `extra_form_fields` | `None` | host field names tolerated on the strict bulk forms |
| `actor_fire_policies` | `None` | per-actor fire defaults for run-now |
| `rate_limit_registry` | `None` | registry instance the rate-limit pages read |
| `session_verifier` | `None` | async re-check for long-lived SSE streams |
| `stream_pool` | `None` | dedicated pool for `LISTEN` connections |
| `enable_workflows` | settings value | workflow surface switch |
| `workflow_app` | `None` | mounted `WorkflowApp` for typed resolve and deliver actions, the audited step-override fork action, and workflow `redact=` hooks |
| `settings` | `None` | loaded `TaskQSettings` or a field mapping |
| `include_in_schema` | `False` | whether admin routes appear in `/openapi.json` |
| `redirect_bare_prefix` | `False` | redirect `{base_path}` to `{base_path}/` for SPA catch-alls |
| `login_url` | `None` | host login route for pre-auth redirects |
| `login_next_param` | `"next"` | query parameter carrying the return path |
| `home_url` | `None` | host home page for the access-denied page |

`include_in_schema=True` is for API explorers, not code generation. SSE wire
formats are not expressible as JSON schema, and GET/HEAD route pairs can
produce duplicate `operationId` values.

### Run review JSON router beside the Admin UI

The Admin UI's workflow and job pages consume `RunReviewer` and `JobInspector`.
An embedding application that also wants the JSON API can mount
`taskq.web.runs.create_router` beside the Admin UI. The runs router has its own
fail-closed auth gate (`TASKQ_RUNS_REQUIRE_AUTH`), per-resource authorization
hooks, and always-redacted responses, and every response carries
`Cache-Control: no-store`. Fork creation is disabled by default and requires
both `allow_forks=True` and `workflow_app`; fork lineage and run diff reads use
the same authentication and authorization hooks as the other run routes.

```python no-exec - needs a host pool, auth dependency, and authorization hooks
from fastapi import FastAPI

from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state
from taskq.web.runs import create_router as create_runs_router

admin_bundle = create_admin_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_operator,
    workflow_app=workflow_app,
    base_path="/admin",
)
runs_router = create_runs_router(
    pg_pool,
    schema="taskq",
    workflow_app=workflow_app,
    auth_dependency=require_operator,
    authorize_list_runs=can_list_runs,
    authorize_run=can_read_run,
    authorize_job=can_read_job,
)
app = FastAPI()
setup_admin_state(app, admin_bundle)
app.include_router(admin_bundle.router, prefix="/admin")
app.include_router(runs_router)
```

Pass the same `workflow_app` to both routers when workflow definitions declare a
`redact=` hook, so Admin pages and JSON responses apply the same redaction. The
Admin run page renders the graph, step trace, node decisions, resolved upstream
inputs, and job links. The job page renders actor lineage and recorded
decisions. See [Run review, decisions, and actor lineage](../run-review-and-lineage.md)
for the endpoint reference, authorization rules, and the `RunReviewer` and
`JobInspector` Python surfaces.

### Lifespan wiring

Build the router before the first request, bind live resources in the
lifespan, and tear down last:

```python no-exec - needs a live PostgreSQL pool and a host auth dependency
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state

settings = TaskQSettings.load()
bundle = create_router(
    schema=settings.schema_name,
    auth_dependency=require_operator,
    base_path="/admin",
    redirect_bare_prefix=True,
    settings=settings,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    pool = await asyncpg.create_pool(str(settings.resolved_pg_dsn_direct))
    try:
        setup_admin_state(app, bundle, pg_pool=pool)
        yield
    finally:
        try:
            await pool.close()
        finally:
            teardown_admin_state(app)


app = FastAPI(lifespan=lifespan)
app.include_router(bundle.router, prefix="/admin")
```

`setup_admin_state()` is the readiness boundary. It fails fast when nothing is
bound, publishes the `taskq_*` keys on `app.state`, and installs the admin
error handlers.

`teardown_admin_state()` is synchronous. It deletes the admin's `app.state`
keys, invalidates the per-app clock, Redis, and fleet caches, and restores the
host's exception handlers. It never closes a pool, client, or Redis handle.
Call it after your own shutdown work and after closing your pools.

### A dedicated pool beside a client

An app that already holds a `TaskQ` client can keep a separate pool for admin
page traffic:

```python no-exec - needs live PostgreSQL and Redis plus host auth
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from taskq import TaskQ
from taskq.connections import pool_lifecycle_kwargs, pool_size_kwargs
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state

POOL_CLOSE_TIMEOUT_SECS = 5.0


async def close_pool_bounded(pool: asyncpg.Pool) -> None:
    try:
        async with asyncio.timeout(POOL_CLOSE_TIMEOUT_SECS):
            await pool.close()
    except TimeoutError:
        pool.terminate()


settings = TaskQSettings.load()
tq = TaskQ(settings=settings)
bundle = create_router(
    client=tq,
    base_path="/admin",
    auth_dependency=require_operator,
    settings=settings,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    render_pool: asyncpg.Pool | None = None
    stream_pool: asyncpg.Pool | None = None
    try:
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
        await tq.open()
        setup_admin_state(app, bundle, pg_pool=render_pool, stream_pool=stream_pool)
        yield
    finally:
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
app.include_router(bundle.router, prefix="/admin")
```

Rules for this wiring:

- The client's lifecycle outranks the override. A closed client fails the whole
  admin closed even while `render_pool` is open. Reopening restores service.
- Passing the client's own pool (`pg_pool=tq.pg_pool`) normalizes to shared
  mode, so `reload_credentials()` keeps working.
- The host rotates `render_pool` by assigning `app.state.taskq_pg_pool`; a later
  repeated `setup_admin_state()` adopts it. Assign `None` to retire the
  override.
- Do not name the client's pool as `stream_pool` beside a distinct `pg_pool`.
  That raises `ValueError` at readiness.

### Sub-application mount

To isolate the admin, mount it as its own app:

```python no-exec - needs the bundle and lifespan from above
admin_app = FastAPI()
admin_app.include_router(bundle.router)


@asynccontextmanager
async def lifespan(host: FastAPI) -> AsyncGenerator[None, None]:
    pool = await asyncpg.create_pool(str(settings.resolved_pg_dsn_direct))
    try:
        setup_admin_state(admin_app, bundle, pg_pool=pool)
        yield
    finally:
        try:
            await pool.close()
        finally:
            teardown_admin_state(admin_app)


host = FastAPI(lifespan=lifespan)
host.mount("/admin", admin_app)
```

A mounted app's own lifespan does not run, so the host's lifespan readies the
app that actually serves the routes. `base_path` stays the browser-visible
prefix in both mount styles.

### Programmatic settings

`settings=` accepts three forms:

- A loaded `TaskQSettings`, used as given with no environment or `.env` read.
- A mapping of field names to raw values, resolved through
  `TaskQSettings.load_with_overrides(...)`. Unknown field names raise
  `ValueError`.
- `None`, which keeps the environment cascade.

Two admin apps in one process, each with its own settings and
`setup_admin_state()` call, serve isolated schemas and budgets without mutating
`os.environ`.

The SSO sub-configs stay environment-backed even when the router's settings are
programmatic. Pass an `OIDCAuthConfig` or `SAMLAuthConfig` factory directly for
programmatic SSO (see [SSO](../sso.md)).

## Compile once and bind per app

`compile_admin_router()` separates the structural route table from per-app
state. It compiles one frozen `AdminRouter` from seven compile-time
parameters, reads no `TaskQSettings` or environment variable, and emits no
startup warnings. `AdminBlueprint.bind()` then allocates one app's isolated
state from fourteen bind-time parameters without rerunning discovery, route
registration, or progress router construction.

The compile-time parameters decide which routes exist and how they are shaped:

| Parameter | Default | Purpose |
|---|---|---|
| `enable_workflows` | required `bool` | workflow surface switch; compilation never reads settings, so state it explicitly |
| `auth_dependency` | `None` | FastAPI dependency on every dynamic route |
| `dependencies` | `None` | post-auth `Depends` or `Security` entries, validated at compile time |
| `extra_form_fields` | `None` | host field names tolerated on the strict bulk forms |
| `base_path` | `""` | browser-visible mount prefix |
| `include_in_schema` | `False` | whether admin and nested progress routes appear in `/openapi.json` |
| `redirect_bare_prefix` | `False` | redirect `{base_path}` to `{base_path}/` |

The bind-time parameters are the same fourteen runtime parameters
`create_router()` accepts:

| Parameter | Default | Purpose |
|---|---|---|
| `pg_pool` | `None` | admin primary pool for reads and pool-mediated writes |
| `schema` | client schema or settings `schema_name` | schema the admin serves |
| `redis_client` | `None` | live progress and rate-limit Redis client |
| `backend` | `None` | pre-built backend for mutations |
| `rate_limit_registry` | `None` | registry the rate-limit pages read |
| `actor_fire_policies` | `None` | per-actor fire defaults for run-now |
| `session_verifier` | `None` | async re-check for long-lived SSE streams |
| `workflow_app` | `None` | mounted `WorkflowApp` for typed actions; refused when `enable_workflows=False` |
| `login_url` | `None` | host login route for pre-auth redirects |
| `login_next_param` | `"next"` | query parameter carrying the return path |
| `home_url` | `None` | host home page for the access-denied page |
| `client` | `None` | serve from a `TaskQ` client |
| `stream_pool` | `None` | dedicated pool for `LISTEN` connections |
| `settings` | `None` | loaded `TaskQSettings` or a field mapping |

```python no-exec - needs live pools and a host auth dependency
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from taskq.web.admin import (
    AdminBundle,
    compile_admin_router,
    setup_admin_state,
    teardown_admin_state,
)

blueprint = compile_admin_router(
    enable_workflows=True,
    auth_dependency=require_operator,
    base_path="/admin",
)


def admin_app(bundle: AdminBundle) -> FastAPI:
    """One app bound to the shared blueprint, with its own lifespan."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        setup_admin_state(app, bundle)
        try:
            yield
        finally:
            teardown_admin_state(app)

    app = FastAPI(lifespan=lifespan)
    app.include_router(bundle.router, prefix="/admin")
    return app


first_app = admin_app(blueprint.bind(pg_pool=first_pool, settings=first_settings))
second_app = admin_app(blueprint.bind(pg_pool=second_pool, settings=second_settings))
```

Rules for the compiled blueprint:

- **The router is private and frozen.** `AdminBlueprint` exposes no public
  `router` attribute: a caller obtains the mountable router only from
  `bind()`, which has already enforced the bind-time validations and auth
  gates. Once compiled, every public route-registration and lifecycle
  mutator on the shared router raises `RuntimeError` with the remedies:
  `add_api_route()`, `include_router()`, `add_route()`,
  `add_websocket_route()`, `add_api_websocket_route()`, `mount()`,
  `host()`, `frontend()` (where the installed FastAPI provides it), and
  `add_event_handler()` - which also covers every HTTP, WebSocket, and
  event decorator, since they all delegate to those base methods. Register
  host routes on a separate `APIRouter`, or use `create_router()` for an
  app-local mutable router.
  `app.include_router(bundle.router, prefix=...)` remains supported, and
  `create_router()` still returns an unfrozen router.
- **Compilation does not gate; binding does.** Under a production
  environment, `compile_admin_router(auth_dependency=None)` succeeds by
  itself, while `bind()` raises the fail-closed admin or progress auth
  `RuntimeError` unless the bound settings suppress that gate. A suppressed
  gate or a dev environment logs the admin and progress no-auth warnings at
  bind time.
- **Each bind is isolated and repeatable.** Every `bind()` allocates fresh
  templates, clock offset, Redis health cache, fleet snapshot memo, and
  bundle warning latches. The mutable per-app runtime latches and nested
  progress SSE budget live on `app.state.taskq_runtime_state`; repeated setup
  and bundle replacement adopt the same runtime within one app lifespan, and
  `teardown_admin_state()` removes it for the next lifespan. Any number of
  apps can bind the same blueprint.
- **Bound settings cannot change structure.** The `enable_workflows`
  compile-time choice governs every bundle; a bound
  `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED` does not add or remove routes, and
  `workflow_app` is refused when the blueprint disabled the workflow surface.

## Subpaths and reverse proxies

`base_path` is the browser-visible prefix, not necessarily the router's
mounted path.

- With `include_router(prefix="/admin")`, pass `base_path="/admin"`.
- With `host.mount("/admin", admin_app)`, the router sits at the sub-app root
  but `base_path` is still `"/admin"`.
- Behind a proxy that adds a prefix, keep `base_path` as the path the browser
  sees and let the ASGI `root_path` carry the proxy's prefix.

If your host registers an SPA catch-all such as `GET /{full_path:path}`, mount
the admin router before it and set `redirect_bare_prefix=True`. A request to
`/admin` then redirects (`307`) to `/admin/` instead of falling into the SPA
404. The redirect runs before the admin's dependencies, so it authenticates
nobody and opens no database connection. Query strings with raw or
percent-encoded CR/LF, or bytes that are not UTF-8, are refused with `400`.

`login_url` and `home_url` must be same-origin absolute paths. A scheme, host,
`//host`, fragment, backslash, control character, or `..` segment raises
`ValueError` at construction. So does a `login_url` on the admin mount root, or
one whose query already carries `login_next_param`.

## Content Security Policy

Every HTML response carries `frame-ancestors` and `X-Frame-Options`. Configure
who may frame the admin with `TASKQ_ADMIN_UI_FRAME_ANCESTORS=none|self`.

TaskQ does not set `script-src` or `style-src`; that belongs to the host.

- `script-src 'self'` is enough. No page has an inline executable script; data
  arrives in inert JSON script islands, and the vendored Alpine CSP build does
  not evaluate expression strings.
- Non-workflow pages need `style-src 'self'` and
  `style-src-attr 'unsafe-inline'`.
- Workflow pages with Mermaid need `style-src-elem 'self' 'unsafe-inline'`.

If a host route sets its own `Content-Security-Policy`, TaskQ appends its
framing header rather than overwriting it. Host middleware runs outside the
route and can replace the header; append rather than assign if you own one.

## Customization boundaries

- **Workflow surface.** `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false` (or
  `create_router(enable_workflows=False)`) removes the Workflows tab,
  `/workflows*`, `/api/runs/*`, the flow progress stream, and `/sse/holds`.
  Those paths answer `404`. Workflow-row cancel, retry, and redrive guards
  stay in force. Passing `workflow_app` with the surface disabled raises
  `ValueError`. A compiled blueprint fixes this surface at compile time
  (`compile_admin_router(enable_workflows=False)`), and bound settings
  cannot add or remove routes there.
- **Bare-prefix redirect.** Covered above.
- **Public dependencies.** `taskq.web.admin` exports `get_pg_pool`,
  `get_stream_pool`, `get_schema`, `get_settings`, `get_redis_client`,
  `get_templates`, `get_base_path`, `get_principal`, `get_workflow_app`,
  `get_csrf_token`, and `validate_csrf`. A host route on a mutable
  `create_router()` bundle's `bundle.router` reads the same live resources
  through them; a compiled blueprint's router is frozen, so its hosts
  register their routes on a separate `APIRouter` instead.
- **Host state.** The admin stores resources under `taskq_*` names on
  `app.state`, so it does not clobber `app.state.settings`, `templates`,
  `pg_pool`, or `backend`. The keys it uses include `taskq_pg_pool`,
  `taskq_stream_pool`, `taskq_schema`, `taskq_redis_client`, `taskq_client`,
  `taskq_templates`, `taskq_settings`, `taskq_base_path`, `taskq_backend`,
  `taskq_rate_limit_registry`, `taskq_actor_fire_policies`,
  `taskq_session_verifier`, `taskq_workflow_app`, `taskq_workflows_enabled`,
  `taskq_pool_backend`, `taskq_db_clock_offset`,
  `taskq_redis_health_cache`, `taskq_fleet_snapshot_memo`,
  `taskq_runtime_state`, and `taskq_listen_budget`.
- **Runtime isolation.** `taskq_runtime_state` owns the app's cookie,
  progress, and run-now fire-policy warning latches and its nested
  progress SSE budget. Repeated setup and bundle replacement adopt the
  same runtime within one app lifespan; teardown removes it so the next
  lifespan starts fresh. Two admin apps do not share these latches or
  stream permits, even when they share a router. Sharing a legacy
  `create_router()` bundle across apps isolates these runtime latches and
  budgets but still shares the bundle's own caches, templates, and
  polling; use `AdminBlueprint.bind()` per app for full isolation.
- **Cache isolation.** `taskq_db_clock_offset`, `taskq_redis_health_cache`, and
  `taskq_fleet_snapshot_memo` are owned per `AdminBundle` and published on
  `app.state` at setup. `taskq_fleet_snapshot_memo` holds the 5 s single-flight
  snapshots shared by the fleet console, `/admin/api/fleet`, and
  `/admin/insights` (keyed separately per surface, window, and wait grouping).
  Apps bound from a blueprint with `AdminBlueprint.bind()` each get distinct
  caches, so they never share clock offsets, Redis verdicts, or snapshots.
  A legacy `create_router()` bundle mounted on multiple apps still shares that
  bundle's caches, and its snapshot memo entries can retain the pool they were
  read through; see the Runtime isolation caveat above and call
  `AdminBlueprint.bind()` per app for full isolation.

## Related documentation

- [Admin UI](../admin-ui.md): quick start, views, and authentication.
- [Run review, decisions, and actor lineage](../run-review-and-lineage.md):
  `RunReviewer`, `JobInspector`, decision records, and the runs JSON router.
- [FastAPI integration](../fastapi.md): the app factory and lifespan recipe.
- [SSO](../sso.md): OIDC and SAML dependencies for `auth_dependency`.
- [Progress](../progress.md): the per-job progress router and SSE.
