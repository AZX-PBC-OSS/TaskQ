# Admin UI

The TaskQ admin UI is a read-only-by-default observability dashboard built with FastAPI and Jinja2. It shows live job, queue, worker, schedule, rate-limit, and reservation state drawn from Postgres. CSRF-protected write operations are available for job cancellation, job retry, operator snooze, cron schedule management (enable, disable, skip, run-now), queue pause/resume, and queue concurrency caps, gated by `TASKQ_ADMIN_ACTIONS_ENABLED` (default `false`; set to `true` to enable them). The rate-limit reset endpoint is not gated by that flag: it carries its own dedicated opt-in, `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=true` (also default `false`). Enable just the reset knob without opening cancel/retry/run-now, or the reverse.

The dead-letter queue is the third such surface: `GET /admin/dead-letters` lists open episodes and `GET /admin/dead-letters/{dead_letter_id}` explains one, while the redrive routes carry a second opt-in, `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` (default `false`), on top of the actions gate. Discard rides the actions gate alone, because it only closes an episode and never re-runs work.

Bulk cancel is the fourth: `GET /admin/jobs/bulk-cancel` reviews a filtered job set and `POST /admin/jobs/bulk-cancel` cancels it up to `TASKQ_ADMIN_BULK_CANCEL_MAX` rows. It carries its own opt-in, `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` (default `false`), because one confirmed action can cancel a large population. See [Bulk cancel](#bulk-cancel-jobsbulk-cancel).

!!! note "Standalone `taskq ui serve` serves those mutations once admin actions are enabled"
    With `TASKQ_ADMIN_ACTIONS_ENABLED=true`, `taskq ui serve` builds one
    `PostgresBackend` over its own admin pool and hands it to `create_router`, so
    the backend-mediated mutation routes (`POST /admin/jobs/{job_id}/cancel`,
    `POST /admin/jobs/{job_id}/retry`, `POST /admin/jobs/{job_id}/snooze`,
    `POST /admin/jobs/bulk-cancel`, `POST /admin/schedules/{schedule_id}/run`,
    and the dead-letter
    `POST /admin/dead-letters/...` redrive/discard routes) serve the standalone process too.
    Redrive keeps its own `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` opt-in, and bulk cancel
    its own `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` opt-in. Every mutation
    resolves the live pool from `app.state.taskq_pg_pool` when it runs, so a
    credential rotation (`SIGHUP` or `TASKQ_RELOAD_INTERVAL`) is followed without
    rebuilding the backend or restarting the process.

    With the default `TASKQ_ADMIN_ACTIONS_ENABLED=false` the command mounts no
    Backend at all (`create_router(backend=None)`, so `app.state.taskq_backend`
    stays `None`, see the `backend` parameter row below): the mutation routes answer
    the actionable `403` naming the setting. The pages know the bundle: without a
    Backend the buttons do not render at all, because a button that can only answer
    an error is not rendered. The pool-mediated mutations (schedule
    enable/disable/skip, actor deregister, queue pause/resume, and queue concurrency
    caps) need no Backend, but still require `TASKQ_ADMIN_ACTIONS_ENABLED=true`;
    rate-limit reset also needs no Backend and is gated by its own dedicated
    `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=true` opt-in rather than
    `TASKQ_ADMIN_ACTIONS_ENABLED`. The `/dead-letters` read pages work in
    either mode, reading through the shared PostgreSQL read adapter over the admin pool.

    The standalone process loads no actor registry, so its run-now fires carry the
    stored `actor_config` row alone and it warns once at startup
    (`admin-ui-no-actor-fire-policies`); the run-now warning below spells out what
    that leaves out. The CLI (`taskq job cancel`, `taskq job retry`, `taskq dlq`)
    reaches job cancel, retry, and dead-letter operations without an admin process;
    operator snooze and bulk cancel are also available programmatically through
    `Backend.snooze_job` and `JobsClient.cancel_where` / `Backend.cancel_where`.

The frontend uses [Alpine.js](https://alpinejs.dev/) for reactive components, [HTMX](https://htmx.org/) for partial-page updates, and Jinja2 partial templates for composable UI pieces. SSE (Server-Sent Events) provides real-time updates when Redis is available; a polling fallback keeps the UI functional when it is not.

---

## Starting the UI

```sh
taskq ui serve
```

This starts a Uvicorn server bound to `TASKQ_ADMIN_HOST:TASKQ_ADMIN_PORT` (defaults: `0.0.0.0:8080`) and serves the admin router at `/admin`.

The server reads configuration from the standard `TASKQ_` environment variables (or `.env` files). See [cli.md](cli.md) for the full command reference.

### Environment variables

| Variable | Default | Description |
|---|---|---|
| `TASKQ_ADMIN_HOST` | `0.0.0.0` | Bind address for the admin server. |
| `TASKQ_ADMIN_PORT` | `8080` | Bind port for the admin server. |
| `TASKQ_ADMIN_URL` | `http://localhost:8080` | Public base URL as seen from a browser. Used by the example trigger app to build redirect URLs after enqueueing. Override when admin and trigger app are on different hosts or ports. |
| `TASKQ_PG_DSN` | `postgresql://taskq:taskq@localhost:5432/taskq` | Base Postgres connection string (fallback when `TASKQ_PG_DSN_DIRECT` is unset). |
| `TASKQ_PG_DSN_DIRECT` | _(none)_ | Direct (non-PgBouncer) Postgres connection string. Preferred over `TASKQ_PG_DSN` by `taskq ui serve` (including `--migrate`) because admin SSE streams use `LISTEN`. Passing `--pg-dsn` overrides both `TASKQ_PG_DSN` and split-DSN variables; pooled-only configs (`TASKQ_PG_DSN_POOLED` without `TASKQ_PG_DSN_DIRECT` or `TASKQ_PG_DSN`) exit `1` before connecting. |
| `TASKQ_REDIS_URL` | _(none)_ | Optional. When set, per-job progress streams over Redis pub/sub (the "real-time mode" badge) and the rate-limits page shows live Redis state. Pages that poll Postgres do so either way; the dead-letter pages do not poll. |
| `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` | `2.0` | Refresh interval for pages that poll Postgres. The dead-letter pages do not poll. |
| `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET` | `false` | When `True`, enables the reset button on the `/rate-limits` page. |
| `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` | `false` | When `True`, enables the Redrive controls on `/dead-letters` (single and bulk) on top of `TASKQ_ADMIN_ACTIONS_ENABLED`. Discard is gated by the actions flag alone. |
| `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` | `false` | When `True`, serves `GET`/`POST /jobs/bulk-cancel` (the review-then-cancel flow for a filtered job set) on top of `TASKQ_ADMIN_ACTIONS_ENABLED`. One confirmed action can cancel a large population, so the surface is a second opt-in. |
| `TASKQ_ADMIN_BULK_CANCEL_MAX` | `500` | The most jobs one `POST /jobs/bulk-cancel` may write, bounded `1`-`10000`. A larger target is refused with `409` before anything is written. |
| `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED` | `true` | When `false`, the admin UI serves no workflow surface: no **Workflows** tab, `/workflows*`, `/api/runs/*`, flow progress stream, or `/sse/holds` feed. Pages that name a run render its id without a link; workflow-row safety guards are unchanged. See [Disabling the workflow surface](#disabling-the-workflow-surface). |
| `TASKQ_SCHEMA_NAME` | `taskq` | Postgres schema containing TaskQ tables. |
| `TASKQ_ENVIRONMENT` | _(none)_ | Set to `dev` or `development` to bypass the fail-closed auth check (local development only). |
| `TASKQ_ADMIN_UI_REQUIRE_AUTH` | `true` | When `true` (the default), `create_router()` raises `RuntimeError` in non-dev environments if no `auth_dependency` is configured. Set to `false` to suppress the error and allow an unauthenticated admin UI behind a reverse proxy (not recommended unless you have an external auth layer). |
| `TASKQ_ADMIN_ACTIONS_ENABLED` | `false` | When `true`, enables destructive admin actions: job cancel, job retry, operator snooze, schedule run-now, queue pause/resume, and queue concurrency caps. When `false` (the default), these endpoints return `403`. Separate from `auth_dependency`, which controls read access to all dynamic admin routes. The standalone `taskq ui serve` builds its mutation Backend on this switch and serves the same actions when it is `true`; see the note at the top of this page. |
| `TASKQ_ADMIN_MAX_SSE_CONNECTIONS` | `50` | Global cap on concurrent admin SSE connections across all admin topics and stream endpoints (returns `503` with `Retry-After: 2` when exhausted). Dedicated Postgres `LISTEN` streams are additionally capped at half of the shared primary pool's `max_size`, or at the whole `max_size` of a host-supplied `stream_pool`. |
| `TASKQ_ADMIN_ACQUIRE_TIMEOUT` | `5.0` | Seconds a request waits for a Postgres pool checkout (including shared SAML callback replay-store checkouts) or a Redis read before answering `503` (`Retry-After: 2`) — or failing closed on SAML callback. A wedged pool or a black-holed broker fails the request visibly instead of hanging it and every request behind it. |
| `TASKQ_HEALTH_TOKEN` | _(none)_ | Bearer token for machine-to-machine access to `/jobs/health/*` endpoints. When set, must be a non-empty printable ASCII token with no spaces, tabs, or ASCII control characters (`0x00`–`0x1F`, `0x7F`), and health/metrics routes require a matching `Authorization: Bearer <token>` header. Leave empty for unauthenticated cluster-internal access. |
| `TASKQ_HEALTH_REQUIRE_TOKEN` | `true` | When `true` (the default), `taskq ui serve` raises `RuntimeError` if `TASKQ_HEALTH_TOKEN` is empty in a non-dev environment, failing closed. Set to `false` to allow unauthenticated health/metrics in non-dev (e.g. when relying on network policy). |

### Connection pool sizing

`taskq ui serve` opens one PostgreSQL pool and uses it for everything the process
does: page renders and the long-lived `LISTEN` streams behind SSE. Its steady-state
ceiling is `UI_POOL_MAX` (4 connections) from `taskq.constants`; no environment
variable sizes it, and at most half of it (`UI_POOL_MAX // 2`, so 2) may be held by
`LISTEN` streams, leaving the rest for page renders (see
[SSE connection limits](#sse-connection-limits)). On the static-DSN pool a
`TASKQ_POOL_MIN_SIZE` floor above the ceiling is clamped to it, with a
`pool-min-size-clamped` warning, rather than aborting startup; a credential-provider
pool keeps `min_size=0` so idle connections rotate onto fresh credentials. A
provider-backed credential rotation builds the replacement pool before closing the
old one, so budget up to `2 × UI_POOL_MAX` (8 connections) per UI process for that
drain window.

The value is public for capacity and connection-budget tooling: import it from
`taskq.constants`, from `taskq.cli` when the tool must not pull in the
`taskq[fastapi]` extra, or from `taskq.web.admin` when mounting the router yourself.

### Disabling the workflow surface

A deployment that uses TaskQ only as a job queue can switch the workflow UI off
with `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false`, or per mount with
`create_router(..., enable_workflows=False)` (an explicit boolean wins over the
setting in both directions). The admin then serves no workflow surface: the
**Workflows** tab, the `/workflows*` pages, the `/api/runs/*` action routes, and the
flow progress stream (`/api/flow/{flow_id}/progress/stream`) are unregistered,
and the `/sse/holds` feed is unavailable. Each answers `404`: the unmounted
paths do so directly, while the registered holds route runs its normal auth
dependencies and then refuses before taking any SSE or `LISTEN` permit. The
pages that name a run (job detail, dead letters, reservations) render the run id
without a link and keep the CLI guidance (`taskq flows retry ...`). The per-job
progress routes (`/jobs/api/job/{job_id}/progress/stream` and
`/jobs/api/job/{job_id}/state`) are not workflow surface and stay registered.

Safety is unchanged: a workflow-owned job still refuses the generic cancel and
retry verbs, and a workflow-owned dead-letter episode still refuses redrive with
`409`, because the ledger belongs to the workflow engine either way. Passing
`workflow_app` together with the disabled surface raises `ValueError` from
`create_router()`: a `WorkflowApp` whose pages and action routes are never
registered could never be reached.

The workflow route table is fixed when `create_router()` runs. If a rebuilt
bundle changes the resolved switch, `setup_admin_state()` raises `ValueError`
while the previous router is still mounted rather than combining old routes
with new templates. Mount the rebuilt router in a fresh host application;
changing the switch before the old router has been included is safe.

### Docker Compose

```yaml
services:
  taskq-admin:
    image: your-app
    command: taskq ui serve
    environment:
      TASKQ_PG_DSN: postgresql://taskq:taskq@postgres:5432/taskq
      TASKQ_REDIS_URL: redis://redis:6379/0
      TASKQ_ADMIN_HOST: "0.0.0.0"
      TASKQ_ADMIN_PORT: "8080"
    ports:
      - "8080:8080"
```

---

## Security

!!! tip "Built-in SSO support"
    TaskQ ships optional OIDC and SAML single sign-on backends behind a shared
    abstraction. See [SSO / SAML](sso.md) for Entra ID walkthroughs,
    configuration reference, and container requirements. `TASKQ_SSO_BACKEND=none`
    (the default) preserves the BYO-auth / reverse-proxy behavior described
    below.

### Fail-closed by default

The admin UI **fails closed** in non-dev environments when no authentication
is configured. `admin_ui_require_auth` defaults to `True`, so
`create_router()` raises `RuntimeError` if `auth_dependency=None` and the
resolved settings' environment is not `dev` or `development`
(`TASKQ_ENVIRONMENT` on the default path; an injected `settings=` instance
decides it otherwise — see
[Programmatic settings injection](#programmatic-settings-injection)). This
prevents accidentally deploying an unauthenticated admin UI in production.

```sh
# The default: fails closed in non-dev:
TASKQ_ENVIRONMENT=production taskq ui serve
# RuntimeError: admin UI requires auth_dependency in non-dev environments
```

To opt out (e.g. when relying on a reverse proxy for authentication), set
`TASKQ_ADMIN_UI_REQUIRE_AUTH=false`:

```sh
export TASKQ_ENVIRONMENT=production
export TASKQ_ADMIN_UI_REQUIRE_AUTH=false
taskq ui serve
# WARNING log: admin-ui-no-auth: but server starts
```

Dev environments (`TASKQ_ENVIRONMENT=dev` or `development`) bypass the
`RuntimeError`, but still log the `admin-ui-no-auth` warning. That is the
configuration actually serving an unauthenticated admin UI, so it is the one
that most needs the signal. Use this only in local development:

```sh
TASKQ_ENVIRONMENT=development taskq ui serve
```

### Protecting the router with FastAPI authentication

When embedding the admin router in your own FastAPI app, pass an
`auth_dependency` callable. This is applied as a FastAPI `Depends()` to every
dynamic route in the router (the `/static/*` assets are exempt, so an
unauthenticated error page can still load its stylesheet and scripts):

```python no-exec — not executed: fragment, names bound by an earlier fence
from fastapi import Depends, HTTPException, Security
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

bearer = HTTPBearer()


async def require_token(
    credentials: HTTPAuthorizationCredentials = Security(bearer),
) -> str:
    if credentials.credentials != "your-secret-admin-token":
        raise HTTPException(status_code=401, detail="invalid admin token")
    # Return an identity, never the credential itself: the value becomes
    # the audit trail's principal_subject -- a table that is never pruned,
    # rendered on the job detail page. (If a dependency returns the raw
    # credential anyway as a string, the audit writer masks it and logs
    # `admin-audit-principal-credential-redacted` -- but a subject is what
    # the trail is for. A claims object whose `.subject` field itself
    # carries the credential is bound verbatim -- the subject field is the
    # identity contract -- with the same warning log, so a leak is never
    # silent; return an identity either way.)
    return "ops-admin"


# Pass to create_router():
bundle = create_router(
    pg_pool,
    schema="taskq",
    redis_client=None,
    auth_dependency=require_token,  # protects all dynamic routes
    base_path="/admin",
)
```

Any FastAPI dependency callable works: `HTTPBearer`, `HTTPBasic`, OAuth2,
custom session middleware, etc.

Pass it here rather than mounting the router with outer dependencies
(`app.include_router(bundle.router, dependencies=[Depends(...)])`). An
`include_router` dependency wraps *every* route the router exposes, `/static/*`
included, so the stylesheet and scripts an unauthenticated `401`/`403` error
page loads are refused before they are served, and the page renders unstyled
and without its chrome. `auth_dependency` reaches the same dynamic routes - the
admin's own pages and mutations, and any custom route you register on
`bundle.router` - while leaving the static assets reachable, cacheable, and
free of the CSRF cookie.

### Running your own dependencies after authentication

When a guard needs more than authentication decided - a tenant check, a role
requirement, or a lazy pool binding that must run only for requests that got
through - pass it as `dependencies=`:

```python no-exec — not executed: fragment, names bound by an earlier fence
bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_token,
    dependencies=[Depends(require_admin_role)],  # runs after auth, before the pages
    base_path="/admin",
)
```

Every entry must be `fastapi.Depends(...)` or `fastapi.Security(...)`;
anything else raises `TypeError` when `create_router()` is called, before a
router exists. The entries run in the order given on every dynamic admin route
- HTML, JSON, and SSE, plus the nested per-job progress routes - strictly
after authentication (so `request.state.principal` and the
`_taskq_auth_passed` sentinel are already set; read the principal with
`taskq.web.admin.get_principal`) and before the admin cache dependencies, so
a refusing guard never waits on a pool checkout. `/static/*` runs none of
them, so a failed check never takes down the stylesheet an error page needs.
On SSE endpoints, FastAPI resolves `dependencies=` once at subscribe time;
for mid-stream authorization or session revocation, configure
`session_verifier` (see [SSE connection limits](#sse-connection-limits)).

One caveat for lazy-binding hosts: a failure one of these dependencies raises
on the very first request (before `setup_admin_state(app, bundle)` has ever
run) is handled by the host's own FastAPI exception handling, because the
admin's error handlers (`app.state.taskq_exception_handlers`) are not
installed until that call. Once `setup_admin_state` has run, later failures in
the exception families the admin renders (`HTTPException`,
`RequestValidationError`, and the Postgres/socket outage family) render through
the admin's own error page with the full authenticated chrome. Other exception
classes have no admin renderer and remain the host application's responsibility
both before and after setup.

### Handing a refused caller back to your app

An embedded admin mount does not own your login route or your home page, so
tell it where they are:

```python no-exec — not executed: fragment, names bound by an earlier fence
bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_admin,
    base_path="/admin",
    login_url="/login",  # the host's own login route
    login_next_param="next",  # the query parameter it reads the return path from
    home_url="/",  # the host's own home page
)
```

Both URLs are same-origin absolute paths (`/login`, `/?from=admin`). A scheme, a
host, a `//host` prefix, a fragment, a backslash, a control or whitespace
character, or a `..` segment raises `ValueError` when `create_router()` is
called - before the app serves a request - as does a `login_url` on the admin
mount root (a guaranteed redirect loop) or one whose query already carries
`login_next_param`. `login_next_param=None` sends the caller to the bare login
URL, for a login endpoint that reads no return path.

What the mount does with them on pre-auth `401`/`403` refusals, and nothing else:

| Refused request | Answer |
|---|---|
| A machine route (`/api/*`, `/jobs/api/*`, `/sse/*`, `/jobs/count`) or a non-HTML `Accept` | `401 {"detail": ...}` with `Cache-Control: no-store`; never a redirect |
| An htmx request (`HX-Request: true`) on a page route | when `login_url` is configured and not self-targeting, `401` with `HX-Redirect: <login target>`, so htmx navigates the whole page instead of swapping a login page into the table it polled (`GET`/`HEAD` carry the requested page+query in `login_next_param`; non-`GET`/`HEAD` mutations carry the mount landing page — `root_path` plus the router's mount prefix, `<base_path>/` for a plain `include_router` mount) |
| A browser `GET`/`HEAD` on a page route | `302` to `login_url` with the page it asked for appended as `login_next_param=<path?query>`, plus `Cache-Control: no-store`; the exception's other headers (`Set-Cookie`, `WWW-Authenticate`) survive the hand-off |
| A browser `POST`/`PUT`/... | the `401` error page with a `Sign in` button pointing to `login_url` with `login_next_param=<mount landing page>` so signing in lands on a valid `GET` page rather than `405` or an unintended detail route — a mutating request is never replayed through a login redirect |
| A pre-auth `403` | the `403` error page ("Access denied") with `Return to home`; never the login route, because the caller already authenticated |
| A post-auth `401`/`403` | the ordinary authenticated error page, with the admin chrome and `Back to Queues`; no login redirect |

`login_url`, `login_next_param`, and `HX-Redirect` govern pre-auth `401` refusals.
A dependency that raises its own `3xx` redirect — including TaskQ's built-in
OIDC/SAML `create_auth_dependency()` on browser HTML navigations — passes through
untouched with its own `Location` taking precedence. Custom redirect-based
dependencies should raise `401` (not `302`) for non-HTML and `HX-Request: true`
requests so htmx does not transparently follow `302` and swap a login page into
the polled container (TaskQ's built-in SSO dependency already does this).

For `GET`/`HEAD` requests, the return path is derived from the ASGI scope
(`root_path` plus the request's own path and query, or the configured
`base_path` plus the mount-relative path and query when `root_path` is empty
behind a prefix-stripping proxy), never from `Host`, `Referer`,
`X-Forwarded-Host`, or `HX-Current-URL`: those are caller-supplied, so
trusting one would turn your login route into an open redirect. For
non-`GET`/`HEAD` requests, the return path is the browser-visible mount
landing page: `/admin/` for a host mount, `/edge/admin/` behind
`--root-path /edge`, and `/edge/admin/` for a stripping proxy that configured
`base_path="/edge/admin"` with no `root_path`. A return path longer than 2048 characters,
or one that is not a safe same-origin path, is dropped rather than reflected;
the hand-off still happens, just without a `next`. A request whose path is
already the login (or home) route keeps the error page instead, because
redirecting it there would loop. The options matter only to a mount with an
`auth_dependency`: the `403` and the CTAs are pre-auth surfaces, so a mount
that authenticates nobody never renders them.

### Protecting `taskq ui serve` with a reverse proxy

When running `taskq ui serve` as a standalone process (no custom FastAPI
app), place a reverse proxy in front that enforces authentication:

**nginx example:**

```nginx
server {
    listen 443 ssl;
    server_name admin.example.com;

    # ... TLS config ...

    location /admin/ {
        auth_basic "TaskQ Admin";
        auth_basic_user_file /etc/nginx/.htpasswd;
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    }
}
```

**Caddy example** (automatic HTTPS + basic auth):

```caddy
admin.example.com {
    basicauth {
        admin $2a$14$...hashed-password...
    }
    reverse_proxy 127.0.0.1:8080
}
```

### Framing headers and Content-Security-Policy

Every admin HTML/UI route response carries two framing-refusal headers (JSON and
SSE progress endpoints on the separate readiness sub-router omit framing
directives, which are inert on non-document responses):
`Content-Security-Policy: frame-ancestors '<value>'` and the legacy
`X-Frame-Options` (`DENY` or `SAMEORIGIN`). Who may frame admin pages is
configured with `TASKQ_ADMIN_UI_FRAME_ANCESTORS`: `none` (the default,
nobody) or `self` (a host app that embeds the admin UI in its own
dashboard). Anything else fails at settings load.

A `Content-Security-Policy` the response already carries when the admin
route finishes — one a host's own custom route on `bundle.router` set (see
[Adding your own CSRF-protected form routes](#adding-your-own-csrf-protected-form-routes))
— is kept: TaskQ appends its `frame-ancestors` policy as a second header
instead of overwriting. Under CSP3 a browser enforcing multiple headers
applies every policy, so the host's `script-src`/`style-src` directives and
TaskQ's framing refusal hold together, each without weakening the other.
Responses with no host policy carry only TaskQ's header.

A host *middleware* is the other way round: Starlette runs middleware
outside the route, so it stamps the response after these headers are already
set, and one that assigns `Content-Security-Policy` replaces TaskQ's
`frame-ancestors` on every admin response, leaving only the legacy
`X-Frame-Options` half of the defence. A middleware that owns the header
must append it (`response.headers.append("Content-Security-Policy", ...)`) to
keep both — and a global policy of its own then applies to the admin pages
too, whose style needs are described below.

TaskQ deliberately emits no `script-src`/`style-src` policy of its own; the
content policy is the host's to own. The admin UI is built to live under a
strict one:

- **`script-src 'self'` is enough — no `'unsafe-inline'`.** No page carries an
  inline executable `<script>`: the configuration each script needs arrives in
  an inert `<script type="application/json">` data island that a served `/static/*.js`
  parses. No page needs `'unsafe-eval'` either: the vendored
  `@alpinejs/csp` build's evaluator resolves dot paths and never compiles an
  expression string.
- **Non-workflow pages: `style-src 'self'` plus `style-src-attr
  'unsafe-inline'`.** No server-rendered admin page carries a `<style>` element:
  the chrome's rules ship in the compiled `/static/admin.css`, and the base layout's
  `<meta name="htmx-config">` stops HTMX injecting its indicator styles at
  runtime. The only inline styles left are the progress bars'
  `style="width: ...%"` attributes, which `style-src-attr 'unsafe-inline'`
  covers.
- **Workflow detail pages (Mermaid) additionally need `style-src-elem 'self'
  'unsafe-inline'`.** Mermaid draws its diagrams with inline `<style>`
  elements; keep `'self'` in the list so the `<link rel="stylesheet">` that
  loads the admin chrome still applies.

For a workflow-enabled router, a single combined policy covering every admin
page is:

```http
Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; style-src-attr 'unsafe-inline'; style-src-elem 'self' 'unsafe-inline'
```

When the workflow surface is disabled (`enable_workflows=False` or
`TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false`), omit `style-src-elem`.

### Rate-limit reset endpoint

The `POST /rate-limits/{bucket_name}/reset` endpoint is a **write operation**.
It is disabled by default (`TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=false`). When
enabled, it clears a rate-limit bucket to full capacity via a CSRF-protected
form POST. Resets are logged at `WARNING` level.

Keep this disabled in production unless operators need fast incident-response
capability. If enabled, ensure the authentication layer (middleware or reverse
proxy) covers this endpoint; it is protected by the same `auth_dependency`
as all other dynamic routes.

### Job cancel, retry, and snooze endpoints
The `POST /jobs/{job_id}/cancel`, `POST /jobs/{job_id}/retry`, and
`POST /jobs/{job_id}/snooze` endpoints are
**write operations** gated by `TASKQ_ADMIN_ACTIONS_ENABLED` (default `false`).
When `admin_actions_enabled` is `false`, all three endpoints return `403` naming the
setting (`Actions are disabled on this deployment
(TASKQ_ADMIN_ACTIONS_ENABLED=false)`) — and the enabled-check runs BEFORE the
CSRF check, so a configuration state is never misreported as a token problem;
the token still guards every route when actions ARE enabled. Set
`TASKQ_ADMIN_ACTIONS_ENABLED=true` to enable them. All three are CSRF-protected.
Cancel writes a cancel request to Postgres; retry resets a terminal job to
`pending` via `backend.retry_job`, refusing a job that already has a `redriven`
dead-letter episode (its clone is the re-run) with the same `409`; snooze
defers a queued job via `backend.snooze_job_with_conn` and records its audit
row in the same transaction. Ensure the
authentication layer covers
these endpoints in production: they can modify job state. The standalone
`taskq ui serve` serves all three when `TASKQ_ADMIN_ACTIONS_ENABLED=true`, and
an embedded mount serves them once it is given an explicit `backend=`. A router
that is actions-enabled but carries no Backend (an embedded mount constructed
with `create_router(backend=None)`) answers `503 Backend not configured for
admin operations`.

### Dead-letter redrive and discard

The dead-letter routes delegate to the same `Backend` verbs as the CLI and the `JobsClient`
([cli.md: `taskq dlq`](cli.md#taskq-dlq)), so a page and a command cannot disagree about what a
refusal is. Every gate is checked in a fixed order, and both configuration checks run **before**
the CSRF token: `TASKQ_ADMIN_ACTIONS_ENABLED`, then (redrive only)
`TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE`, then the synchronizer token. A deployment that never opted in
therefore answers `403` naming the setting
(`Dead-letter redrive is disabled on this deployment (TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE=false)`)
rather than a CSRF error that reads as a token bug.

Redrive carries its own opt-in because re-queuing failed work is not the same act as cancelling it:
a redrive runs the actor again, against downstreams the incident may still be breaking. Discard
rides the shared actions gate alone — it only closes an episode and never runs anything — but it
requires a non-empty operator reason, which is recorded on the closed entry and in the audit trail
(`422` when missing). Both mutations refuse, rather than guess, where another owner holds the
verb: a workflow-owned node is a `409` naming `taskq flows retry <flow_id> <step_key>`, and batch
members, elapsed-deadline `indefinite` rows, active singletons, and purged sources are refused with
the operator's next step named.

### Bulk cancel (`/jobs/bulk-cancel`)

The jobs list offers **Bulk cancel matching jobs** while the deployment can serve the write: both
`TASKQ_ADMIN_ACTIONS_ENABLED` and `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` on, a Backend wired, and at
least one filter the bulk write can express. The archived tab offers none, because archived rows are
already terminal.

The flow is review, then write. `GET /jobs/bulk-cancel` carries the applied list filters and shows
what the write would touch: the target, the number of cancellable jobs that match, and every filter
it had to leave out. Both the review and the POST probe the target through the configured
`Backend` (`list_cancel_candidates`, bounded at the cap plus one), so the population the page shows
is the population the write would touch in that backend's store. `POST /jobs/bulk-cancel`
re-verifies the reviewed set and cancels it through `Backend.cancel_where` with `max_affected` set
to `TASKQ_ADMIN_BULK_CANCEL_MAX`.

What a bulk cancel can match on:

| Filter | Applied as |
|---|---|
| `queue` | exact match |
| `status` | exact subset, and only statuses you chose explicitly |
| `identity_key` | exact match |
| `tags` | overlap (any of the listed tags) |

The jobs list also has `actor`, `search`, `fairness_key`, `time_range`, `time_from`, `time_to`, and
`error_class`, and a bulk cancel cannot express them. Two consequences, both deliberate:

- A filter with no operand the write understands (only `actor`, say) is refused with `400` rather
  than silently cancelling every job it matches.
- When unmapped filters accompany a mapped one, the review page names each dropped filter and says
  the target is wider than the list the operator came from, and the confirmation is explicit. The
  warning is not dismissible: the operator is about to cancel a superset of what they filtered.

The list's default status set is a rendering convenience, not an operator choice, so it never
becomes a predicate here. A filter left blank on `status` means "every cancellable state":
`pending`, `scheduled`, and `running` jobs whose cancel has not started. Interactive cancel of a
running job is cooperative: it is asked to stop and writes its own terminal state.

Bounds and refusals:

- The review count is a bounded probe, never a whole-table `COUNT(*)`: it stops at
  `TASKQ_ADMIN_BULK_CANCEL_MAX + 1`, which is enough to tell "at the cap" from "over it".
- The probe and the write use the same eligibility predicate on the same backend, so review and
  confirmation describe one store and one population contract. The digest checks that contract's
  current set at confirmation; it does not make the subsequent batched write atomic.
- A target above the cap is refused with `409` and **zero writes**; narrow the filter and review
  again.
- The confirmation carries a digest of the reviewed set's job ids (a hidden form field, not a
  number the operator reads). If the eligible set changed in any way before the POST - a job
  left it, a different job arrived, the count alone surviving - the run is refused with `409`
  and zero writes so the operator reviews the current set instead of cancelling jobs they never
  saw. A POST without its review context (no digest field) is a `400`.
- The write itself carries the cap, so rows that appear between the probe and the write cannot push
  a run past it. When the write stops at the cap the response says so and names the limit.

The write runs through the same bounded-drain machinery as the CLI and the client
(`JobsClient.cancel_where`): committed batches, batched `job_events` writes, then a post-commit
NOTIFY to each claimed worker. A mid-run failure therefore leaves partial progress; the response
says how far it cannot tell, and re-running converges (the drain skips rows already cancelled).

The optional `reason` is bounded at 512 characters (the audit column's own limit, refused with
`400` above it rather than truncated) because one submitted value is copied onto every affected
job's `cancel_request` event.

### Audit trail

Every admin-UI operator mutation records one row in the `{schema}.admin_audit`
table (migration `01.00.19_03_pre_admin_audit`): **who** did **what** to
**which target**, **why**, and when. The table exists because before it, an
admin mutation left no principal anywhere - the auth dependency verified the
session and then its identity was discarded, so "who cancelled this job?"
was unanswerable from the database.

What is recorded per mutation:

| Route | `action` | `target_type` | `reason` / `detail` |
|---|---|---|---|
| `POST /jobs/{id}/cancel` | `job.cancel` | `job` | reason from the cancel form; the principal is also folded into the job's `cancel_request` event in `job_events`, so the per-job event log carries it |
| `POST /jobs/{id}/retry` | `job.retry` | `job` | |
| `POST /jobs/{id}/snooze` | `job.snooze` | `job` | reason from the snooze form; detail: `requested_delay_seconds` and the resulting `scheduled_at`. The same information lands in the job's `state_change` event with `reason: "admin_snooze"` |
| `POST /jobs/bulk-cancel` | `job.bulk_cancel` | `job_set` | one summary row per run that affects at least one job: the target (`target_id` is the applied predicates), the dropped filters, `limit`, `reviewed_digest`, `duration_ms`, and `cancelled_directly` / `cancel_requested` / `cap_reached` (or `status="failed_unknown"`, `reviewed_digest`, `duration_ms`, and `error_type` on a mid-drain failure) |
| `POST /schedules/{id}/enable` | `schedule.enable` | `schedule` | |
| `POST /schedules/{id}/disable` | `schedule.disable` | `schedule` | |
| `POST /schedules/{id}/skip` | `schedule.skip` | `schedule` | detail: the computed `next_fire_at` |
| `POST /schedules/{id}/run` | `schedule.run` | `schedule` | detail: the enqueued job id |
| `POST /actors/{actor}/deregister` | `actor.deregister` | `actor` | detail: the `force` / `purge_queue` flags, and the purge's scope (the queue name, whether its definition row was purged, jobs cancelled, schedules disabled, terminal jobs left) |
| `POST /rate-limits/{bucket}/reset` | `rate_limit.reset` | `rate_limit_bucket` | only when reset is enabled (`TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=true`) |
| `POST /queues/{queue}/pause` | `queue.pause` | `queue` | detail: `paused=true` and the exact queue name (preserved even when `target_id` is truncated) |
| `POST /queues/{queue}/resume` | `queue.resume` | `queue` | detail: `paused=false` and the exact queue name (preserved even when `target_id` is truncated) |
| `POST /queues/{queue}/max-concurrent` | `queue.set_max_concurrent` | `queue` | detail: `max_concurrent` (the new cap, `null` when cleared to unlimited) and the exact queue name (preserved even when `target_id` is truncated) |
| `POST /queues/{queue}/max-concurrent-per-key` | `queue.set_max_concurrent_per_key` | `queue` | detail: `max_concurrent_per_key` (the new per-partition budget, `null` when cleared) and the exact queue name (preserved even when `target_id` is truncated) |
| `POST /dead-letters/{id}/redrive` | `dlq.redrive` | `dead_letter` | detail: the outcome status and, when a clone was queued, its `redriven_job_id` |
| `POST /dead-letters/{id}/discard` | `dlq.discard` | `dead_letter` | the operator's reason from the discard form |
| `POST /dead-letters/redrive` (bulk) | `dlq.redrive` | `dead_letter` | one summary row per run: the target (`target_id` is the filter criteria, or `all-open` for the whole-queue confirmation), `limit`, and the `examined` / `redriven` / refusal-breakdown counts |
| `POST /dead-letters/discard` (bulk) | `dlq.discard` | `dead_letter` | one summary row per run: the same target fields, `limit`, `discarded`, and the operator's reason |

Semantics worth knowing:

- **The principal is the auth dependency's subject.** For the shipped OIDC
  and SAML dependencies that is the `subject` claim of the session. A custom
  `auth_dependency` passed to `create_router()` may return any principal; its
  `subject` attribute (or the string itself) is recorded. When the router
  runs with **no** auth dependency (dev deployments only; startup fails
  closed everywhere else), the explicit subject `anonymous` is recorded, so
  a dev-system row is never mistaken for an attributed one. The subject's
  shape is constrained at the audit boundary, not trusted: control characters
  (NUL, newlines, ESC) are escaped, and the recorded subject is capped at
  512 characters. A buggy or hostile auth dependency therefore cannot write
  an unbounded row, forge a log/page structure, or break the text bind -
  it also cannot block the mutation it arrived on.
- **Same transaction where possible.** The schedule mutations, actor
  deregistration, the queue pause/resume routes, the queue cap route, and the
  job snooze route write their mutation and audit row in one transaction: an
  audit insert that fails rolls the mutation back (including a COMMIT
  that fails after both statements
  succeeded - both roll back). The job snooze route reaches that guarantee
  through `backend.snooze_job_with_conn`, which owns no transaction of its
  own and joins the route's. The job cancel/retry
  mutations go through the backend, which commits its own transaction, so
  the audit row is written immediately after the backend call reports
  success; a failure to record it is logged (`admin-audit-record-failed`)
  but does not fail a mutation that already landed.
- **No success row is recorded for a no-op.** The 403 disabled paths, 404s,
  409 conflicts, CSRF rejections, and operator-snooze refusals write no audit
  row. A single-entry redrive
  replay (the same `request_id` resubmitted by a rendered form) is the same
  no-op: the row and its linkage belong to the request that actually redrove
  the episode, so the replay answers `303` and writes nothing. A cancel that
  lost the race (the backend reports a cancel request already in flight)
  applied nothing itself, so it writes no row and never folds its operator onto
  the other writer's event. Bulk runs follow the same
  rule: a completed bulk run writes its one summary row only when at least one
  episode was redriven or discarded; a run that matched nothing, or whose
  matches were all refusals, writes none. A failed bulk run instead writes a
  summary whose detail has `status="failed_unknown"` and the exception's
  `error_type`, with no invented outcome counts: the failure may have landed
  before the first batch or between batches, and the response cannot say how
  far it got.
- **When the audit record itself fails, the answer depends on the transaction
  shape, and both halves are honest about it.** For the same-transaction
  mutations, fail-closed is possible and it is what happens: the mutation
  rolls back with the failed insert. For the backend-mediated mutations the
  backend call has ALREADY committed when the audit write runs - there is no
  fail-closed option that tells the truth (reporting failure would invite a
  retry of a landed mutation), so those degrade to warn-mode: the failure is
  logged (`admin-audit-record-failed`) AND counted on the
  `taskq.admin.audit.record_failed` OpenTelemetry counter (attribute
  `operation` is `record` for the audit row, `fold` for the cancel-event
  fold; `action` names the mutation). **Alert on a nonzero rate of that
  counter**: a wedged pool or an unmigrated schema can keep the trail
  degraded indefinitely, and the counter is the only signal that survives a
  log-retention window. This is a deliberate operator preference question
  answered by transaction shape rather than a setting: where atomicity is
  reachable it is enforced, where it is not, the mutation tells the truth
  and the metric carries the alarm.
- **No foreign key to jobs, on purpose.** The trail's targets are exactly the
  rows routine maintenance prunes, archives, and deregisters; an FK would let
  that maintenance erase the record of who did what. `target_id` stays
  readable after the target is gone, and the job detail page renders the
  per-job trail for live and archived jobs alike.
- **Checking whether the table has landed? Probe the ledger for
  `01.00.19_03:pre`, not `01.00.19_01:pre`.** The `01.00.19_01` slot belongs
  to the fence-probe index migration, so a `01.00.19_01:pre` ledger row can
  exist while the audit table is still missing - and because the
  backend-mediated mutations degrade to warn-mode when the table is absent,
  nothing else announces the gap. The audit table's own migration is
  `01.00.19_03_pre_admin_audit`.

**Retention:** no sweep touches `admin_audit`; rows accumulate for the life
of the schema. That is deliberate - a silent retention window is a hole in
the trail wearing a policy's clothes. If your compliance regime needs a
bound, archive and truncate the table deliberately on your own schedule.

---

## Routes

All `GET` routes are read-only: the pages render HTML and the `/api/*` routes answer JSON. Admin-action `POST` routes (queue pause/resume, cancel, retry, snooze, bulk cancel, schedule management, rate-limit reset, dead-letter redrive/discard) are CSRF-protected write operations. Every page is reachable from the top navigation bar (Fleet, Queues, Jobs, History, Insights, Workers, Actors, Batches, Workflows, Schedules, Rate Limits, Reservations, Leader, Dead Letters); the job detail page is linked from any job ID in the lists. Hosts adding their own form routes to the embedded admin register them on `bundle.router` and protect them with the public `validate_csrf`. See [Adding your own CSRF-protected form routes](#adding-your-own-csrf-protected-form-routes).

Every route checks its database connection out with a bound (including workflow-action routes): a checkout that does not arrive within `TASKQ_ADMIN_ACQUIRE_TIMEOUT` (default 5 s; the pool is exhausted or Postgres is not answering) is answered with `503` and `Retry-After: 2`, and logged as `pool-acquire-timeout` with the pool's occupancy. The query itself is bounded by the pool's `command_timeout` (`taskq ui serve` sets one).

### `GET /admin/`

The Fleet overview console: the whole fleet on one screen, and the admin UI's front door. It renders the same bounded snapshot `GET /admin/api/fleet` serialises: both routes read through the same five-second single-flight memo, so a page refresh and an API poll inside one window cost one six-read checkout. The page writes no SQL of its own; every number comes from `taskq.insights`.

**Query parameters:**

| Parameter | Required | Description |
|---|---|---|
| `window` | No (default `24h`) | The trailing window the failure, trend and wait reads bound. The same closed set the insights page and the API offer: `1h`, `6h`, `24h`, `7d`. |
| `live` | No (default `on`) | `on` keeps the page's refresh transport running; `off` pauses it. Values outside `on`/`off` are a `400`. |

Returns `400` for an unknown `window` value, an invalid `live` value, or any query parameter the page does not declare, the same undeclared-filter contract every admin page serves.

**The page:**

- **Four key indicators**: the failure counts for the window beside the prior equal window; the claim-latency card (the worst queue's clean p95, naming that queue, plus the exact clean and deferred sample counts; a p95 is not an average, so no cross-queue average is invented); the open dead-letter depth with its oldest-open age (a `+` and a sampled-floor note when the bounded read stopped at its cap); and the size of the queue page with how many queues carry at least one verdict.
- **Failure trend**: terminal failures and crashes per bucket across the current and prior windows (`2 × window`). Bar heights are relative to the snapshot's busiest bucket, so they compare shape within one chart rather than across refreshes; a `<details>` element discloses a table of the same buckets (start instant, failed, crashed) so assistive technology and exact reading never depend on the visualization.
- **Queue table**: per queue, its stored configuration (`mode`, pause state, `max_concurrent`, `max_concurrent_per_key`), due work against the capacity that can serve it, queue-cap slot occupancy, clean p95, and its triage verdicts. The verdicts are the shared helper's reading, so a queue says the same thing here and on the insights page: paused suppresses capacity and fault noise, promotion-stalled is a single-snapshot signal (scheduled work due more than five minutes ago still unpromoted) to confirm on the next snapshot, an uncapped-actor queue with a live worker is unbounded rather than unservable, and a healthy queue renders no badge. The page is capped at 200 queues and says so when the cap cut the fleet; the API's `queues_truncated` reports the same fact.

The snapshot metadata renders the database-clock instant as a `<time>` element and the static statement that the answer is cached up to 5 seconds. It rides inside the HTMX fragment, so a poll advances the timestamp with the numbers it dates. There is no ticking counter, and `cache_age_s` on the JSON body reports the same staleness numerically.

**Pause and resume without JavaScript.** `?live=off` is served as markup: with live updates off the page carries neither the htmx poll nor the `<meta http-equiv="refresh">`, so it stays frozen until the operator follows the **Resume live updates** link, and with them on it carries exactly one transport for the deployment's mode (the htmx data-fragment poll in real-time mode, the meta refresh in polling mode, never both). If Redis becomes unavailable during htmx polling, the next tick receives an `HX-Redirect` to the same URL, whose full polling-mode page installs the meta refresh instead of silently stopping. A poll tick swaps only the snapshot metadata and data: the heading, window picker and Pause link are page chrome, so a tick never moves their focus. Interactive tables refresh out of band, preserving an open trend table, keyboard focus, and horizontal reading position. That is WCAG 2.2.2 pause/resume satisfied in server-rendered HTML and links alone. `live` is deliberately outside the snapshot memo key: it changes how the page refreshes, never what was read.

**Strict CSP.** The trend bars take their height from quantized steps compiled into `src/taskq/web/static/admin.css` and selected by a `data-level` attribute, so the page ships zero inline `style` attributes, zero `<style>` elements, zero inline executable scripts, and zero external assets: it satisfies a host policy of `style-src 'self'` and `script-src 'self'`. Every database-derived value (queue names included) is escaped by Jinja autoescaping; no template uses `|safe`.

### `GET /admin/queues`

Queue overview. Lists all queues that have jobs in `pending`, `scheduled`, `running`, or `failed` state, plus every queue that has a stored `queues` row even when it holds no active jobs (its pause state and its concurrency cap are the reason an operator opened the page). For each queue shows the count of jobs in each of those four statuses, the number of live workers subscribed to it, a stranded count, its **State** (`Running`, or `Paused <age>` with the pause instant in the tooltip), and its **Capacity**: the stored `queues.max_concurrent` and how many of its slot rows are currently **held**, plus a `draining` badge when the cap shrank or was cleared while jobs were still running above it. A queue with no stored cap reads `unlimited`. The draining count is the operator's signal that a retired surplus is still winding down: those slots will never be handed out again, and they disappear as their holders finish. The roll-up is capped at 200 queue labels and says so when the cap is reached; there is no pagination.

The **State** column also carries the pause/resume control (`POST /admin/queues/{queue}/pause` and `/resume`, below). It renders read-only when admin actions are disabled on the deployment, like every other mutation control. Pause is intentional operator state and is shown as a neutral badge, never as a fault: it stops new claims while running jobs finish and cron keeps producing onto the queue, so a paused queue's depth climbing is expected, not starvation. See [ops.md: Pausing a queue](ops.md#pausing-a-queue).

The **Capacity** column is read-only: the overview re-renders every 2 s, and an inline editor would have its focus and typed value destroyed mid-edit. It carries an **Edit** link to the queue detail page's `#queue-capacity` section (`GET /admin/queues/{queue}`, below), which owns the cap editor on a page that suppresses auto-refresh, so typing is never wiped. The link renders only when admin actions are enabled on the deployment, like the pause control.

The page refreshes with exactly one transport per mode: in real-time mode the htmx poll re-renders the table fragment alone (no full-page meta refresh), so a poll tick costs one fragment request, not a whole-document reload; in polling mode the meta refresh is the page's only refresh and it keeps working without JavaScript — the two never run together (that was the double-fetch).

The **Live Workers** column counts workers whose `last_seen_at` falls inside the `TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` window, per queue subscription. It is the same read the leader's queue-depth sampler runs (`statement_timestamp()` bound over `workers_last_seen_idx`), so the page, the orphan banner, and the stranded-jobs detector all agree on which worker counts as alive. A queue with pending depth and zero live workers is unserved; that is the condition the `TaskQQueueUnserved` alert fires on.

The **Stranded** column counts pending and scheduled rows whose routing queue cannot dispatch them: the actor has no `actor_config` row, or no live worker serves the queue dispatch routes the row on (a re-pended row routes on its actor's stored assignment, not its own label). It mirrors ONLY the stranded-jobs detector's two dispatch-invisible routing legs, grouped by routing queue instead of by actor — not the detector's `stamp_unresolved` leg (a dead hold stamp is not a routing condition) and not its run-scoped `workflow_root_missing` leg; the predicate reads only the `pending`/`scheduled` partial indexes (`jobs_dispatch_idx`, `jobs_scheduled_wake_idx`) and `workers_last_seen_idx`. A non-zero count is red; both strand shapes mean the depth column will not move no matter how many workers you add until the underlying condition is fixed.

### `GET /admin/queues/{queue}`

Queue detail page. Lists jobs in the named queue filtered by `status` (query parameter; allowed values: `pending`, `scheduled`, `running`, `failed`, `crashed`, `abandoned`, `cancelled`, `succeeded` — anything else is `400`; default: `pending`). Results are paginated at 100 rows using keyset pagination on `(scheduled_at, id)`.

The page also carries the queue's **capacity section** (`#queue-capacity`): the stored `queues.max_concurrent` with how many of its slot rows are **held**, a `draining` badge when a shrink or clear has retired surplus slots that are still finishing, an accessible `unlimited` label for a queue with no stored cap, and a paused badge when the queue is paused. The same section carries the queue's **per-partition budget** (`queues.max_concurrent_per_key`, `unlimited` when none) and its editor, which posts to
`POST /admin/queues/{queue}/max-concurrent-per-key`; on a `strict_fifo` queue the editor explains that the budget needs `round_robin` and names the command, because the write refuses it there.

Below the capacity section the page renders **Active partitions**
(`#queue-partitions`): one row per tenant partition of the queue holding leased
slots right now, with the partition's digest (the prefix its log lines carry,
never the fairness key), every live slot it holds, and an `at cap` mark when
its live rows below the current budget reach that budget. Total holds can
exceed the budget after a shrink; the winding-down surplus does not suppress
new claims. The stored per-partition budget reads `none` when the queue
carries none. The table is one
page of complete partitions; the *More partitions* link carries the cursor. A
queue with no partition holding work says so instead of rendering an empty
table. The cap editor lives here rather than on the overview because this page suppresses auto-refresh, so focus and typed text survive editing. When admin actions are enabled, the section carries the cap form (`POST /admin/queues/{queue}/max-concurrent`, below): a number field pre-filled with the stored cap and bounded `1..10000`, an associated label, and **Set** / **Unlimited** buttons whose accessible names name the action and the queue (WCAG Label in Name). On a deployment with actions disabled the section renders read-only, with no form.

**Query parameters:**

| Parameter | Required | Description |
|---|---|---|
| `status` | No (default `pending`) | Filter by job status. |
| `cursor_at` | No | ISO 8601 timestamp cursor for the next page. Must be provided together with `cursor_id`. Read as UTC: a timestamp without an offset is taken as UTC and any explicit offset is normalized, so the page turn keys the same rows regardless of the server's local zone. |
| `cursor_id` | No | UUID cursor for the next page. Must be provided together with `cursor_at`. |
| `cursor_dir` | No | `next` (default) or `prev`: a `prev` turn walks from the cursor back toward the top of the display order. |
| `partitions_after` | No | Cursor for the next page of the **Active partitions** table (the value the page's own *More partitions* link carries). A cursor the page cannot have produced is a 400 rather than a silently restarted page. |

Returns `400` if `status` is not an allowed value, if only one of `cursor_at` / `cursor_id` is provided, if a non-empty `cursor_at` is not a valid ISO 8601 timestamp (whitespace-only values included), or if the request carries a query parameter the page does not declare (the declared set is exactly the table above). An empty `cursor_at` retains its clearing behaviour; a whitespace-only cursor paired with `cursor_id` never falls back to page 1.

**The undeclared-filter contract.** FastAPI silently drops query parameters a route does not declare, so a mistyped filter (`actr=` for `actor=`) would render the page 200-unfiltered — the ask ignored without a word. The routes that share this contract — including the jobs list and count, history page, queues overview and detail, batches pages, and workers overview and detail — refuse instead: any query parameter outside the route's declared set is a `400` naming the offending key and what the route accepts. A bookmarked URL or integration carrying an undeclared parameter receives the `400`; remove the stale parameter from the URL.

### `POST /admin/queues/{queue}/pause`

Pauses a queue: new claims stop on every worker's next dispatch round, running jobs finish, and cron keeps producing onto the queue. Creates the queue's `queues` row if it has none, and keeps the original pause instant on a repeated pause (so the state and `taskq.queue.paused_age_seconds` never reset under a controller that re-asserts the hold). The mutation and its `queue.pause` audit row commit in one transaction, so the queue can never change state without the record of who changed it. Returns `403` if `admin_actions_enabled` is `false` (checked before CSRF, so a disabled deployment answers the configuration message) or if the CSRF token is missing/mismatched, `400` if the queue name is not a valid queue name, and redirects (`303`) to `/admin/queues` on success. See [ops.md: Pausing a queue](ops.md#pausing-a-queue).

### `POST /admin/queues/{queue}/resume`

Resumes a paused queue: every worker listening on the queue-control channel is woken as the row commits, so draining starts within the notification's latency rather than at the next poll interval. A worker that misses the notification picks the resume up when the 30-second queue-state cache TTL expires. Audited as `queue.resume` in the same transaction. Same status codes and redirect as pause.

### `POST /admin/queues/{queue}/max-concurrent`

Sets or clears a queue's fleet-wide leased-slot concurrency cap. The form carries `action=set` with a `max_concurrent` whole number between `1` and `10000` (the practical leased-slot ceiling — every cap materialises one slot row per unit), or `action=clear` for unlimited. The write is transactional and live: the `queues` row and the queue's slot bucket in `reservation_slots` are reconciled in one transaction together with the `queue.set_max_concurrent` audit row (an audit failure rolls back all three), and the queue-control notification makes every worker serving the queue re-read the cap as it commits. A shrink or clear marks the surplus slots `draining`, so even a worker that has not refreshed yet cannot serve them; they retire as their holders finish. There is no `0` state - `0` is a `400`; an emergency drain to zero belongs to `taskq actor-config set --max-concurrent 0`, which is per-actor. Returns `403` if `admin_actions_enabled` is `false` (checked before CSRF, so a disabled deployment answers the configuration message) or if the CSRF token is missing/mismatched, `400` if the queue name is not a valid queue name or the submitted cap is not a whole number inside that range (validated before any connection is checked out, so a malformed submission writes nothing), and redirects (`303`) to `/admin/queues/{queue}` on success, landing the operator back on the detail page where the new cap and its occupancy are visible. See [rate-limiting.md: Queue-level concurrency cap](rate-limiting.md#queue-level-concurrency-cap).

### `POST /admin/queues/{queue}/max-concurrent-per-key`

Sets or clears a round-robin queue's per-partition (per fairness key)
concurrency budget. The form carries `action=set` with a
`max_concurrent_per_key` whole number between `1` and `10000`, or
`action=clear` for no per-partition budget. A budget binds only under
round-robin dispatch, so the write itself refuses one on an absent or
`strict_fifo` queue and the route answers that refusal as a 400 naming the fix
(set the mode first); nothing is written. The change holds no slot rows:
partition buckets are materialised lazily by admission and reconciled against
the stored value, so the write is one `queues` row update plus its
`queue.set_max_concurrent_per_key` audit row, committed together. Redirects
(303) to the queue detail page.

### `GET /admin/insights`

The operational-insights page. Renders the `taskq.insights` read layer's surfaces — the same statements `docs/guides/insights.md` documents — over a single pool checkout. The route writes **no SQL of its own**: every number comes from the module's parameterized statements (`fetch_wait_distribution`, `fetch_queue_imbalance`, `fetch_actor_backlog`, `fetch_overprovisioning`, `fetch_drain_estimates`, `fetch_cron_ledger`), so a shape change in the SQL layer cannot drift from the page.

The page refreshes with exactly one transport per mode — the queues page's split, insights edition: in real-time mode the page's body polls itself (`hx-get` of the page's own URL, so the `window` and `per_actor` selections survive every tick), and a tick re-renders the body fragment alone, never the whole document — the body's six reads are archive-UNION aggregates, and the meta refresh would re-run all six every interval; in polling mode the meta refresh is the page's only refresh and it keeps working without JavaScript. The two transports never run together (that was the double-fetch).

**Query parameters:**

| Parameter | Required | Description |
|---|---|---|
| `window` | No (default `24h`) | The trailing window every windowed read bounds. Closed set: `1h`, `6h`, `24h`, `7d` (`taskq.insights.INSIGHTS_WINDOWS`). There is no all-time entry — on hypertables all-time IS the archive retention. |
| `per_actor` | No (default `false`) | Groups the wait-distribution table per (actor, queue) instead of per queue. Values: `true`/`1`, `false`/`0`. |

Returns `400` for an unknown `window` value, an invalid `per_actor` value, or any query parameter the page does not declare (the undeclared-filter contract above).

**Sections:**

- **Wait distribution**: per queue (or per actor × queue with the toggle): count / p50 / p95 / max of `started_at - scheduled_at`, terminal rows only, live UNION archive. The **clean** and **deferred** segments render as separate rows. **deferred** marks an actor's own `Snooze` or a rate-limit/reservation denial; an operator snooze leaves both deferral counters untouched and stays **clean**. Both segments measure only the final due-to-claim leg because a deferral moved `scheduled_at` forward, so the deferred time is excluded by construction. The two segments have different SLOs; read them separately.
- **Fleet imbalance**: per queue: due depth, armed (future-scheduled) depth, live workers, effective capacity (summed actor `max_concurrent` × live workers), utilization, oldest-due age, and the queue's triage verdicts. The verdicts are the same reading `GET /admin/api/fleet` reports, from one shared helper (`taskq.web.admin._verdicts.queue_verdicts`), so the two views cannot disagree about a queue:
  - **Paused**: the queue has a stored pause instant. Pause is intentional operator state, so it suppresses every capacity and fault badge: depth climbing on a paused queue is expected.
  - **Promotion stalled**: a `scheduled` row whose due time passed more than five minutes ago is still unpromoted (a single-snapshot signal; confirm it on the next one). Future-armed rows are never counted.
  - **Unservable**: there is due work and nothing can take it: no live worker subscribed, no actor routed to the queue, or every routed actor capped at `0`. A queue with a live worker and only uncapped actors is **not** unservable: it is unbounded, so its utilization is undefined and it earns no badge. With no live worker, due work is still unservable.
  - **Over capacity**: utilization past the high-water mark (strictly over `1.0`; exactly `1.0` is balanced).

  An unpaused queue can carry several fault badges at once, in that triage order; a healthy queue renders none.
- **Actor backlog** — per (actor, queue) against the actor's ROUTED queue: backlog, running, max concurrent, saturation, unservable backlog (what is still waiting after the next full claim wave). On `wf`, `running` includes each live workflow run's root row, which holds no dispatch slot: `saturation` can read at or above 1 and `unservable_backlog` can be positive while dispatch still admits the actor's steps.
- **Drain estimates** — per queue: due depth ÷ realised window throughput, rendered as a human duration (`13m`, `2h 5m`). **A queue whose window carried no traffic says "no traffic in the window — estimate undefined" and renders no eta** — never eta=0, which would read as "already drained". The armed wave (future work the estimate excludes) is beside it.
- **Overprovisioning** — per queue: live workers, due depth, window completions, and the idle-fleet verdict. A flagged queue (live workers, zero due depth, fewer than one completion per worker in the whole window) renders an **"Idle fleet · {window}"** badge with the window named on it — a single-window flag is a hypothesis; sustain it across windows before shrinking the fleet.
- **Cron fan-out ledger** — per schedule: fires and cleared for the window, the same pair for the prior equal window, outstanding (windowless) backlog, and the **"Runaway" badge, which renders only when fires outran clearance in BOTH the current and the prior window** — one window is a burst; two consecutive is the trend.

Read `docs/guides/insights.md` for each metric's confounds (wait-per-attempt semantics, the archive retention floor, DST `allof` fan-out, budget-deferred fires) — the page renders the numbers; that guide says how to read them.

### `GET /admin/api/fleet`

The fleet snapshot as one JSON document: the failure windows and trend, the claim-latency card, the open dead-letter depth, and the bounded per-queue page with its triage verdicts. It is the machine-readable half of the Fleet console and the sibling of the insights page, and it reads the same `taskq.insights` statements, so neither surface can drift from the SQL layer or from the other. Bodies are serialized by `taskq._json`, and absent metrics are explicit `null`s (a percentile with no samples, an age with no row), never omitted keys and never synthetic zeros.

**Query parameters:**

| Parameter | Required | Description |
|---|---|---|
| `window` | No (default `24h`) | The trailing window the failure, trend and wait reads bound. The same closed set the insights page offers: `1h`, `6h`, `24h`, `7d`. |

Returns `400` (a JSON envelope, never an HTML page) for an unknown `window` or any query parameter the endpoint does not declare. Authentication is the router's own: the endpoint inherits the same fail-closed auth dependency as every admin page.

**The read is bounded and it is all-or-nothing.** One connection checkout runs six reads, each in its own `READ ONLY` transaction preceded by a transaction-local `SET LOCAL statement_timeout = '2000ms'`, with a 6 s aggregate snapshot deadline across all six reads (checkout acquisition itself remains governed by `TASKQ_ADMIN_ACQUIRE_TIMEOUT`). The statements are exact aggregates over windows and limits, not row batches, so an overrun aborts instead of holding a long transaction open. Mapped connectivity or capacity outages answer `503` (`postgres_unavailable` on `/api/fleet`, or the retrying branded outage page on `/`), statement or aggregate timeouts (`QueryCanceledError` / `TimeoutError`) answer `503` (`postgres_timeout` with `Retry-After: 5` on `/api/fleet`, or the non-retrying branded timeout page on `/`), and ordinary SQL errors remain `500`; failed snapshots cache nothing. The queue page is capped at 200 rows (the insights layer's own ceiling), ranked paused first, then queues holding work, then idle queues by name, and `queues_truncated` says whether the cap cut anything. The document is memoized per app for five seconds with single-flight sharing, so concurrent viewers cost one snapshot: `cache_age_s` reports how stale the answer is and `cache_ttl_s` the bound.

**Document:**

| Field | Description |
|---|---|
| `window` | The window the failure and trend reads used. |
| `as_of` | The database-clock instant the failure summary was read at (`statement_timestamp()`), which dates the whole snapshot. |
| `cache_age_s`, `cache_ttl_s` | Seconds since this document was read, and the staleness bound it is served within. |
| `failures.current` / `failures.prior` | `failed` and `crashed` counts for `[as_of - window, as_of]` and the equal window before it, live rows UNION the archive. |
| `failures.trend` | One entry per bucket over `2 × window`, newest last, each with `bucket_start`, `failed` and `crashed`. Empty buckets are present with zero counts: a missing bucket would read as a gap in the data. |
| `claim_latency` | The worst queue's clean p95 (`worst_clean_p95_queue`, `worst_clean_p95_s`) plus the exact `clean_count` and `deferred_count` samples across the returned queue rows. A p95 is not an average, so no cross-queue average is invented; `null` when the page carried no clean samples. |
| `dead_letters` | `open_count` (the sampled floor when truncated), `depth_capped`, `oldest_open_at` and `oldest_open_age_s` (`null` when nothing is open). |
| `queues` | One entry per queue on the page: stored configuration (`mode`, `paused_at`, `paused_age_s`, `max_concurrent`, `max_concurrent_per_key`), queue-cap occupancy (`held_slots`, `draining_slots`), the status census (`pending_count`, `due_pending_count`, `oldest_due_pending_age_s`, which is `null` when no pending rows are currently due, `scheduled_count`, `due_scheduled_count`, `oldest_due_scheduled_age_s`, `running_count`), the actor-derived capacity facts (`live_workers`, `actor_capacity`, `effective_capacity`, `utilization`, `routed_actor_count`, `uncapped_actor_count`; the two actor counts are `null` when the imbalance read has no row, notably for an idle queue routed only by uncapped actors, rather than a fabricated zero), the wait segments (`clean_latency`, `deferred_latency`, each with `count`, `p50_s`, `p95_s`, `max_s`), and the triage `verdicts` (see the insights page's **Fleet imbalance** above for their meaning). A missing stored cap or an undefined utilization is `null`. |
| `queues_truncated` | Whether the 200-queue page cut the fleet. |

### `GET /admin/history`

Historical job list. Shows completed (terminal) jobs from both the live `jobs` table (not yet pruned) and the `jobs_archive` table (already pruned). Rows are ordered newest-first by the walk's sort key `(COALESCE(finished_at, '9999-12-31 23:59:59+00') DESC, created_at DESC, id DESC)` — a row with no `finished_at` sorts to the top of the walk under the COALESCE ceiling rather than sitting on the far side of a seam the cursor could not describe. Results are paginated at 50 rows using keyset pagination on that same three-column tuple.

A metrics bar at the top of the page shows the total result count (capped at "1000+" for large result sets), per-status counts, and the overall success rate for the filtered result set.

The **Error** column carries the job's `error_class` as a monospace badge (`—` when the row has none). The `error_class` filter is exact equality on that class, never a substring match: `?error_class=ValueError` must not return `ValueErrorInHandler`. The filter field suggests the classes the fleet actually recorded through a bounded facet (up to 50 candidates from each of the archive and live tables, capped at 50 overall, refreshed at most once every 30 seconds and shared by every render in that window); a failed facet read degrades to no suggestions, and the exact-match filter keeps working from a typed class. The filter rides both page-turn links.

**Query parameters:**

| Parameter | Required | Description |
|---|---|---|
| `status` | No (default: all terminal) | Filter by status. Repeatable: `?status=succeeded&status=failed`. The closed set is the eight job statuses and the page's filter offers all eight; the default selection is the five terminal ones (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`). A non-terminal value matches the live table's not-yet-terminal rows — `jobs_archive` holds terminal rows only. |
| `actor` | No | Substring match on actor name (case-insensitive `ILIKE '%...%'`), the same match the jobs page applies. |
| `queue` | No | Exact match on queue name. |
| `error_class` | No | Exact match on the job's `error_class`. Blank means no filter; over 128 characters is `422`. |
| `cursor_at` | No | ISO 8601 `finished_at` cursor for the page turn (the `__NULL__` sentinel for a row with no `finished_at`). All three cursor parameters must be provided together. Read as UTC, offsets normalized — the same rule the queue detail page applies. |
| `cursor_created` | No | ISO 8601 `created_at` cursor — the sort key's middle column. |
| `cursor_id` | No | UUID cursor — the sort key's final tie-breaker. |
| `cursor_dir` | No | `next` (default) or `prev`: a `prev` turn walks from the cursor back toward the top of the display order. |

Returns `400` if a `status` value is not one of the eight job statuses, if the three cursor parameters are not all provided together, if a non-empty cursor timestamp does not parse as ISO 8601 (whitespace-only values included), or if any query parameter the page does not declare is present — a filter the page does not declare is refused, never silently ignored. Empty cursor parameters retain their clearing behaviour; whitespace-only timestamps in a complete cursor never fall back to page 1.

The **Status** filter is the same shared strict-CSP combobox the jobs page renders (one Jinja macro, `_partials/status_combobox.html`, one `statusCombobox` component): selected statuses show as chips (three inline, the rest counted by a `+N more` badge), Escape closes the dropdown and returns focus to its trigger, and a JS-disabled browser keeps a label-bound native multi-select preloaded with the server's selection. The page ships no meta refresh and no poll: a reload would wipe the actor/queue/error-class text an operator is typing and close the dropdown mid-selection. Press **Filter** to re-run the query.

Archived rows (from `jobs_archive`) are shown with an "archived" badge in the Source column. Still-live terminal rows (not yet pruned from `jobs`) are shown as "live".

### `GET /admin/jobs`

Job listing page with "Live Jobs" and "Archived" tabs. Supports filtering by status (multi-select), actor (substring match), queue, error class (exact match), time range, identity key, fairness key, free-text search (matches job ID or actor), and tags. Results are paginated at 50 rows using keyset pagination and can be sorted by created_at, started_at, actor, queue, status, or attempt. HTMX partial refreshes update the table without a full page reload. The table is polled at `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` whenever the Live Jobs tab is open; with the live toggle on, an SSE stream (`/admin/sse/jobs`, PG `LISTEN` on the schema's events channel) additionally brings a refresh forward the moment an event arrives. The events channel carries only the running-job cancel fast-path today; terminal writes and dispatch do not NOTIFY it, which is why polling stays the source of truth and SSE is an accelerator, never a replacement.

Sorting by `started_at` ascending together with a `status=running` filter is the "running longest" view: the jobs that have held a worker the longest come first. `started_at` is NULL for jobs that have not started, and those rows sort last in both directions (NULLS LAST) so paging through live rows is never interrupted by the not-yet-started tail.

The **Duration** column carries a live twin for exactly that view: a running row has no `finished_at`, so its settled `duration_ms` is NULL while it runs; the cell renders `running_for_ms` instead, the elapsed span since `started_at` computed by the database at render time (`clock_timestamp() - started_at`, the same single-arbiter shape the lease column uses; a Python-clock span would skew by the admin process's offset from the database clock). The live span renders amber with a "still running" tooltip so it cannot be misread as a settled duration, and disappears the row transitions terminal, where `duration_ms` takes over. Because the value is computed server-side on each request, both refresh modes (polling and the SSE-accelerated refresh) re-render it through the same table partial, as fresh as the last refresh.

The **Lease** column (live tab) names the worker holding a running row's lease, and that worker id links to `/workers/{worker_id}`. A lease already past renders the `expired` badge with the full holder in the tooltip, so the zombie-running shape (running row, lease past) reads as expired rather than as a healthy running job; rows with a cancel in flight are carved out of that verdict, as the reclaim sweep carves them. A lease whose locking worker id is absent renders the plain unknown marker instead of a link built from an empty value.

The **Error** column carries the job's `error_class` as a monospace badge beside its status (`—` when the row has recorded no error), so a failure class is visible while the row is still live and after it is archived. The filter is exact equality on that class, never a substring match: `?error_class=ValueError` must not return `ValueErrorInHandler`. The list query selects `error_class` and never `error_message`/`error_traceback`, so triage never drags a job's (unbounded, possibly TOASTed) error text out of the database. The filter rides the sort headers and the Next/Previous links, and so does a page turn of the live poll.

The header's "Showing 1–N of M results" counts the filtered set: `M` is the server's own total for the exact filters that produced the table below, carried on the swapped table fragment itself (`data-total` on `#job-table-container`) and re-read by the page's JS on every swap and poll — never a second count request that could race the swap or describe a different filter set. A visually hidden `role="status"` `aria-live="polite"` region beside it announces the new range once per operator-initiated swap (filter, tab, pagination, sort); the background live poll updates the visible counter silently so a busy queue does not chatter at screen readers. Operator-initiated pagination and sort swaps also move keyboard focus to the start of the swapped table (`#job-table-container` carries `tabindex="-1"`), where a background refresh never steals it.

The table's own action bar carries the bulk-cancel entry point: **Bulk cancel matching jobs** links to
`/admin/jobs/bulk-cancel` with the applied filters, and is rendered only while both opt-ins are on,
a Backend is wired, the live tab is shown, and at least one applied filter is one the bulk write
can express. A link whose only possible answer is a `403`, or that opens an empty target, is not
rendered. It renders as part of the swapped table fragment rather than the page chrome, so it is
re-derived by every filter submit, page turn, and poll, and can never describe a different filter
set than the rows beside it.

**Query parameters (selected):**

| Parameter | Default | Description |
|---|---|---|
| `tab` | `live` | Closed set: `live` (jobs table) or `archived` (jobs_archive table). Blank or unknown values return `400`. |
| `status` | all (live) or terminal (archived) | Repeatable status filter: `?status=pending&status=running`. Values outside the eight job statuses return `400`. |
| `actor` | n/a | Substring match on actor name (ILIKE). |
| `queue` | n/a | Exact match on queue name. |
| `error_class` | n/a | Exact match on the job's `error_class` (ignores rows with no class). Blank means no filter; over 128 characters is `422`. |
| `time_range` | n/a | Named lookback window (`5m`, `15m`, `1h`, `6h`, `24h`, `7d`, `30d`). Blank or omitted means no named range; any other value returns `400`. Explicit `time_from` / `time_to` (ISO 8601 UTC; malformed values return `400`) override `time_range`. |
| `sort` | `created_at` (live) / `finished_at` (archived) | Closed set per tab: `created_at`, `started_at`, `actor`, `queue`, `status`, `attempt` on `live` (plus `finished_at` on `archived`). Blank selects the tab's default column; any unknown column name returns `400`. |
| `order` | `desc` | Closed set: `asc` or `desc`. Blank or unknown values return `400`. |
| `cursor_at` / `cursor_id` / `cursor_dir` | n/a / n/a / `next` | Keyset pagination cursor. Unlike `/admin/history` and `/admin/queues/{queue}` (which return `400` on partial or malformed cursors), `/admin/jobs` resets to unpaged page 1 (`200`) when `cursor_id` is absent/empty (including a lone `cursor_at`) or when a paired cursor is malformed or out of column range. On nullable sort columns (`started_at`, `finished_at`), an empty `cursor_at` paired with a valid `cursor_id` pages within the `NULLS LAST` tail. |

Returns `400` on unknown `tab`, `status`, `sort`, `order`, or `time_range` values (including blank `tab` or `order`, whereas blank `sort` and `time_range` select their defaults), malformed `time_from`/`time_to`, NUL bytes in text/tag filters, oversized tag items, or any undeclared query parameter.

### `GET /admin/jobs/{job_id}`

Job detail. Shows the full job record, attempt history from `job_attempts`, and the event log from `job_events`. Tracebacks are truncated to 2 000 characters with a `(N more characters)` suffix. Returns `404` if the job does not exist.

If the job has already been pruned to `jobs_archive`, the page loads from the archive table instead; attempt history comes from `job_attempts_archive`. An "archived" banner is shown at the top of the page.

**The event log of an archived job is empty by design, and the page says so honestly.** The archive sweep moves the job row to `jobs_archive` and deletes it from the live table; `job_events.job_id` references `jobs` with `ON DELETE CASCADE` and there is no `job_events_archive`, so the move removes the job's event rows with it. The archived page renders the ledger read like the live page does (so it will render events the day an event archive exists) and, when the ledger comes back empty — the only state production reaches — says the history was removed at archive rather than "No events recorded.", which would misread as the job never emitted any.

The job detail page includes a **Cancel** button (for non-terminal jobs), a **Retry** button (for jobs in any terminal state: `succeeded`, `failed`, `cancelled`, `crashed`, or `abandoned`), and a **Snooze** form (for a `pending` or `scheduled` job that is not workflow-owned) with a delay in seconds and an optional reason. All three are CSRF-protected POST forms guarded by a browser `confirm()` dialog, so a double-click or stray Enter cannot fire the write. The forms render only when the deployment can serve them: with `admin_actions_enabled` `false` (the default) the page renders the disabled-actions banner and no forms; with no Backend on the bundle the backend-mediated forms are hidden the same way. On a disabled deployment a direct POST still answers the actionable `403` naming the setting.

The **Snooze** form asks for a delay between 1 second and 2 592 000 seconds (30 days) and a reason that lands in the audit trail and the job's event log. A running job renders no Snooze form: it defers itself with the actor-facing `Snooze`, or the operator cancels it. A workflow-owned row renders none either, for the same reason it renders no Cancel button: the workflow engine schedules its nodes.

The Job State section's **Locked By Worker** value and each attempt row's **Worker** cell link to that worker's page (`/workers/{worker_id}`). A job with no locking worker and an attempt whose worker reference was cleared (the `job_attempts` foreign key is `ON DELETE SET NULL`) render the dash every empty cell uses, so an absent reference never leaves a link to nowhere.

**A non-terminal workflow row renders no Cancel button.** Its cancel belongs to the run, not the node, so the button is replaced by a run-door panel naming the workflow run and the doors that own the cancel. While the workflow surface is enabled, the panel links the run page and names both `taskq flows cancel <run_id>` and `POST /api/runs/<run_id>/cancel`, with those paths prefixed by the admin `base_path` when the router is mounted under one. With the surface disabled, it keeps the run id and CLI command but omits the unregistered page and POST paths. A vanilla job whose `metadata` happens to carry a `flow_id` (with no `step_key`) still gets the ordinary form.

**A terminal workflow row renders no Retry button either.** Its re-arm belongs to the run, not the node, so the button is replaced by a run-door panel naming `taskq flows retry <run_id> <node_key>` for a `failed` node in a non-cancelled run. Other terminal node states and cancelled runs require a new run; for a `__flow__` root the panel also says a new run is the route (the root is not a retryable node). `wf_after_terminal_effect` leaves, `loop.escalation` rows, and vanilla jobs with a coincidental `flow_id` keep the ordinary Retry form.

### `POST /admin/jobs/{job_id}/cancel`

Cancels a non-terminal job by writing a cancel request via `backend.write_cancel_request`. The heartbeat loop will observe the cancel flag and drive the three-phase cancellation protocol. Returns `403` if `admin_actions_enabled` is `false`, `404` if the job does not exist, `409` if the job is already in a terminal state **or is a non-terminal workflow row** (the body names the run and the door that owns it — cancel the run), and `503` when no Backend is configured through `app.state.taskq_backend` or the legacy `app.state.backend` fallback (an embedded actions-enabled mount that passed `backend=None`; `taskq ui serve` passes one when it is actions-enabled, and answers `403` first when it is not). Redirects to the job detail page on success.

### `POST /admin/jobs/{job_id}/retry`

Puts a job that has come to rest back to `pending` via `backend.retry_job`, allowing it to be re-dispatched by a worker. Every resting state is a valid source (`failed`, `crashed`, `cancelled`, `abandoned` and `succeeded`), so the replay path after a bad deploy and the put-back path after a worker restart are both supported. Returns `403` if `admin_actions_enabled` is `false`, `404` if the job does not exist, `409` if the job is `running` (re-pending a live attempt could run it twice), already queued as `pending`/`scheduled`, **already has a `redriven` dead-letter episode** (a redrive from this page, the CLI or `JobsClient` cloned the source and that clone is the re-run; re-pending the source as well would execute the same work twice — the source stays terminal and no `job.retry` audit row is written), **or is a workflow graph node / `__flow__` root** (the body names the run and, for a failed node in a non-cancelled run, `taskq flows retry <run_id> <node_key>`; other terminal node states, cancelled runs, and roots require a new run), and `503` when no Backend is configured through `app.state.taskq_backend` or the legacy `app.state.backend` fallback (an embedded actions-enabled mount that passed `backend=None`; `taskq ui serve` passes one when it is actions-enabled, and answers `403` first when it is not). Redirects to the job detail page on success. The retry leaves `attempt` where it is and raises `max_attempts` just enough to fund one more run, clears error fields and any stored result, and sets `status='pending'`. It also clears `schedule_to_close` **only when that deadline has already elapsed**; dispatch never claims a row whose deadline has passed, so keeping a stale deadline would leave the retried row undispatchable (swept back to `failed` on the next tick) even though the retry reported success. A still-future `schedule_to_close` is preserved unchanged: the original time budget still applies to the re-run.

### `POST /admin/jobs/{job_id}/snooze`

Defers a queued job: `pending` becomes `scheduled`, and an already `scheduled` job is pushed further out, both through `backend.snooze_job_with_conn`. The route opens one transaction on the admin pool, so the job row, its `job_events` row (a `state_change` whose detail carries `reason: "admin_snooze"`, the operator's subject, the delays and the resulting `scheduled_at`) and its `admin_audit` row commit or roll back together.

The delay is read from the `delay_seconds` form field and must be a whole number of ASCII digits between 1 and 2 592 000. Anything else is a `400`, never a silently clamped value. Returns `403` if `admin_actions_enabled` is `false`, `404` if the job does not exist, and `503` when no Backend is configured (an embedded actions-enabled mount that passed `backend=None`).

The deferral is **monotonic**: it only ever moves a job later. A job already scheduled at or after the requested instant is left alone and the operator lands on the job page with an explanation. Every refusal lands the operator back on the job detail page with the reason named there (a bare redirect would read as a landed deferral):

| Refusal | Meaning |
|---|---|
| `terminal` | The job already finished. |
| `running` | An attempt is live. Defer it with the actor's `Snooze`, or cancel it. |
| `workflow` | The row is a workflow graph node or a `__flow__` root, which the workflow engine schedules. |
| `deps_pending` | The row is waiting on upstream workflow results; the engine wakes it. |
| `cancelling` | A cancel request is in flight and outranks the deferral. |
| `deadline` | The delay would land past the job's `schedule_to_close`, where the next deadline sweep would fail it. |
| `already_deferred_later` | The job is already scheduled at or after the requested time. |
| `stale_state` | The deferral failed a final safety guard. Reload and retry. |

The write never touches `snooze_count` (that counter records the actor's own `Snooze`) and never rewrites `assignment_routed` on a never-claimed job.

### `GET /admin/jobs/bulk-cancel` and `POST /admin/jobs/bulk-cancel`

The review-then-write pair for [bulk cancel](#bulk-cancel-jobsbulk-cancel). `GET` accepts the
jobs-list filter parameters (`tab`, `status`, `queue`, `identity_key`, `tags`, and the ones the write
cannot apply: `actor`, `search`, `fairness_key`, `time_range`, `time_from`, `time_to`,
`error_class`), probes the configured backend's cancellable matches
(`Backend.list_cancel_candidates`, bounded at `TASKQ_ADMIN_BULK_CANCEL_MAX + 1`), and renders the
target with the confirmation form. `POST` accepts exactly `csrf_token`, `confirm`,
`reviewed_digest`, `reason`, the mapped operands (`queue`, `status`, `identity_key`, and `tags`),
and the dropped-filter context named above (`actor`, `search`, `fairness_key`, `time_range`,
`time_from`, `time_to`, and `error_class`). Any other field is a `400`, except a name the host
declared through [`extra_form_fields`](#tolerating-your-own-form-fields-on-the-admin-bulk-forms),
which is tolerated and ignored. The dropped filters remain
context only and never enter the write predicate. The route re-runs the same probe through the
same backend, refuses a target above the cap with `409`, and also refuses with `409` when the
current eligible set's digest differs from the reviewed one the form carried, before writing
anything.

| Status | When |
|---|---|
| `400` | Unknown query parameter or form field, no filter the write can apply, `tab=archived`, or a missing/invalid `reviewed_digest`. |
| `403` | `TASKQ_ADMIN_ACTIONS_ENABLED` or `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` is off (checked before CSRF, and the message names the setting), or the CSRF token is missing or wrong. |
| `409` | The target matches more than `TASKQ_ADMIN_BULK_CANCEL_MAX` cancellable jobs, or its eligible set changed after review. Nothing was written. |
| `422` | The confirmation checkbox was not submitted. |
| `503` | No Backend is configured, a pre-write pool checkout timed out within `TASKQ_ADMIN_ACQUIRE_TIMEOUT` (carries `Retry-After: 2`; zero writes), or the drain failed mid-run (earlier batches may have committed; logged and audited as `failed_unknown`). |

A completed run renders its counts (direct cancellations, cooperative requests, and whether the cap
stopped it) and writes one `admin_audit` summary row when at least one job was affected. If the
post-commit follow-up probe cannot check remaining matches (for example, a transient pool checkout
timeout or database read error), the route still returns `200` with the committed counts and prompts
the operator to reload the filter before retrying.

### `GET /admin/jobs/count`

Returns `{"count": <int>}` for the given `tab` (`live` or `archived`) and the same filter
query params as `GET /admin/jobs` (`status`, `actor`, `queue`, `error_class`,
`time_range`/`time_from`/`time_to`, `identity_key`, `fairness_key`, `search`, `tags`) —
the same filter parse the page's rows come from, so a scripted reader of this
route always sees the number the jobs page's header shows. The page itself
does not poll this route: the header's "Showing 1–N of M results" reads the
filtered total the server already computed for the table fragment it renders
(the `data-total` attribute on `#job-table-container`), refreshed on every
swap and poll from that same fragment. Like the page, the route enforces the same closed-set `400` validation (`tab`,
`status`, `time_range`, `time_from`/`time_to`, NUL text/tag filters, and blank
`tab` rejection, with blank `time_range` still meaning no range) and refuses any
parameter it does not count with (`400`) — the jobs page's pagination, sort, and
table-only live toggle parameters are not filters and are refused here.

### `GET /admin/api/history/stats`

Per-actor metrics as JSON. Returns aggregate execution statistics for all completed jobs the fleet still has a record of (`jobs_archive` UNIONed with the terminal rows still live in `jobs`), grouped by `(actor, queue)`. A terminal row stays in `jobs` for its whole prune retention before the prune sweep archives it, so an archive-only aggregate would hide an actor's freshest failures for exactly as long as they matter most; the live side counts terminal rows only (running/pending work never inflates executor totals, and its population is capped by prune retention).

Accepts an optional `window` query parameter (`1h`, `24h`, `7d`, `30d`; omitted or `all` is the default) that bounds both sides by `finished_at` on the database's clock. Unknown values are a clean `400`, never a silent fallback to all-time. Does not paginate; returns at most 200 rows ordered by total job count descending. This endpoint and the actors page render the same aggregate read through a shared helper, so the two cannot drift.

Response shape:

```json
{
  "actors": [
    {
      "actor": "send_email",
      "queue": "email",
      "total": 18420,
      "succeeded": 18100,
      "failed": 210,
      "cancelled": 80,
      "crashed": 20,
      "abandoned": 10,
      "avg_duration_ms": 340,
      "p50_duration_ms": 280,
      "p95_duration_ms": 950,
      "last_activity_at": "2026-09-16T12:00:00+00:00",
      "last_error_class": "ValueError"
    }
  ]
}
```

Duration percentiles are derived from the attempt rows' `duration_ms` via `percentile_cont` (`job_attempts_archive` on the archive side, `job_attempts` on the live side). Actors with no recorded attempt rows will have `null` for duration fields. `last_activity_at` is the freshest `finished_at` the actor has on either side; `total` counts attempt rows (which equals the job count in the common single-attempt case). `last_error_class` is the error class of the actor's most recent completed row that carries one: the job row's own `error_class`, which every terminal failure path stamps (the classifier's exception name, `WorkerCrashed` on crash-reclaim, `DeadlineExceeded` on the deadline sweep), so "what is this actor dying of" reads without opening a job; `null` when none of the actor's rows ever carried one.

### `GET /admin/workers`

Workers overview. Lists all rows from the `workers` table ordered by `last_seen_at DESC`, with an `is_leader` flag computed by a LEFT JOIN on `maintenance_leader`, and a **Running / Max** column: the count of `jobs` rows in `status = 'running'` locked by that worker (one index seek per worker over `jobs_locked_by_worker_running_idx`, the same population the `taskq.worker.active_jobs` metric counts per process) against the `max_concurrency` the worker registered in its row metadata. Amber when the worker is at capacity; a dash when an older registration carried no capacity. Reserved-but-unclaimed capacity (rate-limit slots, in-flight dispatch probes) is in neither number.

The **Liveness** column is the server's verdict on the worker's own heartbeat: `Live` when `last_seen_at` falls inside the `TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` window, `Stale` otherwise. Both the comparison and the age are computed by PostgreSQL (`statement_timestamp()` against the stored `last_seen_at`), the same single-arbiter shape the queues page's live-worker census uses, so the page, the orphan banner and the stranded-jobs detector agree on which workers count as alive — and an admin process whose clock is offset from the database's cannot flip the verdict. The badge carries its state as visible text as well as colour. Each hostname links to that worker's own page.

The **Stall hotspots** column renders the worker's rolling tally of attributed event-loop stalls from the same metadata (`send_email x12 (gil_held)`, hottest actor first), the actors whose synchronous code blocked that worker's event loop, as the lag watchdog attributed them. Empty when the worker attributed none. The tally counts ATTRIBUTED stalls per actor; the Running / Max column counts running rows. See [runbooks.md: Event-loop stall attribution](runbooks.md#event-loop-stall-attribution-worker-warnings).

The overview is capped at 200 workers and says so when the cap is reached; there is no pagination. It declares no query parameters: any parameter present is refused with a clean `400`, never silently ignored.

### `GET /admin/workers/{worker_id}`

Worker detail: one registered worker's identity (`worker_id`, `hostname`, `pid`), its queue subscriptions (each linking to the queue page), registered metadata (`max_concurrency`, NOTIFY, stall hotspots), its leader/liveness status, the jobs it holds right now, and the attempts it executed most recently.

**Running jobs** is the same population the overview's Running / Max column counts: `jobs` rows with `status = 'running'` and `locked_by_worker = <worker_id>`, newest-started first, bounded to 200 rows and saying so when the bound is reached. Each row links to its job page and marks a lease that is already past (server-side, against the database clock, with rows in an in-flight cancel carved out as the jobs list carves them). Only display columns are selected: the list never drags a job's `error_message` or `payload` out of TOAST.

**Recent attempts** is the freshest 50 rows of the live `job_attempts` table for this worker (`WHERE worker_id = $1 ORDER BY started_at DESC LIMIT 50`, an ordered walk of `job_attempts_worker_started_idx` that stops at the limit rather than sorting the worker's whole history). The section says what it is: attempts archived with their job live in `job_attempts_archive` and are **not** part of this list, so the page never reads as the worker's complete attempt history. Each row links to its job page; the error class is shown when the attempt failed; `error_message` and `error_traceback` are not read here.

The route refuses query parameters it does not declare (`400`), answers an invalid UUID with `422`, and answers a valid UUID with no `workers` row — a lease reference whose worker was pruned — with `404` and the detail `worker no longer registered — stale lease reference`, so a dead link says why it is dead.

### `GET /admin/leader`

Maintenance leader detail. Shows the current leader worker (hostname, pid, last seen). If no leader is elected, renders the template with `leader=None`. A watchdog-health indicator marks the leader as healthy while its stored lease `expires_at` is still ahead of PostgreSQL's clock. A leader row without a lease instead uses `last_seen_at` within the configured `TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` window, also measured by PostgreSQL.

### `GET /admin/schedules`

Cron schedule list. Reads from `cron_schedules` ordered by `next_fire_at`. If the table does not exist (cron migration not yet applied), renders with a notice: `"cron scheduling not installed, run taskq migrate up to enable"`.

Each schedule row includes buttons for the following CSRF-protected POST operations:

### `POST /admin/schedules/{schedule_id}/enable`

Sets `enabled=true`, resets `consecutive_failures` to 0, and clears `last_fire_error`. Returns `404` if the schedule does not exist.

### `POST /admin/schedules/{schedule_id}/disable`

Sets `enabled=false`. Returns `404` if the schedule does not exist.

### `POST /admin/schedules/{schedule_id}/skip`

Advances `next_fire_at` to the next computed fire time after the current one. Repeatedly advances until `next_fire_at` is in the future (up to 1000 iterations; returns `400` if the cron expression produces no future fire time). Returns `404` if the schedule does not exist.

### `POST /admin/schedules/{schedule_id}/run`

Enqueues a job for the schedule's actor immediately, using the schedule's `payload_factory` and the actor's stored `actor_config` row for queue, `max_attempts`, `retry_kind`, the retry curve, the stored `max_pending` cap, and `result_ttl`. When the router is wired with the actor registry (`actor_fire_policies`, the table row under [`create_router()`](#create_router-embedding-in-your-own-fastapi-app)), the fire also carries the declaration's `priority`, `start_to_close`, the `kind="indefinite"` budget's `schedule_to_close_interval`, and the `singleton` stamp — the same projection a cron fire builds (see the warning below). Returns `403` if `admin_actions_enabled` is `false`, `404` if the schedule does not exist, `303` redirect with an error query parameter if the payload factory fails or the actor is not configured, and `503` when no Backend is configured through `app.state.taskq_backend` or the legacy `app.state.backend` fallback (an embedded actions-enabled mount that passed `backend=None`). A per-process 10-second cooldown prevents rapid re-triggering of the same schedule.

`unique_for` and `unique_states` stay outside this fire projection, so run-now does not perform identity-key deduplication. The [`unique_for` single-enqueue boundary](cron.md#identity_key-on-demand-dedup-against-cron-fires) is unchanged: an on-demand single enqueue can dedup against a recent cron fire, but the cron tick's bulk dispatch does not dedup in the reverse direction.

!!! warning "Fire defaults need the actor registry in the admin process"
    The stored `actor_config` row cannot carry code-declared actor fields, so the run-now fire
    path cannot know them from the database alone. Pass the host's fire-policy mapping to
    `create_router(..., actor_fire_policies=...)` (the same mapping the cron tick uses; build
    it with `project_actor_fire_policy`) whenever the admin app is mounted in a process that
    has the actor registry: with it, run-now fires carry the declaration's `priority`,
    `start_to_close`, and `schedule_to_close_interval`, stamp `metadata["singleton"]`
    exactly like client and cron fires, and resolve the stored-vs-registry `max_pending` cap
    by the same rule; a fire that collides with a live singleton job redirects naming the
    collision. Without it (a backend-enabled embedded host, or the standalone
    `taskq ui serve` once `TASKQ_ADMIN_ACTIONS_ENABLED=true` mounts its backend) a
    run-now fire uses the stored row alone: no priority, no
    declared timeouts, and no singleton stamp, so the row is invisible to the
    `jobs_singleton_uniq` index and to later singleton preflights for the actor's lifetime,
    and the "at most one active job" contract is not enforced on that fire. When the Backend
    is passed to `create_router`, a router mounted without the mapping announces the gap once
    at startup (`admin-ui-no-actor-fire-policies`); legacy manual wiring that supplies only
    `app.state.backend` instead discloses it on the first run-now for the actor. A mapping
    that omits one actor, or carries a
    legacy two-field policy object for it, discloses that per actor on run-now
    (`schedule-run-missing-fire-policy` / `schedule-run-legacy-fire-policy`) naming the
    defaulted fields. If you cannot wire the registry on a host whose scheduled actors
    include a singleton, disable that deployment's Admin mutations
    (`TASKQ_ADMIN_ACTIONS_ENABLED=false` — which disables every Admin mutation, run-now
    among them, not run-now alone).

!!! warning "Per-process cooldown, not distributed"
    The run-now cooldown is tracked in-process (`asyncio` loop time), not in
    Postgres or Redis. In multi-replica deployments, each process has its own
    cooldown timer, so N replicas get N× the trigger rate. If you need a
    distributed cooldown, enforce it at the application layer or via an
    external rate limiter.

### `GET /admin/rate-limits`

Rate-limit state page. Reads all rows from `rate_limit_buckets` (bucket name, kind, state JSON, updated timestamp). When `TASKQ_REDIS_URL` is configured, also fetches live Redis hash state for each bucket and displays it alongside the Postgres state. If Redis is unavailable at render time, falls back to Postgres-only state without raising an error.

**Reset button.** When `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=true` (default `false`), each bucket row shows a reset button that clears the bucket to full capacity via a CSRF-protected `POST` to `/rate-limits/{bucket_name}/reset`. Resets are logged at WARNING level. Keep disabled in production unless operators need fast incident-response capability.

### `GET /admin/reservations`

Reservation slot summary. For each `bucket_name` in `reservation_slots`, shows the count of held slots (where `job_id IS NOT NULL OR draining`), free slots (where `job_id IS NULL AND NOT draining`), and total slots. A free draining row counts as held because it is retired capacity, not an acquirable slot.

### `GET /admin/actors`

The `/admin/actors` page lists all stored `actor_config` rows with:

- Actor name, queue, max concurrent, max pending
- Active job count (pending + scheduled + running)
- Enabled schedule count
- Last updated timestamp

Each row also carries the executor statistics the shared per-actor stats read computes over the archive UNIONed with the live terminal population (the same aggregate `GET /admin/api/history/stats` serves, grouped by actor instead of by `(actor, queue)`), so the page answers "which actor is hot, which is failing, which is slow" without leaving the table:

- **Jobs**: total completed attempt rows for the actor (live terminal rows included, so a fresh failure counts before the prune sweep archives it), hottest actor first
- **Failures**: failed count with its share of the total, red when non-zero
- **Last Error**: the most recent error class the actor's completed rows carry (`null` → a dash), the job row's own `error_class`, which every terminal failure path stamps, so "what is this actor dying of" reads without opening a job
- **p50 / p95 (ms)**: execution duration percentiles from the attempt rows' `duration_ms`
- **Last Activity**: the freshest `finished_at` the actor has on either side of the read

A **window toggle** beside the heading (`All time | 1h | 24h | 7d | 30d`, `?window=`) bounds both sides of the read by `finished_at`. The default is **all time** (the whole retained completed-job history); a named window is the recency view ("who failed in the last day"), anchored to the database clock server-side. Unknown window values are a clean `400`, never a silent fallback to all-time.

The stats read is capped at the 200 most active actors; the page says so when the cap is reached. Actors with completed-job history but no `actor_config` row (for example, one deregistered while its history is retained) render as "history only": their stats show, but they have no capacity fields and no Deregister button.

Each row with a config row has a **Deregister** button with `force` and `purge queue` checkboxes.
The form asks for confirmation in the browser before submitting.
Deregistration requires `TASKQ_ADMIN_ACTIONS_ENABLED=true`. The form is
CSRF-protected via the synchronizer-token pattern.

### POST /admin/actors/{actor}/deregister

Deregisters an actor. Form fields:
- `csrf_token`: CSRF synchronizer token (set by GET)
- `force`: checkbox; cancels pending/scheduled jobs and disables schedules
- `purge_queue`: checkbox; deletes the orphaned queues row

Response codes:
- `303`: success, redirects to `/actors?notice=deregistered` (the notice is a fixed key rendered as "Actor deregistered successfully." — the actor's identity and the action's full scope live in the audit trail, not the URL)
- `403`: admin actions disabled or CSRF validation failed
- `404`: actor not found (no `actor_config` row)
- `409`: actor has active jobs or enabled schedules (force=False)

### `GET /admin/batches`

Batch overview. Reads all rows from the `batches` table: batch ID (linked to the batch's own drilldown page, `GET /admin/batches/{batch_id}`), queue, status (`active`, `complete`, or `aborted`), expected size, consecutive failures against the failure threshold, originating actor, and created/completed timestamps. Active batches sort first, then the most recent rows. The page renders at most 200 batches and says so when the cap is reached; there is no pagination. If the batches migration has not been applied, renders a notice instead of raising.

### `GET /admin/batches/{batch_id}`

Batch drilldown. Renders the batch's own facts (queue, status, expected size, failure counters, originating actor, finalizer link, created/completed), the member jobs' per-status counts, and the member jobs themselves — the live rows whose `metadata->>'batch_id'` is the batch id, newest first, capped at 200 with a notice when the cap bites. Members that have already been archived out of the live jobs table are counted and reported separately (they are visible on the History page), so a completed batch never reads as if it had no members.

Returns `404` if the batch id is unknown; renders the batches-not-installed notice (like the overview) if the migration has not been applied.

### Dead-letter routes

Open episodes of the formal dead-letter queue ([ops.md §6](ops.md#6-classifying-failures-terminal-retryable-transient) for the reason ladder, [cli.md: `taskq dlq`](cli.md#taskq-dlq) for the command surface). Both pages render on every deployment, including the standalone `taskq ui serve` — they read through the same dead-letter read seams the client and the CLI use, over the admin pool — and both render a "not installed" notice instead of a `500` when the dead-letter migration has not been applied. Because these pages carry filter values an operator types and a one-shot bulk summary, they do not poll (`<meta http-equiv="refresh">` is suppressed).

| Route | Kind | What it does |
|---|---|---|
| `GET /admin/dead-letters` | page | Open episodes, newest first: DB-clock age, `dlq_reason`, owner kind, actor/queue, error class, the workflow link and its retry command, the source job link, and per-row Redrive/Discard controls when the gates allow them. Filters `actor`, `queue`, `error_class`, `dlq_reason`, `owner_kind`; `limit` must be `1`-`200` (default `50`, anything else a `400`), and a keyset `cursor` walks older pages. |
| `GET /admin/dead-letters/{dead_letter_id}` | page | One episode, open or closed: its own facts, the source job's summary (read from `jobs`, falling back to `jobs_archive`), an explicit `source_unavailable` banner when the source is purged from both tiers, the clone link when redriven, and the two mutations for an open episode. `404` when the id is unknown. A closed episode stays readable for as long as the prune retains it: `discarded` and `source_reopened` ones go once past `TASKQ_DLQ_CLOSED_RETENTION_PERIOD`, while a `redriven` one is kept for as long as its source job is still in hot `jobs`, because it is the record behind that source's retry refusal. |
| `POST /admin/dead-letters/{dead_letter_id}/redrive` | mutation | Clones the source; `303` to the detail page on success, with one `dlq.redrive` audit row. The source then stays terminal **and unretryable**: `POST /jobs/{source_id}/retry` answers `409` while the episode is `redriven`, because the clone is the re-run. The clone itself is an ordinary job — if it fails, its own episode opens and its Retry button works. Both rendered forms submit a hidden `request_id` UUID minted per render, so replaying a submitted form (a double-click, a browser retry) answers `303` with no second clone and no second audit row. |
| `POST /admin/dead-letters/{dead_letter_id}/discard` | mutation | Closes the episode with the submitted `reason`; `303` on success, `409` when nothing was closed. |
| `POST /admin/dead-letters/redrive` | bulk mutation | Redrives open episodes matching the submitted filters (at most `limit` of them), then re-renders the list with the examined/redriven/refused counts and every workflow retry command. |
| `POST /admin/dead-letters/discard` | bulk mutation | The discard twin of the bulk redrive, with the operator's reason applied to every closed episode. |

**Bulk targeting is fail-closed.** A bulk form must carry at least one filter predicate or the explicit "ignore filters" confirmation (which targets every open entry and replaces the submitted filters rather than combining with them); an unknown form field (one neither the operation nor the host's [`extra_form_fields`](#tolerating-your-own-form-fields-on-the-admin-bulk-forms) declares), or neither a predicate nor the confirmation, is a `400` — a typo must never widen a bulk operation into an unfiltered sweep. `limit` must be `1`-`1000` (default `100`), and a bulk run examines the newest matching entries, not necessarily the rows visible on a later cursor page, so the response states the run's own bound — and the follow-up forms keep it, so re-running from the response cannot silently narrow the sweep to the page cap. A completed run whose matches were all refusals or already-closed episodes re-renders with its counts (and, for a redrive, the refusal breakdown and retry commands) and writes no audit row.

**Response codes for the mutations.** `303` for a successful single mutation, including an idempotent single-entry redrive replay; `200` for a completed bulk summary; `403` when the actions gate or the redrive opt-in is off, or the CSRF token is invalid; `400` for a `request_id` that is not a UUID (the rendered forms always send one, so this only hits a hand-built request); `404` for an unknown id on a single redrive; `409` for a single-entry refusal or a single discard
that closed nothing (the body names the operator's next verb, including the workflow retry
command); `422` for a blank discard reason; `503` when the host configured no Backend, and for a bulk run that failed before or between batches (the response says it cannot tell how far it got — earlier batches may or may not have committed — rather than inventing counts, and the audit row records `status: "failed_unknown"` for the same reason). The rendered redrive forms always send `request_id`; a direct caller may omit it, and then there is no replay detection.

### `GET /admin/sse/{topic}`

SSE (Server-Sent Events) endpoint over a PG `LISTEN` on the schema's events channel. `topic` is one of `jobs`, `workers`, `queues`, `history`, `holds` (`holds` only while the workflow surface is enabled — see [Disabling the workflow surface](#disabling-the-workflow-surface); an unknown topic is `400`, and `holds` on a workflows-disabled deployment is `404`). The first four are state feeds: on connect they emit an initial `event: status` frame with `{"status": "awaiting_progress_backend"}`, then `event: state_change` frames as NOTIFY payloads arrive and `: keepalive` comments every 30 seconds — the jobs page is that feed's only page consumer. `holds` is the HITL broadcast face: the typed listener's events (`HoldCreated` / `HoldResolved` / `HoldExpired` / `Backfilled`) as `hold` frames, with the open holds BACKFILLED at subscribe (a page render sees the pending approvals without a poll); the `Backfilled` reconcile snapshot drops any hold card a later outage disowned. The resolve/deliver door is unchanged — this is the read face only. Shares the global admin SSE budget (`TASKQ_ADMIN_MAX_SSE_CONNECTIONS`) and the pool-aware `LISTEN` cap (`503` with `Retry-After: 2` when exhausted); see [SSE connection limits](#sse-connection-limits) below.

### `GET /admin/sse/mode`

JSON probe answering `{"realtime": true|false}` from the same per-app cached Redis ping the pages render from. The job-detail page's script polls it every 30 seconds so a page that rendered in `polling-degraded` mode upgrades itself to real-time when Redis returns (and degrades itself when Redis goes away) without a manual reload. Registered before the `{topic}` route so the catch-all cannot claim the path; it is an admin-router route, so it works identically under `taskq ui serve` and when the router is mounted into a host application.

### `GET /admin/static/{path}`

Serves static assets (CSS, JS, images) from the bundled static directory with `Cache-Control: public, no-cache` and standard `ETag`/`Last-Modified` validators so browsers revalidate cleanly across upgrades (`304 Not Modified` when unchanged) instead of pairing fresh HTML with stale scripts. Path traversal is prevented: requests whose resolved path falls outside the static directory return `404`.

These requests answer before `auth_dependency` and before the router's
clock/pool refresh, and they mint no `taskq_csrf_token` cookie: they are what
an unauthenticated `401`/`403` error page needs in order to render at all, and
a token beside `Cache-Control: public` is a cookie a shared cache may store and
replay. The framing refusal (`Content-Security-Policy: frame-ancestors` plus
`X-Frame-Options`) is applied to every outcome, `304` and `404` included.

### Health routes

`taskq ui serve` mounts lightweight health endpoints at `/jobs/health/`:

| Route | Response | Description |
|---|---|---|
| `GET /jobs/health/live` | JSON `{"status": "ok"}` (200) or `{"status": "unresponsive"}` (503) | Liveness probe (event-loop responsiveness check). |
| `GET /jobs/health/ready` | JSON readiness report (200 or 503) | Readiness probe including Postgres ping. |
| `GET /jobs/health/metrics` | Prometheus text format (200) | Prometheus metrics (requires `taskq-py[prometheus]`). |

These endpoints use a lightweight PG pool ping for readiness (not the full
`WorkerDeps` health report that the worker process serves on its Unix socket).
The Prometheus metrics endpoint is mounted automatically when
`taskq-py[prometheus]` is installed. The route mounting is the automatic part;
the `taskq_*` series it serves are populated by the shipped `taskq ui serve`
and worker startup wiring, which configure the metrics reader for you;
[observability.md](observability.md) for the series inventory and alerting
rules.

#### Protecting health endpoints with a bearer token

Set `TASKQ_HEALTH_TOKEN` to a non-empty printable ASCII secret (no spaces, tabs,
or ASCII control characters `0x00`–`0x1F`/`0x7F` — trailing newlines from mounted
secret files fail fast at startup) to require a matching
`Authorization: Bearer <token>` header on all health and metrics routes. This is
intended for machine-to-machine access (Prometheus scrapers, kubelet probes, CI
scripts) where an interactive OIDC/SAML login flow isn't practical:

```sh
export TASKQ_HEALTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
taskq ui serve
```

When `TASKQ_HEALTH_TOKEN` is empty (the default), health and metrics endpoints
are unauthenticated, standard for cluster-internal endpoints behind a network
policy. However, in non-dev environments (`TASKQ_ENVIRONMENT` not set to `dev`
or `development`), `taskq ui serve` **fails closed**: it raises `RuntimeError`
if `TASKQ_HEALTH_TOKEN` is empty and `TASKQ_HEALTH_REQUIRE_TOKEN` is `true`
(the default). This prevents accidentally deploying health/metrics endpoints
wide open.

To explicitly allow unauthenticated health/metrics in non-dev (e.g. when
relying on network policy or cluster-internal-only access):

```sh
export TASKQ_ENVIRONMENT=production
export TASKQ_HEALTH_REQUIRE_TOKEN=false
taskq ui serve
```

!!! warning "k8s liveness/readiness probes"
    When `TASKQ_HEALTH_TOKEN` is set, k8s liveness/readiness probes must be
    configured to send the bearer token, or set
    `TASKQ_HEALTH_REQUIRE_TOKEN=false` to explicitly disable the requirement.
    Many k8s probe configurations don't send auth headers by default.

---

## How pages refresh

Most pages refresh by **polling Postgres**; that is the source of truth in every
configuration. The operator-input pages are the exception: the dead-letter pages, queue detail,
and `/history` do not poll, because polling would erase unsubmitted filter/discard/capacity input
(and, on `/history`, close the status combobox mid-selection). Two things sit on top of the
polling pages, and neither replaces Postgres:

* **The jobs page's SSE accelerator.** With the *Live refresh* toggle on, the jobs
  list also opens an `EventSource` to `GET /admin/sse/jobs`, a PG `LISTEN` on the
  schema's events channel. That channel carries only the running-job cancel
  fast-path today; terminal writes and dispatch never `NOTIFY` it, so an event can
  bring a refresh forward or update one row's badge in place, never stand in for
  the poll. If the stream drops (a proxy idle timeout, a server restart) the
  browser's own `EventSource` reconnect runs; the poll carries the page meanwhile.
  With the toggle **paused**, the table is frozen: the poll stops, the stream is
  closed, and the table stays exactly as the operator left it until they resume
  (which reloads it) or act on it themselves.
* **The job detail page's progress stream.** With Redis configured, the detail page
  streams per-job progress over `GET /admin/jobs/api/job/{job_id}/progress/stream`
  (Redis pub/sub, see [progress.md](progress.md)); without Redis it polls
  `GET /admin/jobs/api/job/{job_id}/state`.

The polling cadence is `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` (default `2.0` s,
minimum `0.1` s) on every page that polls. A page declares whether it refreshes at all:
`/jobs`, `/queues` and the Fleet console at `/` (real-time mode, htmx partial poll) and the job
detail page own a JS transport and suppress the meta refresh, while `/history`, queue detail, and
the dead-letter pages suppress it with no transport at all because their filter or capacity-editor
state belongs to the operator. The Fleet console also offers a no-JS pause: `?live=off` is served
with neither transport and a *Resume live updates* link, so the page can be frozen for WCAG 2.2.2
without a script.

### The mode badge

Ordinary admin pages show a badge in the top-right corner; error pages omit it
because they do not measure a mode. The badge reports the Redis health check
that gates the **progress stream**; it says nothing about the jobs page's
`LISTEN` accelerator, which needs no Redis.

| Badge label | `data-mode` value | Meaning |
|---|---|---|
| **real-time mode** | `realtime` | A Redis client is configured and reachable: per-job progress streams over SSE. |
| **polling mode** | `polling` | No Redis client is configured, including an explicit client opt-out: per-job progress is polled from Postgres. |
| **polling mode (Redis unavailable)** | `polling-degraded` | A Redis client is configured but is not answering: per-job progress falls back to polling until it is. |

The server re-checks Redis health every 5 seconds, caching the verdict in the
app's active admin bundle (`AdminBundle.redis_health_cache`, published on
`app.state.taskq_redis_health_cache`): an app's own probe result is the only one
it renders, so a second admin app in the same process never inherits another
app's outage. The badge reflects the result of the most recent check. The
job-detail page also re-checks client-side every 30 seconds
through `GET /admin/sse/mode` and transitions the badge in place, so a page that rendered during
a Redis outage upgrades itself without a manual reload. The job-detail progress driver loads in
all three modes: in real-time mode it opens the SSE stream, in the two polling modes it polls the
per-job state endpoint (`GET /admin/jobs/api/job/{job_id}/state`) directly.

### The polling UX contract

Polling is a first-class mode of the portal, not a degraded apology: a polling page is fully
functional, merely less fresh. The job-detail progress driver owes every polling page this
contract, and the Node harnesses pin each clause as a user-visible behavior:

- **A poll tick that changes nothing touches nothing.** The driver keeps a fingerprint of the
  progress the timeline already renders (canonical JSON of `step`, `percent`, `detail`, `data`;
  the flush timestamp is excluded, because the worker re-flushes unchanged snapshots with a
  bumped sequence and a fresh timestamp). A snapshot whose fingerprint matches performs zero DOM
  writes and therefore triggers zero layout. The page boot seeds the fingerprint from the
  server-rendered snapshot (`data-progress-seq` / `data-progress-state` on the progress section),
  so an idle job's polls write nothing at all, not even once.
- **Changed progress patches in place; the entry is never rebuilt.** The timeline entry's nodes
  are built once on the first render; every later render patches only the nodes whose value
  changed (the bar's width, the detail line, the meta line). A rebuild per tick is what made a
  polling page flicker; none exists now.
- **The driver never steals the viewport.** No `scrollIntoView` on append or patch: a poll tick
  landing while the operator reads the page never jumps the scroll position.
- **The poll cadence does not re-download unchanged data.** Once the page has rendered a
  progress sequence, every poll sends `If-None-Match` with it (the sequence doubles as the
  endpoint's ETag), and an unchanged tick is answered `304` with no body at all: no state bytes
  to parse, nothing to render.
- **The badge states the mode calmly.** A dropped stream does not flip the badge to
  `polling-degraded`: the browser's `EventSource` reconnects on its own while polling bridges
  the gap, and the periodic probe (the only authority on Redis health) owns every badge
  transition. A page reading `polling mode` is working as designed, not broken.

### Serving the portal without a Redis client

The Redis client is what turns on live SSE progress: either wire a Redis-configured `TaskQ`
client via `create_router(client=tq)` (which supplies its own live Redis client and cannot be
combined with `redis_client=`), or on raw wiring pass the Redis handle directly as
`create_router(redis_client=...)` / `setup_admin_state(app, bundle, redis_client=...)` so
`setup_admin_state` puts it on `app.state` (`taskq ui serve` wires both automatically). Two log
lines tell you where a deployment stands:

| Log line | When | Meaning |
|---|---|---|
| `admin-ui-no-redis-client` | readiness (`setup_admin_state`), once per bundle | TaskQ has Redis configured (`TASKQ_REDIS_URL` is set) but the wiring resolved no Redis handle and did not opt out: the gap. Pass `redis_client=...` on raw wiring, wire a Redis-configured `TaskQ` client via `client=...` (with shared settings or a `redis_url`, and without a separate `redis_client=`), or pass `enable_redis=False` if Postgres-only progress is intended. |
| `progress-stream-polling-degraded` | first refused progress stream, once per router | The progress stream answered `503 redis_not_configured` and the dashboard polls the state endpoint instead. Fires with or without `TASKQ_REDIS_URL`; it names what actually happened. |

A deployment with no TaskQ Redis configured at all is the legitimate polling mode: the badge
reads `polling mode` accurately and no startup warning fires. A client wired into the admin that
was explicitly built with `enable_redis=False` is the same intentional mode even when the shared
settings carry `TASKQ_REDIS_URL`: the portal reads the client's own opt-out and emits no
`admin-ui-no-redis-client` startup warning, because that client was deliberately opted out of
Redis and nothing is missing. The first refused progress stream still emits
`progress-stream-polling-degraded`, as described above. A client left at the default
`enable_redis=True` with no Redis configuration is not that case and still warns: it is a
Redis-enabled client nobody gave Redis configuration.

### Real-time mode (Redis configured)

When Redis is available, the page JS opens an `EventSource` connection to
`GET /admin/sse/{topic}`. Updates are pushed over that connection, which triggers
[HTMX](https://htmx.org/) partial-page refreshes without a full reload.

If the `EventSource` connection emits an error, the JS closes it and automatically falls back to
Postgres polling at `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` intervals. The badge transitions
to `polling-degraded`. A 30-second health heartbeat is sent on the SSE connection to keep it
alive through proxies that would otherwise time out idle connections.

### Polling mode (no Redis)

When Redis is not configured, the page JS polls Postgres directly using HTMX `hx-trigger="every Ns"`.
The poll interval is controlled by `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` (default `2.0` s).
All pages remain fully functional; data is just slightly less fresh than in real-time mode.

### Configuration

| Variable | Default | Description |
|---|---|---|
| `TASKQ_REDIS_URL` | _(none)_ | When set, per-job progress streams over Redis pub/sub and the rate-limits page shows live Redis state. Must be a valid Redis URL (e.g. `redis://localhost:6379/0`). |
| `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` | `2.0` | Page refresh interval (seconds). Minimum: 0.1 s. |
| `TASKQ_ADMIN_MAX_SSE_CONNECTIONS` | `50` | Global cap on concurrent admin SSE connections across all `/sse/{topic}` topics and admin workflow/flow streams. |
| `TASKQ_PROGRESS_MAX_SSE_CONNECTIONS` | `50` | Cap on concurrent per-job progress streams in each mounted progress router. Separate mounts do not consume one another's permits. |

### SSE connection limits

All admin SSE endpoints — `GET /admin/sse/{topic}` (across all five topics:
`jobs`, `workers`, `queues`, `history`, and `holds`),
`GET /admin/api/flow/{flow_id}/progress/stream`, and
`GET /admin/api/runs/{run_id}/stream` — share a single global concurrency
budget sized to `TASKQ_ADMIN_MAX_SSE_CONNECTIONS`. When the global budget is
exhausted, new connections fail fast with `503 Service Unavailable` and
`Retry-After: 2` instead of queueing or spinning on keepalives.

To prevent long-lived Postgres `LISTEN` streams from starving page renders or
host application queries on a modestly sized `asyncpg` pool, dedicated `LISTEN`
streams are additionally bounded to at most half of the pool's `max_size`
(`max_size // 2`, leaving at least half of the pool available for regular
queries) and fail fast with `503 Service Unavailable` (`Retry-After: 2`) when
that budget is full or the pool is already saturated (`size >= max_size` with
zero idle connections). A host that wires a dedicated `stream_pool` (see
[`create_router()`](#create_router-embedding-in-your-own-fastapi-app)) moves
those `LISTEN` connections off the primary pool entirely, and the whole
`stream_pool`'s `max_size` becomes the budget — the pool is reserved for
streams, so it has no page renders to protect. Mid-stream, repeated database
acquisition failures terminate `/sse/{topic}` `LISTEN` feeds after a small
bounded retry count and release all SSE slots cleanly rather than spinning
indefinitely on keepalives. Flow progress streams degrade cleanly to
short-lived `BoundedPool` polling both when no dedicated `LISTEN` slot is
available at subscribe time and if a granted `ProgressListener` later exhausts
its reconnect budget mid-stream — the dead listener is stopped and its `LISTEN`
slot is released immediately while the stream continues on the poll cadence.

Every `LISTEN` stream re-resolves its pool on each (re)connect, and every
long-lived workflow/progress poll re-resolves the primary pool on each
iteration, so a credential rotation (`TaskQ.reload_credentials()`, `taskq ui
serve`'s own rotation, or a host swapping `app.state.taskq_pg_pool` /
`app.state.taskq_stream_pool`) moves the live streams onto the replacement
without a restart. A progress stream whose resolved pool is a different object
re-emits its `display` frame and restarts its sequence cursor, because a
replacement pool may answer from another database whose sequence space the old
baseline says nothing about. Keep the replacement pool's `max_size` and
dedicated/shared mode unchanged while streams are live; a host resizing a pool
or changing modes must drain the old streams first, because the old and new
LISTEN budgets can otherwise overlap until those streams close.

The admin surface's lifecycle is authoritative for its streams. When a
`TaskQ` client is closed (or a deferred binding was never satisfied), a new
stream is refused with the same `503 postgres_unavailable` outage as the pages,
and a running admin or holds feed ends at its next keepalive or event,
returning its SSE and `LISTEN` permits. That holds even when the stream's
`LISTEN` transport rides a host-owned `stream_pool`, which TaskQ never closes;
streams that read the primary pool directly (the flow progress and workflow
run streams) end through those reads as soon as the pool is gone. The nested
per-job progress stream checks the same primary-pool readiness at its Redis
keepalive cadence, including when the Redis client itself is caller-owned.

When a `session_verifier` is configured (see
[`create_router()`](#create_router-embedding-in-your-own-fastapi-app)), every
admin SSE stream re-checks the session before its first frame and once per
poll/keepalive tick. A session revoked — or a verifier that errors or hangs —
ends the stream at that tick: the flow progress stream enforces it before the
poll's own database read, so a quiet
flow issues no query after a revocation, and an active one stops delivering
frames. The flow progress stream's `ProgressListener` and both its SSE and
`LISTEN` permits are released on every exit, refusal at the door included.

The per-job progress stream (`GET /admin/jobs/api/job/{job_id}/progress/stream`)
releases its Postgres connection immediately after the initial snapshot read
and streams over Redis pub/sub. Each mounted progress router owns a separate
budget sized by its resolved `progress_max_sse_connections`
(`TASKQ_PROGRESS_MAX_SSE_CONNECTIONS` in the environment cascade), rejecting
excess connections with `429 Too Many Requests`. One mount's open streams do
not consume another mount's permits.

---

## Frontend architecture

### Technology stack

| Layer | Technology | Role |
|---|---|---|
| Templating | Jinja2 (partials via `{% include %}`) | Server-rendered HTML fragments |
| Reactivity | Alpine.js 3.14.9 (CSP build) | `jobsPage`, `statusCombobox` |
| Partial updates | HTMX 2.x | `hx-get`, `hx-target`, `hx-trigger` for AJAX table refreshes |
| Real-time push | SSE (`EventSource`) | State-change events pushed from server |
| Icons | Lucide | Feather-compatible SVG icons |
| Styling | Tailwind CSS (utility classes inlined) | Dark-mode-aware responsive layout |

Tailwind CSS builds with explicit source scoping in `src/taskq/web/static/tailwind.css` (`source(none)` plus `@source` entries); any new Admin JS or Python file that emits Tailwind utility classes must be added as an `@source` entry there before rebuilding `admin.css`.

### Alpine.js components

**`jobsPage`** (`admin.js`): the main job listing page component. Registered via
`Alpine.data("jobsPage", ...)` and wired in `jobs.html` with `x-data="jobsPage"`.
Configuration is passed from the Jinja2 template through the inert JSON island
`<script id="taskq-job-config" type="application/json">` in the page's
`{% block head %}`, which `admin.js` parses (a strict host `script-src 'self'`
blocks inline scripts, and no HTML entity decodes inside a `<script>` element).

The vendored `alpine.min.js` is the official `@alpinejs/csp@3.14.9` build (`45,328` bytes, SHA-256 `820bc9503874024057da244dc30c21301548329eb9a00e7937e91c4d3908b273`). Its evaluator resolves dot paths only: it compiles no expression strings, so it needs no `'unsafe-eval'`. Newer Alpine 3.17.x security fixes for attribute binding (`x-bind="object"`) and the newer CSP expression parser do not affect `@alpinejs/csp@3.14.9` or TaskQ's templates (which use neither `x-bind="object"` nor `x-html`); upgrading to a newer Alpine series is handled through a dedicated dependency refresh.
Every expression-bearing directive on `/jobs` and `/history` must therefore be a plain
property path (`x-text="rangeText"`, `:class="liveTabClass"`,
`@click="switchToLive"`) or an `x-for="item in collection"`, backed by a getter
or a zero-argument handler on the component; presence-only directives such as
`x-cloak` and static ref declarations such as `x-ref="trigger"` need no
component expression. A handler that needs the clicked control reads it
off the event (`event.currentTarget`). Operators and function-call syntax
(with or without arguments) do not evaluate: Alpine logs a CSP interpretation
error and the binding has no useful value.

Key features:
- **Tab switching** (`switchTab`): switches between "Live Jobs" and "Archived" views
  by submitting the filter form with `tab` parameter, and reconciles the live
  transport with the tab it lands on: switching to Live with the toggle on
  starts the poll and SSE (a page that opened on Archived never started
  them), switching away stops both, and a paused page stays paused —
  resuming is the operator's own act, never a side effect of a tab switch.
- **Polling**: the Live Jobs tab polls on `poll_interval_ms` via
  `setInterval` while live refresh is on; the poll is the source of truth for
  the table. The poll refetches the page the operator is on: the keyset cursor
  supplied by a deep-linked full render or synced from subsequent pagination
  rides along, so live mode never yanks a reader back to page one, and the SSE
  refresh-forward is skipped while a cursor is active (the poll already
  refreshes that page in place).
- **Live refresh toggle**: on, the poll runs and SSE is connected so a
  state-change event brings a refresh forward; paused, both stop and the table is
  frozen until the operator resumes (which reloads it) or acts on it.
- **SSE integration**: `connectSSE()` opens an `EventSource` to
  `{base_path}/sse/jobs`. On `error` the stream is left to the browser's own
  reconnect and polling carries on unchanged. A `state_change` event whose `status` matches a row in the table
  updates that row's badge in place; any other event (a payload without a
  `status` (the cancel NOTIFY names the job only) or a transition for a job the
  table does not show) refreshes the table from the server.
- **Table refresh**: `refreshTable()` fetches `{base_path}/jobs` with current
  filter parameters via HTMX (`HX-Request: true` header), swaps the
  `#job-table-container` element, and re-syncs the page's row count and the
  header's filtered total from the swapped fragment's `data-total` — the total
  the server already computed for exactly those rows, so no separate count
  request exists. The background refresh never moves focus and never
  announces; operator-initiated HTMX swaps (pagination, sort) move focus to
  the swapped container and update the polite `role="status"` region once.

**`statusCombobox`** (`admin.js`): a reactive multi-select dropdown for job
status filtering, rendered on both `/jobs` and `/history` from the shared
`_partials/status_combobox.html` macro. Supports Select All, Active, Terminal,
and Clear presets. Statuses are rendered with color-coded classes from
`STATUS_COLORS` and `CHIP_COLORS` lookup maps, and the selection is submitted
by hidden `status` inputs bound to it (the dropdown's checkboxes carry no name
of their own, so a form never submits a value twice). Clear submits every
available status explicitly, so it means no status restriction even on
`/history`, where omitting `status` restores the terminal-only default. Escape
closes the dropdown and returns focus to its trigger; removing a chip moves focus to the
next surviving chip, or back to the trigger when it was the last. The
component reads its options and starting selection from the page's inert JSON
island: `/jobs` uses `#taskq-job-config` (the same island `jobsPage` parses),
`/history` uses `#taskq-status-combobox-config`. A page that renders neither
island fails the script load loudly instead of running on defaults; `jobsPage`
is registered only where `#taskq-job-config` exists, so `/history` starts no
poll and opens no stream.

### Partial templates

Reusable Jinja2 partials live in `src/taskq/web/templates/_partials/`:

| File | Purpose |
|---|---|
| `job_table.html` | Full job listing table with sortable headers, pagination, status badges, progress bars, and tag chips. Included via `{% include %}` from `jobs.html`. |
| `job_card.html` | `status_badge`, `duration_fmt`, and `timestamp_cell` macros shared by `job_table.html` and `job_detail.html`. |
| `status_combobox.html` | The `status_combobox` macro (the enhanced strict-CSP combobox plus its `<noscript>` native multi-select) and `status_combobox_config` (the inert JSON island `/history` configures it from). Rendered by `jobs.html` and `history.html`. |
| `table.html` | Generic `styled_table` macro with `table_header`, `table_body`, `table_row`, and `table_cell` call blocks. Used by `workers.html`, `queues.html`, and other list pages for consistent styling. |
| `error.html` | The rendered error page (the branded 503 when Postgres is unreachable; the HTML-wanting 404/400/422s). See [Error pages](#error-pages). |

### Real-time mode badge

Ordinary admin pages display a mode badge in the top-right corner of the header
(set in `_base.html`); error pages do not. The badge's `data-mode` attribute and
label are driven by `realtime_mode` and `mode_label` template variables injected
by route handlers.

| Badge label | `data-mode` | Meaning |
|---|---|---|
| **real-time mode** | `realtime` | Redis client configured and reachable; per-job progress streams over Redis pub/sub |
| **polling mode** | `polling` | No Redis client configured, including an explicit client opt-out; per-job progress is polled |
| **polling mode (Redis unavailable)** | `polling-degraded` | Redis client configured but unreachable; per-job progress falls back to polling |

Pages that poll refresh their tables in every mode; see [How pages refresh](#how-pages-refresh).

The server re-checks Redis health every 5 seconds, caching the verdict in the
app's active admin bundle (`AdminBundle.redis_health_cache`, published on
`app.state.taskq_redis_health_cache`). The badge reflects the most recent check.

The dark mode toggle (in `_base.html`) persists preference to `localStorage`.
`src/taskq/web/static/chrome.js` loads synchronously in `<head>`, applies the stored
or system theme before first paint, re-creates Lucide icons after every HTMX swap, and
holds the confirmation prompts for the destructive-action forms (the actors
deregister, the rate-limit reset, and the job cancel/retry). Status colors reach the
client as the inert `#taskq-status-classes` JSON island, the single source `admin.js`
and `workflows.js` derive their class maps from.

---

## Error pages

The admin surface renders its errors; it does not answer a browser with a bare wall.
`setup_admin_state()` installs the handlers on the host app when it publishes the
bundle's state:

- **Postgres unreachable or saturated** (connectivity and capacity failures:
  `PostgresConnectionError`, `CannotConnectNowError`, `TooManyConnectionsError`,
  `InterfaceError`, `ConnectionError`, and socket-level `OSError` shapes): an operator
  route renders the branded 503 page ("The queue database is unreachable"), which retries
  itself at the interval its `Retry-After: 5` announces so the page comes back on its own
  when the database does; a machine route answers `503 {"detail": "postgres_unavailable"}`
  with `Retry-After: 2`.
- **Database query or aggregate timeout** (`QueryCanceledError` and `TimeoutError`): an
  operator route renders a non-retrying branded 503 page ("The database query timed out")
  with `Retry-After: 5` so an over-budget query does not reload itself in a tight loop; a
  machine route answers `503 {"detail": "postgres_timeout"}` with `Retry-After: 5`.
  Ordinary SQL errors (such as missing tables or syntax errors) are NOT in either 503
  family and remain `500`.
- **The HTML-wanting 4xxs**: a missing job's `404`, a refused filter's `400` (the detail
  names the accepted set), an unparseable parameter's `422` — each renders the error
  page for a request that wants `text/html`. A refusal is a settled answer, so these
  pages carry no meta refresh: reloading one every poll interval would be a reload
  loop, not an error report.
- **A redirect, a `204` or a `304`** raised inside the mount is passed through as an
  empty response with the caller's status and headers (`Location`, validators, cache
  policy) intact. Rendering a page over one would make an SSO hand-off unfollowable and
  discard a `304`'s validators.

Who asked decides how much chrome a rendered refusal carries. The router marks a request
`_taskq_auth_passed` once its auth stage completes, and a page rendered before that point
— a pre-auth `401` or `403` — drops the admin navigation, the sign-out control, the brand
link, and the `Back to Queues` CTA, all of which lead back into a mount that has already
refused the caller. Such a page keeps its branding (the stylesheet, `chrome.js`, the
dark-mode toggle), and a `401` or pre-auth `403` is answered `Cache-Control: no-store` in
both the HTML and the JSON envelope so a shared cache cannot replay "sign in" to a caller
whose session has since changed.

A host that configured `login_url` / `home_url` replaces that dead end with its own
escape hatches: an unauthenticated navigation is redirected to the login route, a
mutating `401` page offers `Sign in` (and `Return to home` when configured), and a
pre-auth `403` page offers `Return to home`. See
[Handing a refused caller back to your app](#handing-a-refused-caller-back-to-your-app)
for the full request matrix.

The router's own `404`/`405` also renders minimal chrome whenever the mount has an
`auth_dependency`, even for an operator with a valid session: no route matched, so the auth
dependency could not mark the request. A refusal raised inside a matched route runs after
authentication and keeps the full chrome. A deployment mounted with no `auth_dependency`
at all never renders a pre-auth page.

The API-ish routes (`/api/*`, `/jobs/api/*`, `/jobs/count`, `/sse/*`) always keep JSON.

Those handlers answer only requests inside the app's admin mount. Outside it — including a
sibling path such as `/administrator` when the admin is mounted at `/admin` — the host's
own exception handling stays in force: its handlers for the exact exception type or a
superclass (`OSError` for a `TimeoutError`), sync or async, still answer, as does its
`Exception`/`500` handler, and an exception the host does not handle reaches Starlette's
`ServerErrorMiddleware` as a 500. A host route's database failure is therefore never
reported as the admin's 503 `postgres_unavailable`, and never logged as an admin Postgres
outage. This holds for host handlers registered before **or after** `setup_admin_state()`:
delegation outside the mount resolves them live with Starlette's own lookup order, and the
admin's branded surfaces (with the headers their exceptions carry — `Allow` on a `405`,
`Retry-After` on a `503`) stay in force on the admin router's routes either way. Starlette
selects a handler by walking the raised exception's MRO, so a host handler registered for a
more specific subclass (FastAPI's `HTTPException` below Starlette's, or an asyncpg connection
subclass below `PostgresConnectionError`) cannot pre-empt the admin surface inside the
mount: the admin's routes render their own errors from inside the route, before that
app-level dispatch. Outside the mount the more specific host handler still answers its own
routes. A host's integer status-code handler (registered with `add_exception_handler(404,
...)`) keeps Starlette's own precedence for the errors no route handler sees — the router's
`404`/`405` — because `ExceptionMiddleware` applies status codes ahead of every
exception-type handler; the admin registers none, so its branded page covers the statuses
the host has not claimed. If a host overwrites one of the admin's exception keys and
rebuilds `app.middleware_stack` itself, calling `setup_admin_state()` again reclaims that
slot for the admin mount.

A host that reports Postgres outages on its own terms registers a baseline handler for
the pool-unavailable refusal at app factory time, before any admin wiring runs. The
refusal is a public export of the web routers, so the handler names no private module:

```python no-exec - fragment: app and the handler body belong to the host
from fastapi import Request, Response

from taskq.web.admin import AdminPoolUnavailableError


@app.exception_handler(AdminPoolUnavailableError)
async def pool_unavailable(
    request: Request, exc: AdminPoolUnavailableError
) -> Response: ...  # the host's own 503 shape: metrics, a status page, Retry-After
```

While the admin wiring is active, `setup_admin_state()` wraps that slot: the branded
`503 postgres_unavailable` page answers inside the mount, and the host's handler keeps
every route outside it (nothing outside the mount raises the refusal, so the baseline is
the safety net, not the answer). `teardown_admin_state()` at shutdown puts the host's
handler back exactly as it was. The same class is exported from `taskq.web.progress` for
hosts that mount the standalone progress router and catch the refusal in their own
`resolve_pg_pool` resolvers.

Repeated `setup_admin_state()` calls (a rebuilt bundle, a new base path, a re-run lifespan)
update the active base path and templates in place, without reinstalling anything or
touching a middleware stack that already exists — a Starlette stack rebuild re-instantiates
every host middleware, which would discard a stateful middleware instance's accumulated
state. When re-running `setup_admin_state(app, bundle)` for the already-active bundle with
no replacement resource arguments after a live swap on `app.state` (`taskq_pg_pool`,
`taskq_stream_pool`, `taskq_redis_client`, or `taskq_backend`), the live handles already
published on `app.state` are preserved and adopted rather than overwritten
with retired handles. A handle cleared to `None` on `app.state` is adopted as that value
too: clearing `taskq_pg_pool` under client wiring moves the admin back onto the client's
own pool, and clearing it under raw wiring makes the next readiness call refuse for want
of a pool instead of resurrecting the construction-time one. The stack is rebuilt only when a handler slot must be installed for the first time
after the stack is already built, or reclaimed after the host overwrote one of the admin's
exception keys. Calling `setup_admin_state()` while constructing the app, before the
server enters its lifespan, sidesteps even that. The in-lifespan wiring shown below
instead performs the first-install rebuild, because Starlette has already built the
stack for the lifespan scope. Calling `teardown_admin_state()` at shutdown reverses the
installation: the handlers setup displaced come back, a handler the host registered
after setup keeps its slot, and `app.middleware_stack` is dropped so the next request
rebuilds it without the admin's wrappers.

Every GET route answers `HEAD` as well: a monitor's `HEAD` check against a serving page
or endpoint reads 200, never 405.

## `create_router()`: embedding in your own FastAPI app

If you have an existing FastAPI application, you can mount the admin router directly instead of running `taskq ui serve`.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.web.admin import create_router, project_actor_fire_policy

bundle = create_router(
    pg_pool,
    schema="taskq",
    redis_client=None,  # pass a redis.asyncio.Redis instance to enable live Redis state
    auth_dependency=None,  # pass a FastAPI dependency callable to protect all dynamic routes
    base_path="/admin",
    backend=None,  # pass your TaskQ client's backend (tq.backend) to enable the cancel/retry/snooze/bulk-cancel/run-now buttons
    actor_fire_policies={
        name: project_actor_fire_policy(ref) for name, ref in actors.items()
    },  # run-now inherits each declared actor's fire defaults
    include_in_schema=False,  # default: keep admin HTML/SSE/progress routes out of host /openapi.json
    redirect_bare_prefix=False,  # set True when mounting ahead of an SPA catch-all (/{full_path:path})
)
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pg_pool` | `asyncpg.Pool \| None` | `None` | The admin primary pool: every admin read (pages, clock probes, the bounded read adapter behind `/dead-letters`, nested progress, workflow polls) and every pool-mediated write (schedule/queue/actor/rate-limit mutations, audit rows, cancel-event folds, and the shared SAML replay store) goes through it, so it must be read-write on the schema the admin serves. Required unless `client` is wired; a bundle built before the pool exists binds the live one in `setup_admin_state()` for that lifespan, without rewriting the bundle. Alongside `client` (or `client=` on `setup_admin_state()`) it is the supported **override**: backend-mediated mutations other than operator snooze (job cancel/retry, bulk cancel, schedule run-now, dead-letter redrive/discard) run through the client's pool while admin reads, pool-mediated mutations, audit rows, cancel-event folds, and the shared SAML replay store run through the read-write override. Snooze instead runs its one caller-supplied-connection transaction on the override so the job row, event, and audit commit together. The client keeps the schema, lifecycle, and rotating Redis handle. TaskQ never closes it. |
| `client` | `TaskQ \| None` | `None` | Serve the admin UI from a `TaskQ` client: its schema is inherited (pass `schema` only to confirm it), its live pool serves admin reads (including `/dead-letters` through the bounded read adapter) unless a distinct `pg_pool` override is given, its live backend serves mutations through the bounded mutation view, and its live Redis client serves progress and rate-limit state — all honoring `TASKQ_ADMIN_ACQUIRE_TIMEOUT` and following `reload_credentials()`. Construction reads only `client.schema`, so it may run before `TaskQ.open()`; the client must be open by `setup_admin_state()`. Cannot be combined with `backend` or `redis_client` (`ValueError`): those are resources it owns. |
| `schema` | `str \| None` | `None` (`client.schema` with a client; otherwise the resolved settings' `schema_name`, default `"taskq"`) | Postgres schema. Must match `[A-Za-z_][A-Za-z0-9_]*`; raises `ValueError` otherwise. With `client`, omit it to inherit the client's schema; a different value raises `ValueError`. |
| `redis_client` | `redis.asyncio.Redis \| None` | `None` | Optional Redis client. Enables live Redis state on the rate-limits page. |
| `auth_dependency` | `Callable \| None` | `None` | FastAPI dependency applied to every dynamic route (the `/static/*` assets are exempt so an unauthenticated error page can still load its stylesheet and scripts, and the opt-in bare-prefix redirect is exempt so canonicalizing the mount prefix never authenticates or touches the database). If `None` and the resolved settings' environment is not `dev`/`development`, `create_router()` raises `RuntimeError` when their `admin_ui_require_auth` is true (the default fail-closed posture). Set `TASKQ_ADMIN_UI_REQUIRE_AUTH=false` in the environment cascade, or `admin_ui_require_auth=false` on injected settings, only to allow unauthenticated access behind a reverse proxy. |
| `dependencies` | `Sequence[Depends] \| None` | `None` | Extra FastAPI dependencies (`Depends(...)` or `Security(...)` entries) run on every dynamic admin route (HTML, JSON, and SSE, plus the nested per-job progress routes), strictly after authentication and before the admin cache dependencies, in the order given. `/static/*` and the opt-in bare-prefix redirect run none of them. Anything but `Depends`/`Security` entries raises `TypeError` at construction. See [Running your own dependencies after authentication](#running-your-own-dependencies-after-authentication). |
| `extra_form_fields` | `Iterable[str] \| None` | `None` | Additional `POST` form field names to tolerate on the three routes whose allowlists are strict (`/jobs/bulk-cancel`, `/dead-letters/redrive`, `/dead-letters/discard`), such as a session-bound CSRF hidden field your own page or middleware submits. Every operation still reads only its own declared fields, so a configured host-only field's value is ignored (never parsed into a target, rendered back, logged, or written to `admin_audit`), while its configured name still appears in the `accepted:` list of unknown-field `400` responses so submission typos remain clear. TaskQ's own `csrf_token` check still runs, so the extra field never stands in for it. The router snapshots the names at construction, so any iterable works and mutating the container or reassigning `bundle.router.extra_form_fields` afterwards changes nothing; a bare string, a non-string entry, or a name outside the accepted field-name contract (empty, or carrying whitespace or a control character) raises `TypeError`/`ValueError`. See [Tolerating your own form fields on the admin bulk forms](#tolerating-your-own-form-fields-on-the-admin-bulk-forms). |
| `base_path` | `str` | `""` | The browser-visible prefix the admin is served under, injected as a Jinja2 global so templates build correct URLs. Pass the same value you mount it at with `app.include_router(bundle.router, prefix=base_path)`. For a [dedicated sub-application](#mounting-as-a-dedicated-sub-application) (`parent.mount("/admin", sub_app)`) it is still the browser-visible mount prefix (`"/admin"`), even though the router sits at the sub-app's root. Behind a proxy that adds a prefix, keep `base_path` as the path the browser sees and let the ASGI `root_path` carry the proxy's prefix. |
| `backend` | `Backend \| None` | `None` | Optional pre-built `Backend` to reuse — from a `TaskQ` client, read its read-only `tq.backend` accessor. When `None`, **no Backend is built**: `app.state.taskq_backend` stays `None`; with admin actions enabled, the backend-mediated mutation routes (`jobs/{id}/cancel`, `jobs/{id}/retry`, `jobs/{id}/snooze`, `jobs/bulk-cancel`, `schedules/{id}/run`, the dead-letter `dead-letters/...` redrive/discard routes) answer `503` (the actions-disabled gate answers `403` first), and the pages hide their buttons (the bundle is what the templates read). Pool-only mounts (`backend=None`, including the read-only standalone server) and concrete `PostgresBackend` deployments have the dead-letter read pages (`/dead-letters`, detail, and bulk-mutation re-renders) served through the shared bounded PostgreSQL read adapter over the admin `pg_pool` under the bundle's `schema`, honoring `TASKQ_ADMIN_ACQUIRE_TIMEOUT`; concrete `PostgresBackend` mutations are wrapped so every pool checkout is bounded without mutating the supplied backend (non-PostgreSQL backends such as `InMemoryBackend` pass through verbatim). A concrete `PostgresBackend` whose `backend.schema != schema` raises `ValueError` at `create_router()` construction or `setup_admin_state()` readiness (schema equality is enforced at construction and readiness, not re-checked on a later mid-life `app.state.taskq_backend` swap). Pass an explicit Backend to enable mutations — `create_router` never constructs one from `pg_pool`/`schema`; the `taskq ui serve` command passes one itself when `TASKQ_ADMIN_ACTIONS_ENABLED=true`. |
| `rate_limit_registry` | `RateLimitRegistry \| None` | `None` | Optional owned `RateLimitRegistry` the admin pages read configured primitives from — pass the API-process instance in a multi-process deployment. Default `None` resolves to the module singleton, so same-process behavior is unchanged. |
| `actor_fire_policies` | `Mapping[str, object] \| None` | `None` | Optional mapping from actor name to that actor's declared fire defaults — `singleton`, `max_pending`, `priority`, `start_to_close`, and `schedule_to_close_interval` (the `kind="indefinite"` `retry.time_budget`; [`time_budget_as_interval`](../api-reference/retry.md) renders it from a declaration). Build it with [`project_actor_fire_policy`](../api-reference/taskq.md): `{name: project_actor_fire_policy(ref) for name, ref in actors.items()}` produces a full [`ActorFirePolicy`](../api-reference/taskq.md) per declared actor. This is the same mapping the worker bootstrap hands the cron tick. Wired: run-now fires carry those declared values, stamp the `singleton` flag, and apply the registry `max_pending` fallback, exactly like a cron fire. `None` (default): the run-now fire uses the stored `actor_config` row alone — the registry-less residual described on the run-now endpoint above; on a backend-enabled router that gap is announced at startup by the `admin-ui-no-actor-fire-policies` warning, and a router with no Backend never serves run-now at all. |
| `session_verifier` | `Callable[[Request], Awaitable[bool]] \| None` | `None` | Optional async re-check long-lived SSE streams re-invoke, returning whether the session that opened the stream is still valid. Every admin SSE family calls it — `/sse/{topic}`, the nested per-job progress stream, the flow progress stream, and the workflow run stream — before the first frame and once per poll/keepalive tick, so a revoked (or unverifiable) session ends the stream promptly, idle or active. When omitted, it is derived from the `session_verifier` attribute the taskq auth dependencies (`create_auth_dependency`, `token_auth`) attach to their returned callable. A host supplying its own `auth_dependency` without that attribute must pass `session_verifier` explicitly to keep the re-check; otherwise the admin SSE streams authenticate once at subscribe with no mid-stream re-check, and a one-per-router `admin-sse-no-session-verifier` warning fires at startup. |
| `stream_pool` | `asyncpg.Pool \| None` | `None` | Optional pool dedicated to the long-lived PostgreSQL `LISTEN` connections behind the admin SSE feeds (`/sse/{topic}`, `/sse/holds`) and the workflow progress stream, so they cannot consume the primary pool's capacity. A dedicated pool may spend its whole `max_size` on LISTEN streams; the shared primary pool keeps half of its `max_size` for page renders. May be combined with `client`, and a host may swap `app.state.taskq_stream_pool` at runtime to move reconnects onto a replacement. Passing the primary pool itself (`stream_pool is pg_pool`, the `pg_pool` override included) normalizes to shared mode; naming the client's own pool while a distinct `pg_pool` override serves the pages raises `ValueError` at readiness. TaskQ never closes it: the pool belongs to the host. |
| `enable_workflows` | `bool \| None` | `None` (follows `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED`, default `true`) | Workflow surface switch. An explicit boolean wins over the resolved settings. When it resolves `false`, the router serves none of the workflow surface — the **Workflows** tab, `/workflows*`, `/api/runs/*`, `/api/flow/{flow_id}/progress/stream`, and `/sse/holds` — so those paths answer `404`; pages that name a run render its id without a link, while workflow-row cancel/retry/redrive guards stay in force. Passing `workflow_app` with the surface disabled raises `ValueError` at construction. See [Disabling the workflow surface](#disabling-the-workflow-surface). |
| `workflow_app` | `WorkflowApp \| None` | `None` | Optional mounted `WorkflowApp` (from `taskq.workflows`); the workflow-run page's typed resolve/deliver actions validate operator input through its bound gates. Without one those endpoints answer `501` with the named reason — no untyped deliver surface ships. |
| `settings` | `TaskQSettings \| Mapping[str, str \| None] \| None` | `None` | Where this router's configuration comes from. See [Programmatic settings injection](#programmatic-settings-injection). |
| `include_in_schema` | `bool` | `False` | Controls whether admin HTML, SSE, and nested progress routes appear in the host app's `/openapi.json`. Defaults to `False` so embedding the admin UI does not pollute host API specs or generated API clients. Pass `True` to opt in. |
| `redirect_bare_prefix` | `bool` | `False` | When `True` and `base_path` is a non-empty relative path (for example `"/taskq"`), registers a bare-prefix `GET`/`HEAD` route that redirects `{base_path}` to `{base_path}/` (`307`, preserving query strings). Useful when the host app mounts an SPA catch-all (`/{full_path:path}`) after the admin router, which would otherwise swallow requests to `{base_path}` without a trailing slash. The redirect runs ahead of the mount's dynamic dependencies, so it authenticates nobody, runs no host post-auth dependency, and opens no database connection; it keeps the admin's framing headers and its `400` refusal surface (HTML refusal page for browser requests, JSON otherwise), but mints no CSRF cookie. A query string carrying a raw CR/LF, a percent-encoded CR/LF (`%0d`/`%0a`), or bytes that are not UTF-8 is refused with `400`. Ignored for root mounts (`base_path=""`); raises `ValueError` if `base_path` is not a safe relative same-origin path. |
| `login_url` | `str \| None` | `None` | The host's own login route (for example `"/login"`), as a same-origin absolute path. A pre-auth browser navigation is redirected there with the caller's page appended under `login_next_param`; htmx requests get it as `HX-Redirect`. Raises `ValueError` for anything but a safe same-origin path, for a URL on the admin mount root, or for one whose query already carries `login_next_param`. See [Handing a refused caller back to your app](#handing-a-refused-caller-back-to-your-app). |
| `login_next_param` | `str \| None` | `"next"` | The query parameter on `login_url` that receives the caller's own page. Must match `^[A-Za-z_][A-Za-z0-9_.-]{0,63}$`; `None` appends nothing, for a login endpoint that reads no return path. |
| `home_url` | `str \| None` | `None` | The host's own home page (for example `"/"`), as a same-origin absolute path. A pre-auth refusal offers it as the `Return to home` CTA, so a caller who cannot enter the mount is not stranded on the error page. Validated exactly like `login_url`. |

`create_router()` returns an `AdminBundle` containing the router and all values needed for `app.state`. Call it before the first request and populate `app.state` via `setup_admin_state()`; when the pool or client only exists inside your lifespan, build the router with no pool and bind it in `setup_admin_state(app, bundle, pg_pool=...)` (or pass `client=` to `create_router()`), which is the readiness boundary that fails fast if nothing is bound. Then mount the router once, and pair the setup call with [`teardown_admin_state()`](#teardown_admin_state-lifespan-shutdown) in the lifespan:

```python no-exec — module-scope create_router() requires auth_dependency in non-dev environments (fail-closed) and the lifespan needs a live PostgreSQL pool
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state

settings = TaskQSettings.load()
# Built once, without a pool: the lifespan's readiness boundary binds the live
# one, so the same bundle serves every lifespan the app runs.
bundle = create_router(
    schema=settings.schema_name,
    redis_client=None,  # pass a redis.asyncio.Redis instance for live state
    auth_dependency=None,  # pass a FastAPI dependency to protect all dynamic routes
    base_path="/admin",
    redirect_bare_prefix=True,  # optional: redirect /admin -> /admin/ ahead of SPA catch-alls
    settings=settings,  # resolve once; the same instance drives the auth gate, schema, and nested progress routes
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    pool = await asyncpg.create_pool(str(settings.resolved_pg_dsn_direct))
    try:
        setup_admin_state(app, bundle, pg_pool=pool)  # publishes app.state.taskq_*
        yield
    finally:
        # Order matters: teardown deletes the admin's app.state keys, so finish
        # your own shutdown work (anything that resolves app.state.taskq_*) and
        # close the pool before tearing the admin state down. The nested finally
        # still releases the admin references if closing the pool fails.
        try:
            await pool.close()
        finally:
            teardown_admin_state(app)


app = FastAPI(lifespan=lifespan)
app.include_router(bundle.router, prefix="/admin")
```

### Serving admin reads from a dedicated pool beside a client

A host that mounts the admin UI beside a `TaskQ` client can keep a dedicated
PostgreSQL pool for admin rendering instead of spending the client's own pool.
`pg_pool=` is then the admin primary pool override: backend-mediated mutations
other than operator snooze (job cancel/retry, bulk cancel, schedule run-now,
dead-letter redrive/discard) run through the client's pool. Snooze instead runs its one
caller-supplied-connection transaction on `pg_pool=` so the job row, event, and
audit commit together. Admin reads (pages, clock probes, the bounded read
adapter behind `/dead-letters`, nested progress, workflow polls), pool-mediated
mutations, audit rows, cancel-event folds, and the shared SAML replay store run
through `pg_pool=`, so it must be read-write on the same database and schema.
The client stays authoritative for the schema, the lifecycle, and the rotating
Redis handle. See
[FastAPI Integration: A dedicated admin render pool beside the client](fastapi.md#a-dedicated-admin-render-pool-beside-the-client)
for the complete app-factory recipe:

```python no-exec - needs live PostgreSQL and Redis plus the host's own auth dependency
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
# Built before anything opens: construction reads client.schema only, and the
# lifespan binds the live client and the two host-owned pools at readiness.
tq = TaskQ(settings=settings)
bundle = create_router(
    client=tq,  # the client owns the schema, lifecycle, backend mutations, and Redis
    base_path="/admin",
    auth_dependency=require_operator,
    settings=settings,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    # The admin's read-write primary pool and, optionally, a pool kept for the
    # long-lived LISTEN connections. Both belong to the host.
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
        # Close the client first so active LISTEN feeds end and hand back their
        # stream-pool connections, then close the host pools under a bounded
        # timeout; teardown is last.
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

Rules that shape this wiring:

- **The client's lifecycle outranks the override.** A closed client fails the whole
  admin surface closed (pages answer the branded 503 page, `/jobs/count` and
  nested progress answer `503 {"detail": "postgres_unavailable"}`, active SSE streams
  end) even while `render_pool` is open. Reopening the client restores service with no
  re-wiring; TaskQ never closes `render_pool`.
- **Passing the client's own pool is shared mode.** `pg_pool=tq.pg_pool` normalizes to
  no override at all, so `reload_credentials()` keeps flowing through.
- **Rotation and retirement ownership splits.** `TaskQ.reload_credentials()` rotates the
  client's pool and Redis handle; the host rotates `render_pool` itself by assigning
  `app.state.taskq_pg_pool` (the next repeated `setup_admin_state(app, bundle)` adopts
  it), and `stream_pool` through `app.state.taskq_stream_pool`. Passing `pg_pool=None`
  to a repeated `setup_admin_state()` call is omission (keeping the active override),
  not retirement: to retire an override and revert to the client's live pool, assign
  `app.state.taskq_pg_pool = None` or install a rebuilt bundle. Attaching `client=` to
  an active pool-only raw bundle promotes that active raw pool into the override.
- **Do not name the client's pool as the stream pool beside a distinct override.**
  `pg_pool=render_pool, stream_pool=tq.pg_pool` raises `ValueError` at readiness: the
  client's rotation would strand the override and LISTEN would spend the client pool's
  whole dedicated budget. Pass a separate pool, or omit it to share `render_pool`.

### Mounting as a dedicated sub-application

A host that wants the admin isolated can mount it as its own `FastAPI` app
instead of including the router in its own route table:

```python no-exec — fragment: uses the same bundle lifecycle shown above
admin_app = FastAPI()
admin_app.include_router(bundle.router)


@asynccontextmanager
async def lifespan(host: FastAPI) -> AsyncGenerator[None, None]:
    pool = await asyncpg.create_pool(str(settings.resolved_pg_dsn_direct))
    try:
        # A mounted app's lifespan does not run, so the host's lifespan readies
        # the app the admin's routes are actually served by.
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

`base_path` stays the browser-visible prefix in both shapes (`"/admin"`). The
router sits at the sub-app's root here and at that prefix in the
`include_router` shape; the error boundary resolves the difference from the
router's own index route, so admin error pages, the machine-route JSON
classification, and the login return path behave identically under either
mount — with or without a reverse proxy's `root_path` in front.

### Public FastAPI dependencies

`taskq.web.admin` exports the dependency callables its own routes resolve, so a
host adding routes to `bundle.router` reads the same live resources instead of
reaching into `app.state` or a private module. Every one resolves per request,
so a pool or client rebound by a later `setup_admin_state()` (or rotated by
`TaskQ.reload_credentials()`) is the one serving:

| Dependency | Returns | Notes |
|---|---|---|
| `get_pg_pool` | `asyncpg.Pool` | The live primary pool: the client's own pool, or the `pg_pool=` override when the host supplied one. Raw, for callers that manage their own checkouts; the route helpers use a checkout-bounded wrapper instead. Raises `AdminPoolUnavailableError` when no pool is bound or the client is closed, which the error boundary renders as `503 postgres_unavailable`. |
| `get_stream_pool` | `asyncpg.Pool` | The pool a LISTEN stream should take its dedicated connection from: the host's dedicated `stream_pool` when one was wired, otherwise the live primary pool. Raises `AdminPoolUnavailableError` when no pool is live. |
| `get_schema` | `str` | The TaskQ schema name, re-validated against the identifier grammar on every read so a runtime `app.state` mutation cannot reach SQL interpolation. |
| `get_settings` | `TaskQSettings` | The resolved settings the bundle serves from (the injected instance, or the environment cascade). Raises `AttributeError` when nothing is bound, naming `setup_admin_state`. |
| `get_redis_client` | `redis.asyncio.Redis \| None` | The live Redis client, or `None` when none is configured. A `TaskQ` client answers with whichever handle it holds. |
| `get_templates` | `jinja2.Environment` | The bundle's template environment, for host-rendered partials. |
| `get_base_path` | `str` | The mount prefix the bundle was built with, for building links from your own routes. |
| `get_principal` | `object \| None` | The principal this request's `auth_dependency` returned (an `IdentityClaims` for the shipped SSO dependencies), or `None` on a no-auth path. |
| `get_workflow_app` | `object \| None` | The host's `WorkflowApp` when one is mounted, else `None`. |
| `get_csrf_token` | `str` | The CSRF token for the current request, minted by the admin route class and stored on `request.state` so the form field and the cookie always match. |
| `validate_csrf` | `None` | Validating dependency for `POST` handlers: compares the `taskq_csrf_token` cookie against the submitted `csrf_token` form field and refuses a missing or mismatched pair. CSRF protection only — it is not authentication. |

### Programmatic settings injection

By default `create_router()` resolves its configuration from the process
environment and the `.env` cascade. A host that must not configure itself
through process-global environment variables — or that serves several admin
apps from one process — passes the configuration programmatically with
`settings=`:

- a loaded `TaskQSettings` is used as given, with zero `os.environ` or
  `.env` reads (an instance that never ran a load raises `ValueError`);
- a `Mapping[str, str | None]` of settings field names to raw values is
  resolved through `TaskQSettings.load_with_overrides(...)`, so a field the
  mapping does not name keeps its ambient value and an unknown field name
  raises `ValueError`;
- `None` (the default) keeps the environment cascade.

The resolved instance is published on `AdminBundle.settings` and
`app.state.taskq_settings`, drives the fail-closed auth gate, the pages'
polling interval, the CSRF cookie and framing policy, and is propagated to the
nested progress router this one mounts — the exact same instance, with no
second settings load. The schema resolves from a wired `client` first — its
schema is the answer, and an explicit `schema=` that disagrees with it is
refused rather than splitting reads and writes — then from an explicit
`schema=` when there is no client, and otherwise from the resolved settings'
`schema_name` (`"taskq"` when the settings never configured one):

```python no-exec — not executed: fragment, names bound by an earlier fence
bundle = create_router(
    pool,
    schema=None,  # inherit settings.schema_name
    auth_dependency=auth_dependency,
    base_path="/admin",
    settings=host_settings,  # a loaded TaskQSettings or a field mapping
)
# A loaded host_settings instance is also bundle.settings; a mapping resolves
# to a new instance. setup_admin_state(app, bundle) publishes the resolved
# instance on app.state.taskq_settings and nested progress uses its values.
```

Two apps mounted in one process — each built from its own `TaskQSettings`
instance and wired with its own `setup_admin_state()` call — serve isolated
settings, schemas, and nested per-job progress SSE budgets with no
`os.environ` mutation: each bundle carries its own settings, DB-clock offset,
and Redis-health cache, and the fail-closed auth gate reads the instance its
own router was built with, never a conflicting ambient `TASKQ_ENVIRONMENT`.
The separate admin `/sse/{topic}` and workflow/flow streams retain their
shared process-wide budget described above.

One explicit boundary: the SSO sub-configs (`settings.oidc` / `settings.saml`)
remain **environment-backed** singletons regardless of how the router's
settings were supplied — they are not fields a `settings=` mapping or a
programmatic instance overrides. Programmatic SSO configuration constructs
`OIDCAuthConfig` / `SAMLAuthConfig` factories directly; see
[sso.md](sso.md#mounting-into-an-existing-fastapi-app).

### Host `app.state` isolation and OpenAPI hygiene

`setup_admin_state()` stores each lifespan's readiness-time resource bindings under
TaskQ-namespaced attributes on `app.state`, never written back onto the bundle.
Construction-time aliases matching the client's live pool (or the live primary pool
for `stream_pool`) at setup time are the one normalization written back: their bundle
fields become `None` in shared mode, so later credential rotation and teardown never
resurrect a retired pool as a distinct override or dedicated LISTEN pool. When you
want shared mode, omit `pg_pool=` / `stream_pool=`; passing a snapshot of
`client.pg_pool` only normalizes when it matches the client's live pool at setup time.
The complete inventory of keys the admin wiring uses is: `taskq_pg_pool`
(the `pg_pool=` override, or `None` when the mounted client's own pool serves the admin),
`taskq_stream_pool` (the host's dedicated LISTEN pool, or `None` in shared mode),
`taskq_schema`, `taskq_redis_client`, `taskq_client` (the `TaskQ` client when the
router was wired with `client=`, otherwise `None`), `taskq_templates`,
`taskq_settings`, `taskq_base_path`, `taskq_backend`, `taskq_rate_limit_registry`,
`taskq_actor_fire_policies`, `taskq_session_verifier`, `taskq_workflow_app`,
`taskq_workflows_enabled` (the resolved workflow surface switch),
`taskq_pool_backend` (the bounded read adapter, rebuilt on demand),
`taskq_db_clock_offset`, `taskq_redis_health_cache`, `taskq_fleet_snapshot_memo`,
and `taskq_listen_budget`
(the per-app LISTEN semaphore, created by the first stream).
A host application that
stores its own `app.state.settings`, `app.state.templates`, `app.state.pg_pool`,
or `app.state.backend` can call `setup_admin_state(app, bundle)` directly
without clobbering any host attributes. `taskq_exception_handlers` is internal
bookkeeping, not a supported host configuration surface: the error-handler
installation's record (the active admin base path, its index route name, its
renderers, the wrappers
this module installed, and the pre-setup host handlers the admin's slots
displaced; post-setup host registrations are resolved live from
`app.exception_handlers` and retained if a later setup shadows their slots —
see [Error pages](#error-pages)).

### `teardown_admin_state()`: lifespan shutdown

The lifecycle is symmetric. `teardown_admin_state(app)` is the shutdown half of
`setup_admin_state()`: it deletes every attribute in that inventory that is
present, invalidates the per-app clock, Redis, and fleet snapshot caches first,
and uninstalls the error handlers, leaving host-owned state intact and restoring exception
dispatch. It is synchronous, and safe to call twice, on an app that never ran
setup, and after a setup that refused to start.

It never closes a pool, client, backend, or Redis handle: those belong to the
host, so close them yourself first and tear the admin state down last — a
pending credential rotation and the pool close both resolve the pool from
`app.state`. This is what makes a bundle built once at module scope safe to set
up and tear down across repeated lifespans: readiness-time bindings live on
`app.state` for the life of one lifespan, never written back onto the bundle, so
the next lifespan binds its own pool without reading as a rebinding of the
previous one. Construction-time aliases already normalized to shared mode stay
normalized rather than reappearing as retired handles.

`taskq ui serve` runs the same pair: its lifespan sets the admin state up after
opening the pool and tears it down after the bounded pool close.

`taskq_db_clock_offset`, `taskq_redis_health_cache`, and
`taskq_fleet_snapshot_memo` are the active bundle's live per-app caches
themselves, not copies: the app-to-database clock offset its `time_ago` filter
renders ages with (cached for 30 s), the 5 s Redis verdict its mode badge
renders, and the 5 s single-flight fleet document its console and API share.
They are published for inspection; the pages read the active bundle's
instances, so each admin app keeps its offset, Redis verdict, and fleet snapshots
to itself even when another app is served from the same process. Calling
`setup_admin_state()` with a rebuilt bundle replaces the host app's active set
and invalidates the retired fleet memo. A manually wired app (one that never
calls `setup_admin_state()`) still gets that per-app set: the admin router's own
dependency publishes the bundle's instances on `request.state` for each request,
so its pages read and refresh the same objects.

For backwards compatibility with manual wiring that does not call
`setup_admin_state()`, the resource dependencies fall back to the legacy
unnamespaced attribute names only when no TaskQ wiring marker (`taskq_client`,
`taskq_pg_pool`, or `taskq_schema`) is present. Once any marker exists, that
wiring is authoritative: a missing namespaced resource fails closed rather than
silently pairing it with a legacy resource from another database.
`get_settings` falls back to `app.state.settings` only if that value is actually
a `TaskQSettings` instance, so a foreign host settings object is never misread as
TaskQ configuration.

Admin routes (HTML pages, fragments, SSE endpoints, static assets, and the
nested progress routes) default to `include_in_schema=False`, keeping your
host application's `/openapi.json` and generated API clients clean. Pass
`include_in_schema=True` to `create_router()` if you explicitly want them
included. The SSO routes (login/callback/logout, and SAML's metadata
endpoint) are governed by the same parameter on **their own factories** —
`create_oidc_auth(include_in_schema=True)` / `create_saml_auth(include_in_schema=True)`
— because they are mounted from the SSO bundle, not from the admin router;
setting the flag on `create_router()` alone does not reach them. The
standalone `taskq ui serve` follows the same default: its admin and SSO
routes stay out of the served app's OpenAPI schema unless the operator
composes a host app and opts in.

Treat the opt-in as for API explorers, not codegen: the streaming
endpoints' SSE wire shape is not expressible as a JSON schema, and the
GET/HEAD route pairs that serve browsers emit duplicate-`operationId`
warnings in some OpenAPI tooling, so generated clients are not a supported
target for `include_in_schema=True`.

When your host app registers an SPA catch-all route such as
`GET /{full_path:path}`, mount `bundle.router` before the catch-all with
`redirect_bare_prefix=True` so navigating to `/admin` (without a trailing
slash) redirects (`307`) to `/admin/` (preserving safe query strings) instead
of falling through to the SPA 404. The redirect is answered
before the admin's dynamic dependencies, so it costs no authentication and no
database query, and a query string carrying a CR/LF (raw or percent-encoded)
or bytes that are not UTF-8 is refused with `400` instead of being echoed
into `Location`.

### Tolerating your own form fields on the admin bulk forms

Three admin `POST` routes refuse any form field they do not declare, so a mistyped filter cannot
silently widen a mutation: `POST /jobs/bulk-cancel`, `POST /dead-letters/redrive`, and
`POST /dead-letters/discard`. `extra_form_fields` applies only to these strict `POST` bulk forms;
`GET` list and review routes still reject unknown query parameters. A host that guards its own
pages with a session-bound CSRF token submits one hidden field more than the admin renders, so
declare its name:

```python no-exec - needs the host's own pool and auth dependency
bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_operator,
    base_path="/admin",
    extra_form_fields=("host_csrf_token",),
)
```

Any iterable of names works, and the router snapshots it at construction: a generator is consumed
once, and mutating your container or reassigning `bundle.router.extra_form_fields` afterwards has
no effect because routes fix their allowlists at registration time. A bare string, a non-string
entry, or a name outside the accepted field-name contract (empty, or carrying whitespace or a
control character) raises `TypeError`/`ValueError` here rather than silently widening the
allowlists. The names live on the router, so every supported wiring honours them (including an app
you wire by hand through `app.state` instead of calling `setup_admin_state()`).

What the declaration does and does not change:

- **Your token does not replace TaskQ's.** `validate_csrf` still requires the `taskq_csrf_token`
  cookie and the submitted `csrf_token`, so keep rendering that hidden field. `extra_form_fields`
  widens what a submission may *carry*, never what TaskQ *checks*.
- **The field's value is ignored.** Each operation reads only the fields it declares, so a
  configured host-only field's value is never parsed into a target, rendered back, logged, or
  written to an `admin_audit` row. Its configured name still appears in the `accepted:` list of
  unknown-field `400` responses so submission typos remain clear.
- **Naming a declared field changes nothing.** `extra_form_fields=("reason",)` preserves all normal
  parse, target, bound, render, and audit semantics for `reason` (including the audit trail
  recording its value, so do not name a field whose value the audit trail should not hold). Prefer
  a host-namespaced field name (such as `host_csrf_token`) so a future TaskQ release adding an
  operation field cannot collide with it.

The admin's pages render their own hidden fields (the CSRF token among them) and offer no
template-override seam, so the extra field arrives from your own script on the mounted page or from
an ASGI middleware that rewrites the request body. A middleware that reads the form body must
replay it downstream: the routes call `request.form()` after it runs.

### Adding your own CSRF-protected form routes

The admin's CSRF machinery is public: `validate_csrf` and `get_csrf_token` are
exported from `taskq.web.admin` alongside `create_router`, `setup_admin_state`,
`teardown_admin_state`, and `get_stream_pool`, so a host's custom form routes
never import from a private module.

**`validate_csrf` is CSRF protection only.** It compares the `taskq_csrf_token`
cookie against the submitted `csrf_token` form field and refuses a missing or
mismatched pair with a self-describing `403` (reload the page and submit
again). It is independent of `auth_dependency`, which stays the boundary for
who may reach the route at all, and independent of `TASKQ_ADMIN_ACTIONS_ENABLED`,
which gates the admin's own mutation routes only — a host's custom route runs
by the host's own policy, and a deployment with actions disabled still serves
its CSRF-protected custom forms.

Register custom routes on `bundle.router` **before** `app.include_router(...)`:
every custom route registered after `create_router()` returns is served through
the admin's CSRF route class, so the route's first `GET` that answers `2xx`
(never an empty `204`) issues the synchronizer token as an `HttpOnly`, `Secure` (per
`TASKQ_ADMIN_UI_SECURE_COOKIES`), `SameSite=Strict` cookie, and the same value
to the page through the `get_csrf_token` dependency for the hidden form field.
The `POST` then declares `validate_csrf` and compares the halves:

```python no-exec — not executed: needs a live pool and a running server
import asyncpg
import uvicorn
from contextlib import asynccontextmanager
from html import escape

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
    auth_dependency=None,  # dev only; pass a FastAPI dependency outside dev
)


@bundle.router.get("/broadcast")
def broadcast_form(token=Depends(get_csrf_token)) -> HTMLResponse:
    # The admin's route class minted the token for this GET: `get_csrf_token`
    # returns the same value the response is setting as the cookie.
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
# Mounted after the custom routes above were registered on the router, so the
# admin's CSRF route class serves them.
app.include_router(bundle.router, prefix="/admin")

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8090)
```

When building HTML directly, escape the token for its attribute context as
above (Jinja's autoescape does this for template-rendered forms): an existing
cookie is request-controlled input.

Declare the host's own authentication on the custom routes exactly as on any
other host route (a route dependency, or `auth_dependency` on the bundle): the
two boundaries stay independent. A caller who passes authentication still needs
the minted cookie-and-form pair, and a valid token pair never vouches for the
caller's identity.
