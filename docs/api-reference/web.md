# Web

The admin UI router, the enqueue router, the progress streaming router, the
standalone runs JSON router, and the health router.

`taskq.web` is an empty module with a docstring, so it renders no members. The
directives below target the concrete submodules. The [Admin UI
guide](../guides/admin-ui.md), the [Progress and streaming
guide](../guides/progress.md), the [language-neutral enqueue
guide](../guides/enqueue-contract.md), and the [Run review, decisions, and
actor lineage guide](../guides/run-review-and-lineage.md) are the
task-oriented walkthroughs.

## Enqueue router

::: taskq.web.enqueue
    options:
      members:
        - create_router
        - EnqueueRequest
        - EnqueueResponse
        - EnqueueErrorResponse
        - EnqueueValidationError
        - ActorSchemaResponse

The [language-neutral enqueue guide](../guides/enqueue-contract.md) is the
producer-facing walkthrough: mounting conventions, bearer auth, the request
and response fields, the router status and error matrix (including `http_error`
when a host `auth_dependency` raises a non-401 `HTTPException`), actor schema
codegen, and the packaged raw SQL contract with its zero-row disambiguation
algorithm.

## Progress SSE router

::: taskq.web.progress

The rendered `create_router` entry carries the full parameter contract,
including the `client=` wiring rules and the six resource parameters it makes
mutually exclusive. For what an already-open stream does across a credential
rotation, see [What follows a credential
rotation](../guides/progress.md).

## Runs JSON router

::: taskq.web.runs

The [Run review, decisions, and actor lineage
guide](../guides/run-review-and-lineage.md) covers mounting, fail-closed
authentication, per-resource authorization, endpoint parameters, and response
shapes. The [Observability guide](../guides/observability.md) documents the
classified `runs-*` log events, `run.forked` decision event, and
decision-persistence metric that cover fork and diff requests.

### Fork and diff options

`create_router` accepts additional options for fork mutations:

- `allow_forks: bool = False` opts into `POST /runs/{run_id}/forks`. The route
  returns `403` unless both `allow_forks=True` and `workflow_app` are supplied.
- `max_fork_body_bytes: int | None = None` caps the fork POST body (default
  1 MiB). The body is read only after authentication, the fork gate, and run
  authorization have all passed, and is refused with `415` for a non-JSON
  `Content-Type`, `400` for a malformed `Content-Length`, and `413` for a
  declared or received body over the limit.
- `mutation_dependencies` is an optional sequence of `fastapi.Depends(...)` or
  `fastapi.Security(...)` entries attached only to the fork mutation route,
  running after the router's authentication dependency.

`RunAction` is the authorization action passed to `authorize_run`:
`"read"`, `"read_io"`, `"diff"`, or `"fork"`. The metadata-only diff route
authorizes `"diff"` against both run ids before reading diff data and answers
`403` when either is denied. The step-diff route serves the same redacted
input/result/capture/upstream views as the step I/O route, so it authorizes
both `"diff"` and `"read_io"` against both run ids, so a legacy default-allow
hook written as `return action != "read_io"` keeps denying step
diffs after an upgrade instead of silently exposing them; write explicit
allow-list authorizers rather than default-allow hooks. The fork mutation
authorizes `"fork"` on the source run before any write. Principal identity
comes only from the return value of `auth_dependency`; request JSON cannot
supply it.

### Fork and diff endpoints

| Route | Notes |
|---|---|
| `GET /runs?forked_from_run_id={run_id}` | Filters runs by fork lineage using the metadata GIN index. A denied source id is withheld from each row as `forked_from_run_id=null` with `family_links_incomplete=true`. |
| `GET /runs/{run_id}/forks` | Keyset page of child `ForkLink` rows (`cursor`, `limit` 1 to 100, default 50). Denied child runs are omitted from both `items` and `next_cursor`. |
| `POST /runs/{run_id}/forks` | Enabled only with `allow_forks=True` and `workflow_app`. Requires an `Idempotency-Key` header of 1 to 128 visible ASCII characters. The request body accepts `overrides`, `from_steps`, `input`, `bypass_cache`, `priority`, `max_active_runs`, and `reason`; unknown fields, including any client-supplied principal, are rejected with `422`. The body is read after the auth, fork, and authorization gates inside `max_fork_body_bytes`. |
| `GET /runs/{run_a}/diff/{run_b}` | Two-axis run diff over step metadata and result hashes. Accepts repeated `value_target` query parameters (maximum 16) for in-database value comparison. The response carries `total_steps` (the exact compared-step total) and `truncated` (true when the service's `max_steps` cap, default 2000, cut the page). |
| `GET /runs/{run_a}/diff/{run_b}/steps/{step_key}` | Redacted, walk-budgeted deep step diff, with optional `map_index` query parameter. Authorizes both `"diff"` and `"read_io"` on both runs; aggregate upstream hydration is bounded at 2 MiB per side. |

The persisted fork run key is a SHA-256 hash of the source run id, the
authenticated principal subject, and the `Idempotency-Key` header, so different
principals never collide and the raw header is never stored. When
`auth_dependency` is configured, a fork mutation whose dependency returns no
usable principal identity (a raise-only or out-of-band dependency yielding
`None`, or a blank subject) is refused with `403` and the
`runs-fork-principal-missing` warning; distinct authenticated callers are
never silently collapsed into one anonymous run-key namespace; only an
explicitly unauthenticated mount (`auth_dependency=None`) uses the anonymous
subject. The first
creation returns `201 Created` with a `Location` header pointing to
`/runs/{new_run_id}`. An identical retry with the same key, principal, and
canonical request returns `200 OK` with the existing run. Reusing a key with a
different canonical request returns `409 Conflict` with an RFC 9457 Problem
Details body (`application/problem+json`, carrying `type`, `title`, `status`,
and `detail`). Typed workflow fork refusals map to explicit statuses: missing
source `404`; non-terminal source, source-state failure, and request conflict
`409`; workflow mismatch, override validation, unsupported target, and plan
budget failures `422`. A fork phase that exceeds its statement timeout, its
bounded lock wait, or its outer deadline refuses before any write (preflight)
or rolls back (write) and answers `504 Gateway Timeout` with
`Retry-After: 2` and a Problem Details body naming which bound fired.
Active-run backpressure from a
workflow cap or `max_active_runs` answers `429 Too Many Requests` with
`Retry-After: 2` and a Problem Details body. All responses carry
`Cache-Control: no-store`. The route's OpenAPI entry declares the full error
matrix (`200`, `201`, `400`, `401`, `403`, `404`, `409`, `413`, `415`, `422`,
`429`, `503`, `504`) with the Problem Details schema on `409`/`429`/`504`.

## Admin UI router factory

::: taskq.web.admin
    options:
      members:
        - AdminBlueprint
        - AdminBundle
        - AdminPoolUnavailableError
        - UI_POOL_MAX
        - ActorFirePolicy
        - ActorFirePolicyLike
        - compile_admin_router
        - create_router
        - setup_admin_state
        - teardown_admin_state
        - project_actor_fire_policy
        - get_pg_pool
        - get_stream_pool
        - get_schema
        - get_settings
        - get_redis_client
        - get_templates
        - get_base_path
        - get_principal
        - get_workflow_app
        - get_csrf_token
        - validate_csrf

### Router dependencies and helpers

Extra dependencies and router types in `taskq.web.admin._factory`, for hosts
that add routes to a mutable `create_router()` bundle's `bundle.router` (a
compiled blueprint's router is frozen; its hosts use a separate
`APIRouter`):

::: taskq.web.admin._factory
    options:
      members:
        - AdminRouter
        - get_admin_pool
        - get_read_backend
        - get_backend
        - has_dedicated_stream_pool
        - live_admin_pool_resolver
        - require_actions_enabled
        - require_dlq_redrive_enabled

## Admin UI authentication

`taskq.web.admin.auth` holds the SSO session core and the OIDC and SAML
provider factories used by the admin router. The [SSO guide](../guides/sso.md)
covers provider configuration, group allowlists, sessions, and mounting.

::: taskq.web.admin.auth
    options:
      members:
        - AuthBundle
        - IdentityClaims
        - OIDCAuthConfig
        - OIDCTokenContext
        - SAMLAuthConfig
        - SessionManager
        - create_auth_dependency
        - create_oidc_auth
        - create_saml_auth
        - create_session_verifier
        - logout_csrf_token
        - token_auth

## Prometheus metrics bridge

`taskq.contrib.prometheus` serves the OTel-to-Prometheus bridge for the admin
health metrics endpoint and standalone scrapes. The [Observability
guide](../guides/observability.md#prometheus-from-the-admin-process) covers
provider wiring and scrape configuration, and the [FastAPI
guide](../guides/fastapi.md#serve-worker-health-and-metrics-only-with-real-workerdeps)
shows the mounted router in the example app.

::: taskq.contrib.prometheus
    options:
      members:
        - create_metrics_router
        - ensure_prometheus_meter_provider

## Health router

::: taskq.web.health
