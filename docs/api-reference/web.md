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
shapes.

## Admin UI router factory

::: taskq.web.admin
    options:
      members:
        - AdminBundle
        - AdminPoolUnavailableError
        - UI_POOL_MAX
        - ActorFirePolicy
        - ActorFirePolicyLike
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
that add routes to `bundle.router`:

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

## Health router

::: taskq.web.health
