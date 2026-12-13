# Web

Admin UI and progress streaming routers.

`taskq.web` is an empty module (docstring only); it renders no members. The directives
below target the concrete submodules instead. See also the [Admin UI guide](../guides/admin-ui.md)
and [Progress & Streaming guide](../guides/progress.md) for task-oriented walkthroughs.

## Progress SSE router

::: taskq.web.progress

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

Additional dependencies and router types in `taskq.web.admin._factory` for hosts adding routes to `bundle.router`:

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
