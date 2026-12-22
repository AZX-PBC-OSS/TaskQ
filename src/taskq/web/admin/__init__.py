"""FastAPI router factory for the built-in admin UI.

Importing this module requires the ``taskq[fastapi]`` optional extra.
"""

from taskq._fire_policy import ActorFirePolicy, ActorFirePolicyLike, project_actor_fire_policy
from taskq.constants import UI_POOL_MAX
from taskq.web._readiness import AdminPoolUnavailableError
from taskq.web.admin._factory import (
    AdminBlueprint,
    AdminBundle,
    compile_admin_router,
    create_router,
    get_base_path,
    get_csrf_token,
    get_pg_pool,
    get_principal,
    get_redis_client,
    get_schema,
    get_settings,
    get_stream_pool,
    get_templates,
    get_workflow_app,
    setup_admin_state,
    teardown_admin_state,
    validate_csrf,
)

__all__ = [
    "UI_POOL_MAX",
    "ActorFirePolicy",
    "ActorFirePolicyLike",
    "AdminBlueprint",
    "AdminBundle",
    "AdminPoolUnavailableError",
    "compile_admin_router",
    "create_router",
    "get_base_path",
    "get_csrf_token",
    "get_pg_pool",
    "get_principal",
    "get_redis_client",
    "get_schema",
    "get_settings",
    "get_stream_pool",
    "get_templates",
    "get_workflow_app",
    "project_actor_fire_policy",
    "setup_admin_state",
    "teardown_admin_state",
    "validate_csrf",
]
