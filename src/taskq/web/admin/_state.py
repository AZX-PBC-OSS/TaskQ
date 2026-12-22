"""The admin package's ``app.state`` lookup and live-resource resolution leaf.

``_factory.py``'s request dependencies, ``auth/saml.py``'s replay-store wiring,
and the nested progress router all resolve TaskQ's namespaced ``app.state``
keys with the same legacy-fallback and live-client rules. The rules live in
this leaf rather than in ``_factory`` because the factory imports the auth
package, whose ``__init__`` imports ``saml`` — importing the factory from saml
would be an import cycle, so the shared mechanism sits below both, importing
nothing from the admin package.

Live resolution, never a cached copy: a host that constructs the admin router
before its lifespan opens the pool, or that hands over a :class:`TaskQ` client
which :meth:`TaskQ.reload_credentials` later rotates, has the current resource
read on every request. A closed client or an unbound deferred pool is reported
as :class:`~taskq.web.admin.AdminPoolUnavailableError`, which the error
boundary renders as the same ``503 postgres_unavailable`` outage a dead
database answers.

The other half of that contract is the key inventory below
(:data:`_ADMIN_STATE_ATTRS`): setup publishes it, teardown deletes it, and the
legacy fallback applies exactly when none of the wiring markers is present.
"""

import asyncio
from dataclasses import dataclass, field
from typing import Any

import asyncpg

from taskq.backend._protocol import Backend
from taskq.constants import DEFAULT_ADMIN_ACQUIRE_TIMEOUT
from taskq.exceptions import ClientNotOpenError
from taskq.settings import TaskQSettings
from taskq.web._readiness import AdminPoolUnavailableError
from taskq.web._stream_broker import ResolverKind

__all__ = [
    "AdminPoolUnavailableError",
    "admin_pool_ready",
    "dedicated_stream_pool",
    "get_or_create_admin_runtime_state",
    "is_namespaced_admin_state",
    "resolve_live_admin_acquire_timeout",
    "resolve_live_backend",
    "resolve_live_pg_pool",
    "resolve_live_redis_client",
    "resolve_live_schema",
    "resolve_live_settings",
    "resolve_live_stream_pool",
    "resolve_state_attr",
    "resolve_state_optional",
]

#: Pool/client wiring markers. Any one present means TaskQ wired the app, so
#: its lifecycle state is authoritative and the legacy fallback no longer applies.
_NAMESPACED_ADMIN_STATE_KEYS: tuple[str, ...] = (
    "taskq_client",
    "taskq_pg_pool",
    "taskq_schema",
)

#: Every ``app.state`` attribute the admin wiring publishes, in one inventory.
#: ``setup_admin_state`` writes all of them except ``taskq_listen_budget``
#: (created on the first LISTEN stream, keyed by the pool's budget) and
#: ``taskq_exception_handlers`` (written by the error-handler installation), and
#: ``teardown_admin_state`` deletes each one that is present. A key added to the
#: wiring without joining this tuple would survive teardown into the next
#: lifespan, so the embedded-mount suite pins the published set against it.
_ADMIN_STATE_ATTRS: tuple[str, ...] = (
    "taskq_actor_fire_policies",
    "taskq_backend",
    "taskq_base_path",
    "taskq_client",
    "taskq_db_clock_offset",
    "taskq_exception_handlers",
    "taskq_fleet_snapshot_memo",
    "taskq_listen_budget",
    "taskq_pg_pool",
    "taskq_pool_backend",
    "taskq_rate_limit_registry",
    "taskq_redis_client",
    "taskq_redis_health_cache",
    "taskq_runtime_state",
    "taskq_schema",
    "taskq_session_verifier",
    "taskq_settings",
    "taskq_stream_pool",
    "taskq_templates",
    "taskq_workflow_app",
    "taskq_workflows_enabled",
)


@dataclass(slots=True)
class _AdminRuntimeState:
    """One admin app's mutable runtime latches and nested progress SSE budget.

    Owned by ``app.state.taskq_runtime_state`` rather than a router class or a
    route closure, so a router shared across apps keeps each app's cookie
    warning latch, progress warning latches, run-now fire-policy disclosure
    latches, and stream budget isolated. The state outlives repeated setup and
    bundle replacement within one app lifespan, and teardown removes it so the
    next lifespan starts fresh.
    """

    cookie_scheme_mismatch_warned: bool = False
    progress_degraded_mode_logged: bool = False
    progress_not_reinvocable_logged: set[ResolverKind] = field(
        default_factory=lambda: set[ResolverKind]()
    )
    #: The (kind, actor) pairs whose run-now fire-policy disclosure already
    #: fired for this app: each gap warns once per app, never per request.
    fire_policy_gaps_warned: set[tuple[str, str]] = field(
        default_factory=lambda: set[tuple[str, str]]()
    )
    progress_sse_budget: tuple[int, asyncio.Semaphore] | None = None

    def progress_sse_semaphore(self, limit: int) -> asyncio.Semaphore:
        """Return this app's progress SSE semaphore for *limit*.

        The same limit reuses the existing semaphore so live streams and new
        streams share one admission budget. A replacement bundle publishing a
        different limit installs a fresh semaphore for subsequent streams;
        streams already holding leases keep and release them on the old one.
        """
        budget = self.progress_sse_budget
        if budget is not None and budget[0] == limit:
            return budget[1]
        semaphore = asyncio.Semaphore(limit)
        self.progress_sse_budget = (limit, semaphore)
        return semaphore


def get_or_create_admin_runtime_state(state: Any) -> _AdminRuntimeState:
    """Return the admin runtime state on *state*, attaching one lazily if absent.

    Lazy creation serves legacy manual wiring that never calls
    ``setup_admin_state``. It writes only ``taskq_runtime_state`` and therefore
    never flips :func:`is_namespaced_admin_state`.
    """
    runtime: Any = getattr(state, "taskq_runtime_state", None)
    if isinstance(runtime, _AdminRuntimeState):
        return runtime
    runtime = _AdminRuntimeState()
    state.taskq_runtime_state = runtime
    return runtime


def resolve_state_attr(state: Any, namespaced: str, legacy: str) -> Any:
    """Read a required key, using legacy state only without TaskQ wiring."""
    if is_namespaced_admin_state(state) or hasattr(state, namespaced):
        return getattr(state, namespaced)
    return getattr(state, legacy)


def resolve_state_optional(state: Any, namespaced: str, legacy: str, default: Any = None) -> Any:
    """Read an optional key, using legacy state only without TaskQ wiring."""
    if is_namespaced_admin_state(state) or hasattr(state, namespaced):
        return getattr(state, namespaced, default)
    return getattr(state, legacy, default)


def is_namespaced_admin_state(state: Any) -> bool:
    """Whether TaskQ wired *state* (rather than a host's own legacy attributes)."""
    return any(hasattr(state, key) for key in _NAMESPACED_ADMIN_STATE_KEYS)


def resolve_live_pg_pool(state: Any) -> asyncpg.Pool:
    """The live PostgreSQL pool *state* currently serves from.

    Client wiring asks the client first, because its lifecycle is
    authoritative: a closed (or not yet opened) client fails the whole admin
    surface closed even while a host-supplied
    ``app.state.taskq_pg_pool`` override sits open beside it. When the
    override is set it is the pool every admin read and pool-mediated
    write takes (a dedicated read-sized pool on the same database and
    schema); when it is unset the client's own pool serves. Both handles
    are read on every call,
    so a credential rotation and a host swapping the override each reach the
    admin surface with no second copy stored here.

    A deferred raw wiring whose readiness was never established raises
    :class:`AdminPoolUnavailableError` instead of handing back ``None``.
    """
    client: Any = getattr(state, "taskq_client", None)
    if client is not None:
        try:
            client_pool: asyncpg.Pool | None = client.pg_pool
        except ClientNotOpenError as exc:
            raise AdminPoolUnavailableError(
                "the TaskQ client this admin UI was mounted with is not open, so "
                "the admin surface is unavailable: call TaskQ.open() before serving "
                "admin requests (a closed client fails closed until it is reopened, "
                "even when pg_pool= is set)."
            ) from exc
        if client_pool is None:  # pragma: no cover - an open TaskQ always has a pool
            raise AdminPoolUnavailableError(
                "the TaskQ client this admin UI was mounted with reported no PostgreSQL pool."
            )
        override_pool: asyncpg.Pool | None = getattr(state, "taskq_pg_pool", None)
        return client_pool if override_pool is None else override_pool

    pool = resolve_state_optional(state, "taskq_pg_pool", "pg_pool", None)
    if pool is None:
        raise AdminPoolUnavailableError(
            "no PostgreSQL pool is bound to this admin UI: pass pg_pool to "
            "create_router or AdminBlueprint.bind, or bind it in "
            "setup_admin_state(app, bundle, pg_pool=...) before serving "
            "admin requests."
        )
    return pool


def admin_pool_ready(state: Any) -> bool:
    """Whether the admin's live primary pool is available to back a stream."""
    try:
        resolve_live_pg_pool(state)
    except AdminPoolUnavailableError:
        return False
    return True


def resolve_live_schema(state: Any) -> str | None:
    """The live schema name *state* currently serves from, or ``None`` if unset."""
    schema: str | None = resolve_state_optional(state, "taskq_schema", "schema", None)
    return schema


def resolve_live_settings(state: Any) -> TaskQSettings | None:
    """Resolve the active :class:`TaskQSettings` from *state*, or ``None`` if unset.

    Reads ``app.state.taskq_settings`` first so a host application's own
    ``app.state.settings`` is never clobbered or misread. Falls back to
    ``app.state.settings`` only when ``taskq_settings`` is absent and the
    legacy attribute is actually a :class:`TaskQSettings` instance.
    """
    if hasattr(state, "taskq_settings"):
        settings: TaskQSettings | None = state.taskq_settings
        return settings
    legacy: Any = getattr(state, "settings", None)
    if isinstance(legacy, TaskQSettings):
        return legacy
    return None


def resolve_live_admin_acquire_timeout(
    state: Any, *, default: float = DEFAULT_ADMIN_ACQUIRE_TIMEOUT
) -> float:
    """The current ``TASKQ_ADMIN_ACQUIRE_TIMEOUT`` from *state*, or *default*.

    Delegates to :func:`resolve_live_settings` so direct routes, backend
    mutations, the bounded read adapter, and the shared SAML replay store all
    share one settings precedence contract.
    """
    settings = resolve_live_settings(state)
    if settings is None:
        return default
    return settings.admin_acquire_timeout


def dedicated_stream_pool(state: Any) -> asyncpg.Pool | None:
    """The host's dedicated LISTEN pool on *state*, or ``None`` in shared mode.

    Reads strictly from the namespaced ``app.state.taskq_stream_pool`` key so
    pool selection and dedicated LISTEN-budget accounting always agree and an
    unrelated host ``app.state.stream_pool`` attribute is never captured.
    Normalizes a stream pool pointing at the live primary pool to ``None`` so
    a host keeping ``app.state.taskq_stream_pool`` in step with a shared
    primary pool never activates the dedicated LISTEN budget.
    """
    stream_pool: asyncpg.Pool | None = getattr(state, "taskq_stream_pool", None)
    if stream_pool is None:
        return None
    try:
        live_pg_pool = resolve_live_pg_pool(state)
    except AdminPoolUnavailableError:
        return stream_pool
    if stream_pool is live_pg_pool:
        return None
    return stream_pool


def resolve_live_stream_pool(state: Any) -> asyncpg.Pool:
    """The live pool a LISTEN stream takes its dedicated connection from.

    A host that dedicated a separate ``stream_pool`` isolates long-lived
    admin streams from page renders; the normalized value lives under
    ``app.state.taskq_stream_pool`` (``None`` when the streams share the
    primary pool). Resolved live, so a host that swaps
    ``app.state.taskq_stream_pool`` moves reconnects onto the replacement, and
    an unset value falls through to the live primary pool — which raises
    :class:`AdminPoolUnavailableError` when there is none, exactly as a page
    render would.
    """
    stream_pool = dedicated_stream_pool(state)
    if stream_pool is not None:
        return stream_pool
    return resolve_live_pg_pool(state)


def resolve_live_backend(state: Any) -> Backend | None:
    """The host's Backend, or ``None`` when mutations are not configured.

    A TaskQ client brings its own backend (the same one the trigger app
    enqueues through), resolved live so it follows the client's rotation. Raw
    wiring uses the host-supplied backend and keeps the legacy fallback.
    """
    client: Any = getattr(state, "taskq_client", None)
    if client is not None:
        try:
            backend: Backend | None = client.backend
        except ClientNotOpenError as exc:
            raise AdminPoolUnavailableError(
                "the TaskQ client this admin UI was mounted with is not open, so "
                "its Backend is unavailable: call TaskQ.open() before serving "
                "admin requests."
            ) from exc
        return backend
    return resolve_state_optional(state, "taskq_backend", "backend", None)


def resolve_live_redis_client(state: Any) -> Any | None:
    """The live Redis client, or ``None`` when Redis is not configured.

    A TaskQ client answers with whichever handle it holds — caller-supplied,
    opened from ``redis_url``, or built by a credential-backed factory and
    swapped on credential reload — so every deployment shape reaches the admin
    routes identically. Raw wiring keeps the legacy fallback.
    """
    client: Any = getattr(state, "taskq_client", None)
    if client is not None:
        try:
            redis_client: Any | None = client.redis_client
        except ClientNotOpenError as exc:
            raise AdminPoolUnavailableError(
                "the TaskQ client this admin UI was mounted with is not open, so "
                "its Redis client is unavailable: call TaskQ.open() before "
                "serving admin requests."
            ) from exc
        return redis_client
    return resolve_state_optional(state, "taskq_redis_client", "redis_client", None)
