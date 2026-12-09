"""Worker DI provider registration and ordered startup validation guards.

Single source of truth for the providers a worker auto-registers into its
:class:`~taskq._di.registry.ProviderRegistry` and the ordered guard pipeline
enforced before scope bootstrap. Consumed by both real worker startup
(:mod:`taskq.worker._bootstrap`) and the non-mutating pre-flight in
``taskq workgroup validate`` (:mod:`taskq.worker.workgroup`).
"""

from __future__ import annotations

import importlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

import asyncpg

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq.backend.clock import Clock, SystemClock
from taskq.exceptions import DIError
from taskq.obs import ErrorReporter
from taskq.ratelimit.refs import KeyedRateLimitRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.registry import registry as rl_registry
from taskq.settings import WorkerSettings

if TYPE_CHECKING:
    from taskq.actor import ActorRef

__all__ = [
    "WorkerLoopProviderRegistrations",
    "has_redis_configured",
    "redis_extra_installed",
    "register_worker_loop_providers",
    "register_worker_process_providers",
    "resolve_rate_limit_registry",
    "served_redis_rate_limits",
    "validate_clock_scope",
    "validate_error_reporter_scope",
    "validate_pre_deps_di_guards",
    "validate_redis_rate_limit_scope",
    "validate_transaction_connection_scope",
    "validate_worker_di_graph",
    "worker_injected_provider_scopes",
]

#: Canonical scope declaration for the providers every worker auto-registers
#: unless the application already registered its own provider for that type.
_CORE_WORKER_PROVIDER_SCOPES: Final[Mapping[type, Scope]] = {
    WorkerSettings: Scope.PROCESS,
    Clock: Scope.PROCESS,
    asyncpg.Pool: Scope.LOOP,
    RateLimitRegistry: Scope.LOOP,
}
_REDIS_WORKER_PROVIDER_SCOPE: Final[Scope] = Scope.LOOP


@dataclass(frozen=True, slots=True)
class WorkerLoopProviderRegistrations:
    """Which LOOP-scoped built-in providers bootstrap registered itself.

    Only providers registered by bootstrap (not application overrides) are
    eligible for in-place cache refresh when credentials hot-reload.
    """

    worker_pool_registered: bool
    redis_client_registered: bool


def redis_extra_installed() -> bool:
    """Whether the ``[redis]`` extra is importable in this environment.

    Probes by importing: an "is the optional extra installed" check can
    only be answered reliably by the import itself. The parent package is
    imported first because both cheap alternatives lie: ``find_spec`` on a
    dotted name raises ``ModuleNotFoundError`` when the parent is absent,
    and a ``redis.asyncio`` entry lingering in ``sys.modules`` answers
    "present" even when ``redis`` itself is unimportable.
    """
    try:
        importlib.import_module("redis")
        importlib.import_module("redis.asyncio")
    except ImportError:
        return False
    return True


def worker_injected_provider_scopes(*, redis_available: bool) -> dict[type, Scope]:
    """The provider types and scopes a worker auto-registers before validation."""
    provided: dict[type, Scope] = dict(_CORE_WORKER_PROVIDER_SCOPES)
    if redis_available and redis_extra_installed():
        import redis.asyncio as redis_async

        provided[redis_async.Redis] = _REDIS_WORKER_PROVIDER_SCOPE
    return provided


def register_worker_process_providers(registry: ProviderRegistry, settings: WorkerSettings) -> None:
    """Register the PROCESS-scoped built-in providers when absent."""
    if not registry.has_provider(WorkerSettings):
        registry.register_value(
            WorkerSettings, _CORE_WORKER_PROVIDER_SCOPES[WorkerSettings], settings
        )
    if not registry.has_provider(Clock):
        registry.register_value(Clock, _CORE_WORKER_PROVIDER_SCOPES[Clock], SystemClock())


def register_worker_loop_providers(
    registry: ProviderRegistry,
    *,
    worker_pool: asyncpg.Pool,
    rate_limit_registry: RateLimitRegistry,
    redis_client: object | None,
) -> WorkerLoopProviderRegistrations:
    """Register the LOOP-scoped built-in providers when absent.

    ``register_value`` registers no teardown in ``LoopScope``: ``open_worker_deps``
    remains the sole teardown owner for the worker pool and Redis client.
    """
    worker_pool_registered = not registry.has_provider(asyncpg.Pool)
    if worker_pool_registered:
        registry.register_value(
            asyncpg.Pool, _CORE_WORKER_PROVIDER_SCOPES[asyncpg.Pool], worker_pool
        )

    if not registry.has_provider(RateLimitRegistry):
        registry.register_value(
            RateLimitRegistry,
            _CORE_WORKER_PROVIDER_SCOPES[RateLimitRegistry],
            rate_limit_registry,
        )

    redis_client_registered = False
    if redis_client is not None and redis_extra_installed():
        import redis.asyncio as redis_async

        if not registry.has_provider(redis_async.Redis):
            registry.register_value(
                redis_async.Redis,
                _REDIS_WORKER_PROVIDER_SCOPE,
                # Why: redis_client is typed object | None to keep this module
                # importable without the optional [redis] extra; the guard above
                # ensures the extra is present before registering it.
                cast("redis_async.Redis", redis_client),
            )
            redis_client_registered = True

    return WorkerLoopProviderRegistrations(
        worker_pool_registered=worker_pool_registered,
        redis_client_registered=redis_client_registered,
    )


def resolve_rate_limit_registry(
    explicit: RateLimitRegistry | None,
    di_registry: ProviderRegistry,
) -> RateLimitRegistry:
    """Resolve this worker's ``RateLimitRegistry`` (documented order).

    1. An explicit ``rate_limit_registry=`` argument wins, but co-present
       with a DI ``RateLimitRegistry`` provider it raises ``TypeError``
       (ambiguous: bootstrap and dispatch would diverge).
    2. A ``RateLimitRegistry`` provider pre-registered in *di_registry*,
       **value providers only, at ``Scope.LOOP``**: a factory/class provider
       would split-brain (bootstrap using one instance while LOOP-scope
       dispatch resolution produced another), so it fails fast with
       ``TypeError``. A non-LOOP scope fails fast too: dispatch resolves
       the registry from the LOOP-scope cache, so any other scope would
       bootstrap against one instance while dispatch found none (silently
       disabling rate limiting).
    3. The module singleton (unchanged default).
    """
    if explicit is not None and di_registry.has_provider(RateLimitRegistry):
        raise TypeError(
            "rate_limit_registry= was passed explicitly AND a RateLimitRegistry "
            "provider is registered in di_registry, ambiguous configuration; "
            "pass one or the other, not both"
        )
    if explicit is not None:
        return explicit
    if di_registry.has_provider(RateLimitRegistry):
        entry = di_registry.get(RateLimitRegistry)
        if entry.kind != "value":
            raise TypeError(
                "RateLimitRegistry must be registered as a value provider "
                f"(register_value), got kind={entry.kind!r}, the worker must "
                "resolve one concrete instance at bootstrap"
            )
        if entry.scope is not Scope.LOOP:
            raise TypeError(
                "RateLimitRegistry value provider must be registered at "
                f"Scope.LOOP (got {entry.scope.name}), dispatch resolves the "
                "registry from the LOOP-scope cache; a non-LOOP registration "
                "bootstraps against one instance while dispatch finds none, "
                "silently disabling rate limiting"
            )
        return cast(RateLimitRegistry, entry.impl)
    return rl_registry


def served_redis_rate_limits(
    actors: Mapping[str, ActorRef[Any, Any]] | Sequence[ActorRef[Any, Any]] | None,
    rl_reg: RateLimitRegistry,
) -> list[str]:
    """Names of Redis-backed rate limits declared by this worker's actors.

    Scoped to served actors: the rate-limit registry is process-global and
    may carry limits for actors this worker never dispatches. Walks both named
    limits (resolved against *rl_reg*) and :class:`KeyedRateLimitRef`
    declarations, whose concrete buckets materialize only at first acquire.
    """
    if not actors:
        return []
    refs = actors.values() if isinstance(actors, Mapping) else actors
    offending: set[str] = set()
    for ref in refs:
        for limit in ref.rate_limits:
            if isinstance(limit, str):
                prim = rl_reg.rate_limits.get(limit)
                if prim is not None and prim.backend == "redis":
                    offending.add(limit)
            elif isinstance(limit, KeyedRateLimitRef):
                if limit.backend == "redis":
                    offending.add(limit.base_name)
            else:
                if limit.backend == "redis":
                    offending.add(limit.name)
    return sorted(offending)


def has_redis_configured(
    *,
    registry: ProviderRegistry,
    redis_configured: bool,
    redis_client: object | None = None,
) -> bool:
    """Whether Redis is available via WorkerConnections, TASKQ_REDIS_URL, or DI."""
    if redis_client is not None or redis_configured:
        return True
    if not redis_extra_installed():
        return False
    import redis.asyncio as redis_async

    return registry.has_provider(redis_async.Redis)


def validate_clock_scope(registry: ProviderRegistry) -> None:
    """Require an application Clock override to live where bootstrap reads it.

    An absent Clock is auto-registered at PROCESS scope. A user registration
    wins, but the backend and consumer loops read the resolved instance from
    ProcessScope, so any other scope would fail after provider bootstrap.
    """
    if not registry.has_provider(Clock):
        return
    entry = registry.get(Clock)
    if entry.scope is Scope.PROCESS:
        return
    raise DIError(
        f"Clock is registered at {entry.scope.name} scope; "
        "worker bootstrap reads Clock from ProcessScope, so it must be PROCESS scoped"
    )


def validate_transaction_connection_scope(
    registry: ProviderRegistry, *, max_concurrency: int
) -> None:
    """Reject a shared connection that concurrent actors cannot use safely.

    Dispatch reads only the LOOP-scope cache when selecting the connection
    that wraps actor writes and the terminal write in one transaction. With
    multiple slots, a PROCESS/THREAD registration (or a TRANSIENT value)
    silently selects autonomous commits while sharing one connection across
    actors. A teardown-bearing TRANSIENT provider (an async-generator factory
    or closeable class) is per-invocation, and a single-slot worker cannot
    overlap actor calls, so those autonomous-injection shapes are safe.
    """
    if max_concurrency <= 1 or not registry.has_provider(asyncpg.Connection):
        return
    entry = registry.get(asyncpg.Connection)
    if entry.scope is Scope.LOOP or (entry.scope is Scope.TRANSIENT and entry.kind != "value"):
        return
    raise DIError(
        f"asyncpg.Connection is registered as a {entry.scope.name} {entry.kind} provider; "
        "with max_concurrency > 1 it must be LOOP scoped, or a teardown-bearing "
        "TRANSIENT provider (an async-generator factory or closeable class that "
        "releases each connection when the invocation scope closes)"
    )


def validate_redis_rate_limit_scope(registry: ProviderRegistry) -> None:
    """Require the Redis client used by rate-limit dispatch to live in LoopScope."""
    if not redis_extra_installed():
        return
    import redis.asyncio as redis_async

    if not registry.has_provider(redis_async.Redis):
        return
    entry = registry.get(redis_async.Redis)
    if entry.scope is Scope.LOOP:
        return
    raise DIError(
        "redis.asyncio.Redis must be registered at Scope.LOOP when served actors "
        "declare Redis-backed rate limits; dispatch resolves the client from the "
        f"LOOP-scope cache; got {entry.scope.name}"
    )


def validate_error_reporter_scope(registry: ProviderRegistry) -> None:
    """Refuse an ErrorReporter registered at a scope the hook cannot outlive.

    A terminal-failure hook runs after the actor's invocation scope has
    closed, so a TRANSIENT registration can never resolve. Failing worker
    startup names the registration before any job exists.
    """
    if not registry.has_provider(ErrorReporter):
        return
    entry = registry.get(ErrorReporter)
    if entry.scope in (Scope.PROCESS, Scope.THREAD, Scope.LOOP):
        return
    raise DIError(
        f"ErrorReporter is registered at {entry.scope.name} scope; a terminal-failure "
        "hook outlives the actor invocation and must be PROCESS, THREAD or LOOP scoped"
    )


def validate_pre_deps_di_guards(registry: ProviderRegistry, *, max_concurrency: int) -> None:
    """Run DI scope guards that can fail before worker pools are opened."""
    validate_clock_scope(registry)
    validate_transaction_connection_scope(registry, max_concurrency=max_concurrency)


def validate_worker_di_graph(
    registry: ProviderRegistry,
    *,
    actors: Mapping[str, ActorRef[Any, Any]] | Sequence[ActorRef[Any, Any]] | None,
    max_concurrency: int,
    rate_limit_registry: RateLimitRegistry | None = None,
    redis_configured: bool,
    redis_client: object | None = None,
    seal: bool,
) -> None:
    """Run the worker's complete ordered DI validation sequence.

    Shared by worker bootstrap (``seal=True``, after registering the real
    built-in providers) and ``taskq workgroup validate`` (``seal=False``,
    using :meth:`ProviderRegistry.check_valid` with the canonical
    :func:`worker_injected_provider_scopes` table so the resolved registry
    remains unsealed and unmutated).
    """
    validate_pre_deps_di_guards(registry, max_concurrency=max_concurrency)

    resolved_rl = (
        rate_limit_registry
        if rate_limit_registry is not None
        else resolve_rate_limit_registry(None, registry)
    )

    redis_backed = served_redis_rate_limits(actors, resolved_rl)
    if redis_backed:
        validate_redis_rate_limit_scope(registry)
        if not has_redis_configured(
            registry=registry,
            redis_configured=redis_configured,
            redis_client=redis_client,
        ):
            msg = (
                "Redis-backed rate limit(s) declared by served actors but no Redis "
                f"is configured: {', '.join(redis_backed)}. Set TASKQ_REDIS_URL, "
                "pass WorkerConnections(redis_client=...) / redis_client_factory=..., "
                "or register a redis.asyncio.Redis DI provider."
            )
            if seal:
                raise RuntimeError(msg)
            raise DIError(msg)

    actors_list: list[ActorRef[Any, Any]] | None = None
    if actors:
        actors_list = list(actors.values()) if isinstance(actors, Mapping) else list(actors)

    if seal:
        registry.validate(actors=actors_list, rate_limit_registry=resolved_rl)
    else:
        extra_provided = worker_injected_provider_scopes(
            redis_available=redis_configured or redis_client is not None,
        )
        registry.check_valid(
            actors=actors_list,
            extra_provided=extra_provided,
            rate_limit_registry=resolved_rl,
        )

    validate_error_reporter_scope(registry)
