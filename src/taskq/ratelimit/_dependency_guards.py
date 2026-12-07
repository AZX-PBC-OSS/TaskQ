"""Shared dependency guards for the rate-limit surfaces: the store-delegate
preamble and the store-infrastructure exception classification.

Every Redis and PG delegate (the token bucket's methods and both
sliding-window styles' module functions) opens with the same two-guard
block: the store client and the settings must both be injected or the
delegate cannot answer. The guards here preserve the exception-type
split every caller and wording pin relies on:

* a missing **PG pool** raises the typed
  :class:`taskq.exceptions.RateLimitDependencyUnavailable`, the
  fail-closed denial contract the acquire boundary maps to a denial
  outcome (see that class's docstring);
* every other missing dependency (the Redis client, the settings) is a
  plain :class:`RuntimeError`, never the typed denial.

Both helpers return the injected dependency paired with the settings'
schema name, the value every delegate extracts immediately after the
guards.

The exception-family builders below are the single source of truth for
"the limiter's store could not answer" classification, consumed by
``taskq.worker.deps`` (the pool-infra family) and
``taskq.worker._consumer`` (the rate-limit dependency family), and by the
ratelimit registry's cancellation settlement (recognising a settled
in-flight store error as a dependency failure). They import asyncpg and
redis lazily so ``taskq.ratelimit`` stays free of eager optional-dependency
imports (``taskq.testing`` pins that importing it must not load either
module).
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from taskq.exceptions import RateLimitDependencyUnavailable

if TYPE_CHECKING:
    import asyncpg
    import redis.asyncio as redis_async

    from taskq.settings import WorkerSettings

__all__ = [
    "_require_pg",
    "_require_redis",
    "is_rate_limit_dependency_exception",
    "pg_infra_exceptions",
    "rate_limit_dependency_exceptions",
]


def _require_pg(
    pg_pool: asyncpg.Pool | None,
    settings: WorkerSettings | None,
    role: str,
) -> tuple[asyncpg.Pool, str]:
    """Guard the PG store dependency, return ``(pool, schema_name)``.

    ``role`` is the message suffix pinning which delegate failed (``"postgres
    backend"``, ``"postgres gcra refund"``, ...), preserved byte-identical.
    """
    if pg_pool is None:
        raise RateLimitDependencyUnavailable(f"pg_pool not injected for {role}")
    if settings is None:
        raise RuntimeError(f"settings not injected for {role}")
    return pg_pool, settings.schema_name


def _require_redis(
    redis_client: redis_async.Redis | None,
    settings: WorkerSettings | None,
    role: str,
) -> tuple[redis_async.Redis, str]:
    """Guard the Redis client dependency, return ``(client, schema_name)``.

    Both guards raise plain :class:`RuntimeError`: only the PG store's
    absence is the typed fail-closed denial. ``role`` is the message
    suffix (``"redis backend"``, ``"redis gcra refund"``, ...),
    preserved byte-identical.
    """
    if redis_client is None:
        raise RuntimeError(f"redis_client not injected for {role}")
    if settings is None:
        raise RuntimeError(f"settings not injected for {role}")
    return redis_client, settings.schema_name


def pg_infra_exceptions(*, import_optional: bool = True) -> tuple[type[BaseException], ...]:
    """What a bounded pool operation raises for infrastructure reasons.

    ``(TimeoutError, OSError)`` plus asyncpg's
    ``(PostgresError, InterfaceError, InternalClientError)``: the shared
    classification for every direct-DSN acquire site (see
    :data:`taskq.worker.deps.POOL_INFRA_EXCEPTIONS`, which is derived from
    this helper so the two cannot drift). Built per call rather than at
    import time so this leaf module never loads asyncpg eagerly.

    ``import_optional=False`` never *loads* asyncpg: a missing module
    narrows the family to the stdlib members before any import is
    attempted, and an already-loaded one is a dictionary hit. That is the
    classification path :func:`is_rate_limit_dependency_exception` serves —
    an asyncpg exception instance can only exist when its module is
    already loaded, so a miss cannot hide a member in play.
    """
    if not import_optional and sys.modules.get("asyncpg") is None:
        return (TimeoutError, OSError)
    import asyncpg

    return (
        TimeoutError,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
        asyncpg.InternalClientError,
        OSError,
    )


def rate_limit_dependency_exceptions(
    *, import_optional: bool = True
) -> tuple[type[BaseException], ...]:
    """What a limiter acquire raises when its STORE failed to answer.

    Extends :func:`pg_infra_exceptions` with the typed
    :class:`RateLimitDependencyUnavailable` (a store that cannot answer,
    not a job defect — including the no-pool PG-fallback error) and, when
    the ``[redis]`` extra is installed, ``redis.RedisError``. Without
    redis-py no Redis error can occur on these paths, so its absence
    narrows the family rather than weakening it. ``import_optional`` has
    the same never-loads-a-missing-optional meaning as on
    :func:`pg_infra_exceptions`.
    """
    family: list[type[BaseException]] = [
        *pg_infra_exceptions(import_optional=import_optional),
        RateLimitDependencyUnavailable,
    ]
    if not import_optional and sys.modules.get("redis") is None:
        return tuple(family)
    try:
        import redis as _redis_mod
    except ImportError:
        return tuple(family)
    family.append(_redis_mod.RedisError)
    return tuple(family)


def is_rate_limit_dependency_exception(exc: BaseException) -> bool:
    """Whether *exc* means a rate-limit store dependency failed to answer.

    The import-free form of :func:`rate_limit_dependency_exceptions` for
    classifying an existing exception instance: it never imports an
    optional dependency, so import-sensitive paths (``taskq.testing`` pins
    that boundary) can call it safely.
    """
    return isinstance(exc, rate_limit_dependency_exceptions(import_optional=False))
