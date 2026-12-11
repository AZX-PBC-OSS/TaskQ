"""The supervisor's database health-check pool: credentials, rotation, teardown.

A workgroup supervisor with health-checked children opens one small Postgres
pool of its own to read each child's heartbeat row. That pool is a credential
consumer like every other TaskQ resource: on a managed-identity deployment it
must authenticate the way the fleet does rather than falling back to a static
password, and a username-bearing credential (Vault dynamic database
credentials) pins the pool to one issued pair, so the pool has to be rebuilt
before the lease expires.

Three things this module owns, and nothing else does:

* **Which authentication the pool uses.** ``supervisor.health_pg_credential_provider``
  wins, then the deployment-wide ``TASKQ_PG_CREDENTIAL_PROVIDER``, then the
  static DSN. ``taskq.auth:USE_STATIC_CREDENTIALS`` deliberately selects the
  static DSN even when the environment names a provider, which is what a split
  deployment (workers on a managed identity, the health endpoint on a static
  role) needs.
* **One live pool reference.** :attr:`SupervisorHealthPool.pool` is the pool
  currently serving health checks. A rotation publishes the replacement there
  only after it is open and probed, then drains the displaced pool. The health
  loop resolves this reference for each check rather than capturing the pool
  opened at startup.
* **LIFO release.** :meth:`SupervisorHealthPool.aclose` stops the rotation,
  closes the pool, then closes the provider - the order every pool built
  through a provider is released in, because the credentials the pool
  authenticated with must outlive the connections using them.

Rotation is driven by the same machinery the worker and ``taskq ui serve``
use (:func:`taskq._reload_loop.run_reload_schedule`), so SIGHUP and
``TASKQ_RELOAD_INTERVAL`` mean one thing across the whole deployment: a
Vault-issued pair is replaced at half its lease TTL, or on the operator's
interval, while a failed rebuild leaves the serving pool available. Only a
provider-backed pool rotates - a static-DSN pool holds nothing that can expire.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import CoroutineType
from typing import TYPE_CHECKING, Any, Final

import asyncpg
import structlog

from taskq._bounded_open import open_within_connect_budget
from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    CloseEventFamily,
    close_pool_bounded,
    close_provider_bounded,
)
from taskq._forkguard import guarded_connection_class
from taskq._reaper import reap_cancelled_child
from taskq._reload_loop import run_reload_schedule
from taskq._shield import shield_until_complete
from taskq.auth import (
    USE_STATIC_CREDENTIALS_REF,
    PgCredentialProvider,
    ReloadSchedule,
    make_pg_pool_factory,
    resolve_pg_credential_provider,
)
from taskq.backend._pg_capabilities import probe_pg_capabilities, require_supported_pg
from taskq.connections import (
    PoolFactory,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the one implementation of the bounded pool checkout (release carries the reset timeout and never raises); a copy here would drift from the discipline it documents.
    clamp_pool_min_size,
    direct_tls_kwargs,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    role_reaches_pooler,
    statement_cache_kwargs,
)
from taskq.obs import get_logger

if TYPE_CHECKING:
    from taskq.settings import TaskQSettings

__all__ = ["SupervisorHealthPool", "open_supervisor_health_pool"]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_POOL_LABEL: Final[str] = "workgroup-health"
"""Name the pool carries in every bounded-close log event and the label the
per-connection init hook reports itself under."""

_RELOAD_ROLE: Final[str] = "workgroup-health"
"""``role`` on the reload loop's ``credentials-reloaded`` /
``credentials-reload-failed`` events."""

_HEALTH_POOL_COMMAND_TIMEOUT_SECS: Final[float] = 5.0
"""Default per-statement bound on the health pool.

The capability probe and every health query run under it, so a server that
accepts a statement and never answers cannot park startup or a check.
"""

_HEALTH_POOL_FIELDS: Final[tuple[str, ...]] = (
    "schema_name",
    "pg_direct_tls",
    "pg_tcp_keepalive",
    "pg_is_pooled",
    "pg_pooler_prepared_statements",
    "pool_min_size",
    "pool_max_inactive_lifetime",
    "pool_max_queries",
    "pg_connect_timeout",
    "statement_cache_size",
    "max_cached_statement_lifetime",
    "max_cacheable_statement_size",
    "pg_credential_provider",
    "reload_interval",
)
"""The ``TaskQSettings`` fields the supervisor's health pool is built from.

A supervisor with its own health endpoint deliberately does not load
``WorkerSettings`` (a worker-only field it never reads must not fail the
supervisor), so this is the narrow set the pool itself needs: the TLS/pooler
declarations, the statement cache, the connection lifecycle and keepalive,
and the credential rotation cadence. Everything else keeps the model default.
Field names, not env names: they are resolved through
``TaskQSettings.load_with_overrides``, which derives each field's env
spelling the way ``load()`` does, so a renamed alias cannot silently miss
this pool.
"""


@dataclass(frozen=True, slots=True)
class _HealthEndpoint:
    """The resolved endpoint one health pool is opened against.

    Everything the pool needs that comes from configuration: the DSN, the
    schema its query reads, the direct-TLS mode of *that* endpoint, and the
    credential-provider ref selected by the uniform precedence.
    """

    settings: TaskQSettings
    dsn: str
    schema: str
    direct_tls: bool
    provider_ref: str | None


def _resolve_endpoint(
    *,
    dsn: str | None,
    schema: str | None,
    direct_tls: bool | None,
    provider_ref: str | None,
) -> _HealthEndpoint:
    """Resolve the health pool's settings, endpoint and selected auth ref.

    *provider_ref* is the ``[supervisor]`` override; ``None`` means "whatever
    the deployment configured", which is the exact precedence the workers
    follow. Both branches apply that same rule - the only difference is where
    the settings come from.
    """
    from taskq.settings import (
        SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
        TaskQSettings,
        WorkerSettings,
    )

    if dsn:
        # No full WorkerSettings load for an explicit health DSN: the
        # supervisor must not fail on a worker-only field it never reads.
        # Only the pool's own knobs (plus schema_name) are resolved through
        # the same env/.env cascade, and the endpoint override is applied
        # before validation so the global mode it replaces need not fit this
        # endpoint.
        overrides: dict[str, str] = {"pg_dsn": dsn}
        if direct_tls is not None:
            overrides["pg_direct_tls"] = str(direct_tls).lower()
        if provider_ref == USE_STATIC_CREDENTIALS_REF:
            # The literal sentinel is the one ref allowed to keep a pinned
            # pool floor. Apply it before validation so a deployment-wide
            # provider cannot reject this deliberately static split endpoint.
            overrides["pg_credential_provider"] = USE_STATIC_CREDENTIALS_REF
        settings = TaskQSettings.load_with_overrides(overrides, field_names=_HEALTH_POOL_FIELDS)
        resolved_dsn = dsn
        resolved_direct_tls = settings.pg_direct_tls
    else:
        if provider_ref == USE_STATIC_CREDENTIALS_REF:
            # Same ordering as the explicit-endpoint arm, excluding the
            # worker-only per-queue capacity maps the supervisor never reads.
            settings = WorkerSettings.load_with_overrides(
                {"pg_credential_provider": USE_STATIC_CREDENTIALS_REF},
                field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
            )
        else:
            settings = WorkerSettings.load_with_overrides(
                {},
                field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
            )
        resolved_dsn = str(settings.resolved_pg_dsn_direct)
        resolved_direct_tls = direct_tls if direct_tls is not None else settings.pg_direct_tls
    return _HealthEndpoint(
        settings=settings,
        dsn=resolved_dsn,
        schema=schema or settings.schema_name,
        direct_tls=resolved_direct_tls,
        provider_ref=provider_ref if provider_ref is not None else settings.pg_credential_provider,
    )


def _pool_min_size(endpoint: _HealthEndpoint, *, max_size: int, provider_backed: bool) -> int:
    """The ``min_size`` floor this pool is built with.

    ``TASKQ_POOL_MIN_SIZE`` cannot outrank the pool's ceiling, which is
    derived from the health-checked worker count rather than from a setting
    (see :func:`taskq.connections.clamp_pool_min_size`), and a provider-backed
    pool keeps no maintained floor at all: a pinned connection never expires,
    so it never re-authenticates with a freshly fetched credential.
    """
    return clamp_pool_min_size(
        resolve_pool_min_size(endpoint.settings.pool_min_size, provider_backed=provider_backed),
        max_size,
        pool_name="health",
    )


def _pool_factory(
    endpoint: _HealthEndpoint,
    *,
    provider: PgCredentialProvider | None,
    max_size: int,
    schedule: ReloadSchedule,
) -> PoolFactory:
    """Build the zero-arg async factory every (re)build of this pool runs.

    One factory for both arms, so startup and every rotation take exactly the
    same path and the pool's shape cannot drift between the first build and a
    replacement. *schedule* is the caller's, and the provider-backed factory
    records each issued credential on it - which is how a lease-derived
    rotation interval appears without any extra wiring.
    """
    settings = endpoint.settings
    stmt_kwargs = statement_cache_kwargs(settings, direct_role=True)
    min_size = _pool_min_size(endpoint, max_size=max_size, provider_backed=provider is not None)

    def _per_connection_init() -> Callable[[asyncpg.Connection], CoroutineType[Any, Any, None]]:
        return pool_connection_init(
            label=_POOL_LABEL,
            keepalive=settings.pg_tcp_keepalive,
            pooler=role_reaches_pooler(settings, direct_role=True),
            probe_timeout=settings.pg_connect_timeout,
        )

    if provider is None:

        async def _static_pool() -> asyncpg.Pool:
            return await asyncpg.create_pool(
                endpoint.dsn,
                command_timeout=_HEALTH_POOL_COMMAND_TIMEOUT_SECS,
                statement_cache_size=stmt_kwargs["statement_cache_size"],
                max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                init=_per_connection_init(),
                connection_class=guarded_connection_class(),
                **pool_lifecycle_kwargs(settings),
                **pool_size_kwargs(1, max_size, min_size=min_size),
                **direct_tls_kwargs(endpoint.direct_tls, dsn=endpoint.dsn),
            )

        return _static_pool

    return make_pg_pool_factory(
        endpoint.dsn,
        provider,
        init_size=1,
        max_size=max_size,
        pool_min_size=min_size,
        command_timeout=_HEALTH_POOL_COMMAND_TIMEOUT_SECS,
        statement_cache_size=stmt_kwargs["statement_cache_size"],
        max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
        max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
        # Per build, not once: the hook owns the first-generation reconnect
        # counter, which a rotation must not carry into the replacement pool.
        init_factory=_per_connection_init,
        connection_class=guarded_connection_class(),
        direct_tls=endpoint.direct_tls,
        lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
        reload_schedule=schedule,
    )


async def _probe_health_pool(pool: asyncpg.Pool, *, settings: TaskQSettings) -> None:
    """Enforce the fleet's Postgres floor on a health pool before it serves.

    An explicit health DSN can point at a different server than the workers,
    so the supervisor probes the endpoint it is about to serve from - on
    startup and again on every rotation, because a reload can land on a
    failover target or a cluster rolled back below the floor. ``prefer_sql``
    follows the operator's pooler declaration: a pool that terminates at a
    pooler cannot trust the startup packet's version.

    Bounded by the pool's own per-statement budget, and a timeout is re-raised
    naming that budget: ``str(TimeoutError)`` is empty, and the caller's
    failure log only carries the message.
    """
    try:
        async with asyncio.timeout(_HEALTH_POOL_COMMAND_TIMEOUT_SECS):
            async with _bounded_checkout(pool, "pg-capabilities") as conn:
                require_supported_pg(
                    await probe_pg_capabilities(
                        conn,
                        prefer_sql=role_reaches_pooler(settings, direct_role=True),
                    ),
                    context="on the workgroup's health-check pool",
                )
    except TimeoutError as exc:
        raise TimeoutError(
            f"the health pool's capability probe did not finish inside "
            f"{_HEALTH_POOL_COMMAND_TIMEOUT_SECS:g}s; the server did not answer"
        ) from exc


async def _discard_pool(pool: asyncpg.Pool, *, family: CloseEventFamily = "teardown") -> None:
    """Close a pool that was never published, or has just been displaced.

    *family* selects the log-event family: the default ``teardown`` marks a
    refused replacement that never served traffic, while ``drain`` marks a
    displaced live pool - a credential-rotation drain, which an operator
    must be able to tell apart from final shutdown in log alerts (a wedged
    drain pages as ``pool-drain-timeout-terminating``, not as teardown).

    Held against cancellation: a rotation cancelled mid-drain would otherwise
    leave a pool that no reference can reach and nothing will ever close. The
    close itself is bounded, so holding cannot park the rotation past that
    bound. The caller is the one exception: :meth:`SupervisorHealthPool.aclose`
    is already running on a held task.
    """
    await shield_until_complete(
        close_pool_bounded(pool, _POOL_LABEL, CLOSE_TIMEOUT_SECS, family=family)
    )


class SupervisorHealthPool:
    """The live health-check pool and the rotation that keeps it authenticated.

    *pool* is the single reference the serving path and the teardown read: the
    health loop resolves it per check, and the teardown closes whatever is
    live at that moment rather than the pool the supervisor started with.

    Only :func:`open_supervisor_health_pool` constructs one, because a
    partially built pool is never useful: it opens the first pool, probes it,
    and arms the rotation, and releases everything it acquired if any step
    fails.
    """

    def __init__(
        self,
        *,
        schema: str,
        factory_builder: Callable[[], PoolFactory],
        probe: Callable[[asyncpg.Pool], Awaitable[None]],
        schedule: ReloadSchedule,
        provider: PgCredentialProvider | None,
        connect_timeout: float,
    ) -> None:
        self.schema = schema
        """The schema the health query reads (``health_pg_schema`` or the setting)."""
        self._factory_builder = factory_builder
        self._factory: PoolFactory | None = None
        self._probe = probe
        self._schedule = schedule
        self._provider = provider
        self._connect_timeout = connect_timeout
        self._pool: asyncpg.Pool | None = None
        self._reload_trigger = asyncio.Event()
        self._reload_task: asyncio.Task[None] | None = None

    @property
    def pool(self) -> asyncpg.Pool | None:
        """The pool currently serving health checks, or ``None`` once released."""
        return self._pool

    @property
    def provider_backed(self) -> bool:
        """Whether this pool authenticates through a credential provider."""
        return self._provider is not None

    def request_reload(self) -> None:
        """Ask the rotation to rebuild the pool now (SIGHUP's half of the signal).

        Safe to call from a loop signal handler: it only sets an event. A
        static-DSN pool has no rotation, so a request is a no-op there.
        """
        self._reload_trigger.set()

    async def _build_pool(self) -> asyncpg.Pool:
        """Open and probe one replacement pool, refusing to leak a failed one.

        The factory is built lazily on the first attempt so an endpoint the
        pool configuration refuses (a direct-TLS/sslmode conflict, a pinned
        pool floor) fails inside this acquisition path - which releases the
        provider - instead of somewhere only the success path covers. It is
        reused thereafter, keeping one active schedule source across rotations;
        its per-build init and lifecycle hooks still run on every attempt.
        The open is bounded by
        ``TASKQ_PG_CONNECT_TIMEOUT``: the credential fetch runs inside the
        factory, before asyncpg parses the DSN, so it is the only bound
        covering a hung token endpoint. A pool that opens but fails the floor
        probe is closed before the failure propagates, so a refused
        replacement never outlives the attempt.
        """
        factory = self._factory
        if factory is None:
            factory = self._factory_builder()
            self._factory = factory
        pool = await open_within_connect_budget(factory(), budget=self._connect_timeout)
        try:
            await self._probe(pool)
        except BaseException:
            await _discard_pool(pool)
            raise
        return pool

    async def _rebuild(self) -> None:
        """Publish a fresh pool, then drain the one it displaces.

        The replacement is fully open and probed before the swap, so a failed
        rotation leaves the live pool serving and the next trigger retries -
        the failure is reported by the reload loop, not by a gap in health
        checks.
        """
        replacement = await self._build_pool()
        displaced, self._pool = self._pool, replacement
        if displaced is not None:
            # The displaced pool served traffic; its close is a rotation
            # drain, not final teardown, and must log as one.
            await _discard_pool(displaced, family="drain")

    def _start_rotation(self) -> None:
        """Arm the schedule and trigger-driven rebuild of this pool.

        Provider-backed pools only: a static-DSN pool holds no credential that
        can expire, so rebuilding it on the interval would churn connections
        (and briefly double the pool) for no authentication gain.
        """
        if not self.provider_backed:
            return
        self._reload_task = asyncio.create_task(
            run_reload_schedule(
                self._schedule,
                self._rebuild,
                trigger=self._reload_trigger,
                role=_RELOAD_ROLE,
            ),
            name="workgroup.health_pool_rotation",
        )

    async def aclose(self) -> None:
        """Release the rotation, then the live pool, then the provider.

        That LIFO order is the point: the rotation would otherwise rebuild a
        pool that teardown has already closed, and the provider's own session
        must outlive the connections that authenticated with its credentials.
        Idempotent, and every close is bounded, so a dead server cannot wedge
        a supervisor's exit.

        The release runs on its own task, held against the caller's
        cancellation and re-raised by :func:`~taskq._shield.shield_until_complete`
        afterwards: a supervisor cancelled mid-shutdown must still release its
        pool and provider, and the reload task's own cancellation has to be
        reaped by a caller that is not itself being cancelled.
        """
        await shield_until_complete(self._release())

    async def _release(self) -> None:
        """The body of :meth:`aclose`; runs on a task cancellation cannot reach."""
        task, self._reload_task = self._reload_task, None
        task_failure: BaseException | None = None
        if task is not None:
            task.cancel()
            try:
                await reap_cancelled_child(task)
            except BaseException as exc:
                # Reaping the rotation's failure must not skip the remaining
                # LIFO releases; propagate it after the pool and provider close.
                task_failure = exc
        pool, self._pool = self._pool, None
        if pool is not None:
            await close_pool_bounded(pool, _POOL_LABEL, CLOSE_TIMEOUT_SECS)
        provider, self._provider = self._provider, None
        if provider is not None:
            await close_provider_bounded(provider, _POOL_LABEL, CLOSE_TIMEOUT_SECS)
        if task_failure is not None:
            raise task_failure


async def open_supervisor_health_pool(
    *,
    health_pg_dsn: str | None,
    health_pg_schema: str | None,
    health_pg_direct_tls: bool | None,
    health_pg_credential_provider: str | None,
    max_size: int,
) -> SupervisorHealthPool:
    """Open the supervisor's health-check pool with its credential rotation armed.

    *max_size* is the pool's connection ceiling, which the caller derives from
    the number of health-checked children (one connection serving a check at a
    time, plus one warm).

    :raises taskq.auth.CredentialProviderResolutionError: when the selected
        provider ref cannot be used safely. Fatal at startup by design: a
        health check that quietly authenticated with a static password would
        look healthy until the first rotation.
    """
    endpoint = _resolve_endpoint(
        dsn=health_pg_dsn,
        schema=health_pg_schema,
        direct_tls=health_pg_direct_tls,
        provider_ref=health_pg_credential_provider,
    )
    provider = (
        resolve_pg_credential_provider(endpoint.provider_ref)
        if endpoint.provider_ref is not None
        else None
    )
    schedule = ReloadSchedule(configured=endpoint.settings.reload_interval)
    health_pool = SupervisorHealthPool(
        schema=endpoint.schema,
        factory_builder=lambda: _pool_factory(
            endpoint, provider=provider, max_size=max_size, schedule=schedule
        ),
        probe=functools.partial(_probe_health_pool, settings=endpoint.settings),
        schedule=schedule,
        provider=provider,
        connect_timeout=endpoint.settings.pg_connect_timeout,
    )
    try:
        health_pool._pool = await health_pool._build_pool()
        health_pool._start_rotation()
    except BaseException:
        await health_pool.aclose()
        raise
    return health_pool
