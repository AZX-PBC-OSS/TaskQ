"""Worker bootstrap: _main coroutine and process entry point.

The ``_main`` coroutine wires the full TaskGroup of long-lived siblings
(signal handlers, cron registration, pool setup, producer/consumer tasks).
``worker_main`` is the process entry point that runs ``_main`` under an
``asyncio.Runner``.

``_maybe_open_slot_pool`` opens the worker's per-slot transaction pool
when a LOOP-scope connection is registered and ``max_concurrency > 1``,
and announces the mode; ``_emit_sub_enqueue_startup_warnings`` checks
LOOP-scope connection resolution and warns about the PgBouncer
transaction-mode connection footgun.
``_emit_unconsumed_queue_startup_warnings`` warns, once, aggregated ,
when served actors declare queues outside the worker's consumed set,
or distinctly when the worker consumes no queues at all.
"""

import asyncio
import contextlib
import logging
import math
import signal
import threading
import time
from collections.abc import Awaitable, Callable, Collection, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, cast

import asyncpg
import structlog

from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    RATE_LIMIT_CLEANUP_TIMEOUT_SECS,
    close_pool_bounded,
    close_provider_bounded,
    isolated_pool_close_timeout,
    worst_case_teardown_tail,
)
from taskq._di import ProviderRegistry
from taskq._di.scopes import LoopScope, open_scope_chain
from taskq._dsn import dsn_host as _dsn_host
from taskq._fire_policy import (
    ActorFirePolicy,
    ActorFirePolicyLike,
    project_actor_fire_policy,
    snapshot_actor_fire_policies,
)
from taskq._forkguard import guarded_connection_class, install_fork_guard
from taskq._reaper import reap_cancelled_child
from taskq._shield import shield_until_complete
from taskq.actor import ActorRef
from taskq.actor_config import ActorConfig, actor_config_from_ref
from taskq.actor_config_ops import ActorConfigRow, list_actor_configs
from taskq.auth import (
    PgCredentialProvider,
    ReloadSchedule,
    credential_provider_of,
    dedup_providers_by_identity,
    make_pg_pool_factory,
    override_reload_schedule,
    reload_schedule_of,
    rollback_unpublished_lease,
)
from taskq.backend._protocol import Backend, JobRow, ScheduleCreateArgs, ScheduleRecord
from taskq.backend.clock import Clock
from taskq.backend.postgres import PostgresBackend
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.connections import (
    PoolFactory,
    WorkerConnections,
    clamp_pool_min_size,
    connection_init_hook,
    direct_tls_kwargs,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    role_reaches_pooler,
    statement_cache_kwargs,
)
from taskq.constants import (
    QUEUE_CONCURRENCY_PREFIX,
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    TERMINAL_WRITE_BUDGET_SECS,  # Why: the release write's own budget: one of the two numbers the release-park lease warning's remedy arithmetic names.
    require_schema,
)
from taskq.context import CancelOrigin
from taskq.cron import (
    CronScheduleSpec,
    compute_next_fire_after,
)
from taskq.exceptions import (
    ActorQueueAssignmentDriftError,
    ActorQueueCoverageError,
    MissingProvider,
    RateLimitSynchronizationError,
    UnknownQueueError,
    WorkerBootError,
)
from taskq.obs import (
    clear_slot_pool_occupancy_source,
    events_level_filter,
    get_events_level,
    get_meter,
    set_events_level,
    set_exception_message_max_chars,
    set_exception_redaction_enabled,
    set_otel_enabled,
    set_slot_pool_occupancy_source,
    set_worker_capacity_source,
    set_worker_queue_capacity_source,
    setup_logging,
)
from taskq.progress._flush import progress_flush_loop
from taskq.queue_capacity import QueueCapacityPolicy
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.settings import WorkerSettings
from taskq.worker._cron_recovery import revert_stale_auto_disable
from taskq.worker._di_guards import (
    redis_extra_installed as _redis_extra_installed,
)
from taskq.worker._di_guards import (
    register_worker_loop_providers,
    register_worker_process_providers,
    validate_pre_deps_di_guards,
    validate_worker_di_graph,
)
from taskq.worker._di_guards import (
    resolve_rate_limit_registry as _resolve_rl_registry,
)
from taskq.worker._isolate import (
    IsolatedProcessPool,
    verify_isolated_actors_resolvable,
)
from taskq.worker._watchdog import (
    LoopLagWatchdog,
    ShutdownWatchdog,
    await_tracked_actor_reap,
    build_actor_code_names,
    loop_watchdog_loop,
)
from taskq.worker.cancel import ActiveJobRegistry, make_cancel_controller
from taskq.worker.deps import (
    WorkerDeps,
    _probe_pool_capabilities,  # pyright: ignore[reportPrivateUsage]  # Why: the slot pool is a worker role pool and must share the role probes' checkout/query bound, not grow a second timeout policy.
    connection_credential_providers,
    open_worker_deps,
    pg_pool_role_factories,
)
from taskq.worker.health import HealthServer, HealthTcpBindError, HealthUnixBindCollisionError
from taskq.worker.heartbeat import heartbeat_loop
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.notify import notify_listener_loop
from taskq.worker.queue_caps import (
    queue_config_refresh_loop,
    refresh_subscribed_queue_caps,
)
from taskq.worker.queue_ops import list_queues
from taskq.worker.shutdown import ShutdownPhase, install_signal_handlers
from taskq.worker.startup import read_stored_queue_assignments, sync_actor_config

__all__ = [
    "_emit_sub_enqueue_startup_warnings",
    "_emit_unconsumed_queue_startup_warnings",
    "_main",
    "_maybe_open_slot_pool",
    "_slot_pool_factory",
    "run_worker_to_exit",
    "worker_main",
    "worker_main_async",
]

_startup_log: structlog.stdlib.BoundLogger = structlog.get_logger("taskq.worker.run.startup")

_sibling_crashes = get_meter().create_counter(
    "taskq.worker.sibling_crashes_total",
    unit="1",
    description="Sibling task exits by exception, labelled by loop.",
)


def _emit_progress_fanout_unconfigured_warning(redis_client: object | None) -> None:
    """Warn once when this worker's progress publishes cannot fan out.

    The per-call publish in ``context.py`` keys on the resolved Redis
    client: when it is ``None`` the publish block is skipped silently
    (the documented contract), so live consumers fall back to 500 ms
    Postgres polling. Durable progress state still rides the Postgres
    flush, so this is a latency degradation, not data loss; the warning
    exists because every downstream consumer degrades loudly (SSE 503
    ``redis_not_configured``, client poll fallback) while the worker
    side, the one place that knows the fanout is off, said nothing.

    The predicate is *redis_client*, ``WorkerDeps.redis_client`` at the
    call site: the exact object the publish block tests. It is
    deliberately not ``has_redis_configured``, the rate-limit gate's
    predicate: a user-registered ``redis.asyncio.Redis`` DI provider
    serves rate limiters while never reaching ``WorkerDeps.redis_client``,
    so the gate's predicate would suppress this warning for a deployment
    whose progress fanout is actually off (a false negative). ``deps`` is
    fully resolved before the call site runs, so the check is exact at
    the moment it fires.

    Placement: after the DI and rate-limit validation gate, so a boot about
    to crash on Redis-backed limits does not also warn about progress fanout.
    Every crash before that line (settings validation, import failures, the
    schema-currency refusal, a failed deps open) leaves no worker
    serving jobs at all, so there is no live fanout to warn about; the
    call sits before the TaskGroup starts any actor, so no publish can
    precede the check.
    """
    if redis_client is not None:
        return
    _startup_log.warning(
        "progress-fanout-unconfigured",
        remedy=(
            "Set TASKQ_REDIS_URL or pass a Redis client via "
            "WorkerConnections (redis_client or redis_client_factory); "
            "without one, progress events reach consumers only through "
            "the durable Postgres flush, so live streams fall back to "
            "500 ms polling"
        ),
    )


def _warn_unregistered_workflow_reservations(
    log: structlog.stdlib.BoundLogger,
    unknown_names: list[str],
    rl_registry: RateLimitRegistry,
) -> None:
    """the STR-NAME RESERVATIONS' BOOT WARNING (the
    ``workflow-rate-limit-name-unregistered`` twin's own shape): a
    workflow-declared plain-``str`` reservation name that no registry
    entry backs (a vanilla actor's registration included) is the
    WARNING's subject — probably a typo, may be declared on another app
    the fleet serves; never a refusal. The row still stamps the name:
    the claim-time fail-closed park (the flow gate's unknown-reservation
    arm) remains the enforcer for the fleet the warning cannot reach."""
    unbacked = [n for n in unknown_names if not rl_registry.has_reservation(n)]
    if unbacked:
        log.warning(
            "workflow-reservation-name-unregistered",
            names=unbacked,
            remedy="register the reservation on the worker's rate-limit "
            "registry or fix the declared name; until then the rows "
            "naming it park fail-closed at claim",
        )


def _emit_sub_enqueue_startup_warnings(
    loop_scope: LoopScope,
    settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    log: structlog.stdlib.BoundLogger,
) -> None:
    """Emit startup signals for sub-enqueue connection resolution.

    Two checks:

    1. No LOOP-scope ``asyncpg.Connection`` provider registered → warn
       that ``ctx.jobs.enqueue`` will use autonomous commit, unless
       ``TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES`` opts into that mode, in
       which case one INFO confirmation replaces the warning.
       Mutually exclusive with 2 (early return).
    2. LOOP-scope conn registered but DSNs differ → warn about the
       PgBouncer transaction-mode connection footgun. Can fire alongside the
       per-slot mode announcement from :func:`_maybe_open_slot_pool`.
    """
    resolved = loop_scope.resolved_cache()
    has_loop_conn = resolved.get(asyncpg.Connection) is not None

    if not has_loop_conn:
        actors = sorted(ref.name for ref in actor_registry.values())
        if settings.allow_autonomous_sub_enqueues:
            log.info(
                "sub_enqueue_autonomous_enabled",
                actors=actors,
                setting="TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES",
                note=(
                    "no LOOP-scope asyncpg.Connection provider is "
                    "registered; autonomous commit via worker_pool is "
                    "explicitly enabled, so sub_enqueue_autonomous_fallback "
                    "warnings are suppressed. Sub-job commits remain "
                    "independent of the parent transaction."
                ),
            )
            return
        log.warning(
            "sub_enqueue_autonomous_fallback",
            actors=actors,
            note=(
                "no LOOP-scope asyncpg.Connection provider is "
                "registered; ctx.jobs.enqueue will use autonomous "
                "commit via worker_pool. Register an asyncpg.Connection "
                "at Scope.LOOP to activate transactional consume, "
                "registering an asyncpg.Pool instead does NOT activate "
                "it: the transactional path keys on a Connection, so a "
                "Pool-only registration silently keeps this autonomous "
                "fallback in force (transactional consume disabled "
                "without a failure anywhere). Set "
                "TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES=true when autonomous "
                "sub-enqueues are intentional to suppress these warnings."
            ),
        )
        return

    pooled = settings.resolved_pg_dsn_pooled
    direct = settings.resolved_pg_dsn_direct
    if pooled != direct:
        log.warning(
            "loop_scope_conn_dsn_mismatch",
            pooled_host=_dsn_host(pooled),
            direct_host=_dsn_host(direct),
            note=(
                "a LOOP-scope asyncpg.Connection provider is "
                "registered, but pg_dsn_pooled and pg_dsn_direct "
                "differ. If worker_pool routes through PgBouncer "
                "in transaction mode, transaction boundaries will "
                "break silently. Set pg_dsn_pooled = pg_dsn_direct "
                "for workers that use LOOP-scope connections, or "
                "ensure both DSNs target the same direct PG "
                "endpoint."
            ),
        )


def _caller_supplied_pg_pools(conns: WorkerConnections | None) -> bool:
    """Whether any PG pool role is caller-supplied via WorkerConnections.

    One of the two reasons the per-slot pool can end up with no credential
    provider (see :func:`_resolve_slot_pool_credentials`): a caller-owned pool
    or a factory built some other way declares no provider, so a fleet whose
    credential story lives entirely in its own pool objects has nothing here to
    adopt. Scoped to the pool roles rather than ``has_any()``: a
    ``WorkerConnections`` that overrides only Redis leaves the PG role pools on
    the DSN, where the slot pool's own DSN fallback is what the operator
    configured and not a surprise worth a warning.
    """
    if conns is None:
        return False
    return (
        conns.dispatcher_pool is not None
        or conns.dispatcher_pool_factory is not None
        or conns.heartbeat_pool is not None
        or conns.heartbeat_pool_factory is not None
        or conns.worker_pool is not None
        or conns.worker_pool_factory is not None
    )


def _pg_credential_providers(conns: WorkerConnections | None) -> list[PgCredentialProvider]:
    """The distinct Postgres credential providers *conns*' pool roles declare, by identity.

    Read off the three PG pool-role factories (``dispatcher``, ``heartbeat``,
    ``worker``) only, so a credential override scoped strictly to
    ``notify_conn_factory`` or ``leader_conn_factory`` never silently changes
    the database identity of the per-slot transaction pool. A Redis-only
    ``WorkerConnections`` declares none even when its provider implements both
    protocols, and a factory built some other way declares nothing at all
    (:func:`taskq.auth.credential_provider_of` answers ``None``). Identity, not
    equality, is what makes providers distinct here: one instance serving
    several roles is one provider, while two equal instances own two separate
    credential sessions.
    """
    if conns is None:
        return []
    unique = dedup_providers_by_identity(
        provider
        for factory in pg_pool_role_factories(conns)
        for provider in (credential_provider_of(factory),)
        if provider is not None
    )
    return [provider for provider in unique if isinstance(provider, PgCredentialProvider)]


def _unanimous_pg_reload_schedule(conns: WorkerConnections | None) -> ReloadSchedule | None:
    """The one :class:`ReloadSchedule` identity declared across *conns*' PG pool roles.

    Reads the three PG pool-role factories (``dispatcher``, ``heartbeat``,
    ``worker``) only; factories without a declaration do not participate.
    Returns ``None`` when no pool-role factory declares a schedule or the
    declarations disagree. The worker rebuilds every factory it owns on one
    cadence (see :func:`_worker_reload_schedule`), and a slot-pool factory
    declaring its own schedule would prevent direct adoption of the caller's
    declaration. Under a uniform :func:`taskq.auth.build_worker_connections`
    build all five Postgres roles share one schedule, so reading the pool-role
    identity lets all six Postgres factories stay on one schedule.
    """
    if conns is None:
        return None
    declared: dict[int, ReloadSchedule] = {}
    for factory in pg_pool_role_factories(conns):
        schedule = reload_schedule_of(factory)
        if schedule is not None:
            declared.setdefault(id(schedule), schedule)
    schedules = tuple(declared.values())
    return schedules[0] if len(schedules) == 1 else None


@dataclass(frozen=True, slots=True)
class _SlotPoolCredentials:
    """The credential story the per-slot transaction pool runs on."""

    provider: PgCredentialProvider | None
    """The provider slot connections authenticate with, or ``None`` for the
    direct DSN."""
    reload_schedule: ReloadSchedule | None
    """The cadence the pool's factory records leases on, ``None`` to let
    :func:`_slot_pool_factory` declare its own legacy schedule."""
    providers_disagree: bool
    """No explicit provider was given and the PG pool-role factories declare
    more than one, so none could be adopted."""


def _resolve_slot_pool_credentials(
    conns: WorkerConnections | None,
    pg_credential_provider: PgCredentialProvider | None,
) -> _SlotPoolCredentials:
    """Resolve the provider and cadence the per-slot transaction pool runs on.

    An explicit *pg_credential_provider* always wins: the caller named the
    credential slot connections must use, whatever ``connections`` declares.
    Otherwise a single provider declared across ``connections``' three PG
    pool-role factories (``dispatcher``, ``heartbeat``, ``worker``) is
    adopted, so an embedder passing a
    :func:`taskq.auth.build_worker_connections` result never has to restate the
    provider the role pools already authenticate with, while a credential
    override scoped strictly to ``notify_conn_factory`` or
    ``leader_conn_factory`` leaves the slot pool on the direct DSN. Disagreeing
    pool-role declarations are not a guess to make: the pool falls back to the
    direct DSN, and the disagreement is reported once the per-slot path
    activates.

    ``connections``' :class:`ReloadSchedule` is adopted only alongside the
    provider those pool factories authenticate with - the adopted one, or an
    explicitly passed identical instance. The worker rebuilds all its
    factories on one cadence (:func:`_worker_reload_schedule`), so sharing the
    identity lets it adopt that declaration directly; in particular, a matching
    worker-level interval does not become an override that discards its
    ``cap_by_lease`` ceiling. A different explicit provider keeps the slot pool
    on its own default cadence, because then the slot pool is not serving the
    resources that schedule was declared for.
    """
    declared = _pg_credential_providers(conns)
    unanimous = declared[0] if len(declared) == 1 else None
    provider = pg_credential_provider if pg_credential_provider is not None else unanimous
    return _SlotPoolCredentials(
        provider=provider,
        reload_schedule=(
            _unanimous_pg_reload_schedule(conns)
            if provider is not None and provider is unanimous
            else None
        ),
        providers_disagree=pg_credential_provider is None and len(declared) > 1,
    )


# Actor SQL is not a closed TaskQ statement family. Keep its per-slot cache
# small: 32 x the 128 KiB cacheable cap bounds large-text retention to 4 MiB
# per connection instead of 64 MiB at the read pools' 512-entry tuning.
_SLOT_STATEMENT_CACHE_SIZE = 32


def _slot_pool_factory(
    settings: WorkerSettings,
    pg_credential_provider: PgCredentialProvider | None,
    session_settings: Mapping[str, str] | None = None,
    init: Callable[[asyncpg.Connection], Awaitable[None]] | None = None,
    *,
    reload_schedule: ReloadSchedule | None = None,
) -> PoolFactory:
    """Build the factory for the worker's per-slot transaction pool.

    Always TaskQ-built on the direct DSN, a pool routed through
    transaction-mode pooling would break every transaction boundary,
    which is what the ``loop_scope_conn_dsn_mismatch`` warning guards.
    Sized ``max_concurrency + 1`` with ``init_size == max_size`` and the
    resolved maintained floor so the pool is fully warmed at creation - one
    connection per consumer slot plus one reserved for the readiness
    probe - and connection establishment (plus, on a managed-identity
    deployment, a credential fetch) never lands inside the dispatch hot
    path, while an idle slot connection still recycles through
    ``max_inactive_connection_lifetime``. The sizing is captured at build
    time: ``max_concurrency`` is a boot-only setting (no reload path
    re-reads settings), so a rebuilt pool keeps its boot-time size across
    credential rotations.

    Provider-backed when *pg_credential_provider* is given, the
    documented managed-identity path, so every physical connection
    authenticates with a freshly fetched token and a SIGHUP rebuild
    rotates a username-bearing pair. DSN-built otherwise, like the role
    pools when the caller supplies none.

    *session_settings* are startup GUCs applied to every connection the
    pool opens, the registered connection's session state, carried
    across by :func:`_maybe_open_slot_pool`. They belong at build time
    rather than as a post-build mutation for two reasons that both
    matter in production: the pool's warm connections are opened during
    the build, so settings applied afterwards would only take effect on
    connections re-established lazily inside ``acquire()``, putting
    connection establishment, and a managed-identity credential fetch,
    back into the dispatch path the warm sizing exists to keep clear;
    and the factory is what a SIGHUP credential rebuild re-invokes, so a
    mutation applied to one pool instance is silently lost on the next
    rotation.

    *init* is the per-connection hook the LOOP-scope connection's
    registration declared (see
    :func:`taskq.connections.with_connection_init`), forwarded verbatim
    to ``asyncpg.create_pool`` / :func:`~taskq.auth.make_pg_pool_factory`
    so it runs once per physical slot connection, the channel type
    codecs reach slot connections through. It is build-time state for
    the same two reasons as *session_settings*, with one more of its
    own: a codec applied after the build reaches only lazily opened
    connections, so warm and cold connections would decode the same
    type DIFFERENTLY within one pool.

    *reload_schedule* is the cadence a provider-backed slot pool records
    its leases on: ``connections``' own :class:`ReloadSchedule` when the
    caller's factories declared one unanimously (resolved by
    :func:`_resolve_slot_pool_credentials`), so the sixth Postgres factory
    joins the same identity the other five do and the worker's reload
    composition keeps any ``cap_by_lease`` ceiling. For a provider-backed
    pool, ``None`` falls back to the legacy
    ``ReloadSchedule(configured=settings.reload_interval)``; a DSN-built pool
    declares no schedule because it has no credentials to rotate.
    """
    direct = str(settings.resolved_pg_dsn_direct)
    size = settings.max_concurrency + 1
    # TASKQ_SLOT_COMMAND_TIMEOUT, not dispatcher_command_timeout: that bound
    # is the pool CHECKOUT, applied where a slot is acquired, and every
    # actor's statement runs on the connection afterwards. Unset means no
    # per-statement bound (job execution is bounded by start_to_close and
    # the lease), which is what an actor already gets at
    # max_concurrency=1, where no slot pool exists.
    command_timeout = settings.slot_command_timeout
    # Both branches pass the same statement-cache values, resolved from
    # settings so TASKQ_STATEMENT_CACHE_SIZE / TASKQ_MAX_CACHED_STATEMENT_LIFETIME
    # / TASKQ_MAX_CACHEABLE_STATEMENT_SIZE apply. Forwarded as explicit
    # kwargs (not splatted) so pyright can trace types through create_pool /
    # make_pg_pool_factory.
    stmt_kwargs = statement_cache_kwargs(settings, direct_role=True)
    stmt_kwargs["statement_cache_size"] = min(
        stmt_kwargs["statement_cache_size"], _SLOT_STATEMENT_CACHE_SIZE
    )
    # The slot pool is dialed from the direct DSN (a per-actor transaction
    # cannot survive a transaction-mode pooler), so its floor follows the
    # static-DSN answer; a provider-backed slot pool re-authenticates on
    # every replacement, so 'auto' keeps its floor at 0.
    slot_floor = resolve_pool_min_size(
        settings.pool_min_size, provider_backed=pg_credential_provider is not None
    )
    # The slot pool's ceiling is max_concurrency + 1, not a setting, so a fleet
    # floor that is valid for the role pools can still exceed it.
    slot_floor = clamp_pool_min_size(slot_floor, size, pool_name="slot")
    # Keepalive is the worker's socket policy, applied on every physical slot
    # connection; the registered connection's own hook (codecs, session
    # state) runs after it.
    slot_init = pool_connection_init(
        label="slot",
        keepalive=settings.pg_tcp_keepalive,
        first_generation_connections=size,
        pooler=role_reaches_pooler(settings, direct_role=True),
        probe_timeout=settings.pg_connect_timeout,
        inner=init,
    )
    # Absent rather than empty when there is nothing to carry: the driver
    # treats no mapping and an empty one alike, and a worker with nothing
    # to inherit builds exactly the pool it always built.
    inherited = dict(session_settings) if session_settings else None
    # asyncpg applies one lifecycle to every holder in a pool, so each build
    # draws its own jitter (see pool_lifecycle_kwargs); the factory callables
    # below therefore resolve it per invocation, not once here.
    if pg_credential_provider is not None:
        # The slot pool is rebuilt by the same reload coordinator as the
        # role pools, on the same cadence: the operator's interval, else
        # the lease it is granted (the coordinator composes every factory's
        # schedule, see _worker_reload_schedule). A schedule the caller's
        # factories declared is adopted as-is, so the coordinator can adopt
        # that one declaration directly instead of composing a second identity.
        schedule = (
            reload_schedule
            if reload_schedule is not None
            else ReloadSchedule(configured=settings.reload_interval)
        )
        if inherited is None and init is None:
            return make_pg_pool_factory(
                direct,
                pg_credential_provider,
                init_size=size,
                max_size=size,
                pool_min_size=slot_floor,
                command_timeout=command_timeout,
                statement_cache_size=stmt_kwargs["statement_cache_size"],
                max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
                init=slot_init,
                direct_tls=settings.pg_direct_tls,
                reload_schedule=schedule,
            )
        # Explicit kwargs, never splatted (pyright traces the types
        # through); make_pg_pool_factory treats a None hook as absent, so
        # inheriting only one of the pair needs no third call site.
        return make_pg_pool_factory(
            direct,
            pg_credential_provider,
            init_size=size,
            max_size=size,
            pool_min_size=slot_floor,
            command_timeout=command_timeout,
            statement_cache_size=stmt_kwargs["statement_cache_size"],
            max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
            max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
            lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
            server_settings=inherited,
            init=slot_init,
            direct_tls=settings.pg_direct_tls,
            reload_schedule=schedule,
        )

    async def _dsn_slot_pool_factory() -> asyncpg.Pool:
        pool = await asyncpg.create_pool(
            dsn=direct,
            command_timeout=command_timeout,
            statement_cache_size=stmt_kwargs["statement_cache_size"],
            max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
            max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
            server_settings=inherited,
            init=slot_init,
            connection_class=guarded_connection_class(),
            # Per build, not captured once: the idle-lifetime jitter is
            # meant to spread reconnect ticks across a fleet and across this
            # pool's own rebuilds.
            **pool_lifecycle_kwargs(settings),
            **pool_size_kwargs(size, size, min_size=slot_floor),
            **direct_tls_kwargs(settings.pg_direct_tls, dsn=direct),
        )
        assert pool is not None
        return pool

    return _dsn_slot_pool_factory


# The session state a slot connection must match, paired with the query
# that reads its live value. ``search_path`` decides which schema an
# actor's unqualified table references resolve against; ``role`` decides
# which rls policies apply to every one of its statements. Both are
# readable back from the server and both are settable as startup GUCs, so
# both round-trip onto a pool the worker builds. Values are read from the
# live session rather than the driver's connect-time parameters because
# an application configures these as often by a post-connect ``set``, on
# an ``init`` hook, or right after ``connect()``, as by a connect
# keyword, and a connect-time read sees nothing at all in that case.
_INHERITED_SESSION_STATE: tuple[tuple[str, str], ...] = (
    ("search_path", "SHOW search_path"),
    ("role", "SELECT current_setting('role')"),
)


async def _registered_session_state(
    registered: object,
    settings: WorkerSettings,
    log: structlog.stdlib.BoundLogger,
) -> dict[str, str]:
    """Read the live session state a slot connection has to reproduce.

    At ``max_concurrency == 1`` the actor receives the LOOP-registered
    connection itself, so its ``SET ROLE``, ``search_path`` and any other
    session state apply by construction. Above that the actor runs on a
    slot connection instead, and a slot pool built from the bare direct
    DSN resolves unqualified names against a different ``search_path``
    and runs under a different role, the actor reads and writes the
    wrong schema, under the wrong RLS policy, with nothing raising.
    Carrying this across makes raising the concurrency knob a throughput
    change and nothing else.

    Every read is bounded and every failure is loud. A silent no-op here
    would be precisely the failure mode this exists to eliminate: the
    slot connections would differ from the registered one with no signal
    anywhere, which is indistinguishable from the bug. A state that
    cannot be determined is therefore warned about and left uninherited,
    never skipped quietly.
    """
    # Why the callable guard: a loop-scope registration is only nominally
    # an asyncpg.Connection, the boot path's own harnesses register
    # duck-typed stands-in, and one that cannot answer a query must
    # degrade to the server defaults rather than break boot.
    fetchval = cast(object, getattr(registered, "fetchval", None))
    if not callable(fetchval):
        log.warning(
            "slot-pool-registered-session-unreadable",
            note=(
                "the registered connection cannot be queried for its session "
                "state, so the per-slot pool opens its connections with the "
                "server's defaults. An actor's unqualified table references "
                "and its role may resolve differently above max_concurrency 1."
            ),
        )
        return {}
    read = cast(Callable[[str], Coroutine[Any, Any, object]], fetchval)
    state: dict[str, str] = {}
    for name, query in _INHERITED_SESSION_STATE:
        try:
            value = await asyncio.wait_for(read(query), timeout=settings.dispatcher_command_timeout)
        except Exception as exc:
            log.warning(
                "slot-pool-registered-session-unreadable",
                setting=name,
                error=repr(exc),
                note=(
                    "this session setting could not be read off the registered "
                    "connection, so the per-slot pool opens its connections "
                    "with the server's default for it. An actor's unqualified "
                    "table references or its role may resolve differently "
                    "above max_concurrency 1."
                ),
            )
            continue
        if isinstance(value, str) and value:
            state[name] = value
    return state


def _registered_connection_init_hook(
    di_registry: ProviderRegistry | None,
) -> Callable[[asyncpg.Connection], Awaitable[None]] | None:
    """The init hook the LOOP-scope connection registration declares, if any.

    Session state is read back off the live connection (see
    :func:`_registered_session_state`), but a type codec or an init hook
    cannot be: the driver seals per-connection state the moment
    ``connect()`` returns. The only registrations whose per-connection
    setup is recoverable are FACTORY registrations whose factory declares
    its hook, :func:`taskq.connections.with_connection_init`, or
    :func:`taskq.auth.make_dedicated_conn_factory` with a ``setup``. A
    value registration (an already-built connection) and a factory that
    declares nothing are equally opaque here; the caller warns on both
    rather than letting a codec diverge silently at max_concurrency > 1.
    """
    if di_registry is None or not di_registry.has_provider(asyncpg.Connection):
        return None
    entry = di_registry.get(asyncpg.Connection)
    if entry.kind != "factory":
        return None
    return connection_init_hook(entry.impl)


async def _maybe_open_slot_pool(
    loop_scope: LoopScope,
    settings: WorkerSettings,
    deps: WorkerDeps,
    *,
    factory: PoolFactory,
    pg_credential_provider: PgCredentialProvider | None,
    caller_supplied_pg_pools: bool,
    pg_provider_disagreed: bool = False,
    di_registry: ProviderRegistry | None = None,
    log: structlog.stdlib.BoundLogger,
) -> bool:
    """Open the per-slot transaction pool when the per-slot path activates.

    Activation is the sharing precondition the dispatch path would
    otherwise hit: a resolvable LOOP-scope ``asyncpg.Connection`` and
    ``max_concurrency > 1``. On that shape the worker's transactional
    consume moves to per-slot connections, one transaction per
    connection, so concurrent slots can never nest savepoints on a
    shared one, and the slot connection shadows the LOOP-registered
    connection for each actor invocation, so an actor's own writes join
    its job's transaction and no two concurrent slots' actors ever
    interleave operations on one connection. Every other
    shape (no LOOP-scope connection, or the single-slot
    ``max_concurrency == 1`` worker) keeps today's behaviour and this
    function returns ``False`` without touching *deps*.

    The open is bounded by ``reload_factory_timeout``, building a
    fully-warmed pool means opening every connection (each a credential
    fetch on a managed-identity deployment), and an unbounded wait here
    would wedge boot. A worker that cannot open the pool fails to boot,
    loudly, naming the pool and the DSN host: the alternative is a
    worker that accepts jobs it cannot transact.

    The registered connection's session state is read first and the
    supplied *factory* rebuilt around it, so every connection the pool
    warms at build time already resolves unqualified names and RLS
    policies the way the application configured them. Applying the state
    to a pool already built would leave the warm connections carrying
    the server's defaults instead. Alongside the session state, an init
    hook DECLARED on the registration's factory (see
    :func:`_registered_connection_init_hook`) is threaded into the
    rebuild, so a codec the application installs per-connection decodes
    identically on every slot connection. The rebuild carries the supplied
    factory's own :class:`~taskq.auth.ReloadSchedule` across as well
    (``reload_schedule_of``), so rebuilding for a reason that has nothing
    to do with credentials never changes the cadence the pool is later
    rebuilt on: the schedule is part of what the factory is, not of the
    state being added.

    What cannot be carried is said, not dropped: when the registration
    exposes no init hook (a raw ``register_value`` connection, or a
    factory that declares none), per-connection setup applied to the
    registered connection, ``set_type_codec`` registrations above all ,
    is absent on every slot connection with no error raised anywhere
    else. One boot-time warning names that boundary and the supported
    channel, so the divergence can never be silent.

    Also announces the mode (info), because the retired warning string
    is what runbooks searched for and the mode must stay confirmable
    from the logs, the mode signal fires exactly when the pool opened,
    never as a predicate guess.

    *pg_provider_disagreed* reports that the caller's Postgres factories
    declare more than one credential provider, so none could be adopted
    (see :func:`_resolve_slot_pool_credentials`). It only escalates the
    credential warning: a pool that fell back to the direct DSN for that
    reason is exactly as invisible to an operator as one whose callers
    supplied pools without a provider, and the warning must name why the
    credential story stops here.
    """
    resolved = loop_scope.resolved_cache()
    registered = resolved.get(asyncpg.Connection)
    if registered is None or settings.max_concurrency <= 1:
        return False

    host = _dsn_host(settings.resolved_pg_dsn_direct)
    # Why: bootstrap owns deps and its exit-stack lifecycle; _main calls this inside open_worker_deps.
    stack = deps._exit_stack  # pyright: ignore[reportPrivateUsage]
    if stack is None:
        raise RuntimeError("slot pool cannot be opened outside of open_worker_deps")

    # Read before the pool is built, never after: the warm connections are
    # opened by the build, so session state applied afterwards would reach
    # only connections re-established lazily inside acquire(). The factory
    # is rebuilt with the state rather than mutated, so the pool a SIGHUP
    # credential rotation rebuilds carries it too. Same argument, one
    # notch sharper, for the init hook: a codec applied after the build
    # would leave warm and cold connections decoding the same type
    # differently within one pool.
    session_state = await _registered_session_state(registered, settings, log)
    inherited_init = _registered_connection_init_hook(di_registry)
    if session_state or inherited_init is not None:
        factory = _slot_pool_factory(
            settings,
            pg_credential_provider,
            session_state,
            init=inherited_init,
            reload_schedule=reload_schedule_of(factory),
        )

    # The slot pool's provider, when it is not already tracked on deps (it
    # usually is: the documented worker path builds every role through the
    # same provider, which open_worker_deps closes after the role pools).
    # Pushed before the pool's teardown guard so lifo unwinds the slot
    # pool first and the credential that built it second, and never while
    # the role pools a shared provider also serves are still open, which
    # is why a tracked provider is skipped rather than closed here.
    provider = credential_provider_of(factory)
    if (
        pg_credential_provider is not None
        and provider is not None
        and not any(p is provider for p in deps._credential_providers)
    ):
        stack.push_async_callback(close_provider_bounded, provider, "slot", CLOSE_TIMEOUT_SECS)
        deps._credential_providers = (*deps._credential_providers, provider)

    if pg_credential_provider is None and (caller_supplied_pg_pools or pg_provider_disagreed):
        if pg_provider_disagreed:
            reason = "pg_provider_disagreement"
            note = (
                "the Postgres pool-role factories on WorkerConnections declare more "
                "than one credential provider, so the per-slot transaction pool "
                "has no single provider to adopt and authenticates from the "
                "direct DSN. Pass pg_credential_provider to worker_main / "
                "worker_main_async naming the provider the slot connections "
                "should use, or run the transactional actor on a "
                "max_concurrency=1 worker."
            )
        else:
            reason = "no_pg_provider_on_worker_connections"
            note = (
                "the caller-supplied WorkerConnections pools declare no "
                "credential provider, so the per-slot transaction pool "
                "authenticates from the direct DSN. A fleet whose credential "
                "story lives entirely in its own pool factories must pass "
                "pg_credential_provider to worker_main / worker_main_async, or "
                "run the transactional actor on a max_concurrency=1 worker."
            )
        # Warn before the open: a provider-only DSN commonly has no static
        # password, so the fallback itself can fail authentication. The reason
        # for that attempt must not be hidden behind its expected failure.
        log.warning(
            "slot_pool_own_credentials",
            kind="slot_pool_own_credentials",
            host=host,
            reason=reason,
            note=note,
        )

    # The capability probe or teardown registration can still fail after the
    # factory records the issued lease. Keep close-callback registration and
    # publication inside the rollback boundary so any pre-publication failure
    # both closes the pool and rolls back its lease on the shared schedule.
    with rollback_unpublished_lease(factory):
        try:
            pool = await asyncio.wait_for(factory(), timeout=settings.reload_factory_timeout)
        except Exception as exc:
            raise RuntimeError(
                f"slot pool failed to open on host {host!r} within "
                f"{settings.reload_factory_timeout}s (sized "
                f"{settings.max_concurrency + 1} for {settings.max_concurrency} consumer "
                "slots plus the readiness probe), a worker that cannot open its "
                "transaction connections must not boot. Check the direct DSN and "
                "credentials."
            ) from exc

        async def _close_slot_pool(p: asyncpg.Pool = pool) -> None:
            # Why default-arg binding and module-global reads at call time:
            # same loop-safety and monkeypatch seams as _resolve_pool's
            # teardown callback in taskq.worker.deps. The identity-checked clear
            # keeps a credential-reload replacement pool's gauge registered.
            clear_slot_pool_occupancy_source(p)
            await close_pool_bounded(p, "slot", CLOSE_TIMEOUT_SECS)

        registered_close = False
        try:
            await _probe_pool_capabilities(
                pool,
                settings,
                prefer_sql=role_reaches_pooler(settings, direct_role=True),
                context="during worker startup (slot pool)",
            )
            stack.push_async_callback(_close_slot_pool)
            registered_close = True
            deps.slot_pool = pool
            # Why record the carried hook on deps: the pool's warm connections got
            # inherited_init at connect time (the factory's init=), and dispatch must
            # never re-apply it, exactly once per physical connection. asyncpg pools
            # are __slots__-sealed, so the disposition lives on deps next to the pool.
            deps.slot_pool_connection_init = inherited_init
            deps.slot_pool_factory = factory if pg_credential_provider is not None else None
            set_slot_pool_occupancy_source(pool)
        except BaseException:
            # The pool is TaskQ-owned: if teardown registration has not
            # succeeded yet, close it inline so a refused probe or failed
            # registration never leaks connections.
            if not registered_close:
                await close_pool_bounded(pool, "slot", CLOSE_TIMEOUT_SECS)
            raise

    if session_state or inherited_init is not None:
        log.info(
            "slot_pool_inherits_registered_session",
            kind="slot_pool_inherits_registered_session",
            server_settings=sorted(session_state),
            init_hook=inherited_init is not None,
            note=(
                "the per-slot transaction pool opens its connections with the "
                "session state read off the registered connection (and, when "
                "init_hook is true, the init hook the registration's factory "
                "declared), so an actor's unqualified table references, its "
                "role, and its per-connection type codecs resolve the same way "
                "at every concurrency."
            ),
        )
    if inherited_init is None:
        log.warning(
            "slot_pool_registered_setup_not_inherited",
            kind="slot_pool_registered_setup_not_inherited",
            note=(
                "type codecs or init hooks applied directly to the "
                "LOOP-registered connection (set_type_codec, or setup run "
                "after connect) live in the driver's per-connection state, "
                "which cannot be read back, the per-slot connections do NOT "
                "have them, and a query relying on one still succeeds while "
                "returning the driver's default representation, silently "
                "diverging above max_concurrency 1. Register the connection "
                "through a factory that declares its init hook, "
                "taskq.connections.with_connection_init(...), or "
                "taskq.auth.make_dedicated_conn_factory(..., setup=...), "
                "which applies the setup to the fresh connection itself "
                "(asyncpg.connect takes no setup parameter), and "
                "the worker replays the hook on every slot connection. "
                "Session state (search_path, role) is read back and inherited "
                "either way; this warning covers per-connection codecs and "
                "hooks only."
            ),
        )

    log.info(
        "transactional_consume_per_slot",
        kind="transactional_consume_per_slot",
        max_concurrency=settings.max_concurrency,
        slot_pool_size=settings.max_concurrency + 1,
        host=host,
        note=(
            "a LOOP-scope asyncpg.Connection is registered and max_concurrency > 1: "
            "transactional consume runs per-slot on a dedicated direct-DSN pool, "
            "one connection per consumer slot plus one reserved for the readiness "
            "probe, fully warmed at boot. Every job's actor receives its own slot "
            "connection, the connection that job's transaction runs on, so the "
            "actor's own writes, the terminal write, and transactional sub-enqueues "
            "all join one transaction per job, and concurrent slots can never "
            "interleave operations on one connection (asyncpg permits one "
            "operation per connection). The registered LOOP-scope connection is "
            "this mode's activation signal; it remains the transaction connection "
            "only on a max_concurrency=1 worker, the one shape whose writes "
            "inherit that connection's session state (SET ROLE, search_path, an "
            "RLS-driving GUC)."
        ),
    )
    return True


def _emit_unconsumed_queue_startup_warnings(
    settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    log: structlog.stdlib.BoundLogger,
    stored_queues: Mapping[str, str] | None = None,
) -> None:
    """Emit at most one startup warning about served actors on queues this
    worker does not consume.

    The dispatch CTE unnests ``$1::text[]``, the worker's own
    ``settings.queues``, and claims only jobs whose queue matches
    (backend/_dispatch_sql.py), so such an actor's jobs enqueue
    successfully and then sit pending forever, no error, no log,
    anywhere. Decoration-time validation checks queue name format only
    (actor.py), so this bootstrap pass, where the worker holds both each
    served actor's queue assignment and its own consumed queues, is the
    first place the mismatch is knowable.

    *stored_queues* maps actor name → the queue assignment recorded in
    ``actor_config``, and wins over the ``@actor(queue=...)`` literal
    wherever a row exists. The stored assignment is the operator-owned
    one: it routes the cron leader's fires and every re-pended row, and
    it is what a queue move rewrites. Judging coverage on the literal
    instead makes the signal fire on the healthy rolling-deploy window
    of a move (literal and stored legitimately disagree there) while
    staying silent on the one state where routed work provably cannot be
    claimed, an actor moved onto a queue this worker does not consume,
    whose literal it still names. Actors with no stored row yet fall
    back to the literal, which is what the first boot will seed (this
    pass runs before ``sync_actor_config``, so a first-ever boot has
    none to read).

    Aggregated, not per-actor: one event whose ``actors`` field maps each
    affected actor name to the queue its work routes to (the shape
    documented in docs/guides/workers.md), with the distinct unconsumed
    queue names in ``queues``. Empty ``settings.queues`` is a different,
    unambiguous failure, a worker that dispatches nothing, and gets its
    own single event instead.
    """
    # Why: warning, never an error, heterogeneous fleets run different
    # workers consuming different queues while all serving the same actor
    # registry, and a sibling worker may legitimately consume any given
    # queue; only "no worker anywhere consumes it" is broken, which this
    # process cannot know. Must never fail or block startup.
    if not settings.queues:
        # Why: a distinct event, not the per-actor aggregate, an empty
        # TASKQ_QUEUES means this worker provably dispatches nothing, so
        # the aggregate's "another worker may legitimately consume the
        # queue" caveat is false text here, and per-actor noise would
        # bury the one line an operator needs. Fires even with an empty
        # registry: a worker consuming nothing is broken regardless.
        log.warning(
            "worker-consumes-no-queues",
            worker_queues=[],
            note=(
                "TASKQ_QUEUES resolved to an empty list, so this worker "
                "dispatches nothing: every job on every queue stays "
                "pending. Set TASKQ_QUEUES (or --queues) to the queues it "
                "should consume."
            ),
        )
        return

    consumed = set(settings.queues)
    routed = stored_queues or {}
    offending = [
        (ref.name, routed.get(ref.name, ref.queue))
        for ref in actor_registry.values()
        if routed.get(ref.name, ref.queue) not in consumed
    ]
    if not offending:
        return
    # Why: one aggregated event per boot, not one per actor, workgroup
    # deployments have every child import the full actor registry while
    # consuming its own queue subset, so per-actor warnings would fire
    # once per actor per child per boot: a warning storm on exactly the
    # healthy heterogeneous fleets this warning blesses, training
    # operators to filter it. The per-actor detail survives in the
    # structured fields so alerting on a specific actor still works:
    # ``actors`` maps name → routed queue (docs/guides/workers.md's
    # documented shape, two parallel name/queue lists could not express
    # who is on which queue), sorted for byte-stable event content.
    log.warning(
        "actors-on-unconsumed-queues",
        actors=dict(sorted(offending)),
        queues=sorted({queue for _name, queue in offending}),
        worker_queues=list(settings.queues),
        note=(
            "this worker serves these actors but never dispatches their "
            "jobs: the dispatch claim matches only the worker's own queues, "
            "so their jobs sit pending until a worker consuming each "
            "routed queue appears. Intended when another worker in the "
            "fleet consumes the queue; if none does, those jobs never run "
            ", add the queue to some worker's TASKQ_QUEUES / --queues."
        ),
    )


def _refuse_uncovered_actor_queues(
    settings: WorkerSettings,
    declared_queues: Collection[tuple[str, str]],
    stored_queues: Mapping[str, str],
) -> None:
    """Refuse boot when an actor's effective queue is outside ``settings.queues``.

    Only under ``actor_queue_coverage_policy="error"``: ``"warn"`` keeps the
    historical aggregated warning below. The effective queue is the stored
    ``actor_config`` assignment where a row exists and the declaration literal
    otherwise — the stored row is what routes cron fires and re-pended rows, so
    judging the literal instead would refuse the healthy rolling-deploy window
    of a move and stay silent on the one state where routed work provably
    cannot be claimed here.

    Empty ``settings.queues`` is its own refusal even with no actors at all: a
    worker that dispatches nothing can never run the work it serves, and the
    warning's "a sibling may consume the queue" caveat does not apply.
    """
    if settings.actor_queue_coverage_policy != "error":
        return
    consumed = list(settings.queues)
    if not consumed:
        raise ActorQueueCoverageError(
            f"Refusing worker boot in schema {settings.schema_name!r}: "
            "TASKQ_QUEUES resolved to an empty list, so this worker dispatches "
            "nothing and every job on every queue stays pending. Set "
            "TASKQ_QUEUES (or --queues) to the queues this worker should "
            "consume, or set TASKQ_ACTOR_QUEUE_COVERAGE_POLICY back to 'warn'."
        )
    consumed_set = set(consumed)
    uncovered: list[tuple[str, str]] = []
    for actor, declared in declared_queues:
        effective = stored_queues.get(actor, declared)
        if effective not in consumed_set:
            uncovered.append((actor, effective))
    uncovered.sort()
    if not uncovered:
        return
    routes = ", ".join(f"{actor} -> {queue}" for actor, queue in uncovered)
    raise ActorQueueCoverageError(
        f"Refusing worker boot in schema {settings.schema_name!r}: these actors "
        f"route to queues this worker does not consume: {routes} (this worker "
        f"consumes {sorted(consumed_set)}). The dispatch claim matches only the "
        "worker's own queues, so it cannot dispatch their jobs. Add each queue "
        "to this worker's TASKQ_QUEUES / --queues, move the actor to a consumed "
        "queue with `taskq actor-config move-queue`, remove its declaration "
        "from this worker, or set "
        "TASKQ_ACTOR_QUEUE_COVERAGE_POLICY back to 'warn'."
    )


def _refuse_actor_queue_assignment_drift(
    settings: WorkerSettings,
    declared_queues: Sequence[tuple[str, str]],
    stored_queues: Mapping[str, str],
) -> None:
    """Refuse boot when a declared queue disagrees with the stored assignment.

    Only under ``actor_queue_drift_policy="error"``; ``"warn"`` keeps
    ``sync_actor_config``'s historical per-actor ``actor-config-queue-override``
    warning and its preserve-the-stored-queue contract. A missing stored row is
    allowed: the first declaration seeds it, and refusing there would make every
    new actor's first deploy crash-loop. A later same-named declaration in that
    same boot must still agree with the first declaration (otherwise the second
    sync would immediately disagree with the row the first sync wrote), and is
    reported separately as a same-boot declaration conflict rather than stored
    drift so operators are told to align declarations instead of running
    ``move-queue`` against a row that does not exist yet. Every divergence is
    named in one aggregated, deterministically sorted refusal.
    """
    if settings.actor_queue_drift_policy != "error":
        return
    seeded_in_boot: dict[str, str] = {}
    stored_drifted: set[tuple[str, str, str]] = set()
    declaration_conflicts: set[tuple[str, str, str]] = set()
    for actor, declared in declared_queues:
        if actor in stored_queues:
            stored = stored_queues[actor]
            if stored != declared:
                stored_drifted.add((actor, stored, declared))
        else:
            first_declared = seeded_in_boot.setdefault(actor, declared)
            if first_declared != declared:
                declaration_conflicts.add((actor, first_declared, declared))
    if not stored_drifted and not declaration_conflicts:
        return
    parts: list[str] = []
    if stored_drifted:
        pairs = ", ".join(
            f"{actor} (stored={stored}, declared={declared})"
            for actor, stored, declared in sorted(stored_drifted)
        )
        parts.append(
            f"these actors' declared queues disagree with their stored "
            f"actor_config assignment: {pairs}. The stored assignment routes "
            "cron fires and re-pended rows and is never overwritten by boot. "
            "Run `taskq actor-config move-queue` to move the stored assignment "
            "to the declared queue, or align the @actor(queue=...) literal "
            "(or the step's queue) with the stored assignment; while a rolling "
            "move is in flight, set TASKQ_ACTOR_QUEUE_DRIFT_POLICY back to 'warn'."
        )
    if declaration_conflicts:
        conflicts = ", ".join(
            f"{actor} (declared={first}, also declared={second})"
            for actor, first, second in sorted(declaration_conflicts)
        )
        parts.append(
            f"these actors have conflicting queue declarations in this boot "
            f"(no stored actor_config row exists yet): {conflicts}. The first "
            "declaration would seed actor_config and the later declaration "
            "would immediately disagree with it. Align the @actor(queue=...) "
            "literal and workflow step(..., queue=...) declarations so each "
            "actor declares one queue."
        )
    raise ActorQueueAssignmentDriftError(
        f"Refusing worker boot in schema {settings.schema_name!r}: " + " ".join(parts)
    )


def _stored_assignments_unreadable_refusal(
    settings: WorkerSettings, exc: Exception, *, budget: float
) -> WorkerBootError | None:
    """The refusal an unreadable pre-sync snapshot earns, or ``None`` under warn.

    Coverage is judged first (its guard runs first), so with both policies at
    ``"error"`` the operator sees the coverage refusal; with only drift at
    ``"error"`` the drift refusal carries the same cause. Never degrade to the
    decorator literals under an ``"error"`` policy: a warning that silently
    judges untrusted literals is how a worker serves work nothing dispatches.
    """
    if settings.actor_queue_coverage_policy == "error":
        return ActorQueueCoverageError(
            f"Refusing worker boot in schema {settings.schema_name!r}: the "
            "stored actor queue assignments could not "
            f"be read within the {budget}s "
            f"dispatcher_command_timeout: {exc!r}. "
            "TASKQ_ACTOR_QUEUE_COVERAGE_POLICY='error' refuses a boot whose "
            "queue coverage cannot be checked against the operator-owned "
            "assignments, because falling back to the decorator literals could "
            "serve actors on queues this worker never dispatches. Fix the read "
            "and restart the worker."
        )
    if settings.actor_queue_drift_policy == "error":
        return ActorQueueAssignmentDriftError(
            f"Refusing worker boot in schema {settings.schema_name!r}: the "
            "stored actor queue assignments could not "
            f"be read within the {budget}s "
            f"dispatcher_command_timeout: {exc!r}. "
            "TASKQ_ACTOR_QUEUE_DRIFT_POLICY='error' refuses a boot whose "
            "declared queues cannot be checked against the operator-owned "
            "assignments, because a silent fallback to the literals would hide "
            "exactly the drift the policy exists to refuse. Fix the read and "
            "restart the worker."
        )
    return None


async def _read_stored_queue_assignments_before_sync(
    deps: WorkerDeps,
    actors: Collection[str],
    log: structlog.stdlib.BoundLogger,
) -> dict[str, str]:
    """Read the pre-sync ``{actor: queue}`` snapshot every pre-sync guard judges.

    One bounded read, before either ``sync_actor_config`` write: the coverage
    warning, the coverage refusal, and the drift refusal must see the same
    assignments, or a sync racing the boot lets them disagree with each other.
    The wait is bounded by ``dispatcher_command_timeout`` (pool checkout and
    query alike), the budget every sibling boot await carries.

    A failed read refuses the boot when either policy is ``"error"``; under
    ``"warn"`` it keeps the historical
    ``stored-queue-assignments-unreadable`` warning and falls back to the
    declaration literals, which the note explains.
    """
    settings = deps.settings
    budget = settings.dispatcher_command_timeout
    # Outside the try: a failure here is a caller bug, not an unreadable
    # store, and must not be reported as one.
    actor_names = sorted(actors)
    try:
        async with deps.dispatcher_pool.acquire(timeout=budget) as conn:
            return await asyncio.wait_for(
                read_stored_queue_assignments(conn, actor_names, schema=settings.schema_name),
                timeout=budget,
            )
    except Exception as exc:
        refusal = _stored_assignments_unreadable_refusal(settings, exc, budget=budget)
        if refusal is not None:
            raise refusal from exc
        # warn, never quieter: with the read degraded the coverage check
        # below runs on decorator literals it cannot trust, so its warning
        # can fire on an actor the stored config routes to a queue this
        # worker consumes (or stay silent on one it does not). A degraded
        # read that looked like a healthy one would send operators chasing
        # actors instead of the read.
        log.warning(
            "stored-queue-assignments-unreadable",
            error=repr(exc),
            note=(
                "the stored queue assignments could not be read, so the "
                "queue-coverage check falls back to the decorator "
                "literals. The stored assignment, not the literal, is "
                "what routes re-pended rows and cron fires, so a "
                "coverage warning from this boot can be a false positive "
                "and a missing one a false negative. Fix the read (the "
                "dispatcher pool acquire or the actor_config query) "
                "rather than filtering the warning."
            ),
        )
        return {}


async def _check_actor_queue_assignments_before_sync(
    deps: WorkerDeps,
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None,
    wf_configs: Sequence[ActorConfig],
    log: structlog.stdlib.BoundLogger,
) -> None:
    """Judge actor queue coverage and stored-assignment drift before any sync.

    Runs after ``register_worker`` (so a refusal unwinds through the
    deregistration backstop while the pools are open) and before both
    ``sync_actor_config`` calls (so a refusal leaves the operator-owned rows
    untouched). ``wf_configs`` are the projected workflow cohorts: their queues
    are inherited defaults, so a cohort on an unconsumed queue strands silently
    and belongs in the same judgement as the vanilla actors.

    Under the default ``"warn"``/``"warn"`` the only observable is the
    historical coverage warning; a boot with no vanilla actor still runs the
    pass so an empty ``settings.queues`` warns (or refuses) for a
    pure-workflow process too. A pure-workflow boot under both ``"warn"``
    policies keeps its no-pre-sync-read path: the cohorts' warning judges
    declared queues, and neither refusal is on.
    """
    settings = deps.settings
    # Keep every declaration in production sync order (vanilla, then workflow):
    # collapsing same-named entries would hide one queue, and drift uses this
    # order to derive the row each later sync will see. Only the SQL lookup
    # deduplicates actor names.
    declared_queues = [(ref.name, ref.queue) for ref in (actor_registry or {}).values()]
    declared_queues.extend((config.actor, config.queue) for config in wf_configs)

    stored_queues: Mapping[str, str] = {}
    if actor_registry or (
        wf_configs
        and "error" in (settings.actor_queue_coverage_policy, settings.actor_queue_drift_policy)
    ):
        stored_queues = await _read_stored_queue_assignments_before_sync(
            deps, {actor for actor, _declared in declared_queues}, log
        )

    _refuse_uncovered_actor_queues(settings, declared_queues, stored_queues)
    _refuse_actor_queue_assignment_drift(settings, declared_queues, stored_queues)
    _emit_unconsumed_queue_startup_warnings(settings, actor_registry or {}, log, stored_queues)


def _fail_fast_on_unrouted_configured_queues(
    settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    stored_rows: Mapping[str, ActorConfigRow],
) -> None:
    """Strict mode's worker-side boot gate: a configured queue nothing
    routes to refuses the boot.

    the split-deployment rule, and why this check lives here and only
    here: actors register only in the worker process, so any startup
    check shaped like "configured queue with no registered actor" can
    run in the worker alone — the client process (web/admin submits,
    worker consumes) gets the submit-time gate
    (``ActorCapacityCache.maybe_warn_unserved_queue``'s strict branch)
    and no boot check, advisory or otherwise; a client-side boot check
    of this shape would brick every split deployment.

    Runs after ``sync_actor_config`` and the fleet-wide read-back, so
    the coverage set is the STORED assignments (every ``actor_config``
    row in the table, this worker's registry seeded them and sibling
    workers' rows persist) — the operator-owned routing truth that
    cron fires and re-pended rows follow. A rolling deploy where the
    sibling image registered the actor therefore boots this worker even
    when its own registry never imported that actor: the stored row is
    the coverage. The corner that still refuses: a first-ever boot
    where the actor's image has not registered anywhere yet — the exact
    deploy/code drift strict exists to catch.

    Raises :class:`~taskq.exceptions.UnknownQueueError` (``source=
    "worker_boot"``) naming every unrouted queue, the configured set,
    and the escapes. Only fires when ``settings.queues_strict`` is True
    (the knob is opt-in; the existing aggregated WARNING above keeps
    owning the non-strict signal). No wildcard: there is no ``*``
    queue — the escape at boot is fixing the configured set or
    registering the actor.
    """
    if not getattr(settings, "queues_strict", False):
        return
    configured = list(settings.queues)
    if not configured:
        # A worker consuming nothing is its own failure (the
        # worker-consumes-no-queues warning above owns it); nothing
        # routed-vs-configured is decidable, do not double-signal.
        return
    # Coverage: the stored assignments (fleet-wide, post-sync) plus the
    # registry literals (defensive: an actor whose sync was refused
    # cannot have a stored row, but its literal is still this process's
    # declared route).
    routed = {row.queue for row in stored_rows.values()} | {
        ref.queue for ref in actor_registry.values()
    }
    unrouted = [q for q in configured if q not in routed]
    if not unrouted:
        return
    raise UnknownQueueError(unrouted, configured, source="worker_boot")


def _fail_fast_on_unconsumed_workflow_queues(
    settings: WorkerSettings,
    wf_configs: list[ActorConfig],
) -> None:
    """the QUEUE-TRAP DOOR (the wf cohorts' face of the unconsumed-queue
    check): a projected workflow cohort whose queue is not in this
    worker's consumed set (``settings.queues``) — the STRICT gate
    refuses the boot; NON-strict, the aggregated WARNING fires and the
    boot proceeds (the vanilla twin's own opt-in law).

    Why a raise here under strict, where the vanilla actors' same shape
    is only the aggregated warning: a workflow step's queue is a DEFAULT
    it inherits (``queue="default"``) — never spelled at most wiring
    sites — so the strand is silent by construction: the rows enqueue
    fine, sit pending forever, and the only trace is a workflow that
    never advances. The cohorts are also projected by every worker that
    imported the app (the projection is process-global), so the refusal
    fires exactly where the trap is knowable: the boot that would claim
    those rows does not consume their queue.

    The
    vanilla twin (``_fail_fast_on_unrouted_configured_queues``) fires
    only on ``settings.queues_strict`` because a per-queue worker
    specialization legitimately imports the shared apps module while a
    SIBLING worker consumes the foreign queues. The wf cohorts' refusal
    keeps the vanilla twin's two arms (NON-strict: the boot proceeds
    with the one aggregated warning
    (``workflow-cohorts-on-unconsumed-queues`` — the vanilla warning's
    own shape, the remedy named); strict: the refusal) but its gate is
    the or-LAW's own, not the env alone: strict if the env
    (``TASKQ_QUEUES_STRICT``) is set or any imported app declares
    ``queues_strict=True`` (the or-LAW paragraph below).

    Runs before the cohorts' sync (a refusing process writes nothing; a
    healthy sibling projects the same cohorts). The consumed-set-is-empty
    corner belongs to the ``worker-consumes-no-queues`` warning — nothing
    cohort-vs-consumed is decidable there, no double-signal.

    the or-LAW (the strict gate's SECOND FACE — the app-declared
    strictness): the gate is strict if EITHER face is set — the app's
    own declaration (``WorkflowApp(queues_strict=True)``, read off the
    app registry the projection itself walks:
    ``any_app_declares_strict_queues``) or the env
    (``settings.queues_strict``, ``TASKQ_QUEUES_STRICT``). The env can
    only ADD strictness — ops tightening a fleet via env stays
    possible; silently DISABLING a declared contract is not a thing (no
    face un-strictes the gate: a fleet's app declaration IS its
    contract, carried in code, riding every worker child that already
    imports the app — the fleets that cannot coordinate a fleet-wide
    env var).
    """
    if not settings.queues:
        return
    consumed = set(settings.queues)
    unconsumed = sorted({config.queue for config in wf_configs} - consumed)
    if not unconsumed:
        return
    # the or-law is the gate docstring's own paragraph above (the faces
    # or-combine). The lazy import keeps the wf seam's module
    # graph out of the bootstrap's own import time (the raise path's
    # import below is the same seam).
    from taskq.workflows._worker_execution import (
        WorkflowQueueUnconsumedError,
        any_app_declares_strict_queues,
    )

    strict = bool(getattr(settings, "queues_strict", False)) or any_app_declares_strict_queues()
    if not strict:
        # the heterogeneous fleet's own shape — a sibling worker may consume
        # the queue; the boot proceeds, the foreign cohorts named once, the
        # remedy spelled.
        _startup_log.warning(
            "workflow-cohorts-on-unconsumed-queues",
            cohorts=dict(
                sorted(
                    (config.actor, config.queue)
                    for config in wf_configs
                    if config.queue in unconsumed
                )
            ),
            queues=unconsumed,
            worker_queues=list(settings.queues),
            remedy=(
                "this worker serves these workflow cohorts but never "
                "dispatches their rows: the dispatch claim matches only "
                "the worker's own queues, so the rows sit pending until a "
                "worker consuming each queue appears. Intended when a "
                "sibling worker in the fleet consumes the queue; if none "
                "does, add the queue to some worker's TASKQ_QUEUES / "
                "--queues, or route the step elsewhere. Declare the "
                "strictness in code on the app "
                "(WorkflowApp(queues_strict=True) — the app's own "
                "contract) or set TASKQ_QUEUES_STRICT=1 to refuse the "
                "boot instead."
            ),
        )
        return
    raise WorkflowQueueUnconsumedError(
        f"workflow actor cohorts are projected onto queues this worker "
        f"does not consume: {unconsumed} (this worker consumes "
        f"{sorted(consumed)}). The dispatch claim matches only the "
        "worker's own queues, so those steps' rows would sit pending "
        "forever — no error, no log, anywhere. THE GATE: strictness "
        "declared in code on the app (WorkflowApp(queues_strict=True) — "
        "the app's own contract) OR TASKQ_QUEUES_STRICT (the vanilla "
        "queues' own opt-in law); the faces OR-combine — the env can "
        "only ADD strictness, never silence a declared contract. THE "
        "REMEDY: add each "
        "queue to a worker's TASKQ_QUEUES / --queues, or route the step "
        "elsewhere (step(..., queue=...) / @app.actor(queue=...)); a "
        "heterogeneous fleet that imports the app without executing its "
        "workflows boots non-strict (the warning arm)."
    )


def _emit_retired_queue_assignments_advisory(
    settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    stored_rows: Mapping[str, ActorConfigRow],
    log: structlog.stdlib.BoundLogger,
) -> None:
    """RETIREMENT HALF, the boot gate's inverse visibility: stored
    assignments for actors this worker neither serves nor consumes —
    retired-actor drift, a queue the fleet's stored config still routes
    after the actor left the code — surface as one aggregated ADVISORY,
    never a refusal.

    The asymmetry this respects: the configured-but-unrouted gate above
    refuses (the strict knob's one hard edge), because a configured
    queue nothing routes to provably dispatches nothing; a stored row
    for an absent actor proves nothing on its own — a sibling worker may
    still serve or consume it, and refusing here would strand its live
    jobs. So: advisory only, aggregated once per boot, the sibling
    caveat in the note, the remedy (delete the stored row via
    ``taskq actor-config``) named. Nothing lingers silently.

    Runs in the same post-sync block as the gate (the same fleet-wide
    read), for strict and non-strict boots alike — an advisory has no
    knob; it is the note's sibling on the worker side.
    """
    if not stored_rows:
        return
    consumed = set(settings.queues)
    served = {ref.queue for ref in actor_registry.values()}
    # Rows for actors not in this registry: the full-registry fleet
    # (every worker imports the whole registry) makes these exactly the
    # retired-from-code actors the DB still routes; split-registry
    # fleets read the sibling caveat.
    unclaimed = sorted(
        (row.actor, row.queue)
        for row in stored_rows.values()
        if row.actor not in actor_registry and row.queue not in consumed and row.queue not in served
    )
    if not unclaimed:
        return
    log.warning(
        "retired-queue-assignments",
        actors=[actor for actor, _queue in unclaimed],
        queues=sorted({queue for _actor, queue in unclaimed}),
        note=(
            "stored actor_config assignments route these queues, but no "
            "actor registered here serves them and this worker does not "
            "consume them: a sibling worker may legitimately serve or "
            "consume each one, but if the actor was retired from the code "
            "the stored row is drift — delete it (taskq actor-config) so "
            "this queue stops being routed. Advisory only; nothing was "
            "refused."
        ),
    )


async def _revert_stale_auto_disable(
    deps: WorkerDeps,
    settings: WorkerSettings,
    spec: CronScheduleSpec,
) -> bool:
    """Re-enable a schedule row the cron loop auto-disabled, at registration.

    The shared implementation, from :mod:`taskq.worker._cron_recovery`; the
    takeover pass (``MaintenanceLeader``) runs the same predicate at every
    leadership assumption, which is what covers an old leader's unmarked
    auto-disable landing after every new pod has booted. The ownership
    model and the mixed-version deploy's NULL marker
    population are documented there.
    """
    return await revert_stale_auto_disable(deps, settings, spec)


async def _register_cron_schedules(
    backend: Backend,
    deps: WorkerDeps,
    settings: WorkerSettings,
    specs: Sequence[CronScheduleSpec],
) -> None:
    """Register every code-declared cron spec against the database.

    Every spec is seeded with the PG server clock (the cron tick's due-check
    and catch-up cutoff are server-side, so a Python-clock seed would shift
    the first fire by the app↔DB skew).

    When ``spec.definition_owner == "operator"`` (default), registration is
    create-first, skip-on-conflict: an operator's runtime edits survive
    redeploys, stale auto-disables are recovered via
    :func:`_revert_stale_auto_disable`, and structural drift is warned by
    :func:`_warn_on_cron_drift`.

    When ``spec.definition_owner == "code"``, registration converges the
    definition columns atomically via :meth:`Backend.converge_schedule`
    (preserving ``enabled``, ``disabled_by``, failure counters, and unrelated
    metadata keys), emits ``cron-schedule-registered`` or
    ``cron-schedule-converged``, runs :func:`_revert_stale_auto_disable` on
    existing rows, and skips drift warnings.
    """
    async with deps.dispatcher_pool.acquire(
        timeout=settings.dispatcher_command_timeout
    ) as _seed_conn:
        seed_now: datetime = await _seed_conn.fetchval("SELECT clock_timestamp()")
    for spec in specs:
        next_fires = compute_next_fire_after(
            spec.cron_expr,
            spec.timezone,
            seed_now,
            dst_strategy=spec.dst_strategy,
        )
        next_fire = next_fires[0]
        metadata: dict[str, object] = {}
        if spec.static_payload is not None:
            metadata["static_payload"] = spec.static_payload
        create_args = ScheduleCreateArgs(
            actor=spec.actor,
            cron_expr=spec.cron_expr,
            timezone=spec.timezone,
            next_fire_at=next_fire,
            dst_strategy=spec.dst_strategy,
            overlap=spec.overlap,
            payload_factory=spec.payload_factory,
            enabled=spec.enabled,
            owner=spec.owner,
            name=spec.name,
            identity_key=spec.identity_key,
            metadata=metadata,
        )
        if spec.definition_owner == "code":
            result = await backend.converge_schedule(create_args)
            if result.created:
                _startup_log.info(
                    "cron-schedule-registered",
                    actor=spec.actor,
                    name=spec.name,
                    expr=spec.cron_expr,
                    next_fire_at=result.schedule.next_fire_at.isoformat(),
                )
            else:
                _startup_log.info(
                    "cron-schedule-converged",
                    actor=spec.actor,
                    name=spec.name,
                    expr=spec.cron_expr,
                    next_fire_at=result.schedule.next_fire_at.isoformat(),
                )
                reverted = await _revert_stale_auto_disable(deps, settings, spec)
                if reverted:
                    _startup_log.info(
                        "cron-schedule-auto-disable-reverted",
                        actor=spec.actor,
                        name=spec.name,
                    )
                else:
                    _warn_if_disabled_unowned(spec, result.schedule)
                    _warn_if_converged_remains_enabled(spec, result.schedule)
            continue
        try:
            await backend.create_schedule(create_args)
        except asyncpg.UniqueViolationError:
            # Why: the (actor, name) UNIQUE constraint means a schedule
            # for this (actor, name) already exists; operator-owned definitions
            # are never modified except the narrow auto-disable recovery below.
            reverted = await _revert_stale_auto_disable(deps, settings, spec)
            if reverted:
                _startup_log.info(
                    "cron-schedule-auto-disable-reverted",
                    actor=spec.actor,
                    name=spec.name,
                )
            existing_row = await _warn_on_cron_drift(backend, spec)
            if not reverted and existing_row is not None:
                _warn_if_disabled_unowned(spec, existing_row)
        else:
            _startup_log.info(
                "cron-schedule-registered",
                actor=spec.actor,
                name=spec.name,
                expr=spec.cron_expr,
                next_fire_at=next_fire.isoformat(),
            )


def _warn_if_disabled_unowned(spec: CronScheduleSpec, row: ScheduleRecord) -> None:
    """Warn when an enabled code declaration meets an unowned NULL-disabled row.

    Rows created disabled with ``owner='code'`` (such as a staged
    ``CronScheduleSpec(enabled=False)``) store ``disabled_by=NULL``; during
    mixed-version rolling deploys an unmarked older-pod disable can also carry
    ``disabled_by=NULL``. Flipping the declaration to ``enabled=True`` does not
    auto-enable un-fingerprinted NULL-disabled rows because convergence
    preserves ``enabled`` and recovery targets only ``disabled_by='auto'`` (or
    legacy failure-fingerprinted rows). Surface the mismatch loudly so operators
    enable the row explicitly rather than assuming the redeploy turned it on.
    """
    if not spec.enabled or row.enabled or row.disabled_by is not None:
        return
    schedule_id = str(row.id)
    _startup_log.warning(
        "cron-schedule-disabled-unowned",
        kind="cron_schedule_disabled_unowned",
        actor=spec.actor,
        name=spec.name,
        schedule_id=schedule_id,
        remedy=(
            "stored schedule is disabled with disabled_by=NULL (e.g. created "
            "disabled with owner='code' or CronScheduleSpec(enabled=False), or "
            "an unmarked write from an older pod during a mixed-version roll) "
            "while the code declaration has enabled=True. Worker startup does "
            "not auto-enable unowned disabled rows; call "
            f"client.update_schedule(UUID({schedule_id!r}), enabled=True) "
            "(or handle.enable()) to enable it explicitly."
        ),
    )


def _warn_if_converged_remains_enabled(spec: CronScheduleSpec, row: ScheduleRecord) -> None:
    """Warn when a ``definition_owner="code", enabled=False`` spec converges an enabled row.

    Definition convergence deliberately preserves ``enabled`` so operator
    lifecycle state survives redeploys. When code declares ``enabled=False``
    for an existing enabled schedule, surface the mismatch loudly so operators
    do not assume the redeploy stopped the schedule from firing.
    """
    if spec.enabled or not row.enabled:
        return
    schedule_id = str(row.id)
    _startup_log.warning(
        "cron-schedule-converged-remains-enabled",
        kind="cron_schedule_converged_remains_enabled",
        actor=spec.actor,
        name=spec.name,
        schedule_id=schedule_id,
        remedy=(
            "code declaration has definition_owner='code' and enabled=False, "
            "but convergence preserves lifecycle state so the stored schedule "
            "remains enabled and will keep firing. Call "
            f"client.update_schedule(UUID({schedule_id!r}), enabled=False) "
            "(or handle.disable()) if you intended to stop firing."
        ),
    )


async def _warn_on_cron_drift(backend: Backend, spec: CronScheduleSpec) -> ScheduleRecord | None:
    """Compare a create-only (``definition_owner="operator"``) cron spec against
    its stored row and warn on structural drift.

    Specs with ``definition_owner="code"`` converge automatically via
    :meth:`Backend.converge_schedule` and skip this check. On the default
    create-only branch, only definition fields a redeploy leaves untouched are
    compared. ``enabled`` is deliberately excluded: it is operator-controlled at
    runtime (the admin UI and CLI toggle it), so a disabled schedule is an
    intentional state, not drift, and warning about it every startup would train
    operators to ignore the event.

    Returns the matched stored :class:`ScheduleRecord` when found, else ``None``.

    Never raises. Drift detection must not be able to prevent a worker from
    starting -- unlike the actor_config equivalent, whose fail-fast is
    essential for dispatch correctness. A cron mismatch means the wrong stored
    definition, not a broken worker.
    """
    try:
        row = await backend.get_schedule_by_name(spec.actor, spec.name)
    except Exception as exc:
        _startup_log.debug(
            "cron-schedule-drift-check-failed",
            actor=spec.actor,
            name=spec.name,
            error=repr(exc),
        )
        return None

    if row is None:
        # Raced with a delete, or the conflict came from another constraint.
        return None

    drifted: dict[str, dict[str, str]] = {}
    for field, code_value in (
        ("cron_expr", spec.cron_expr),
        ("timezone", spec.timezone),
        ("dst_strategy", spec.dst_strategy),
        ("overlap", spec.overlap),
    ):
        stored_value = getattr(row, field)
        if stored_value != code_value:
            drifted[field] = {"stored": str(stored_value), "code": str(code_value)}

    if not drifted:
        _startup_log.debug(
            "cron-schedule-already-registered",
            actor=spec.actor,
            name=spec.name,
            expr=spec.cron_expr,
        )
        return row

    _startup_log.warning(
        "cron-schedule-drift",
        kind="cron_schedule_drift",
        actor=spec.actor,
        name=spec.name,
        schedule_id=str(row.id),
        drift=drifted,
        remedy=(
            "cron registration is create-only when definition_owner='operator' "
            "(default), so the stored row keeps the OLD values and this worker "
            "fires with the stored definition, not the one in code. Apply the new "
            "values with TaskQ.update_schedule(...) (or delete_schedule and "
            "restart to let registration recreate it), or opt into "
            "definition_owner='code' to converge definitions at worker startup."
        ),
    )
    return row


def _emit_workflow_deps_shutdown_budget_warning(
    settings: WorkerSettings,
    binding_count: int,
    *,
    has_isolated_actors: bool = False,
) -> None:
    """Add the declared workflow deps releases to the shutdown budget.

    The base settings model cannot see app declarations. Each distinct app
    factory can resolve one resource whose bounded release unwinds before the
    role pools, so its close timeout is additive just like the base stack's.
    This is a warning, not a validation refusal, for the same operator-choice
    reason as the base budget warning.
    """
    if binding_count == 0:
        return
    deps_tail = binding_count * CLOSE_TIMEOUT_SECS
    isolated_close = (
        isolated_pool_close_timeout(settings.isolate_kill_grace) if has_isolated_actors else 0.0
    )
    worst_case = (
        settings.worst_case_shutdown_seconds_for(has_isolated_actors=has_isolated_actors)
        + deps_tail
    )
    if worst_case <= settings.termination_grace_period:
        return
    _startup_log.warning(
        "workflow-deps-shutdown-budget-exceeds-termination-grace",
        workflow_deps_bindings=binding_count,
        workflow_deps_close_tail_seconds=deps_tail,
        has_isolated_actors=has_isolated_actors,
        isolated_pool_close_seconds=isolated_close,
        worst_case_seconds=worst_case,
        termination_grace_period=settings.termination_grace_period,
        cancellation_grace_period=settings.cancellation_grace_period,
        cleanup_grace_period=settings.cleanup_grace_period,
        remedy=(
            f"Set the worker termination grace to at least {worst_case:g}s "
            "(including the declared workflow deps releases), or lower "
            "TASKQ_CANCELLATION_GRACE_PERIOD / TASKQ_CLEANUP_GRACE_PERIOD. "
            "Each distinct WorkflowApp(deps_factory=...) binding adds one "
            f"sequential {CLOSE_TIMEOUT_SECS:g}s bounded release before the "
            "worker PG pools close."
        ),
    )


def _emit_startup_warnings(
    settings: WorkerSettings,
    *,
    has_isolated_actors: bool = False,
) -> None:
    """Emit the once-at-startup operator warnings for a worker's settings.

    Extracted from ``_main`` so the warnings can be exercised directly: they
    are pure functions of the settings (plus declaration flags) with no side
    effect but the log line, and reaching them through ``_main`` means
    standing up a whole worker.
    """

    # Why: the bounded-close tail is additive on top of the shutdown phase
    # graces and is deliberately not modelled by the settings validator,
    # which cannot reject a sub-worst-case budget without taking away a
    # legitimate operator choice (a tight deployment that would rather be
    # SIGKILLed mid-unwind than wait out a hung close), see
    # WorkerSettings.worst_case_shutdown_seconds. The shipped default (90s)
    # covers the base model (87s), so this warning fires for custom budgets
    # that fall short or for workers registering @actor(isolate=True) whose
    # concurrent isolated-pool teardown pushes the default model past 90s
    # (91s at the default 2s isolate_kill_grace).
    if not settings.shutdown_budget_is_sufficient_for(
        has_isolated_actors=has_isolated_actors,
    ):
        worst_case = settings.worst_case_shutdown_seconds_for(
            has_isolated_actors=has_isolated_actors,
        )
        isolated_close = (
            isolated_pool_close_timeout(settings.isolate_kill_grace) if has_isolated_actors else 0.0
        )
        recommended_worker_grace = max(100.0, worst_case) if has_isolated_actors else worst_case
        isolate_note = (
            f" This worker hosts @actor(isolate=True) actors, which adds "
            f"{isolated_close:g}s for isolated process pool teardown "
            f"(recommended: TASKQ_TERMINATION_GRACE_PERIOD={recommended_worker_grace:g} "
            f"and platform grace >= {max(110.0, recommended_worker_grace + 10.0):g}s)."
            if has_isolated_actors
            else ""
        )
        _startup_log.warning(
            "shutdown-budget-exceeds-termination-grace",
            worst_case_seconds=worst_case,
            termination_grace_period=settings.termination_grace_period,
            cancellation_grace_period=settings.cancellation_grace_period,
            cleanup_grace_period=settings.cleanup_grace_period,
            close_tail_seconds=worst_case_teardown_tail(
                has_isolated_actors=has_isolated_actors,
                isolate_kill_grace=settings.isolate_kill_grace,
            ),
            has_isolated_actors=has_isolated_actors,
            isolated_pool_close_seconds=isolated_close,
            rate_limit_cleanup_tail_seconds=RATE_LIMIT_CLEANUP_TIMEOUT_SECS,
            remedy=(
                "Set the pod/container termination grace to at least "
                f"{worst_case:g}s (Kubernetes "
                "terminationGracePeriodSeconds, Azure Container Apps "
                "terminationGracePeriodSeconds), or lower "
                "TASKQ_CANCELLATION_GRACE_PERIOD / TASKQ_CLEANUP_GRACE_PERIOD."
                f"{isolate_note} "
                "If this warning appeared right after an upgrade, see "
                "'The default termination grace period rose from 75 to 90 seconds' "
                "in docs/guides/upgrading/behavior-changes.md: "
                "a platform grace pinned to the old 75s default needs raising too."
            ),
        )

    # Why: the release park's lease cap (the first of the two
    # lease-vs-park inequalities the release-until-exited design turned
    # into guarantees: this one closed structurally, by the cap in
    # _actor_exit_wait_budget, so this is a trade-off surface, not a
    # safety hole). The park's budget bound is the remaining termination
    # budget minus the release write's own budget; the lease cap
    # (lock_lease - heartbeat - write budget) binds first whenever
    # lock_lease < termination - cancellation - cleanup + heartbeat. The
    # config is safe either way: the cap is exactly the bound that keeps
    # the parked consumer's release write ahead of the earliest lease
    # reclaim, but a binding cap means deploy-interrupted sync actors
    # release earlier with longer holds instead of getting the full
    # budget to finish. Surface the arithmetic so an operator staring at
    # held rows knows which knob moved. No cross-field rejection here:
    # the cap makes every loadable config safe, and refusing the config
    # (the alternative remedy) would reject configs the cap already
    # protects: see WorkerSettings.release_park_lease_cap.
    if (
        settings.watchdog_enabled
        and settings.release_park_lease_cap < settings.release_park_budget_bound
    ):
        _startup_log.warning(
            "release-park-lease-capped",
            lock_lease=settings.lock_lease,
            heartbeat_interval=settings.heartbeat_interval,
            park_lease_cap_seconds=settings.release_park_lease_cap,
            park_budget_bound_seconds=settings.release_park_budget_bound,
            termination_grace_period=settings.termination_grace_period,
            cancellation_grace_period=settings.cancellation_grace_period,
            cleanup_grace_period=settings.cleanup_grace_period,
            remedy=(
                "safe as configured (the release park is capped so the parked "
                "consumer's release always beats the lease reclaim), but the cap "
                f"({settings.release_park_lease_cap}s) binds before the budget "
                f"bound ({settings.release_park_budget_bound}s): deploy-interrupted "
                "sync actors release earlier with longer holds instead of "
                "getting the full termination budget to finish. Raise "
                "TASKQ_LOCK_LEASE to at least "
                f"{settings.release_park_budget_bound + settings.heartbeat_interval + TERMINAL_WRITE_BUDGET_SECS:.0f}s "
                "for the full-budget park"
            ),
        )

    # Why: the disown path's lease bound (the second of the two
    # lease-vs-park inequalities the release-until-exited design turned
    # into guarantees). When both release writers fail their writes (the
    # releasing phase's write and the consumer's, whose exhausted retries
    # disown the row), the row stays running behind a lease the heartbeat
    # has already stopped renewing, and the leader's reclaim sweep becomes
    # the only exit: at the earliest last-heartbeat + lock_lease. For
    # that to stay behind the process's true exit (the deadline trip plus
    # the exit tail: where an outlived actor thread dies), the lease must
    # cover termination - cancellation - cleanup + heartbeat + the exit
    # tail. The shipped default is 63 against lock_lease 60: a ~3s residue
    # that requires the double write failure and a sweep tick landing
    # inside it. Deliberately a warning, not a hard fail: the shipped
    # default would not load otherwise, and whether to spend 3 more
    # seconds of lease on that residue is an operator call, surfaced here
    # as a warning rather than decided (see
    # WorkerSettings.release_disown_lease_floor).
    # Deliberately not gated on watchdog_enabled, unlike its sibling
    # above: the lease arithmetic does not read the flag, and an operator
    # running without the watchdog is exactly the config where the
    # double-failure residue matters most - no deadline trip bounds an
    # outlived actor at all, so the leader's reclaim sweep is the only
    # exit and this floor is the only thing keeping it behind the
    # process's true exit. Only the remedy's watchdog clause is
    # conditional: with the watchdog armed the deadline trip kills the
    # still-running actor inside the residue window; without it, nothing
    # does.
    if settings.lock_lease < settings.release_disown_lease_floor:
        residue = settings.release_disown_lease_floor - settings.lock_lease
        if settings.watchdog_enabled:
            remedy = (
                "Raise TASKQ_LOCK_LEASE to at least "
                f"{settings.release_disown_lease_floor:.0f}s (or lower "
                "TASKQ_TERMINATION_GRACE_PERIOD) so the leader's reclaim "
                "sweep cannot take a disowned row before the shutdown "
                f"watchdog's deadline trip kills its still-running actor; "
                f"the current settings leave a {residue:.1f}s window that "
                "requires both release writes to fail AND a sweep tick to "
                "land inside it"
            )
        else:
            remedy = (
                "Raise TASKQ_LOCK_LEASE to at least "
                f"{settings.release_disown_lease_floor:.0f}s (or lower "
                "TASKQ_TERMINATION_GRACE_PERIOD) so the leader's reclaim "
                "sweep cannot take a disowned row whose still-running "
                "actor has no shutdown watchdog to kill it; the current "
                f"settings leave a {residue:.1f}s window that requires "
                "both release writes to fail AND a sweep tick to land "
                "inside it"
            )
        _startup_log.warning(
            "lock-lease-below-disown-exit-floor",
            lock_lease=settings.lock_lease,
            disown_floor=settings.release_disown_lease_floor,
            residue_seconds=round(residue, 2),
            termination_grace_period=settings.termination_grace_period,
            cancellation_grace_period=settings.cancellation_grace_period,
            cleanup_grace_period=settings.cleanup_grace_period,
            heartbeat_interval=settings.heartbeat_interval,
            exit_tail_seconds=settings.release_exit_tail_seconds,
            remedy=remedy,
        )

    # Why: TASKQ_MIGRATE_ON_START is defined on Taskqsettings, so WorkerSettings
    # inherits and happily validates it -- an operator setting it on a worker
    # gets no error and no migration. The worker deliberately does not honour
    # it (N replicas racing to migrate is exactly the hazard the migration
    # advisory lock exists to prevent), so say so rather than ignoring it
    # silently. Reading the readme during an incident is precisely when this
    # would be set.
    if settings.migrate_on_start:
        _startup_log.warning(
            "migrate-on-start-ignored-by-worker",
            setting="TASKQ_MIGRATE_ON_START",
            reason=(
                "the worker never applies migrations; this setting is consumed only by `taskq ui serve`"
            ),
            remedy=(
                "run `taskq migrate up` from a pre-deploy job or init container before starting workers"
            ),
        )

    # Why: the dispatch probe-narrowing this flag applied no longer exists
    # (dispatch is assignment-routed; the routing decision rides the jobs
    # row), so the field is a deprecated no-op kept only so configurations
    # that set it keep loading. Silent acceptance would hide the flag's
    # retirement from the one operator who opted in; the warning names the
    # removal so the env var gets deleted instead of accumulating.
    if settings.dispatch_scope_by_home_queue:
        _startup_log.warning(
            "deprecated-setting-ignored",
            setting="TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE",
            reason=(
                "dispatch is assignment-routed; the per-actor-capacity "
                "scoping this flag applied no longer exists"
            ),
            remedy="remove TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE from the environment",
        )

    # Why: this is the one setting that deliberately widens what leaves the
    # trust boundary, and its effect is invisible in normal operation -- an
    # operator who flips it during an incident gets no other signal that raw
    # row values are now being shipped to the telemetry vendor. Warn on every
    # startup, in the same shape as the admin-ui-no-auth warning, so it cannot
    # be left on and forgotten across a deploy.
    if not settings.exception_redaction_enabled:
        _startup_log.warning(
            "exception-redaction-disabled",
            setting="TASKQ_EXCEPTION_REDACTION_ENABLED",
            detail=(
                "exception redaction is OFF: raw Postgres exception text is "
                "being written to spans and logs, and shipped to every "
                "configured telemetry backend. That includes 'DETAIL:' lines, "
                "which quote caller-supplied row values -- idempotency_key, "
                "identity_key and fairness_key routinely hold tenant or "
                "subject identifiers. Every credential mask is still applied "
                "-- bearer and Basic/Token header values, OAuth token fields, "
                "JWTs, presigned-URL signatures, URI and libpq credentials, and "
                "the vendor secret families (a password in a DSN is never "
                "shipped) -- but the DETAIL row values are not. "
                "This is a debugging aid, not a supported production setting."
            ),
            remedy=(
                "unset TASKQ_EXCEPTION_REDACTION_ENABLED (or set it true) and "
                "restart as soon as the investigation is finished"
            ),
        )


async def _refuse_boot_on_pending_migrations(deps: WorkerDeps, settings: WorkerSettings) -> None:
    """Raise ``RuntimeError`` when the schema is behind this code's migrations.

    The worker never applies migrations by design (``N`` replicas racing to
    migrate is the hazard the migration advisory lock exists to prevent ,
    see ``_emit_startup_warnings``'s migrate-on-start warning), so a schema
    stopped one release behind is a deployment ordering mistake, and the
    boot path's own doctrine ("a deployment mistake that must crash startup
    loudly, not a best-effort condition to warn about", the queue-cap
    guard's comment) covers it: every pending ``pre``-phase migration
    refuses boot, not just the one whose missing column happens to be
    probed (01.00.04's ``queues.max_concurrent``). A fresh database with
    no ledger at all is the loudest case of the same mistake, every
    bundled pre-phase migration is pending, and refuses identically
    instead of failing later on raw ``UndefinedTableError`` from the
    first boot step that writes.

    Only the ``pre`` phase is a currency verdict. The phased rollout the
    migration headers instruct operators to follow leaves the fleet in a
    deliberate middle state, pre applied, new release rolling, post
    withheld until the last old pod is gone, and post-phase migrations
    only remove structures the old release still needed. Counting a
    pending post-phase migration as "schema behind code" would refuse
    boot for exactly the state the procedure requires, deadlocking every
    rolling deploy: the post phase can never be applied because the roll
    can never finish.

    Why hand-rolled ``fetch``-only queries instead of reusing
    :func:`taskq.migrate.list_applied`: the boot path's established
    duck-typing contract. The unit tests' pool stubs
    (``tests/conftest.py``'s ``_FakeConn``) implement the basic
    ``fetch``/``execute``/``transaction`` surface the backend's batch helpers
    use, and ``list_applied`` needs ``fetchval``. The EXISTS probe below
    therefore returns one row on
    every real connection (``SELECT EXISTS`` always answers) and an
    empty list on a stub, which is precisely the queue-cap probe's own
    convention for "this connection cannot answer schema questions"
    (empty result → no information → the read degrades and boot
    proceeds; the integration lane exercises the guard against real
    Postgres).
    """
    from taskq.migrate import discover

    require_schema(settings.schema_name)
    ledger_probe = (
        "SELECT EXISTS ("
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = $1 AND table_name = 'schema_migrations'"
        ") AS ledger_exists"
    )
    async with deps.dispatcher_pool.acquire(timeout=settings.dispatcher_command_timeout) as conn:
        probe_rows = await conn.fetch(ledger_probe, settings.schema_name)
        if not probe_rows:
            # A real connection always answers SELECT EXISTS with one
            # row; no rows means a duck-typed stub cannot answer schema
            # questions at all, the queue-cap read's own degradation
            # path, not a currency verdict.
            return
        if not probe_rows[0]["ledger_exists"]:
            # No ledger anywhere: a fresh database. Every bundled
            # migration is pending by definition.
            applied: set[str] = set()
        else:
            ledger_rows = await conn.fetch(
                f'SELECT version FROM "{settings.schema_name}".schema_migrations',  # noqa: S608  # Why: schema validated against _IDENT_RE at the top of this helper; asyncpg cannot bind identifiers.
            )
            applied = {str(r["version"]) for r in ledger_rows}
    pending = [m.key for m in discover() if m.phase == "pre" and m.key not in applied]
    if pending:
        raise RuntimeError(
            f"schema {settings.schema_name!r} is missing {len(pending)} pre-phase "
            f"migration(s) this worker's code requires ({', '.join(pending)}); the "
            "worker never applies migrations itself. Apply pending migrations before "
            "starting workers (`taskq migrate up`, or a pre-deploy job/init container)."
        )


async def _ensure_own_reservation_slots(
    deps: WorkerDeps,
    own_reservations: list[ConcurrencyReservation],
) -> None:
    """Run the bootstrap's ensure-slots pass over this worker's reservations.

    Every wait here is bounded by ``dispatcher_command_timeout``, the same
    budget every sibling bootstrap await carries. The bound matters because
    the dispatcher pool's ``command_timeout`` does not bound a pool ACQUIRE:
    under pool starvation a bare ``pool.acquire`` waits forever,
    observed once as a 300s CI hang in this exact path. The checkout keeps
    ``ensure_slots``' ``timeout`` forward, while an outer ``wait_for`` bounds
    the whole call, including SQL on caller-supplied pools without a
    driver-level command timeout.

    Under the default ``rate_limit_sync_failure_policy="warn"`` a lapse is the
    typed ``ensure_slots_timeout`` warning (distinct from the generic
    ``ensure_slots_failed`` so a starvation stall is diagnosable from logs
    instead of surfacing as a mystery hang) and a failure is
    ``ensure_slots_failed``: observability, not a gate, a worker able to do
    work must start, the same doctrine the resolved-capacity read above
    follows, and the next restart re-runs the idempotent materialisation.
    Under ``"error"`` the first failure refuses the boot instead, naming the
    bucket; the refusal does not also log, so the cause is not reported twice.
    """
    settings = deps.settings
    budget = settings.dispatcher_command_timeout
    for res in own_reservations:
        try:
            await asyncio.wait_for(
                res.ensure_slots(deps.dispatcher_pool, timeout=budget),
                timeout=budget,
            )
        except TimeoutError as exc:
            if settings.rate_limit_sync_failure_policy == "error":
                raise _rate_limit_sync_refusal(
                    settings,
                    f"materialising slot rows for reservation bucket {res.name!r}",
                    exc,
                    budget=budget,
                ) from exc
            _startup_log.warning(
                "ensure_slots_timeout",
                bucket_name=res.name,
                timeout_seconds=budget,
                error=str(exc),
            )
        except Exception as exc:
            if settings.rate_limit_sync_failure_policy == "error":
                raise _rate_limit_sync_refusal(
                    settings,
                    f"materialising slot rows for reservation bucket {res.name!r}",
                    exc,
                    budget=budget,
                ) from exc
            _startup_log.warning(
                "ensure_slots_failed",
                bucket_name=res.name,
                error=str(exc),
            )


def _rate_limit_sync_refusal(
    settings: WorkerSettings,
    operation: str,
    exc: Exception,
    *,
    budget: float,
) -> RateLimitSynchronizationError:
    """The one boot refusal for an unusable rate-limit/slot state.

    Built rather than raised so each call site keeps its own ``from exc``:
    the exact underlying exception stays on ``__cause__`` while the message
    carries the operation, the schema, the boot budget, and the setting that
    ordered the refusal.
    """
    return RateLimitSynchronizationError(
        f"Refusing worker boot: {operation} failed in schema "
        f"{settings.schema_name!r} within the {budget}s "
        f"dispatcher_command_timeout: {exc!r}. "
        "TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY='error' refuses a boot whose "
        "rate-limit buckets or reservation slots may be unusable; broken slot "
        "shapes can deny jobs indefinitely or admit work above the declared cap. Fix "
        "the underlying error and restart the worker."
    )


async def _sync_rate_limit_buckets(
    settings: WorkerSettings,
    rl_registry: RateLimitRegistry,
    deps: WorkerDeps,
) -> None:
    """Publish the registered rate-limit buckets at boot, bounded and policy-aware.

    Bounded with ``dispatcher_command_timeout`` because the publish loop checks
    a connection out and writes one row per PG-backed bucket, and a wedged pool
    or store must not park startup past the budget every sibling boot step
    carries. ``"warn"`` keeps the historical
    ``sync_rate_limit_buckets_failed`` warning; ``"error"`` refuses the boot.
    """
    # Bound at call time, not module scope: the ratelimit package's public sync
    # helpers are the seam an embedding (or a boot-mode test) replaces before
    # the worker resolves them, and a shared reference would pin the original.
    from taskq import ratelimit as ratelimit_api

    budget = settings.dispatcher_command_timeout
    try:
        await asyncio.wait_for(
            ratelimit_api.sync_rate_limit_buckets(
                rl_registry,
                deps.worker_pool,
                schema=settings.schema_name,
                acquire_timeout=budget,
            ),
            timeout=budget,
        )
    except Exception as exc:
        if settings.rate_limit_sync_failure_policy == "error":
            raise _rate_limit_sync_refusal(
                settings, "publishing rate-limit buckets", exc, budget=budget
            ) from exc
        _startup_log.warning(
            "sync_rate_limit_buckets_failed",
            error=str(exc),
            error_type=type(exc).__name__,
            timeout_seconds=budget,
        )


async def _sync_reservation_slots(
    settings: WorkerSettings,
    reservations: list[ConcurrencyReservation],
    deps: WorkerDeps,
) -> None:
    """Reconcile *reservations*' slot rows to their declared caps, policy-aware.

    ``sync_slots`` bounds its whole pass (one checkout, one statement per
    bucket) with *timeout*. A bucket's ``skipped_held`` rows are the excess
    rows a live shrink marks ``draining`` and leaves to their holders: a
    report, never a failure. ``"warn"`` keeps the historical
    ``sync_slots_failed`` warning; ``"error"`` refuses the boot.
    """
    from taskq import ratelimit as ratelimit_api

    budget = settings.dispatcher_command_timeout
    try:
        await ratelimit_api.sync_slots(
            reservations,
            deps.worker_pool,
            schema=settings.schema_name,
            timeout=budget,
        )
    except Exception as exc:
        if settings.rate_limit_sync_failure_policy == "error":
            raise _rate_limit_sync_refusal(
                settings, "reconciling reservation slot rows", exc, budget=budget
            ) from exc
        _startup_log.warning(
            "sync_slots_failed",
            error=str(exc),
            error_type=type(exc).__name__,
            timeout_seconds=budget,
        )


def _is_static_own_reservation(reservation: ConcurrencyReservation) -> bool:
    """Whether *reservation* is a static declaration this worker's boot owns.

    The two internal namespaces are live, mutable, admission-driven state and
    are deliberately outside the static pass: a queue cap is reconciled by the
    fenced ``sync_slots_with_conn`` path and refreshed on every queue-control
    wake, and a queue-partition bucket is materialized lazily for the tenants
    this worker actually admits (one per fairness key), so pre-materializing "every
    partition this registry happens to carry" would write capacity nobody asked
    for against budgets that may have changed since. Both are reconciled where
    they are used instead.
    """
    return not reservation.name.startswith(
        (QUEUE_CONCURRENCY_PREFIX, QUEUE_PARTITION_CONCURRENCY_PREFIX)
    )


def _resolve_actor_fire_policies(
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None,
) -> Mapping[str, ActorFirePolicy] | None:
    """Resolve the boot's fire-policy map from the registry and any supplied map.

    The local registry projection is the default and stays the base; supplied
    entries are validated and snapshot once, then overlaid on top so a caller
    can pass a complete fleet-wide map or only remote actors without dropping
    locally registered actors' policies. None is returned only when neither
    source supplied one.
    """
    projected = (
        {name: project_actor_fire_policy(ref) for name, ref in actor_registry.items()}
        if actor_registry is not None
        else None
    )
    if actor_fire_policies is None:
        return projected
    supplied = snapshot_actor_fire_policies(actor_fire_policies)
    if projected is None:
        return supplied
    return {**projected, **supplied}


async def _verify_own_reservation_slots(
    deps: WorkerDeps,
    own_reservations: list[ConcurrencyReservation],
) -> None:
    """Refuse boot when this worker's own reservation buckets cannot serve their caps.

    Only under ``rate_limit_sync_failure_policy="error"``: the default never
    queries slot shapes, so a healthy-but-unverified boot stays exactly as
    cheap as it was. The set verified is this worker's own declarations (vanilla
    actors and workflow nodes), never a bucket in one of the internal mutable
    namespaces a reused registry may still carry (see
    :func:`_is_static_own_reservation`): a queue cap is reconciled by the fenced
    ``sync_slots_with_conn`` path and refreshed live, so a concurrent
    ``taskq queues set-max-concurrent`` must never fail this shape gate, and a
    queue-partition bucket's row set is a function of the tenants this worker has
    admitted rather than of a declaration.

    The verified buckets are reconciled first: the bootstrap's earlier sync pass
    runs before the workflow reservations join ``own_reservations``, and
    :func:`taskq.ratelimit.verify_reservation_slots` rightly rejects the
    non-draining excess rows a shrunken bucket leaves behind.
    """
    settings = deps.settings
    if settings.rate_limit_sync_failure_policy != "error":
        return
    from taskq import ratelimit as ratelimit_api

    budget = settings.dispatcher_command_timeout
    verified = [res for res in own_reservations if _is_static_own_reservation(res)]
    await _sync_reservation_slots(settings, verified, deps)
    try:
        await ratelimit_api.verify_reservation_slots(
            verified,
            deps.dispatcher_pool,
            schema=settings.schema_name,
            timeout=budget,
        )
    except Exception as exc:
        raise _rate_limit_sync_refusal(
            settings,
            f"verifying the slot shape of {len(verified)} own reservation bucket(s)",
            exc,
            budget=budget,
        ) from exc


def _bootstrap_guards_and_registries(
    settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None,
    _local_queue_seed: list[JobRow] | None,
    _registry: ProviderRegistry | None,
    rate_limit_registry: RateLimitRegistry | None,
) -> tuple[ProviderRegistry, RateLimitRegistry]:
    """``_main``'s pre-deps prologue: install the fork guard, run the
    bootstrap-input guards, and assemble the DI + rate-limit registries.

    Extracted verbatim from ``_main`` (single entry, single exit, purely
    synchronous, no ``deps``, no events, no signal wiring): everything the
    guards must reject runs before a worker row exists, and everything the
    TaskGroup needs from the registries is resolved before
    ``open_worker_deps`` opens. Returns the assembled ``(registry,
    resolved_rl_registry)`` pair ``_main`` continues with.
    """
    # The fork guard goes in before any resource exists: every connection
    # built after this point records this process as its owner, and a fork
    # anywhere in the worker's lifetime is stamped for the loops to report.
    # Idempotent, so an embedding that already installed it (TaskQ.open)
    # keeps its original pin.
    install_fork_guard()

    # Validate per-queue worker capacity budgets before opening pools or
    # registering a worker row (also catches programmatic callers that mutated
    # settings after load).
    queue_capacity_policy = QueueCapacityPolicy.from_settings(settings)
    if queue_capacity_policy is not None:
        _startup_log.info(
            "worker-queue-capacity-configured",
            queues=list(queue_capacity_policy.queues),
            reserved=dict(queue_capacity_policy.reserved),
            weights=dict(queue_capacity_policy.weights),
            max_concurrency=queue_capacity_policy.max_concurrency,
            reserved_slots=queue_capacity_policy.total_reserved,
            elastic_slots=queue_capacity_policy.elastic_slots,
        )

    if actor_registry is not None:
        # Why: a mismapped entry (key != ref.name) surfaces deep in
        # sync_actor_config as a raw CardinalityViolation ("ON CONFLICT DO
        # UPDATE command cannot affect row a second time") when two refs
        # share a .name. Dispatch looks actors up by registry key, so
        # key == ref.name is the essential invariant; enforcing it here
        # also makes duplicate names impossible (same name means same key,
        # so the dict itself dedupes at construction).
        mismatched = sorted(
            (key, ref.name) for key, ref in actor_registry.items() if key != ref.name
        )
        if mismatched:
            pairs = ", ".join(f"{key!r} -> {name!r}" for key, name in mismatched)
            raise ValueError(
                f"actor_registry keys must equal each ActorRef's name; mismatches: {pairs}"
            )

    if _local_queue_seed is not None and len(_local_queue_seed) > settings.max_concurrency:
        # Why at the boundary, before any I/O: the seed loop below pushes
        # onto local_queue (maxsize = max_concurrency) before the consumer
        # TaskGroup exists, so the excess put would park bootstrap forever
        # on a full queue with zero consumers running, a silent hang, not
        # a slow start. Rejecting here fails before a worker row is
        # registered or signal handlers are installed.
        raise ValueError(
            f"_local_queue_seed has {len(_local_queue_seed)} job(s) but "
            f"max_concurrency is {settings.max_concurrency}: the seed is "
            f"pushed onto local_queue (bounded at max_concurrency) before "
            f"any consumer starts, so an oversized seed would park "
            f"bootstrap forever. Seed at most max_concurrency jobs."
        )

    registry = _registry if _registry is not None else ProviderRegistry()
    register_worker_process_providers(registry, settings)
    validate_pre_deps_di_guards(registry, max_concurrency=settings.max_concurrency)

    resolved_rl_registry = _resolve_rl_registry(rate_limit_registry, registry)

    # Actor-declared primitive instances (the primary registration path):
    # collect every TokenBucket / SlidingWindow / ConcurrencyReservation
    # declared on actors in this worker's actor_registry into the resolved
    # registry before validate() runs. Conflict semantics are register()'s
    # own (_same_config): identical config = debug-log no-op; same name
    # with different config = ValueError at startup (fail fast). Actors
    # decorated but absent from the mapping are not collected. The startup
    # log counts declarations (not distinct new registrations), the same
    # instance declared on two actors logs rate_limit_count=2 but
    # registers once (idempotent no-op).
    if actor_registry is not None:
        collected_rl_names: list[str] = []
        collected_res_names: list[str] = []
        for actor_ref in actor_registry.values():
            for rl_entry in actor_ref.rate_limits:
                if isinstance(rl_entry, TokenBucket | SlidingWindow):
                    resolved_rl_registry.register(rl_entry)
                    collected_rl_names.append(rl_entry.name)
            for res_entry in actor_ref.reservations:
                if isinstance(res_entry, ConcurrencyReservation):
                    # the declaration is constructed at module import — before
                    # settings exist — so its schema is the declaration's
                    # default, not this deployment's. The registration rebinds
                    # a COPY (the declaration object is never mutated), the
                    # same rebind at the same phase the wf pass applies to the
                    # workflow-declared reservations below. The registry's own
                    # register step completes the doctrine: a pre-registered
                    # raw instance (the docs' explicit- registry pattern — the
                    # raw declaration registered on an owned RateLimitRegistry)
                    # is rebound to the incoming settings-bound copy at
                    # whichever pass encounters it — the resolved registry's
                    # entries are always settings-schema-bound, and
                    # _same_config (schema EXCLUDED) compares identical
                    # configs.
                    resolved_rl_registry.register(res_entry.rebind_schema(settings.schema_name))
                    collected_res_names.append(res_entry.name)
        _startup_log.info(
            "ratelimit-actor-primitives-registered",
            rate_limit_count=len(collected_rl_names),
            reservation_count=len(collected_res_names),
            rate_limit_names=collected_rl_names,
            reservation_names=collected_res_names,
        )

    return registry, resolved_rl_registry


async def _main(
    settings: WorkerSettings,
    *,
    _local_queue_seed: list[JobRow] | None = None,
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None = None,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None,
    _registry: ProviderRegistry | None = None,
    _cron_registry: list[CronScheduleSpec] | None = None,
    connections: WorkerConnections | None = None,
    pg_credential_provider: PgCredentialProvider | None = None,
    rate_limit_registry: RateLimitRegistry | None = None,
    until_idle: bool = False,
    idle_settle_window: float | None = None,
    idle_poll_interval: float | None = None,
    idle_max_runtime: float | None = None,
    ready_event: asyncio.Event | None = None,
) -> int:
    """Worker bootstrap: open deps, wire TaskGroup of siblings, run to shutdown.

    ``_local_queue_seed`` is a test seam, keyword-only, defaults to ``None``,
    prefixed with ``_`` to mark it as non-production API.  When not ``None``,
    each job in the seed list is pushed onto ``local_queue`` before the
    TaskGroup starts, so consumer stubs immediately consume them.  The seed
    is size-checked at entry: ``local_queue`` is bounded at
    ``max_concurrency`` and is drained only by consumers created after the
    seed loop, so an oversized seed (more than ``max_concurrency`` jobs)
    raises ``ValueError`` here rather than parking the bootstrap on a full
    queue with zero consumers started.  Production callers (``worker_main``)
    MUST not pass this parameter.

    ``pg_credential_provider`` is the resolved Postgres credential
    provider the worker's internal per-slot transaction pool
    authenticates with when the per-slot path activates (a LOOP-scope
    connection registered plus ``max_concurrency > 1``). It always wins
    over whatever ``connections`` declares. ``None`` lets the worker
    derive it: exactly one ``PgCredentialProvider`` declared across
    ``connections``' three Postgres pool-role factories (``dispatcher``,
    ``heartbeat``, ``worker``) is adopted, so an embedder that builds its
    roles uniformly with :func:`taskq.auth.build_worker_connections` never
    restates it, while a provider scoped strictly to ``notify_conn_factory``
    or ``leader_conn_factory`` leaves the slot pool on the direct DSN, and
    disagreeing pool-role declarations fall back to the direct DSN and warn
    (``slot_pool_own_credentials``) once the per-slot path activates. The
    slot pool also adopts ``connections``' one unanimous pool-role
    :class:`~taskq.auth.ReloadSchedule` whenever it runs the same provider
    those pool factories authenticate with, so all six Postgres factories of a
    worker built uniformly share one cadence and a declared ``cap_by_lease``
    ceiling survives the composition. Once the provider-backed slot-pool open
    is attempted, its provider closes after the pool or during a failed open's
    unwind: an instance the role factories declare is already tracked and
    closed once by :func:`taskq.worker.deps.open_worker_deps`, and an instance
    only this argument named is registered here. When the per-slot path stays
    closed, an explicit provider is never reached and remains caller-owned.

    ``actor_registry`` is a mapping from short name to :class:`ActorRef`
    containing every ``@actor``-decorated handler this worker intends to
    run. When not ``None``, :func:`sync_actor_config` is called after
    ``register_worker`` and before the ``TaskGroup`` opens so dispatch
    queries always see registered concurrency caps.

    ``actor_fire_policies`` optionally supplies the declared fire policy for
    actors this worker does not register locally, such as the other roles of a
    multi-role fleet whose schema-wide schedules this worker's maintenance
    leader may fire. When ``None`` (the default), the map is projected from
    ``actor_registry`` as before (or ``None`` when the registry is also
    ``None``). When supplied, entries are validated fail-closed before pools
    open, snapshotted, and merged over the local registry projection so a
    supplied entry overrides a local actor while unmentioned local actors keep
    their projected policy. Supplied policies do not register actors for
    dispatch or queue coverage.

    ``_registry`` is a test seam, keyword-only, defaults to ``None``,
    prefixed with ``_`` to mark it as non-production API.  When not ``None``,
    the caller-supplied registry is used instead of creating a fresh one.
    This allows integration tests to inject a pre-configured (possibly
    misconfigured) registry to verify that ``validate()`` errors propagate
    through the real ``_main`` bootstrap path.  Production callers
    (``worker_main``) MUST not pass this parameter.

    ``_cron_registry`` is the resolved list of :class:`CronScheduleSpec`
    objects to auto-register at startup.  Populated by ``worker_main``
    from either the explicit ``cron_registry`` argument or
    ``get_registered_crons()``.  Specs with ``definition_owner="operator"``
    (the default) are **create-only, skip-on-conflict**:
    ``backend.create_schedule`` is called inside ``try/except
    asyncpg.UniqueViolationError``, and conflicts run stale auto-disable
    recovery (:func:`_revert_stale_auto_disable`) followed by
    :func:`_warn_on_cron_drift`.  Specs opting into
    ``definition_owner="code"`` call :meth:`Backend.converge_schedule` to
    atomically insert or converge definition columns on conflict (preserving
    ``enabled``, ``disabled_by``, failure counters, and unrelated metadata
    keys), skip drift warnings, and run stale auto-disable recovery on
    existing rows.

    ``rate_limit_registry`` is the :class:`RateLimitRegistry` this worker
    owns and dispatches against.  Resolution order: explicit argument →
    ``RateLimitRegistry`` value provider at ``Scope.LOOP`` in ``_registry``
    → module singleton (see :func:`_resolve_rl_registry`).  Co-present with a
    ``RateLimitRegistry`` provider in ``_registry`` this raises
    ``TypeError`` (ambiguous, bootstrap and dispatch would diverge);
    pass one or the other.  Actor-declared primitive instances
    (``@actor(rate_limits=[TokenBucket(...)])``) are collected and
    registered into the resolved registry before ``validate()`` runs.

    ``until_idle`` enables drain mode: a :func:`drain_monitor_loop`
    sibling polls the backend for active jobs and triggers graceful
    shutdown when the queues stay empty for ``idle_settle_window``
    seconds.  ``idle_settle_window`` is the seconds to wait after
    queues appear empty before declaring drained.  ``idle_poll_interval``
    is how often to check queue depth.  ``idle_max_runtime`` is an
    optional wall-clock cap; when exceeded the drain monitor triggers
    shutdown with exit code 4.

    Returns the exit code from the orchestrator (read from the holder), or
    0 when no signal arrived (clean shutdown via external shutdown_event.set()).
    With ``until_idle=True``, returns 0 (all jobs succeeded), 3 (some
    jobs failed), or 4 (max-runtime exceeded). Without ``until_idle``,
    returns 0 on clean shutdown.

    ``ready_event`` is raised once, synchronously, at the boundary where
    startup has completed and the live loop is about to begin: every boot
    step (pool open, worker registration, actor and queue config sync,
    rate-limit/reservation sync, cron convergence, the isolated process-pool
    warm-up, and health/metrics listener startup when health is enabled) is
    already done, and every long-lived ``TaskGroup`` sibling is spawned,
    including ``drain_monitor_loop`` under ``until_idle``. No ``await``
    intervenes between the last sibling being spawned and this raise, so a
    waiter woken by the event never observes a half-started worker. It stays
    unset when startup raises before the live loop: a wait that can never be
    satisfied is exactly the hang this parameter exists to remove, so pair it
    with :func:`worker_main_async`'s ``FIRST_COMPLETED`` wait pattern.
    """
    from taskq.worker.run import (
        _emit_resolved_capacity_startup_lines,
        consumer_loop_stub,
        deregister_worker,
        di_consumer_loop,
        producer_loop,
        register_worker,
    )

    try:
        resolved_actor_fire_policies = _resolve_actor_fire_policies(
            actor_registry, actor_fire_policies
        )
        registry, resolved_rl_registry = _bootstrap_guards_and_registries(
            settings,
            actor_registry,
            _local_queue_seed,
            _registry,
            rate_limit_registry,
        )
        # Fail closed before opening pools or registering a worker row:
        # verifies POSIX platform support and importability/fingerprint of
        # every @actor(isolate=True) declaration once (zero-cost when none exist).
        isolated_specs = verify_isolated_actors_resolvable(actor_registry)
    except BaseException:
        # These guards run before open_worker_deps can assume provider
        # ownership, so a refusal here must release what the caller resolved.
        providers = [] if connections is None else connection_credential_providers(connections)
        for provider in providers:
            await close_provider_bounded(provider, "worker-startup", CLOSE_TIMEOUT_SECS)
        raise

    loop = asyncio.get_running_loop()

    set_otel_enabled(settings.otel_enabled)
    set_exception_redaction_enabled(settings.exception_redaction_enabled)
    set_exception_message_max_chars(settings.exception_message_max_chars)

    shutdown_event = asyncio.Event()
    escalate_event = asyncio.Event()
    orchestrator_holder: list[asyncio.Task[int]] = []

    _producer_log = structlog.get_logger("taskq.worker.run.producer")

    _emit_startup_warnings(settings, has_isolated_actors=bool(isolated_specs))

    # ``di_scope_teardown`` owns the DI scope containers for the whole run:
    # it is entered with the deps context, so it unwinds before
    # ``open_worker_deps`` closes the per-slot pool, the hot-reload swaps and
    # the role pools - a provider built on a worker pool or a loop-scoped
    # connection still finds it open. Each scope's shutdown is pushed
    # immediately before its bootstrap below, so every provider that opened
    # is released on a failure anywhere between here and the TaskGroup.
    async with (
        open_worker_deps(settings, connections=connections) as deps,
        contextlib.AsyncExitStack() as di_scope_teardown,
    ):
        # The capacity gauges read the registry the consumers fill; pointed
        # here, before the TaskGroup opens, so the first scrape after boot
        # already reports 0 of max_concurrency rather than nothing.
        queue_capacity_policy = QueueCapacityPolicy.from_settings(settings)
        set_worker_capacity_source(deps.active_jobs, settings.max_concurrency)
        set_worker_queue_capacity_source(deps.active_jobs, queue_capacity_policy)
        assert deps._exit_stack is not None  # open_worker_deps owns the stack while yielding
        deps._exit_stack.callback(set_worker_queue_capacity_source, None, None)
        # ── until_idle override resolution ──────────────────────────────
        settle: float = settings.idle_settle_window
        poll: float = settings.idle_poll_interval
        runtime: float | None = settings.idle_max_runtime
        if until_idle:
            settle = (
                idle_settle_window
                if idle_settle_window is not None
                else settings.idle_settle_window
            )
            poll = (
                idle_poll_interval
                if idle_poll_interval is not None
                else settings.idle_poll_interval
            )
            runtime = (
                idle_max_runtime if idle_max_runtime is not None else settings.idle_max_runtime
            )

            if not math.isfinite(settle) or settle < 0:
                raise ValueError(f"idle_settle_window must be >= 0 and finite, got {settle}")
            if not math.isfinite(poll) or poll < 0.1:
                raise ValueError(f"idle_poll_interval must be >= 0.1 and finite, got {poll}")
            if runtime is not None and (not math.isfinite(runtime) or runtime <= 0):
                raise ValueError(f"idle_max_runtime must be > 0 and finite, got {runtime}")

            if _cron_registry:
                _startup_log.warning(
                    "until-idle-with-cron",
                    kind="until_idle_with_cron",
                    message="until_idle mode is incompatible with cron-driven workloads; "
                    "the queue will never drain. Use --idle-max-runtime as a cap.",
                )

        # Schema-currency guard: refuse boot before any boot step writes to
        # the database (sync_rate_limit_buckets, register_worker, ...). A
        # schema one release behind passes every boot step except the
        # queue-cap query's 01.00.04 guard: the enqueue INSERT's column list
        # omits whatever the missing migration adds, so writes half-work,
        # and the first dispatch claim's RETURNING then dies in the strict
        # ``_job_row_from_record`` read after the claim already committed
        # the row to running+locked, every dispatched job loops through
        # lock-expiry crash-reclaim and never executes. Same doctrine as
        # the queue-cap guard below: a deployment mistake must crash
        # startup loudly, not best-effort warn and serve against a stale
        # schema.
        await _refuse_boot_on_pending_migrations(deps, settings)

        loop_registrations = register_worker_loop_providers(
            registry,
            worker_pool=deps.worker_pool,
            rate_limit_registry=resolved_rl_registry,
            redis_client=deps.redis_client,
        )
        worker_pool_registered_in_di = loop_registrations.worker_pool_registered
        redis_client_registered_in_di = loop_registrations.redis_client_registered
        deps.redis_client_registered_in_di = redis_client_registered_in_di
        validate_worker_di_graph(
            registry,
            actors=actor_registry,
            max_concurrency=settings.max_concurrency,
            rate_limit_registry=resolved_rl_registry,
            redis_configured=settings.redis_url is not None,
            redis_client=deps.redis_client,
            seal=True,
        )
        # Why: after the DI and rate-limit gate so a boot about to crash on
        # Redis-backed limits does not also warn about progress fanout. The
        # predicate is the resolved client (the exact object the publish block
        # tests), not the gate's has_redis_configured.
        _emit_progress_fanout_unconfigured_warning(redis_client=deps.redis_client)

        # The resolved rate-limit registry may carry reservations declared
        # for other schemas/databases (e.g. sibling apps sharing one
        # registry). Only this worker's own schema is in scope: touching
        # another schema's slot tables here would write into the wrong
        # database or fail noisily. Buckets in the two internal mutable
        # namespaces are excluded too (see ``_is_static_own_reservation``):
        # they are reconciled where they are used, never by the static pass.
        own_reservations = [
            res
            for res in resolved_rl_registry.reservations.values()
            if res.schema == settings.schema_name and _is_static_own_reservation(res)
        ]

        await _sync_rate_limit_buckets(settings, resolved_rl_registry, deps)
        await _sync_reservation_slots(settings, own_reservations, deps)

        # The scope bootstraps' first use of user-registered factories
        # runs in the pre-watchdog window (the loop keeps scheduling, so
        # the lag watchdog never trips; the stale-tick detectors arm
        # only after bootstrap), so each factory await carries the same
        # reload_factory_timeout bound every WorkerConnections factory
        # open carries: a black-holed "database pools, HTTP
        # clients" di factory fails boot loudly within the bound instead
        # of wedging worker startup undetected.
        scope_chain = await open_scope_chain(
            di_scope_teardown,
            registry,
            settings,
            factory_timeout=settings.reload_factory_timeout,
        )
        process_scope = scope_chain.process_scope
        thread_scope = scope_chain.thread_scope
        loop_scope = scope_chain.loop_scope

        _clock_obj = process_scope.get(Clock)
        if _clock_obj is None or not isinstance(_clock_obj, Clock):
            raise MissingProvider(
                type_name="Clock",
                required_by="worker._main bootstrap (auto-registration guard "
                "must run before ProcessScope.bootstrap)",
            )
        _clock: Clock = _clock_obj
        backend: Backend = PostgresBackend(
            deps,
            clock=_clock,
            cancellation_grace_period=timedelta(seconds=settings.cancellation_grace_period),
            cleanup_grace_period=timedelta(seconds=settings.cleanup_grace_period),
            reclaim_event_visibility_delay=timedelta(
                seconds=settings.reclaim_event_visibility_delay
            ),
        )

        # The per-slot transaction pool activates on exactly the shape
        # that would otherwise share one loop-scope connection across
        # concurrent slots; every other worker shape is untouched. Opened
        # after loop_scope.bootstrap(), that is the first point the
        # app-registered loop-scope connection is resolvable, and before
        # the startup warnings so the mode signal and any credential
        # warning land with the rest of the startup story.
        slot_credentials = _resolve_slot_pool_credentials(connections, pg_credential_provider)
        await _maybe_open_slot_pool(
            loop_scope,
            settings,
            deps,
            factory=_slot_pool_factory(
                settings,
                slot_credentials.provider,
                reload_schedule=slot_credentials.reload_schedule,
            ),
            pg_credential_provider=slot_credentials.provider,
            caller_supplied_pg_pools=_caller_supplied_pg_pools(connections),
            pg_provider_disagreed=slot_credentials.providers_disagree,
            di_registry=registry,
            log=_startup_log,
        )

        enqueuer = SubJobEnqueuer(
            loop_scope_resolved=loop_scope.resolved_cache(),
            worker_pool=deps.worker_pool,
            backend=backend,
            # Strict queue-name validation rides the enqueuer's capacity
            # cache into every fan-out arm (and the per-job enqueuer the
            # dispatch path builds shares this cache, so it inherits the
            # knobs rather than re-deriving them). env_queues is the
            # two-source rule's second source: this worker's own declared
            # set.
            queues_strict=settings.queues_strict,
            env_queues=settings.queues,
            # TASKQ_ACTOR_DEFAULTS: the fan-out enqueuer (and every per-job
            # enqueuer derived from it, which shares this enqueuer's capacity
            # cache) resolves priority and tag defaults the same way the
            # client fleet does.
            actor_defaults=settings.actor_defaults,
            idempotency_max_bytes=settings.idempotency_key_max_bytes,
            # TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES: silences both the startup
            # warning and the recurring per-100 warning; the per-job enqueuer
            # inherits it from this loop-level instance.
            warn_on_autonomous_fallback=not settings.allow_autonomous_sub_enqueues,
        )

        if actor_registry is not None:
            _emit_sub_enqueue_startup_warnings(
                loop_scope,
                settings,
                actor_registry,
                _startup_log,
            )

        # resolved before register_worker — the workers row's metadata carries
        # the capability the dispatch fence reads as data. The lazy import
        # keeps the import law (a worker that never installed taskq[flows] pays
        # nothing, and is not capable — the fence never hands it a workflow
        # row). The projection runs here too (compiling every imported app's
        # workflows): its side effect is the definition registry's
        # population in this process — the dispatch intercept's body resolution
        # answers from it. A cohort conflict (one actor name, two queues)
        # refuses the boot — the drift-guard precedent, the fix named in the
        # error. The cohort rows' sync rides after the plain actors' sync below
        # (the startup-warnings ordering pin: the observability emits precede
        # every config-sync round trip).
        _wf_execution = None
        wf_execution_capable = False
        _wf_cohort_configs: list[ActorConfig] = []
        if settings.workflows_enabled:
            try:
                from taskq.workflows import _worker_execution as _wf_execution_mod

                _wf_execution = _wf_execution_mod
            except ImportError:  # pragma: no cover - the engine module is unimportable here
                _wf_execution = None
        else:
            # Emitted before register_worker assigns worker_id, like the
            # pre-registration startup events: this replica opts out of
            # workflow execution (workers.metadata.workflow_execution=False)
            # at the very stamp that follows, and the leader-enabled arm logs
            # its own maintenance-side workflows-disabled line - this one is
            # the per-replica execution capability, visible on leaderless
            # job-processing replicas too.
            _startup_log.info(
                "worker-workflows-disabled",
                kind="worker_workflows_disabled",
                leader_enabled=settings.leader_enabled,
                workflow_execution=False,
            )
        if _wf_execution is not None:
            wf_execution_capable = _wf_execution.workflow_execution_capable()
            if wf_execution_capable:
                _wf_cohort_configs = _wf_execution.project_workflow_actor_configs()
                _emit_workflow_deps_shutdown_budget_warning(
                    settings,
                    _wf_execution.workflow_deps_factory_count(),
                    has_isolated_actors=bool(isolated_specs),
                )
                # the authoring face's bucket instances register into the same
                # resolved registry the vanilla actors' collection pass fills
                # (one registry, one acquire path); a str name nothing
                # registers is the warning (W2's register — probably a typo,
                # never a refusal; the claim path's fail-closed arm is the
                # teeth).
                _wf_rl_registered, _wf_rl_unknown = _wf_execution.collect_workflow_rate_limits(
                    resolved_rl_registry
                )
                if _wf_rl_registered:
                    _startup_log.info(
                        "ratelimit-workflow-primitives-registered",
                        rate_limit_names=_wf_rl_registered,
                    )
                if _wf_rl_unknown:
                    _startup_log.warning(
                        "workflow-rate-limit-name-unregistered",
                        names=_wf_rl_unknown,
                        remedy="register the bucket on the worker's rate-limit "
                        "registry or fix the declared name; until then the "
                        "rows naming it park fail-closed at claim",
                    )
                # the nodes' declared ConcurrencyReservation instances register
                # into the same resolved registry (one registry, one acquire
                # path) and ride the same ensure-slots pass below (their slot
                # rows materialize at boot exactly like the vanilla ones'). The
                # registration rebinds to this deployment's schema — the rebind
                # doctrine (the registry's register step rebinds any
                # pre-registered raw instance to the same copy).
                _wf_reservations, _wf_res_unknown = _wf_execution.collect_workflow_reservations(
                    resolved_rl_registry
                )
                for wf_res in _wf_reservations:
                    # a workflow-declared reservation is constructed at module
                    # import — before settings exist — so its schema is the
                    # declaration's default, not this deployment's. The
                    # registration rebinds a COPY (the declaration object is
                    # never mutated); a silent schema-filter skip here was the
                    # guard failing closed invisibly — the reservation
                    # registered, its slots never materialized, every acquire
                    # denied forever.
                    live_res = wf_res.rebind_schema(settings.schema_name)
                    resolved_rl_registry.register(live_res)
                    own_reservations.append(live_res)
                if _wf_reservations:
                    _startup_log.info(
                        "workflow-reservations-registered",
                        reservation_names=sorted(res.name for res in _wf_reservations),
                    )
                # a plain name no registry entry backs (a vanilla actor's
                # registration included) is probably a typo — the warning is
                # the primary face, the claim-time fail-closed park the defense
                # in depth (the row still stamps the name).
                _warn_unregistered_workflow_reservations(
                    _startup_log, _wf_res_unknown, resolved_rl_registry
                )

        worker_id = await register_worker(
            deps.dispatcher_pool, settings, workflow_execution=wf_execution_capable
        )

        structlog.contextvars.bind_contextvars(worker_id=str(worker_id))

        # Boot-failure deregistration backstop:
        # from here until the TaskGroup's finally takes over, any raise
        # (an actor-config drift refusal, the queues.max_concurrent
        # missing-column refusal, a queue-cap sync failure, a cron
        # registration failure) leaves this context through unwinding,
        # and without the backstop the workers row would outlive the
        # process fresh-heartbeated, invisible to nothing until the
        # staleness sweep reaps it a whole worker_staleness later. The
        # callback rides deps._exit_stack, which unwinds first at context
        # exit, while the dispatcher pool is still open. On every path
        # that reached the TaskGroup's finally, that finally already
        # deleted the row and cleared deps.registered_worker_id, so this
        # is a no-op there; the flag also stays set when the finally's
        # own deregister failed - a transient failure reported as False
        # without raising, or a non-transient one that raised and was
        # logged-and-suppressed - making this the retry. A permanent
        # failure reproduces identically here (deregister_worker raises
        # it again), so this logs-and-suppresses rather than crashing
        # the unwind; the staleness sweep is the final backstop.
        deps.registered_worker_id = worker_id
        # The live re-registration repairs (heartbeat zero-row, leader FK)
        # restore the row from deps: the capability the boot resolved must
        # ride the restored row's metadata, or a reaped workflow-capable
        # worker would come back vanilla (the claim fence would park its
        # flow rows fail-closed forever).
        deps.workflow_execution_capable = wf_execution_capable

        async def _deregister_on_boot_failure() -> None:
            if deps.registered_worker_id is None:
                return
            deps.registered_worker_id = None
            try:
                await deregister_worker(deps.dispatcher_pool, settings, worker_id)
            except Exception:
                # A permanent failure raises through deregister_worker
                # (only transient ones are swallowed inside it); it must
                # not crash the unwind, so log-and-suppress, the sweep
                # is the final backstop.
                _producer_log.warning(
                    "deregister_worker_failed_in_boot_backstop",
                    worker_id=worker_id,
                )

        assert deps._exit_stack is not None  # open_worker_deps owns the stack while yielding
        deps._exit_stack.push_async_callback(_deregister_on_boot_failure)

        # Every pre-sync actor-queue guard runs here: after
        # bind_contextvars (the warnings carry the workers-row correlation),
        # before both sync_actor_config calls (a refusal leaves the
        # operator-owned rows untouched), and after the deregistration
        # backstop above was pushed (a refusal deregisters the worker row
        # while the pools are still open). The stored assignments are read
        # once for the vanilla actors and the projected workflow cohorts
        # together because the coverage warning, the coverage refusal, and
        # the drift refusal must judge the same snapshot; the check runs even
        # with no vanilla actor so an empty TASKQ_QUEUES is refused (or
        # warned about) for a pure-workflow boot too.
        await _check_actor_queue_assignments_before_sync(
            deps, actor_registry, _wf_cohort_configs, _startup_log
        )

        # Deliberately outside the actor_registry gate: every reservation this
        # process resolved — vanilla and workflow alike — needs its slot rows.
        # Running both steps before either actor-config sync also means an
        # error-policy materialisation/shape refusal leaves stored actor_config
        # rows untouched. The deregistration backstop is already armed, and
        # cron, signals, health, and the worker TaskGroup all come later.
        await _ensure_own_reservation_slots(deps, own_reservations)
        await _verify_own_reservation_slots(deps, own_reservations)

        if actor_registry is not None:
            actor_configs = [actor_config_from_ref(ref) for ref in actor_registry.values()]
            async with deps.dispatcher_pool.acquire(
                timeout=settings.dispatcher_command_timeout
            ) as conn:
                await sync_actor_config(
                    conn,
                    actor_configs,
                    force=settings.force_update_actor_config,
                    schema=settings.schema_name,
                )
                # Read back after the sync, never before: only then is every
                # registered actor guaranteed a stored row, and a pre-sync
                # read would label a freshly deployed actor as
                # never-dispatching on its very first boot.
                try:
                    stored_rows = {
                        row.actor: row
                        for row in await list_actor_configs(conn, schema=settings.schema_name)
                    }
                    queue_rows = {
                        row.name: row
                        for row in await list_queues(conn, schema=settings.schema_name)
                    }
                except Exception as exc:
                    # Observability, not a gate: a worker able to do work
                    # must start even when it cannot describe its own caps.
                    _startup_log.warning(
                        "resolved-capacity-read-failed",
                        error=repr(exc),
                    )
                else:
                    # Strict's boot gate runs here, on the fleet-wide
                    # post-sync read: stored_rows is the coverage set (see
                    # the gate's docstring), and a read failure above
                    # means the gate silently skips — fail-open on an
                    # unavailable read, the check never runs on data it
                    # cannot trust (that boot already carries the
                    # resolved-capacity-read-failed warning). The
                    # retirement advisory rides the same read (its
                    # inverse: routed-but-unclaimed, advisory only).
                    _fail_fast_on_unrouted_configured_queues(settings, actor_registry, stored_rows)
                    _emit_retired_queue_assignments_advisory(
                        settings, actor_registry, stored_rows, _startup_log
                    )
                    _emit_resolved_capacity_startup_lines(
                        settings,
                        actor_registry,
                        stored_rows=stored_rows,
                        queue_rows=queue_rows,
                        log=_startup_log,
                        capacity_policy=queue_capacity_policy,
                    )

        if _wf_execution is not None and _wf_cohort_configs:
            # an unconsumed projected wf queue refuses the boot — the vanilla
            # queues' own fail-fast shape, before the sync writes the cohorts
            # (a refusing process writes nothing; the healthy fleet members
            # project the same cohorts).
            _fail_fast_on_unconsumed_workflow_queues(settings, _wf_cohort_configs)
            # the workflow cohorts' sync ``. after the plain sync block: the
            # startup-warnings ordering pin holds (the observability emits
            # precede every config-sync round trip), and the capability is
            # already stamped on the workers row — the fence's data leg never
            # waits on this write.
            async with deps.dispatcher_pool.acquire(
                timeout=settings.dispatcher_command_timeout
            ) as conn:
                await sync_actor_config(
                    conn,
                    _wf_cohort_configs,
                    force=settings.force_update_actor_config,
                    schema=settings.schema_name,
                )
            _startup_log.info(
                "workflow-actor-configs-synced",
                count=len(_wf_cohort_configs),
                cohorts=sorted(c.actor for c in _wf_cohort_configs),
            )

        # Fleet-wide per-queue concurrency caps (DB-driven): register a
        # ConcurrencyReservation for every queue this worker consumes that
        # has a max_concurrent set, and reconcile each bucket's slot rows to
        # match. The table is the single source of truth, so a rolling deploy
        # cannot leave a fleet with two different caps for one queue.
        #
        # The same pass is what queue_config_refresh_loop re-runs on every
        # queue_control_channel wake; sharing it keeps the startup and the
        # live path from drifting apart. The lease is lock_lease so the
        # heartbeat extends it in lockstep with job locks: a dead worker's
        # queue slot expires with its job locks and the crash sweep reclaims
        # it. register/upsert are the only ways into the reserved queue-cap
        # namespace (the public register() rejects those names so a user
        # cannot shadow an internal cap).
        #
        # This query is as hard-required as sync_actor_config /
        # register_worker elsewhere in this same _main function, neither of
        # those is wrapped in a broad try/except. The only exception
        # classified specifically is UndefinedColumnError, which signals that
        # the queue-configuration columns are absent: migration 01.00.04
        # (queues.max_concurrent) or 01.00.55 (queues.max_concurrent_per_key)
        # has not been applied. That is a deployment mistake that must crash
        # startup loudly, not a best-effort condition
        # to warn about. Any other exception (connection errors, etc.)
        # propagates and crashes startup exactly like every other
        # hard-required startup step in this function already does, this is a
        # deliberate consistency choice, not an oversight.
        try:
            await refresh_subscribed_queue_caps(
                deps.dispatcher_pool,
                resolved_rl_registry,
                settings.queues,
                lease=timedelta(seconds=settings.lock_lease),
                schema=settings.schema_name,
                acquire_timeout=settings.dispatcher_command_timeout,
            )
        except asyncpg.exceptions.UndefinedColumnError as exc:
            raise RuntimeError(
                f"queues.max_concurrent or queues.max_concurrent_per_key is missing in "
                f"schema {settings.schema_name!r}, so migration "
                f"01.00.04_01_pre_queue_concurrency.sql or "
                f"01.00.55_01_pre_queue_partition_concurrency.sql has not been applied. "
                f"Apply pending migrations before starting workers."
            ) from exc
        except Exception as exc:
            # Fail loudly, deliberately not warn-and-continue. The
            # reservations were registered above, and dispatch prepends the
            # cap name as a plain string, so the acquire path has no
            # ensure_slots retry: a reconcile failure here would leave the cap
            # registered with zero (or stale) slot rows, and every dispatch on
            # those queues would snooze with ReservationUnavailable until a
            # human restarted the worker, a whole queue silently refusing
            # work. Crashing startup instead lets the process supervisor
            # retry, and the reconcile is idempotent, so the next boot
            # converges the rows. Same rationale as the missing-column raise
            # above, with a larger blast radius: a queue silently refusing all
            # work is worse than a worker that will not start.
            raise RuntimeError(
                f"failed to reconcile queue-cap slot rows for "
                f"{[queue_concurrency_reservation_name(q) for q in settings.queues]} "
                f"in schema {settings.schema_name!r}: "
                f"{exc!r}, refusing to start with queue caps that may be "
                f"registered but unslotted, which would deny every dispatch on "
                f"those queues until restart. Fix the underlying error and "
                f"restart the worker; startup retries re-run this reconcile "
                f"idempotently."
            ) from exc

        if _cron_registry:
            await _register_cron_schedules(backend, deps, settings, _cron_registry)

        install_signal_handlers(
            loop,
            deps,
            worker_id,
            shutdown_event,
            escalate_event,
            backend,
            orchestrator_holder,
        )

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(
            maxsize=settings.max_concurrency,
        )

        if _local_queue_seed is not None:
            for job in _local_queue_seed:
                await local_queue.put(job)

        # The run-time teardown (health server, cancel wake, workflow deps):
        # entered once every startup check has passed and unwound before
        # ``di_scope_teardown`` and the deps stacks, so each release still
        # finds its loops, DI scopes and pools open.
        async with contextlib.AsyncExitStack() as stack:
            if wf_execution_capable and _wf_execution is not None:
                # the workflow deps lifecycle's ONE teardown owner: this stack
                # unwinds after the TaskGroup below has drained (a graceful
                # shutdown) or aborted (a sibling crash), and before
                # ``open_worker_deps`` closes the role pools — so a
                # factory-created resource releases exactly once while its
                # loop, its pools and the app-registered loop-scope connection
                # are all still open. This stack unwinds before
                # ``di_scope_teardown``, so the deps release runs before every
                # scope (and everything a scope owns) tears down. A worker
                # whose boot never resolved one pays a single no-op call.
                stack.push_async_callback(_wf_execution.teardown_worker_workflow_state, worker_id)

                # The reload counterpart: registering on the deps shell makes
                # every SIGHUP / request_reload() / scheduled reload rotate the
                # workflow deps' generation BEFORE the reload swaps the role
                # pools, so a superseded instance is released while the pool it
                # was built against is still open. The module reference is
                # captured here (the lazy import boundary is unchanged) so the
                # hook itself imports nothing at reload time.
                wf_execution_mod = _wf_execution

                async def _reload_workflow_deps(drain_timeout: float) -> None:
                    await wf_execution_mod.reload_worker_workflow_state(
                        worker_id, drain_timeout=drain_timeout
                    )

                deps.reload_drain = _reload_workflow_deps

            if deps.settings.health_enabled:
                health_server = HealthServer()
                try:
                    await health_server.start(deps)
                except HealthTcpBindError:
                    # The probe port the deployment manifest routed to this
                    # replica cannot be served: refusing to start is the
                    # honest outcome (probes passing against whatever else
                    # holds the port is the alternative, and a booting
                    # worker with dead probes is the silent kind of down).
                    raise
                except HealthUnixBindCollisionError as exc:
                    # The Unix surface alone is lost (a live peer owns the
                    # socket path), but the TCP probe listener is up and
                    # this server owns it: the boot continues with
                    # port-routed probes answering, the collision stays the
                    # warn it has been since the earlier fix, and the stop
                    # callback is still pushed (a raised start() gets no
                    # `else`, and the TCP listener must not outlive the
                    # worker). The warn is the action item it always was:
                    # give each replica a unique socket path.
                    _startup_log.warning(
                        "health-server-unavailable",
                        socket_path=deps.settings.health_socket_path,
                        health_port=deps.settings.health_port,
                        errno=exc.errno,
                        error=str(exc),
                        tcp_listener="serving",
                    )
                    stack.push_async_callback(health_server.stop)
                except OSError as exc:
                    # A unix-socket collision with no TCP listener
                    # configured, by contrast, means a live peer worker
                    # owns the path (HealthServer.start's loud refusal
                    # stops a newcomer silently stealing it) and nothing
                    # of ours is serving anywhere: refusing to boot would
                    # crash-loop a healthy pair during a rolling restart.
                    # The collision is a warn and the boot carries on
                    # registering and claiming. No stop callback is
                    # pushed: start() raised before this server owned
                    # anything (its own failure paths already cleaned
                    # up), so there is nothing of ours to stop.
                    _startup_log.warning(
                        "health-server-unavailable",
                        socket_path=deps.settings.health_socket_path,
                        health_port=deps.settings.health_port,
                        errno=exc.errno,
                        error=str(exc),
                    )
                else:
                    stack.push_async_callback(health_server.stop)

            cancel_wake_event: asyncio.Event | None = None
            _subscribe_cancel = getattr(backend, "subscribe_cancel_wake", None)
            if callable(_subscribe_cancel):
                cancel_wake_event = await stack.enter_async_context(
                    cast(
                        "contextlib.AbstractAsyncContextManager[asyncio.Event]", _subscribe_cancel()
                    )
                )

            # Pre-warm the isolated sync-actor process pool before any producer
            # claims a job (using specs already verified by the pre-deps boot
            # guard). Zero-cost gate: zero child processes are spawned when
            # actor_registry contains no isolate=True actors.
            if isolated_specs:
                isolated_pool = IsolatedProcessPool(specs=isolated_specs, settings=settings)
                await isolated_pool.open()
                deps.isolated_pool = isolated_pool
                # Registered on the exit stack as a boot-failure backstop; the
                # TaskGroup finally closes it earlier (before disarming the
                # watchdog), and close() is idempotent.
                stack.push_async_callback(isolated_pool.close)

            deps.liveness.grace_factor = settings.watchdog_tick_grace_factor
            deps.liveness.stale_floor = settings.watchdog_stale_floor
            # Stall attribution: the watchdog matches sampled code objects
            # against the registered actor functions (ActorRef.fn's code),
            # and joins running jobs via a snapshot callable instead of a
            # registry reference, so the watchdog never touches loop-owned
            # state directly. The registry is quiescent while the loop is
            # blocked (the loop thread is its only mutator), but a resize
            # racing the snapshot raises RuntimeError, and that must never
            # kill the watchdog thread, hence the guard.
            actor_code_names = build_actor_code_names(actor_registry)

            def _running_job_actors() -> list[tuple[str, str]]:
                try:
                    return [(job.ctx.actor, str(job.job_id)) for job in deps.active_jobs.all()]
                except RuntimeError:
                    return []

            lag_watchdog = LoopLagWatchdog(
                asyncio.get_running_loop(),
                deps.liveness,
                budget=settings.watchdog_loop_lag_budget,
                warn_budget=settings.watchdog_loop_lag_warn_budget,
                startup_grace=settings.watchdog_loop_lag_startup_grace,
                poll_interval=settings.watchdog_check_interval,
                enabled=settings.watchdog_enabled,
                actor_code_names=actor_code_names,
                stall_tally=deps.stall_tally,
                idle_window=deps.loop_idle,
                list_running_jobs=_running_job_actors,
            )

            def _stamp_shutdown_started(t: float) -> None:
                if deps.shutdown_started_at is None:
                    deps.shutdown_started_at = t

            shutdown_watchdog = ShutdownWatchdog(
                shutdown_event,
                deadline=settings.termination_grace_period,
                dump_interval=settings.watchdog_dump_interval,
                enabled=settings.watchdog_enabled,
                on_shutdown_started=_stamp_shutdown_started,
                started_at=lambda: deps.shutdown_started_at,
                shutdown_started_event=deps.producer_stop_event,
                dump_after_fraction=settings.watchdog_dump_after_fraction,
            )
            # Cron parity: declared fire defaults reach client enqueues via
            # the ActorRef stamps in client/_args.py; the cron tick builds its
            # EnqueueArgs from the shared fire builder, so it needs the
            # resolved fire policies (flags, priority, tags and deadlines) here
            # or its fires silently drop them. Resolved once before pools open
            # from the local registry plus any supplied map.
            # A plain ``async with`` plus one finally satisfies both
            # requirements, see that finally for the ordering rationale. A
            # manual __aenter__/__aexit__ pair is not needed here and is a
            # trap: awaiting __aexit__ inside the finally makes everything
            # after it conditional on the group exiting without raising,
            # which silently drops deregister_worker on the crash path.
            try:
                async with asyncio.TaskGroup() as tg:
                    lag_watchdog.start()
                    shutdown_watchdog.start()
                    _spawn = _make_sibling_spawner(tg, shutdown_event, deps)

                    _spawn(
                        heartbeat_loop(
                            deps,
                            worker_id,
                            shutdown_event,
                            cancel_controller=make_cancel_controller(deps, worker_id, backend),
                            cancel_wake_event=cancel_wake_event,
                        )
                    )
                    _spawn(
                        progress_flush_loop(
                            # Resolved per flush tick so a credential
                            # hot-reload swap is picked up immediately ,
                            # capturing the pool here would leave the loop
                            # flushing through a drained pool after SIGHUP.
                            lambda: deps.worker_pool,
                            settings.schema_name,
                            worker_id,
                            deps.progress_buffers,
                            settings.progress_coalesce_interval,
                            shutdown_event,
                            liveness=deps.liveness,
                            # The buffer-write wake signal: without it the
                            # loop would wake on the coalesce timer even
                            # when no job has progress to flush.
                            dirty_event=deps.progress_dirty_event,
                            # Bound every flush checkout and the whole tick
                            # on the worker's dispatcher budget: a saturated
                            # pool must not park progress flushes or trip
                            # Detector 2's staleness check.
                            acquire_timeout=settings.dispatcher_command_timeout,
                        )
                    )
                    # may_return: the notify listener falling back to
                    # poll-based dispatch is the one legitimate early return.
                    _spawn(
                        notify_listener_loop(
                            deps,
                            backend,  # type: ignore[arg-type]  # Why: notify_listener_loop expects PostgresBackend; the instance is PostgresBackend at runtime, pyright cannot narrow the Backend Protocol to the concrete class here
                            shutdown_event,
                            worker_id,
                        ),
                        may_return=True,
                    )
                    _spawn(
                        MaintenanceLeader(
                            deps,
                            worker_id,
                            backend,
                            clock=_clock,
                            rate_limit_registry=resolved_rl_registry,
                            actor_policies=resolved_actor_fire_policies,
                            cron_specs=_cron_registry,
                        ).run(shutdown_event)
                    )
                    # Live queue-cap refresh: the wake rides the notify
                    # listener's existing queue_control_channel subscription
                    # (no second PG connection), and the loop's own fallback
                    # poll bounds a missed notification. Every worker runs it,
                    # leader or not: each process drives its own registry.
                    _spawn(
                        queue_config_refresh_loop(
                            deps,
                            backend,
                            resolved_rl_registry,
                            shutdown_event,
                        ),
                        name="worker.queue_config_refresh",
                    )
                    # One event shared by the producer and every consumer
                    # loop: each consumer sets it when it releases a
                    # slot — any exit path that lowers active jobs plus
                    # claim intents (a completion's deregister, an early
                    # release's resolve_claim), see producer_loop's
                    # saturation branch. A queue-to-intent take signals
                    # nothing (net availability unchanged), so a
                    # saturated producer wakes only on a real free slot,
                    # claiming immediately instead of on the next
                    # fallback poll.
                    slot_freed_event = asyncio.Event()
                    _spawn(
                        producer_loop(
                            deps,
                            local_queue,
                            shutdown_event,
                            deps.producer_stop_event,
                            backend=backend,
                            worker_id=worker_id,
                            slot_freed_event=slot_freed_event,
                        )
                    )
                    for _ in range(settings.max_concurrency):
                        if actor_registry is not None:
                            _spawn(
                                di_consumer_loop(
                                    deps,
                                    local_queue,
                                    shutdown_event,
                                    backend=backend,
                                    worker_id=worker_id,
                                    registry=registry,
                                    process_scope=process_scope,
                                    thread_scope=thread_scope,
                                    loop_scope=loop_scope,
                                    actor_registry=actor_registry,
                                    enqueuer=enqueuer,
                                    slot_freed_event=slot_freed_event,
                                )
                            )
                        else:
                            _spawn(
                                consumer_loop_stub(
                                    deps,
                                    local_queue,
                                    shutdown_event,
                                    backend=backend,
                                    worker_id=worker_id,
                                    slot_freed_event=slot_freed_event,
                                )
                            )

                    _spawn(
                        _reload_coordinator_loop(
                            deps,
                            shutdown_event,
                            loop_scope=loop_scope,
                            refresh_worker_pool_di=worker_pool_registered_in_di,
                            refresh_redis_client_di=redis_client_registered_in_di,
                        ),
                        name="worker.reload_coordinator",
                    )
                    if settings.watchdog_enabled:
                        # Never spawn the loop disabled: an early return with
                        # no shutdown in progress trips detector 3 (the master
                        # kill-switch must be the one path that cannot fail).
                        _spawn(
                            loop_watchdog_loop(
                                deps.liveness,
                                shutdown_event,
                                check_interval=settings.watchdog_check_interval,
                            ),
                            name="worker.loop_watchdog",
                        )

                    if until_idle:
                        from taskq.worker.drain import drain_monitor_loop

                        _spawn(
                            drain_monitor_loop(
                                deps,
                                settings,
                                worker_id,
                                shutdown_event,
                                escalate_event,
                                orchestrator_holder,
                                backend,
                                idle_settle_window=settle,
                                idle_poll_interval=poll,
                                max_runtime=runtime,
                            ),
                            may_return=True,
                            name="worker.drain_monitor",
                        )

                    # Readiness for in-process callers that launch this
                    # coroutine as a background task. Raised synchronously,
                    # with no intervening await after the last sibling was
                    # spawned, so a waiter never observes a half-started
                    # worker; deliberately not in a finally, so a boot that
                    # raised earlier leaves it unset and the caller's paired
                    # worker task is the one that reports the failure.
                    if ready_event is not None:
                        ready_event.set()

                    try:
                        await shutdown_event.wait()
                    except asyncio.CancelledError:
                        # A raw cancel of _main (a parent task cancelling the
                        # worker, not a signal-driven shutdown) must still
                        # terminate the worker. The cancelling sibling's
                        # discipline above documents the trap: several loops
                        # absorb a CancelledError by design and re-check
                        # ``while not shutdown_event.is_set()``; with the
                        # event still clear they park again and the group's
                        # __aexit__ waits forever, leaving _main unkillable
                        # and the shutdown watchdog never disarmed. Raise the
                        # flag before the group starts collecting siblings so
                        # every park loop observes a shutdown in progress,
                        # drains, and exits; the shutdown watchdog sees the
                        # event too, so its deadline trip arms and bounds the
                        # whole exit exactly as on the signal path.
                        # Stamp the in-flight jobs as shutdown-interrupted
                        # before the re-raise starts the group's teardown:
                        # this path never runs orchestrate_shutdown (the
                        # orchestrator is reachable only from the signal and
                        # drain paths), so without the stamp every running
                        # job's registry entry stays origin-less and the
                        # consumer's terminal routing falls through to
                        # mark_cancelled, a phantom operator cancel. The
                        # bare cancel is the supervisor tearing the worker
                        # process down, the same external event the signal
                        # path delivers, and the signal path lands every
                        # in-flight job interrupted/pending; see
                        # _stamp_interrupt_origins for why only origin-less
                        # entries are stamped.
                        _stamp_interrupt_origins(deps)
                        shutdown_event.set()
                        # Stamp the shutdown start here, synchronously: the
                        # watchdog's own stamping is asynchronous (its task
                        # wakes through asyncio.wait hops and can lose the
                        # race to this finally on a group whose siblings are
                        # already dead). Without the stamp, the tracked-actor
                        # reap gate below reads None and skips its wait,
                        # falling back to the unbounded executor join the
                        # gate exists to prevent. Idempotent against the
                        # watchdog's own conditional stamp.
                        _stamp_shutdown_started(asyncio.get_running_loop().time())
                        raise
            finally:
                # The order here matters, and every statement must be
                # non-raising so the ones after it still run.
                #
                # The watchdogs are disarmed only after the TaskGroup's exit
                # has completed: a wedged sibling hanging that exit is exactly
                # what detector 1 exists to catch, so cancelling them any
                # earlier would make the detector dead code on the only path
                # that matters. Both calls swallow their own errors.
                #
                # ── the GROUP'S own quit-cut, consumed (observed in CI) ──
                # A failing sibling's completion handler cancels this task
                # (the TaskGroup's abort: "stop the body, the group is
                # quitting"). When that handler loses its race with this
                # finally — the sibling's _guarded already raised the
                # shutdown_event, so the body exits cleanly (et=None) and
                # __aexit__'s uncancel-at-entry guard reads the flag false
                # before the handler sets it — the abort's cancel is left
                # unconsumed on this task's count. The disarm's reaper then
                # reads cancelling() > 0, believes a shutdown cut belongs to
                # it, re-raises, and the finally dies before deregister_worker
                # — the exact statement this block's own law (every statement
                # non-raising so the ones after it still run) exists to keep
                # alive. The body has quit; the quit-cut's purpose is served;
                # the in-flight ExceptionGroup still propagates after this
                # finally; and a real external cut raised the body through its
                # own delivery already (its exception is the one in flight,
                # not this count). So the count is consumed to zero: the
                # disarm's reaper reads the truth — no cut belongs to it —
                # and the teardown runs to its end on the crash path.
                _quit_task = asyncio.current_task()
                while _quit_task is not None and _quit_task.cancelling():
                    _quit_task.uncancel()
                cancelled_exc: asyncio.CancelledError | None = None

                async def _run_mandatory_tail_step(coro: Awaitable[object]) -> None:
                    nonlocal cancelled_exc
                    try:
                        await shield_until_complete(coro)
                    except asyncio.CancelledError as exc:
                        if cancelled_exc is None:
                            cancelled_exc = exc

                if deps.isolated_pool is not None:
                    try:
                        await _run_mandatory_tail_step(deps.isolated_pool.close())
                    except Exception:
                        _producer_log.warning("isolated-pool-close-failed", exc_info=True)
                #
                # ── The tracked-actor reap gate (the exit bound) ───
                # Disarming now (the pre-existing shape) is only safe
                # when no actor can outlive the TaskGroup. A sync actor's
                # executor thread can: task.cancel() cancels the await,
                # never the thread, and with the watchdog disarmed the
                # clean path then parks in the default executor's join
                # (THREAD_JOIN_TIMEOUT, 300s) waiting for the very thread
                # the release hold assumed was gone: the row becomes
                # claimable at its held scheduled_at while its actor still
                # runs. The gate keeps the watchdog armed until every
                # tracked handle is reaped; the deadline trip is then the
                # process exit the hold always modeled, and the reap's
                # own wait is bounded by nothing else: deliberately,
                # because the trip is the bound. Gated on a shutdown
                # actually having started (a crashed TaskGroup with no
                # signal never armed the countdown; waiting there would
                # be unbounded, and the pre-existing executor join owns
                # that path) and on the watchdog being enabled (with it
                # disabled there is no trip to bound the wait, and the
                # hold has already degraded to lock_lease: the promise
                # is scoped accordingly in docs/guides/workers.md).
                # await_tracked_actor_reap is non-raising by construction
                # (a liveness poll), matching this block's discipline.
                if settings.watchdog_enabled and deps.shutdown_started_at is not None:
                    await _run_mandatory_tail_step(await_tracked_actor_reap())
                await _run_mandatory_tail_step(shutdown_watchdog.cancel())
                lag_watchdog.stop()

                # deregister_worker must run even when the group exit raised
                # (the sibling-crash path): a crashed worker that leaves its
                # workers row behind makes the supervisor's staleness check ,
                # the fleet-level backstop, start from a staler picture.
                async def _deregister_step() -> None:
                    outcome = await deregister_worker(deps.dispatcher_pool, settings, worker_id)
                    # Cleared only when the DELETE is confirmed or
                    # unreported: deregister_worker swallows a transient
                    # failure internally and reports it as False without
                    # raising, so on False the flag stays set and the
                    # deps-teardown backstop genuinely retries the delete
                    # while the dispatcher pool is still open - the pool
                    # may be healthier by then. An unreported outcome (a
                    # caller override still on the pre-outcome None
                    # contract) keeps the old clear-on-return behaviour.
                    # A non-transient failure raises here instead: it is
                    # logged-and-suppressed just below, the flag stays
                    # set, and the retry reproduces identically in the
                    # backstop, which also logs-and-suppresses it - the
                    # teardown never crashes either way, and the
                    # staleness sweep is the final backstop.
                    if outcome is not False:
                        deps.registered_worker_id = None

                try:
                    await _run_mandatory_tail_step(_deregister_step())
                except Exception:
                    _producer_log.warning(
                        "deregister_worker_failed_in_cleanup",
                        worker_id=worker_id,
                    )
                if cancelled_exc is not None:
                    raise cancelled_exc

    if orchestrator_holder:
        exit_code = await orchestrator_holder[0]
    else:
        exit_code = 0
    return exit_code


def _stamp_interrupt_origins(deps: WorkerDeps) -> None:
    """Stamp every active job's cancel origin SHUTDOWN before the
    TaskGroup teardown delivers its cancellations.

    A crashing TaskGroup tears the consumers down by cancellation, and the
    consumer's terminal routing reads the registry entry's ``cancel_origin``:
    OPERATOR keeps the cancel ladder, SHUTDOWN releases the attempt back to
    the fleet via ``mark_interrupted``, and NONE falls through to
    ``mark_cancelled``, which fences only on id/status/worker/attempt. Without
    this stamp the terminal routing would fall through to that
    ``mark_cancelled`` arm and terminalise every in-flight job 'cancelled' with
    ``cancel_phase = 0`` and ``cancel_requested_at = NULL``, a phantom
    operator cancel no operator ever issued: it spent an attempt, wrote a
    ``job_attempts`` row with ``outcome='cancelled'``, fired ``on_cancel``,
    and was indistinguishable in the database from a real request (the
    phantom signature: a 'cancelled' row with a NULL ``cancel_requested_at``).

    A sibling crash is an infrastructure interruption, the same class of
    event the shutdown orchestrator's CANCELLING phase and ``isolate_self``
    stamp SHUTDOWN for, so the crash stamps the same origin. The stamp runs
    synchronously in the failing sibling, before ``shutdown_event.set()``
    and before the group's ``__aexit__`` starts cancelling the remaining
    siblings, so every job claimed before the stamp point carries its
    origin before its cancellation is delivered. That narrows the
    phantom-cancel window; it does not close it. A consumer can complete a
    fresh claim in the gap between the stamp and the delivery of that
    task's own cancellation, and the entry registered there is still
    origin-less when the consumer's terminal routing reads it: that one
    in-flight dispatch falls through to ``mark_cancelled``. Closing the
    window fully would need a claim-side fence the
    crash path does not have, so the residual exposure is bounded to the
    claims racing the stamp. Only
    origin-less entries are stamped: a real operator cancel already carries
    OPERATOR and keeps its ladder untouched; the row-side fences
    (``mark_interrupted``'s ``cancel_phase = 0``, the escalation probe)
    remain the final arbiters either way.

    Deliberately no cancel-phase or task changes here: the TaskGroup's own
    teardown delivers the cancellations, and a local phase stamp the row
    does not carry would lie about a ladder no one advanced.
    """
    registry = getattr(deps, "active_jobs", None)
    if registry is None:
        if isinstance(deps, WorkerDeps):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: not unnecessary at runtime - a MagicMock(spec=WorkerDeps) aliases __class__ to the spec, so this is the test that tells a production-shaped double from a registry-less stub; the static type is the real WorkerDeps, where the check is trivially true.
            # Loud, not silent: a production-shaped double (a
            # MagicMock(spec=WorkerDeps), say) that forgot to configure
            # active_jobs lands here - the field is a default_factory
            # dataclass field, so it is not in the spec's dir(), the read
            # raises AttributeError and getattr's default swallows it.
            # Stamping over that hole would quietly no-op: the exact
            # silent regression this stamp exists to prevent, surfacing
            # later as a phantom cancel on the next real crash. A real
            # WorkerDeps can never get here (the field always exists).
            raise TypeError(
                "deps.active_jobs is missing on a production-shaped deps "
                "surface: the interrupt stamp needs the real "
                "ActiveJobRegistry, and a silent no-op would turn the next "
                "real crash into a phantom cancel"
            )
        # A deps surface without a registry (the hand-built test stubs)
        # has nothing to stamp. The crash signal that follows is the
        # spawner's primary contract and must never depend on the stamp.
        return
    if not isinstance(registry, ActiveJobRegistry):
        # Loud for the same reason: whatever sits here is not the registry
        # the stamp must walk, and iterating it would silently no-op.
        raise TypeError(
            "deps.active_jobs must be an ActiveJobRegistry for the "
            f"interrupt stamp, got {type(registry).__name__}"
        )
    for active in registry.all():
        if active.cancel_origin is CancelOrigin.NONE:
            active.cancel_origin = CancelOrigin.SHUTDOWN
            active.ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the crash path is the other designated shutdown-side writer of the context's origin stamp, same contract as the orchestrator's cancelling phase and isolate_self.


def _make_sibling_spawner(
    tg: asyncio.TaskGroup,
    shutdown_event: asyncio.Event,
    deps: WorkerDeps,
) -> Callable[..., asyncio.Task[None]]:
    """Build the spawner used for every long-lived sibling in ``_main``.

    A sibling that raises already tears the ``TaskGroup`` down, but the
    group's ``__aexit__`` then *waits* for the remaining siblings, and a
    cancelled sibling does not reliably stop. Several loops race a park
    against ``shutdown_event`` and clean up losers with
    ``suppress(asyncio.CancelledError)``; a cancellation delivered inside
    that suppress is swallowed, and a consumer that treats
    ``CancelledError`` as a cooperative job-cancel absorbs it by design.
    Either way the loop re-checks ``while not shutdown_event.is_set()``,
    sees it clear, and parks again forever: the worker never exits, and
    the original exception never surfaces because ``__aexit__`` never
    returns (observed as a 120 s+ hang with no traceback when a leader
    sweep hit a dead PG).

    Setting ``shutdown_event`` on the way out of a failing sibling closes
    that gap: the shutdown flag every loop already honours is raised, so
    the group drains promptly and the ExceptionGroup propagates. Only the
    failure path signals, a sibling that returns cleanly (e.g. the notify
    listener disabling itself and falling back to poll-based dispatch)
    must not bring the worker down.
    """

    async def _guarded(coro: Coroutine[Any, Any, None], *, may_return: bool) -> None:
        try:
            await coro
        except asyncio.CancelledError:
            # Normal cancellation (the group's own cancel logic): not a
            # crash, not a contract issue, and not counted, one real fault
            # cancelling N siblings must not report N+1 crashes.
            raise
        except BaseException:
            _sibling_crashes.add(1, {"loop": getattr(coro, "__qualname__", repr(coro))})
            # Stamp before shutdown_event.set(): both are synchronous, but
            # the stamp must be in place before the group's teardown starts
            # cancelling the consumer siblings, whose terminal routing reads
            # it (see _stamp_interrupt_origins).
            _stamp_interrupt_origins(deps)
            shutdown_event.set()
            raise
        if may_return:
            # may_return skips only the clean-return check; exceptions
            # above still set shutdown_event and count the crash.
            return
        shutdown_in_progress = (
            shutdown_event.is_set()
            or deps.shutdown_phase is not ShutdownPhase.NONE
            or deps.producer_stop_event.is_set()
        )
        if not shutdown_in_progress:
            msg = (
                f"sibling {getattr(coro, '__qualname__', repr(coro))} returned "
                "cleanly while no shutdown was in progress"
            )
            # Why the log is unconditional: watchdog_enabled=False gates the
            # enforcement below, not the signal. Without this record a
            # clean-returned sibling leaves the worker running half-staffed
            # with no log, no metric, no signal: exactly the silence the
            # detector exists to prevent, one switch earlier.
            _startup_log.error(
                "sibling-returned-unexpectedly",
                kind="sibling_returned_unexpectedly",
                sibling=msg,
            )
            _settings = getattr(deps, "settings", None)
            if getattr(_settings, "watchdog_enabled", True):
                shutdown_event.set()
                raise RuntimeError(msg)

    def _spawn(
        coro: Coroutine[Any, Any, None],
        *,
        may_return: bool = False,
        **kwargs: Any,
    ) -> asyncio.Task[None]:
        return tg.create_task(_guarded(coro, may_return=may_return), **kwargs)

    return _spawn


def _worker_reload_schedule(deps: WorkerDeps) -> ReloadSchedule:
    """The cadence every factory-backed resource on *deps* is rebuilt on.

    ``settings.reload_interval`` when the operator set one; otherwise
    derived from the leases the factories were granted when the pools were
    built (each factory declares the :class:`~taskq.auth.ReloadSchedule` it
    records on, read back with :func:`~taskq.auth.reload_schedule_of`).
    The role factories built by :func:`taskq.auth.build_worker_connections`
    share one schedule; a hand-assembled ``WorkerConnections`` may carry
    one per factory, so the schedules are composed and the shortest lease
    across them wins. Live: a lease recorded on a later rebuild is seen
    through the composite.

    One unanimous declaration is adopted directly when the worker setting
    does not conflict, preserving either its legacy configured interval or
    its lease cap. Several declarations compose on the tightest configured
    interval any of them carries; an unconfigured declaration never erases
    another's cadence. When any declaration is capped, the composite stays
    capped so its active leases can still tighten that interval. An explicit
    ``settings.reload_interval`` that matches every declared schedule's
    configured interval composes without overriding; a conflicting one stays
    the operator's override, wrapping every declaration so a capped one stops
    capping and each discarded ceiling is warned about
    (:func:`taskq.auth.override_reload_schedule`).
    """
    declared: dict[int, ReloadSchedule] = {}
    for factory in (
        deps.dispatcher_pool_factory,
        deps.heartbeat_pool_factory,
        deps.worker_pool_factory,
        deps.slot_pool_factory,
        deps.notify_conn_factory,
        deps.leader_conn_factory,
    ):
        schedule = reload_schedule_of(factory) if factory is not None else None
        if schedule is not None:
            declared.setdefault(id(schedule), schedule)
    schedules = tuple(declared.values())
    override = deps.settings.reload_interval
    if len(schedules) == 1:
        schedule = schedules[0]
        if override is None or schedule.configured == override:
            return schedule
    if override is None:
        configured = [
            schedule.configured for schedule in schedules if schedule.configured is not None
        ]
        return ReloadSchedule(
            configured=min(configured) if configured else None,
            sources=schedules,
            cap_by_lease=any(schedule.cap_by_lease for schedule in schedules),
        )
    if schedules and all(schedule.configured == override for schedule in schedules):
        return ReloadSchedule(
            configured=override,
            sources=schedules,
            cap_by_lease=any(schedule.cap_by_lease for schedule in schedules),
        )
    return override_reload_schedule(schedules, override, role="worker")


async def _reload_coordinator_loop(
    deps: WorkerDeps,
    shutdown: asyncio.Event,
    *,
    loop_scope: LoopScope | None = None,
    refresh_worker_pool_di: bool = False,
    refresh_redis_client_di: bool = False,
) -> None:
    """Trigger credential hot-reload on SIGHUP, on a timer, or on request.

    Runs as a sibling task in the worker's ``TaskGroup``. Reloads are
    triggered by ``deps.reload_event`` (set by the SIGHUP handler or by
    :meth:`~taskq.worker.deps.WorkerDeps.request_reload`) and by a periodic
    timer on the worker's :class:`~taskq.auth.ReloadSchedule` ,
    ``settings.reload_interval`` when set, otherwise the cadence derived
    from the shortest lease any factory-backed pool or connection was
    granted (half its TTL), and no timer when neither is known, the
    rotation path for platforms without SIGHUP and for hands-off
    scheduled rotation. Each trigger calls
    :func:`~taskq.worker.deps.reload_credentials` to hot-swap every
    factory-backed pool / connection / Redis client with freshly-built
    replacements.

    Semantics:

    * The timer is re-armed whenever the schedule's leases change, not just
      after this loop's own reload: a notify health reconnect or a leader
      connection open records a lease out of band, and a wait already parked
      on the old interval would let that resource expire. A tighter interval
      pulls the parked deadline in, releasing every active lease disarms the
      timer, and an already-armed deadline is never postponed (any longer
      recovered cadence takes effect after the next reload); a change is not
      a reload request - the reconnect already rebuilt its own resource.
    * The event is cleared *before* each reload and never cleared after,
      so a SIGHUP arriving mid-reload, success or failure, is honored
      by exactly one follow-up reload. (Event coalescing: N signals
      during one reload produce one follow-up, not N.)
    * Reloads are skipped while shutdown orchestration is in progress
      (``deps.shutdown_phase`` is not NONE): churning pools on a draining
      worker is wasteful, and the leader watchdog could re-acquire
      leadership mid-shutdown.
    * A registered ``deps.reload_drain`` (the workflow deps' generation
      rotation) runs inside ``reload_credentials`` before any pool is swapped,
      so a superseded factory-created instance is released while the old pools
      are still open.
    * When the reload swapped the worker pool and the worker (not the
      user) registered ``asyncpg.Pool`` in DI, the LOOP-scope cache is
      refreshed so actors injected with ``db: asyncpg.Pool`` resolve the
      live pool instead of the drained one.
    * When the reload swapped the Redis client and the worker (not the
      user) registered ``redis.asyncio.Redis`` in DI, the LOOP-scope cache
      is refreshed so rate limiters and actors injected with
      ``redis.asyncio.Redis`` resolve the live client instead of the
      drained one.
    * A reload exception is logged and the worker continues, old
      resources are still live; the operator can SIGHUP again.
    """
    from taskq.worker.deps import reload_credentials

    schedule = _worker_reload_schedule(deps)
    if schedule.derived:
        _startup_log.info(
            "reload-interval-derived-from-lease",
            reload_interval=schedule.interval,
            lease_duration=schedule.lease_duration,
            configured_interval=schedule.configured,
            cap_by_lease=schedule.cap_by_lease,
            reason=(
                "TASKQ_RELOAD_INTERVAL is unset; pools pinned to an issued lease pair "
                "are rebuilt at half the shortest lease TTL the provider granted"
                if schedule.configured is None
                else "the lease-derived interval is below the configured reload interval; "
                "pools pinned to an issued lease pair are rebuilt at half the shortest "
                "active lease TTL"
            ),
        )

    timer_deadline: float | None = None
    reset_timer = True
    while not shutdown.is_set():
        # Re-read per wait: a lease granted shorter on a rebuild tightens the
        # cadence from the next wait on, and a notify reconnect or leader open
        # that records a lease out of band sets the change event below, which
        # re-arms this lap instead of reloading (it already rebuilt its own
        # resource) or waiting out an interval the change has superseded.
        with schedule.on_change() as lease_changed:
            interval = schedule.interval
            now = time.monotonic()
            if reset_timer:
                timer_deadline = None if interval is None else now + interval
                reset_timer = False
            elif interval is None:
                timer_deadline = None
            elif timer_deadline is None:
                timer_deadline = now + interval
            else:
                # Tightening pulls the deadline in; relaxing never postpones an
                # already-armed deadline so a transient shorter lease cannot
                # walk the reload past the serving lease's expiry. Any longer
                # recovered cadence applies after the next reload.
                timer_deadline = min(timer_deadline, now + interval)
            # Wait for a reload request, the interval timer, a lease change or
            # shutdown.
            reload_wait = asyncio.create_task(deps.reload_event.wait())
            shutdown_wait = asyncio.create_task(shutdown.wait())
            change_wait = asyncio.create_task(lease_changed.wait())
            waiters: list[
                asyncio.Task[Any]
            ] = [  # Why: heterogeneous task results (Event.wait → bool, sleep → None); results are never read, only completion matters.
                reload_wait,
                shutdown_wait,
                change_wait,
            ]
            timer: asyncio.Task[Any] | None = None
            if timer_deadline is not None:
                seconds = max(0.0, timer_deadline - now)
                timer = asyncio.create_task(asyncio.sleep(seconds))
                waiters.append(timer)
            try:
                done, _ = await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            finally:
                # cancel all the pending waiters first, then reap each through the
                # reaper helper. The one-per-lap cancel + bare suppress(await) let
                # the reaper's own concurrent cancellation die inside the suppress,
                # orphaning the remaining waiters —
                # the two leaked Event.wait tasks the guard caught. Our own cancel
                # propagates: after the bounded reap completes, never swallowed.
                pending = [t for t in waiters if not t.done()]
                for task in pending:
                    task.cancel()
                own: asyncio.CancelledError | None = None
                for task in pending:
                    try:
                        await reap_cancelled_child(task)
                    except asyncio.CancelledError as exc:
                        # the reaper re-raised our cancel: noted — the
                        # remaining children are reaped first.
                        own = exc
                if own is not None:
                    raise own

            if shutdown.is_set():
                return

            # A timer or a reload request reloads. The change event alone is a
            # re-arm only, so this lap re-reads the interval and waits again.
            reload_triggered = (
                reload_wait in done
                or deps.reload_event.is_set()
                or (timer is not None and timer in done)
            )
            if not reload_triggered:
                # A SIGHUP that raced the change leaves reload_event set and is
                # honored by the next lap; nothing is rebuilt here.
                continue

        # A reload starts a fresh cadence when it finishes. A change-only lap
        # with the same interval instead keeps the deadline armed above.
        reset_timer = True
        deps.reload_event.clear()

        if deps.shutdown_phase is not ShutdownPhase.NONE:
            _startup_log.info(
                "credentials-reload-skipped",
                reason="shutdown-in-progress",
                shutdown_phase=deps.shutdown_phase.name,
            )
            continue

        try:
            reloaded, _failed = await reload_credentials(
                deps, factory_timeout=deps.settings.reload_factory_timeout
            )
        except Exception:
            _startup_log.exception("credentials-reload-failed")
            continue

        if refresh_worker_pool_di and loop_scope is not None and "worker" in reloaded:
            # The worker pool was hot-swapped, refresh the di cache so
            # actors injected with db: asyncpg.Pool get the live pool, not
            # the one now draining in the background.
            try:
                loop_scope.replace_value(asyncpg.Pool, deps.worker_pool)
            except KeyError:
                # Unreachable via _main (bootstrap eagerly caches all loop
                # providers), but the kwarg contract permits an
                # un-bootstrapped loop_scope, a raise here would tear down
                # the worker's TaskGroup.
                _startup_log.warning("di-worker-pool-refresh-skipped", reason="not-cached")
            else:
                _startup_log.info("di-worker-pool-refreshed")

        if (
            refresh_redis_client_di
            and loop_scope is not None
            and "redis_client" in reloaded
            and deps.redis_client is not None
            and _redis_extra_installed()
        ):
            import redis.asyncio as redis_async

            try:
                loop_scope.replace_value(redis_async.Redis, deps.redis_client)
            except KeyError:
                _startup_log.warning("di-redis-client-refresh-skipped", reason="not-cached")
            else:
                _startup_log.info("di-redis-client-refreshed")


def _sigterm_teardown_guard(teardown: Callable[[], None]) -> None:
    """Run ``teardown`` with SIGTERM masked, then leave SIGTERM ignored.

    Why a mask: closing the event loop restores SIGTERM's *default*
    disposition. ``asyncio.Runner.close()`` ends in ``loop.close()``,
    whose ``remove_signal_handler(SIGTERM)`` writes SIG_DFL back, so every
    later step - the rest of the close, the worker's post-drain teardown,
    the interpreter's exit path and its thread joins - would run under a
    live SIG_DFL, and a supervisor's redundant stop signal in that window
    killed an already-drained worker with ``rc = -15``, erasing the
    drain's verdict. Setting ``SIG_IGN`` only *after* the close cannot
    close that window, because the close is what writes SIG_DFL back.
    Masking SIGTERM across the whole transition does: the disposition is
    rewritten to ``SIG_IGN`` while the signal is blocked, so a pending
    blocked SIGTERM is discarded by that write instead of delivered on
    unblock.

    Applies to dedicated worker process entrypoints only (whose next act
    after the worker returns is their own exit), never to a library
    caller that keeps running or forks children afterwards: an ignored
    disposition survives ``exec``, so a child spawned later would eat its
    own stop signals.

    Main thread only: the disposition is process-global and
    ``signal.signal`` raises off the main thread. The mask is per-thread,
    so this guard covers the main thread's close transition. A non-main
    caller cannot install the disposition, so only ``teardown`` runs there;
    no ``SIG_IGN`` fallback is possible. The mask is POSIX-only; without
    ``pthread_sigmask`` (Windows) the ``SIG_IGN`` install still lands,
    after the close rather than around it.
    """
    if threading.current_thread() is not threading.main_thread():
        teardown()
        return
    sigmask = getattr(signal, "pthread_sigmask", None)
    prev_mask = sigmask(signal.SIG_BLOCK, {signal.SIGTERM}) if sigmask is not None else None
    try:
        teardown()
    finally:
        try:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        finally:
            if sigmask is not None and prev_mask is not None:
                sigmask(signal.SIG_SETMASK, prev_mask)


def _run_worker_runner(coro: Coroutine[Any, Any, int], *, guard_sigterm: bool) -> int:
    """Drive a worker coroutine on a fresh loop the caller owns."""
    runner = asyncio.Runner()
    try:
        return runner.run(coro)
    finally:
        if guard_sigterm:
            _sigterm_teardown_guard(runner.close)
        else:
            runner.close()


def run_worker_to_exit(coro: Coroutine[Any, Any, int]) -> int:
    """Run a worker coroutine to completion, guarding SIGTERM to process exit.

    The dedicated-worker-process entrypoint shape, for entries that drive
    :func:`_main` (or another worker coroutine) directly instead of going
    through :func:`worker_main` - they bypass ``setup_logging`` on purpose
    and must keep doing so, and with it :func:`worker_main_async`'s whole
    ``configure_logging`` seam (``settings.log_level`` applied to
    ``logging.getLogger("taskq")``, ``set_events_level``, and the opt-out
    diagnostics): a direct entry owns its logging wiring itself. Same
    guard, same reason: see :func:`_sigterm_teardown_guard`. The caller's
    next act after this returns should be ``sys.exit`` of the returned code.
    """
    return _run_worker_runner(coro, guard_sigterm=True)


def worker_main(
    settings: WorkerSettings,
    *,
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None = None,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None,
    di_registry: ProviderRegistry | None = None,
    cron_registry: list[CronScheduleSpec] | None = None,
    connections: WorkerConnections | None = None,
    pg_credential_provider: PgCredentialProvider | None = None,
    rate_limit_registry: RateLimitRegistry | None = None,
    until_idle: bool = False,
    idle_settle_window: float | None = None,
    idle_poll_interval: float | None = None,
    idle_max_runtime: float | None = None,
    ignore_sigterm_on_exit: bool = False,
    configure_logging: bool = True,
) -> int:
    """Worker process entry point (synchronous).

    Thin wrapper: runs :func:`worker_main_async` under an ``asyncio.Runner``
    and returns its int result. Uses ``Runner`` (not ``asyncio.run``) for
    finer control over teardown.

    Because this function owns the loop, an application that must build
    loop-bound dependencies (asyncpg pools) before constructing its actors
    cannot use it - await :func:`worker_main_async` from its own coroutine
    instead. Both take the same parameters, except that ``worker_main_async``
    also takes ``ready_event``. This synchronous wrapper owns its loop and
    returns only after worker shutdown, so it has no live-loop readiness
    handoff to offer its caller.

    ``actor_registry`` is a mapping from short name to :class:`ActorRef`
    containing every ``@actor``-decorated handler this worker intends to
    run. Forwarded to :func:`_main` for the  bootstrap config sync.

    ``actor_fire_policies`` optionally supplies the declared fire policy per
    actor, for multi-role fleets where the maintenance leader may fire a
    schema-wide schedule for an actor another role registered. Build each
    entry with :func:`~taskq.project_actor_fire_policy`. Omit it to project
    the local ``actor_registry``; when supplied it is validated at boot and
    merged over the local projection (supplied entries win), without
    registering remote actors for dispatch or queue coverage. See
    :func:`_main` for the full precedence.

    ``connections`` replaces any subset of the connection roles TaskQ would
    otherwise build from the DSNs; see
    :class:`~taskq.connections.WorkerConnections`. A pre-constructed pool,
    connection or Redis client is caller-owned and never closed. A
    factory-built role is TaskQ-owned, and so is the credential provider that
    factory declares: the worker closes every provider declared on
    ``connections``' factories once, after every resource built through it,
    on every exit once ``open_worker_deps`` attempts entry (including
    preflight refusal) and when the bootstrap guards refuse startup.
    One provider therefore serves exactly one worker run: do not share a
    ``WorkerConnections`` provider with a :class:`taskq.TaskQ` client (which
    keeps providers caller-owned unless
    ``close_pg_provider`` / ``close_redis_provider`` opts in) or with a
    second worker run.

    ``pg_credential_provider`` is the resolved Postgres credential
    provider for the worker-internal per-slot transaction pool (see
    :func:`_main`). Omit it and the worker adopts the one provider
    ``connections``' Postgres role factories declare - the shape a
    :func:`taskq.auth.build_worker_connections` result has - so passing the
    same provider twice is no longer necessary. Pass it explicitly to
    override what ``connections`` declares; ``None`` with no unanimous
    provider on ``connections`` authenticates the slot pool from the
    direct DSN. Once the worker attempts the provider-backed slot-pool open,
    it closes the explicit provider after the pool or during a failed open's
    unwind; an instance the ``connections`` factories also declare is closed
    once with that set instead. When the per-slot path never activates the
    worker attempts nothing through it, so it stays caller-owned.

    ``di_registry`` is an optional pre-configured :class:`ProviderRegistry`
    containing application-specific provider registrations (database pools,
    HTTP clients, etc.).  When supplied, the worker uses it instead of
    creating a fresh registry, callers must not call ``validate()`` before
    passing it here; the worker calls ``validate()`` as part of its bootstrap
    sequence.  ``WorkerSettings`` and ``Clock`` are registered automatically
    if not already present.

    ``rate_limit_registry`` is an optional owned :class:`RateLimitRegistry`
    for this worker (e.g. one instance per process in a multi-process
    deployment).  When ``None``, resolution falls back to a
    ``RateLimitRegistry`` value provider at ``Scope.LOOP`` in
    ``di_registry``, then to the module singleton, import-time
    ``.register()`` on the singleton keeps working exactly as before.
    Co-present with a ``RateLimitRegistry`` provider in ``di_registry``
    this raises ``TypeError`` (ambiguous, bootstrap and dispatch would
    diverge); pass one or the other.
    Forwarded to :func:`_main`.

    ``cron_registry`` is an optional list of :class:`CronScheduleSpec`
    objects to auto-register at startup.  When ``None`` (the default),
    ``get_registered_crons()`` is used instead, schedules declared via
    the ``cron()`` helper are auto-discovered.  When an explicit list
    is passed (even empty ``[]``), only those schedules are registered;
    decorator-registered schedules are skipped.  The database
    ``(actor, name)`` UNIQUE constraint prevents duplicates on both
    registration branches, so concurrent worker replicas can safely race:

    * **Default (``definition_owner="operator"``):** startup registration
      is **create-only, skip-on-conflict** via ``backend.create_schedule``
      inside ``try/except asyncpg.UniqueViolationError``. Existing
      definitions are left untouched, structural drift emits
      ``cron-schedule-drift``, and stale auto-disables are reverted for
      ``owner="code", enabled=True`` specs. Apply definition updates via
      ``TaskQ.update_schedule(...)`` (or delete and recreate), or opt into
      ``definition_owner="code"``.
    * **Opt-in (``definition_owner="code"``):** startup registration calls
      :meth:`Backend.converge_schedule` to atomically insert or converge
      definition columns (``cron_expr``, ``timezone``, ``dst_strategy``,
      ``overlap``, ``payload_factory``, ``identity_key``, and
      ``metadata["static_payload"]``), recomputing ``next_fire_at`` only when
      timing changed while preserving
      ``enabled``, ``disabled_by``, failure counters, and unrelated metadata
      keys. Existing rows emit ``cron-schedule-converged``, skip drift
      warnings, and run stale auto-disable recovery when
      ``owner="code", enabled=True``.

    ``until_idle`` enables drain mode (see :func:`_main` for details).
    ``idle_settle_window``, ``idle_poll_interval``, and
    ``idle_max_runtime`` override the corresponding settings when
    ``until_idle`` is True; they are ignored otherwise.

    ``ignore_sigterm_on_exit`` selects the caller's contract. Left
    ``False`` (the default, and the only correct value for a library
    caller) the host's SIGTERM disposition and signal mask come back
    exactly as they were found. A *dedicated worker process entrypoint* -
    one whose next act after this returns is its own death, at most
    flushing a profile or closing a caller-owned pool first - passes
    ``True``: SIGTERM is then masked across the loop's teardown, ignored
    once the loop is closed, and unblocked, so a supervisor's redundant
    stop signal cannot kill an already-drained process and erase the
    drain's verdict with ``rc = -15``. Never pass ``True`` from a caller
    that keeps running or forks children afterwards: an ignored
    disposition survives ``exec``, so such a child would ignore its own
    SIGTERM.

    ``configure_logging`` defaults to ``True``, calling
    :func:`~taskq.obs.setup_logging` with ``settings.log_level``,
    ``settings.log_format``, and ``settings.log_events_level``. Pass
    ``False`` when the embedding host already owns ``structlog`` and stdlib
    root handlers: TaskQ skips ``setup_logging()`` completely (leaving
    ``structlog`` configuration, ``logging.root.handlers``,
    ``logging.root.level``, and :func:`~taskq.obs.is_logging_configured`
    untouched) and applies ``settings.log_events_level`` via
    :func:`~taskq.obs.set_events_level` and ``settings.log_level`` on
    ``logging.getLogger("taskq")`` only (``WorkerSettings`` remains
    authoritative for both, including defaults).

    For ``log_events_level`` to reach the host chain, (a)
    ``taskq.obs.events_level_filter`` must be in the configured processors
    (see :func:`~taskq.obs.install_events_level_filter`) and (b) TaskQ
    logger names must resolve before the filter runs —
    ``structlog.stdlib.LoggerFactory()`` loggers carry ``.name``, but
    ``PrintLoggerFactory`` / ``WriteLoggerFactory`` loggers do not, so the
    filter fails open for them unless an earlier processor sets
    ``event_dict["logger"]`` / ``event_dict["logger_name"]``. With
    ``log_events_level`` at ``"warning"`` / ``"off"`` and either
    precondition unmet, a one-line warning carrying the token
    ``"events-level-filter-not-installed"`` or
    ``"events-level-filter-unnamed-logger-factory"`` is emitted on
    ``logging.getLogger("taskq")`` before ``settings.log_level`` applies, so
    a configured ``TASKQ_LOG_LEVEL=ERROR`` cannot swallow it.

    Hosts using ``structlog.make_filtering_bound_logger(min_level)`` own
    their static wrapper floor (which runs before stdlib levels are
    consulted). Opting-out hosts also own exception redaction: processors
    cannot close the stdlib ``LogRecord.exc_info`` channel
    (``logging.Logger.exception()`` attaches the live triple after the
    chain runs, and vendor handlers read it directly), so pair
    ``wrapper_class=taskq.obs.ExcInfoSafeBoundLogger`` with a processor
    rendering ``event_dict.pop("exc_info", None)`` through
    :func:`~taskq.obs.safe_exception_parts` — or clear/scrub both
    ``record.exc_info`` and ``record.exc_text`` in a handler-side
    ``logging.Filter`` when the wrapper cannot be swapped (an earlier handler
    may already have cached the raw formatted traceback on ``exc_text``) —
    reusing :func:`~taskq.obs.render_exception`,
    :func:`~taskq.obs.safe_exception_message`, and
    :func:`~taskq.obs.redact_payload` for explicit exception/payload fields.

    Returns the exit code from :func:`_main`, 0 on clean shutdown,
    3 if any jobs failed in drain mode, 4 if ``idle_max_runtime`` was
    exceeded.
    """
    return _run_worker_runner(
        worker_main_async(
            settings,
            actor_registry=actor_registry,
            actor_fire_policies=actor_fire_policies,
            di_registry=di_registry,
            connections=connections,
            cron_registry=cron_registry,
            pg_credential_provider=pg_credential_provider,
            rate_limit_registry=rate_limit_registry,
            until_idle=until_idle,
            idle_settle_window=idle_settle_window,
            idle_poll_interval=idle_poll_interval,
            idle_max_runtime=idle_max_runtime,
            # The Runner this function owns is where the teardown happens,
            # so its close is what carries the guard (see the helper).
            ignore_sigterm_on_exit=False,
            configure_logging=configure_logging,
        ),
        guard_sigterm=ignore_sigterm_on_exit,
    )


def _warn_when_events_level_filter_cannot_apply() -> None:
    """Warn on the logging opt-out path when the events-level filter cannot apply.

    Two preconditions must hold for ``TASKQ_LOG_EVENTS_LEVEL`` to reach a
    host-owned chain: ``taskq.obs.events_level_filter`` must be in the
    configured processor list, and TaskQ's logger names (``"taskq"`` /
    ``"taskq.*"``) must resolve before the filter runs. Both checks are
    read-only against ``structlog.get_config()`` — the opt-out contract never
    mutates the host's chain — and the diagnostics ride stdlib
    ``logging.getLogger("taskq")``, which reaches the host's own handlers
    whatever ``logger_factory`` or renderer it configured.
    """
    config: dict[str, object] = structlog.get_config()
    processors: object = config.get("processors")
    if not isinstance(processors, Sequence) or events_level_filter not in processors:
        logging.getLogger("taskq").warning(
            "events-level-filter-not-installed: log_events_level=%s but "
            "taskq.obs.events_level_filter was not found in the configured "
            "structlog processor chain, so classified event lines keep "
            "emitting; add taskq.obs.events_level_filter to the chain or "
            "call taskq.obs.install_events_level_filter()",
            get_events_level(),
        )
    factory: object = config.get("logger_factory")
    if isinstance(factory, (structlog.PrintLoggerFactory, structlog.WriteLoggerFactory)):
        logging.getLogger("taskq").warning(
            "events-level-filter-unnamed-logger-factory: the configured "
            "logger_factory (%s) produces loggers without a .name attribute, "
            "so taskq.obs.events_level_filter cannot verify the taskq logger "
            "namespace and fails open (classified events keep emitting); use "
            "structlog.stdlib.LoggerFactory() or an earlier processor that "
            "sets event_dict['logger'] / event_dict['logger_name']",
            type(factory).__name__,
        )


async def worker_main_async(
    settings: WorkerSettings,
    *,
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None = None,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None,
    di_registry: ProviderRegistry | None = None,
    cron_registry: list[CronScheduleSpec] | None = None,
    connections: WorkerConnections | None = None,
    pg_credential_provider: PgCredentialProvider | None = None,
    rate_limit_registry: RateLimitRegistry | None = None,
    until_idle: bool = False,
    idle_settle_window: float | None = None,
    idle_poll_interval: float | None = None,
    idle_max_runtime: float | None = None,
    ignore_sigterm_on_exit: bool = False,
    configure_logging: bool = True,
    ready_event: asyncio.Event | None = None,
) -> int:
    """Run a worker to completion on the **caller's** event loop.

    Same parameters (plus ``ready_event``, documented below), same semantics
    and same exit codes as :func:`worker_main` - which is now the thin
    synchronous wrapper that drives this coroutine under its own
    ``asyncio.Runner``. See :func:`worker_main` for what each parameter means.

    Why this exists as public API: ``worker_main`` owns the loop, and
    asyncpg pools are **loop-bound**. An application whose actors are
    closures over its own dependencies has to build those dependencies
    (pools, HTTP clients) on the loop the worker will run on, *before* the
    actor registry is constructed - and there is no hook in ``worker_main``
    to do that. Pre-creating a pool in a throwaway loop and handing it to
    ``worker_main``'s Runner is not an option: the pool would belong to a
    dead loop. Awaiting this from inside the caller's own coroutine puts
    dependency construction, actor construction, and the worker on one
    loop::

        async def main() -> int:
            pool = await asyncpg.create_pool(dsn)          # this loop
            registry = build_actors(pool)                  # closures over it
            try:
                return await worker_main_async(settings, actor_registry=registry)
            finally:
                await pool.close()

        raise SystemExit(asyncio.run(main()))

    Signal handling, logging setup and cron auto-discovery are identical to
    :func:`worker_main`; nothing about running here changes the worker's
    behaviour. The caller owns whatever it built, and the resources TaskQ
    built through ``connections`` stay TaskQ's to close - including every
    credential provider declared on a ``connections`` factory, which closes
    once on every exit once ``open_worker_deps`` attempts entry (including
    preflight refusal) and when the bootstrap guards refuse startup. A provider
    therefore serves exactly one worker run (see :func:`worker_main`'s
    ``connections`` paragraph).

    ``ignore_sigterm_on_exit`` follows :func:`worker_main`'s contract with
    one difference that matters here: the loop belongs to the caller, so
    the guard covers the worker's own handover back to it - SIGTERM is
    masked, this loop's own SIGTERM handler is removed (so the caller's
    later ``loop.close()`` cannot rewrite the disposition), the
    disposition is set to ``SIG_IGN``, and the mask is restored. The
    caller's post-worker work - closing a pool, dumping a profile,
    exiting - then runs with SIGTERM ignored. Use it only when that
    remaining work is bounded teardown and exit, never when the process
    keeps running or forks children afterwards.

    ``configure_logging`` follows :func:`worker_main`'s exact contract:
    ``True`` (default) calls :func:`~taskq.obs.setup_logging`; ``False``
    preserves the host's ``structlog`` and root-handler configuration while
    applying ``settings.log_events_level`` and setting
    ``logging.getLogger("taskq")`` to ``settings.log_level`` — including the
    filter-precondition warnings and the exception-redaction ownership
    :func:`worker_main` documents for the opt-out path.

    ``ready_event`` is this entrypoint's alone. ``worker_main`` has no
    equivalent because it owns its loop and returns only once the worker is
    done, leaving no live-loop readiness handoff for its caller. Pass one when
    you launch the worker as a background task on your
    own loop and need a deterministic signal to act on — typically an
    integration harness that enqueues work, or an app that starts its worker
    alongside its own server::

        async def main() -> int:
            ready = asyncio.Event()
            worker = asyncio.create_task(
                worker_main_async(settings, actor_registry=registry, ready_event=ready)
            )
            ready_waiter = asyncio.create_task(ready.wait())
            try:
                done, _ = await asyncio.wait(
                    {ready_waiter, worker},
                    timeout=30.0,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    raise TimeoutError("worker readiness timed out after 30 seconds")
                if not ready.is_set():
                    # Startup failed before the live loop: the worker task
                    # carries the real cause, the event stays unset forever.
                    worker.result()
                    raise AssertionError("the worker exited before readiness")
                if worker in done:
                    # A clean until_idle exit is not a failed boot, but this
                    # caller cannot run its workload against a stopped worker.
                    worker.result()
                    raise AssertionError("the worker exited before the workload")
                # Bootstrap finished: registration, listener startup and
                # sibling spawning are complete, so enqueue real work.
                await run_my_workload()
            finally:
                ready_waiter.cancel()
                worker.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await ready_waiter
                with contextlib.suppress(asyncio.CancelledError):
                    await worker
            return 0

    The entrypoint clears the event before any bootstrap work, so one event
    can be reused across worker restarts. The clear lands when the worker task
    first runs, so create that task before anything waits on the event (as
    above): a waiter built earlier, or a bare ``await ready.wait()``, still
    returns on the previous run's stale signal. It is then raised once,
    synchronously, after all required bootstrap work (pools, worker
    registration, actor/queue capacity sync, rate-limit and reservation sync,
    cron convergence, isolated process-pool warm-up, and health/metrics
    listener startup when health is enabled) and after every long-lived
    sibling task has been spawned. It does **not** mean the
    first heartbeat has landed or that probes answer ``200``: ``/ready``
    follows the worker's own readiness checks, so a fresh worker can report
    not-ready for a beat after
    this event. A startup that raises before the live loop never raises the
    event, which is why the ``FIRST_COMPLETED`` wait above watches the
    worker task as well as the event: a failed boot must surface its
    exception immediately instead of parking until the timeout.
    """
    if ready_event is not None:
        # A reused event belongs to this boot, not the previous worker run.
        ready_event.clear()

    from taskq.scheduler import get_registered_crons

    schedule_specs = cron_registry if cron_registry is not None else get_registered_crons()
    if configure_logging:
        setup_logging(
            level=settings.log_level,
            log_format=settings.log_format,
            events_level=settings.log_events_level,
        )
    else:
        set_events_level(settings.log_events_level)
        if get_events_level() in ("warning", "off"):
            _warn_when_events_level_filter_cannot_apply()
        logging.getLogger("taskq").setLevel(settings.log_level)
    try:
        return await _main(
            settings,
            actor_registry=actor_registry,
            actor_fire_policies=actor_fire_policies,
            _registry=di_registry,
            _cron_registry=schedule_specs,
            connections=connections,
            pg_credential_provider=pg_credential_provider,
            rate_limit_registry=rate_limit_registry,
            until_idle=until_idle,
            idle_settle_window=idle_settle_window,
            idle_poll_interval=idle_poll_interval,
            idle_max_runtime=idle_max_runtime,
            ready_event=ready_event,
        )
    finally:
        if ignore_sigterm_on_exit:
            running_loop = asyncio.get_running_loop()

            def _remove_sigterm_handler() -> None:
                # The caller owns this loop and will close it: a handler still
                # registered here is reset to SIG_DFL by that close, over the
                # guard's SIG_IGN. Windows loops do not implement signal
                # handlers; the normal installer treats that as optional, so
                # the exit guard must still reach its SIG_IGN fallback.
                with contextlib.suppress(NotImplementedError):
                    running_loop.remove_signal_handler(signal.SIGTERM)

            _sigterm_teardown_guard(_remove_sigterm_handler)
