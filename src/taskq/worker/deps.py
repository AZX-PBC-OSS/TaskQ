"""Worker dependencies: pools, dedicated connections, and lifecycle.

``open_worker_deps`` is an async context manager that constructs the three
asyncpg pools and two dedicated connections, returning a fully-wired
:class:`WorkerDeps` struct.  Startup order and LIFO teardown follow the
AsyncExitStack pattern.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

import asyncpg
import structlog

from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    PUBLISH_DRAIN_TIMEOUT_SECS,
    close_conn_bounded,
    close_pool_bounded,
    close_provider_bounded,
    close_redis_bounded,
)
from taskq._dsn import dsn_host as _dsn_host
from taskq._forkguard import guarded_connection_class
from taskq.auth import (
    credential_provider_of,
    dedup_providers_by_identity,
    release_active_lease,
    rollback_unpublished_lease,
    with_lease_slot,
)
from taskq.backend._pg_capabilities import (
    PgCapabilities,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.connections import (
    DEFAULT_PG_CONNECT_TIMEOUT,
    ConnFactory,
    PoolFactory,
    RedisFactory,
    WorkerConnections,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage] # Why: the one implementation of the bounded pool checkout (release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises); a local copy would drift from the discipline it documents.
    direct_tls_kwargs,
    dispatch_connection_class,
    dispatcher_command_timeout_secs,
    force_custom_plan,
    keepalive_conn,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    role_reaches_pooler,
    statement_cache_kwargs,
)
from taskq.constants import wake_channel
from taskq.obs import (
    clear_pool_occupancy_source,
    clear_slot_pool_occupancy_source,
    get_logger,
    set_pool_occupancy_source,
    set_slot_pool_occupancy_source,
)
from taskq.progress._buffer import _ProgressBuffer
from taskq.ratelimit._dependency_guards import pg_infra_exceptions
from taskq.settings import WorkerSettings
from taskq.worker._stall_tally import LoopIdleWindow, StallAttributionTally
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.budget import compute_connection_budget
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.shutdown import ShutdownPhase

if TYPE_CHECKING:
    import redis.asyncio as redis_async

    from taskq.worker._isolate import IsolatedProcessPool

__all__ = [
    "POOL_INFRA_EXCEPTIONS",
    "JobDmlWindow",
    "LeaderFlag",
    "LeaderReloadFn",
    "ReloadGate",
    "WorkerDeps",
    "_track_detached_body",
    "apply_keepalive_to_conn",
    "connection_credential_providers",
    "open_dedicated_conn",
    "open_worker_deps",
    "pg_pool_role_factories",
    "pg_role_factories",
    "reload_credentials",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

POOL_INFRA_EXCEPTIONS: tuple[type[BaseException], ...] = pg_infra_exceptions()
"""What a bounded pool operation failing for infrastructure reasons
raises, the shared classification for every direct-DSN acquire site:
the dispatch slot acquire and both readiness pings. Derived from
:func:`taskq.ratelimit._dependency_guards.pg_infra_exceptions` — the
single source every store-infrastructure family builds on — so this
tuple and the rate-limit dependency family cannot drift apart when a
new asyncpg error class is classified. The dispatch acquire
runs no queries, so any PostgresError there is connect-time
infrastructure, an acquire that must OPEN a fresh connection (a holder
reconnect after a drop, idle-expiry, or terminate) surfaces server-side
refusals as coded errors (InvalidPasswordError on a revoked static
credential, AdminShutdownError, CannotConnectNowError) that are not
PostgresConnectionError subclasses, and never a job outcome. The pings
apply the family to their whole bounded body, the acquire plus a fixed
literal ``SELECT 1``, a query with no caller input, so any PostgresError
from it is server-side infrastructure; readiness fails closed for every
member either way, and the dispatch acquire's own per-occurrence cause
is logged at its raise site.
"""

# Hold references to background drain tasks so they are not garbage-collected
# before completing. Cleared as each task finishes via done-callbacks.
_drain_tasks: set[asyncio.Task[None]] = set()

# TCP keepalive is applied by ``connections.keepalive_conn``; the three
# option values (30 s idle, 5 s interval, 3 probes) live there, beside the
# setsockopt calls, so a dedicated connection and a pooled one cannot drift.

# No ``server_settings=`` on any TaskQ-built pool, deliberately. asyncpg
# rides every ``server_settings`` entry in the startup packet, and a pooler
# that rejects unknown startup parameters (PgBouncer: "unsupported startup
# parameter: jit") fails the connect: with a single TASKQ_PG_DSN pointed
# at the pooler, every TaskQ-built boot connection dies there. A
# ``jit = off`` guard is available server-side without the pooler hazard:
# ``alter role ... set jit = off`` or ``?options=-c jit=off`` on the DSN
# (docs/guides/ops.md §"Database performance knobs"), and a per-claim
# ``SET LOCAL jit = off`` is structurally unavailable: the claim runs in
# autocommit (one atomic UPDATE ... RETURNING), so there is no transaction
# for a SET LOCAL to scope to. The measured win never needed the guard
# anyway: the dispatch statement's estimate cascade is fixed at the source
# (the depth oracle passes with jit enabled on a plain connection), and
# that oracle
# (tests/test_dispatch_backlog_depth_bound.py) keeps re-proving it. The
# slot pool's inherited ``search_path``/``role`` (worker/_bootstrap.py) are
# the deliberate exception: they are session state a loop-scope connection
# declared, must survive the release-time ``reset all`` (which
# startup-packet values do; a post-connect ``set`` does not), and ride the
# direct DSN only. A direct dispatcher pins plan_cache_mode at connect and
# in the same batch as each release reset: no startup packet and no added
# statement or round trip in the claim round. A dispatcher behind a
# transaction pooler uses the ordinary reset class and leaves the claim below
# asyncpg's cacheable cap, so it stays unnamed and custom-planned without
# relying on session state across a server-connection remap.

# ── Transaction-mode pooler hygiene (TASKQ_PG_IS_POOLED) ───────────────
#
# A worker whose DSN(s) route through a transaction-mode pooler (PgBouncer
# pool_mode=transaction) cannot keep asyncpg's per-connection prepared-
# statement cache: the pooler remaps server connections between statements,
# and a name cached on one lands on another where it was never prepared
# (SQLSTATE 26000 InvalidSQLStatementNameError, or 42P05
# DuplicatePreparedStatementError on the re-Prepare). Two consequences,
# both gated on the operator's TASKQ_PG_IS_POOLED declaration - a pooler
# speaks plain Postgres on the wire, so no client can detect it:
#
# 1. Every pool TaskQ builds passes statement_cache_size=0 and
#    max_cached_statement_lifetime=0 instead of the tuned pair: the
#    override lives in taskq.connections.statement_cache_kwargs, which is
#    the single resolver every TaskQ-built pool's create_pool call reads
#    through (the dispatcher, heartbeat, and worker role pools below, the
#    per-slot pool, the client pool, the admin UI pool). Bring-your-own
#    pools keep their own kwargs (the caller-owned doctrine).
# 2. The producer loop classifies the pooler-remap statement errors as
#    transient (taskq.worker._transient.is_transient_pg_error, pooled=...),
#    so a remap storm degrades a dispatch round to a warning and a retry
#    next tick instead of a loud dispatch-batch-error per tick.
#
# Both halves are belt-and-suspenders for each other: the hygiene makes
# the error impossible on TaskQ-built pools, and the classification covers
# shapes the hygiene cannot reach (a caller-owned pool behind a pooler
# that TaskQ was never able to re-kwarg). Leave the knob False when every
# DSN reaches Postgres directly - the tuned cache is the better default
# there, and 26000 stays a loud bug.


def apply_keepalive_to_conn(conn: asyncpg.Connection, *, label: str) -> bool:
    """Set TCP keepalive on an established connection's socket.

    Split out from :func:`open_dedicated_conn` so factory-built dedicated
    connections (credential-provider ``ConnFactory`` results) get the same
    keepalive policy as DSN-built ones, the worker owns this policy, not
    the user's factory. Returns True when keepalive was applied.

    The socket work lives in :func:`taskq.connections.keepalive_conn`:
    pools apply the same policy through their per-connection ``init`` hook
    (:func:`taskq.connections.pool_connection_init`), and one
    implementation is what keeps a pooled connection and a dedicated one
    from disagreeing about which options a connection carries.
    """
    return keepalive_conn(conn, label=label)


async def open_dedicated_conn(
    dsn: str,
    *,
    label: str,
    apply_keepalive: bool = True,
    command_timeout: float | None = None,
    connect_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
    direct_tls: bool = False,
) -> asyncpg.Connection:
    """Open a dedicated (non-pooled) asyncpg connection.

    If ``apply_keepalive`` is True, sets TCP keepalive
    on the underlying socket after the connection is established.
    If ``command_timeout`` is set, applies it so a stalled PG cannot
    hang the caller indefinitely. ``connect_timeout`` bounds the per-host
    TCP/TLS handshake independently (``TASKQ_PG_CONNECT_TIMEOUT``); a
    black-holed endpoint must not cost asyncpg's 60 s default per host
    just because the caller has no per-query bound. ``direct_tls`` opts
    into PostgreSQL direct TLS and validates the DSN's sslmode; disabled
    it adds no keyword.
    """
    tls_kwargs = direct_tls_kwargs(direct_tls, dsn=dsn)
    if command_timeout is not None:
        conn = await asyncpg.connect(
            dsn,
            command_timeout=command_timeout,
            timeout=connect_timeout,
            connection_class=guarded_connection_class(),
            **tls_kwargs,
        )
    else:
        conn = await asyncpg.connect(
            dsn,
            timeout=connect_timeout,
            connection_class=guarded_connection_class(),
            **tls_kwargs,
        )
    applied = apply_keepalive_to_conn(conn, label=label) if apply_keepalive else False
    logger.info(
        "dedicated-connection-opened",
        label=label,
        host=_dsn_host(dsn),
        keepalive=applied,
        **(
            {}
            if applied
            else {"reason": "disabled" if not apply_keepalive else "socket-not-available"}
        ),
    )
    return conn


@dataclass(slots=True, frozen=True)
class LeaderTerm:
    """One period of maintenance leadership, fenced and locally time-boxed.

    ``elected_at`` is the server clock instant the lease row was written
    with; it is the fence token every renewal and the resign carry, so a
    statement issued after a takeover cannot touch the successor's row.

    ``trusted_until`` is on this process's monotonic clock and is always
    earlier than the server's ``expires_at`` for the same attempt: it is
    measured from *before* the round trip and is one margin shorter, so
    this process stops acting as leader strictly before any peer may
    legally take over. Clock offset between the two machines is
    irrelevant, each side measures a duration from its own instant.
    """

    elected_at: datetime
    trusted_until: float
    takeover_recovery_secs: float = 0.0
    """Observed pre-promotion cron-recovery duration for this term.

    The retention loops add this actual delay to their failover catch-up
    window. A fresh term defaults to zero; renewal preserves the value.
    """


_ACTIVE_POOL_CLAIM: ContextVar[tuple[ReloadGate, object] | None] = ContextVar(
    "taskq_active_pool_claim", default=None
)
"""The workflow claim whose deadline enforcement may detach a body task.

Tasks created inside the claim inherit this context, but registration happens
synchronously at the detachment site, before the enclosing claim can release.
Vanilla actors and direct runners have no active gate and pay no cost.
"""


class ReloadGate:
    """Coordinates a worker's credential reload with the claims executing on
    the role pools it swaps.

    A claim holds the POOL it was admitted with for its whole execution; the
    reload, before CLOSING an old pool, waits (bounded) for that pool's claims
    to finish. The hold is on the pool object, so it is independent of the deps
    generation and of whether anything rotates at all — a claim admitted while
    a reload is draining keeps its own pool open until it ends (or the bound
    expires), which is what stops a reload from closing a pool under work it
    never counted.

    The read-and-hold in :meth:`claim` is one suspension-free step, so a claim
    can never read a pool the reload has already swapped away. :meth:`hold`
    exposes the same synchronous refcount to callers that guard an individual
    wire operation on a connection the reload rotates in place.
    """

    def __init__(self) -> None:
        self._held: dict[object, int] = {}
        self._quiet: dict[object, asyncio.Event] = {}

    @contextmanager
    def hold[T](self, resource: T) -> Generator[T]:
        """Hold *resource* across one synchronous or awaited operation.

        The increment happens on entry with no suspension point, so a caller
        that reads the resource and immediately enters this context can never
        be overtaken by the reload that swaps it away.
        """
        self._held[resource] = self._held.get(resource, 0) + 1
        try:
            yield resource
        finally:
            self._release(resource)

    @asynccontextmanager
    async def claim(self, pool: object) -> AsyncGenerator[object, None]:
        """Hold *pool* for one claim's lifetime, answering the held pool.

        Callers read the current pool as this call's argument (see the class
        docstring); the answer is the exact object held, so the claim cannot
        mix a later read with an earlier hold.

        ``_quiet`` is left alone on entry: an event lives there only while the
        pool has holders, and a waiter parked on it must keep waiting for THIS
        claim too (the release that empties the pool sets it).
        """
        with self.hold(pool):
            token = _ACTIVE_POOL_CLAIM.set((self, pool))
            try:
                yield pool
            finally:
                _ACTIVE_POOL_CLAIM.reset(token)

    def _release(self, pool: object) -> None:
        remaining = self._held.get(pool, 0) - 1
        if remaining > 0:
            self._held[pool] = remaining
        else:
            self._held.pop(pool, None)
            settled = self._quiet.pop(pool, None)
            if settled is not None:
                settled.set()

    def _track(self, pool: object, task: asyncio.Task[object]) -> None:
        """Keep *pool* held until a detached body task finishes."""
        self._held[pool] = self._held.get(pool, 0) + 1
        task.add_done_callback(lambda _done: self._release(pool))

    async def await_quiet(self, pool: object, *, drain_timeout: float) -> bool:
        """Wait for *pool*'s claims to finish, bounded; ``False`` when the
        bound expired with claims still running on it."""
        if pool not in self._held:
            return True
        settled = self._quiet.get(pool)
        if settled is None:
            settled = asyncio.Event()
            self._quiet[pool] = settled
        try:
            await asyncio.wait_for(settled.wait(), timeout=drain_timeout)
        except TimeoutError:
            return False
        return True


def _track_detached_body(task: asyncio.Task[object]) -> None:
    """Transfer the active claim's pool hold to its detached body task.

    The deadline enforcement calls this synchronously before returning to the
    dispatch claim. The extra hold is therefore installed before the claim's
    own release, and its done callback wakes the old pool's close exactly like
    an inline claim's release. Outside a workflow pool claim this is a no-op.
    """
    active = _ACTIVE_POOL_CLAIM.get()
    if active is not None:
        gate, pool = active
        gate._track(pool, task)


class JobDmlWindow:
    """Whether the heartbeat still owes a tick its job statements.

    A tick's job statements - the lock and reservation-lease renewal, the
    still-held probe, the claim-loss reconcile, the cancel poll - act only
    on rows this process claimed, holds, or could have orphaned. What the
    tick can see in memory is checked per beat; this window covers activity
    it cannot see at beat time: a dispatch still in flight, a claim that
    never reached local ownership (a lost response or failed post-stop
    hand-back), and a cancellation the cancel poll still owns.

    A recorded claim's window does not close on a clock. A lost claim only
    starts matching ``_RECONCILE_LOST_CLAIMS_SQL_TEMPLATE``'s ``started_at <
    clock_timestamp() - lock_lease`` age test one lease after it was
    stamped, so the window closes on the first beat that ran the statements
    at or after that instant (``settle``): a beat delayed past it still
    runs the sweep instead of falling through a deadline gap. One object per
    process, shared by the producer, the cancel controller, and the
    heartbeat loop. An in-flight round that returns empty carries no such
    claim and releases its arm as soon as it finishes.
    """

    def __init__(self) -> None:
        self._pending_since: float | None = None
        self._dispatch_rounds_in_flight = 0

    def note(self) -> None:
        """Record claim-side activity: the reconcile owes it one sweep."""
        self._pending_since = time.monotonic()

    def dispatch_started(self) -> None:
        """Keep beats full while a dispatch's claim could commit before its reply."""
        self._dispatch_rounds_in_flight += 1

    def dispatch_finished(self) -> None:
        """Release one dispatch round's in-flight arm."""
        if self._dispatch_rounds_in_flight > 0:
            self._dispatch_rounds_in_flight -= 1

    def armed(self) -> bool:
        """Whether this beat still owes the job statements."""
        return self._pending_since is not None or self._dispatch_rounds_in_flight > 0

    def sweep_started(self) -> float:
        """Stamp the reconcile instant that a later commit may settle."""
        return time.monotonic()

    def settle(self, aging: float, *, swept_at: float) -> None:
        """Close the window whose reconcile ran at ``swept_at`` past ``aging``.

        Activity noted after that instant belongs to the next sweep, however
        long this beat's remaining statements or commit take.
        """
        if self._pending_since is not None and swept_at - self._pending_since >= aging:
            self._pending_since = None


class LeaderFlag(asyncio.Event):
    """The leadership flag, carrying its own release edge.

    Every write to this flag is a leadership transition, whichever door it
    comes through: ``stop_leading()``, the election loop's stand-down, and an
    embedder's direct ``clear()`` all demote. A leader-gated loop already
    holding work cannot await the flag for its teardown - an
    ``asyncio.Event`` is awaited until set, never until cleared - so the edge
    travels with the flag and no door can drop the role without waking the
    loops it gated. Raising the flag discards a previous role's edge, so a
    re-armed role never inherits one.

    State and edge move in one synchronous step, so a woken loop always
    observes the role already moved. ``demotion_count`` is the transition
    ledger for work that must not publish after a demote-then-reelect gap.
    """

    def __init__(self) -> None:
        super().__init__()
        self.demoted: asyncio.Event = asyncio.Event()
        self.demotion_count: int = 0

    def clear(self) -> None:
        self.demotion_count += 1
        super().clear()
        self.demoted.set()

    def set(self) -> None:
        self.demoted.clear()
        super().set()


class LeaderReloadFn(Protocol):
    """In-place rotation hook registered by a running maintenance leader.

    Returns ``(reloaded, failed)`` resource labels for the leader-owned
    connections; the hook logs any per-slot failure itself.
    """

    def __call__(
        self, *, drain_timeout: float, factory_timeout: float
    ) -> Awaitable[tuple[list[str], list[str]]]: ...


@dataclass
class WorkerDeps:
    """Stable named handle for worker pools and connections.

    Passed through the worker main loop; the heartbeat, leader, and NOTIFY
    subsystems reach into this by name.
    """

    settings: WorkerSettings
    dispatcher_pool: asyncpg.Pool
    heartbeat_pool: asyncpg.Pool
    worker_pool: asyncpg.Pool
    notify_conn: asyncpg.Connection | None
    leader_conn: asyncpg.Connection | None
    # Event set by the SIGHUP handler to signal the hot-reload coordinator
    # that a credential refresh has been requested.
    reload_event: asyncio.Event = field(default_factory=asyncio.Event)
    # Populated by notify_listener_loop so reload_credentials can trigger a
    # callback-aware reconnect (re-registers LISTEN + callbacks on the new
    # connection). None before the listener starts or after it stops.
    notify_reconnect_fn: Callable[[], Awaitable[None]] | None = None
    # Awaited at the TOP of every credential reload, before any pool is
    # swapped: the ordering hand-off for a resource that must be released
    # while the old pools (and the loop, and this deps shell) are still open.
    # The workflow-hosted door registers the workflow deps' generation
    # rotation here (bootstrap, lazily), so a superseded deps instance is torn
    # down before ``_drain_old_pool`` starts closing the pool it was built
    # against. The hook owns its own bound (the reload's ``drain_timeout`` plus
    # one bounded close per instance) and must not raise out of a reload: a
    # failure is logged and the rotation continues. None = nothing to drain.
    reload_drain: Callable[[float], Awaitable[None]] | None = None
    #: The gate between a reload's pool swap and the claims executing on the
    #: pools being swapped: a claim holds the pool it was admitted with, and
    #: ``reload_credentials`` waits (bounded by ``drain_timeout``) for each old
    #: pool's claims before closing it. One per worker, on this deps shell's
    #: loop.
    reload_gate: ReloadGate = field(default_factory=ReloadGate)
    # The incremental AsyncExitStack from open_worker_deps, every
    # teardown registered after the deps shell opens (the dedicated-conn
    # / redis guards, the per-slot pool via _maybe_open_slot_pool, and
    # hot-reload swaps via reload_credentials). It unwinds before the
    # shell's own role pools at context exit; unwinding it directly
    # (mid-flight, bounded) detaches exactly those late registrations
    # and leaves the role pools serving. None before open_worker_deps
    # yields or after it exits.
    _exit_stack: AsyncExitStack | None = None
    # Credential providers declared by the TaskQ-owned factories this deps
    # was opened with (read via credential_provider_of, deduped by
    # identity). open_worker_deps closes each once, after every pool and
    # client built through it; _maybe_open_slot_pool consults the tuple so
    # the slot pool's provider is never closed twice. Empty for a DSN-built
    # worker.
    _credential_providers: tuple[object, ...] = ()
    is_leader: LeaderFlag = field(default_factory=LeaderFlag)
    # Set and cleared together with is_leader by the election loop. Kept
    # separate because is_leader is what the watchdog parks on and what the
    # gauge and health report expose, while the term is what leader-gated
    # work must consult per iteration (see `leading`).
    leader_term: LeaderTerm | None = None
    registered_worker_id: UUID | None = None
    """The ``workers`` row this process inserted at boot, once
    ``register_worker`` commits. The boot-failure backstop in ``_main``
    reads it from ``deps._exit_stack``'s teardown: a boot that raises
    AFTER the row exists but BEFORE the TaskGroup's deregister finally is
    reached (a drift refusal, a missing-column refusal, a cron or queue
    -cap sync failure) leaves the context through unwinding, not through
    the TaskGroup, and without this backstop the row would sit freshly
    heartbeated with no process behind it until the staleness sweep reaps
    it a whole ``worker_staleness`` later (the dramatiq #441
    orphaned-workers shape). The TaskGroup's shutdown finally clears this
    when its own ``deregister_worker`` reports the row gone (``True``) or
    reports no outcome at all (``None``, the contract a caller override
    predating the outcome report may still present); a TRANSIENT-failed
    deregister is reported as ``False`` without raising, leaves this set,
    and the backstop genuinely retries the delete at teardown when the
    pool may be healthier. A non-transient failure raises in the finally,
    is logged-and-suppressed there, and leaves this set too: that retry
    reproduces identically in the backstop, which also logs-and-suppresses
    it, so the teardown never crashes on either shape - the staleness
    sweep is the final backstop for a row still not confirmed gone."""
    workflow_execution_capable: bool = False
    """The boot-resolved workflow execution capability.

    The same predicate ``register_worker``'s ``workflow_execution``
    argument answers at boot. The live re-registration repairs (the
    heartbeat's zero-row liveness write, the leader's FK-violation
    recovery) read it so a restored row carries the capability metadata
    the boot stamped. Defaulting ``False`` matches ``register_worker``'s
    default for callers outside ``_bootstrap.py``; set only there, right
    after ``register_worker`` commits.
    """
    producer_stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    active_jobs: ActiveJobRegistry = field(default_factory=ActiveJobRegistry)
    shutdown_phase: ShutdownPhase = ShutdownPhase.NONE
    # Monotonic timestamp of shutdown initiation (orchestrate_shutdown
    # start or the ShutdownWatchdog observing shutdown_event, whichever
    # is first). Feeds the /ready shutdown_elapsed_seconds surface.
    shutdown_started_at: float | None = None
    # Set at shutdown start, before any row is touched: by
    # orchestrate_shutdown before the draining phase, and by isolate_self
    # on entry (leaving shutdown_started_at/shutdown_phase unset - those
    # belong to the orchestrator/watchdog's own start). This and the
    # worker-wide shutdown_event (which non-orchestrator paths fire
    # without this event) are the signals the leader runtime's election
    # loop obeys: a stopping worker parks (no attempts, no renewals),
    # hands a held lease over immediately (the fenced resign at shutdown
    # start, while this pod still drains), and ignores the
    # resign-broadcast wake. The shutdown-ordering contract lives in
    # leader.py's doc header.
    shutdown_start_event: asyncio.Event = field(default_factory=asyncio.Event)
    heartbeat_failures: int = 0
    disowned_jobs: set[UUID] = field(default_factory=set[UUID])
    """Jobs this worker has finished with but could not record an outcome
    for, every attempt of the terminal write failed with an infra error,
    so the row is still ``running`` and locked to this worker. The
    heartbeat renews leases by ``locked_by_worker`` and excludes these ids,
    so the row's lease lapses on schedule and the reclaim sweep hands it
    back to the fleet, the recovery the terminal-write-failed log promises,
    which a lease renewed for the life of the process would never deliver.
    The consumer adds an id on the exhausted-write path, the heartbeat drops
    ids whose row is no longer this worker's running row, and the producer
    drops an id it claims again (the row is a live job of ours once more)."""
    progress_buffers: dict[UUID, _ProgressBuffer] = field(
        default_factory=dict[UUID, _ProgressBuffer]
    )
    redis_client: redis_async.Redis | None = None  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; the type arg cannot be supplied without a stubs update.
    pending_publish_tasks: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]])
    """In-flight fire-and-forget Redis progress-publish tasks, shared across all
    concurrently-running jobs on this worker (keyed implicitly by task identity,
    not job_id, a job may have zero or more in-flight publishes at once).
    Referenced here (rather than only on JobContext) so a task started by a
    short-lived JobContext outlives the context and cannot be garbage-collected
    mid-publish; see JobContext.progress(). Drained best-effort on shutdown."""
    notify_conn_factory: ConnFactory | None = None
    """Resolved factory that (re)builds ``notify_conn``, the user-supplied
    ``WorkerConnections.notify_conn_factory`` if set, else a closure over the
    DSN-based :func:`open_dedicated_conn` call, else ``None`` when
    ``notify_conn`` is a caller-owned concrete connection (nothing to
    rebuild). Used by :mod:`taskq.worker.notify`'s reconnect loop and by
    :func:`reload_credentials` so a dropped or expiring connection is always
    rebuilt through the same credential source it was opened with."""
    liveness: LoopLiveness = field(default_factory=LoopLiveness)
    """Per-loop liveness stamps for the in-worker watchdog (detector 2):
    interval-driven sibling loops tick once per iteration and the watchdog
    trips when any tracked loop goes stale. Gated loops must ``forget``
    their entry when their gate closes."""
    stall_tally: StallAttributionTally = field(default_factory=StallAttributionTally)
    """Rolling tally of this process's attributed event-loop stalls. The
    lag watchdog's daemon thread records into it from off-loop; the
    heartbeat loop reads it once per tick and merges the value into this
    worker's ``workers`` row metadata, which is the only thread-safe seam
    between the two: the tally object is the shared holder, never a
    reference into loop-owned state."""
    loop_idle: LoopIdleWindow = field(default_factory=LoopIdleWindow)
    """Sampled event-loop idle-fraction window, the same two-thread seam
    as ``stall_tally``: the lag watchdog's daemon thread records one
    parked/not-parked classification per poll, the heartbeat drains the
    window once per tick and publishes ``loop_idle`` beside the stall
    tally in the ``workers`` row metadata, plus the per-window
    ``taskq.worker.loop_idle_fraction`` histogram."""
    leader_conn_factory: ConnFactory | None = None
    """Resolved factory that (re)builds ``leader_conn``. Same contract as
    ``notify_conn_factory``; used by :mod:`taskq.worker.leader`'s election
    watchdog and by :func:`reload_credentials`."""
    dispatcher_pool_factory: PoolFactory | None = None
    """Resolved factory that rebuilds ``dispatcher_pool`` on
    :func:`reload_credentials`. ``None`` when the pool is caller-owned."""
    heartbeat_pool_factory: PoolFactory | None = None
    """Resolved factory that rebuilds ``heartbeat_pool`` on
    :func:`reload_credentials`. ``None`` when the pool is caller-owned."""
    worker_pool_factory: PoolFactory | None = None
    """Resolved factory that rebuilds ``worker_pool`` on
    :func:`reload_credentials`. ``None`` when the pool is caller-owned."""
    slot_pool: asyncpg.Pool | None = None
    """Worker-internal pool of per-job transaction connections, opened at
    bootstrap when a LOOP-scope ``asyncpg.Connection`` is registered and
    ``max_concurrency > 1``, one connection per consumer slot plus one
    reserved for the readiness probe, all on the direct DSN so no
    transaction boundary can be broken by transaction-mode pooling.
    ``None`` on every other shape (no LOOP-scope connection, or the
    single-slot ``max_concurrency == 1`` worker, which keeps using the
    registered connection directly). Always TaskQ-built and TaskQ-owned:
    deliberately not overridable through
    :class:`~taskq.connections.WorkerConnections`, unlike the three
    role pools above."""
    slot_pool_factory: PoolFactory | None = None
    """Factory that rebuilds ``slot_pool`` on :func:`reload_credentials`.
    Set when the pool is provider-backed (rebuildable with a fresh
    credential); ``None`` when it is DSN-built, static credentials,
    nothing to rotate, the same rule as the role pools, or when the
    per-slot path is inactive."""
    slot_pool_probe_task: asyncio.Task[tuple[bool, str | None]] | None = None
    """The in-flight (or most recently completed) slot-pool readiness
    probe, owned by :mod:`taskq.worker.health`'s single-flight ping.
    State lives here rather than in a module global so one worker's
    probe can never coalesce another worker's readiness request (two
    workers can share a process) and never outlive this deps object's
    event loop."""
    slot_pool_connection_init: Callable[[asyncpg.Connection], Awaitable[None]] | None = None
    """The per-connection init hook the CURRENT ``slot_pool``'s connections
    already carry from connect time, the registration-declared hook
    :func:`taskq.worker._bootstrap._maybe_open_slot_pool` threads into the
    pool factory's ``init=``. Recorded here (not on the pool: asyncpg pools
    are ``__slots__``-sealed) so the dispatch path never re-applies it ,
    the hook must run exactly once per physical connection. ``None`` means
    the pool's connections are NOT guaranteed to carry the registration's
    declared hook: either none was declared, or the pool was not opened by
    bootstrap (an injected/foreign pool), which is the shape dispatch
    repairs by applying the hook itself. Reload-safe: a credential reload
    rebuilds the pool through the same init-carrying factory, so the
    disposition survives the swap."""
    isolated_pool: IsolatedProcessPool | None = None
    """Pre-warmed per-slot process pool for ``@actor(isolate=True)`` sync actors.
    Opened at worker boot only when the worker's actor registry contains at
    least one ``isolate=True`` actor; ``None`` otherwise (zero child processes
    spawned)."""
    redis_client_factory: RedisFactory | None = None
    """Resolved factory that rebuilds ``redis_client`` on
    :func:`reload_credentials`. ``None`` when the client is caller-owned or
    DSN-constructed (static credentials, nothing to rotate)."""
    owns_notify_conn: bool = False
    """True when ``notify_conn`` is TaskQ-owned (DSN- or factory-built) and
    may be closed by TaskQ paths. False when caller-owned, the ownership
    contract ("TaskQ never closes caller-owned resources") forbids closing
    it even on error paths."""
    owns_leader_conn: bool = False
    """True when ``leader_conn`` is TaskQ-owned. Same ownership contract as
    :attr:`owns_notify_conn`."""
    reload_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    """Serializes :func:`reload_credentials`, a second invocation while one
    is in flight returns immediately instead of double-draining pools and
    leaking the loser's replacements."""
    notify_reconnect_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    """Serializes notify_conn reconnects, the health-check loop and
    :func:`reload_credentials` (via ``notify_reconnect_fn``) can both trigger
    a reconnect; without mutual exclusion both build a new conn and the
    loser's LISTEN-registered conn leaks."""
    leader_conn_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    """Serializes leader-owned connection state transitions and publication.

    The lock is never held across I/O. Connection opens and rotations build
    and probe outside it (using a staged lease slot); retirement drains and
    closes detached connections outside it. Every critical section performs
    only synchronous state inspection, demotion or detachment, publication,
    and lease updates so a slow credential provider, probe, or wedged close
    cannot stall emergency demotion, teardown, or replacement publication.
    """
    drain_failures: int = 0
    """Count of jobs that reached a non-success terminal state during
    until-idle drain mode. Incremented by di_consumer_loop when
    dispatch_one_job returns ``"failed"``, the only AttemptOutcome value
    that indicates a terminal failure. ``"cancelled"`` propagates as
    CancelledError (not caught by the consumer's ``except Exception``),
    so it never reaches the increment. ``"scheduled"`` (snooze/retry) is
    excluded because a retried job is not a drain failure. The increment
    also fires on the exception path (when dispatch_one_job raises),
    counting unhandled errors as failures.

    Read by the drain monitor to determine the exit code. The counter is
    incremented unconditionally in all modes, but is only read in
    until-idle mode, in non-idle mode it is never consulted."""
    pg_capabilities: PgCapabilities | None = None
    progress_dirty_event: asyncio.Event = field(default_factory=asyncio.Event)
    """The progress flush loop's wake signal.

    ``JobContext.progress`` marks its buffer dirty before signaling it
    (thread-safely from a sync actor), and ``progress_flush_loop`` parks
    on it while no buffer holds unflushed progress, so an idle worker
    performs no flush wakeups at all. The event is a hint and the buffers
    are the authority: the loop clears it before each deciding scan, never
    after the work (see the loop's park comment)."""
    job_dml_window: JobDmlWindow = field(default_factory=JobDmlWindow)
    """The window that keeps the heartbeat tick's job statements armed
    (see :class:`JobDmlWindow`). Held by the producer while a dispatch is
    in flight and noted when a round claims, raises, or is cancelled, by the
    cancel controller while it still owns unsettled cancels, and by the
    heartbeat loop on its first beat, after a failed one, and when a cancel
    wake arrives."""
    redis_client_registered_in_di: bool = False
    """Whether bootstrap, rather than the application, registered the Redis DI value.

    Dispatch uses this ownership bit to rotate rate-limit admission after a
    direct reload, whose DI cache can still hold the retired worker client.
    """
    leader_reload_fn: LeaderReloadFn | None = None
    """In-place rotation hook the maintenance leader registers for its
    factory-backed leader connections. Registered for the leader runtime's
    lifecycle (refusing rotation during teardown so a concurrent reload does
    not fall back to closing ``leader_conn`` under resign) and ``None`` when
    no leader runtime is active, so :func:`reload_credentials` keeps the
    standalone close-and-null fallback. Last field on purpose: appending
    preserves every earlier positional slot.
    """

    def lead(self, term: LeaderTerm) -> None:
        """Take the leader role for *term*.

        The invariant: the flag is never set without a term, and clearing
        (``stop_leading``) always drops both, no path can leave a half-set
        role behind. A renewal does not move the pair; it replaces the term
        in place (the election loop assigns ``leader_term`` directly), which
        keeps the flag set while the term's trust window rolls forward. The
        release edge is discarded with the term, so the new role never
        inherits the previous one's.
        """
        self.leader_term = term
        self.leader_demoted_event.clear()
        self.is_leader.set()

    def stop_leading(self) -> None:
        """Give up the leader role.

        The flag, the term, and the release edge move in one synchronous
        step, so a leader-gated loop never observes the role gone with no
        wake armed behind it.
        """
        self.is_leader.clear()
        self.leader_term = None
        self.leader_demoted_event.set()

    @property
    def leader_demoted_event(self) -> asyncio.Event:
        """The role's end as an edge: the flag carries it.

        A leader-gated loop that already holds leader work awaits this to
        learn its role is gone, because an ``asyncio.Event`` cannot be
        awaited until it is cleared. :class:`LeaderFlag` owns it, so a direct
        ``is_leader.clear()`` arms it exactly like :meth:`stop_leading` does;
        :meth:`lead` discards the previous role's edge so the next role never
        inherits one. Both doors also write it by name, so a deps-shaped
        stand-in whose flag is a plain event moves the same transition.
        """
        return self.is_leader.demoted

    def leading(self) -> bool:
        """Whether leader-gated work may run in THIS iteration.

        Every leader-gated loop consults this per iteration rather than the
        bare ``is_leader`` event: a process suspended between two iterations
        (SIGSTOP, a long GC pause, a partitioned event loop) resumes with the
        event still set and its lease long since taken over by a peer. The
        monotonic trust window is what makes that resumption a no-op.

        The event remains the authority on the role; the term only narrows
        how long that authority is trusted between renewals. A role held
        without a term is therefore led, not refused, an embedder that
        drives ``is_leader`` itself has taken on the coordination the term
        would otherwise bound, and silently declining to do the maintenance
        work would strand every sweep with nothing in any log to say why.
        """
        if not self.is_leader.is_set():
            return False
        term = self.leader_term
        return term is None or asyncio.get_running_loop().time() < term.trusted_until

    def request_reload(self) -> None:
        """Programmatic credential hot-reload trigger for embedders.

        Equivalent to sending SIGHUP: sets :attr:`reload_event`, which the
        worker's reload coordinator loop consumes. Also the rotation path
        on platforms without SIGHUP (e.g. Windows).
        """
        self.reload_event.set()


def pg_pool_role_factories(
    conns: WorkerConnections,
) -> tuple[PoolFactory | None, ...]:
    """The three Postgres pool-role factories on *conns*, ``None`` where unset.

    The per-slot transaction pool derives its implicit credential provider and
    reload schedule from these three pool roles only, so a credential override
    scoped strictly to ``notify_conn_factory`` or ``leader_conn_factory`` never
    silently changes the database identity of job-transaction connections.
    :func:`taskq.auth.build_worker_connections` wires all five Postgres roles
    uniformly, so the standard builder path remains unanimous.
    """
    return (
        conns.dispatcher_pool_factory,
        conns.heartbeat_pool_factory,
        conns.worker_pool_factory,
    )


def pg_role_factories(
    conns: WorkerConnections,
) -> tuple[PoolFactory | ConnFactory | None, ...]:
    """The five Postgres role factories on *conns*, ``None`` where unset.

    Covers every Postgres role whose factory-declared credential provider this
    worker owns and tears down (the three pool roles from
    :func:`pg_pool_role_factories` plus the two dedicated single-connection
    roles).
    """
    return (
        *pg_pool_role_factories(conns),
        conns.notify_conn_factory,
        conns.leader_conn_factory,
    )


def connection_credential_providers(conns: WorkerConnections) -> list[object]:
    """Providers owned by the factories in *conns*, deduplicated by identity."""
    return dedup_providers_by_identity(
        provider
        for factory in (*pg_role_factories(conns), conns.redis_client_factory)
        if factory is not None
        for provider in (credential_provider_of(factory),)
        if provider is not None
    )


@asynccontextmanager
async def open_worker_deps(
    settings: WorkerSettings,
    *,
    connections: WorkerConnections | None = None,
) -> AsyncGenerator[WorkerDeps, None]:
    """Async context manager that constructs :class:`WorkerDeps`.

    Startup ordering: validate settings → open dispatcher_pool →
    open heartbeat_pool → open worker_pool → probe capabilities and enforce
    the PostgreSQL floor → open notify_conn → open leader_conn → open
    redis_client.  Uses two
    :class:`~contextlib.AsyncExitStack` instances so that a failure
    during step N closes steps 1..N-1 before the exception propagates:
    the base stack owns the role pools (their lifecycle is this
    context), the incremental stack, exposed as ``deps._exit_stack`` ,
    owns every teardown registered after the deps shell exists
    (dedicated-conn / redis guards, the per-slot pool, hot-reload
    swaps).  Teardown is LIFO across both: at context exit the
    incremental stack unwinds first (late registrations close before
    the role pools), and unwinding ``deps._exit_stack`` on its own
    detaches only those late registrations, the bounded,
    graceful-window-then-terminate surface a mid-flight caller can
    drive without closing the role pools still serving in-flight
    dispatches.

    ``connections`` provides per-role overrides, pre-constructed,
    caller-owned resources or zero-arg async factories, replacing the
    default DSN-based construction for any role that is set.  See
    :class:`~taskq.connections.WorkerConnections` for the ownership
    model and :mod:`taskq.aad` for Azure managed-identity factory
    builders.

    Credential providers declared on those factories are owned as soon as
    ``async with open_worker_deps(...)`` attempts entry, including preflight
    refusal: each unique instance (deduplicated by identity, so one provider
    may serve the Postgres and the Redis role) is released once through
    :func:`taskq._close.close_provider_bounded`, after every pool, connection
    and Redis client built through it, both on normal exit and when the
    validation above refuses to start.  Constructing the context manager
    without entering it does not run its body and leaves providers
    caller-owned, as do failures in public-entry-point work before ``_main``
    (cron discovery and logging setup).  A factory built some other way
    declares no provider, and a pre-constructed resource has no factory at
    all, so neither is closed here.  A provider therefore belongs to one
    worker run: a reload rebuilds resources through the same factories and
    never closes it, and nothing re-uses it after this context exits.
    """
    conns = connections if connections is not None else WorkerConnections()
    providers = connection_credential_providers(conns)
    try:
        # Log the connection budget at startup
        budget = compute_connection_budget(settings, num_worker_pods=1)
        logger.info(
            "worker-startup-budget",
            host_direct=_dsn_host(settings.pg_dsn_direct),
            host_pooled=_dsn_host(settings.pg_dsn_pooled),
            direct=budget.total_direct,
            pooled=budget.total_pooled,
            total_pg=budget.total_pg,
            pgbouncer_recommended=budget.pgbouncer_recommended,
            connections_overrides=conns.has_any(),
        )

        # DSNs are only needed for the DSN-fallback paths.  When every PG role
        # is overridden the DSNs are never read, so tolerate ``None`` there;
        # otherwise guard explicitly so that str(None) == "None" is never
        # silently passed to asyncpg.
        direct_dsn: str | None = None
        pooled_dsn: str | None = None
        if _needs_pg_dsn(conns, for_direct=True, include_leader=settings.leader_enabled):
            if settings.pg_dsn_direct is None:
                raise ValueError("pg_dsn_direct is None, was WorkerSettings.load() called?")
            direct_dsn = str(settings.pg_dsn_direct)
        if _needs_pg_dsn(conns, for_direct=False):
            if settings.pg_dsn_pooled is None:
                raise ValueError("pg_dsn_pooled is None, was WorkerSettings.load() called?")
            pooled_dsn = str(settings.pg_dsn_pooled)

        # Fail fast: a caller-owned leader_conn with no factory and no direct
        # DSN can never be rebuilt after a drop, the election watchdog would
        # otherwise retry asyncpg.connect(str(None)) forever, so leadership
        # would silently never recover. (notify_conn gets a pass: LISTEN is
        # best-effort with a poll fallback, and the listener disables itself
        # gracefully when a caller-owned conn drops with no rebuild path.)
        if (
            settings.leader_enabled
            and conns.leader_conn is not None
            and conns.leader_conn_factory is None
            and settings.pg_dsn_direct is None
        ):
            raise ValueError(
                "leader_conn is caller-owned with no leader_conn_factory and no "
                "pg_dsn_direct, a dropped leader connection could never be "
                "rebuilt. Provide leader_conn_factory (or configure pg_dsn_direct)."
            )
    except BaseException:
        # The exit stack does not exist yet, so preflight owns the providers.
        for provider in providers:
            await close_provider_bounded(provider, "worker-startup", CLOSE_TIMEOUT_SECS)
        raise

    # Track ownership of dedicated connections so the lifo teardown guards
    # only close TaskQ-owned conns (caller-owned conns are left alone).
    owns_notify = conns.notify_conn is None  # DSN or factory → TaskQ-owned
    owns_leader = settings.leader_enabled and conns.leader_conn is None

    # Credential providers the TaskQ-owned factories were built over close
    # once each, after every pool and client built through them. A factory
    # built some other way declares no provider, so its caller keeps ownership.

    # Two stacks, one lifo sequence at teardown. ``base_stack`` owns the
    # open-sequence role pools (dispatcher / heartbeat / worker): their
    # lifecycle is the open_worker_deps context itself, so they close
    # when the context exits, never on a manual unwind of
    # ``deps._exit_stack``. ``incremental_stack`` (exposed as
    # ``deps._exit_stack``) owns every teardown registered after the
    # deps shell exists: the dedicated-conn / redis guards below, the
    # per-slot pool (``_maybe_open_slot_pool``), and every hot-reload
    # swap (``reload_credentials``), the detachable surface a caller
    # can unwind mid-flight (bounded, graceful-window-then-terminate)
    # without tearing down the role pools still serving in-flight
    # dispatches. At context exit the incremental stack unwinds first
    # (it is entered last), then the base pools, exactly the lifo
    # order the single-stack shape produced.
    incremental_stack = AsyncExitStack()
    async with AsyncExitStack() as base_stack, incremental_stack:
        # Pushed first so they unwind last: every pool and client below is
        # built through these providers, so each provider's own resources
        # (the Entra ID providers' credential session) are released only
        # once nothing that authenticates through it can be opened again.
        # Bounded and never raising, a no-op for a provider with nothing
        # to release, the same teardown discipline taskq ui serve's
        # lifespan applies to the providers it loads.
        for _provider in providers:
            base_stack.push_async_callback(
                close_provider_bounded, _provider, "worker", CLOSE_TIMEOUT_SECS
            )

        deps: WorkerDeps | None = None

        def _release_factory_leases() -> None:
            for factory in (
                conns.dispatcher_pool_factory,
                conns.heartbeat_pool_factory,
                conns.worker_pool_factory,
                conns.notify_conn_factory,
            ):
                if factory is not None:
                    release_active_lease(factory)
            if conns.leader_conn_factory is not None:
                release_active_lease(conns.leader_conn_factory, "leader")
            # The conditional per-slot pool is opened after the deps shell is
            # built. Read its current factory here, once, at owner teardown;
            # per-generation close callbacks must not release a replacement's lease.
            if deps is not None and deps.slot_pool_factory is not None:
                release_active_lease(deps.slot_pool_factory)

        # Factory-built resources stop contributing their leases when this
        # context closes them, whether startup failed or a live worker stopped.
        # A schedule shared with another consumer must not retain a closed pool
        # or connection's cadence. This runs after the resource close callbacks.
        base_stack.callback(_release_factory_leases)
        # DSN-fallback factories, built inline with explicit kwargs so pyright
        # can trace types through ``asyncpg.create_pool`` (a ``**dict`` splat
        # would erase them; the two TypedDict splats below are traced, since
        # their key names and value types are literal). ``None`` when the DSN
        # is unused (every role for that DSN is overridden) or when the role
        # itself is overridden.
        # Statement-cache values resolve through statement_cache_kwargs so
        # TASKQ_STATEMENT_CACHE_SIZE / TASKQ_MAX_CACHED_STATEMENT_LIFETIME
        # apply; the pair is still forwarded as explicit kwargs. Under
        # TASKQ_PG_IS_POOLED the resolver overrides the pair to 0/0 - the
        # transaction-mode pooler hygiene documented at the top of the
        # module.
        _stmt_kwargs = statement_cache_kwargs(settings, direct_role=False)
        _direct_reaches_pooler = role_reaches_pooler(settings, direct_role=True)
        _pooled_reaches_pooler = role_reaches_pooler(settings, direct_role=False)
        _direct_stmt_kwargs = statement_cache_kwargs(settings, direct_role=True, dispatch_role=True)
        # The heartbeat pool runs no large statement family, so it keeps the
        # direct role's full cacheable cap rather than the dispatcher's
        # deliberate driver-default clamp.
        _direct_cache_kwargs = statement_cache_kwargs(settings, direct_role=True)
        # Each pool below is built from a static DSN, so 'auto' keeps one
        # warm connection instead of draining a quiet pool to zero.
        _pool_floor = resolve_pool_min_size(settings.pool_min_size, provider_backed=False)
        dispatcher_dsn_factory: PoolFactory | None = None
        heartbeat_dsn_factory: PoolFactory | None = None
        worker_dsn_factory: PoolFactory | None = None
        # The dispatcher pool's per-query bound is derived, not read
        # directly: the dispatcher path executes the statements whose
        # server-side lock_timeout budgets track the admission lock knobs
        # (token_bucket_lock_timeout_ms /
        # sliding_window_lock_timeout_ms - the re-derivation here keeps
        # asyncpg's command_timeout from silently truncating a widened
        # admission budget before the server-side refusal could fire).
        # The admission acquires themselves run on the worker pool (the
        # pooled DSN, post-claim/pre-actor: dispatch.py hands claimed
        # jobs to the consumer with worker_pool=, and the consumer's
        # _acquire_for_actor_with_denial_retry rides that pool), whose
        # pool carries no command_timeout - a stalled admission acquire
        # is bounded by the server-side budget alone, which is the
        # fail-visible shape. dispatcher_command_timeout_secs re-derives the
        # dispatcher bound as max(floor, widest_widened budget / share, the
        # batch statement budget / share) - the same reconciliation
        # auth.build_worker_connections applies, so the DSN and
        # credential-provider paths cannot disagree about the pool's client
        # timer. At the shipped defaults (5000 ms budgets, 1750 ms batch
        # statement budget, 5.0 s floor) the bound is exactly the configured
        # value, so a deployment that sets nothing keeps byte-identical
        # behavior. The leader/notify dedicated
        # connections keep the configured value: no admission acquire
        # runs on them, and the leader-loop staleness invariant is
        # defined against the configured timeout.
        dispatcher_pool_command_timeout = dispatcher_command_timeout_secs(settings)
        if direct_dsn is not None:
            _direct = direct_dsn
            # Validated once per role family, before any pool is built: a
            # direct_tls/sslmode conflict is a configuration error and must
            # fail the boot naming the remedy, not the first query.
            _direct_tls = direct_tls_kwargs(settings.pg_direct_tls, dsn=_direct)

            async def _dispatcher_dsn_factory() -> asyncpg.Pool:
                pool = await asyncpg.create_pool(
                    dsn=_direct,
                    command_timeout=dispatcher_pool_command_timeout,
                    statement_cache_size=_direct_stmt_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=_direct_stmt_kwargs[
                        "max_cached_statement_lifetime"
                    ],
                    max_cacheable_statement_size=_direct_stmt_kwargs[
                        "max_cacheable_statement_size"
                    ],
                    init=pool_connection_init(
                        label="dispatcher",
                        keepalive=settings.pg_tcp_keepalive,
                        reconnect_role="dispatcher",
                        first_generation_connections=settings.dispatcher_pool_size,
                        pooler=_direct_reaches_pooler,
                        probe_timeout=settings.pg_connect_timeout,
                        inner=(
                            force_custom_plan
                            if not _direct_reaches_pooler
                            and _direct_stmt_kwargs["statement_cache_size"] > 0
                            else None
                        ),
                    ),
                    connection_class=(
                        dispatch_connection_class()
                        if not _direct_reaches_pooler
                        and _direct_stmt_kwargs["statement_cache_size"] > 0
                        else guarded_connection_class()
                    ),
                    **pool_lifecycle_kwargs(settings),
                    **pool_size_kwargs(1, settings.dispatcher_pool_size, min_size=_pool_floor),
                    **_direct_tls,
                )
                assert pool is not None
                return pool

            async def _heartbeat_dsn_factory() -> asyncpg.Pool:
                pool = await asyncpg.create_pool(
                    dsn=_direct,
                    command_timeout=settings.heartbeat_command_timeout,
                    statement_cache_size=_direct_cache_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=_direct_cache_kwargs[
                        "max_cached_statement_lifetime"
                    ],
                    max_cacheable_statement_size=_direct_cache_kwargs[
                        "max_cacheable_statement_size"
                    ],
                    init=pool_connection_init(
                        label="heartbeat",
                        keepalive=settings.pg_tcp_keepalive,
                        reconnect_role="heartbeat",
                        first_generation_connections=settings.heartbeat_pool_size,
                        pooler=_direct_reaches_pooler,
                        probe_timeout=settings.pg_connect_timeout,
                    ),
                    connection_class=guarded_connection_class(),
                    **pool_lifecycle_kwargs(settings),
                    **pool_size_kwargs(1, settings.heartbeat_pool_size, min_size=_pool_floor),
                    **_direct_tls,
                )
                assert pool is not None
                return pool

            dispatcher_dsn_factory = _dispatcher_dsn_factory
            heartbeat_dsn_factory = _heartbeat_dsn_factory
        if pooled_dsn is not None:
            _pooled = pooled_dsn
            _pooled_tls = direct_tls_kwargs(settings.pg_direct_tls, dsn=_pooled)

            async def _worker_dsn_factory() -> asyncpg.Pool:
                pool = await asyncpg.create_pool(
                    dsn=_pooled,
                    statement_cache_size=_stmt_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=_stmt_kwargs["max_cached_statement_lifetime"],
                    max_cacheable_statement_size=_stmt_kwargs["max_cacheable_statement_size"],
                    init=pool_connection_init(
                        label="worker",
                        keepalive=settings.pg_tcp_keepalive,
                        reconnect_role="worker",
                        first_generation_connections=settings.worker_pool_size,
                        pooler=_pooled_reaches_pooler,
                        probe_timeout=settings.pg_connect_timeout,
                    ),
                    connection_class=guarded_connection_class(),
                    **pool_lifecycle_kwargs(settings),
                    **pool_size_kwargs(1, settings.worker_pool_size, min_size=_pool_floor),
                    **_pooled_tls,
                )
                assert pool is not None
                return pool

            worker_dsn_factory = _worker_dsn_factory

        # ── dispatcher_pool (pg_dsn_direct) ────────────────────────────
        dispatcher_pool = await _resolve_pool(
            conns.dispatcher_pool,
            conns.dispatcher_pool_factory,
            dispatcher_dsn_factory,
            base_stack,
            settings=settings,
            label="dispatcher",
            host=_dsn_host(direct_dsn) if direct_dsn else None,
        )

        # ── heartbeat_pool (pg_dsn_direct, heartbeat_command_timeout) ──
        heartbeat_pool = await _resolve_pool(
            conns.heartbeat_pool,
            conns.heartbeat_pool_factory,
            heartbeat_dsn_factory,
            base_stack,
            settings=settings,
            label="heartbeat",
            host=_dsn_host(direct_dsn) if direct_dsn else None,
        )

        # ── worker_pool (pg_dsn_pooled) ───────────────────────────────
        worker_pool = await _resolve_pool(
            conns.worker_pool,
            conns.worker_pool_factory,
            worker_dsn_factory,
            base_stack,
            settings=settings,
            label="worker",
            host=_dsn_host(pooled_dsn) if pooled_dsn else None,
        )

        # The PostgreSQL floor, refused before this deps is handed to
        # anything that could write: every boot step after this point
        # assumes PG 18+ SQL, so an older server must fail as the version
        # problem it is, naming the upgrade path, not as the first
        # statement's syntax error. The role pools are open, so the
        # failure unwinds them through the exit stacks above. Every role pool
        # is floor-checked at startup, not just the worker pool: a split
        # topology can point the roles at different endpoints, and each pool
        # must meet the PG 18.6 floor. The worker pool's capabilities are
        # recorded on `deps.pg_capabilities` (direct roles use zero-RTT startup
        # metadata; pooled roles query `server_version_num` over SQL).
        pg_capabilities: PgCapabilities | None = None
        for _label, _pool in (
            ("dispatcher", dispatcher_pool),
            ("heartbeat", heartbeat_pool),
            ("worker", worker_pool),
        ):
            caps = await _probe_pool_capabilities(
                _pool,
                settings,
                prefer_sql=(
                    _pooled_reaches_pooler if _label == "worker" else _direct_reaches_pooler
                ),
                context=f"during worker startup ({_label} pool)",
            )
            if _label == "worker":
                pg_capabilities = caps
        assert pg_capabilities is not None

        deps = WorkerDeps(
            settings=settings,
            dispatcher_pool=dispatcher_pool,
            heartbeat_pool=heartbeat_pool,
            worker_pool=worker_pool,
            pg_capabilities=pg_capabilities,
            notify_conn=None,
            leader_conn=None,
            redis_client=None,
            notify_conn_factory=None,
            leader_conn_factory=None,
            # Reload (SIGHUP) only ever rebuilds via the user's own factory ,
            # a fresh credential fetch. The DSN-fallback path uses static
            # credentials baked into the DSN, so there is nothing to rotate;
            # only conns.*_factory (not the DSN closures above) is stored here.
            dispatcher_pool_factory=conns.dispatcher_pool_factory,
            heartbeat_pool_factory=conns.heartbeat_pool_factory,
            worker_pool_factory=conns.worker_pool_factory,
            redis_client_factory=conns.redis_client_factory,
            owns_notify_conn=owns_notify,
            owns_leader_conn=owns_leader,
            _credential_providers=tuple(providers),
            _exit_stack=incremental_stack,
        )

        # ── notify_conn (pg_dsn_direct, TCP keepalive) ────────────────
        # ``resolved_notify_factory`` is stored on WorkerDeps so notify.py's
        # reconnect loop and reload_credentials() rebuild the connection
        # through the same credential source it was originally opened with
        # , never falling back to a stale/absent DSN. ``None`` only when
        # notify_conn is caller-owned (nothing TaskQ can rebuild).
        resolved_notify_factory: ConnFactory | None
        notify_conn: asyncpg.Connection
        if conns.notify_conn is not None:
            notify_conn = conns.notify_conn  # caller-owned
            resolved_notify_factory = None
        elif conns.notify_conn_factory is not None:
            resolved_notify_factory = conns.notify_conn_factory
            # Why bounded: this open runs before any watchdog is armed, so
            # an unbounded factory call wedges worker startup with nothing
            # to detect or recover it. reload_factory_timeout is the same
            # bound the reload path and the notify reconnect loop apply to
            # every factory call, not a second mechanism. The DSN path
            # below needs none of this: open_dedicated_conn applies
            # asyncpg's own connect timeout.
            try:
                notify_conn = await asyncio.wait_for(
                    resolved_notify_factory(),
                    timeout=float(settings.reload_factory_timeout),
                )
            except TimeoutError as exc:
                # Bootstrap is fatal: a worker that cannot establish its
                # notify connection must refuse to start, naming the bound
                # and the credential source that never returned.
                raise TimeoutError(
                    f"notify connection factory did not return within "
                    f"{settings.reload_factory_timeout}s during worker bootstrap "
                    ", a worker that cannot establish its notify connection must "
                    "not boot. Check the credential provider behind "
                    "WorkerConnections.notify_conn_factory."
                ) from exc
            if settings.pg_tcp_keepalive:
                apply_keepalive_to_conn(notify_conn, label="notify")
        else:
            assert direct_dsn is not None  # guarded by _needs_pg_dsn
            _direct_notify = direct_dsn

            async def _notify_dsn_factory() -> asyncpg.Connection:
                return await open_dedicated_conn(
                    _direct_notify,
                    label="notify",
                    apply_keepalive=settings.pg_tcp_keepalive,
                    command_timeout=settings.dispatcher_command_timeout,
                    connect_timeout=settings.pg_connect_timeout,
                    direct_tls=settings.pg_direct_tls,
                )

            resolved_notify_factory = _notify_dsn_factory
            notify_conn = await resolved_notify_factory()

        deps.notify_conn = notify_conn
        deps.notify_conn_factory = resolved_notify_factory

        # lifo teardown guard, registered at open and before the LISTEN
        # execute: the guard is what closes this conn when the LISTEN
        # itself (or any later open step) fails. Reads through ``deps``
        # so a conn swapped in by reload_credentials is the one closed;
        # bounded close, then null the attr so nothing can touch the
        # closed conn after teardown. Caller-owned conns never get a
        # guard, the ownership contract.
        if owns_notify:

            async def _close_notify_conn() -> None:
                conn = deps.notify_conn
                if conn is not None:
                    await close_conn_bounded(conn, "notify", CLOSE_TIMEOUT_SECS)
                    deps.notify_conn = None

            incremental_stack.push_async_callback(_close_notify_conn)

        # Issue LISTEN so the connection is in subscription state. Why
        # bounded: the open runs before any watchdog is armed, and a
        # connection, factory-built, DSN-built, or caller-owned, can
        # complete its handshake and still black-hole on the execute.
        # notify_listener_setup_timeout is the same bound the notify
        # listener applies to every LISTEN during setup and reconnect ,
        # not a second mechanism.
        channel = wake_channel(settings.schema_name)
        try:
            await asyncio.wait_for(
                notify_conn.execute(f'LISTEN "{channel}"'),
                timeout=float(settings.notify_listener_setup_timeout),
            )
        except TimeoutError as exc:
            raise TimeoutError(
                f'notify LISTEN "{channel}" did not complete within '
                f"{settings.notify_listener_setup_timeout}s during worker "
                "bootstrap, a worker whose notify connection cannot enter "
                "subscription state must not boot. Check the notify connection "
                "and notify_listener_setup_timeout."
            ) from exc
        logger.info("notify-listen-issued", channel=channel, owns_notify=owns_notify)

        # ── leader_conn (pg_dsn_direct, TCP keepalive) ─────────────────
        # Skipped when leader_enabled=False: the worker never participates in
        # election, saving one dedicated direct PG connection and never
        # invoking leader_conn_factory.
        if settings.leader_enabled:
            resolved_leader_factory: ConnFactory | None
            leader_conn: asyncpg.Connection
            if conns.leader_conn is not None:
                leader_conn = conns.leader_conn  # caller-owned
                resolved_leader_factory = None
            elif conns.leader_conn_factory is not None:
                resolved_leader_factory = conns.leader_conn_factory
                # Why bounded: this open runs before any watchdog is armed, so
                # an unbounded factory call wedges worker startup with nothing
                # to detect or recover it. reload_factory_timeout is the same
                # bound the reload path, the bootstrap slot-pool open, and the
                # notify reconnect loop apply to every factory call, not a
                # second mechanism. The DSN path below needs none of this:
                # open_dedicated_conn applies asyncpg's own connect timeout.
                try:
                    leader_conn = await asyncio.wait_for(
                        with_lease_slot(resolved_leader_factory, "leader")(),
                        timeout=float(settings.reload_factory_timeout),
                    )
                except TimeoutError as exc:
                    # Bootstrap is fatal: a worker that cannot establish its
                    # leader connection must refuse to start, naming the bound
                    # and the credential source that never returned.
                    raise TimeoutError(
                        f"leader connection factory did not return within "
                        f"{settings.reload_factory_timeout}s during worker bootstrap "
                        ", a worker that cannot establish its leader connection "
                        "must not boot. Check the credential provider behind "
                        "WorkerConnections.leader_conn_factory."
                    ) from exc
                if settings.pg_tcp_keepalive:
                    apply_keepalive_to_conn(leader_conn, label="leader")
            else:
                assert direct_dsn is not None  # guarded by _needs_pg_dsn
                _direct_leader = direct_dsn
                _leader_command_timeout = settings.dispatcher_command_timeout

                async def _leader_dsn_factory() -> asyncpg.Connection:
                    # command_timeout is applied here, not at the leader.py call
                    # sites: every leader connection (election conn, cron,
                    # monitor) goes through this factory on a stock deployment,
                    # so this is the only place the timeout cannot be bypassed.
                    return await open_dedicated_conn(
                        _direct_leader,
                        label="leader",
                        apply_keepalive=settings.pg_tcp_keepalive,
                        command_timeout=_leader_command_timeout,
                        connect_timeout=settings.pg_connect_timeout,
                        direct_tls=settings.pg_direct_tls,
                    )

                resolved_leader_factory = _leader_dsn_factory
                leader_conn = await resolved_leader_factory()

            deps.leader_conn = leader_conn
            deps.leader_conn_factory = resolved_leader_factory

            # Same push-at-open guard as notify_conn: a failure in any later
            # open step (the redis factory) unwinds the stack with this guard
            # already registered.
            if owns_leader:

                async def _close_leader_conn() -> None:
                    conn = deps.leader_conn
                    if conn is not None:
                        await close_conn_bounded(conn, "leader", CLOSE_TIMEOUT_SECS)
                        deps.leader_conn = None

                incremental_stack.push_async_callback(_close_leader_conn)

        # ── redis_client ───────────────────────────────────────────────
        redis_client: redis_async.Redis | None = None  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; the type arg cannot be supplied without a stubs update.
        owns_redis = False
        if conns.redis_client is not None:
            redis_client = conns.redis_client  # caller-owned
        elif conns.redis_client_factory is not None:
            # Why bounded: this open runs before any watchdog is armed, so
            # an unbounded factory call wedges worker startup with nothing
            # to detect or recover it. reload_factory_timeout is the same
            # bound the notify and leader factory opens above and the
            # reload path apply to every factory call, not a second
            # mechanism. The redis_url path below needs none of this: it is
            # static-URL only and from_url is lazy (no network round trip at
            # construction), while a credential-backed factory fetches one
            # credential before it returns.
            try:
                redis_client = await asyncio.wait_for(
                    conns.redis_client_factory(),
                    timeout=float(settings.reload_factory_timeout),
                )
            except TimeoutError as exc:
                # Bootstrap is fatal: a worker wired with a redis factory
                # must refuse to start when the factory cannot deliver a
                # client, naming the bound and the credential source that
                # never returned.
                raise TimeoutError(
                    f"redis client factory did not return within "
                    f"{settings.reload_factory_timeout}s during worker bootstrap "
                    ", a worker wired with a redis client factory must not "
                    "boot with no client. Check the credential provider behind "
                    "WorkerConnections.redis_client_factory."
                ) from exc
            owns_redis = True
        elif settings.redis_url is not None:
            from taskq._redis_client import (
                build_redis_client,  # Why: runtime import guarded by settings.redis_url; the [redis] extra is optional at module scope
            )

            redis_client = build_redis_client(
                str(settings.redis_url),
                protocol=settings.redis_protocol,
            )
            owns_redis = True
        deps.redis_client = redis_client

        # Why here: TASKQ_RELOAD_INTERVAL / SIGHUP only rotate resources that
        # have a factory on deps, and the DSN fallbacks above are stored for
        # notify/leader only, they reconnect with the same static DSN
        # credential. A worker configured to rotate on a schedule but with no
        # credential provider wired in therefore rotates nothing while logging
        # a healthy-looking "credentials-reloaded". Say so once, at startup.
        if settings.reload_interval is not None and not any(
            (
                conns.dispatcher_pool_factory,
                conns.heartbeat_pool_factory,
                conns.worker_pool_factory,
                conns.notify_conn_factory,
                conns.leader_conn_factory if settings.leader_enabled else None,
                conns.redis_client_factory,
            )
        ):
            logger.warning(
                "reload-interval-set-without-credential-provider",
                kind="reload_interval_without_provider",
                reload_interval=settings.reload_interval,
                reason=(
                    "every connection is DSN-built, so a scheduled reload rebuilds "
                    "connections with the same static credential"
                ),
                remedy=(
                    "set TASKQ_PG_CREDENTIAL_PROVIDER (and TASKQ_REDIS_CREDENTIAL_PROVIDER) "
                    "or pass connections=WorkerConnections(...); see "
                    "docs/guides/managed-identities.md"
                ),
            )

        # lifo teardown guards for the TaskQ-owned redis client. The
        # dedicated conns above already registered theirs at open time;
        # no open step can fail between the redis build and this push,
        # so the redis guards need no window of their own.
        # orchestrate_shutdown closes and nulls a TaskQ-owned leader_conn early
        # (to release the advisory lock before the SIGTERM budget expires), and
        # reload_credentials swaps conns/pools mid-run. Every guard reads
        # through ``deps`` at teardown time (never a captured instance), so
        # they close whatever is current and never double-close.
        # Caller-owned resources are never closed here.
        if owns_redis and redis_client is not None:

            async def _close_redis_client() -> None:
                # Closes through ``deps.redis_client``, not the startup
                # instance, so a client swapped in by reload_credentials is
                # the one closed here (reload drains the old one itself).
                # Mirrors the notify/leader guards above: bounded close, then
                # null the attr so nothing can touch the closed client after
                # teardown.
                client = deps.redis_client
                if client is not None:
                    await close_redis_bounded(client, "worker", CLOSE_TIMEOUT_SECS)
                    deps.redis_client = None

            incremental_stack.push_async_callback(_close_redis_client)

            async def _drain_pending_publishes() -> None:
                """Give in-flight fire-and-forget progress publishes a bounded
                window to finish before the Redis client closes underneath them."""
                if deps.pending_publish_tasks:
                    await asyncio.wait(
                        deps.pending_publish_tasks, timeout=PUBLISH_DRAIN_TIMEOUT_SECS
                    )

            incremental_stack.push_async_callback(_drain_pending_publishes)

        try:
            yield deps
        finally:
            # After exit the stack is closed, a late reload_credentials call
            # must fail fast instead of registering new pools on a dead stack
            # (they would never be closed).
            deps._exit_stack = None


# ── Internal helpers ───────────────────────────────────────────────────


def _needs_pg_dsn(
    conns: WorkerConnections, *, for_direct: bool, include_leader: bool = True
) -> bool:
    """True if any direct/pooled role still needs the DSN fallback.

    When a role has a concrete resource or a factory, the DSN for that
    role is never read.  ``for_direct=True`` checks the direct roles
    (dispatcher, heartbeat, notify, and leader when ``include_leader`` is
    True); ``for_direct=False`` checks worker_pool.  The direct DSN is
    needed if *any* active direct role falls back.
    """
    if for_direct:
        direct_roles = [
            (conns.dispatcher_pool, conns.dispatcher_pool_factory),
            (conns.heartbeat_pool, conns.heartbeat_pool_factory),
            (conns.notify_conn, conns.notify_conn_factory),
        ]
        if include_leader:
            direct_roles.append((conns.leader_conn, conns.leader_conn_factory))
        return any(concrete is None and factory is None for concrete, factory in direct_roles)
    return conns.worker_pool is None and conns.worker_pool_factory is None


async def _probe_pool_capabilities(
    pool: asyncpg.Pool,
    settings: WorkerSettings,
    *,
    prefer_sql: bool,
    context: str,
) -> PgCapabilities:
    """Probe *pool* for TaskQ's PostgreSQL floor before anything is built on it.

    The bounded checkout and the probe share the dispatcher command bound:
    the probe runs before any watchdog, so a saturated caller pool and a
    fallback query that stops answering are the same startup hang to bound.

    *prefer_sql* is the caller's per-role pooler answer (from
    :func:`~taskq.connections.role_reaches_pooler`): under a transaction-mode
    pooler the startup ``server_version`` is the pooler's answer, not evidence
    about the server behind it, while a direct role keeps the zero-RTT metadata
    read.

    :param context: the clause the timeout message names the wait as (e.g.
        ``during worker startup``), so a caller can tell a boot refusal from
        a rotation refusal.
    """
    try:
        async with asyncio.timeout(settings.dispatcher_command_timeout):
            async with _bounded_checkout(pool, "pg-capabilities") as caps_conn:
                return require_supported_pg(
                    await probe_pg_capabilities(caps_conn, prefer_sql=prefer_sql),
                    context=context,
                )
    except TimeoutError as exc:
        raise TimeoutError(
            "PostgreSQL capability probe timed out after "
            f"{settings.dispatcher_command_timeout}s {context}; "
            "check the server or pooler connection, then retry."
        ) from exc


async def _resolve_pool(
    concrete: asyncpg.Pool | None,
    factory: PoolFactory | None,
    dsn_factory: PoolFactory | None,
    stack: AsyncExitStack,
    *,
    settings: WorkerSettings,
    label: str,
    host: str | None = None,
) -> asyncpg.Pool:
    """Resolve a pool from concrete / user factory / DSN factory and register teardown.

    * ``concrete``, caller-owned; returned as-is, never closed by TaskQ.
    * ``factory``, user-provided zero-arg async factory; TaskQ-owned.
    * ``dsn_factory``, TaskQ-built DSN fallback factory; TaskQ-owned.

    Exactly one of the three must be non-``None``; the caller ensures this
    by building ``dsn_factory`` only when the DSN is available and the role
    is not overridden. TaskQ-owned pools register a bounded-close callback
    (:func:`taskq._close.close_pool_bounded`) on ``stack`` for LIFO teardown.

    The user-factory call is bounded by ``settings.reload_factory_timeout``:
    it runs before any watchdog is armed, and the same bound already governs
    every other pool factory call (the reload path, the bootstrap slot-pool
    open). The DSN fallback needs none of this, asyncpg's own connect
    timeout bounds ``create_pool``.
    """
    if concrete is not None:
        logger.info("pool-using-provided", pool=label, ownership="caller")
        # The role's occupancy gauge follows whichever pool serves the role,
        # caller-owned included: what it reports is the role's pressure, not
        # the pool's provenance. Teardown unregisters without closing it.
        set_pool_occupancy_source(label, concrete)
        stack.callback(clear_pool_occupancy_source, label, concrete)
        return concrete
    if factory is not None:
        try:
            pool = await asyncio.wait_for(factory(), timeout=float(settings.reload_factory_timeout))
        except TimeoutError as exc:
            # Bootstrap is fatal: a worker that cannot open a role pool
            # must refuse to start, naming the pool and the credential
            # source that never returned.
            raise TimeoutError(
                f"{label} pool factory did not return within "
                f"{settings.reload_factory_timeout}s during worker bootstrap "
                f", a worker that cannot open its {label} pool must not "
                "boot. Check the credential provider behind "
                f"WorkerConnections.{label}_pool_factory."
            ) from exc
    else:
        assert dsn_factory is not None, (
            f"{label} pool has no source, provide a concrete pool, factory, or DSN"
        )
        pool = await dsn_factory()

    async def _close_pool(p: asyncpg.Pool = pool, lbl: str = label) -> None:
        # Why default-arg binding: keeps this closure loop-safe, matching the
        # reload_credentials registration site (a late-bound capture inside
        # that loop would close the wrong pool).
        # The role's occupancy gauge must stop reading a pool nothing serves;
        # the identity check makes that a no-op once a reload has re-pointed it.
        clear_pool_occupancy_source(lbl, p)
        # Why module-global reads at call time: tests monkeypatch
        # close_pool_bounded / CLOSE_TIMEOUT_SECS as observation
        # and timeout-shrink seams.
        await close_pool_bounded(p, lbl, CLOSE_TIMEOUT_SECS)

    # Why a pushed callback instead of stack.enter_async_context(pool):
    # Pool.__aexit__ closes unbounded; the bounded helper above terminates
    # on timeout so a dead PG cannot wedge final teardown.
    stack.push_async_callback(_close_pool)
    set_pool_occupancy_source(label, pool)
    logger.info(
        "pool-opened",
        pool=label,
        ownership="factory" if factory is not None else "dsn",
        host=host,
    )
    return pool


# ── SIGHUP credential hot-reload ────────────────────────────────────────


async def reload_credentials(
    deps: WorkerDeps,
    *,
    drain_timeout: float = 5.0,
    factory_timeout: float = 30.0,
) -> tuple[list[str], list[str]]:
    """Hot-swap every factory-backed PG pool, dedicated connection, and Redis
    client on *deps* with freshly-built replacements.

    No longer *required* for Postgres token refresh: the :mod:`taskq.auth`
    factories pass ``password=`` to asyncpg as an async callable, so every
    physical connection already authenticates with a freshly fetched
    credential. This remains the way to force a full pool rebuild - dropping
    sessions opened under a revoked credential, and picking up a **changed
    username**, which asyncpg resolves once per pool and cannot refresh per
    connection.

    For each factory-backed resource:
    0. Await ``deps.reload_drain`` (when registered) BEFORE anything is
       swapped: a resource that must be released while the old pools are
       still open — the workflow deps' generation rotation — gets its bounded
       drain here, ordered strictly before every old-pool close below. Every
       old pool's close then waits (bounded by ``drain_timeout``, through
       ``deps.reload_gate``) for the claims admitted on that pool, so a pool
       is never closed under a claim it still owes.
    1. Build a new resource by calling the factory (which fetches a fresh
       credential, AAD token, AWS IAM token, Vault dynamic creds), bounded
       by ``factory_timeout`` so a hung token endpoint cannot wedge the
       reload (and, via the coordinator, all future SIGHUPs).
    2. Atomically swap it onto ``deps``.
    3. Close the old resource in a background task with a bounded drain
       timeout, in-flight queries on old pool connections are given
       ``drain_timeout`` seconds to finish before the old pool is
       terminated.

    The replacement for every role pool is probed for TaskQ's PostgreSQL
    floor before step 2, and its capabilities are published with it: a
    rotation can land on a different server (a failover target, a cluster
    rolled back a major), and a below-floor one is refused as a failed
    resource - logged, closed, and the serving pool left in place - rather
    than taking the place of a healthy pool. Probing every role (not only the
    worker pool) is what keeps a partial rotation from leaving a role's
    checkouts answered by the server the previous pool reached.

    Resources that are caller-owned (no factory stored on ``deps``) are
    skipped, the caller is responsible for their lifecycle.

    ``notify_conn`` is rebuilt through the listener's
    ``reconnect_notify_conn`` helper, which re-issues LISTEN and
    re-registers callbacks. A running maintenance leader registers
    ``deps.leader_reload_fn`` and rotates ``leader_conn``, its monitor conn and
    its cron conn in place on fresh credentials, keeping leadership. Without
    that hook (standalone callers), ``leader_conn`` is closed and nulled so the
    election loop observes the None, stands down, and reopens through
    ``leader_conn_factory`` on its next tick.

    New pools are registered on ``deps._exit_stack`` (the ``AsyncExitStack``
    from ``open_worker_deps``) for LIFO teardown at shutdown. Old pools are
    closed in the background and do not sit on the stack.

    Each resource is reloaded independently, a factory failure for one
    (e.g. a transient credential-fetch error) is logged
    (``credential-reload-resource-failed``) and does not abort the
    remaining resources or raise out of this function; that resource
    keeps its current (not-yet-expired) pool/connection until the
    next SIGHUP.

    Concurrent invocations are serialized on ``deps.reload_lock``: a
    second call while one is in flight returns ``([], [])`` immediately
    rather than double-draining pools and leaking replacements.

    Returns ``(reloaded, failed)``, the resource labels that were and
    were not rotated. A non-empty ``failed`` list means a partial reload;
    the operator can send SIGHUP again to retry.

    This function is triggered by the SIGHUP handler installed by
    :func:`~taskq.worker.shutdown.install_signal_handlers` and run by the
    reload coordinator loop in :func:`~taskq.worker._bootstrap._main`.
    """
    stack = deps._exit_stack
    if stack is None:
        raise RuntimeError(
            "reload_credentials called outside of open_worker_deps, deps._exit_stack is None"
        )

    if deps.reload_lock.locked():
        logger.info("credential-reload-skipped", reason="reload-already-in-progress")
        return [], []

    async with deps.reload_lock:
        reloaded: list[str] = []
        failed: list[str] = []

        # ── pre-swap drains ────────────────────────────────────────
        # Resources a reload must release BEFORE the old pools close get
        # their turn here: the workflow deps' generation rotation drains
        # in-flight bodies (bounded) and releases the superseded instance, so
        # a slow body can still finish against an open pool and the release
        # is ordered strictly before ``_drain_old_pool`` below. Fully
        # independent of the credential factories: a settings reload with no
        # PG provider configured drains exactly the same way.
        drain = deps.reload_drain
        if drain is not None:
            try:
                await drain(drain_timeout)
            except Exception as exc:
                # A failing drain is reported with its cause and must not
                # abort the rotation: the pools below are still rebuilt, and
                # the operator can SIGHUP again for the missed drain.
                logger.warning(
                    "credential-reload-drain-failed",
                    kind="credential_reload_drain_failed",
                    error=repr(exc),
                )

        # ── Pools ──────────────────────────────────────────────────
        # Each pool is reloaded independently, a factory failure for one
        # (e.g. a transient credential-fetch error) is logged and does not
        # abort the remaining resources. Without this, a single flaky
        # provider call would silently leave later pools/conns on stale
        # credentials with no indication anything was skipped.
        for label, pool_attr, factory_attr in (
            ("dispatcher", "dispatcher_pool", "dispatcher_pool_factory"),
            ("heartbeat", "heartbeat_pool", "heartbeat_pool_factory"),
            ("worker", "worker_pool", "worker_pool_factory"),
            ("slot", "slot_pool", "slot_pool_factory"),
        ):
            factory: PoolFactory | None = getattr(deps, factory_attr)
            if factory is None:
                continue
            new_pool: asyncpg.Pool | None = None
            capabilities: PgCapabilities | None = None
            published = False
            try:
                old_pool: asyncpg.Pool = getattr(deps, pool_attr)
                # Until the pool above (see `published`) is in place, the lease
                # the factory just recorded belongs to a replacement that can
                # still be refused by the probe or abandoned to cancellation.
                with rollback_unpublished_lease(factory):
                    new_pool = await asyncio.wait_for(factory(), timeout=factory_timeout)
                    # A rotation can land on another server (a failover target, or
                    # a cluster rolled back a major), and this replacement is what
                    # every checkout of this role will run against. Probe it BEFORE
                    # publishing: a server below the floor must be refused while the
                    # healthy pool keeps serving, not after it has taken the old
                    # pool's place and that pool is draining. Every role is probed,
                    # not just the worker pool: a partial rotation that swapped only
                    # the dispatcher's pool must not leave that role's checkouts
                    # answered by the previous server.
                    capabilities = await _probe_pool_capabilities(
                        new_pool,
                        deps.settings,
                        prefer_sql=role_reaches_pooler(
                            deps.settings, direct_role=label != "worker"
                        ),
                        context=f"before accepting the rotated {label} pool",
                    )

                    async def _close_pool(p: asyncpg.Pool = new_pool, lbl: str = label) -> None:
                        # Why default-arg binding: this closure is defined inside
                        # the pool loop, a late-bound capture of new_pool/label
                        # would close the last iteration's pool N times and leak
                        # the rest.
                        if lbl == "slot":
                            clear_slot_pool_occupancy_source(p)
                        else:
                            clear_pool_occupancy_source(lbl, p)
                        await close_pool_bounded(p, lbl, CLOSE_TIMEOUT_SECS)

                    # Same bounded-teardown contract as _resolve_pool: never an
                    # unbounded enter_async_context close.
                    stack.push_async_callback(_close_pool)
                    setattr(deps, pool_attr, new_pool)
                    if label == "slot":
                        set_slot_pool_occupancy_source(new_pool)
                    else:
                        set_pool_occupancy_source(label, new_pool)
                    if label == "worker":
                        deps.pg_capabilities = capabilities
                    published = True
                _drain_old_pool(old_pool, label, drain_timeout, gate=deps.reload_gate)
                reloaded.append(label)
            except asyncio.CancelledError:
                # Cancellation is not a per-resource reload failure: propagate
                # it, but still release a factory-built pool whose capability
                # probe was interrupted before publication.
                if new_pool is not None and not published:
                    await close_pool_bounded(new_pool, f"{label}-rejected", CLOSE_TIMEOUT_SECS)
                raise
            except Exception as exc:
                # A replacement this function built but never published is
                # TaskQ-owned (the factory's), so it must not leak when the
                # probe refuses it or the publish below fails.
                if new_pool is not None and not published:
                    await close_pool_bounded(new_pool, f"{label}-rejected", CLOSE_TIMEOUT_SECS)
                logger.warning(
                    "credential-reload-resource-failed",
                    kind="credential_reload_resource_failed",
                    resource=label,
                    error=repr(exc),
                )
                failed.append(label)

        # ── notify_conn ────────────────────────────────────────────
        # Caller-owned notify_conn has no factory, nothing to rotate, so
        # skip cleanly (never record a spurious failure). When a factory
        # exists, prefer the listener's callback-aware reconnect closure
        # (re-issues LISTEN + re-registers callbacks); fall back to a
        # direct swap when the listener isn't running.
        if deps.notify_conn_factory is None:
            pass
        else:
            new_notify: asyncpg.Connection | None = None
            try:
                if deps.notify_reconnect_fn is not None:
                    await asyncio.wait_for(deps.notify_reconnect_fn(), timeout=factory_timeout)
                    reloaded.append("notify_conn")
                else:
                    # Listener not started yet (or already stopped), swap directly.
                    notify_factory = deps.notify_conn_factory
                    old_notify = deps.notify_conn
                    # Until `deps.notify_conn` names it, the lease the factory
                    # recorded belongs to a connection the LISTEN below can
                    # still refuse.
                    with rollback_unpublished_lease(notify_factory):
                        new_notify = await asyncio.wait_for(
                            notify_factory(), timeout=factory_timeout
                        )
                        if deps.settings.pg_tcp_keepalive:
                            apply_keepalive_to_conn(new_notify, label="notify")
                        channel = wake_channel(deps.settings.schema_name)
                        # Why bounded: a freshly built conn can complete the
                        # factory handshake and still black-hole on the LISTEN
                        # execute. notify_listener_setup_timeout is the same
                        # bound the bootstrap open and the reconnect loop apply
                        # to the identical execute, not a second mechanism;
                        # exhaustion follows this path's failure style: the
                        # resource is logged and marked failed, the reload
                        # continues.
                        await asyncio.wait_for(
                            new_notify.execute(f'LISTEN "{channel}"'),
                            timeout=float(deps.settings.notify_listener_setup_timeout),
                        )
                        deps.notify_conn = new_notify
                    if old_notify is not None and old_notify is not new_notify:
                        _drain_old_conn(old_notify, "notify", drain_timeout)
                    reloaded.append("notify_conn")
            except asyncio.CancelledError:
                # The factory's connection is TaskQ-owned until publication.
                # A cancelled LISTEN must not strand it beside the live one.
                if new_notify is not None and deps.notify_conn is not new_notify:
                    await close_conn_bounded(new_notify, "notify-rejected", CLOSE_TIMEOUT_SECS)
                raise
            except Exception as exc:
                if new_notify is not None and deps.notify_conn is not new_notify:
                    await close_conn_bounded(new_notify, "notify-rejected", CLOSE_TIMEOUT_SECS)
                logger.warning(
                    "credential-reload-resource-failed",
                    kind="credential_reload_resource_failed",
                    resource="notify_conn",
                    error=repr(exc),
                )
                failed.append("notify_conn")

        # ── leader_conn ────────────────────────────────────────────
        # A running maintenance leader registers leader_reload_fn and rotates
        # its three leader-owned connections in place, keeping its lease row,
        # leadership flag and leader-sampled gauges intact. Standalone callers
        # without that hook keep the bounded close-and-null path: the election
        # loop observes the missing conn, stands down, and reopens through
        # leader_conn_factory on its next tick.
        if deps.leader_conn_factory is not None and deps.owns_leader_conn:
            leader_reload = deps.leader_reload_fn
            old_leader: asyncpg.Connection | None = None
            if leader_reload is None:
                async with deps.leader_conn_lock:
                    # The first hook check can be stale after this lock wait:
                    # a starting leader may have registered while we parked.
                    # Select the fallback and detach atomically with this recheck.
                    leader_reload = deps.leader_reload_fn
                    if leader_reload is None and deps.leader_conn is not None:
                        old_leader = deps.leader_conn
                        deps.leader_conn = None
                        release_active_lease(deps.leader_conn_factory, "leader")
            if leader_reload is not None:
                leader_reloaded, leader_failed = await leader_reload(
                    drain_timeout=drain_timeout,
                    factory_timeout=factory_timeout,
                )
                reloaded.extend(leader_reloaded)
                failed.extend(leader_failed)
            elif old_leader is not None:
                try:
                    await asyncio.wait_for(old_leader.close(), timeout=drain_timeout)
                except asyncio.CancelledError:
                    with suppress(Exception):
                        if not old_leader.is_closed():
                            old_leader.terminate()
                    raise
                except TimeoutError:
                    logger.warning(
                        "conn-drain-timeout", label="leader", drain_timeout=drain_timeout
                    )
                    _terminate_conn_background(old_leader)
                except Exception as exc:
                    logger.warning("conn-drain-error", label="leader", error=repr(exc))
                reloaded.append("leader_conn")

        # ── Redis ──────────────────────────────────────────────────
        if deps.redis_client_factory is not None:
            deadline = asyncio.timeout(factory_timeout)
            try:
                old_redis = deps.redis_client
                async with deadline:
                    new_redis = await deps.redis_client_factory()
                deps.redis_client = new_redis
                if old_redis is not None:
                    _drain_old_redis(old_redis, drain_timeout)
                reloaded.append("redis_client")
            except TimeoutError as exc:
                provider = credential_provider_of(deps.redis_client_factory)
                provider_name = type(provider).__name__ if provider is not None else None
                if deadline.expired():
                    source = f" ({provider_name})" if provider_name is not None else ""
                    logger.warning(
                        "credential-reload-resource-failed",
                        kind="credential_reload_resource_failed",
                        resource="redis_client",
                        timeout_s=factory_timeout,
                        provider=provider_name,
                        error=(
                            f"redis client factory{source} did not return within {factory_timeout}s"
                        ),
                    )
                else:
                    logger.warning(
                        "credential-reload-resource-failed",
                        kind="credential_reload_resource_failed",
                        resource="redis_client",
                        provider=provider_name,
                        error=repr(exc),
                    )
                failed.append("redis_client")
            except Exception as exc:
                logger.warning(
                    "credential-reload-resource-failed",
                    kind="credential_reload_resource_failed",
                    resource="redis_client",
                    error=repr(exc),
                )
                failed.append("redis_client")

        logger.info(
            "credentials-reloaded",
            kind="credentials_reloaded",
            resources=reloaded,
            failed=failed,
            drain_timeout=drain_timeout,
        )
        return reloaded, failed


def _drain_old_pool(
    pool: asyncpg.Pool,
    label: str,
    drain_timeout: float,
    *,
    gate: ReloadGate | None = None,
) -> None:
    """Close an old pool in the background with a bounded drain timeout.

    Delegates to :func:`taskq._close.close_pool_bounded` with
    ``family="drain"`` (the ``pool-drain-*`` event family) rather than
    hand-rolling a close - the pre-delegation twin of that helper drifted
    exactly the way hand-rolled copies do, and the redis drain's unbounded
    retry leak (see :func:`_drain_old_redis`) is what that drift class
    looks like when it bites. On timeout the pool is *terminated*:
    ``close()`` waits for checked-out connections to be released, which a
    stuck holder can delay indefinitely, keeping old-credential sessions
    alive past the rotation point; ``terminate()`` kills them immediately.

    ``gate`` is the reload/claim gate: the close is DEFERRED, bounded by
    ``drain_timeout``, until the claims admitted on this exact pool finish,
    so a claim that was admitted while the reload drained keeps serving on the
    pool it was given. The bound expiring force-closes it (the documented
    escape hatch); the claims' own recovery then owns their failure.
    """

    async def _close() -> None:
        if gate is not None and not await gate.await_quiet(pool, drain_timeout=drain_timeout):
            logger.warning(
                "pool-drain-claims-timeout",
                kind="pool_drain_claims_timeout",
                pool=label,
                drain_timeout=drain_timeout,
            )
        await close_pool_bounded(pool, label, drain_timeout, family="drain")

    _t = asyncio.create_task(_close())
    _drain_tasks.add(_t)
    _t.add_done_callback(_drain_tasks.discard)


async def _close_drained_conn(
    conn: asyncpg.Connection,
    label: str,
    drain_timeout: float,
    *,
    gate: ReloadGate | None = None,
) -> None:
    """Wait for *conn*'s in-flight wire operations, then close it bounded.

    When *gate* is provided the wait is bounded by ``drain_timeout``; expiry
    logs ``conn-drain-timeout`` and terminates immediately rather than paying a
    second close wait inside :func:`taskq._close.close_conn_bounded`. A
    cancellation during the wait or close terminates the captured connection
    before propagating, so a cancelled drain cannot leak its socket.
    """
    try:
        if gate is not None and not await gate.await_quiet(conn, drain_timeout=drain_timeout):
            logger.warning(
                "conn-drain-timeout",
                kind="conn_drain_timeout",
                label=label,
                drain_timeout=drain_timeout,
            )
            with suppress(Exception):
                if not conn.is_closed():
                    conn.terminate()
            return
        await close_conn_bounded(conn, label, drain_timeout, family="drain")
    except asyncio.CancelledError:
        with suppress(Exception):
            if not conn.is_closed():
                conn.terminate()
        raise


def _drain_old_conn(
    conn: asyncpg.Connection,
    label: str,
    drain_timeout: float,
    *,
    gate: ReloadGate | None = None,
) -> None:
    """Close an old dedicated connection in the background; terminate on timeout.

    Delegates to :func:`_close_drained_conn` / :func:`taskq._close.close_conn_bounded`
    with ``family="drain"`` (the ``conn-drain-*`` event family), mirroring
    :func:`_drain_old_pool` and :func:`_drain_old_redis` - all three drains
    share one bounded-close implementation in ``taskq._close``.
    """

    async def _close() -> None:
        await _close_drained_conn(conn, label, drain_timeout, gate=gate)

    def _finish(task: asyncio.Task[None]) -> None:
        _drain_tasks.discard(task)
        if task.cancelled():
            # A task cancelled before its first step never enters the drain
            # body's own handler; terminate the captured connection here too.
            with suppress(Exception):
                if not conn.is_closed():
                    conn.terminate()

    _t = asyncio.create_task(_close())
    _drain_tasks.add(_t)
    _t.add_done_callback(_finish)


def _terminate_conn_background(conn: asyncpg.Connection) -> None:
    """Terminate a connection whose graceful close already timed out."""

    async def _terminate() -> None:
        with suppress(Exception):
            conn.terminate()

    _t = asyncio.create_task(_terminate())
    _drain_tasks.add(_t)
    _t.add_done_callback(_drain_tasks.discard)


def _drain_old_redis(client: object, drain_timeout: float) -> None:
    """Close an old Redis client in the background, bounded.

    Delegates to :func:`taskq._close.close_redis_bounded` rather than
    hand-rolling a close. The previous implementation retried ``aclose()``
    with no bound after the bounded attempt had already timed out:

        except TimeoutError:
            logger.warning("redis-drain-timeout", ...)
            with suppress(Exception):
                await client.aclose()      # unbounded

    ``suppress`` catches exceptions; it cannot stop a call that never returns.
    The first ``aclose()`` times out precisely BECAUSE the socket is wedged --
    an Azure Cache failover mid-rotation leaves a half-dead connection -- so
    the retry hangs on exactly the condition that caused the timeout. Because
    the task is fire-and-forget in a module-level set, that leaked one task
    plus one unclosed socket per credential rotation for the life of the
    process. A slow leak rather than a hang: it never blocked the reload or
    shutdown, which is what kept it invisible.

    The pool and conn sibling drains now delegate to
    ``taskq._close.close_pool_bounded`` / ``close_conn_bounded`` the same
    way (``family="drain"``); they call ``terminate()`` on timeout, which is
    bounded and non-blocking. Redis has no ``terminate()`` equivalent, which
    is why a retry was reached for here; the correct answer is to give up,
    which is what ``close_redis_bounded`` does.
    """

    async def _close() -> None:
        await close_redis_bounded(client, "reload-drain", drain_timeout)  # type: ignore[arg-type]  # Why: object erasure boundary; redis-py Redis satisfies the _AsyncCloseable protocol at runtime.

    _t = asyncio.create_task(_close())
    _drain_tasks.add(_t)
    _t.add_done_callback(_drain_tasks.discard)
