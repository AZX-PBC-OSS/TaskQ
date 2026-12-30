"""Dispatch per-job DI dispatch.

:func:`dispatch_one_job` composes :func:`build_actor_scope` with
:func:`consume_one_job` so the worker's per-job dispatch path is DI-aware:
actors with ``Annotated[T, Scope.X]`` parameters receive resolved instances
at dispatch time, scoped to their effective scope, with TRANSIENT teardown
running per invocation.

The dispatch SQL constants and the ``dispatch_batch`` asyncpg helper live
in :mod:`taskq.backend._dispatch_sql` (backend layer).  This module
imports them from there since worker → backend is the correct layer
direction.
"""

import asyncio
import time
import weakref
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, suppress
from datetime import timedelta
from typing import TYPE_CHECKING, Final, cast
from uuid import UUID

import asyncpg
import structlog
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import BaseModel

from taskq._decisions import as_decision_sink
from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._di.scopes import (
    LoopScope,
    ProcessScope,
    ThreadScope,
    build_actor_scope,
)
from taskq._json import dumps as _json_dumps
from taskq._shield import (
    _log_detached_failure,  # pyright: ignore[reportPrivateUsage]  # Why: the shared detached-shield-outcome retriever; _run_sync_actor_tracked's thread task is a detached inner exactly like a terminal write (see that helper's docstring).
)
from taskq._validation import validate_actor_payload
from taskq.actor import ActorRef
from taskq.backend._protocol import Backend, ConnLike, JobRow
from taskq.backend.clock import Clock
from taskq.batch import apply_batch_terminal_outcome
from taskq.client._enqueuer import SubJobEnqueuer, resolve_job_lineage
from taskq.connections import unwrap_physical_conn
from taskq.constants import DEFAULT_MAX_RETRY_BACKOFF
from taskq.context import JobContext
from taskq.exceptions import SystemExitCarrierError, unwrap_system_exit
from taskq.obs import (
    ConsumedOutcome,
    ErrorReporter,
    bind_job_context,
    get_logger,
    otel_enabled,
    record_consumed_message,
    record_process_duration,
    record_queue_wait,
    record_slot_pool_acquire_failure,
    safe_start_span,
    safe_str,
)
from taskq.ratelimit.refs import KeyedReservationRef, QueuePartitionReservationRef
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import ActorConfigLike
from taskq.worker._bootstrap import (  # pyright: ignore[reportPrivateUsage]  # Why: _registered_connection_init_hook is the single reader of the registry half of the with_connection_init channel; bootstrap uses it at pool build and dispatch needs the same probe for pools bootstrap did not build. No cycle: _bootstrap does not import dispatch.
    _registered_connection_init_hook,
)
from taskq.worker._consumer import (
    _log as _consumer_log,  # pyright: ignore[reportPrivateUsage]  # Why: the job-bound logger is built once here and handed to consume_one_job; binding it off the consumer's own logger keeps the `logger` field on every job line exactly what consume_one_job binds by default.
)
from taskq.worker._consumer import (
    bind_job_log,
    consume_one_job,
)
from taskq.worker._handlers import (
    _TERMINAL_WRITE_INFRA_EXCEPTIONS,  # pyright: ignore[reportPrivateUsage]  # Why: dispatch_one_job's direct-call path for _handle_generic_exception needs the same infra guard as _run_terminal_path to prevent false terminal Redis publishes and exception mislabeling.
    AttemptOutcome,
    _disown_job,  # pyright: ignore[reportPrivateUsage]  # Why: same rationale as _TERMINAL_WRITE_INFRA_EXCEPTIONS above.
    _handle_generic_exception,  # pyright: ignore[reportPrivateUsage]  # Why: _handle_generic_exception implements the same exception→retry/fail routing as consume_one_job's inner handlers; dispatch_one_job needs it for di-resolution failures that escape consume_one_job's own try/except.
    _log_terminal_write_failed,  # pyright: ignore[reportPrivateUsage]  # Why: same rationale as _TERMINAL_WRITE_INFRA_EXCEPTIONS above.
)
from taskq.worker._isolate import _AcquiredSlot
from taskq.worker._watchdog import (  # pyright: ignore[reportPrivateUsage]  # Why: the tracked-handle registry is the dispatch layer's designated writer surface (see register_tracked_actor_handle's contract); no cycle: _watchdog imports nothing from the worker consumer side.
    register_tracked_actor_handle,
)
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import POOL_INFRA_EXCEPTIONS, WorkerDeps
from taskq.worker.queue_caps import warn_queue_partition_footguns

if TYPE_CHECKING:
    import redis.asyncio as redis_async

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


def _redis_client_type() -> "type[redis_async.Redis] | None":
    """The LOOP-scope key a registered Redis client is cached under, or
    ``None`` when the redis extra is not installed, resolved once at
    import, the same shape as the consumer's dependency-exception family,
    so no dispatch pays an import (or, without the extra, an ImportError
    raise and a finder walk) per job."""
    try:
        import redis.asyncio as _redis_mod
    except ImportError:
        return None
    return _redis_mod.Redis


_REDIS_CLIENT_TYPE: Final["type[redis_async.Redis] | None"] = _redis_client_type()


async def _run_sync_actor_tracked(
    fn: Callable[..., object],
    actor_kwargs: dict[str, object],
    ctx: JobContext[BaseModel],
) -> object:
    """Run a sync actor in the default executor with an exit-tracked handle.

    ``asyncio.to_thread`` semantics exactly: same default executor, same
    contextvars copy: plus the one thing a bare await can never offer:
    the executor work is a task whose handle lands on the job's context
    (``ctx._sync_actor_task``), so a shutdown that cancels this await can
    later tell "the await was cancelled" (always true for a sync actor;
    the thread is unreachable from the loop) from "the actor body exited"
    (true only once the thread finished). Without the handle, every
    consumer-side release assumed the actor unwound with the await and
    handed the row to the fleet while the thread was still mid-body: the
    double-execution overlap the exit-proof machinery exists for.

    ``asyncio.shield``, not a bare await: the cancellation must detach the
    thread task rather than deliver to it: the executor thread cannot be
    interrupted either way, and a cancelled task would end in a
    CancelledError the parked shutdown path could mistake for the body's
    own exit. The shield leaves the task running to the thread's real
    outcome; the detached outcome is retrieved (and a late actor exception
    logged) by the same done-callback discipline
    :func:`taskq._shield.shield_with_retrieval` applies to a detached
    terminal write, so an actor that fails in the thread after a cancel is
    a visible signal, not asyncio "exception never retrieved" noise.

    ``SystemExit`` conversion (the ``_thread_body`` wrapper): an actor
    calling ``sys.exit()`` is a job-level failure, the actor's own bug,
    never a worker shutdown signal. Left raw, the executor thread task
    would end with ``SystemExit``, and CPython's ``Task.__step`` re-raises
    exactly ``(KeyboardInterrupt, SystemExit)`` bare after
    ``set_exception`` (``Handle._run`` re-raises the pair past the loop's
    generic handler), killing the event loop before this ``await`` (or the
    consumer's ``except BaseException`` attempt boundary) can run: the
    worker dies, the consumer teardown records the job ``cancelled``, and
    every co-resident sibling is cancelled with it. Raising
    :class:`taskq.exceptions.SystemExitCarrierError` (an ordinary
    ``Exception``) instead lets the outcome cross the task boundary as an
    attempt outcome; ``_dispatch_exception`` unwraps the carrier, so the
    row records the actor's own ``SystemExit``. ``KeyboardInterrupt`` is
    deliberately not converted: interpreter/operator intent, never an
    actor outcome (the same carve-out the consumer's attempt boundary
    applies), it propagates raw. Every other ``BaseException`` already
    stops at ``set_exception`` (no bare re-raise) and is delivered here
    unchanged, #399's contract.
    """

    loop = asyncio.get_running_loop()

    def _thread_body() -> object:
        try:
            value = fn(**actor_kwargs)
        except SystemExit as exc:
            # The record holds the carrier, so the rescue never re-raises
            # the raw pair into a task.
            carrier = SystemExitCarrierError(exc, source="actor")
            ctx._record_actor_body_outcome(None, carrier)
            raise carrier from exc
        except BaseException as exc:
            # KeyboardInterrupt and other BaseException stay raw (#399);
            # the record holds what the thread raised.
            ctx._record_actor_body_outcome(None, exc)
            raise
        else:
            ctx._record_actor_body_outcome(value, None)
            return value
        finally:
            # The thread's real finish time, stamped after the outcome
            # record on every path. The loop observes the thread's
            # completion late (the shielded await resumes only when the
            # loop next runs), so the rescue's stamp must come from here.
            # loop.time() is safe from the thread; earliest-wins keeps it
            # over the enforcement's later stamp.
            ctx._record_actor_body_finished_at(loop.time())

    thread_task: asyncio.Task[object] = asyncio.ensure_future(asyncio.to_thread(_thread_body))
    ctx._set_sync_actor_task(thread_task)
    # The process-wide twin of the ctx stash: the shutdown path's exit
    # gate (await_tracked_actor_reap) reads this registry to decide
    # whether the watchdog may be disarmed: a live thread here keeps it
    # armed past the TaskGroup, which is what makes the release hold's
    # exit window true by construction.
    register_tracked_actor_handle(thread_task)
    try:
        return await asyncio.shield(thread_task)
    except asyncio.CancelledError:
        thread_task.add_done_callback(_log_detached_failure)  # pyright: ignore[reportPrivateUsage]  # Why: the one shared detached-outcome retriever (taskq._shield): the sync actor task is a detached shield inner exactly like a terminal write.
        raise


# Why the shared pool-infra family (defined in taskq.worker.deps, the
# module that owns the pools): the acquire below runs no queries, so any
# member raised there is connect-time infrastructure, never a job
# outcome. Anything else propagates to the consumer loop's generic
# handler.


class SlotPoolAcquireError(Exception):
    """A consumer slot could not obtain a usable transaction connection.

    Infrastructure, not a job outcome: the job is already claimed and
    recovers by lock-lease expiry, so the consumer loop must not count
    this as a job failure. The bounded acquire (or slot-connection init
    hook) that raised is recorded and logged at the raise site; this type
    exists so the loop can route it around the failure accounting. The
    underlying cause stays chained (``__cause__``).
    """

    def __init__(self, *, acquire_timeout: float, detail: str | None = None) -> None:
        super().__init__(
            detail
            if detail is not None
            else f"could not acquire a slot-pool connection within {acquire_timeout}s"
        )


#: Process-local record of the physical connections the dispatch repair
#: path has already carried the registration's declared init hook to, the
#: exactly-once-per-physical-connection record for pools bootstrap did not
#: build (an injected/foreign pool leaves ``deps.slot_pool_connection_init``
#: unset). asyncpg 0.31.0's ``PoolConnectionProxy`` is ``__slots__``-sealed
#: (``('_con', '_holder')``) so a setattr marker on it raises
#: AttributeError and kills every dispatch; the record lives here instead,
#: keyed by the physical connection (weakly, so a closed connection is
#: forgotten with it and a fresh connection starts unmarked).
_SLOT_CONN_INIT_APPLIED: Final[weakref.WeakSet[asyncpg.Connection]] = weakref.WeakSet()


def _to_consumed_outcome(attempt_outcome: AttemptOutcome) -> ConsumedOutcome:
    """Map an AttemptOutcome onto the consumed-messages ``outcome`` label.

    The two sets differ by one value: ``"noop"``, a terminal write that
    matched nothing because the job moved underneath this worker. A noop
    consumed nothing, the re-dispatch records the real message and
    duration, so ``dispatch_one_job``'s finally block skips both
    job-outcome metrics for it, and a noop reaching this map is a caller
    defect, refused rather than relabelled. Every other value, ``scheduled``
    included, is recorded as itself: a snooze or retry released the row
    back to the queue, which is not abandonment.
    """
    if attempt_outcome == "noop":
        raise ValueError("a noop attempt consumed nothing and has no consumed-message outcome")
    return attempt_outcome


def _effective_reservations(
    reservations: Sequence[
        "str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation"
    ],
    queue: str,
    fairness_key: str | None,
    rl_registry: RateLimitRegistry | None,
    *,
    lease: timedelta,
) -> Sequence["str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation"]:
    """Prepend the fleet-wide admission terms for *queue*, if any are registered.

    Two internal terms, in this order, ahead of the actor's own declarations:

    - the queue-wide cap (the claim-time routing queue the caller resolves as
      ``job.claimed_routing_queue or job.queue``: a durable ``queue_override``
      first, otherwise the actor's stored assignment for an unpinned re-pended
      row, otherwise the row's own label; set via the ``max_concurrent``
      column on the queues table, read at worker startup and re-read live on
      every queue-control notification, see ``taskq.worker.queue_caps``), so
      :meth:`RateLimitRegistry.acquire_for_actor` acquires a slot before the
      actor runs. This caps total concurrent jobs for
      this queue across all workers, not just this one.
    - the queue partition's budget for this row's *fairness_key* (the
      ``max_concurrent_per_key`` column, only settable on a round-robin queue),
      which caps concurrency per tenant across the fleet. Transparent to actor
      code: no ``@actor`` change needed, and a row with no fairness key is its
      own ``'__null__'`` partition.

    Both are no-ops for a queue nobody capped. Reading them is in-process
    (membership and policy lookups), so a job on an uncapped queue pays no list
    copy, no query, and no policy work; the partition budget's reconcile, if
    one is owed, happens inside the acquire. *lease* is the same lease a job
    lock uses, so a dead worker's admission slots expire with its job locks.

    Hot-path notes: the membership test uses
    :meth:`RateLimitRegistry.has_reservation`, an O(1) lookup, not the
    ``reservations`` property, which defensively copies the whole dict and
    would make every job dispatch O(registry size).
    """
    if rl_registry is None:
        return reservations
    terms: list[
        str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation
    ] = []
    queue_cap_name = queue_concurrency_reservation_name(queue)
    if rl_registry.has_reservation(queue_cap_name):
        terms.append(queue_cap_name)
    partition_ref = rl_registry.partition_admission_ref(queue, fairness_key, lease=lease)
    if partition_ref is not None:
        terms.append(partition_ref)
    if not terms:
        return reservations
    return [*terms, *reservations]


async def _resolve_error_reporter(
    registry: ProviderRegistry,
    *,
    process_scope: ProcessScope,
    thread_scope: ThreadScope,
    loop_scope: LoopScope,
) -> ErrorReporter | None:
    """The :class:`ErrorReporter` the application registered, or ``None``.

    The reporter is a long-lived hook, a PROCESS-scope value for the
    stateless adapters most deployments register, a THREAD or LOOP scope
    for one holding a loop-lifetime connection, so it is read from the
    scope container its registration named. Hot path: one registry probe
    and one cache lookup per job, no allocation; the LOOP read goes
    through the same resolved-cache seam the rate-limit registry and the
    transaction connection use.

    A TRANSIENT registration is degraded here rather than failing the job:
    a per-job raise turned one misregistration into every job of every
    actor dying before payload validation, each burning its retry budget,
    which is an outage with a config-error root cause. Worker startup is
    the loud gate for the same shape (it refuses the registration before
    any job exists); this per-job guard only backstops paths that never
    bootstrapped, so it proceeds without a reporter behind a window-gated
    WARNING. A reporter that never fires is indistinguishable from a
    healthy fleet with no failures, which is why the degradation is
    logged at all.
    """
    if not registry.has_provider(ErrorReporter):
        return None
    entry = registry.get(ErrorReporter)
    raw: object | None
    match entry.scope:
        case Scope.PROCESS:
            raw = await process_scope.get_or_create(ErrorReporter, entry)
        case Scope.THREAD:
            raw = thread_scope.get(ErrorReporter)
        case Scope.LOOP:
            raw = loop_scope.resolved_cache().get(ErrorReporter)
        case _:
            _warn_reporter_defect("scope", entry.scope.name)
            return None
    if isinstance(raw, ErrorReporter):
        return raw
    _warn_reporter_defect("type", type(raw).__name__ if raw is not None else "None")
    return None


_REPORTER_DEFECT_LOG_WINDOW_S: Final[float] = 60.0
"""Minimum seconds between two ``error-reporter-defect`` WARNINGs, keyed by
defect kind (bounded: the two-element vocabulary). A misregistered reporter
resolves on every job, so one line per occurrence is a log flood, not a
signal."""

_reporter_defect_warned: dict[str, float] = {}
"""Monotonic stamp of the last emitted reporter-defect WARNING, keyed by
defect kind."""


def _warn_reporter_defect(kind: str, detail: str) -> None:
    """Emit the ``error-reporter-defect`` WARNING at most once per window.

    *kind* is ``scope`` (a registration at a scope the hook cannot outlive,
    with the registered scope name as *detail*) or ``type`` (a provider that
    resolved to a value without the reporter protocol, with the runtime type
    as *detail*). The hook is skipped either way: a broken reporter is a
    misconfiguration, not a job outcome, so the job's own failure handling
    proceeds untouched.
    """
    now = time.monotonic()
    last = _reporter_defect_warned.get(kind)
    if last is not None and now - last < _REPORTER_DEFECT_LOG_WINDOW_S:
        return
    _reporter_defect_warned[kind] = now
    logger.warning(
        "error-reporter-defect",
        kind="error_reporter_defect",
        defect=kind,
        detail=detail,
    )


async def _ensure_registered_init_on_slot_conn(
    conn: ConnLike,
    *,
    deps: WorkerDeps,
    registry: ProviderRegistry,
    acquire_timeout: float,
    job_id: UUID,
) -> None:
    """Carry the registration's declared init hook onto a slot connection the
    pool never applied it to, exactly once per physical connection.

    Bootstrap threads the hook declared on the LOOP-scope connection's
    factory registration (:func:`taskq.connections.with_connection_init`,
    or :func:`taskq.auth.make_dedicated_conn_factory`'s ``setup``) into the
    slot pool's ``init=``, so a bootstrap-built pool's connections carry it
    from connect time; ``deps.slot_pool_connection_init`` records that, and
    this function then returns on a single attribute read, the hook is
    never applied twice to one physical connection. A pool bootstrap did
    not open (an injected/foreign pool) leaves that record ``None`` while
    handing out bare connections: the actor's DI would resolve a connection
    missing the registered setup, codecs, session configuration, and
    silently diverge from what the application configured. For that shape
    the hook is applied here, once per physical connection, recorded in a
    process-local weak set keyed by the physical connection (a proxy's
    ``__slots__`` cannot carry a marker attribute).

    Hot path: with no hook declared, or a pool that already carries it,
    this costs the attribute read plus the registry probe (dict lookups) ,
    no await, no allocation, no wrapper around the connection.

    A hook failure is connect-time infrastructure, never a job outcome: the
    connection is terminated (never released back to serve a sibling slot
    half-configured, the same rule ``with_connection_init`` applies to the
    LOOP connection), the failure is logged, and the job recovers by
    lock-lease expiry via :class:`SlotPoolAcquireError`.
    """
    if deps.slot_pool_connection_init is not None:
        return
    hook = _registered_connection_init_hook(registry)
    if hook is None:
        return
    # Why the physical connection: ConnLike is the object-typed runtime
    # alias for Connection | PoolConnectionProxy, and the hook's contract
    # is the one asyncpg's own init= receives, the proxy forwards it to
    # the physical connection. The exactly-once record keys on the
    # physical connection (the proxy is __slots__-sealed with no
    # __weakref__, the physical Connection is weakref-able): a released
    # and reacquired proxy re-keys to the same physical connection, a
    # fresh one starts unmarked.
    physical = unwrap_physical_conn(conn)
    if physical in _SLOT_CONN_INIT_APPLIED:
        return
    target = cast(asyncpg.Connection, conn)
    try:
        await asyncio.wait_for(hook(target), timeout=acquire_timeout)
    except Exception as exc:
        target.terminate()
        # Why safe_str twice: the hook is registration-supplied
        # code, its exception's __str__ can raise, and this is the handler
        # converting that failure into SlotPoolAcquireError - an unguarded
        # str() (including the f-string below) would raise a fresh TypeError
        # out of the handler and escape the acquire classification entirely.
        logger.error(
            "slot-conn-init-hook-failed",
            kind="slot_conn_init_hook_failed",
            job_id=str(job_id),
            error_class=type(exc).__name__,
            error_message=safe_str(exc),
        )
        raise SlotPoolAcquireError(
            acquire_timeout=acquire_timeout,
            detail=(
                "the registered connection's declared init hook failed on a "
                f"slot-pool connection ({type(exc).__name__}: "
                f"{safe_str(exc)})"
            ),
        ) from exc
    # WeakSet.__contains__ returns False for non-weak-referenceable objects
    # while WeakSet.add raises TypeError; an untrackable wrapper runs the
    # hook cleanly and skips memoization.
    with suppress(TypeError):
        # Why the cast: the set is keyed by the physical connection behind
        # the slot connection, whatever shape ConnLike handed over, the
        # same runtime alias the target cast above already bridges.
        _SLOT_CONN_INIT_APPLIED.add(cast(asyncpg.Connection, physical))


async def dispatch_one_job(
    *,
    backend: Backend,
    deps: WorkerDeps,
    job: JobRow,
    worker_id: UUID,
    registry: ProviderRegistry,
    process_scope: ProcessScope,
    thread_scope: ThreadScope,
    loop_scope: LoopScope,
    actor_ref: ActorRef[BaseModel, BaseModel | None],
    actor_config: ActorConfigLike,
    clock: Clock,
    active_jobs: ActiveJobRegistry | None = None,
    max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF,
    logger_arg: structlog.stdlib.BoundLogger | None = None,
    enqueuer: SubJobEnqueuer,
) -> AttemptOutcome:
    """Dispatch one job through the DI-resolved actor scope.

    1. Acquire the job's transaction connection, from the worker's
       dedicated slot pool when one is open (the per-slot path), else
       the LOOP-scope connection, else none (autonomous consume). An
       acquire failure raises :class:`SlotPoolAcquireError` before any
       span or metric exists: infrastructure, not a job outcome. On the
       per-slot path the acquired connection also shadows the
       LOOP-registered ``asyncpg.Connection`` for the actor invocation
       (``loop_slot_values``), so the actor's own writes join this job's
       transaction and concurrent slots never share a connection.
    2. Create the CONSUMER span with link to the PRODUCER span.
    3. Resolve the registered :class:`~taskq.obs.ErrorReporter` (if any)
       and validate the payload against actor_ref's payload schema.
    4. Build the interim JobContext with the CONSUMER span.
    5. Open build_actor_scope to resolve DI kwargs.
    6. Hand the resolved kwargs to consume_one_job via a run_actor
       closure that injects them.
    7. TRANSIENT scope is closed on exit (regardless of outcome).
    8. Record consumer-path metrics outside the span body.

    On the per-slot path the job's enqueuer is a per-job
    :class:`~taskq.client._enqueuer.SubJobEnqueuer` bound to the
    acquired connection, so transactional sub-enqueues and their
    flush/discard lifecycle are this job's alone.
    """
    link_ctx: trace.SpanContext | None = None
    if job.trace_id and job.span_id:
        try:
            link_ctx = trace.SpanContext(
                trace_id=int(job.trace_id, 16),
                span_id=int(job.span_id, 16),
                is_remote=True,
                trace_flags=trace.TraceFlags(0x01),
            )
        except (ValueError, OverflowError):
            logger.warning(
                "otel-link-skipped",
                reason="malformed_trace_id",
                job_id=str(job.id),
            )
    links = [trace.Link(link_ctx)] if link_ctx else []

    batch_id: str = ""
    if job.metadata:
        raw_bid = job.metadata.get("batch_id")
        if raw_bid is not None:
            batch_id = str(raw_bid)

    # Why the flag check duplicates safe_start_span's own gate: these nine
    # entries (and the str() of the job id among them) are per-job
    # allocations whose only reader is the span. safe_start_span drops the
    # attributes unread when telemetry is off, so build them only when the
    # span can receive them; the exported attribute set is unchanged when
    # it is on.
    consumer_attrs: dict[str, str | int] | None = None
    if otel_enabled():
        consumer_attrs = {
            "messaging.system": "taskq",
            "messaging.destination.name": job.queue,
            "messaging.operation.type": "process",
            "messaging.message.id": str(job.id),
            "messaging.consumer.group.name": deps.settings.worker_group,
            "taskq.actor": job.actor,
            "taskq.attempt": job.attempt,
            "taskq.identity_key": job.identity_key or "",
            "taskq.batch_id": batch_id,
        }

    dispatch_log = logger_arg if logger_arg is not None else logger

    # ── The job's transaction connection ─────────────────────────────
    # When the worker runs a dedicated slot pool (bootstrap opens one
    # whenever a loop-scope connection is registered and
    # max_concurrency > 1), each job acquires its own connection for
    # the duration of the dispatch, one transaction per connection, so
    # concurrent slots can never nest savepoints on a shared one. The
    # acquire precedes the span/metrics block on purpose: a job that
    # cannot acquire is infrastructure, not a job outcome, so it must
    # produce no consumer span and no consumed-message record. The
    # slot connection is also what the actor receives: it shadows the
    # loop-scope cache for this actor invocation (loop_slot_values
    # below), so an actor's own writes join this job's transaction and
    # a registered loop-scope connection is never shared across
    # concurrent slots' actors. The registered loop-scope
    # connection itself stays untouched, every non-actor reader
    # (bootstrap's activation check, the loop-level enqueuer's
    # provenance inference) still resolves it from the loop cache.
    async with AsyncExitStack() as conn_stack:
        job_enqueuer: SubJobEnqueuer = enqueuer
        transaction_conn: ConnLike | None = None
        batch_reissue_owed = False
        actor_loop_slot_values: Mapping[type, object] | None = None
        if actor_ref.isolate:
            # Isolated sync actors always run autonomously so CPU-heavy child
            # jobs never hold direct slot connections or pin PG xmin.
            if deps.isolated_pool is None:
                raise RuntimeError(
                    f"isolated actor {actor_ref.name!r} cannot be dispatched: "
                    "deps.isolated_pool is None"
                )
        elif deps.slot_pool is not None:
            slot_pool = deps.slot_pool
            acquire_timeout = deps.settings.dispatcher_command_timeout
            try:
                acquired = await slot_pool.acquire(timeout=acquire_timeout)
            except POOL_INFRA_EXCEPTIONS as exc:
                record_slot_pool_acquire_failure()
                logger.error(
                    "slot-pool-acquire-failed",
                    kind="slot_pool_acquire_failed",
                    job_id=str(job.id),
                    pool="slot",
                    acquire_timeout=acquire_timeout,
                    error_class=type(exc).__name__,
                    error_message=str(exc),
                )
                raise SlotPoolAcquireError(acquire_timeout=acquire_timeout) from exc
            transaction_conn = acquired
            # Per-slot loop-scope semantics for the actor: the slot
            # connection shadows the loop-registered asyncpg.Connection
            # for this invocation (build_actor_scope wraps the loop
            # container in a LoopScopeSlotView). The actor's writes then
            # join this job's transaction on this connection, and two
            # concurrent slots' actors can never interleave operations
            # on one connection, asyncpg permits one operation per
            # connection, so the shared shape raised InterfaceError
            # inside healthy actors and burned their retry budget.
            actor_loop_slot_values = {asyncpg.Connection: transaction_conn}

            async def _release_slot_conn(
                # Why default-arg binding for pool/conn: the release must
                # return the connection to the pool that produced it even
                # if a credential reload swaps deps.slot_pool mid-dispatch.
                pool: asyncpg.Pool = slot_pool,
                conn: ConnLike = acquired,
            ) -> None:
                # Why custom release instead of the acquire context's
                # own __aexit__: external cancellation can detach the
                # job's transaction task (the consumer shields an
                # in-flight commit, so the task outlives the dispatch
                # call), and asyncpg's release-reset would then roll
                # back under that live transaction and hand the
                # connection to a sibling mid-flight, a false
                # `succeeded` row with its sub-jobs gone, and two tasks
                # on one connection. A connection still inside its
                # transaction at release time is terminated instead:
                # the server rolls the transaction back on disconnect,
                # the job row stays `running`, and lock-lease expiry
                # reclaims and retries it, the same loud, retryable
                # outcome a rotation-terminate produces, never a false
                # success.
                #
                # Why the whole body is guarded: this callback runs in
                # the AsyncExitStack unwind, where an exception it
                # raises replaces the job's real outcome, a committed
                # job reported as a dispatch failure. The pool's
                # bounded close (a credential-rotation drain or worker
                # teardown) can terminate the connection or release its
                # proxy underneath the dispatch, and a connection that
                # dead fails even the transaction probe: asyncpg nulls
                # a terminated connection's protocol object (the
                # forwarded probe raises AttributeError), and a proxy
                # the close released refuses the call (InterfaceError).
                # Those states are logged with their cause and
                # swallowed, the bounded close owns a dead
                # connection's disposal, so the unwind never
                # manufactures a failure the job did not have.
                # Anything outside these two families is a programming
                # error and stays loud.
                try:
                    if conn.is_in_transaction():  # pyright: ignore[reportAttributeAccessIssue]  # Why: ConnLike is the object-typed runtime alias for Connection | PoolConnectionProxy; both forward is_in_transaction() to the wrapped protocol.
                        conn.terminate()  # pyright: ignore[reportAttributeAccessIssue]  # Why: same forwarding as is_in_transaction.
                        logger.warning(
                            "slot-conn-terminated-transaction-in-flight",
                            kind="slot_conn_terminated_transaction_in_flight",
                            job_id=str(job.id),
                        )
                        return
                    await pool.release(conn)  # pyright: ignore[reportArgumentType]  # Why: ConnLike is the object-typed runtime alias; release accepts the proxy this acquire produced.
                except asyncpg.InterfaceError as exc:
                    # The pool closed underneath the dispatch: release
                    # is refused, or the close already released the
                    # proxy back, either way the close owns the
                    # connection now.
                    logger.warning(
                        "slot-pool-release-skipped-pool-closed",
                        kind="slot_pool_release_skipped_pool_closed",
                        job_id=str(job.id),
                        error_class=type(exc).__name__,
                        error_message=str(exc),
                    )
                except AttributeError as exc:
                    # The connection was terminated underneath the
                    # dispatch: its protocol object is gone, so even
                    # the probe cannot run. Nothing left to release or
                    # terminate.
                    logger.warning(
                        "slot-pool-release-skipped-conn-dead",
                        kind="slot_pool_release_skipped_conn_dead",
                        job_id=str(job.id),
                        error_class=type(exc).__name__,
                        error_message=str(exc),
                    )

            conn_stack.push_async_callback(_release_slot_conn)
            # The acquired connection must carry the registered connection's
            # declared setup before the actor's di can receive it. A
            # bootstrap-built pool applied it at connect time (recorded on
            # deps); an injected/foreign pool did not, repair that here,
            # once per physical connection. Armed release first: a failed
            # hook terminates the connection and the unwind must own it.
            await _ensure_registered_init_on_slot_conn(
                acquired,
                deps=deps,
                registry=registry,
                acquire_timeout=acquire_timeout,
                job_id=job.id,
            )
            # Per-job binding: this enqueuer's writes join the slot's
            # transaction and its buffers are this job's alone, so a
            # sibling slot's flush/discard/drain can never reach them.
            # The capacity snapshot is shared with the loop-level
            # enqueuer so per-job construction pays no extra backend
            # read.
            job_enqueuer = SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=deps.worker_pool,
                backend=backend,
                capacity_cache=enqueuer.capacity_cache,
                transaction_conn=transaction_conn,
                # The shared capacity cache owns the actor-defaults mode; the
                # loop-level enqueuer's mode is restated so a per-slot enqueuer
                # can never drift from the fleet's resolution.
                actor_defaults=enqueuer.actor_defaults,
                idempotency_max_bytes=enqueuer.idempotency_max_bytes,
                warn_on_autonomous_fallback=enqueuer.warn_on_autonomous_fallback,
            )
        else:
            # Why registry-trust instead of isinstance: the loop-scope
            # cache is keyed by type and populated through the typed
            # register_value seam, and every other reader of this seam
            # (bootstrap's activation, the enqueuer's provenance
            # inference) trusts that key, an isinstance here would
            # disagree with them and silently drop to the autonomous
            # path for a value the rest of the seam treats as the
            # transaction connection.
            raw_conn = loop_scope.resolved_cache().get(asyncpg.Connection)
            if raw_conn is not None:
                transaction_conn = cast(asyncpg.Connection, raw_conn)  # pyright: ignore[reportUnknownVariableType,reportAssignmentType]  # Why: resolved_cache returns Mapping[type, object]; the di resolver guarantees the value registered under asyncpg.Connection is one, matching bootstrap's and the enqueuer's trust of the same key.
        # Queue wait from the claimed row's own server-clock stamps, outside
        # the span for sampling independence; a row a test left unstamped
        # records nothing rather than a guess.
        if job.started_at is not None:
            record_queue_wait(
                job.actor,
                job.queue,
                max(0.0, (job.started_at - job.scheduled_at).total_seconds()),
            )
        t0 = time.monotonic()
        outcome: AttemptOutcome = "failed"

        try:
            with safe_start_span(
                f"process {job.actor}",
                kind=SpanKind.CONSUMER,
                attributes=consumer_attrs,
                links=links,
            ) as consumer_span:
                # Resolved first, inside the try: a failure before the
                # actor runs (payload validation, di resolution) is a
                # terminal failure like any other, and the outer handler
                # below reports it through the same hook. A reporter
                # misregistration surfaces the same way a broken actor
                # dependency does, on the job, through the retry
                # decision, rather than tearing down the consumer loop.
                error_reporter: ErrorReporter | None = None
                try:
                    error_reporter = await _resolve_error_reporter(
                        registry,
                        process_scope=process_scope,
                        thread_scope=thread_scope,
                        loop_scope=loop_scope,
                    )
                    # The row's stored version rides the raise, not the
                    # helper's current-version default, so a row that
                    # predates a payload migration is distinguishable from
                    # a malformed caller payload.
                    validated_payload = validate_actor_payload(
                        actor_ref.payload_type,
                        job.payload,
                        job.actor,
                        payload_schema_ver=str(job.payload_schema_ver),
                    )

                    # Bound once for the whole job: the di-resolution
                    # context below and the live context consume_one_job
                    # builds share it, off the consumer's own logger so a
                    # job's lines carry one logger name whichever context
                    # emitted them.
                    job_log = bind_job_log(
                        logger_arg if logger_arg is not None else _consumer_log,
                        job,
                        span=consumer_span,
                    )
                    interim_ctx: JobContext[BaseModel] = JobContext(
                        job_id=job.id,
                        actor=job.actor,
                        queue=job.queue,
                        attempt=job.attempt,
                        claim_epoch=job.claim_epoch,
                        snooze_count=job.snooze_count,
                        worker_id=worker_id,
                        payload=validated_payload,
                        jobs=job_enqueuer,
                        log=job_log,
                        # The lineage is the row's own, so the context the
                        # DI scope opens with agrees with the actor's live
                        # context below.
                        parent_id=job.parent_id,
                        root_job_id=resolve_job_lineage(job).root_job_id,
                        span=consumer_span
                        if not isinstance(consumer_span, trace.NonRecordingSpan)
                        else None,
                        _decision_sink=as_decision_sink(backend),
                    )
                    passthrough_kwargs: dict[str, object] = {
                        "payload": validated_payload,
                        "ctx": interim_ctx,
                    }

                    async with build_actor_scope(
                        registry=registry,
                        process_scope=process_scope,
                        thread_scope=thread_scope,
                        loop_scope=loop_scope,
                        actor_func=actor_ref.fn,  # type: ignore[arg-type]  # Why: actor_ref.fn is Callable[..., object] (covers both sync and async); build_actor_scope expects Callable[..., Awaitable[object]] for di resolution but never calls the function, sync-vs-async dispatch is handled later via actor_ref.is_sync
                        actor_name=actor_ref.name,
                        passthrough_kwargs=passthrough_kwargs,
                        loop_slot_values=actor_loop_slot_values,
                    ) as resolved:
                        isolated_slot_lease: _AcquiredSlot | None = None
                        prepare_execution: (
                            Callable[[], AbstractAsyncContextManager[object]] | None
                        ) = None
                        if actor_ref.isolate:
                            isolated_pool_for_acquire = deps.isolated_pool
                            if isolated_pool_for_acquire is None:
                                raise RuntimeError(
                                    f"isolated actor {actor_ref.name!r} cannot be dispatched: "
                                    "deps.isolated_pool is None"
                                )

                            @asynccontextmanager
                            async def _prepare_isolated_slot() -> AsyncGenerator[None, None]:
                                nonlocal isolated_slot_lease
                                async with isolated_pool_for_acquire.acquire_slot_for_execution(
                                    job_id=job.id,
                                    actor_name=actor_ref.name,
                                ) as lease:
                                    isolated_slot_lease = lease
                                    try:
                                        yield
                                    finally:
                                        isolated_slot_lease = None

                            prepare_execution = _prepare_isolated_slot

                        async def run_actor_with_di(
                            job_row: JobRow,
                            ctx_arg: JobContext[BaseModel],
                        ) -> object:
                            if actor_ref.isolate:
                                isolated_pool = deps.isolated_pool
                                if isolated_pool is None:
                                    raise RuntimeError(
                                        f"isolated actor {actor_ref.name!r} cannot be dispatched: "
                                        "deps.isolated_pool is None"
                                    )
                                # Forward the stored JSON row payload directly as raw UTF-8
                                # JSON bytes rather than re-dumping ctx_arg.payload, avoiding
                                # both a redundant model_dump round-trip and double-JSON
                                # escaping across the IPC pipe while preserving aliases and
                                # extra fields for child-side model_validate_json.
                                payload_bytes = _json_dumps(job_row.payload)

                                def _attach_reap(reap_task: asyncio.Task[object]) -> None:
                                    ctx_arg._set_sync_actor_task(reap_task)  # pyright: ignore[reportPrivateUsage]  # Why: attach the bounded kill-and-reap task so exit-proof hold invariants cover mid-reap interruption.
                                    register_tracked_actor_handle(reap_task)

                                return await isolated_pool.execute(
                                    actor_name=actor_ref.name,
                                    job_id=job_row.id,
                                    attempt=job_row.attempt,
                                    payload_json=payload_bytes,
                                    result_max_bytes=deps.settings.result_max_bytes,
                                    result_adapter=(
                                        actor_ref.result_adapter
                                        if actor_ref.on_success is not None
                                        else None
                                    ),
                                    on_reap_task=_attach_reap,
                                    _lease=isolated_slot_lease,
                                )
                            del job_row
                            actor_kwargs: dict[str, object] = {
                                **resolved.di_kwargs,
                                "payload": ctx_arg.payload,
                            }
                            if actor_ref.wants_ctx:
                                actor_kwargs["ctx"] = ctx_arg
                            if actor_ref.is_sync:
                                return await _run_sync_actor_tracked(
                                    actor_ref.fn,
                                    actor_kwargs,
                                    ctx_arg,
                                )
                            return await actor_ref.fn(**actor_kwargs)  # type: ignore[no-any-return]  # Why: actor_ref.fn is typed Callable[..., object]; runtime result is R.

                        rl_registry: RateLimitRegistry | None = None
                        raw_rl = loop_scope.resolved_cache().get(RateLimitRegistry)
                        if isinstance(raw_rl, RateLimitRegistry):
                            rl_registry = raw_rl

                        redis_client: redis_async.Redis | None = None
                        if _REDIS_CLIENT_TYPE is not None:
                            raw_redis = loop_scope.resolved_cache().get(_REDIS_CLIENT_TYPE)
                            if isinstance(raw_redis, _REDIS_CLIENT_TYPE):
                                redis_client = raw_redis

                        # Fleet-wide per-queue concurrency cap (see
                        # _effective_reservations): O(1) membership test, no
                        # per-job dict/list copies on the no-cap fast path.
                        # The cap binds to the queue the row was ROUTED
                        # through at claim time: after a queue move a
                        # re-pended row keeps its historical label for the
                        # audit trail but runs under the actor's current
                        # queue's cap. The label stays what the actor,
                        # logs, and metrics see.
                        admission_queue = job.claimed_routing_queue or job.queue
                        effective_reservations = _effective_reservations(
                            actor_ref.reservations,
                            admission_queue,
                            job.fairness_key,
                            rl_registry,
                            lease=timedelta(seconds=deps.settings.lock_lease),
                        )
                        if rl_registry is not None:
                            # Rate-limited per queue: the footgun is in the
                            # sender's enqueue call, not in this job, so one
                            # line per queue per window is the signal and a
                            # line per job would be the flood.
                            warn_queue_partition_footguns(
                                rl_registry, admission_queue, job.fairness_key
                            )

                        result = await consume_one_job(
                            backend,
                            job,
                            worker_id,
                            deps=deps,
                            run_actor=run_actor_with_di,
                            actor_config=actor_config,
                            payload_type=actor_ref.payload_type,
                            clock=clock,
                            logger=logger_arg,
                            max_retry_backoff=max_retry_backoff,
                            active_jobs=active_jobs,
                            enqueuer=job_enqueuer,
                            transaction_conn=transaction_conn,
                            validated_payload=validated_payload,
                            rate_limit_registry=rl_registry,
                            rate_limits=actor_ref.rate_limits,
                            reservations=effective_reservations,
                            redis_client=redis_client,
                            redis_client_is_worker_owned=getattr(
                                deps, "redis_client_registered_in_di", False
                            )
                            is True,
                            worker_pool=deps.worker_pool,
                            settings=deps.settings,
                            error_reporter=error_reporter,
                            fallback_result_ttl=actor_ref.result_ttl,
                            job_log=job_log,
                            prepare_execution=prepare_execution,
                        )
                        outcome = result

                        # Best-effort: a crash between the terminal write and
                        # the counter increment loses that increment.  See
                        # apply_batch_terminal_outcome docstring for full
                        # safety-net semantics (M7). The hook's reissue-owed
                        # return is captured (batch_reissue_owed below), not
                        # dropped: on the transactional-caller shape a
                        # gated-out completion attempt is unordered with this
                        # dispatch's own commit, and the contract the hook's
                        # docstring states -- the caller honors it with one
                        # post-commit re-arbitration -- is honored at the
                        # conn_stack exit below, after every transaction on
                        # the slot connection has ended.
                        try:
                            if await apply_batch_terminal_outcome(
                                backend, job, outcome, transaction_conn=transaction_conn
                            ):
                                batch_reissue_owed = True
                        except Exception:
                            logger.exception("batch-policy-hook-failed", job_id=str(job.id))

                    if outcome == "succeeded":
                        consumer_span.set_status(StatusCode.OK)
                    elif outcome == "failed":
                        consumer_span.set_status(StatusCode.ERROR)

                except asyncio.CancelledError:
                    outcome = "cancelled"
                    consumer_span.set_status(StatusCode.ERROR, "cancelled")
                    # A batch completes on any terminal member: the
                    # batch-completion hook runs per-job for all terminal
                    # outcomes (succeeded, failed, cancelled). So a
                    # cancelled last member must complete its batch here,
                    # not a sweep-interval later. Best-effort for the same
                    # reason consume's own mark_cancelled on this path is
                    # best-effort (an infra failure there is logged inside
                    # consume and the row stays running for lock-lease
                    # reclaim): a hook failure here is logged and the M7
                    # stale-batch sweep remains the safety net for batch
                    # status. On the transactional consumer path the
                    # cancel has already aborted the slot's transaction,
                    # so the hook's writes on that connection fail, are
                    # logged, and the sweep recovers, immediate
                    # completion holds on the autonomous path, the normal
                    # case.
                    try:
                        await apply_batch_terminal_outcome(
                            backend, job, "cancelled", transaction_conn=transaction_conn
                        )
                    except Exception:
                        logger.exception("batch-policy-hook-failed", job_id=str(job.id))
                    raise
                except Exception as exc:
                    outcome = "failed"
                    consumer_span.set_status(StatusCode.ERROR)
                    # Unwrap the provider-SystemExit carrier first (the di
                    # scope's get_or_create seam raises it for a factory's
                    # sys.exit): the failure handler must record the
                    # factory's own exception, never the carrier's name (a
                    # false audit trail).
                    exc = unwrap_system_exit(exc)
                    handler_log = bind_job_context(
                        dispatch_log,
                        job_id=job.id,
                        actor=job.actor,
                        queue=job.queue,
                        attempt=job.attempt,
                        identity_key=job.identity_key,
                        trace_id="",
                    )
                    try:
                        handler_result: AttemptOutcome = await _handle_generic_exception(
                            backend,
                            job,
                            worker_id,
                            exc,
                            actor_config,
                            max_retry_backoff,
                            consumer_span,
                            handler_log,
                            error_reporter=error_reporter,
                        )
                    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
                        # An infra-failed terminal write leaves the row
                        # running, disowned, so lock-lease expiry and the
                        # sweep are the recovery, and no batch counter may
                        # budge on a write that never landed: the same rule
                        # the hook itself applies to the clean-return
                        # path's "noop" (a terminal write that matched
                        # nothing). The hook call therefore lives in the
                        # else below, on a real terminal outcome only.
                        _log_terminal_write_failed(handler_log, job, exc, infra_exc)
                        _disown_job(deps.disowned_jobs, job)
                    else:
                        outcome = handler_result
                        # Best-effort, matching the hook call on consume's
                        # clean return above (M7 sweep semantics documented
                        # on apply_batch_terminal_outcome): non-terminal
                        # handler outcomes ("scheduled") return inside the
                        # hook without touching a counter.
                        try:
                            if await apply_batch_terminal_outcome(
                                backend, job, outcome, transaction_conn=transaction_conn
                            ):
                                batch_reissue_owed = True
                        except Exception:
                            logger.exception("batch-policy-hook-failed", job_id=str(job.id))
        finally:
            elapsed = time.monotonic() - t0
            # A noop means the row moved underneath this dispatch (a
            # reclaim race): nothing was consumed, and the re-dispatch
            # will record the real message and duration, recording here
            # would double-count the message and stretch the histogram
            # with a phantom process.
            if outcome != "noop":
                consumed = _to_consumed_outcome(outcome)
                record_consumed_message(job.actor, job.queue, outcome=consumed)
                record_process_duration(job.actor, job.queue, elapsed, outcome=consumed)

    # The transactional-caller reissue (#589's contract): a completion
    # attempt that gated out while riding this dispatch's transaction was
    # never ordered against its own commit, so the batch is owed one
    # re-arbitration after the transaction ends -- this attempt's snapshot
    # postdates every writer's commit, its probe sees zero open members,
    # and it lands. Without it, a burst-shaped drain leaves the
    # all-terminal batch 'active' with no attempt left to land -- the
    # stuck-batch hole the reissue closes. Best-effort (M7): a failure here
    # is logged and the leader's stale-batch sweep remains the safety net;
    # the CancelledError arm above re-raises past this point, where the
    # sweep covers it. The autonomous shape (no open transaction at hook
    # time) never sets the flag.
    if batch_reissue_owed and batch_id:
        try:
            await backend.complete_batch(UUID(batch_id))
        except Exception:
            logger.exception("batch-policy-reissue-failed", job_id=str(job.id))

    return outcome
