"""Per-job consumer exception handling and terminal-state writes.

Contains :func:`consume_one_job` that wraps the full exception-handling
sequence and helpers for the transactional and autonomous paths.  Every
backend write is wrapped in ``asyncio.shield`` (via
:func:`taskq._shield.shield_with_retrieval`, which also retrieves a
detached inner outcome when a second cancellation lands mid-write) so
cancellation during shutdown phase 2 cannot strand the row in ``running``.
The pre-registration release arms are the exception: their row has no
registry entry, so the release is its only writer and is finished before
the consumer's cancellation is re-raised
(:func:`taskq._shield.shield_until_complete`) rather than detached from
the pool it writes through.

The ``CancelledError`` handler routes on the cancel's ORIGIN (the
registry entry's ``cancel_origin``), not on the exception type: an
operator's request terminalises via ``mark_cancelled``; a shutdown
(SIGTERM / drain monitor) releases the attempt back to the fleet via
``mark_interrupted``; counted, never terminalised (the spent attempt
stands, no refund). The row is
the final arbiter between the two: the release's ``cancel_phase = 0``
fence declines a row an operator cancel already claimed, and the handler
falls through to the cancel write. A terminal write whose fence matches
no row is never read as success: the attempt reports ``"noop"`` (no hooks,
no terminal publish, no batch-counter movement), and on the transactional
path the actor's unit of work rolls back with it.

The individual terminal exception handlers (timeout, snooze, retry_after,
reservation denied, generic) live in :mod:`taskq.worker._handlers`.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from datetime import timedelta
from time import monotonic
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast
from uuid import UUID

import asyncpg
import structlog
from opentelemetry import trace
from opentelemetry.trace import SpanKind
from pydantic import BaseModel

from taskq._decisions import as_decision_sink
from taskq._forkguard import assert_own_process
from taskq._shield import shield_until_complete, shield_with_retrieval
from taskq._validation import validate_actor_payload
from taskq.backend._protocol import (
    Backend,
    CancelPhase,
    ConnLike,
    DenialReason,
    JobRow,
    SnoozeOutcome,
)
from taskq.backend.clock import Clock
from taskq.client._enqueuer import (
    SubJobEnqueuer,
    _EnqueueOperation,
    _parent_job_id_var,
    _parent_tags_var,
    _root_job_id_var,
    replay_pending_operations,
    resolve_job_lineage,
)
from taskq.constants import (
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_RESERVATION_BACKOFF,
    MAX_IDEMPOTENCY_KEY_BYTES,
    MAX_RESULT_BYTES,
)
from taskq.context import CancelOrigin, JobContext
from taskq.exceptions import (
    IsolatedActorError,
    ReservationUnavailable,
    ResultTooLarge,
    RetryAfter,
    Snooze,
    SubEnqueueError,
    SystemExitCarrierError,
    unwrap_system_exit,
)
from taskq.obs import (
    ErrorReporter,
    ExceptionText,
    ScrubbedText,
    bind_job_context,
    get_logger,
    log_state_change,
    record_exception_text,
    record_ratelimit_acquire_dependency_failure,
    record_sub_enqueue_failure,
    render_exception,
    safe_start_span,
)
from taskq.progress._buffer import (
    _consume_state_change_seq,
    _ProgressBuffer,
    _seq_and_state_after_flush_attempt,
    _terminal_seq_and_state,
)
from taskq.progress._flush import _flush_buffer, _flush_buffer_immediate
from taskq.progress._publish import _publish_state_change_event
from taskq.ratelimit._dependency_guards import rate_limit_dependency_exceptions
from taskq.ratelimit.composition import AcquiredResource
from taskq.ratelimit.refs import (
    KeyedRateLimitRef,
    KeyedReservationRef,
    QueuePartitionReservationRef,
)
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.retry import (
    ActorConfigLike,
    invoke_on_cancel,
    invoke_on_success,
)
from taskq.settings import WorkerSettings, validate_actor_defaults_mode
from taskq.worker._handlers import (
    _TERMINAL_WRITE_BUDGET,  # pyright: ignore[reportPrivateUsage]  # Why: the release write's own bounded budget sizes the reserve the interrupted-actor exit park must leave before the shutdown deadline (see _interrupted_actor_hold).
    _TERMINAL_WRITE_INFRA_EXCEPTIONS,
    AttemptOutcome,
    _AttemptFencedOut,
    _disown_job,
    _dispatch_exception,
    _handle_reservation_class_denied,
    _log_terminal_write_failed,
    _report_snooze_deadline_exceeded,
    _StartToCloseExceededError,
    _terminal_write_with_retry,
    _TerminalWriteFailed,
)
from taskq.worker._isolate import (
    IsolatedPoolSaturatedError,
    IsolatedPoolUnavailableError,
    _PreEncodedResult,
)
from taskq.worker._result_encoding import encode_result as _encode_result
from taskq.worker._terminal_ack_recovery import (
    cancelled_ack_recovery,
    interrupted_ack_recovery,
    succeeded_ack_recovery,
)
from taskq.worker._watchdog import (  # pyright: ignore[reportPrivateUsage]  # Why: the tracked-handle registry registration for a detached tx unwind: the designated-writer contract mirrors the ctx stash beside it; no cycle (_watchdog imports nothing from the consumer side).
    register_tracked_actor_handle,
)
from taskq.worker.cancel import ActiveJobRegistry, _ActiveJob
from taskq.worker.deps import (
    ReloadGate,
    WorkerDeps,
    _track_detached_body,  # pyright: ignore[reportPrivateImportUsage]  # Why: the deadline detachment is the workflow pool gate's designated task-lifetime writer; the gate itself lives beside WorkerDeps.
)
from taskq.worker.shutdown import (  # pyright: ignore[reportPrivateUsage]  # Why: the consumer's release arm and the releasing phase are the two writers of the same interruption release; they must share the one hold computation rather than drift (see _interrupted_actor_hold).
    ShutdownPhase,
    _release_hold,
)

if TYPE_CHECKING:
    import redis.asyncio as redis_async

_log: structlog.stdlib.BoundLogger = get_logger(__name__)

_OK = object()

_TX_UNWIND_WAIT_BUDGET: Final[float] = 2.0
"""The transactional path's exit-wait budget, in loop-time seconds.

When the ``start_to_close`` deadline fires on the TRANSACTIONAL path, the
marker must not reach the transaction ``__aexit__``'s ROLLBACK while the
body task's unwind still awaits on the SHARED transaction connection:
the two collide on asyncpg's one-operation-at-a-time guard, the failing
ROLLBACK replaces the marker in ``__aexit__``, and the row records the
collision's ``InterfaceError`` instead of the truthful ``TimeoutError``
(the ``job_timeout`` log and the timeouts metric go with it). The
tx-path caller therefore bound-waits the unwind up to this budget before
letting the marker propagate, and the rollback runs on a quiesced
connection. A hostile unwind outliving the budget proceeds detached (the
deadline's win survives, bounded by the budget): the marker propagates
anyway, the ROLLBACK may still collide with the unwind's in-flight
statement, and that collision is translated back to the truthful timeout
disposition at the capture boundary (the rollback-collision window
stamped on the ctx -- only the enforcement's own rollback's collision
under the deadline's stamp is re-labeled; a genuine body-caused
``InterfaceError`` always records its own class). 2s covers every
legitimate unwind many times over while keeping the worst-case slot hold
past the deadline small. The autonomous path needs no such wait: its
connections are the body's own, never shared with the rollback.
"""


def _rate_limit_dependency_exceptions() -> tuple[type[BaseException], ...]:
    """The exception family a limiter acquire raises when its STORE
    failed to answer, Redis dead, or the PG fallback behind it dead or
    never wired.

    Delegates to
    :func:`taskq.ratelimit._dependency_guards.rate_limit_dependency_exceptions`,
    the single source of the store-infrastructure classification (also the
    base of :data:`taskq.worker.deps.POOL_INFRA_EXCEPTIONS`): the PG
    members plus the typed no-pool error the ratelimit PG delegates raise
    when the fallback is reached without an injected pool (a store that
    cannot answer, not a job defect, a ``RuntimeError`` subclass so the
    fail-loud pins hold); Redis joins only when the extra is installed,
    without redis-py no Redis error can occur on this path, so the
    ImportError narrows the family rather than weakening it.
    """
    return rate_limit_dependency_exceptions()


_RATE_LIMIT_DEPENDENCY_EXCEPTIONS: Final[tuple[type[BaseException], ...]] = (
    _rate_limit_dependency_exceptions()
)
"""What a rate-limit acquire raises when a store dependency, not the
job, not the actor, failed to answer. Recognised at the acquire
boundary below and failed closed as the limiter's denial; anything else
from the composition stays loud through the generic handler."""

_DEPENDENCY_FAILURE_LOG_WINDOW_S: Final[float] = 60.0
"""Window gating the acquire dependency-failure WARNING. A sustained
store outage fails every rate-limited dispatch, and one warning line
per denial is a log flood, not a signal, the same bound the registry's
keyed heal-failure emission applies. The per-occurrence aggregate stays
on the ``ratelimit.acquire_dependency_failures`` counter."""

_RESERVATION_DENIAL_RETRY_BACKOFF_S: Final[float] = 0.1
"""Local wait between a reservation denial and this consumer's next
acquire attempt (the no-release fallback cadence). The denial's snooze
hint prices the earliest held LEASE's expiry, which is the crash bound:
a LIVE holder frees its slot at its job's completion, an unknown but
typically sub-lease horizon the acquire statement cannot read. The
retry spends this process's own consumer slot to re-probe the bucket on
this cadence, woken early by local releases, within a fixed short
window; beyond it the denial's growing reschedule ladder takes over
without keeping a consumer slot parked."""

_RESERVATION_DENIAL_RETRY_ATTEMPTS: Final[int] = 10
"""Fixed re-attempt budget for one denied admission, independent of the
worker's consumer count. Together with the 0.1 s cadence it bounds the
local probe to about a second: a large worker cannot multiply denied-
acquire statements per job or head-of-line block its consumer slots on
a saturated bucket, while a near-term local release still wakes the
retry immediately. Longer waits belong to the reschedule ladder."""


async def _wait_for_bucket_release(
    release_event: asyncio.Event,
    timeout_s: float,
) -> bool:
    """Wait up to *timeout_s* for a local bucket release wake.

    Returns True when a release woke the wait, False on timeout. The
    cancellation passed in from the caller propagates unchanged.
    """
    try:
        await asyncio.wait_for(release_event.wait(), timeout=timeout_s)
    except TimeoutError:
        return False
    return True


def _live_worker_pool(
    deps: WorkerDeps | None, fallback: "asyncpg.Pool | None"
) -> "asyncpg.Pool | None":
    """The pool the worker's next PG operation must use.

    ``deps`` is authoritative whenever it is present: the credential reload
    swaps ``deps.worker_pool`` in place and closes the pool it replaced, so a
    handle the caller captured before the swap points at a closing pool. The
    explicit fallback covers the direct runners and tests that carry no deps.
    """
    if deps is not None:
        return deps.worker_pool
    return fallback


def _live_redis_client(
    deps: WorkerDeps | None, fallback: "redis_async.Redis | None"
) -> "redis_async.Redis | None":
    """The Redis client the worker's next fan-out must use.

    Same live contract as :func:`_live_worker_pool`, and the same ``deps``
    authority: a user-registered DI ``redis.asyncio.Redis`` provider serves
    rate limiters without reaching ``WorkerDeps.redis_client``, so a
    ``None`` there means the worker's own progress/terminal fan-out is off.
    """
    if deps is not None:
        return deps.redis_client
    return fallback


@contextlib.asynccontextmanager
async def _claim_live_worker_pool(
    deps: WorkerDeps | None,
    fallback: "asyncpg.Pool | None",
) -> AsyncGenerator["asyncpg.Pool | None", None]:
    """Hold the live worker pool for one short PG acquire or release.

    The pool read and the ``reload_gate.claim`` entry run with no suspension
    point between them, so a concurrent :func:`~taskq.worker.deps._drain_old_pool`
    cannot swap and close the pool in the gap: it waits for the claims
    admitted on the pool it is about to close. Callers pass the yielded pool
    to the store call and never re-read ``deps.worker_pool`` inside the block.

    One claim spans one round trip, never a job body and never the denial
    retry's backoff wait: ``reload_credentials()`` must be able to drain
    while a denied consumer waits for capacity. A deps double (``MagicMock``,
    ``SimpleNamespace``) carries no real gate, and its placeholder attribute
    must never be entered as one.
    """
    pool = _live_worker_pool(deps, fallback)
    reload_gate = getattr(deps, "reload_gate", None) if deps is not None else None
    if pool is not None and isinstance(reload_gate, ReloadGate):
        async with reload_gate.claim(pool) as held_pool:
            yield cast("asyncpg.Pool", held_pool)
    else:
        yield pool


async def _acquire_for_actor_with_denial_retry(
    registry: RateLimitRegistry,
    *,
    rate_limits: Sequence[str | KeyedRateLimitRef | TokenBucket | SlidingWindow],
    reservations: Sequence[
        str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation
    ],
    job_id: UUID,
    worker_id: UUID,
    payload: dict[str, object] | BaseModel | None,
    redis_client: "redis_async.Redis | None",
    pg_pool: "asyncpg.Pool | None",
    clock: Clock,
    settings: WorkerSettings | None,
    job_log: structlog.stdlib.BoundLogger,
    wait_for_release: Callable[[asyncio.Event, float], Awaitable[bool]],
    deps: WorkerDeps | None = None,
    redis_client_is_worker_owned: bool = False,
) -> list[AcquiredResource]:
    """Acquire the actor's rate-limit composition, re-probing a
    reservation denial locally before accepting its hint-priced snooze.

    A denial under a burst-shaped over-admission (the claim admits past a
    queue cap before the holders' acquires commit, the cap's own post-claim
    acquire is the authority that denies the excess) parks the job for the
    earliest held lease's remaining life when snoozed, while the holders it
    lost to complete and release their slots within one body length. The
    lease hint is the CRASH bound (the holder dies, the sweep reclaims at
    expiry), never the completion time of a live holder, so a snooze priced
    from it strands the job past capacity that is about to free. The retry
    re-probes the same composition on a fixed short local window: one
    acquire statement per attempt, the composition's own rollback-on-denial
    keeps every attempt all-or-nothing, and no claim, attempt counter, or
    snooze write moves. The bound is a small constant independent of
    ``max_concurrency`` so a wide worker cannot amplify denied acquires or
    park its consumer slots on a saturated bucket, and a local release still
    wakes the wait immediately. When the window exhausts (genuine saturation:
    the holders keep their slots for the whole lease because their bodies
    do), the last denial propagates and the caller's denial handler
    reschedules the job on the short growing jittered backoff ladder capped
    by the lease hint, so capacity that frees soon is still picked up without
    a claim/deny spin.

    Re-raised immediately, never retried: a ``source != "reservation"``
    denial (a rate limit's own decision), a ``key_capacity`` guardrail (an
    immediate retry cannot reclaim an entry for a new key), and every
    non-denial exception keep their existing routing.
    """
    # The built-in worker Redis rotates with ``deps`` across retries; a
    # distinct user-DI client (and the workflow gate's deliberate ``None``)
    # is the caller's own and stays untouched. Dispatch supplies the ownership
    # bit because identity alone misclassifies a retired built-in client when
    # a direct reload has swapped deps but not the DI cache; the identity
    # fallback covers direct callers without dispatch's registration metadata.
    track_deps_redis = (
        deps is not None
        and redis_client is not None
        and (redis_client_is_worker_owned or redis_client is deps.redis_client)
    )

    last_attempt = _RESERVATION_DENIAL_RETRY_ATTEMPTS
    for attempt in range(last_attempt + 1):
        try:
            attempt_redis = (
                deps.redis_client if track_deps_redis and deps is not None else redis_client
            )
            async with _claim_live_worker_pool(deps, pg_pool) as attempt_pool:
                return await registry.acquire_for_actor(
                    rate_limits=rate_limits,
                    reservations=reservations,
                    job_id=job_id,
                    worker_id=worker_id,
                    payload=payload,
                    redis_client=attempt_redis,
                    pg_pool=attempt_pool,
                    clock=clock,
                    settings=settings,
                )
        except ReservationUnavailable as exc:
            if (
                exc.source != "reservation"
                or exc.reason == "key_capacity"
                or attempt == last_attempt
            ):
                raise
            if attempt == 0:
                job_log.debug(
                    "reservation-denial-local-retry",
                    kind="reservation_denial_local_retry",
                    bucket=exc.bucket_name,
                    hint_seconds=exc.retry_after.total_seconds(),
                    attempts=last_attempt,
                    backoff_s=_RESERVATION_DENIAL_RETRY_BACKOFF_S,
                )
            # Wake on a local release of this bucket when one lands (a
            # holder's completion frees the slot the retry is waiting
            # for), falling back to the fixed cadence otherwise: a peer
            # worker's release is not visible here, and neither is a
            # bucket that stays held. The event is a wake signal, not a
            # token: waking guarantees only that a release happened, the
            # next acquire decides.
            release_event = registry.bucket_release_event(exc.bucket_name)
            await wait_for_release(release_event, _RESERVATION_DENIAL_RETRY_BACKOFF_S)
            release_event.clear()
    raise AssertionError("unreachable: every loop iteration returns or raises")


_dependency_failure_warned: dict[str, float] = {}
"""Monotonic stamp of the last emitted dependency-failure WARNING, keyed
by error class (bounded: the stores' exception vocabulary)."""


def bind_job_log(
    log: structlog.stdlib.BoundLogger, job: JobRow, *, span: trace.Span
) -> structlog.stdlib.BoundLogger:
    """Bind *job*'s fields onto *log*, the one logger every line of a
    job's dispatch and consumption carries.

    The trace id comes from *span* (the CONSUMER span) when it is valid
    and is the empty string otherwise; ``batch_id`` rides along when the
    row's metadata carries one. The dispatch path binds this once for the
    DI-resolution context and hands the result to :func:`consume_one_job`
    as ``job_log``; a direct caller gets the same binding by default.
    """
    trace_id = ""
    span_context = span.get_span_context()
    if span_context.is_valid:
        trace_id = format(span_context.trace_id, "032x")
    batch_id: str | None = None
    if job.metadata:
        raw_bid = job.metadata.get("batch_id")
        if raw_bid is not None:
            batch_id = str(raw_bid)
    return bind_job_context(
        log,
        job_id=job.id,
        actor=job.actor,
        queue=job.queue,
        attempt=job.attempt,
        identity_key=job.identity_key,
        trace_id=trace_id,
        batch_id=batch_id,
    )


async def _pre_terminal_flush(
    job: JobRow,
    worker_id: UUID,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    worker_pool: "asyncpg.Pool | None",
    settings: WorkerSettings | None,
) -> "_ProgressBuffer | None":
    """Flush the job's dirty progress buffer ahead of its terminal write
    and return the buffer the write's progress fields are read from.

    The flush is shielded so a cancel landing mid-statement cannot strand
    the progress row half-written, but the shield costs a Task per call,
    and the flush itself is a no-op for a clean buffer (the common case:
    an actor that reported no progress). The dirty check is made here so
    only a flush that will issue a statement pays for the shield; the
    buffer's own no-op guard still holds behind it.
    """
    if progress_buffers is None:
        return None
    buffer = progress_buffers.get(job.id)
    if buffer is None or not buffer.dirty or worker_pool is None or settings is None:
        return buffer
    await shield_with_retrieval(
        _flush_buffer_immediate(
            worker_pool,
            settings.schema_name,
            job.id,
            worker_id,
            progress_buffers,
            # The shield detaches this flush from the caller's cancellation,
            # so only an inner bound can stop a saturated pool from parking
            # it for the life of the process.
            acquire_timeout=settings.dispatcher_command_timeout,
        )
    )
    return progress_buffers.get(job.id)


async def _run_terminal_path(  # pyright: ignore[reportUnusedFunction]  # Why: called by _dispatch_exception in _handlers.py via lazy import
    *,
    job: JobRow,
    worker_id: UUID,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    worker_pool: "asyncpg.Pool | None",
    settings: WorkerSettings | None,
    redis_client: "redis_async.Redis | None",
    handler: Callable[..., Awaitable[AttemptOutcome]],
    handler_args: tuple[object, ...],
    handler_kwargs: dict[str, object],
    status: str,
    terminal: bool,
    outcome: AttemptOutcome,
    job_exc: BaseException | None = None,
    disowned_jobs: set[UUID] | None = None,
    job_log: structlog.stdlib.BoundLogger | None = None,
    ctx: JobContext[BaseModel] | None = None,
) -> AttemptOutcome:
    """Pre-terminal flush, handler call, dirty reset, publish, and outcome.

    Consolidates the identical 15-line block that was copy-pasted across
    ten exception handlers in ``consume_one_job`` and
    ``_consume_transactional``.

    Infra failures (DB/network) raised by *handler*'s terminal write are
    caught here, not re-dispatched into generic exception handling, which
    would misclassify the infra error as the actor's failure (*job_exc*).
    The job row stays ``running``; it is disowned into *disowned_jobs* so
    the heartbeat stops renewing it and lock-lease expiry reclaims it.

    ``ctx`` supplies the lineage captured before actor code ran. Pre-dispatch
    callers have no context and resolve it from their unstarted row instead.
    """
    # The terminal double-write seam: every exception-routed terminal write
    # funnels here. A forked child that resumed mid-body reaches the same
    # write through the parent's sockets; the guard refuses it before the
    # handler runs, so one job's ledger can never be written by two
    # processes. (The guarded connection classes cover the wire itself;
    # this check covers the outcome before the wire can be reached.)
    assert_own_process(f"worker terminal write (job {job.id})")
    _pbuf = await _pre_terminal_flush(job, worker_id, progress_buffers, worker_pool, settings)
    _pseq, _pstate = _seq_and_state_after_flush_attempt(_pbuf)
    try:
        handler_result: AttemptOutcome = await handler(
            *handler_args,
            progress_seq=_pseq,
            progress_state=_pstate,
            **handler_kwargs,
        )
    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
        _log_terminal_write_failed(
            job_log if job_log is not None else _log,
            job,
            job_exc if job_exc is not None else infra_exc,
            infra_exc,
        )
        _disown_job(disowned_jobs, job)
        return outcome
    if progress_buffers is not None and handler_result != "noop":
        # The dirty clear is gated on the write landing, the same gate the
        # autonomous and transactional success paths apply (they clear only
        # after the fence confirmed the row): a "noop" means the row moved
        # underneath this attempt — a same-worker reclaim installed the live
        # attempt's buffer at this key — and clearing it would hide the live
        # attempt's unflushed progress delta from the flush tick (the
        # identity-scoping rule the buffer's exits apply).
        _buf = progress_buffers.get(job.id)
        if _buf is not None:
            _buf.dirty = False
    # A noop means no transition happened, the row moved underneath
    # this dispatch (a reclaim race), so publishing the requested
    # state change would announce a move the row never made.
    if redis_client is not None and settings is not None and handler_result != "noop":
        await _publish_state_change_event(
            redis_client,
            settings,
            job.id,
            job.actor,
            progress_buffers,
            parent_id=ctx.parent_id if ctx is not None else job.parent_id,
            root_job_id=(
                ctx.root_job_id if ctx is not None else resolve_job_lineage(job).root_job_id
            ),
            status=status,
            terminal=terminal,
            _override_seq=_pseq,
            _override_pending_state=_pstate,
        )
    return handler_result


_BARE_CALL_HOLD_FALLBACK_SECS: Final[float] = 60.0
"""Hold for an actor that never provably exited when neither deps nor
settings reached the consumer (a bare direct ``consume_one_job`` call). The
production dispatch path always carries one of the two; the fallback is the
default ``lock_lease``: the lease-expiry bound a stranded row already
imposes, so a naked call stays honest rather than assuming the actor gone
(hold=0) with no evidence either way."""


async def _interrupted_actor_hold(
    ctx: JobContext[BaseModel],
    *,
    deps: WorkerDeps | None,
    settings: WorkerSettings | None,
) -> timedelta:
    """Wait, bounded, for an interrupted actor to provably exit; return the
    hold its release must carry.

    An async actor has provably unwound by the time the cancellation handler
    runs: the ``CancelledError`` propagated through its frames to get here,
    and a sync actor that honoured the stop raised from its own thread,
    leaving its tracked handle done. Both earn ``hold=timedelta(0)``: the
    row is genuinely free the moment the release write lands, exactly the
    fast path a responsive actor has always had.

    A sync actor still executing in its executor thread (``task.cancel()``
    cancels the await, never the thread), a transactional actor whose tx
    task is still unwinding its rollback, and an async actor whose body
    task is still unwinding a start_to_close cancel (the deadline
    enforcement runs the body in its own task, see
    :func:`_enforce_start_to_close`) are not exited. Their tracked
    handles on *ctx* are the only proof available, so this parks on them:
    bounded by the remaining termination budget minus the release write's
    own retry budget, so the write still fits before the watchdog's
    deadline, and releases with hold=0 only on a provable exit inside that
    window. An actor that outlives the window (the unbounded sync
    actor) is still released, never stranded: the hold is the rest of this
    process's exit window plus the watchdog's exit tail
    (:func:`taskq.worker.shutdown._release_hold`), so the row becomes
    claimable only once this process is provably gone.

    A cancellation landing on the park (the TaskGroup teardown after
    RELEASING, a second forced cancel) ends the waiting, never the release:
    the hold below still covers the process's exit window.
    """
    loop = asyncio.get_running_loop()
    # The dispatch layer, the transactional consumer and the start_to_close
    # enforcement are the designated writers of these handles
    # (JobContext._set_sync_actor_task / _set_tx_unwind_task /
    # _set_actor_body_task); this shutdown arm is their designated reader.
    sync_handle = ctx._sync_actor_task  # pyright: ignore[reportPrivateUsage]  # Why: reading the dispatch layer's tracked thread handle: see the setter's contract.
    tx_handle = ctx._tx_unwind_task  # pyright: ignore[reportPrivateUsage]  # Why: reading the transactional consumer's unwind handle: see the setter's contract.
    body_handle = ctx._actor_body_task  # pyright: ignore[reportPrivateUsage]  # Why: reading the deadline enforcement's body-task handle: see the setter's contract.
    pending: list[asyncio.Task[object]] = [
        handle
        for handle in (sync_handle, tx_handle, body_handle)
        if handle is not None and not handle.done()
    ]
    if not pending:
        return timedelta(0)
    effective_settings = (
        settings if settings is not None else (deps.settings if deps is not None else None)
    )
    if effective_settings is None:
        return timedelta(seconds=_BARE_CALL_HOLD_FALLBACK_SECS)
    wait_budget = _actor_exit_wait_budget(
        deps,
        effective_settings,
        loop,
        reserve=_TERMINAL_WRITE_BUDGET.total_seconds(),  # pyright: ignore[reportPrivateUsage]  # Why: the release write's own bounded budget: the park must leave room for the write before the deadline.
    )
    still_pending: set[asyncio.Task[object]] | None = None
    if wait_budget > 0:
        try:
            _done, still_pending = await asyncio.wait(pending, timeout=wait_budget)
        except asyncio.CancelledError:
            # The park's patience ended early (a second cancel, the group
            # teardown after releasing): stop waiting, keep the release.
            still_pending = set(pending)
        if not still_pending:
            _log.info(
                "interrupted-actor-exited-in-window",
                kind="interrupted_actor_exit",
                job_id=str(ctx.job_id),
                actor=ctx.actor,
                waited_budget_seconds=wait_budget,
                outcome="exited",
            )
            return timedelta(0)
    _log.warning(
        "interrupted-actor-outlived-exit-window",
        kind="interrupted_actor_exit",
        job_id=str(ctx.job_id),
        actor=ctx.actor,
        waited_budget_seconds=wait_budget,
        outcome="held",
        still_alive_handles=sum(1 for t in (still_pending or set(pending)) if not t.done()),
    )
    return _release_hold(  # pyright: ignore[reportPrivateUsage]  # Why: the one hold computation both release writers share: the consumer arm and the releasing phase must never disagree on what "held until this process is provably gone" means.
        deps,
        effective_settings,
        loop,
    )


def _actor_exit_wait_budget(
    deps: WorkerDeps | None,
    settings: WorkerSettings,
    loop: asyncio.AbstractEventLoop,
    *,
    reserve: float,
) -> float:
    """Bounded patience, in loop-time seconds, for an interrupted actor's exit.

    Deadline-anchored when the shutdown started and the watchdog enforces
    the deadline: the remaining termination budget minus *reserve* (the
    release write's own bounded budget: parking to the last second would
    leave the release itself racing the watchdog trip), then CAPPED by the
    lease: the heartbeat (the row's only lease renewer) stops at
    ``shutdown_event``, so a park that outlived the lease would let the
    reclaim sweep re-pend a row whose actor thread is still executing (a
    single infra-failed RELEASING write away from the double-run). The cap
    (``lock_lease - heartbeat - reserve``, see
    ``WorkerSettings.release_park_lease_cap``) is the exact bound that
    makes the parked consumer's release write land before the earliest
    reclaim for any loadable config: safety by construction rather than
    by a cross-field rejection, which is why no validator enforces the
    lease/budget pair. Without an anchor or a guaranteed exit (watchdog
    disabled, a bare call, a shutdown that never stamped its start) the
    bound is the orchestrator's own post-cancel patience: the cleanup
    grace, after which RELEASING releases the row regardless, so parking
    longer buys nothing.
    """
    if not settings.watchdog_enabled:
        return settings.cleanup_grace_period
    started_at = deps.shutdown_started_at if deps is not None else None
    if started_at is None:
        return settings.cleanup_grace_period
    remaining = settings.termination_grace_period - (loop.time() - started_at) - reserve
    return max(0.0, min(remaining, settings.release_park_lease_cap))


async def _acquire_rate_limits_or_route_denial(
    *,
    job: JobRow,
    worker_id: UUID,
    validated_payload: BaseModel | None,
    payload_type: type[BaseModel],
    rate_limit_registry: RateLimitRegistry | None,
    rate_limits: Sequence[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] | None,
    reservations: Sequence[
        str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation
    ]
    | None,
    redis_client: "redis_async.Redis | None",
    worker_pool: asyncpg.Pool | None,
    clock: Clock,
    settings: WorkerSettings | None,
    deps: WorkerDeps | None,
    redis_client_is_worker_owned: bool,
    backend: Backend,
    consumer_span: trace.Span,
    actor_config: ActorConfigLike,
    error_reporter: ErrorReporter | None,
    job_log: structlog.stdlib.BoundLogger,
) -> tuple[list[AcquiredResource], BaseModel, AttemptOutcome | None]:
    """``consume_one_job``'s pre-try rate-limit pre-flight, extracted verbatim.

    Resolves the typed payload when the caller did not supply one (an
    invalid payload must never acquire), then acquires the actor's
    rate-limit resources on the bounded denial-retry budget. An acquire
    denial or a limiter-store dependency failure is routed to its terminal
    outcome here and returned as the third tuple element for the caller to
    return; the acquisition itself returns the ``(acquired,
    validated_payload, None)`` triple the try body continues with. The
    returned payload is always resolved (the fallback above the acquire
    runs unconditionally on a ``None`` input), so the second element is a
    plain ``BaseModel``; *job_log* arrives already defaulted by the caller.
    """
    _rl_limits: Sequence[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] = (
        rate_limits if rate_limits is not None else ()
    )
    _rl_reservations: Sequence[
        str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation
    ] = reservations if reservations is not None else ()
    _needs_acquire = bool(_rl_limits or _rl_reservations) and rate_limit_registry is not None

    # Resolve the typed model before rate-limit acquisition: an invalid payload must not
    # acquire, and non-refundably burn, a rate-limit token for an actor
    # body that can never run. acquire_for_actor then receives the validated
    # BaseModel, so keyed refs either hit the registry's isinstance fast path
    # (same model) or re-validate the model's dump, which carries the actor
    # model's applied defaults/aliases, not the raw row dict. The wrapped
    # PayloadValidationError propagates to the caller, exactly as it did
    # from the in-try fallback and as non-dependency acquire-path errors
    # still do (a wiring or programming defect must stay loud): callers
    # (dispatch_one_job's outer except, the in-memory runner's catch) own
    # the terminal write for pre-actor failures. A store-dependency failure
    # is the exception, the acquire boundary below fails it closed as the
    # limiter's own denial, because an infrastructure outage is not a job
    # outcome either.
    if validated_payload is None:
        # The row's stored version rides the raise, not the helper's
        # current-version default, so a row that predates a payload
        # migration is distinguishable from a malformed caller payload.
        validated_payload = validate_actor_payload(
            payload_type,
            job.payload,
            job.actor,
            payload_schema_ver=str(job.payload_schema_ver),
        )

    acquired: list[AcquiredResource] = []

    if _needs_acquire and rate_limit_registry is not None:

        async def _cancel_denial() -> bool:
            """Cancel a denied row inside the same owned operation as its release."""
            return await _cancel_fenced_unstarted(
                backend,
                job,
                worker_id,
                log=job_log,
                redis_client=_live_redis_client(deps, redis_client),
                settings=deps.settings if deps is not None else settings,
                progress_buffers=deps.progress_buffers if deps is not None else None,
                disowned_jobs=deps.disowned_jobs if deps is not None else None,
            )

        try:
            acquired = await _acquire_for_actor_with_denial_retry(
                rate_limit_registry,
                rate_limits=_rl_limits,
                reservations=_rl_reservations,
                job_id=job.id,
                worker_id=worker_id,
                payload=validated_payload,
                redis_client=redis_client,
                pg_pool=worker_pool,
                clock=clock,
                settings=settings,
                job_log=job_log,
                wait_for_release=_wait_for_bucket_release,
                deps=deps,
                redis_client_is_worker_owned=redis_client_is_worker_owned,
            )
        except ReservationUnavailable as e:
            # The handler owns the outcome tri-state (a snooze, a
            # deadline failure, a budget-exhaustion failure, or a noop
            # when the job moved underneath us), its result is this
            # dispatch's result, not a hardcoded reschedule. Routed
            # through _run_terminal_path exactly as _dispatch_exception
            # routes the in-actor denial for the same handler: the
            # snooze write's infra failures surface as
            # terminal-write-failed (never re-classified as the actor's
            # failure by an outer generic catch), and the scheduled
            # transition reaches Redis like every other requeue.
            if e.source == "reservation":
                handler_kwargs: dict[str, object] = {
                    "awaiting_prefix": "reservation:",
                    "outcome": "reservation_denied",
                    "debug_event": "consume-reservation-denied-noop",
                }
            else:
                handler_kwargs = {
                    "awaiting_prefix": "rate_limit:",
                    "outcome": "rate_limit_denied",
                    "debug_event": "consume-rate-limit-denied-noop",
                }
            handler_kwargs["error_reporter"] = error_reporter
            return (
                [],
                validated_payload,
                await shield_until_complete(
                    _with_acquire_cancel_fallback(
                        _run_terminal_path(
                            job=job,
                            worker_id=worker_id,
                            progress_buffers=deps.progress_buffers if deps is not None else None,
                            worker_pool=_live_worker_pool(deps, worker_pool),
                            settings=deps.settings if deps is not None else settings,
                            redis_client=_live_redis_client(deps, redis_client),
                            disowned_jobs=deps.disowned_jobs if deps is not None else None,
                            job_log=job_log,
                            handler=_handle_reservation_class_denied,
                            handler_args=(
                                backend,
                                job,
                                worker_id,
                                e,
                                consumer_span,
                                job_log,
                                actor_config,
                            ),
                            handler_kwargs=handler_kwargs,
                            status="scheduled",
                            terminal=False,
                            outcome="scheduled",
                            job_exc=e,
                        ),
                        _cancel_denial,
                    )
                ),
            )
        except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
            # The limiter's store could not answer. This try block wraps
            # only the acquire composition, so a store-failure-family
            # exception here has exactly one provenance, and one
            # response: the limiter's own fail-closed denial, never the
            # actor-failure accounting an escapee falls into (a retry
            # attempt burnt and the store's error persisted as the job's
            # error_class). The snooze write runs through the same
            # _run_terminal_path as an ordinary denial, so its infra
            # failures surface as terminal-write-failed and the row is
            # reclaimed by lock-lease expiry.
            #
            # Distinguishability: the denial carries an awaiting
            # annotation naming the unavailability and its cause
            # (rate_limit:unavailable:<error_type>), the
            # acquire_dependency_failures counter rises beside the
            # denials counter (an operator scaling a bucket on denials
            # alone would chase an outage with capacity), and the
            # warning is window-gated, a sustained outage denies every
            # rate-limited dispatch, and a warning per denial is a log
            # flood, not a signal.
            #
            # Non-consuming: the denial is infra backpressure about a
            # job whose actor never ran, so it rides mark_snoozed's
            # 'unavailable' arm (attempt refunded, no terminal arm) ,
            # never the budget-consuming bounded loop a saturation
            # denial deliberately takes. The reason is passed here,
            # explicitly: the store's unavailability is proven only at
            # this synthesis site, never inferred downstream.
            error_type = type(exc).__name__
            record_ratelimit_acquire_dependency_failure(error_type)
            now = monotonic()
            last_warned = _dependency_failure_warned.get(error_type)
            if last_warned is None or now - last_warned >= _DEPENDENCY_FAILURE_LOG_WINDOW_S:
                _dependency_failure_warned[error_type] = now
                job_log.warning(
                    "rate-limit-dependency-failure",
                    kind="rate_limit_dependency_failure",
                    error_class=error_type,
                    error_message=str(exc),
                )
            denial = ReservationUnavailable(
                bucket_name=f"unavailable:{error_type}",
                retry_after=DEFAULT_RESERVATION_BACKOFF,
                source="rate_limit",
            )
            # Why a direct __cause__ assignment: the synthetic denial is
            # constructed, not raised, so no except-context chains the
            # store failure automatically, the chain is what the
            # terminal-write infra log and any traceback reader see.
            denial.__cause__ = exc
            return (
                [],
                validated_payload,
                await shield_until_complete(
                    _with_acquire_cancel_fallback(
                        _run_terminal_path(
                            job=job,
                            worker_id=worker_id,
                            progress_buffers=deps.progress_buffers if deps is not None else None,
                            worker_pool=_live_worker_pool(deps, worker_pool),
                            settings=deps.settings if deps is not None else settings,
                            redis_client=_live_redis_client(deps, redis_client),
                            disowned_jobs=deps.disowned_jobs if deps is not None else None,
                            job_log=job_log,
                            handler=_handle_reservation_class_denied,
                            handler_args=(
                                backend,
                                job,
                                worker_id,
                                denial,
                                consumer_span,
                                job_log,
                                actor_config,
                            ),
                            handler_kwargs={
                                "awaiting_prefix": "rate_limit:",
                                "outcome": "rate_limit_denied",
                                "debug_event": "consume-rate-limit-dependency-failure-noop",
                                "error_reporter": error_reporter,
                                "denial_reason": "unavailable",
                            },
                            status="scheduled",
                            terminal=False,
                            outcome="scheduled",
                            job_exc=denial,
                        ),
                        _cancel_denial,
                    )
                ),
            )

    return acquired, validated_payload, None


def _consumed_terminal_seq(job: JobRow) -> int:
    """The seq a terminal write consumes: one past the row's durable seq.

    A state-change event is a new event on the job's stream, so the row's
    durable ``progress_seq`` is the head and the terminal write/event consume
    ``head + 1``. Publishing the head itself would be dropped by a seq-cursor
    subscriber, which discards every event with ``seq <= last_emitted_seq``.
    """
    return job.progress_seq + 1


async def _mark_cancelled_unstarted(
    backend: Backend, job: JobRow, worker_id: UUID, *, terminal_seq: int
) -> JobRow | None:
    """Fenced terminal write for a row that never reached a registry entry.

    ``terminal_seq`` is one past the row's durable ``progress_seq`` (see
    :func:`_consumed_terminal_seq`), so the write SETs the consumed value and
    the publish that follows carries exactly the same seq.
    """
    return await backend.mark_cancelled(
        job.id,
        worker_id,
        progress_seq=terminal_seq,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
    )


async def _settle_unstarted_cancel(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    *,
    log: structlog.stdlib.BoundLogger,
    redis_client: "redis_async.Redis | None",
    settings: WorkerSettings | None,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    disowned_jobs: set[UUID] | None,
    failed_event: str,
    failed_kind: str,
) -> Literal["cancelled", "noop", "failed"]:
    """Terminalise a never-started row a release write's fence declined.

    The pre-dispatch arms that hand a claimed row back (the take-to-register
    shutdown seam, an acquire-time rate-limit / reservation denial) all write
    through ``mark_snoozed``, whose predicate is ``cancel_phase = 0``. An
    operator-cancelled row matches no arm there, so the release no-ops - and
    no registry entry exists on these paths, so the cancel ladder cannot
    reach the row either. Left at the noop, the row stays ``running`` under
    this worker's lock: the ladder's unheld walk later abandons it as
    ``failed`` / ``CancellationAbandoned``, or the worker exits first and the
    lease-expiry reclaim re-pends and RE-RUNS a body the operator cancelled.

    The fenced ``mark_cancelled`` the consumer's other cancellation arms use
    settles it: it lands on a cancel-carrying row this worker still owns, and
    every other shape (terminal already, reclaimed, re-owned) no-ops its
    fence. A landed write publishes the terminal transition with the consumed
    seq (``job.progress_seq + 1``) as ``_override_seq`` so a seq-cursor
    subscriber keeps it. An infra failure is logged with its cause, the
    ``kind`` taxonomy, and ``error_class="infra"``, and the row is disowned so
    the lease reclaim is the backstop.

    Returns ``"cancelled"`` when the write landed, ``"failed"`` when it raised
    (disowned), and ``"noop"`` when the fence declined a row another writer
    owns.
    """
    terminal_seq = _consumed_terminal_seq(job)
    try:
        landed = await _mark_cancelled_unstarted(backend, job, worker_id, terminal_seq=terminal_seq)
    except Exception:
        log.exception(failed_event, kind=failed_kind, error_class="infra")
        _disown_job(disowned_jobs, job)
        return "failed"
    if not landed:
        return "noop"
    log_state_change(log, from_state="running", to_state="cancelled")
    if redis_client is not None and settings is not None:
        await _publish_state_change_event(
            redis_client,
            settings,
            job.id,
            job.actor,
            progress_buffers,
            parent_id=job.parent_id,
            root_job_id=resolve_job_lineage(job).root_job_id,
            status="cancelled",
            terminal=True,
            _override_seq=terminal_seq,
        )
    return "cancelled"


async def _cancel_fenced_unstarted(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    *,
    log: structlog.stdlib.BoundLogger,
    redis_client: "redis_async.Redis | None",
    settings: WorkerSettings | None,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    disowned_jobs: set[UUID] | None,
) -> bool:
    """Terminalise a never-started row a release write's fence declined.

    See :func:`_settle_unstarted_cancel` for the write, the publish and the
    failure law. Returns whether this call terminalised the row; no
    ``on_cancel`` hook runs because the body never started.
    """
    return (
        await _settle_unstarted_cancel(
            backend,
            job,
            worker_id,
            log=log,
            redis_client=redis_client,
            settings=settings,
            progress_buffers=progress_buffers,
            disowned_jobs=disowned_jobs,
            failed_event="cancel-fenced-release-failed",
            failed_kind="cancel_fenced_release_failed",
        )
        == "cancelled"
    )


async def _with_acquire_cancel_fallback(
    terminal_path: Awaitable[AttemptOutcome],
    cancel: Callable[[], Awaitable[bool]],
) -> AttemptOutcome:
    """Keep an acquire-denial release and its cancel fall-through together.

    The caller owns this whole coroutine through cancellation, not just the
    release statement: if teardown cancels the consumer while the release is
    on the wire, the fall-through still observes the cancel-fenced ``noop``
    and terminalises the unregistered row before the pool that writes it is
    closed. Normal outcomes retain their original tri-state.
    """
    outcome = await terminal_path
    if outcome == "noop" and await cancel():
        return "cancelled"
    return outcome


type UnstartedReleaseOutcome = Literal["scheduled", "failed", "cancelled", "noop"]


async def _release_unstarted_row(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    *,
    event_prefix: str,
    snooze_for: timedelta,
    metadata_update: dict[str, object],
    log: structlog.stdlib.BoundLogger,
    redis_client: "redis_async.Redis | None",
    settings: WorkerSettings | None,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    disowned_jobs: set[UUID] | None,
    release_failed_event: str,
    cancel_failed_event: str,
    noop_event: str,
    noop_kind: str,
    released_event: str | None,
    released_kind: str | None,
    cancel_fallback: (
        Callable[[], Awaitable[Literal["cancelled", "noop", "failed", "not_workflow"]]] | None
    ) = None,
    outcome: SnoozeOutcome = "snoozed",
    denial_reason: DenialReason = "capacity",
) -> UnstartedReleaseOutcome | None:
    """Release a pre-registration row and finish any cancel fall-through.

    One implementation for the shutdown seam and the dispatch-side arms. A
    ``mark_snoozed`` whose ``cancel_phase = 0`` predicate declines an
    operator-cancelled row falls through to the same fenced ``mark_cancelled``
    the consumer's other cancellation arms use, and a landed cancel publishes
    the terminal transition. Keeping one source of truth is what stops the two
    copies drifting on the return value, the wire event, and the failure
    taxonomy.

    Both writes consume ``job.progress_seq + 1``: a state-change event is a new
    event on the job's stream, so the write SETs that value durably and the
    publish carries exactly it. A deadline-exceeded snooze (``"failed"``) is
    itself terminal in that write, so its publish must say ``status="failed",
    terminal=True`` rather than advertising a non-terminal ``"scheduled"`` move
    at ``seq=0``.

    ``event_prefix`` names the arm for the arm-specific events. The failure
    events are passed as literals so every release failure is enumerable:
    each carries its cause at ``log.exception`` level, a
    ``kind=f"{prefix}_release_failed"`` / ``_cancel_failed`` field, and
    ``error_class="infra"``.

    Returns the snooze outcome on success, ``"cancelled"`` when the
    fall-through terminalised the row, ``"noop"`` when the fence declined it,
    or ``None`` when a write failed and the row was disowned.

    ``cancel_fallback`` overrides the vanilla terminal writer for a caller
    whose row belongs to another terminal protocol (the workflow dispatcher's
    fenced engine finalize). It runs only after the release's cancel fence
    declines, and answers the same outcome vocabulary plus ``"not_workflow"``:
    that answer means the substituted protocol refused the row (it is not one
    of its own after all), so this release's generic fenced terminal is the
    writer and runs in its place.

    *outcome* and *denial_reason* say WHY the row is going back, which is what
    the snooze statement keys its counters on: an admission denial
    (``"reservation_denied"`` / ``"rate_limit_denied"``) tallies
    ``rate_limit_blocked_count`` and leaves ``snooze_count`` alone, so a row
    that starved for capacity never reads as one that asked to wait. The
    default is the ordinary snooze every other arm writes.

    The caller owns this whole sequence through cancellation
    (:func:`taskq._shield.shield_until_complete`); neither write is detached
    from the pool it needs.
    """
    kind_prefix = event_prefix.replace("-", "_")
    terminal_seq = _consumed_terminal_seq(job)
    try:
        release_outcome = await backend.mark_snoozed(
            job.id,
            worker_id,
            snooze_for,
            metadata_update=metadata_update,
            progress_seq=terminal_seq,
            outcome=outcome,
            denial_reason=denial_reason,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        )
    except Exception:
        log.exception(
            release_failed_event,
            kind=f"{kind_prefix}_release_failed",
            error_class="infra",
            job_id=str(job.id),
            actor=job.actor,
        )
        _disown_job(disowned_jobs, job)
        return None
    if release_outcome != "noop":
        if released_event is not None:
            log.info(
                released_event,
                kind=released_kind,
                released_outcome=release_outcome,
                job_id=str(job.id),
                actor=job.actor,
            )
        if redis_client is not None and settings is not None:
            # Match the ordinary snooze path: publish the transition the write
            # actually made. A "failed" snooze is the deadline arm's terminal
            # write, so its event is terminal; "scheduled" is non-terminal. A
            # noop must not advertise a move the row never made.
            await _publish_state_change_event(
                redis_client,
                settings,
                job.id,
                job.actor,
                progress_buffers,
                parent_id=job.parent_id,
                root_job_id=resolve_job_lineage(job).root_job_id,
                status=release_outcome,
                terminal=release_outcome == "failed",
                _override_seq=terminal_seq,
            )
        return release_outcome
    log.debug(noop_event, kind=noop_kind, job_id=str(job.id), actor=job.actor)

    async def _generic_terminal() -> Literal["cancelled", "noop", "failed"]:
        return await _settle_unstarted_cancel(
            backend,
            job,
            worker_id,
            log=log,
            redis_client=redis_client,
            settings=settings,
            progress_buffers=progress_buffers,
            disowned_jobs=disowned_jobs,
            failed_event=cancel_failed_event,
            failed_kind=f"{kind_prefix}_cancel_failed",
        )

    settled = await (cancel_fallback() if cancel_fallback is not None else _generic_terminal())
    if settled == "not_workflow":
        # The substituted protocol refused the row (a workflow seam answering
        # NOT_WORKFLOW for a vanilla row carrying a user flow_id): the generic
        # fenced terminal is this release's own writer, so the row does not
        # stay running with nobody owning it.
        settled = await _generic_terminal()
    if settled == "cancelled":
        return "cancelled"
    return None if settled == "failed" else "noop"


async def _finish_unstarted_release_outcome(
    release_outcome: UnstartedReleaseOutcome | None,
    *,
    backend: Backend,
    job: JobRow,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    actor_config: ActorConfigLike | None,
    error_reporter: ErrorReporter | None,
) -> AttemptOutcome:
    """Map an unstarted-row release result onto :data:`AttemptOutcome`.

    Fires terminal deadline-exceeded reporting when ``mark_snoozed`` landed on
    its deadline arm (``"failed"``), and never reports an unlanded release
    (``"noop"`` or ``None``) as ``"scheduled"``.
    """
    if release_outcome == "failed":
        if actor_config is not None:
            await _report_snooze_deadline_exceeded(
                backend=backend,
                job=job,
                span=span,
                log=log,
                actor_config=actor_config,
                error_reporter=error_reporter,
            )
        return "failed"
    if release_outcome == "cancelled":
        return "cancelled"
    if release_outcome == "scheduled":
        return "scheduled"
    # "noop" (fenced out) or None (write failed and row disowned): never
    # report an unlanded release as "scheduled".
    return "noop"


async def _release_shutdown_unstarted(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    *,
    log: structlog.stdlib.BoundLogger,
    redis_client: "redis_async.Redis | None",
    settings: WorkerSettings | None,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    disowned_jobs: set[UUID] | None,
    span: trace.Span | None = None,
    actor_config: ActorConfigLike | None = None,
    error_reporter: ErrorReporter | None = None,
) -> AttemptOutcome:
    """Release a pre-registration row at the take-to-register shutdown seam.

    The row has no registry entry, so this release is its only writer, and its
    caller keeps the consumer alive until the operation returns
    (:func:`taskq._shield.shield_until_complete`) - the TaskGroup join that
    owns the consumer therefore completes before the deps teardown closes the
    pool this writes through. See :func:`_release_unstarted_row` for the
    shared write sequence.
    """
    outcome = await _release_unstarted_row(
        backend,
        job,
        worker_id,
        event_prefix="shutdown",
        snooze_for=timedelta(seconds=10),
        metadata_update={"released_reason": "shutdown"},
        log=log,
        redis_client=redis_client,
        settings=settings,
        progress_buffers=progress_buffers,
        disowned_jobs=disowned_jobs,
        release_failed_event="shutdown-release-failed",
        cancel_failed_event="cancel-fenced-release-failed",
        noop_event="shutdown-release-noop",
        noop_kind="shutdown_release_noop",
        released_event="shutdown-released-before-body",
        released_kind="shutdown_released_before_body",
        outcome="released",
    )
    return await _finish_unstarted_release_outcome(
        outcome,
        backend=backend,
        job=job,
        span=span if span is not None else trace.get_current_span(),
        log=log,
        actor_config=actor_config,
        error_reporter=error_reporter,
    )


async def consume_one_job(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    *,
    deps: WorkerDeps | None = None,
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
    actor_config: ActorConfigLike,
    payload_type: type[BaseModel],
    clock: Clock,
    logger: structlog.stdlib.BoundLogger | None = None,
    max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF,
    active_jobs: ActiveJobRegistry | None = None,
    enqueuer: SubJobEnqueuer | None = None,
    transaction_conn: ConnLike | None = None,
    validated_payload: BaseModel | None = None,
    rate_limit_registry: RateLimitRegistry | None = None,
    rate_limits: Sequence[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] | None = None,
    reservations: Sequence[
        str | KeyedReservationRef | QueuePartitionReservationRef | ConcurrencyReservation
    ]
    | None = None,
    redis_client: "redis_async.Redis | None" = None,
    redis_client_is_worker_owned: bool = False,
    worker_pool: asyncpg.Pool | None = None,
    settings: WorkerSettings | None = None,
    error_reporter: ErrorReporter | None = None,
    fallback_result_ttl: timedelta | None = None,
    job_log: structlog.stdlib.BoundLogger | None = None,
    prepare_execution: Callable[[], contextlib.AbstractAsyncContextManager[object]] | None = None,
) -> AttemptOutcome:
    """Run one job's full  try/except sequence.

    The worker's dispatch_one_job helper wraps calls to this function
    with build_actor_scope to provide per-invocation TRANSIENT scope
    and DI resolution for the actor's declared dependencies.

    Returns the job's terminal outcome for span status and metric
    recording by the caller (``dispatch_one_job``).

    ``payload_type`` is the actor's payload model. The typed model is
    resolved before rate-limit acquisition: on the dispatch path
    (``dispatch_one_job``), ``validated_payload`` is already set when this
    function is called; a direct caller that passes
    ``validated_payload=None`` gets the fallback
    ``validate_actor_payload`` call, whose
    :class:`~taskq.exceptions.PayloadValidationError` propagates to the
    caller before any token is consumed, an invalid payload must not
    acquire (and non-refundably burn) a rate-limit token for an actor body
    that can never run. ``acquire_for_actor`` then receives the validated
    ``BaseModel`` (not the raw row dict): a ``KeyedRateLimitRef`` /
    ``KeyedReservationRef`` whose ``payload_type`` is the actor's model hits
    the registry's isinstance fast path, while a stricter cross-model ref
    re-validates the model's dump, which carries the actor model's applied
    defaults and aliases. The :class:`JobContext` handed to the actor always
    carries a typed, validated :class:`pydantic.BaseModel` instance. The
    bound is ``BaseModel`` here (the registry is heterogeneous); per-actor
    ``P`` flows from the call site that selected ``payload_type``.

    ``enqueuer`` is the SubJobEnqueuer the dispatch path selected, the
    per-job instance bound to the slot transaction connection on the
    per-slot path, or the per-loop instance ``_main`` constructs after
    ``loop_scope.bootstrap()``. When provided, the live JobContext uses
    this enqueuer so sub-enqueues are transactional.

    ``error_reporter`` is an optional :class:`~taskq.obs.ErrorReporter`
    invoked when a job reaches a terminal failure state (retry exhausted
    or non-retryable error).  When ``None``, no error reporting occurs.

    ``fallback_result_ttl`` is the worker-side ``@actor(result_ttl=...)``
    literal, forwarded to the success terminal write so a cleared stored
    override still computes ``result_expires_at`` from completion rather
    than keeping the enqueue-pinned value.
    The reporter call is wrapped in a try/except, a failing reporter
    never crashes the worker.

    ``job_log`` is the job-bound logger a caller has already built (the
    dispatch path binds one for the DI-resolution context and hands it
    here so the job's lines come from one logger, bound once); when
    ``None`` it is bound here from ``logger`` and the current span.

    ``transaction_conn`` is the connection the job's transaction runs
    on, the connection this dispatch acquired from the worker's slot
    pool on the per-slot path, or the resolved LOOP-scope
    asyncpg.Connection (None when no LOOP-scope connection provider is
    registered). When present, the consumer opens a transaction on it
    for the success path and wraps the entire block in
    ``asyncio.shield`` per G8.

    When ``deps`` is provided, it is authoritative for ``worker_pool`` and
    fan-out ``redis_client``. The explicit ``worker_pool`` and
    ``redis_client`` arguments act as fallbacks when ``deps is None``, while
    a distinct caller-supplied ``redis_client`` is still honored on
    rate-limit acquire when ``redis_client_is_worker_owned`` is ``False``.

    Rate-limit / reservation acquire-release wrapping ( through
    ): when ``rate_limit_registry`` is provided and the actor
    declares ``rate_limits`` or ``reservations``,
    :meth:`RateLimitRegistry.acquire_for_actor` is called before the
    actor body.  On denial (``ReservationUnavailable``), the job is
    snoozed and the actor body is not invoked.  After the actor body
    completes (success, failure, cancellation, or shutdown),
    :meth:`RateLimitRegistry.release_for_actor` is called in the
    ``finally`` block. Release is best-effort within one shared bounded
    envelope and is awaited directly: the registry absorbs a teardown
    cancellation until every handle has had one attempt, then re-raises it,
    so pool teardown stays behind the release rather than racing a detached
    task that still needs the pool.
    """
    consumer_span = trace.get_current_span()
    if job_log is None:
        job_log = bind_job_log(logger if logger is not None else _log, job, span=consumer_span)

    # The fork guard at the attempt boundary: a forked child that resumed
    # the worker's loop and picked up its own job claims it here, through
    # the parent's sockets. Fail loud before anything else - no claim
    # write, no rate-limit token, no ledger entry, the child gets the
    # refusal and the parent's job row is untouched by it.
    assert_own_process(f"worker job attempt (job {job.id})")

    acquired, validated_payload, denial_outcome = await _acquire_rate_limits_or_route_denial(
        job=job,
        worker_id=worker_id,
        validated_payload=validated_payload,
        payload_type=payload_type,
        rate_limit_registry=rate_limit_registry,
        rate_limits=rate_limits,
        reservations=reservations,
        redis_client=redis_client,
        worker_pool=worker_pool,
        clock=clock,
        settings=settings,
        deps=deps,
        redis_client_is_worker_owned=redis_client_is_worker_owned,
        backend=backend,
        consumer_span=consumer_span,
        actor_config=actor_config,
        error_reporter=error_reporter,
        job_log=job_log,
    )
    # ── Buffer registration ────────────────────────────────────────────────
    # Resolved before the denial return below: the acquire-time denial's
    # cancel fall-through is as much a terminal write as the shutdown seam's.
    # The pool and the Redis client are deliberately NOT captured here: the
    # credential reload swaps and closes them, so every post-acquire I/O site
    # below resolves them live through _live_worker_pool/_live_redis_client.
    _effective_settings = deps.settings if deps is not None else settings
    _progress_buffers = deps.progress_buffers if deps is not None else None
    # The buffer-write wake signal, supplied by the same deps shell that
    # supplies the buffers. Read with the same tolerance as the fields
    # below: the consumer's unit pins drive deps doubles that model only
    # the fields their seam reads, and a double without the signal simply
    # leaves its context unable to wake a parked flush loop.
    _progress_dirty_event = (
        getattr(deps, "progress_dirty_event", None) if deps is not None else None
    )
    _pending_publish_tasks = getattr(deps, "pending_publish_tasks", None)
    _disowned_jobs = deps.disowned_jobs if deps is not None else None

    if denial_outcome is not None:
        # The acquire path owns the release and any cancel fall-through as one
        # operation that finishes before this consumer's cancellation is
        # re-raised. Do not repeat a fenced cancel here.
        return denial_outcome

    # This attempt's own buffer, captured for the exit paths below: the
    # buffer is installed eagerly here and the same key can be overwritten
    # by a later attempt's buffer when the lease lapses mid-run and the same
    # worker re-claims the job, so the exits must remove and flush the entry
    # this attempt installed, never a bare-id pop of whatever the key holds
    # by then.
    _buf: _ProgressBuffer | None = None

    # Derived from the row before any context token is set: everything the
    # attempt installs is below, so nothing can raise between the sets and
    # the try whose finally unwinds them.
    lineage = resolve_job_lineage(job)

    _parent_tags_token = _parent_tags_var.set(tuple(job.tags))
    # The fan-out ledger stamp: the sibling contextvar, set and
    # reset with the tags token — every child enqueue under this attempt
    # carries this job's id as parent_id. The root-lineage var is set
    # unconditionally beside it: a legacy child's unknown root must CLEAR
    # any enclosing root context, not inherit it.
    _parent_job_id_token = _parent_job_id_var.set(job.id)
    _root_job_id_token = _root_job_id_var.set(lineage.children_root_job_id)

    # This attempt's own registration, captured for the exit path below:
    # the lease can lapse mid-run, the same worker can re-claim the job, and
    # the re-claimed attempt overwrites the registry key with its entry. The
    # finally must deregister the entry this attempt registered, never a
    # bare-id pop of whatever the key holds by then, or the stale exit
    # evicts the live attempt's registration and every held_ids() reader
    # misreads the map.
    _active_entry: _ActiveJob | None = None

    try:
        # The seam's observable, read the way the release-park bound reads
        # it (the deps doubles of the consumer's unit pins are hand-built
        # duck types that model no shutdown fields; getattr's None default
        # reads them as "not shutting down", their tests' meaning). The
        # isinstance guard is the Mock-shape of the same tolerance: a
        # spec'd Mock that never stamped the field resolves the getattr to
        # an auto-created attribute, which is not a float and therefore
        # not a stamp - the field is ``float | None``, its only real value
        # the orchestration's ``loop.time()``.
        _shutdown_started = getattr(deps, "shutdown_started_at", None) if deps is not None else None
        if isinstance(_shutdown_started, float):
            # the take-to-register shutdown seam. Everything between this
            # attempt's take and this line - di resolution, payload validation,
            # the slot-pool acquire, and the reservation-denial retry loop - is
            # a window the shutdown ladder cannot see: cancelling stamps and
            # forcing cancels iterate registered entries only, and this attempt
            # registers just below. An acquire that lands during shutdown makes
            # it worse than a missed cancel: the ladder's own unwind of a
            # sibling releases the bucket this retry is parked on, the wake
            # acquires the slot, and the body starts after SIGTERM - the
            # process's TaskGroup join then waits out the body's full natural
            # runtime, past the termination grace (observed 30s bodies under a
            # 15s grace, system-e2e cap-churn). The body must not start under a
            # shutdown in progress. The observable is shutdown_started_at,
            # stamped in the same synchronous block that raises the phase to
            # draining (the orchestrator's entry), so the two are one signal
            # with no await between them. This row never reached an actor, so
            # the claim bought nothing and spends nothing: mark_snoozed's
            # ``outcome="released"`` arm refunds the attempt increment without
            # incrementing snooze_count or rate_limit_blocked_count and releases
            # the row to the fleet on a short delay - the same bounded, fenced
            # release the actor-not-found arm applies - and the outer finally
            # below returns the acquired composition. The claim intent stays live until the
            # consumer loop's own finally resolves it, so every hand-back pass
            # keeps excluding the row while this release is in flight. On an
            # infra failure the row stays running and is disowned: the
            # lock-lease reclaim is the backstop, exactly the actor-not-found
            # failure arm.
            return await shield_until_complete(
                _release_shutdown_unstarted(
                    backend,
                    job,
                    worker_id,
                    log=job_log,
                    redis_client=_live_redis_client(deps, redis_client),
                    settings=_effective_settings,
                    progress_buffers=_progress_buffers,
                    disowned_jobs=_disowned_jobs,
                    span=consumer_span,
                    actor_config=actor_config,
                    error_reporter=error_reporter,
                )
            )

        # the seam precedes the install. The buffer is installed only after the
        # seam has declined to fire: the guard's return above would otherwise
        # exit between the install and the inner ``try`` whose ``finally`` is
        # the buffer's only removal (map hygiene: every shutdown-raced
        # dispatch would leak one ``progress_buffers`` entry, and the flush
        # tick's dirty-scan would iterate it forever). The guard needs nothing
        # the install provides - its inputs are the deps' shutdown stamp and
        # the backend release - so the order is free, and the leak is not.
        if _progress_buffers is not None:
            # attempt seeds the buffer's flush-fence epoch: a stale flush
            # landing after a same-worker redispatch to a later attempt
            # no-ops instead of clobbering the new epoch's progress.
            _buf = _ProgressBuffer(job_id=job.id, base_seq=job.progress_seq, attempt=job.attempt)
            _progress_buffers[job.id] = _buf
            # The running transition is itself an event on the job's stream:
            # it consumes the next seq (the seq is a strict total order over
            # progress and state-change events alike), recorded on the buffer
            # so the running publish below, every later ctx.progress call,
            # the flush deltas, and the terminal helpers all stack on it and
            # no later event can repeat the seq it carried. The consumption
            # rides the next flush delta or the next mark_* absolute set to
            # the durable row, so the next attempt's buffer seeds past it.
            _consume_state_change_seq(_buf)

        live_enqueuer = (
            enqueuer
            if enqueuer is not None
            else SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=None,
                backend=backend,
                # Same getattr-with-default convention as notify_enabled
                # above: the consumer's unit tests drive SimpleNamespace
                # stand-ins for WorkerSettings; strict defaults False
                # there. env_queues is the two-source rule's second
                # source.
                queues_strict=bool(getattr(_effective_settings, "queues_strict", False)),
                env_queues=getattr(_effective_settings, "queues", None),
                actor_defaults=validate_actor_defaults_mode(
                    getattr(_effective_settings, "actor_defaults", "literal")
                ),
                idempotency_max_bytes=int(
                    getattr(
                        _effective_settings,
                        "idempotency_key_max_bytes",
                        MAX_IDEMPOTENCY_KEY_BYTES,
                    )
                ),
            )
        )

        ctx: JobContext[BaseModel] = JobContext(
            job_id=job.id,
            actor=job.actor,
            queue=job.queue,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            snooze_count=job.snooze_count,
            worker_id=worker_id,
            payload=validated_payload,
            jobs=live_enqueuer,
            log=job_log,
            parent_id=job.parent_id,
            root_job_id=lineage.root_job_id,
            span=consumer_span if not isinstance(consumer_span, trace.NonRecordingSpan) else None,
            _decision_sink=as_decision_sink(backend),
            _progress_buffers=_progress_buffers,
            _progress_dirty_event=_progress_dirty_event,
            _progress_event_loop=(
                asyncio.get_running_loop() if _progress_dirty_event is not None else None
            ),
            _redis_client=redis_client,
            _redis_client_getter=(lambda: deps.redis_client) if deps is not None else None,
            _worker_settings=_effective_settings,
            _pending_publish_tasks=_pending_publish_tasks,
        )

        # the window guard comment lives at the try below; these are the
        # no-await computations the guard does not need to cover.
        _completion: object = None

        _effective_start_to_close = (
            job.start_to_close
            if job.start_to_close is not None
            else getattr(_effective_settings, "default_start_to_close", None)
        )
        timeout: float | None = (
            _effective_start_to_close.total_seconds()
            if _effective_start_to_close is not None
            else None
        )

        consumer_span.add_event(
            "lifecycle.running",
            attributes={"from_state": "pending", "to_state": "running"},
        )

        # the window guard . Between the buffer's install above and the attempt
        # ``try`` below sit two awaits: the active-jobs registration and the
        # running publish. A cancellation delivered at either leaves this frame
        # without running the attempt try's ``finally`` — the buffer's only
        # removal and the registry entry's — exactly the leak the shutdown-seam
        # guard above closed for its own exit. The guard applies the same
        # identity-scoped cleanup (the key may already hold a re-claim's live
        # buffer; only this attempt's is removed) and re-raises: the row is
        # still this attempt's to terminalise, and the cancel arms below are
        # its writers, so the guard only cleans the maps, never the row.
        try:
            if active_jobs is not None:
                task = asyncio.current_task()
                assert task is not None
                _active_entry = await active_jobs.register(
                    job.id,
                    task,
                    ctx,
                    routing_queue=job.claimed_routing_queue or job.queue,
                )

            _running_redis = _live_redis_client(deps, redis_client)
            if _running_redis is not None and _effective_settings is not None:
                await _publish_state_change_event(
                    _running_redis,
                    _effective_settings,
                    job.id,
                    job.actor,
                    _progress_buffers,
                    parent_id=job.parent_id,
                    root_job_id=lineage.root_job_id,
                    status="running",
                    terminal=False,
                )
        except BaseException:
            if _progress_buffers is not None and _progress_buffers.get(job.id) is _buf:
                del _progress_buffers[job.id]
            if active_jobs is not None and _active_entry is not None:
                await active_jobs.deregister(job.id, _active_entry)
            raise

        # The attempt span's rendering of the failure, carried across the
        # re-raise to the terminal handler below so the traceback is rendered
        # and scrubbed once, not once per sink.
        attempt_text: ExceptionText | None = None
        pool_release_exc: IsolatedPoolSaturatedError | IsolatedPoolUnavailableError
        try:
            with safe_start_span(
                f"attempt.{job.attempt}",
                kind=SpanKind.INTERNAL,
            ) as attempt_span:
                try:
                    if transaction_conn is not None:
                        tx_outcome = await _consume_transactional(
                            backend,
                            job,
                            worker_id,
                            ctx,
                            live_enqueuer,
                            transaction_conn,
                            run_actor,
                            actor_config,
                            timeout,
                            max_retry_backoff,
                            active_jobs,
                            consumer_span,
                            job_log,
                            progress_buffers=_progress_buffers,
                            redis_client=redis_client,
                            settings=_effective_settings,
                            worker_pool=worker_pool,
                            error_reporter=error_reporter,
                            fallback_result_ttl=fallback_result_ttl,
                            disowned_jobs=_disowned_jobs,
                            deps=deps,
                        )
                        _completion = _OK if tx_outcome == "succeeded" else None
                        if tx_outcome == "succeeded":
                            consumer_span.add_event(
                                "lifecycle.succeeded",
                                attributes={"from_state": "running", "to_state": "succeeded"},
                            )
                            log_state_change(ctx.log, from_state="running", to_state="succeeded")
                            return "succeeded"
                        return tx_outcome
                    else:
                        _auto_outcome = await _consume_autonomous(
                            backend,
                            job,
                            worker_id,
                            ctx,
                            run_actor,
                            timeout,
                            active_jobs,
                            job_log,
                            actor_config,
                            deps=deps,
                            progress_buffers=_progress_buffers,
                            redis_client=redis_client,
                            settings=_effective_settings,
                            worker_pool=worker_pool,
                            fallback_result_ttl=fallback_result_ttl,
                            prepare_execution=prepare_execution,
                        )
                        if _auto_outcome == "succeeded":
                            consumer_span.add_event(
                                "lifecycle.succeeded",
                                attributes={"from_state": "running", "to_state": "succeeded"},
                            )
                            log_state_change(ctx.log, from_state="running", to_state="succeeded")
                        return _auto_outcome
                except (IsolatedPoolSaturatedError, IsolatedPoolUnavailableError) as pool_exc:
                    # Expected pre-start capacity release: the isolated actor
                    # never started, so record truthful non-ERROR span
                    # attributes and absorb the exception before exiting
                    # safe_start_span (which marks escaped exceptions ERROR).
                    if attempt_span.is_recording():
                        release_reason = (
                            "isolate-pool-saturated"
                            if isinstance(pool_exc, IsolatedPoolSaturatedError)
                            else "isolate-pool-unavailable"
                        )
                        attempt_span.set_attribute("taskq.attempt.outcome", "released")
                        attempt_span.set_attribute("taskq.release_reason", release_reason)
                    pool_release_exc = pool_exc
                except Exception as exc:
                    # Recorded here rather than by safe_start_span's fallback
                    # (which renders afresh) so the handler can share the text.
                    # Only a recording span is worth a rendering: with tracing
                    # off, a Snooze must not pay for a traceback nobody reads,
                    # and the handlers that need one render it themselves.
                    # ``Exception``, not ``BaseException``: cancellation and
                    # the terminal-write sentinels are not attempt failures
                    # (and recording a cancel on the attempt span would
                    # misstate it as an exception). A non-Exception
                    # BaseException from an actor body skips this recording;
                    # the generic handler renders its traceback itself when
                    # *text* arrives None.
                    if attempt_span.is_recording():
                        if isinstance(exc, IsolatedActorError):
                            attempt_text = ExceptionText(
                                type_name=exc.remote_error_class,
                                raw_stacktrace=exc.remote_error_traceback,
                                message=ScrubbedText(exc.remote_error_message),
                                stacktrace=ScrubbedText(exc.remote_error_traceback),
                            )
                        else:
                            # Unwrap the SystemExit carrier before rendering so
                            # the span, logs, and durable row share the actor's
                            # own exception identity and message, matching the
                            # transactional and non-recording paths.
                            attempt_text = render_exception(unwrap_system_exit(exc))
                        record_exception_text(attempt_span, attempt_text)
                    raise

            # Every normal or error path inside the attempt span returns or
            # re-raises; reaching here means pool_release_exc was captured above
            # as an expected pre-start capacity/unavailability release.
            is_saturated = isinstance(pool_release_exc, IsolatedPoolSaturatedError)
            event_prefix = "isolate-pool-saturated" if is_saturated else "isolate-pool-unavailable"
            kind_prefix = event_prefix.replace("-", "_")
            job_log.warning(
                f"{event_prefix}-release",
                kind=f"{kind_prefix}_release",
                job_id=str(job.id),
                actor=job.actor,
                error=str(pool_release_exc),
            )
            release_outcome = await shield_until_complete(
                _release_unstarted_row(
                    backend,
                    job,
                    worker_id,
                    event_prefix=event_prefix,
                    snooze_for=timedelta(seconds=5),
                    metadata_update={"released_reason": event_prefix},
                    log=job_log,
                    redis_client=_live_redis_client(deps, redis_client),
                    settings=_effective_settings,
                    progress_buffers=_progress_buffers,
                    disowned_jobs=_disowned_jobs,
                    release_failed_event=f"{event_prefix}-release-failed",
                    cancel_failed_event="cancel-fenced-release-failed",
                    noop_event=f"{event_prefix}-release-noop",
                    noop_kind=f"{kind_prefix}_release_noop",
                    released_event=f"{event_prefix}-released",
                    released_kind=f"{kind_prefix}_released",
                    outcome="released",
                )
            )
            return await _finish_unstarted_release_outcome(
                release_outcome,
                backend=backend,
                job=job,
                span=consumer_span,
                log=job_log,
                actor_config=actor_config,
                error_reporter=error_reporter,
            )

        except asyncio.CancelledError:
            if _completion is _OK:
                raise
            if transaction_conn is not None:
                live_enqueuer.discard_buffer()
            entry = active_jobs.get(job.id) if active_jobs is not None else None
            if entry is not None and entry.cancel_phase >= CancelPhase.ABANDON_PENDING:
                raise
            if (
                entry is not None
                and entry.cancel_origin is CancelOrigin.NONE
                and deps is not None
                and deps.shutdown_phase is not ShutdownPhase.NONE
            ):
                # A registration that landed after cancelling's stamping
                # pass (a slow slot-pool acquire or di resolution held the
                # take-to-register window open past every phase snapshot)
                # is torn down by the worker's own teardown cancellation
                # with no origin recorded. While the orchestration runs it
                # is the only canceler that could be driving this task:
                # stamp shutdown so the routing below releases the attempt
                # back to the fleet instead of terminalising a deploy's
                # work. The row stays the final arbiter: an operator cancel
                # already on the row fences the release (cancel_phase != 0)
                # and the fall-through to mark_cancelled below keeps the
                # operator's verdict.
                entry.cancel_origin = CancelOrigin.SHUTDOWN
                entry.ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the consumer is the designated writer of its own context's origin stamp when it completes the orchestration's missed stamp (set alongside the registry entry's, per the field's contract).
            # Identity-scoped (the same fence the deregister below applies):
            # the terminal override reads and removes this attempt's buffer,
            # never a bare-id pop of the key. A same-worker re-claim
            # overwrote the key with the live attempt's buffer; a stale
            # attempt must neither consume the live attempt's seq as its
            # terminal override nor evict the live buffer from the flush
            # loop's dirty snapshots.
            _cancel_buf = _buf
            if _progress_buffers is not None and _progress_buffers.get(job.id) is _buf:
                del _progress_buffers[job.id]
            _cancel_seq, _cancel_state = _terminal_seq_and_state(_cancel_buf)
            _cancel_state_for_write = (
                _cancel_state if _cancel_buf is not None and _cancel_buf.dirty else None
            )
            if entry is not None and entry.cancel_origin is CancelOrigin.SHUTDOWN:
                # Infrastructure interruption (SIGTERM / drain monitor),
                # not an operator cancel: release the attempt back to the
                # fleet instead of terminalising it (the spent attempt
                # stands; no refund). The hold is earned, never assumed:
                # an async actor
                # has provably unwound by the time this handler runs (the
                # cancellation propagated through its frames to get
                # here), and a sync actor that honoured the stop raised
                # from its own thread: both are gone, hold=0, and the
                # row lands pending at the head of the order: available
                # immediately, no error recorded. A
                # sync actor still executing in its executor thread
                # (task.cancel() cancels the await, never the thread) and
                # a transactional actor still unwinding its rollback are
                # not gone: _interrupted_actor_hold parks on their
                # tracked handles, bounded by the remaining termination
                # budget, and holds the release behind this process's
                # exit window when they never finish: the row must not
                # be claimable while this process might still touch it
                #
                #
                # The row is the final arbiter: a "noop" means the fence
                # declined the release: an operator cancel raced the
                # deploy onto the row (cancel_phase != 0), the releasing
                # phase already released it while this consumer parked,
                # or the row moved underneath the attempt (a reclaim),
                # and the attempt falls through to the ordinary cancel
                # write below, whose own fence decides what is left to
                # write. Retried like every other state write (the
                # bounded budget of _terminal_write_with_retry): see the
                # mark_cancelled arm below for why a retry is safe inside
                # this handler and what a second cancel does to it.
                release_hold = await _interrupted_actor_hold(
                    ctx,
                    deps=deps,
                    settings=_effective_settings,
                )
                interrupt_outcome: str | None = None
                ack = interrupted_ack_recovery(backend, job)
                try:
                    interrupt_outcome = await _terminal_write_with_retry(
                        lambda: backend.mark_interrupted(
                            job.id,
                            worker_id,
                            attempt=job.attempt,
                            claim_epoch=job.claim_epoch,
                            hold=release_hold,
                            progress_seq=_cancel_seq,
                            progress_state=_cancel_state_for_write,
                        ),
                        log=job_log,
                        job=job,
                        write_name="mark_interrupted",
                        is_fence_miss=ack.is_fence_miss,
                        recover_committed=ack.recover_committed,
                    )
                except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
                    # Best-effort, exactly like the cancel write below: the
                    # row stays 'running', disowned so lock-lease expiry
                    # reclaims it. Do not fall through to mark_cancelled ,
                    # the row carries no operator cancel, so a cancel write
                    # here would terminalise an infrastructure interruption.
                    # The infra error is swallowed, never re-raised: a bare
                    # `raise` here re-raises infra_exc, replacing the
                    # CancelledError this handler is handling, so the
                    # interruption escapes consume_one_job as a job
                    # exception and dispatch's generic handler spends the
                    # attempt's budget on a deploy: the exact mislabel the
                    # mark_cancelled arm's comment below describes (an
                    # eaten cancellation). Logged and disowned
                    # above; the `raise` at the end of this handler
                    # propagates the cancellation.
                    _log_terminal_write_failed(job_log, job, None, infra_exc)
                    _disown_job(_disowned_jobs, job)
                except asyncio.CancelledError:
                    _disown_job(_disowned_jobs, job)
                    raise
                if interrupt_outcome is None:
                    # Infra-failed release write: logged and disowned
                    # above, and nothing further may write (the comment in
                    # the except arm says why). The handler's final raise
                    # below is what leaves this arm.
                    raise
                if interrupt_outcome != "noop":
                    _interrupted_status = (
                        "failed"
                        if interrupt_outcome == "failed:DeadlineExceeded"
                        else interrupt_outcome
                    )
                    consumer_span.add_event(
                        "lifecycle.interrupted",
                        attributes={"from_state": "running", "to_state": _interrupted_status},
                    )
                    log_state_change(
                        ctx.log,
                        from_state="running",
                        to_state=_interrupted_status,
                        reason="interrupted",
                    )
                    _interrupted_redis = _live_redis_client(deps, redis_client)
                    if _interrupted_redis is not None and _effective_settings is not None:
                        await _publish_state_change_event(
                            _interrupted_redis,
                            _effective_settings,
                            job.id,
                            job.actor,
                            None,
                            parent_id=job.parent_id,
                            root_job_id=lineage.root_job_id,
                            status=_interrupted_status,
                            terminal=interrupt_outcome == "failed:DeadlineExceeded",
                            _override_seq=_cancel_seq,
                            _override_pending_state=_cancel_state,
                        )
                    raise
                # "noop": the fence declined, an operator cancel landed on
                # the row first (cancel_phase != 0), or the row already
                # moved (released by releasing, reclaimed, terminalised).
                # The operator's request owns the terminal state; fall
                # through to mark_cancelled.
            consumer_span.add_event(
                "lifecycle.cancelled",
                attributes={"from_state": "running", "to_state": "cancelled"},
            )
            cancel_row: JobRow | None
            # The write's own answer: the row it produced when it landed,
            # ``None`` when the fence declined it. The answered flag keeps
            # the fence's noop distinct from an infra failure that never
            # answered, so the noop debug line below never mislabels a
            # write that already logged ``terminal-write-failed``.
            cancel_write_answered = False
            # The write is retried inside the cancellation handler on the
            # same bounded budget as every other terminal write: the
            # task's cancellation has already been delivered, so awaiting
            # the retry waits here is ordinary, and the whole window
            # (about a second of waits, five seconds of wall time at most)
            # sits inside the cleanup grace the forcing phase allows
            # before the shutdown's own release write competes, a fenced
            # write, so at most one of the two lands and the other reads
            # a fence outcome. A second cancel (a forced escalation, the
            # shutdown's forcing phase) interrupts a retry wait as a
            # CancelledError: no write is in flight then (each attempt is
            # shielded to completion) and the row is still this worker's,
            # so it is disowned before the cancellation propagates.
            try:
                cancel_ack = cancelled_ack_recovery(backend, job)
                cancel_row = await _terminal_write_with_retry(
                    lambda: backend.mark_cancelled(
                        job.id,
                        worker_id,
                        progress_seq=_cancel_seq,
                        progress_state=_cancel_state_for_write,
                        attempt=job.attempt,
                        claim_epoch=job.claim_epoch,
                    ),
                    log=job_log,
                    job=job,
                    write_name="mark_cancelled",
                    is_fence_miss=cancel_ack.is_fence_miss,
                    recover_committed=cancel_ack.recover_committed,
                )
                cancel_write_answered = True
            except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
                # Why: the terminal write is best-effort on this path, the
                # row stays 'running', disowned so lock-lease expiry
                # reclaims it (identical to the success-path infra
                # failure). The CancelledError must still propagate below:
                # routing the infra error into generic job-failure handling
                # eats a TaskGroup cancellation and hangs __aexit__ forever.
                cancel_row = None
                _log_terminal_write_failed(job_log, job, None, infra_exc)
                _disown_job(_disowned_jobs, job)
            except asyncio.CancelledError:
                _disown_job(_disowned_jobs, job)
                raise
            # Announce only a transition the row actually took: on a
            # fenced-out write (the row moved to another owner mid-cancel)
            # or an infra-failed one (the row is still 'running'), a
            # 'cancelled' state-change log line and a terminal publish
            # would each report a move the row never made.
            if cancel_row is not None:
                log_state_change(ctx.log, from_state="running", to_state="cancelled")
                # Best-effort, bounded, and deliberately after the write:
                # a hook that hangs or raises must not be able to leave the
                # row 'running' behind a lease only the sweep clears. Fires
                # only here, a job cancelled before it ever ran never
                # enters a worker, so no hook can run for it.
                if actor_config.on_cancel is not None:
                    # The hook contract hands over the row the write
                    # itself produced (status 'cancelled', the cancel
                    # origin, the released lock): the write's return IS
                    # that row, captured atomically by the statement, so
                    # an operator retry_job replay landing after the
                    # write cannot substitute its re-pended row the way a
                    # post-write re-read could.
                    await invoke_on_cancel(
                        actor_config.on_cancel,
                        cancel_row,
                        actor_config.on_cancel_timeout,
                        log=job_log,
                    )
                _cancelled_redis = _live_redis_client(deps, redis_client)
                if _cancelled_redis is not None and _effective_settings is not None:
                    await _publish_state_change_event(
                        _cancelled_redis,
                        _effective_settings,
                        job.id,
                        job.actor,
                        None,
                        parent_id=job.parent_id,
                        root_job_id=lineage.root_job_id,
                        status="cancelled",
                        terminal=True,
                        _override_seq=_cancel_seq,
                        _override_pending_state=_cancel_state,
                    )
            elif cancel_write_answered:
                _log.debug(
                    "consume-cancel-noop",
                    job_id=str(job.id),
                    from_state="running",
                    to_state="noop",
                )
            raise

        except _TerminalWriteFailed:
            # Success-path terminal write failed with an infra error.
            # Already logged via _log_terminal_write_failed inside the
            # success path.  The job stays ``running``, disowned here so
            # the heartbeat stops renewing it and lock-lease expiry
            # reclaims it.  Do not re-dispatch into
            # _handle_generic_exception (that would mislabel the infra
            # error as the actor's failure).
            _disown_job(_disowned_jobs, job)
            return "failed"

        except (
            TimeoutError,
            Snooze,
            RetryAfter,
            ReservationUnavailable,
            ResultTooLarge,
            BaseException,
        ) as e:
            # ``BaseException``, not ``Exception``: an actor body that raises a
            # non-Exception BaseException (a custom BaseException subclass from a
            # dependency, ``SystemExit`` from a sync actor calling ``sys.exit`` in
            # its executor thread) is an attempt outcome, not worker death. The
            # two delivery shapes differ, and only together cover the contract:
            # a BaseException raised in this task's frame (an async actor's
            # body, or the SystemExitCarrierError carrier the sync-actor
            # thread boundary raises for a raw thread SystemExit, and the tx
            # task boundary likewise) is delivered into this frame by the
            # awaiting task's normal wakeup and lands here; a raw SystemExit
            # left inside a task's own step would kill the loop before any
            # wake-up runs, which is why both task boundaries convert it.
            # The previous breadth let such an exception escape this function,
            # strand
            # the row ``running`` until lease expiry (which then relabelled it
            # ``WorkerCrashed`` — a false audit trail: the worker never crashed,
            # the actor raised), and kill the consumer loop task, cancelling every
            # in-flight sibling job. Every mature queue runtime converges on
            # capturing this at the per-job boundary: the failure is recorded
            # truthfully (error_class is the exception's own type name) and the
            # worker survives to run the rest of its fleet. ``KeyboardInterrupt``
            # is deliberately not captured: it is interpreter/operator intent,
            # never an actor outcome, and swallowing it would break in-process
            # shutdown flows; it re-raises into the loop-level handler, and the
            # stranded row still has the lease-reclaim path as its recovery.
            if isinstance(e, KeyboardInterrupt):
                raise
            return await _dispatch_exception(
                e,
                backend=backend,
                job=job,
                worker_id=worker_id,
                actor_config=actor_config,
                max_retry_backoff=max_retry_backoff,
                consumer_span=consumer_span,
                log=job_log,
                progress_buffers=_progress_buffers,
                worker_pool=_live_worker_pool(deps, worker_pool),
                settings=_effective_settings,
                redis_client=_live_redis_client(deps, redis_client),
                error_reporter=error_reporter,
                text=attempt_text,
                disowned_jobs=_disowned_jobs,
                ctx=ctx,
                deps=deps,
            )

        finally:
            # Best-effort crash flush: ensures partial progress_state reaches PG
            # even when the actor raises unexpectedly ().
            if _progress_buffers is not None and _buf is not None:
                # Identity-scoped crash flush: the buffer leaves the map
                # only when the key still holds this attempt's buffer, and
                # the flushed buffer is the one this attempt installed. A
                # stale attempt whose key a re-claim overwrote must not
                # evict the live attempt's buffer (the
                # flush loop would stop draining the live attempt's
                # progress) nor crash-flush it as its own; the stale
                # buffer's own flush, when it happens, is fenced per-row by
                # its attempt epoch and no-ops against the row.
                if _progress_buffers.get(job.id) is _buf:
                    del _progress_buffers[job.id]
                _crash_flush_pool = _live_worker_pool(deps, worker_pool)
                if _crash_flush_pool is not None and _effective_settings is not None and _buf.dirty:
                    await shield_with_retrieval(
                        _flush_buffer(
                            _crash_flush_pool,
                            _effective_settings.schema_name,
                            job.id,
                            worker_id,
                            _buf,
                            _progress_buffers,
                            # Shielded like the pre-terminal flush: bound the
                            # checkout so a saturated pool cannot leave this
                            # detached crash flush parked forever.
                            acquire_timeout=_effective_settings.dispatcher_command_timeout,
                        )
                    )

            if active_jobs is not None and _active_entry is not None:
                await active_jobs.deregister(job.id, _active_entry)

    finally:
        _parent_tags_var.reset(_parent_tags_token)
        _parent_job_id_var.reset(_parent_job_id_token)
        _root_job_id_var.reset(_root_job_id_token)
        # Why unconditional, even when the terminal write failed: the actor
        # body has stopped either way, so the resource it was holding really
        # is free, keeping the slot until its lease expires would throttle
        # the bucket for no benefit. It is safe to release here because a
        # reservation release is fenced to the exact lease acquired above
        # (taskq.ratelimit.reservation.SlotLease): if this attempt's lease
        # already expired and the redispatched attempt re-acquired the slot,
        # this release frees nothing rather than stealing the live holder's
        # slot.
        if acquired and rate_limit_registry is not None:
            try:
                # The registry owns bounded, cancellation-safe release. Awaiting it
                # directly keeps this consumer (and therefore pool teardown) behind
                # the release; shielding it here would detach that work on cancel.
                # The pool is claimed for exactly this round trip: a reload that
                # swaps and drains it must wait for this release to finish rather
                # than close the pool mid-statement.
                async with _claim_live_worker_pool(deps, worker_pool) as release_pool:
                    await rate_limit_registry.release_for_actor(acquired, pg_pool=release_pool)
            except Exception as exc:
                _log.warning(
                    "rate_limit_release_failed",
                    job_id=str(job.id),
                    error_class=type(exc).__name__,
                    error_message=str(exc),
                )


def _retrieve_body_task_outcome(task: "asyncio.Task[object]") -> None:
    """Retrieve a detached body task's eventual outcome.

    The one shared retriever for the deadline enforcement's detached tasks
    (the same discipline ``_retrieve_detached_outcome`` applies to the tx
    task and ``shield_with_retrieval`` to a detached terminal write): a
    body whose ``finally`` outlives the deadline keeps unwinding after the
    attempt is already terminal, and without this its eventual exception
    is asyncio "Task exception was never retrieved" noise burying the real
    signal. The outcome itself is deliberately discarded: the attempt is
    terminal, the row is fenced by attempt epoch, and a late failure is
    the expected shape of a hostile unwind.
    """
    with contextlib.suppress(asyncio.CancelledError):
        task.exception()


class _DeadlineEnforcementCtx(Protocol):
    """The deadline enforcement's ctx face (the machinery's designated
    write on the ctx it runs) — the one contract both carriers satisfy
    structurally:

    * the vanilla :class:`taskq.context.JobContext` (the consumer's own
      face: the handle the cancel arm / the timeout handler's exit-proof
      hold read);
    * the workflow :class:`taskq.workflows.api._ctx.StepContext` (the wf
      runner's body seam runs the same enforcement — the handle records
      the detached unwind).

    Structural on purpose: the enforcement is one machinery, never a
    second one per carrier (the wf runner imports THIS function — the
    three holes, the unwind budget, the hostile-finally shape
    inherited)."""

    #: The body's real finish time on the loop's monotonic clock, reset
    #: per attempt before arming. The enforcement's body frame and, on
    #: the vanilla carrier, the sync dispatch's thread body are the
    #: writers. Read-only on this face; the methods below are the
    #: writers.
    @property
    def _actor_body_finished_at(self) -> float | None: ...

    #: The body's own outcome, ``(value, exc)``. The sync dispatch's
    #: thread body writes it on the vanilla face, the enforcement's body
    #: frame writes it on both faces, each before its finish stamp;
    #: earliest-wins. The rescue reads it when the deadline's cancel
    #: landed on a body task that had already finished, where the task's
    #: own ``result()`` is a CancelledError.
    @property
    def _actor_body_outcome(self) -> tuple[object, BaseException | None] | None: ...

    def _record_actor_body_finished_at(self, when: float) -> None: ...

    def _record_actor_body_outcome(self, value: object, exc: BaseException | None) -> None: ...

    def _reset_actor_body_attempt_record(self) -> None: ...

    def _set_actor_body_task(self, task: asyncio.Task[object]) -> None: ...


class _TxDeadlineEnforcementCtx(_DeadlineEnforcementCtx, Protocol):
    """The TRANSACTIONAL carrier's fuller face: adds the
    rollback-collision window stamp the tx capture boundary reads (the
    window's opener and the ``_take`` reader live on the vanilla
    :class:`taskq.context.JobContext`). The wf ctx does not carry it —
    the wf body runs in no transaction: there is no ``__aexit__``
    ROLLBACK the marker could collide with, no capture boundary, no
    reader on that face, and the wf face passes no unwind budget, so the
    enforcement never reaches for the stamp there."""

    def _set_tx_rollback_collision_window(self) -> None: ...


async def _enforce_start_to_close(
    run_actor: Callable[[Any, Any], Awaitable[object]],
    job: JobRow | None,
    ctx: _DeadlineEnforcementCtx,
    timeout: float | None,
    unwind_wait: float | None = None,
) -> object:
    """Run the actor body under its ``start_to_close`` deadline.

    Replaces a bare ``asyncio.wait_for(run_actor(...), timeout)``, which
    had three body-side holes this mechanism closes:

    1. the #791 CONFLATION. ``wait_for`` propagates a body-raised
       ``TimeoutError`` and its own deadline expiry through the same
       exception type, so the consumer routed every body ``TimeoutError``
       (a nested ``wait_for``, a socket read, a futures timeout) into the
       timeout handler: a false ``job_timeout`` log, a false
       ``taskq.jobs.timeouts{kind="start_to_close"}`` increment, the
       deadline's routing for an error that never touched the deadline.
       Here the expiry alone raises ``_StartToCloseExceededError`` (a
       private ``TimeoutError`` subclass the dispatcher routes to the
       timeout handler); the body's own ``TimeoutError`` propagates
       unchanged and takes the ordinary generic-failure path.

    2. the ABSORBABLE DEADLINE. Since 3.12 ``wait_for`` documents: "If the
       task suppresses the cancellation and returns a value instead, that
       value is returned." A body that caught the deadline's cancellation
       and returned was marked SUCCEEDED, past its own time limit. Here
       the deadline is a first-completed race: a body that returns after
       the deadline fired has its result discarded and the marker raised.

    3. the DEFERRABLE DEADLINE. ``wait_for`` waits out the body's unwind
       unboundedly: a ``finally`` that awaits (worse, ``await
       asyncio.shield(cleanup())``) deferred the hard limit for as long as
       it liked while the slot sat occupied. Here the body runs in its own
       task and the attempt ends at the deadline, however the body is
       still unwinding: the task is detached tracked (the shutdown
       watchdog accounts for it) and stashed on the ctx (the exit-proof
       hold parks on it, bounded, before the re-pend).

    *unwind_wait* scopes the unwind guarantee to the path that needs it.
    On the AUTONOMOUS path (the default, ``None``) the unwind is never
    sabotaged: no re-cancel is delivered into a task that is honouring
    the first one's cleanup, a legitimate ``finally`` gets to finish, and
    a body that absorbed the cancel and kept WORKING is exactly the
    tracked zombie the watchdog's hard rung exists for -- and no
    sabotage is possible, the autonomous body's connections are its own,
    never shared with the machinery. On the TRANSACTIONAL path
    (``unwind_wait`` set, the exit-wait budget) that unconditional claim
    was once falsified, and the budget is what restores it: the
    transactional body runs inside ``transaction_conn.transaction()``,
    and a ``finally`` awaiting on the SHARED transaction connection was
    still in flight when the marker reached the ``__aexit__``'s ROLLBACK
    -- the two collided on asyncpg's one-operation-at-a-time guard, the
    failing ROLLBACK replaced the marker, and the row recorded the
    collision's ``InterfaceError`` instead of the truthful
    ``TimeoutError`` (the ``job_timeout`` log and the timeouts metric
    lost with it). The tx-path caller therefore passes the budget and
    this enforcement bound-waits the unwind before the marker
    propagates into the ``__aexit__``: the rollback runs on a quiesced
    connection, and a legitimate ``finally`` on the shared connection
    gets to finish. A hostile unwind outliving the budget proceeds
    detached -- the deadline's win survives, bounded by the budget -- and
    the budget's expiry is exactly the rollback-collision window: the
    marker propagates into the ``__aexit__`` while the connection may
    still be busy, so this enforcement stamps the window on the ctx and
    the transactional consumer's capture boundary translates an
    ``InterfaceError`` arriving under the stamp (only the enforcement's
    own rollback's collision can arrive under it) back to the truthful
    timeout disposition. A body-caused ``InterfaceError`` never crosses
    that boundary under the stamp -- the body's exceptions are confined
    to its detached task once the deadline has fired -- and one arriving
    before the deadline (surfacing through ``body_task.result()``) keeps
    its own class.

    The body-task boundary also converts ``SystemExit`` to the
    ``SystemExitCarrierError`` carrier, the third task boundary
    after the sync executor thread and the tx task (CPython's
    ``Task.__step`` re-raises that pair bare and would kill the loop).

    External cancellation (shutdown interrupt, operator phase 2) is
    forwarded to the body task and re-raised: the consumer's cancel arm
    runs while the body unwinds detached, and the interrupt hold reads the
    ctx handle — the tracked-handles park proves the unwind, never the
    assumption that a propagated cancellation unwound the body's frames.

    The enforcement is one machinery for both carriers —
    the vanilla consumer's call sites (the *job* is the claimed
    :class:`JobRow`) and the workflow runner's body seam (``api/_runner``
    imports THIS function; the *job* is opaque — the runner's closure
    reads its own claim's row, and ``None`` is what arrives here). The
    ctx face is the structural :class:`_DeadlineEnforcementCtx` protocol
    (the body-task handle, both carriers); the tx-only window stamp is
    the :class:`_TxDeadlineEnforcementCtx` extension, reached only on
    the unwind-wait path the tx caller's budget arms.
    """
    if timeout is None:
        return await run_actor(job, ctx)

    loop = asyncio.get_running_loop()

    async def _body() -> object:
        try:
            value = await run_actor(job, ctx)
        except SystemExit as exc:
            # This coroutine is a task body now: Task.__step re-raises
            # exactly (KeyboardInterrupt, SystemExit) bare after
            # set_exception, killing the loop before the wait below can
            # run (the same conversion _run_actor_in_tx_tracked and
            # _run_sync_actor_tracked._thread_body apply at their task
            # boundaries). _dispatch_exception unwraps the carrier, so the
            # row records the actor's own SystemExit.
            carrier = SystemExitCarrierError(exc, source="actor")
            ctx._record_actor_body_outcome(None, carrier)
            raise carrier from exc
        except BaseException as exc:
            # The frame's own outcome, recorded raw, so the rescue's
            # cancelled arm re-raises what the body raised instead of
            # guessing from the task's cancelled state.
            ctx._record_actor_body_outcome(None, exc)
            raise
        else:
            ctx._record_actor_body_outcome(value, None)
            return value
        finally:
            # The frame's finish stamp, taken as the coroutine ends and
            # after its outcome record. The thread's earlier record wins;
            # see the setter.
            ctx._record_actor_body_finished_at(loop.time())

    # Clear any prior attempt's record before arming this one.
    ctx._reset_actor_body_attempt_record()
    body_task: asyncio.Task[object] = asyncio.ensure_future(_body())
    ctx._set_actor_body_task(body_task)  # pyright: ignore[reportPrivateUsage]  # Why: the deadline enforcement is the designated writer of the body-task handle (see the setter's contract).

    expired = False
    deadline_latch: asyncio.Future[None] = loop.create_future()

    def _fire() -> None:
        nonlocal expired
        expired = True
        body_task.cancel()
        deadline_latch.set_result(None)

    # The timer's due time on the loop's monotonic clock, read off the
    # handle itself: a second clock read here would sit microseconds
    # early and push the inclusive boundary off by the read gap.
    deadline_handle = loop.call_later(timeout, _fire)
    deadline_when = deadline_handle.when()
    try:
        await asyncio.wait(
            {body_task, deadline_latch},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if expired and unwind_wait is not None and not body_task.done():
            # the transactional path's bound unwind wait. The deadline won the
            # race and the unwind is still running. On the transactional path
            # that unwind may await on the shared transaction connection, and
            # the marker raised below reaches the transaction __aexit__'s
            # ROLLBACK: letting them race once collided on asyncpg's
            # one-operation- at-a-time guard, the failing ROLLBACK replaced the
            # marker in __aexit__, and the row recorded InterfaceError instead
            # of the truthful TimeoutError (the job_timeout log and the
            # timeouts metric lost with it). Wait the unwind out, up to the
            # exit-wait budget: a legitimate finally finishes and the rollback
            # runs on a quiesced connection. At budget expiry the marker
            # proceeds anyway -- the deadline's win survives, bounded by the
            # budget -- and the still-hostile unwind is detached tracked by the
            # finally below.
            await asyncio.wait({body_task}, timeout=unwind_wait)
    except asyncio.CancelledError:
        # An external cancellation of this task (a shutdown interrupt, an
        # operator phase 2): re-raise and let the finally below forward
        # the cancellation to the body task, detach it tracked, and leave
        # the unwind proof to the ctx handle the interrupt hold reads.
        raise
    finally:
        deadline_handle.cancel()
        deadline_latch.cancel()
        if body_task.done():
            with contextlib.suppress(asyncio.CancelledError):
                # Retrieve a raced-out body outcome (an exception landing
                # in the same loop iteration the deadline fired) so
                # asyncio never reports it unretrieved.
                body_task.exception()
        else:
            if not expired:
                # An external cancellation of this task (a shutdown
                # interrupt, an operator phase 2): the consumer's cancel
                # arm owns the row now and the body must get the cancel
                # it owes. The unwind is detached (below), so the arm
                # runs while the body unwinds and the exit-proof hold
                # reads the ctx handle rather than relying on inline
                # propagation.
                body_task.cancel()
            # Detach tracked, retrieval pinned: the exit-proof hold /
            # shutdown watchdog own the unwind from here. The attempt's
            # terminal path does not wait on it, and an unwinder is never
            # re-cancelled: a finally honouring the deadline's first
            # cancellation gets to finish; a body that swallowed it and
            # kept working is the tracked zombie the watchdog's hard rung
            # owns.
            body_task.add_done_callback(_retrieve_body_task_outcome)
            register_tracked_actor_handle(body_task)
            _track_detached_body(body_task)

    if expired:
        # The body task's done-callback is queued, so the wait's wakeup
        # trails the body's completion by two loop hops; a stall in
        # between lets the due _fire latch expired over a finished body.
        # Judge the body by its own finish stamp, not by when the
        # continuation resumed: a finish at or before deadline_when made
        # its deadline, and the attempt is the body's own (result()
        # returns its value or re-raises its exception). A finish after
        # the deadline stamps past deadline_when and stays a timeout
        # below.
        body_finished_at = ctx._actor_body_finished_at
        if body_task.done() and body_finished_at is not None and body_finished_at <= deadline_when:
            if body_task.cancelled():
                # The deadline's cancel outran the coroutine's own
                # completion: a sync thread finished inside the deadline,
                # or an async body raised its own CancelledError there.
                # The body's own outcome is the recorded one; return its
                # value or re-raise its exception. The record is normally
                # present (the writers record before their stamps, and
                # the stamp is this arm's precondition), but a recording
                # failure or a signal can leave it absent: then the
                # defensive arm is the truthful timeout, never a
                # cancelled read.
                record = ctx._actor_body_outcome
                if record is None:
                    raise _StartToCloseExceededError from None
                value, exc = record
                if exc is not None:
                    raise exc
                return value
            return body_task.result()
        # The deadline won the race. The body may have finished in the
        # same loop iteration (its outcome is raced out and discarded),
        # may have finished inside the tx path's bound unwind wait (the
        # connection the marker is about to reach is quiesced), or may
        # still be unwinding (detached above): either way the attempt is
        # a timeout.
        if unwind_wait is not None:
            # the tx path's ROLLBACK-COLLISION window, open. The marker raised
            # below is now the exception in flight through the transaction
            # __aexit__, and the __aexit__'s own ROLLBACK is the only statement
            # the tx path issues on the shared connection from here. If the
            # unwind still holds that connection (a shielded conn op past
            # deadline + budget), the ROLLBACK collides on asyncpg's
            # one-operation-at-a-time guard and the collision's InterfaceError
            # replaces the marker -- and the body's own exceptions are confined
            # to its detached task, unable to cross the capture boundary once
            # the deadline has fired. So stamp the window: the transactional
            # consumer's capture boundary re-labels an InterfaceError arriving
            # under this stamp to the truthful TimeoutError (the row, the
            # job_timeout log and the metric all stay the deadline's), and
            # never touches one arriving without it (a body-caused
            # InterfaceError keeps its own class). Read the stamp's contract on
            # the tx ctx protocol. The unwind_wait budget is the tx path's own
            # argument — the only caller that passes it is the one whose ctx
            # implements the tx face.
            cast("_TxDeadlineEnforcementCtx", ctx)._set_tx_rollback_collision_window()
        raise _StartToCloseExceededError from None
    # The body finished before the deadline: its return value, or its own
    # exception (including its own TimeoutError, which now routes as the
    # ordinary failure it is), surfaced by the result() read.
    return body_task.result()


async def _consume_transactional(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    ctx: JobContext[BaseModel],
    enqueuer: SubJobEnqueuer,
    transaction_conn: ConnLike,
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
    actor_config: ActorConfigLike,
    timeout: float | None,
    max_retry_backoff: timedelta,
    active_jobs: ActiveJobRegistry | None,
    consumer_span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    *,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None" = None,
    redis_client: "redis_async.Redis | None" = None,
    settings: WorkerSettings | None = None,
    worker_pool: asyncpg.Pool | None = None,
    error_reporter: ErrorReporter | None = None,
    fallback_result_ttl: timedelta | None = None,
    disowned_jobs: set[UUID] | None = None,
    deps: WorkerDeps | None = None,
) -> AttemptOutcome:
    """Transactional success/failure path when a transaction conn is available.

    Opens a transaction on the job's transaction connection (one
    connection per job on the per-slot path, so concurrent slots never
    nest), runs the actor inside it, commits on success (shielded), and
    routes exceptions to the appropriate handler with
    ``discard_buffer()`` called before each terminal write.

    Returns the job outcome, ``"succeeded"`` on successful commit,
    ``"failed"`` or ``"scheduled"`` when an exception was handled
    internally.

    ``fallback_result_ttl`` is forwarded to ``mark_succeeded_with_conn``
    on the success path, see ``consume_one_job``.
    """
    completion: object = None
    _tx_result: object = None
    # The row the in-transaction success write produced, stashed by the
    # write itself (captured before the commit, atomic with the
    # statement) so the post-commit hook receives this attempt's terminal
    # row even if an operator retry_job replay re-pends the committed row
    # before the hook runs. ``completion is _OK`` implies this is set.
    _tx_row: JobRow | None = None
    actor_finished = False

    async def _run_actor_in_tx() -> object:
        nonlocal completion
        nonlocal _tx_result
        nonlocal _tx_row
        nonlocal actor_finished
        _preserved_exc: Snooze | RetryAfter | None = None
        _re_enqueue_list: list[_EnqueueOperation] = []

        async with transaction_conn.transaction():
            await transaction_conn.execute("SAVEPOINT _tq_actor")
            result: object = None
            try:
                # Why no shield here: the deadline enforcement below runs
                # the actor in its own task and the deadline wins over
                # whatever the body does after expiry (a cancellation-
                # absorbing return, a hostile finally): see
                # _enforce_start_to_close for the three holes a bare
                # wait_for left (the #791 TimeoutError conflation, the
                # absorbable deadline, the deferrable unwind). The
                # start_to_close cancellation reaches the actor exactly as
                # on the autonomous path, plus the tx path's bound unwind
                # wait: this actor runs inside
                # `transaction_conn.transaction()`, whose __aexit__ answers
                # the marker with a ROLLBACK on the shared connection, so
                # the unwind is waited out (up to _TX_UNWIND_WAIT_BUDGET)
                # before the marker propagates -- the rollback runs on a
                # quiesced connection instead of colliding with the
                # unwind's own statement on the asyncpg one-operation-at-
                # a-time guard and replacing the marker (the row once
                # recorded InterfaceError instead of the truthful
                # TimeoutError). past the budget the marker propagates
                # anyway and the collision can still happen; the capture
                # boundary at the shield below translates our own
                # rollback's collision (only it can arrive under the
                # rollback-collision window the enforcement stamps) back
                # to the truthful TimeoutError. Transaction integrity is the
                # outer shield's job (`shield(
                # _run_actor_in_tx())` below): that one decouples EXTERNAL
                # cancellation from an in-flight commit.  A cancel landing
                # mid-statement on transaction_conn is safe, asyncpg sends a
                # CancelRequest, leaves the connection usable and puts the
                # transaction in a failed state, which the enclosing
                # `async with transaction_conn.transaction()` then rolls back; the
                # timeout's own terminal write goes through the worker pool,
                # not this connection.
                result = await _enforce_start_to_close(
                    run_actor, job, ctx, timeout, unwind_wait=_TX_UNWIND_WAIT_BUDGET
                )
                # Why a second flag beside `completion`: the outer shield's
                # CancelledError handler must distinguish "the actor
                # attempt is still running" (the external cancel has to be
                # delivered to it) from "the actor returned and the commit
                # machinery is in flight" (the shield's documented job: an
                # in-flight commit survives the external cancel). No await
                # sits between the actor's return and this assignment, so
                # the two windows cannot blur.
                actor_finished = True
                # Why no cancel-phase check here: a cancel request observed
                # while the actor ran does not decide the terminal state ,
                # the actor's own outcome does. The actor returned a value,
                # so the attempt succeeded; an actor that abandons its unit
                # of work signals it by raising CancelledError (handled by
                # the outer handler), never by returning. Cancelling a
                # returned actor here would discard a computed result from
                # a terminal job nothing re-runs (and roll back the writes
                # it completed). That is the resolution the
                # cooperative-cancel contract dictates: a job that returns
                # after a stop or cancel request completes keeps its
                # result.
                _tx_flush_pool = _live_worker_pool(deps, worker_pool)
                if (
                    progress_buffers is not None
                    and _tx_flush_pool is not None
                    and settings is not None
                ):
                    await _flush_buffer_immediate(
                        _tx_flush_pool,
                        settings.schema_name,
                        job.id,
                        worker_id,
                        progress_buffers,
                        acquire_timeout=settings.dispatcher_command_timeout,
                    )
                _pbuf = progress_buffers.get(job.id) if progress_buffers is not None else None
                _pseq, _pstate = _seq_and_state_after_flush_attempt(_pbuf)
                result_bytes = _encode_result(
                    result,
                    settings.result_max_bytes if settings is not None else MAX_RESULT_BYTES,
                )
                try:
                    succeeded_row = await backend.mark_succeeded_with_conn(
                        transaction_conn,
                        job.id,
                        worker_id,
                        result_bytes=result_bytes,
                        progress_seq=_pseq,
                        progress_state=_pstate,
                        fallback_result_ttl=fallback_result_ttl,
                        attempt=job.attempt,
                        claim_epoch=job.claim_epoch,
                    )
                except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
                    _log_terminal_write_failed(log, job, None, infra_exc)
                    raise _TerminalWriteFailed(infra_exc) from infra_exc
                if succeeded_row is None:
                    # Fenced out: the row moved underneath this attempt
                    # (reclaimed and re-claimed at a newer attempt epoch).
                    # The actor's writes must not join this transaction's
                    # commit, they are a stale attempt's side effects, and
                    # the live attempt will produce its own. Raising rolls
                    # the transaction back; the buffered sub-enqueues go
                    # with it (their claims belong to this attempt's unit
                    # of work, and the flush below never runs).
                    log.warning(
                        "terminal-write-fenced-out",
                        kind="terminal_write_fenced_out",
                        job_id=str(job.id),
                        worker_id=str(worker_id),
                        attempt=job.attempt,
                        write="mark_succeeded_with_conn",
                    )
                    enqueuer.discard_buffer()
                    raise _AttemptFencedOut()
                # The row as the write itself produced it, inside this
                # transaction: nothing else touches the row before the
                # commit, so this is exactly the committed terminal row,
                # captured where no post-commit reader can race an
                # operator replay for it.
                _tx_row = succeeded_row
                if _pbuf is not None:
                    _pbuf.dirty = False
                await transaction_conn.execute("RELEASE SAVEPOINT _tq_actor")
            except (Snooze, RetryAfter) as exc:
                _preserved_exc = exc
                try:
                    await transaction_conn.execute("ROLLBACK TO SAVEPOINT _tq_actor")
                except Exception as exc:
                    log.warning(
                        "savepoint_rollback_failed",
                        kind="savepoint_rollback_failed",
                        job_id=str(job.id),
                        error_class=type(exc).__name__,
                        error_message=str(exc),
                    )
                _re_enqueue_list = enqueuer.drain_for_re_enqueue()

        if _preserved_exc is not None:
            _re_enqueue_failures: list[str] = []
            for args, exc in await replay_pending_operations(backend, _re_enqueue_list):
                log.warning(
                    "sub_enqueue_re_enqueue_error",
                    kind="sub_enqueue_re_enqueue_error",
                    job_id=str(args.id),
                    error_class=type(exc).__name__,
                    error_message=str(exc),
                )
                _re_enqueue_failures.append(f"{args.id}: {exc}")
            if _re_enqueue_failures:
                raise RuntimeError(
                    f"re_enqueue_failed: {', '.join(_re_enqueue_failures)}"
                ) from _preserved_exc
            raise _preserved_exc
        try:
            await enqueuer.flush_buffer()
        except SubEnqueueError as sub_err:
            # The parent has already been reported as succeeded, so every
            # failed child enqueue is a job the caller believes exists but
            # does not, count them before the log line, so the catch can
            # never lose the signal.
            record_sub_enqueue_failure(job.actor, len(sub_err.failed_items))
            log.error(
                "sub_enqueue_flush_failed",
                kind="sub_enqueue_flush_failed",
                job_id=str(job.id),
                failed_count=len(sub_err.failed_items),
                failed_job_ids=[str(args.id) for args, _ in sub_err.failed_items],
                failed_details=[
                    {
                        "job_id": str(args.id),
                        "error_class": type(exc).__name__,
                        "error_message": str(exc),
                    }
                    for args, exc in sub_err.failed_items
                ],
            )
        completion = _OK
        _tx_result = result
        return _OK

    def _retrieve_detached_outcome(task: asyncio.Task[object]) -> None:
        # Why: on external cancellation the shield leaves the transaction
        # task running detached (an in-flight commit must survive the
        # cancel). Nobody awaits it afterwards, so its eventual outcome
        # must be retrieved here or asyncio reports "Task exception was
        # never retrieved", noise that buries the real signal. The
        # outcome itself is deliberately discarded: the dispatch path's
        # connection release terminates a still-open transaction (see
        # _release_slot_conn), so a detached task's late failure is
        # expected, and its late success is superseded by the
        # cancellation handling below. task.exception() raises
        # CancelledError when the task ended cancelled, the only thing
        # suppressed here.
        with contextlib.suppress(asyncio.CancelledError):
            task.exception()

    # Why an explicit task instead of shielding the coroutine directly:
    # the handle is needed on the cancellation path to retrieve the
    # detached outcome (see _retrieve_detached_outcome).
    #
    # Why the SystemExit conversion wraps the task body: this coroutine is
    # the tx task's step, and cpython's Task.__step re-raises exactly
    # (KeyboardInterrupt, SystemExit) bare after set_exception, killing the
    # loop before the shielded await below can run (the same mechanism
    # _run_sync_actor_tracked's thread boundary converts for a sync actor).
    # An async actor's sys.exit() is a job-level failure, not worker death:
    # the carrier crosses as an ordinary Exception and _dispatch_exception
    # unwraps it, so the row records the actor's own SystemExit.
    # KeyboardInterrupt stays raw (operator intent, never an actor
    # outcome); the fenced/terminal-write sentinels and CancelledError are
    # not SystemExit and pass untouched.
    async def _run_actor_in_tx_tracked() -> object:
        try:
            return await _run_actor_in_tx()
        except SystemExit as exc:
            raise SystemExitCarrierError(exc, source="actor") from exc

    tx_task: asyncio.Task[object] = asyncio.create_task(_run_actor_in_tx_tracked())
    try:
        try:
            await asyncio.shield(tx_task)
        except asyncpg.exceptions.InterfaceError as exc:
            # the capture boundary of the ROLLBACK-COLLISION window. Under the
            # stamp (see the window's opener in _enforce_start_to_close) the
            # deadline's marker was the exception in flight through the
            # transaction __aexit__, whose ROLLBACK is the only statement the
            # tx path issues on the shared connection from there: an
            # InterfaceError arriving now can only be that ROLLBACK colliding
            # with a body-owned statement still in flight (the hostile unwind
            # holding the connection past the exit-wait budget), never the
            # body's own -- the body's exceptions are confined to its detached
            # task once the deadline has fired. So re-label the collision to
            # the truthful timeout disposition: the marker routes to the
            # timeout handler and the row, the job_timeout log and the timeouts
            # metric all record the deadline, not the collision. Without the
            # stamp (no deadline, or the body's own InterfaceError surfacing
            # through body_task.result() before the deadline fired) the
            # InterfaceError propagates unchanged: the re-label must never
            # launder a genuine body-caused one. The stamp is taken (and
            # closed) exactly once, so one window justifies one re-label.
            if ctx._take_tx_rollback_collision_window():
                raise _StartToCloseExceededError(
                    "the start_to_close deadline fired; the transaction rollback"
                    " collided with the body's still-hostile unwind on the shared"
                    " connection and the collision was re-labeled to the deadline"
                ) from exc
            raise
        if actor_config.on_success is not None:
            # The hook contract hands over the terminal row the commit
            # just produced: the row the in-transaction write itself
            # returned (stashed when it landed), not the dispatch-time
            # running snapshot and not a post-commit re-read, which an
            # operator retry_job replay can race for the row.
            assert (
                _tx_row is not None
            )  # Why: the shielded task returned normally, and only the landed success write (which sets the stash) completes it that way.
            await invoke_on_success(
                actor_config.on_success,
                _tx_row,
                _tx_result,
                actor_config.on_success_timeout,
                log=log,
            )
        _tx_redis = _live_redis_client(deps, redis_client)
        if _tx_redis is not None and settings is not None:
            _tx_pbuf = progress_buffers.get(job.id) if progress_buffers is not None else None
            _tx_pseq, _tx_pstate = _seq_and_state_after_flush_attempt(_tx_pbuf)
            await _publish_state_change_event(
                _tx_redis,
                settings,
                job.id,
                job.actor,
                progress_buffers,
                parent_id=ctx.parent_id,
                root_job_id=ctx.root_job_id,
                status="succeeded",
                terminal=True,
                _override_seq=_tx_pseq,
                _override_pending_state=_tx_pstate,
            )
        return "succeeded"
    except asyncio.CancelledError:
        # Why: asyncio.shield decouples outer cancellation from the
        # inner task. If the inner task already completed successfully
        # (commit happened), do not route to mark_cancelled, the row is
        # already terminal, and a cancel write against it must not land.
        if completion is not _OK:
            if not actor_finished:
                # The actor attempt is still running and nothing else
                # ever delivers this cancellation to it, with no
                # start_to_close bound (timeout None) it would run to
                # completion detached, committing side effects after the
                # row already says cancelled. Cancelling tx_task here
                # mirrors the autonomous path, where the same external
                # cancel propagates through wait_for into the actor and
                # the enclosing transaction rolls back.
                tx_task.cancel()
            # The unwind is asynchronous: savepoint rollback, the
            # enclosing transaction's rollback, and, when the actor is
            # a sync def, an executor thread the cancel cannot reach at
            # all. The re-raise below lands in the consumer's
            # cancellation handler while tx_task is still unwinding, so
            # the handle is stashed on the ctx: that handler parks on
            # it, bounded, before releasing the row, and holds the
            # release back when the unwind (or the thread inside it)
            # never finishes.
            ctx._set_tx_unwind_task(tx_task)  # pyright: ignore[reportPrivateUsage]  # Why: the transactional consumer is the designated writer of the unwind handle (see the setter's contract); the consumer's shutdown arm is its designated reader.
            register_tracked_actor_handle(tx_task)  # pyright: ignore[reportPrivateUsage]  # Why: the process-wide twin of the ctx stash: a tx task still unwinding past the TaskGroup keeps the shutdown watchdog armed (see await_tracked_actor_reap), the same as a live sync-actor thread.
            # Past the actor (commit machinery in flight) the detached
            # task is deliberately left to finish: its eventual outcome
            # must be retrieved here or asyncio reports "Task exception
            # was never retrieved". The outcome itself is discarded, the
            # dispatch path's connection release terminates a still-open
            # transaction (see _release_slot_conn), and a detached
            # task's late success is superseded by the cancellation
            # handling below. task.exception() raises CancelledError when
            # the task ended cancelled, the only outcome suppressed.
            tx_task.add_done_callback(_retrieve_detached_outcome)
        raise

    except _AttemptFencedOut:
        # The success write's fence matched no row (the attempt was
        # reclaimed; a later attempt owns the row). The raise already
        # rolled the actor's transaction back, nothing here terminated
        # the job, so the outcome is the one batch policy and dispatch
        # metrics treat as "not this dispatch's to move".
        return "noop"

    except (
        TimeoutError,
        Snooze,
        RetryAfter,
        ReservationUnavailable,
        ResultTooLarge,
        BaseException,
    ) as e:
        # ``BaseException``, not ``Exception``: the same per-attempt
        # capture contract consume_one_job's final arm applies (see its
        # comment). Without it a non-Exception BaseException from the
        # actor body would skip the pre_handler below, leaking this
        # attempt's buffered sub-enqueues past the transaction rollback,
        # and skip the truthful error stamping entirely. KeyboardInterrupt
        # keeps its interpreter/operator semantics, as there.
        # ``SystemExit`` from an async actor arrives as the
        # SystemExitCarrierError carrier (the tx task's own step would
        # otherwise re-raise it bare and kill the loop, see
        # _run_actor_in_tx_tracked above); _dispatch_exception unwraps it,
        # so the row records the actor's own SystemExit.
        if isinstance(e, KeyboardInterrupt):
            raise
        return await _dispatch_exception(
            e,
            backend=backend,
            job=job,
            worker_id=worker_id,
            actor_config=actor_config,
            max_retry_backoff=max_retry_backoff,
            consumer_span=consumer_span,
            log=log,
            progress_buffers=progress_buffers,
            worker_pool=_live_worker_pool(deps, worker_pool),
            settings=settings,
            redis_client=_live_redis_client(deps, redis_client),
            pre_handler=enqueuer.discard_buffer,
            error_reporter=error_reporter,
            disowned_jobs=disowned_jobs,
            ctx=ctx,
            deps=deps,
        )


async def _consume_autonomous(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    ctx: JobContext[BaseModel],
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
    timeout: float | None,
    active_jobs: ActiveJobRegistry | None,
    log: structlog.stdlib.BoundLogger,
    actor_config: ActorConfigLike,
    *,
    deps: WorkerDeps | None = None,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None" = None,
    redis_client: "redis_async.Redis | None" = None,
    settings: WorkerSettings | None = None,
    worker_pool: asyncpg.Pool | None = None,
    fallback_result_ttl: timedelta | None = None,
    prepare_execution: Callable[[], contextlib.AbstractAsyncContextManager[object]] | None = None,
) -> AttemptOutcome:
    """Autonomous success path, no LOOP-scope connection.

    Returns ``"succeeded"`` when the terminal write landed and
    ``"noop"`` when its fence matched no row (the attempt was reclaimed
    and a later attempt owns the row, nothing here terminated it).

    ``fallback_result_ttl`` is forwarded to ``mark_succeeded``, see
    ``consume_one_job``. The pool and the Redis client are resolved live at
    each use after the actor returns, never captured before it starts: a
    credential reload swaps and closes both while the body runs.
    """
    _auto_settings = (
        settings if settings is not None else (deps.settings if deps is not None else None)
    )

    if prepare_execution is not None:
        async with prepare_execution():
            result = await _enforce_start_to_close(run_actor, job, ctx, timeout)
    else:
        result = await _enforce_start_to_close(run_actor, job, ctx, timeout)

    # Why no cancel-phase check between the actor's return and the success
    # write: the actor returned a value, so the attempt's outcome is
    # success, a cancel request observed while it ran is not a verdict
    # over the work it completed (cancellation is cooperative: the actor
    # that abandons its unit of work raises CancelledError and lands in
    # the outer handler; the actor that degrades gracefully and returns
    # has finished). Discarding a returned result here wrote 'cancelled'
    # over completed work on a terminal row nothing re-runs, and reported
    # a different outcome than the caller was handed.

    _pbuf = await _pre_terminal_flush(
        job, worker_id, progress_buffers, _live_worker_pool(deps, worker_pool), _auto_settings
    )
    _pseq, _pstate = _seq_and_state_after_flush_attempt(_pbuf)

    max_result_bytes = (
        _auto_settings.result_max_bytes if _auto_settings is not None else MAX_RESULT_BYTES
    )
    if isinstance(result, _PreEncodedResult):
        result_bytes = result.result_bytes
        if result_bytes is not None and len(result_bytes) > max_result_bytes:
            raise ResultTooLarge(
                f"result size {len(result_bytes)} bytes exceeds {max_result_bytes} byte cap"
            )
        hook_result: object = result.typed_result
    else:
        result_bytes = _encode_result(result, max_result_bytes)
        hook_result = result
    try:
        succeeded_ack = succeeded_ack_recovery(backend, job)
        succeeded_row = await _terminal_write_with_retry(
            lambda: backend.mark_succeeded(
                job.id,
                worker_id,
                result_bytes=result_bytes,
                progress_seq=_pseq,
                progress_state=_pstate,
                fallback_result_ttl=fallback_result_ttl,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            ),
            log=log,
            job=job,
            write_name="mark_succeeded",
            is_fence_miss=succeeded_ack.is_fence_miss,
            recover_committed=succeeded_ack.recover_committed,
        )
    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
        _log_terminal_write_failed(log, job, None, infra_exc)
        raise _TerminalWriteFailed(infra_exc) from infra_exc
    if succeeded_row is None:
        # Fenced out: the row moved underneath this attempt (a lease
        # reclaim re-pended it; a later attempt owns it now). The actor's
        # result is not the job's outcome, no success hook (a hook with
        # external side effects would fire once here and once for the
        # attempt that wins the row), no terminal publish, and the
        # outcome reported is "noop" so batch policy and dispatch metrics
        # never move for a write that matched nothing.
        log.warning(
            "terminal-write-fenced-out",
            kind="terminal_write_fenced_out",
            job_id=str(job.id),
            worker_id=str(worker_id),
            attempt=job.attempt,
            write="mark_succeeded",
        )
        return "noop"
    if _pbuf is not None:
        _pbuf.dirty = False
    if actor_config.on_success is not None:
        # The hook contract hands over the terminal row the write itself
        # produced, not the dispatch-time running snapshot and not a
        # post-write re-read: the write's return IS the row it wrote
        # (captured atomically by the statement, the same doctrine
        # mark_failed_or_retry carries), so an operator retry_job replay
        # landing after the write cannot substitute its re-pended row for
        # this attempt's terminal row the way a separate read could.
        await invoke_on_success(
            actor_config.on_success,
            succeeded_row,
            hook_result,
            actor_config.on_success_timeout,
            log=log,
        )
    _auto_redis = _live_redis_client(deps, redis_client)
    if _auto_redis is not None and _auto_settings is not None:
        await _publish_state_change_event(
            _auto_redis,
            _auto_settings,
            job.id,
            job.actor,
            progress_buffers,
            parent_id=ctx.parent_id,
            root_job_id=ctx.root_job_id,
            status="succeeded",
            terminal=True,
            _override_seq=_pseq,
            _override_pending_state=_pstate,
        )
    return "succeeded"
