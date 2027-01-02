"""Worker-runtime wiring helpers and process entry point.

This module forms the production seam between WorkerDeps assembly
(open_worker_deps, deps.py) and the heartbeat task spawn. It also hosts
the worker process entry point ``worker_main`` and the ``_main`` bootstrap
coroutine that wires the full TaskGroup of long-lived siblings.

Deviations from the original sketch:
  - Signal handlers go through ``install_signal_handlers``, not
    inline lambdas.
  - ``orchestrate_shutdown`` takes no ``tg`` parameter.
  - ``ProcessScope``/``ThreadScope``/``LoopScope`` are bootstrapped inside
    ``open_worker_deps`` rather than before it (M3 single-process deployment
   , process exit and deps exit are coterminal; see ``_main`` comment block).
  - The ``_local_queue_seed`` keyword-only parameter is a test seam, not
    public API.
  - ``local_queue`` maxsize uses ``max_concurrency`` (not ``batch_size`` ,
    no ``batch_size`` field exists on ``WorkerSettings``).

M1 stub consumers accept a ``stub_work_timeout`` keyword-only parameter
(default 60.0 s) that controls the sentinel sleep duration. Integration
tests may pass a shorter override (e.g. ``stub_work_timeout=2.0``) when
seeding jobs that must complete naturally during a short test run. The
bootstrap accepts the default; M2 replaces the stubs with the
real producer/consumer.
"""

import asyncio
import contextlib
import random
import secrets
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from types import ModuleType
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple, assert_never, cast
from uuid import UUID

import asyncpg
import structlog
from pydantic import BaseModel

from taskq._decisions import as_decision_sink
from taskq._di import ProviderRegistry
from taskq._di.scopes import LoopScope, ProcessScope, ThreadScope
from taskq._forkguard import take_parent_fork_event
from taskq._ids import new_uuid
from taskq._reaper import cancel_and_reap_tasks, reap_cancelled_child
from taskq._shield import shield_until_complete, shield_with_retrieval
from taskq.actor import ActorRef
from taskq.actor_config import CAPACITY_OWNER_CODE
from taskq.actor_config_ops import ActorConfigRow
from taskq.backend._protocol import Backend, DenialReason, JobId, JobRow, SnoozeOutcome
from taskq.backend._sql import WORKER_REGISTRATION_SQL_TEMPLATE
from taskq.backend.clock import Clock
from taskq.client._enqueuer import SubJobEnqueuer, parent_tags, resolve_job_lineage
from taskq.connections import role_reaches_pooler
from taskq.constants import (
    MAX_IDEMPOTENCY_KEY_BYTES,
    WF_LOOP_ESCALATION_STEP_KEY,
    require_schema,
)
from taskq.context import CancelOrigin, JobContext
from taskq.exceptions import (
    BudgetedDispatchError,
    MissingProvider,
    ReservationUnavailable,
    settlement_stage_of,
)
from taskq.obs import (
    ConsumedOutcome,
    bind_job_context,
    get_logger,
    is_debug_events_enabled,
    record_consumed_message,
    record_ratelimit_denial,
    record_reservation_denial,
    safe_str,
)
from taskq.queue_capacity import (
    BudgetedDispatchState,
    QueueCapacityBudgets,
    QueueCapacityPolicy,
    QueueWakeSignal,
)
from taskq.ratelimit.composition import AcquiredResource
from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.registry import (
    RateLimitRegistry,
    queue_concurrency_reservation_name,
    report_partition_denial,
)
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import reservation_denial_backoff
from taskq.settings import WorkerSettings, validate_actor_defaults_mode
from taskq.worker._bootstrap import run_worker_to_exit, worker_main, worker_main_async
from taskq.worker._consumer import (
    _RATE_LIMIT_DEPENDENCY_EXCEPTIONS,
    UnstartedReleaseOutcome,
    _acquire_for_actor_with_denial_retry,
    _claim_live_worker_pool,
    _interrupted_actor_hold,
    _release_unstarted_row,
    _wait_for_bucket_release,
)
from taskq.worker._handlers import (  # pyright: ignore[reportPrivateUsage]  # Why: the SlotPoolAcquireError arm disowns the claimed row exactly as dispatch's terminal-write-infra arm does; same private-seam rationale.
    _TERMINAL_WRITE_INFRA_EXCEPTIONS,
    _disown_job,
    _log_terminal_write_failed,
    _terminal_write_with_retry,
)
from taskq.worker._registration import (
    worker_registration_params,
)
from taskq.worker._terminal_ack_recovery import (
    cancelled_ack_recovery,
    interrupted_ack_recovery,
)
from taskq.worker._transient import (
    TRANSIENT_PG_ERRORS,
    UnexpectedLoopErrorGuard,
    is_transient_pg_error,
)
from taskq.worker._wf_seam import (
    WorkflowCancelVerdict,
    terminalize_workflow_operator_cancel,
    workflow_execution_seam,
)
from taskq.worker.cancel import make_cancel_controller
from taskq.worker.deps import WorkerDeps
from taskq.worker.dispatch import SlotPoolAcquireError, dispatch_one_job
from taskq.worker.queue_caps import warn_queue_partition_footguns
from taskq.worker.queue_ops import QueueRow
from taskq.worker.shutdown import ShutdownPhase, drain_local_queue_to_pending
from taskq.worker.startup import capacity_field_diverges

__all__ = [  # pyright: ignore[reportUnsupportedDunderAll]  # Why: _main is lazily re-exported via __getattr__
    "_emit_resolved_capacity_startup_lines",
    "_main",
    "consumer_loop_stub",
    "deregister_worker",
    "di_consumer_loop",
    "producer_loop",
    "producer_loop_stub",
    "register_worker",
    "run_worker_to_exit",
    "worker_main",
    "worker_main_async",
]


if TYPE_CHECKING:
    # Static re-export so pyright/mkdocstrings resolve the lazily-provided
    # names below; runtime resolution stays in __getattr__ to defer the
    # _bootstrap import cost.
    from taskq.worker._bootstrap import (
        _emit_sub_enqueue_startup_warnings as _emit_sub_enqueue_startup_warnings,
    )
    from taskq.worker._bootstrap import (
        _emit_unconsumed_queue_startup_warnings as _emit_unconsumed_queue_startup_warnings,
    )
    from taskq.worker._bootstrap import (
        _main as _main,
    )

    # The execution record's static face (the runtime import stays inside
    # the intercept's lazy seam — the import law).
    from taskq.workflows._worker_execution import (
        ClaimedFlowHeader as ClaimedFlowHeader,
    )
    from taskq.workflows._worker_execution import (
        FlowExecution as FlowExecution,
    )
    from taskq.workflows.api._runner_errors import (
        RunReservationAncestorConflictError as RunReservationAncestorConflictError,
    )


def __getattr__(name: str) -> object:
    if name in (
        "_main",
        "_emit_sub_enqueue_startup_warnings",
        "_emit_unconsumed_queue_startup_warnings",
    ):
        from taskq.worker._bootstrap import (
            _emit_sub_enqueue_startup_warnings,
            _emit_unconsumed_queue_startup_warnings,
            _main,
        )

        return {
            "_main": _main,
            "_emit_sub_enqueue_startup_warnings": _emit_sub_enqueue_startup_warnings,
            "_emit_unconsumed_queue_startup_warnings": _emit_unconsumed_queue_startup_warnings,
        }[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


_producer_log: structlog.stdlib.BoundLogger = get_logger(f"{__name__}.producer")
_consumer_log: structlog.stdlib.BoundLogger = get_logger(f"{__name__}.consumer")
_reg_log: structlog.stdlib.BoundLogger = get_logger(f"{__name__}.registration")
_startup_log: structlog.stdlib.BoundLogger = get_logger(f"{__name__}.startup")

_SLOT_REFILL_POLL_SECONDS: Final[float] = 1.0
"""Fallback bound for the producer's slot-refill wait: a slot-freed
event that is never set (broken wiring, a consumer-less worker) still
leaves the producer re-checking on this cadence rather than parked
forever. A release never waits the bound out — consumers signal the
event synchronously — but a saturated worker whose jobs outlast it does
expire it once a second with nothing to claim: the safety net's own idle
cost, 1 Hz against the retired poll's 10 Hz."""

_POLL_JITTER_FRACTION: Final[float] = 0.1
"""Multiplicative jitter band for the fallback poll wait and the claim cooldown."""

_CLAIM_COOLDOWN_SECONDS: Final[float] = 0.05
"""Floor between a claim round that came back short and the next one.

A short round, fewer rows than asked, or none, says the backlog is
drained or a peer won it; the triggers that keep arriving meanwhile (a
schema-wide NOTIFY wakes every worker, every completion frees a slot) are
folded into one round after this wait instead of each paying a full
dispatch round plus the loser's window expansions. A full round is exempt:
backlog drain re-claims immediately. Sized for this worker's small slot
count: it is the worst-case added claim latency for a job that arrives
right after a short round. A module constant rather than a setting because
the value is a latency-vs-load trade with a sensible fixed default; the
settings surface is owned elsewhere and grows a knob only when a
deployment shows it needs one.
"""

_PRODUCER_RNG = random.Random(secrets.randbits(128))  # noqa: S311  # Why: random.Random is for timing jitter, not cryptography; seeded once from the OS entropy pool so two workers never share a jitter phase, same seeding pattern as retry.py's _production_rng.


def _jittered_poll_interval(interval: float, rng: random.Random) -> float:
    """A producer wait, the fallback poll interval, or the claim cooldown ,
    with ±_POLL_JITTER_FRACTION jitter.

    Every producer in an idle fleet otherwise sleeps the same interval
    in phase, and any transient event (a GC pause, a network blip, a
    coordinated restart, or one NOTIFY waking the whole fleet into the
    same cooldown) re-synchronizes them into periodic DB load spikes.
    Jittering the wait breaks that synchronization and spreads requests
    across time. The jitter is multiplicative-symmetric, the repo's
    jitter convention (retry.compute_backoff), so the mean wait stays the
    configured interval; the band is ±_POLL_JITTER_FRACTION.
    """
    return interval * rng.uniform(1.0 - _POLL_JITTER_FRACTION, 1.0 + _POLL_JITTER_FRACTION)


class _StubPayload(BaseModel):
    """Minimal payload model for stub JobContext (no actor handler runs)."""


def make_heartbeat_kwargs(
    deps: WorkerDeps,
    worker_id: UUID,
    backend: Backend,
    cancel_wake_event: asyncio.Event | None = None,
) -> dict[str, object]:
    """Return keyword arguments that wire a cancel controller and optional
    cancel-wake event into heartbeat_loop for a given worker.

    Usage (production, owned by the orchestration layer)::

        kwargs = make_heartbeat_kwargs(deps, worker_id, backend, cancel_wake_event)
        await heartbeat_loop(deps, worker_id, shutdown, **kwargs)

    Returns:
        ``{"cancel_controller": ..., "cancel_wake_event": ...}``.
    """
    return {
        "cancel_controller": make_cancel_controller(deps, worker_id, backend),
        "cancel_wake_event": cancel_wake_event,
    }


async def producer_loop(
    deps: WorkerDeps,
    local_queue: asyncio.Queue[JobRow],
    shutdown_event: asyncio.Event,
    producer_stop_event: asyncio.Event,
    *,
    backend: Backend,
    worker_id: UUID,
    slot_freed_event: asyncio.Event | None = None,
    rng: random.Random | None = None,
) -> None:
    """Dispatch pending jobs from the database and feed them into ``local_queue``.

    On each iteration the producer:

    1. Waits for a wake signal (NOTIFY-driven ``asyncio.Event`` /
       :class:`~taskq.queue_capacity.QueueWakeSignal`) or the
       ``poll_interval`` fallback timer, whichever fires first.
    2. Claims up to the worker's genuinely free slots,
       ``local_queue.maxsize - local_queue.qsize() - active_jobs.count() -
       active_jobs.intent_count()`` pending jobs (pending → running) using
       ``FOR UPDATE SKIP LOCKED``:

       - **Unbudgeted mode** (default, when both
         ``queue_concurrency_reserved`` and ``queue_concurrency_weights`` are
         empty): calls ``backend.dispatch_batch()`` to atomically claim across
         all subscribed queues in one statement.
       - **Budgeted mode** (when a :class:`~taskq.queue_capacity.QueueCapacityPolicy`
         is configured): derives per-queue reserved and elastic budgets from
         ``active_jobs.occupancy_by_queue()`` and calls
         ``backend.dispatch_budgeted()``, which executes independent
         autocommit per-queue claims (Pass 1 plus at most one Pass-2 elastic
         redistribution) on a single pool checkout. If a later queue raises
         after earlier queues committed, :class:`BudgetedDispatchError` hands
         back the already-committed rows for local enqueueing (or exit
         hand-back if ``producer_stop_event`` is set).
    3. Puts each returned :class:`JobRow` onto ``local_queue`` for the
       consumer tasks.

    Round cadence has three branches:

    - A full round re-claims immediately.
    - A budgeted round that leaves ``budget_state.needs_followup`` set
      (Pass 2 returned short while untried backlogged queues and free
      capacity remain) also re-claims immediately, bypassing both cooldown
      and polling.
    - Otherwise, a short round arms a short jittered cooldown
      (:data:`_CLAIM_COOLDOWN_SECONDS`) before the next round, so a burst of
      wakes or freed slots costs one round rather than one per trigger.

    Slot accounting: a worker with ``max_concurrency`` slots may
    hold at most that many rows locked at once, the claim sizes by the
    slots actually free (queue emptiness minus jobs actively running),
    not by queue emptiness alone, which allowed up to 2x
    ``max_concurrency`` rows locked (a full local queue while every
    consumer was busy still looked like ``max_concurrency`` free slots:
    double reclaim exposure on a crash, and head-of-line latency behind
    long jobs while peer workers idle). The get()-to-register window is
    counted through the claim intent the consumer loop records at the
    take, so a consumer paused in DI resolution or a denied-admission
    local retry is still a held slot to this arithmetic; the
    completion-side slot frees at the consumer's ``deregister``, and
    the wake the consumer sets there re-arms this producer the moment
    accounting settles, no claim waits for the next poll tick.

    Exits cleanly when either ``shutdown_event`` or ``producer_stop_event``
    is set.

    ``slot_freed_event`` is set by the consumer loops on every exit path
    that releases a slot: a claimed job completing, failing, or being
    released (each ``resolve_claim``/``deregister`` that lowers
    ``active_jobs.count() + intent_count()``), so the bootstrap wires one
    shared event into this loop and every consumer. A queue-to-intent
    take (``local_queue.get()`` + ``mark_claimed()``) moves a slot
    between the queue and the intent count and changes net availability
    by zero, so it signals nothing. ``rng`` supplies the
    fallback-poll jitter (a test seam; production uses the module RNG
    seeded per process). Both default to standalone behaviour: a private
    event nobody sets degrades the slot-refill wait to the fallback
    cadence, and the module RNG jitters as in production.
    """
    settings = deps.settings
    queues = settings.queues
    lock_lease_td = timedelta(seconds=settings.lock_lease)
    notify_enabled = getattr(settings, "notify_enabled", False)
    # Same getattr-with-default convention as notify_enabled above: the
    # producer-loop unit tests drive SimpleNamespace stand-ins for
    # WorkerSettings, and the pooled flag defaults to False (direct DSN).
    pooled = role_reaches_pooler(settings, direct_role=True)
    poll_interval = settings.notify_poll_interval if notify_enabled else settings.poll_interval
    rng_source = rng if rng is not None else _PRODUCER_RNG
    # Wakes this producer when a consumer releases a slot: any exit
    # path that lowers active jobs plus claim intents (a completion's
    # deregister, an early release's resolve_claim). A queue-to-intent
    # take changes net availability by zero and signals nothing (see
    # the saturation branch below). None keeps the loop standalone: a
    # private event nobody sets degrades the bounded wait to exactly
    # the fixed-cadence poll it replaces.
    slot_freed = slot_freed_event if slot_freed_event is not None else asyncio.Event()
    capacity_policy = QueueCapacityPolicy.from_settings(settings)
    budget_state: BudgetedDispatchState | None = (
        BudgetedDispatchState() if capacity_policy is not None else None
    )
    # Targeted wake candidate list for budgeted dispatch (None = wake_all /
    # full poll across all subscribed queues).
    next_candidate_queues: list[str] | None = None

    _producer_log.info(
        "producer-loop-start",
        queues=queues,
        poll_interval=poll_interval,
        notify_enabled=notify_enabled,
        max_concurrency=settings.max_concurrency,
        worker_id=str(worker_id),
    )
    # Set once any claim round commits rows. Guards the exit hand-back
    # below: a producer that never claimed cannot hold a locked row, so
    # its exit owes the fleet no write (the common idle-shutdown shape).
    made_a_claim = False
    # The size of the one claim round the post-stop break skips (0 when no
    # round committed after the stop). The exit hand-back's record carries
    # it so the rows the producer alone was responsible for are legible.
    post_stop_skipped_rows = 0
    # The unexpected-error backstop, the same one every leader
    # maintenance loop carries (see taskq.worker._transient): a
    # non-transient dispatch failure (a revoked grant, a code bug, a
    # data error) is logged loudly each round but must not retry
    # forever into a zombie that keeps ticking, keeps its liveness
    # registration fresh and stays ready while claiming nothing. After
    # ``max_consecutive`` consecutive unexpected rounds the original
    # error propagates and tears the worker down deliberately;
    # transient failures never feed it, and only a fully successful
    # round resets the streak, exactly the leader loops' semantics.
    guard = UnexpectedLoopErrorGuard("worker.producer")
    # Monotonic deadline before which no claim round may start, armed by
    # a short round (see _CLAIM_COOLDOWN_SECONDS), so the triggers that
    # land while it runs (wakes, freed slots) coalesce into one round.
    claim_not_before = 0.0

    async with contextlib.AsyncExitStack() as stack:
        wake_event: asyncio.Event | None = None
        if notify_enabled:
            _subscribe_wake = getattr(backend, "subscribe_wake", None)
            if callable(_subscribe_wake):
                wake_event = await stack.enter_async_context(
                    cast(
                        "contextlib.AbstractAsyncContextManager[asyncio.Event]",
                        _subscribe_wake(queues=queues),
                    )
                )
                _producer_log.info("producer-subscribed-wake", worker_id=str(worker_id))
            else:
                _producer_log.warning(
                    "producer-no-wake-subscribe",
                    note="subscribe_wake not available; falling back to poll-only",
                    worker_id=str(worker_id),
                )

        while not (shutdown_event.is_set() or producer_stop_event.is_set()):
            deps.liveness.tick("producer", period=poll_interval)
            # The worker's genuinely free slots: every slot is
            # either empty, lent to a queued row (qsize), claimed by a
            # consumer whose registration has not absorbed the take yet
            # (intent_count: the claim-to-register window where di
            # resolution and the admission acquire run), or occupied by
            # a running job (active_jobs). Sizing the claim by queue
            # emptiness alone counted a fully-busy worker's slots as
            # free whenever its queue had drained, up to 2x
            # max_concurrency rows locked fleet-wide, 2x the reclaim
            # exposure on a crash, and pending work locked behind long
            # jobs while peer workers idled. The get()-to-register
            # window (a row taken from the queue but not yet in
            # active_jobs) is one scheduler step wide and bounded by the
            # consumer count; the reverse, a row finished but not yet
            # deregistered, delays only its own slot's re-claim until
            # the deregister-side wake, never a poll tick.
            available = (
                local_queue.maxsize
                - local_queue.qsize()
                - deps.active_jobs.count()
                - deps.active_jobs.intent_count()
            )
            if available <= 0:
                # All consumer slots busy and the local queue full. The
                # only consumer move that lowers active jobs plus claim
                # intents is a slot release (the resolve_claim/deregister
                # that ends a claim's occupancy), and the consumer loops
                # set slot_freed exactly there, so the next claim begins
                # the moment one lands instead of on the next poll tick.
                # A take that only moves a slot between queue and intent
                # (get() + mark_claimed()) stays silent: net availability
                # is unchanged and a wake would re-park the producer.
                # Bounded, not bare: an event that is never set (broken
                # wiring, a consumer-less worker) must still leave this
                # loop re-checking on the fallback cadence.
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(slot_freed.wait(), timeout=_SLOT_REFILL_POLL_SECONDS)
                slot_freed.clear()
                next_candidate_queues = None
                continue

            cooldown_remaining = claim_not_before - time.monotonic()
            if cooldown_remaining > 0:
                # Every trigger that lands during this wait, more wakes,
                # more freed slots, is answered by the single round that
                # follows, sized to the slots free by then. Re-entering
                # the loop re-reads availability and the stop flags.
                await asyncio.sleep(cooldown_remaining)
                continue

            # Cleared before the round, not after: a NOTIFY that lands
            # while the round runs may announce a row the round's
            # snapshot predates, and must survive as exactly one
            # follow-up round. Everything that arrived before this point
            # is answered by the round itself.
            round_candidates: list[str] | None = None
            if capacity_policy is not None:
                round_candidates = next_candidate_queues
                next_candidate_queues = None
                if wake_event is not None:
                    if isinstance(wake_event, QueueWakeSignal):
                        woke_all, woke_queues = wake_event.consume()
                        if woke_all:
                            round_candidates = None
                        elif woke_queues and round_candidates is not None:
                            merged_candidates = set(round_candidates) | set(woke_queues)
                            round_candidates = [
                                q for q in capacity_policy.queues if q in merged_candidates
                            ]
                    else:
                        wake_event.clear()
            elif wake_event is not None:
                wake_event.clear()

            round_started = time.monotonic()
            round_target_cap = available
            jobs: list[JobRow] = []

            if capacity_policy is not None and budget_state is not None:
                round_budgets = QueueCapacityBudgets.from_occupancy(
                    capacity_policy,
                    deps.active_jobs.occupancy_by_queue(),
                )
                effective_candidates = (
                    round_candidates if round_candidates is not None else capacity_policy.queues
                )
                round_target_cap = round_budgets.max_claimable_for(
                    effective_candidates, capacity=available
                )
                if round_target_cap > 0:
                    deps.job_dml_window.dispatch_started()
                    # Set before awaiting dispatch_budgeted so a stop arriving
                    # during the first round (including a partial-commit
                    # BudgetedDispatchError that breaks out of the loop) still
                    # runs the post-loop exit hand-back. Task cancellation
                    # unwinds without reaching the exit hand-back; lease-aged
                    # heartbeat reconciliation recovers any committed rows once
                    # job_dml_window clears.
                    made_a_claim = True
                    try:
                        jobs = await backend.dispatch_budgeted(
                            worker_id,
                            capacity=available,
                            budgets=round_budgets,
                            state=budget_state,
                            candidate_queues=round_candidates,
                            lock_lease=lock_lease_td,
                        )
                    except asyncio.CancelledError:
                        deps.job_dml_window.note()
                        raise
                    except BudgetedDispatchError as exc:
                        deps.job_dml_window.note()
                        if exc.claimed_rows:
                            for job in exc.claimed_rows:
                                deps.disowned_jobs.discard(job.id)
                            if producer_stop_event.is_set():
                                post_stop_skipped_rows = len(exc.claimed_rows)
                                _producer_log.info(
                                    "producer-post-stop-round-skipped",
                                    worker_id=str(worker_id),
                                    rows_skipped=post_stop_skipped_rows,
                                )
                                break
                            for job in exc.claimed_rows:
                                deps.active_jobs.mark_enqueued(
                                    job.id,
                                    job.claim_epoch,
                                    routing_queue=job.claimed_routing_queue or job.queue,
                                )
                                await local_queue.put(job)
                        cause = exc.cause
                        if is_transient_pg_error(cause, pooled=pooled):
                            _producer_log.warning(
                                "dispatch-batch-transient",
                                worker_id=str(worker_id),
                                failing_queue=exc.failing_queue,
                                partial_claims=len(exc.claimed_rows),
                                error_class=type(cause).__name__,
                                error=str(cause),
                            )
                        else:
                            _producer_log.exception(
                                "dispatch-batch-error",
                                worker_id=str(worker_id),
                                failing_queue=exc.failing_queue,
                                partial_claims=len(exc.claimed_rows),
                            )
                            guard.unexpected(cause)
                        with contextlib.suppress(asyncio.CancelledError):
                            await asyncio.sleep(poll_interval)
                        _me = asyncio.current_task()
                        if _me is not None and _me.cancelling():
                            _me.uncancel()
                        continue
                    except Exception as exc:
                        deps.job_dml_window.note()
                        if is_transient_pg_error(exc, pooled=pooled):
                            _producer_log.warning(
                                "dispatch-batch-transient",
                                worker_id=str(worker_id),
                                error_class=type(exc).__name__,
                                error=str(exc),
                            )
                        else:
                            _producer_log.exception(
                                "dispatch-batch-error", worker_id=str(worker_id)
                            )
                            guard.unexpected(exc)
                        with contextlib.suppress(asyncio.CancelledError):
                            await asyncio.sleep(poll_interval)
                        _me = asyncio.current_task()
                        if _me is not None and _me.cancelling():
                            _me.uncancel()
                        continue
                    finally:
                        deps.job_dml_window.dispatch_finished()
                    guard.ok()
                    if jobs:
                        deps.job_dml_window.note()
            else:
                # The claim can commit before its response returns. Keep the
                # heartbeat full for that whole interval, not only from the later
                # success/error arm, or a stalled reply leaves a possible orphan
                # with no local owner and no renewal or reconcile.
                deps.job_dml_window.dispatch_started()
                try:
                    jobs = await backend.dispatch_batch(
                        worker_id=worker_id,
                        queues=queues,
                        limit=available,
                        lock_lease=lock_lease_td,
                    )
                except asyncio.CancelledError:
                    # A cancelled dispatch may already have committed its claim
                    # server-side before cancellation interrupted the reply.
                    deps.job_dml_window.note()
                    raise
                except Exception as exc:
                    # A round that raised may still have committed its claim
                    # server-side (the connection dying after COMMIT, before the
                    # rows came back). No map in this process holds those rows,
                    # so only the heartbeat's claim-loss reconcile can find them:
                    # keep its window armed past the lease horizon, or an idle
                    # beat would stop renewing the orphans' leases and the sweep
                    # would reclaim them at the charged attempt.
                    deps.job_dml_window.note()
                    # Transient shapes degrade quietly: log at warning and
                    # retry next tick (the TRANSIENT_PG_ERRORS doctrine; the
                    # pooled extension covers a transaction-mode pooler
                    # remapping a prepared statement's server connection out
                    # from under a cached name, SQLSTATE 26000/42P05, declared
                    # via TASKQ_PG_IS_POOLED). Everything else keeps the loud,
                    # exception-level record: a real bug must stay visible.
                    if is_transient_pg_error(exc, pooled=pooled):
                        _producer_log.warning(
                            "dispatch-batch-transient",
                            worker_id=str(worker_id),
                            error_class=type(exc).__name__,
                            error=str(exc),
                        )
                    else:
                        _producer_log.exception("dispatch-batch-error", worker_id=str(worker_id))
                        # Outside the transient set: feed the backstop. At the
                        # consecutive-failure cap this re-raises the original
                        # error, ending the zombie-tick state the loop would
                        # otherwise never leave (see the guard construction
                        # above and taskq.worker._transient).
                        guard.unexpected(exc)
                    # The poll sleep intentionally absorbs a delivered cancellation
                    # (this loop's documented contract), and the absorbed request is
                    # then uncancelled so cancelling() stays a truthful own-versus-child
                    # signal for the reaper's later decisions.
                    with contextlib.suppress(asyncio.CancelledError):
                        await asyncio.sleep(poll_interval)
                    _me = asyncio.current_task()
                    if _me is not None and _me.cancelling():
                        _me.uncancel()
                    continue
                finally:
                    deps.job_dml_window.dispatch_finished()

                # The round completed without error: reset the backstop's
                # streak. An empty round counts, a claimed round counts, and
                # neither a transient nor an unexpected failure reaches here.
                guard.ok()
                if jobs:
                    # A post-stop round is deliberately never registered locally,
                    # and its exit hand-back can fail. Keep reconciliation armed
                    # for every committed claim, not only a lost response.
                    deps.job_dml_window.note()

            # DEBUG_ONLY (TASKQ_LOG_EVENTS_LEVEL=debug; see
            # taskq.obs._structlog's classification table): the poll
            # cadence detail, one line per round. Gated on the events level
            # rather than filtered by the chain: at this frequency the
            # structlog entry is the cost the knob exists to remove.
            if is_debug_events_enabled():
                _producer_log.info(
                    "poll-cadence",
                    kind="debug",
                    worker_id=str(worker_id),
                    claimed=len(jobs),
                    available=available,
                )

            if budget_state is not None and budget_state.needs_followup:
                # Two-pass work-conserving follow-up: Pass 2 returned short
                # while unprobed eligible queues and free capacity remain;
                # schedule an immediate follow-up round without cooldown.
                claim_not_before = 0.0
                next_candidate_queues = None
            elif len(jobs) < round_target_cap:
                # A short round: the backlog is drained or a peer won it.
                # A round on its heels would only re-run the claim CTE and
                # the loser's window expansions for nothing. A full round
                # arms no floor, there is backlog to drain, and the next
                # freed slot claims immediately.
                claim_not_before = round_started + _jittered_poll_interval(
                    _CLAIM_COOLDOWN_SECONDS, rng_source
                )

            if jobs:
                made_a_claim = True
                for job in jobs:
                    # A row this worker disowned, the sweep re-pended and
                    # this claim took back is a live job of ours again:
                    # its lease must be renewed from here on.
                    deps.disowned_jobs.discard(job.id)
                if producer_stop_event.is_set():
                    # A round that commits after the draining stop landed
                    # has no consumer left to dispatch to: every take loop
                    # exits on this event, so the rows would sit in
                    # local_queue unclaimed (and in the queued map, which
                    # nothing clears once the consumers stop). They are
                    # not stranded, the exit hand-back below re-pends
                    # them, so breaking straight to it is the whole
                    # handling. Gated on producer_stop_event alone, not on
                    # shutdown_event: a bare shutdown_event exit (an
                    # external stop with no orchestration) runs no exit
                    # hand-back and its consumer loops may still execute a
                    # queued row, so those claims must be enqueued.
                    post_stop_skipped_rows = len(jobs)
                    _producer_log.info(
                        "producer-post-stop-round-skipped",
                        worker_id=str(worker_id),
                        rows_skipped=post_stop_skipped_rows,
                    )
                    break
                for job in jobs:
                    # Fence the claim before the first await: the put is
                    # this loop's first yield since the claim committed,
                    # and the lost-claim probe (the heartbeat tick) must
                    # see the row held from the instant it is running and
                    # locked here, through the queue residence, until the
                    # consumer's take moves the coverage to the intent
                    # map.
                    deps.active_jobs.mark_enqueued(
                        job.id,
                        job.claim_epoch,
                        routing_queue=job.claimed_routing_queue or job.queue,
                    )
                    await local_queue.put(job)
                continue

            if budget_state is not None and budget_state.needs_followup:
                continue

            wake_wait = asyncio.create_task(wake_event.wait()) if wake_event is not None else None
            # Jittered per wait, not fixed: an idle fleet sharing one
            # interval polls in phase, and any transient event
            # re-synchronizes it into periodic DB load spikes (see
            # _jittered_poll_interval for the vendor precedent).
            poll_wait = asyncio.create_task(
                asyncio.sleep(_jittered_poll_interval(poll_interval, rng_source))
            )
            stop_wait = asyncio.create_task(producer_stop_event.wait())
            shutdown_wait = asyncio.create_task(shutdown_event.wait())
            # A consumer's slot release (the end of a claim's occupancy,
            # not its take) is itself a wake: an empty round caused by a
            # closed admission gate (the queue-cap damper admits nothing
            # while a running cohort holds the cap) self-corrects the
            # moment that cohort completes, and the completion's release
            # lands here as this event. Without it the producer sleeps
            # the full fallback poll (5s shipped) with pending work, free
            # slots, and an idle DB: the burst cadence collapses to one
            # cohort per poll. An empty round on a genuinely drained
            # queue never sees the event set and still waits out the poll.
            slot_wait = asyncio.create_task(slot_freed.wait())

            all_waits = [
                w
                for w in (
                    wake_wait,
                    poll_wait,
                    stop_wait,
                    shutdown_wait,
                    slot_wait,
                )
                if w is not None
            ]

            try:
                _done, pending = await asyncio.wait(
                    all_waits,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                # cancel all the losers first, then reap each — the one-per-lap
                # cancel+reap let the reaper's own concurrent cancellation
                # re-raise out of the first reap and orphan the remaining
                # waiters (the parked sleep and Event.wait tasks the guard
                # caught).
                for task in pending:
                    task.cancel()
                for task in pending:
                    await reap_cancelled_child(task)
            finally:
                # Cover our own cancellation at the wait point: cancel all
                # the pending waiters first, then reap each; our own cancel
                # (the reaper's re-raise) still propagates — after the
                # bounded reap completes, never swallowed, never allowed
                # to orphan the children.
                not_done = [task for task in all_waits if not task.done()]
                for task in not_done:
                    task.cancel()
                own: asyncio.CancelledError | None = None
                for task in not_done:
                    try:
                        await reap_cancelled_child(task)
                    except asyncio.CancelledError as exc:
                        # the reaper re-raised our cancel: noted — the
                        # remaining children are reaped first.
                        own = exc
                if own is not None:
                    raise own

            # Cleared after the wait, not before: a release landing while
            # the round ran is covered by the round's own claim (the loop
            # continues past a full round without waiting); one landing
            # between this clear and the next round's snapshot re-arms the
            # event, and the next empty round's wait returns to it
            # immediately, a bounded re-check, never a hot loop (the wait
            # is re-entered only after a round that claimed nothing).
            slot_freed.clear()

            if capacity_policy is not None:
                if poll_wait in _done or slot_wait in _done:
                    next_candidate_queues = None
                    if wake_event is not None:
                        wake_event.clear()
                elif wake_wait is not None and wake_wait in _done:
                    if isinstance(wake_event, QueueWakeSignal):
                        woke_all, woke_queues = wake_event.consume()
                        if woke_all or not woke_queues:
                            next_candidate_queues = None
                        else:
                            matched_woken = [q for q in capacity_policy.queues if q in woke_queues]
                            next_candidate_queues = matched_woken if matched_woken else None
                    else:
                        next_candidate_queues = None
                        if wake_event is not None:
                            wake_event.clear()

            if poll_wait in _done:
                # The fallback poll is its own cadence, already jittered
                # and never shorter than a burst: a poll-timed round owes
                # no further wait, whatever the previous round returned.
                claim_not_before = 0.0

    # Exit hand-back, on the draining path only (producer_stop_event is
    # what the orchestrator sets at draining entry): the draining pass
    # re-pends what this worker held when it ran, but a claim round already
    # in flight at that moment commits after it, the producer only
    # observes the stop event between rounds. Those rows are locked to a
    # process on its way out and no later phase sees them (they never reach
    # the active-jobs registry), so the producer hands back whatever it
    # still holds as its own last act on that path: by loop exit no further
    # claim of this worker's can commit, which is exactly the ordering the
    # single draining pass could not give. The statement is the same
    # bounded, registry-excluding, attempt-refunding one (idempotent, a
    # row the first pass already released no longer matches), and its
    # failure mode is the helper's own (log + return 0; the lease-expiry
    # sweep remains the backstop). A bare shutdown_event exit (the
    # external-stop path, no orchestration) keeps the lease-reclaim shape
    # it has always had.
    #
    # Contained the way the DRAINING phase's identical call is: the helper
    # swallows only TRANSIENT_PG_ERRORS, so a non-transient error (a data
    # error, a dropped table, the schema-identifier contract) would
    # otherwise escape this loop into _guarded, which counts a sibling
    # crash, sets shutdown_event and re-raises - aborting the worker's
    # TaskGroup and cancelling the shutdown orchestrator's remaining
    # phases. The failure gets its own record (with the class and the rows
    # at stake) and the loop still exits through its bookkeeping.
    if producer_stop_event.is_set() and made_a_claim:
        try:
            handed_back = await drain_local_queue_to_pending(
                deps, worker_id, call_site="producer_exit"
            )
            _producer_log.info(
                "producer-exit-handback",
                worker_id=str(worker_id),
                rows_re_pended=handed_back,
                rows_skipped=post_stop_skipped_rows,
            )
        except Exception as exc:
            _producer_log.error(
                "producer-exit-handback-failed",
                worker_id=str(worker_id),
                error_class=type(exc).__name__,
                error=str(exc),
                rows_skipped=post_stop_skipped_rows,
            )

    reason = "producer_stop_event" if producer_stop_event.is_set() else "shutdown_event"
    _producer_log.info("producer-loop-exit", reason=reason)
    deps.liveness.forget("producer")


async def producer_loop_stub(
    deps: WorkerDeps,
    local_queue: asyncio.Queue[JobRow],
    shutdown_event: asyncio.Event,
    producer_stop_event: asyncio.Event,
    *,
    backend: Backend,
    worker_id: UUID,
) -> None:
    """Observe producer_stop_event and shutdown_event; exit cleanly.

    Why the unused parameters: this is a drop-in stand-in for
    :func:`producer_loop` (used when a worker runs consume-only), so it
    takes that function's signature verbatim and the caller can swap one
    for the other without a shim. ``deps``, ``local_queue``, ``backend``
    and ``worker_id`` are exactly the arguments it does not need because
    it never dispatches, a divergent signature here would move that
    branch into every call site.

    Outer loop: ``while not (producer_stop_event.is_set() or shutdown_event.is_set())``.
    Body races ``producer_stop_event.wait()`` against ``shutdown_event.wait()`` via
    ``asyncio.wait(..., return_when=FIRST_COMPLETED)``; the loser is cancelled
    to avoid a pending-task leak.
    """
    while not (producer_stop_event.is_set() or shutdown_event.is_set()):
        stop_wait = asyncio.create_task(producer_stop_event.wait())
        shutdown_wait = asyncio.create_task(shutdown_event.wait())
        try:
            _done, pending = await asyncio.wait(
                [stop_wait, shutdown_wait],
                return_when=asyncio.FIRST_COMPLETED,
            )
            # cancel all the losers first, then reap each — the reaper's own
            # concurrent cancellation must not orphan the sibling.
            for task in pending:
                task.cancel()
            for task in pending:
                await reap_cancelled_child(task)
        finally:
            # Cover our own cancellation at the wait point: cancel all
            # first, then reap each — our own cancel (the reaper's
            # re-raise) is noted and re-raised after the bounded reap, so
            # the sibling's completion is awaited, never orphaned.
            own: asyncio.CancelledError | None = None
            for task in [stop_wait, shutdown_wait]:
                if not task.done():
                    task.cancel()
            for task in [stop_wait, shutdown_wait]:
                try:
                    if not task.done():
                        await reap_cancelled_child(task)
                except asyncio.CancelledError as exc:
                    own = exc
            if own is not None:
                raise own

    reason = "producer_stop_event" if producer_stop_event.is_set() else "shutdown_event"
    _producer_log.info("producer-loop-exit", reason=reason)


async def _stub_terminal_write(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    *,
    cancelled: bool,
) -> None:
    """The stub loop's shielded terminal write, with its fenced outcome read.

    The stub is a test/dev sentinel with no hooks or publishers, so a
    fenced-out write has nothing further to unwind, but the outcome is
    still bound and logged, never dropped: a bare ``await`` discards the
    write's own answer (the row it produced, or ``None`` when fenced),
    the discard shape
    the terminal-write class-closure guard forbids in every worker module.
    """
    if cancelled:
        landed = await shield_with_retrieval(
            backend.mark_cancelled(
                job.id, worker_id, attempt=job.attempt, claim_epoch=job.claim_epoch
            )
        )
    else:
        landed = await shield_with_retrieval(
            backend.mark_succeeded(
                job.id, worker_id, None, attempt=job.attempt, claim_epoch=job.claim_epoch
            )
        )
    if not landed:
        _consumer_log.debug(
            "consumer-stub-terminal-write-noop",
            job_id=str(job.id),
            cancelled=cancelled,
        )


#: The workflow execution seam, resolved once (the import law: the
#: worker core never imports the workflows package at module scope; the
#: intercept's hook seam does, lazily, and remembers — a worker that
#: never installed ``taskq[flows]`` resolves ``None`` and keeps paying
#: nothing). The resolution itself lives in ``taskq.worker._wf_seam``
#: because the cancel ladder and the shutdown orchestration ask the same
#: question; this module keeps its historical name for the call site.
_workflow_execution_seam = workflow_execution_seam


#: The flow attempt's consumed-message outcome map: the execution tail's
#: own labels onto the consumed-messages vocabulary (a terminalised or
#: skipped node consumed; a laddered attempt failed; a held node went
#: back to a wait state). A label ABSENT here records no consumed outcome
#: by design: ``"fenced"`` (a stale claim that wrote nothing) and
#: ``"deferred"`` (a rescheduled attempt) both record nothing.
_FLOW_OUTCOME_TO_CONSUMED: Final[dict[str, ConsumedOutcome]] = {
    "succeeded": "succeeded",
    "skipped": "succeeded",
    "loop": "succeeded",
    "held": "scheduled",
    "laddered": "failed",
    "cancelled": "cancelled",
}


class _FlowSlotGate(NamedTuple):
    """The workflow path's rate-limit gate result (the intercept's
    pre-flight read): the acquired resources + the registry that owns
    them (the door releases through it), or the denial/failure that
    parked the row instead. ``parked_kind`` is the FAIL-CLOSED PARK
    ARM's own name (set whenever ``dependency_failure`` is, see
    :func:`_flow_rate_limit_gate`) — the row stamp reads it, so the
    operator sees WHICH arm parked the row without the log."""

    acquired: list[AcquiredResource]
    registry: RateLimitRegistry | None
    denied: ReservationUnavailable | None
    dependency_failure: BaseException | None
    parked_kind: str | None = None
    #: The attempt's admission header, read once here and carried into the
    #: execution door (which would otherwise read the same row again).
    header: "ClaimedFlowHeader | None" = None
    #: The structural deadlock verdict: the child flow can never acquire the
    #: bucket it was denied, so the attempt fails deterministically instead of
    #: snoozing (see ``_reservation_deadlock_conflict``).
    conflict: "RunReservationAncestorConflictError | None" = None
    #: Whether the denial came from this RUN's own seats (its
    #: ``run_reservations``) rather than a step-level bucket: the two are paced
    #: differently, because only a step-level holder has a lease to price.
    run_reservation_denied: bool = False


class _UnknownFlowRateLimitError(RuntimeError):
    """The row's metadata names a rate-limit bucket no registry entry
    backs (the claim-time refusal teeth): the
    fail-closed arm's carrier — the row parks budget-free, LOUD, never a
    silent pass-through (the admitted-never-limited lie), never a crash.
    The boot's collection pass WARNING is the primary face (W2's
    register — probably a typo); this arm is the defense in depth for
    the fleet the warning cannot reach (a version skew, a hand-crafted
    row)."""


def _str_list_metadata(metadata: dict[str, object], key: str) -> list[str] | None:
    """the METADATA'S WALK IS the GUARD (the jsonb boundary — the
    isinstance pass IS the runtime shape check, the estate's
    Any-contract walk's own shape): the row's ``key`` as a list of str,
    ``[]`` when the row declares none, ``None`` when the shape lies (a
    non-list, a non-str member — the hand-crafted row)."""
    raw = metadata.get(key)
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    names: list[str] = []
    # The cast is the jsonb boundary's own seam: asyncpg's decode hands
    # back Unknown members; the isinstance walk below is the runtime
    # shape check (the estate's Any-contract walk, cast-typed).
    for entry in cast("list[object]", raw):
        if isinstance(entry, str):
            names.append(entry)
        else:
            return None
    return names


def _flow_denial_snooze_metadata(
    denied: ReservationUnavailable | None,
    *,
    parked_kind: str | None = None,
) -> dict[str, object]:
    """The snooze's ``metadata_update`` —
    the row's ``released_reason`` names the denial's kind and the denied
    bucket's own name rides beside it (the operator's row read answers
    "why is this step looping" without the log).

    both ARMS' snoozes stamp. A real denial (``denied is not None``)
    keeps the ``flow-rate-limit-denied`` + ``released_bucket`` shape. A
    FAIL-CLOSED PARK (``denied is None`` — an unknown bucket, a
    malformed metadata shape, a store outage) stamps
    ``flow-rate-limit-parked`` + the ARM's own kind (the gate's
    ``parked_kind`` — the same vocabulary the intercept's WARNINGs
    speak) and CLEARS ``released_bucket`` (None): the row may carry a
    PRIOR denial's stamp (denied on bucket X, then fail-closed-parked —
    the snooze statement's metadata merge is jsonb concatenation, the
    park's keys overwrite, the untouched keys survive) — without the
    clear the trail read "parked" beside a bucket that was not the
    park's truth (one row, one truth). the
    PRIOR SHAPE: the caller
    ASSERTED ``denied is not None`` on this path — the AssertionError
    landed in the caller's broad except → ``_disown_job`` — the
    heartbeat stopped renewing the row, the reclaim handed it back, the
    re-claim re-denied: the infinite churn at lease cadence, the denial
    stamps never landing. The snooze is the park for both arms."""
    if denied is not None:
        return {
            "released_reason": "flow-rate-limit-denied",
            "released_bucket": denied.bucket_name,
            "parked": None,
        }
    return {
        "released_reason": "flow-rate-limit-parked",
        "released_bucket": None,
        "parked": parked_kind or "flow-rate-limit-parked",
    }


class _FlowAdmission(NamedTuple):
    """One claimed flow row's admission verdict, before any rate-limit
    composition: the attempt's header (carried into the execution door), the
    run-reservation refusal when there is one, and the structural deadlock
    verdict when the denial is provably permanent."""

    header: "ClaimedFlowHeader | None" = None
    denied: ReservationUnavailable | None = None
    failure: BaseException | None = None
    parked_kind: str | None = None
    conflict: "RunReservationAncestorConflictError | None" = None
    #: The run-level buckets this attempt must take, resolved and materialised
    #: but NOT yet acquired (see ``_take_run_seats``).
    buckets: tuple[str, ...] = ()


def _run_reservation_exempt(job: JobRow, header: "ClaimedFlowHeader | None") -> bool:
    """Whether this claimed row executes OUTSIDE its run's strict exclusion.

    Post-terminal effects and the loop escalation row are dispatched after (or
    around) the run's ordinary graph and acquire no run seat by construction —
    the same two families every run-membership read excludes. Letting them take
    the run's seats would deadlock the run against itself: an effect runs after
    the root terminalised, i.e. after the seats were released.
    """
    from taskq.workflows._effects import TERMINAL_EFFECT_METADATA

    if TERMINAL_EFFECT_METADATA in job.metadata:
        return True
    return header is not None and header.step_key == WF_LOOP_ESCALATION_STEP_KEY


async def _run_reservation_plan(
    rl_registry: RateLimitRegistry | None,
    job: JobRow,
    deps: WorkerDeps,
    *,
    job_log: structlog.stdlib.BoundLogger,
) -> _FlowAdmission:
    """The claimed node's run-scoped admission terms, RESOLVED but not taken.

    Reads the attempt's header ONCE (the execution door reuses it) and resolves
    what this attempt must take: the run's declared buckets, materialised
    through the registry's own keyed path. No seat is acquired here —
    :func:`_take_run_seats` does that, and the caller only reaches it once the
    ROW's own admission terms have resolved. A fail-closed park must never hold
    a bucket: a node that can never run (a corrupted stamp) would otherwise keep
    its run's exclusion until an operator cancelled the run, denying every
    competitor the feature exists to interleave.

    Fail closed, never admit unprotected: a malformed run-level stamp, a bucket
    this worker's registry cannot resolve, a store or registry outage all park
    the row (the caller snoozes it ``unavailable``) with a WARNING naming the
    arm. An ordinary workflow, and every exempt row, pays one primary-key read
    and nothing else.
    """
    seam = _workflow_execution_seam()
    if seam is None:
        # No workflow seam in this process: nothing here can resolve the
        # workflow's declaration, and the caller's own flow dispatch never
        # runs without one.
        return _FlowAdmission()
    try:
        header = await seam.read_claimed_flow_header(
            deps.worker_pool,
            deps.settings.schema_name,
            job.id,
            acquire_timeout=deps.settings.dispatcher_command_timeout,
        )
    except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
        # The store could not answer, so whether this run is guarded is
        # unknowable: admitting on a guess is the unprotected-admission lie.
        job_log.warning(
            "dispatch-flow-admission-read-unavailable",
            job_id=str(job.id),
            queue=job.queue,
            error_class=type(exc).__name__,
        )
        return _FlowAdmission(failure=exc, parked_kind="flow-run-reservation-dependency-failure")
    if header is None or not header.is_node or _run_reservation_exempt(job, header):
        return _FlowAdmission(header=header)
    if header.run_reservations_malformed:
        job_log.warning(
            "dispatch-flow-run-reservation-metadata-malformed",
            job_id=str(job.id),
            flow_id=str(job.metadata.get("flow_id")),
            remedy="the stamp is the workflow's own resolved declaration; a "
            "hand-written value cannot be honoured",
        )
        return _FlowAdmission(
            header=header,
            failure=_UnknownFlowRateLimitError(str(job.id)),
            parked_kind="flow-run-reservation-metadata-malformed",
        )
    declared = header.run_reservations
    if not declared:
        return _FlowAdmission(header=header)
    if header.root_status != "running":
        # The run ended between the dispatch claim and this read (an operator
        # cancel, a peer's failure cascade, the run's own completion): the node
        # owes no exclusion and the run's seats are being released, so there is
        # nothing to take. The acquire's own root-lock check is the authority;
        # this is the same verdict without the round trip.
        job_log.info(
            "dispatch-flow-run-reservation-skipped",
            job_id=str(job.id),
            flow_id=str(job.metadata.get("flow_id")),
            root_status=header.root_status,
        )
        return _FlowAdmission(header=header)
    if rl_registry is None:
        # A guarded run on a worker whose scope resolved no registry: the
        # declaration cannot be materialised, so the exclusion cannot be taken.
        job_log.warning(
            "dispatch-flow-run-reservation-registry-missing",
            job_id=str(job.id),
            flow_id=str(job.metadata.get("flow_id")),
            buckets=list(declared),
            remedy="the worker's boot resolves the rate-limit registry; a run "
            "cannot be admitted unprotected",
        )
        return _FlowAdmission(
            header=header,
            failure=_UnknownFlowRateLimitError(str(job.id)),
            parked_kind="flow-run-reservation-dependency-failure",
        )
    names = list(declared)
    unknown = [name for name in names if not rl_registry.has_reservation(name)]
    if unknown:
        try:
            # The worker pool has no client command timeout, and the registry's
            # first-time ensure_slots call runs there. Bound the statement as
            # well as checkout so a black-holed store becomes an unavailable park.
            async with asyncio.timeout(deps.settings.dispatcher_command_timeout):
                unknown = await rl_registry.materialize_keyed_reservations(
                    unknown, settings=deps.settings, pg_pool=deps.worker_pool
                )
        except ReservationUnavailable as exc:
            record_reservation_denial(exc.bucket_name, exc.source)
            report_partition_denial(exc)
            return _FlowAdmission(header=header, denied=exc)
        except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
            job_log.warning(
                "dispatch-flow-run-reservation-materialise-failed",
                job_id=str(job.id),
                flow_id=str(job.metadata.get("flow_id")),
                buckets=unknown,
                error_class=type(exc).__name__,
            )
            return _FlowAdmission(
                header=header,
                failure=exc,
                parked_kind="flow-run-reservation-dependency-failure",
            )
    if unknown:
        job_log.warning(
            "dispatch-flow-run-reservation-unknown-bucket",
            job_id=str(job.id),
            flow_id=str(job.metadata.get("flow_id")),
            buckets=unknown,
            remedy="the workflow declares these run-level buckets and the boot "
            "collects them; register the reservation or fix the declaration",
        )
        return _FlowAdmission(
            header=header,
            failure=_UnknownFlowRateLimitError(", ".join(unknown)),
            parked_kind="flow-run-reservation-unknown-bucket",
        )
    return _FlowAdmission(header=header, buckets=tuple(names))


async def _take_run_seats(
    plan: _FlowAdmission,
    rl_registry: RateLimitRegistry | None,
    job: JobRow,
    deps: WorkerDeps,
    *,
    job_log: structlog.stdlib.BoundLogger,
) -> _FlowAdmission:
    """Take the run's seats for one admitted attempt — or report why not.

    Through :func:`taskq.workflows._run_reservations.acquire_run_reservations`,
    never through the denial-retry helper: that helper's local re-probe prices a
    LEASE, and a run seat has none — it would only burn this worker's consumer
    slot against a seat no worker holds and no lease will free.

    Runs after the row's own admission terms have resolved, so an attempt
    refused by one of those fail-closed arms never takes the run's seats.
    """
    from taskq.workflows._run_reservations import acquire_run_reservations
    from taskq.workflows.engine import render_workflow_sql

    header = plan.header
    if not plan.buckets:
        # An unguarded run (and every exempt row) owes no seat. A guarded run on
        # a registry-less worker never gets here — the plan parked it. The plan
        # is returned WHOLE: a denial the plan already proved (its keyed
        # materialisation hit the registry's entry cap) rides through to the
        # gate's park, never dropped — dropping it would admit the node with no
        # seat taken, the unprotected admission this gate exists to prevent.
        return plan
    # The plan resolved these names through this registry, so it exists: a
    # missing one would silently admit the run without its exclusion.
    assert rl_registry is not None
    try:
        buckets = [rl_registry.get_reservation(name) for name in plan.buckets]
    except KeyError as exc:
        # Step-level materialization between plan and take is an interleaving
        # point for idle keyed-entry eviction. Park rather than letting KeyError
        # kill the consumer; the next claim re-materializes the declaration.
        job_log.warning(
            "dispatch-flow-run-reservation-evicted",
            job_id=str(job.id),
            flow_id=str(job.metadata.get("flow_id")),
            buckets=list(plan.buckets),
        )
        return _FlowAdmission(
            header=header,
            failure=exc,
            parked_kind="flow-run-reservation-dependency-failure",
        )
    try:
        await acquire_run_reservations(
            deps.worker_pool,
            render_workflow_sql(deps.settings.schema_name),
            flow_id=JobId(UUID(str(job.metadata["flow_id"]))),
            buckets=buckets,
            acquire_timeout=deps.settings.dispatcher_command_timeout,
        )
    except ReservationUnavailable as exc:
        record_reservation_denial(exc.bucket_name, exc.source)
        report_partition_denial(exc)
        conflict = await _reservation_deadlock_conflict(header, job, deps, exc, job_log=job_log)
        return _FlowAdmission(header=header, buckets=plan.buckets, denied=exc, conflict=conflict)
    except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
        # The store could not complete the acquisition. Never admit on that
        # guess; the claimed row takes the same unavailable park as a failed
        # header read. If the commit's response was lost, the run owns any seats
        # it committed until its ordinary terminal/release doors — no rollback.
        job_log.warning(
            "dispatch-flow-run-reservation-acquire-failed",
            job_id=str(job.id),
            flow_id=str(job.metadata.get("flow_id")),
            buckets=list(plan.buckets),
            error_class=type(exc).__name__,
        )
        return _FlowAdmission(
            header=header,
            buckets=plan.buckets,
            failure=exc,
            parked_kind="flow-run-reservation-dependency-failure",
        )
    return plan


async def _reservation_deadlock_conflict(
    header: "ClaimedFlowHeader | None",
    job: JobRow,
    deps: WorkerDeps,
    denied: ReservationUnavailable,
    *,
    job_log: structlog.stdlib.BoundLogger,
) -> "RunReservationAncestorConflictError | None":
    """The structural self-deadlock verdict for a denied CHILD flow.

    A child that resolves a reservation key from its own input can collide with a
    bucket a live ancestor holds — a collision the spawn-time check cannot see.
    When the ancestor chain is WAITING on this child (unbounded child-join holds)
    and holds every slot of the denied bucket, the seat can never be freed: those
    ancestors can only terminalise after this child finishes. One read-only
    cycle-safe snapshot settles it; anything short of the full proof — a
    fire-and-forget spawn, a bounded or expired wait, a released ancestor, a
    non-ancestor holder — is ordinary contention and returns ``None`` so the
    waiter backs off and runs once capacity frees.

    A top-level flow (no ``parent_flow_id``) and a rate-limit denial cost no
    query at all.
    """
    from taskq.workflows._run_reservations import blocking_ancestor_roots
    from taskq.workflows.api._runner_errors import RunReservationAncestorConflictError
    from taskq.workflows.engine import render_workflow_sql

    if (
        header is None
        or header.parent_flow_id is None
        or denied.source != "reservation"
        or header.root_status != "running"
        or _run_reservation_exempt(job, header)
    ):
        return None
    flow_raw = job.metadata.get("flow_id")
    try:
        ancestors = await blocking_ancestor_roots(
            deps.worker_pool,
            render_workflow_sql(deps.settings.schema_name),
            flow_id=JobId(UUID(str(flow_raw))),
            bucket_name=denied.bucket_name,
            acquire_timeout=deps.settings.dispatcher_command_timeout,
        )
    except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
        # The proof is unavailable, so the denial stays ordinary contention —
        # the waiter backs off rather than failing a run on an unproven guess.
        job_log.warning(
            "dispatch-flow-reservation-deadlock-probe-unavailable",
            job_id=str(job.id),
            flow_id=str(flow_raw),
            bucket=denied.bucket_name,
            error_class=type(exc).__name__,
        )
        return None
    if not ancestors:
        return None
    conflict = RunReservationAncestorConflictError(
        flow_id=flow_raw,
        child_workflow=header.workflow_name or job.actor,
        buckets=(denied.bucket_name,),
        ancestors=ancestors,
    )
    job_log.warning(
        "dispatch-flow-reservation-ancestor-deadlock",
        job_id=str(job.id),
        flow_id=str(flow_raw),
        bucket=denied.bucket_name,
        ancestors=[str(ancestor) for ancestor in ancestors],
        remedy="give the child a disjoint reservation bucket, or spawn it outside the guarded run",
    )
    return conflict


async def _flow_denial(
    header: "ClaimedFlowHeader | None",
    job: JobRow,
    deps: WorkerDeps,
    denied: ReservationUnavailable,
    *,
    job_log: structlog.stdlib.BoundLogger,
) -> _FlowSlotGate:
    """The gate's denial verdict: the denial itself, plus the structural
    deadlock verdict when the denied bucket can never free."""
    conflict = await _reservation_deadlock_conflict(header, job, deps, denied, job_log=job_log)
    return _FlowSlotGate([], None, denied, None, header=header, conflict=conflict)


def _flow_denial_terms(
    gate: _FlowSlotGate, job: JobRow
) -> tuple[timedelta, SnoozeOutcome, DenialReason]:
    """How long a refused claim waits, and WHY it is going back.

    The outcome decides the counters: an admission denial tallies
    ``rate_limit_blocked_count`` and leaves ``snooze_count`` alone, so a row that
    starved for capacity never reads as one that asked to wait. The delay is the
    denial's own kind: a run's seats are held for the run's whole life (no lease
    to price), so they climb the shared reservation denial ladder uncapped; a
    step-level bucket's holder does hold a lease, so the same short growing
    ladder is capped by its ``retry_after`` hint (never past that hint);
    rate-limit and step-level key-capacity denials keep the raw hint;
    a fail-closed park is budget-free backpressure, never a capacity signal.
    """
    from taskq.workflows._run_reservations import run_reservation_backoff

    if gate.denied is not None:
        reason: DenialReason = "capacity"
        if gate.denied.source != "reservation":
            return gate.denied.retry_after, "rate_limit_denied", reason
        if gate.run_reservation_denied:
            return (
                run_reservation_backoff(job.rate_limit_blocked_count),
                "reservation_denied",
                reason,
            )
        if gate.denied.reason == "key_capacity":
            return gate.denied.retry_after, "reservation_denied", reason
        return (
            reservation_denial_backoff(job.rate_limit_blocked_count, cap=gate.denied.retry_after),
            "reservation_denied",
            reason,
        )
    return timedelta(seconds=10), "reservation_denied", "unavailable"


async def _flow_rate_limit_gate(
    rl_registry: RateLimitRegistry | None,
    clock: Clock,
    job: JobRow,
    worker_id: UUID,
    deps: WorkerDeps,
    *,
    job_log: structlog.stdlib.BoundLogger,
) -> _FlowSlotGate:
    """the QUEUE'S RATE LIMIT + the ROW'S own BUCKETS ON the WORKFLOW
    PATH (the one-mechanism law): a workflow row's claim honors the same
    queue rate limits the vanilla actors honor — the queue-cap
    reservation the fleet's dispatch already prepends for vanilla jobs
    (:func:`taskq.worker.dispatch._effective_reservations`) — and the
    row's own admission terms (the metadata the fork/static
    insert stamped, the authoring face's ``rate_limits=``), acquired in
    one call (the and-composition: the registry acquires reservations
    then rate limits, rollback on any denial) from the same registry the
    vanilla pre-flight reads (passed in — the caller's loop-scope read,
    the vanilla read's own pattern), through the same acquire helper
    (the denial-retry budget included). one mechanism, not a second one.

    A denial HOLDS the STEP'S CLAIM —
    the row is snoozed back to the pending pool by the caller (the
    worker is not parked; the consumer loop moves on) and the
    acquired-empty result tells the intercept to release the claim. The
    deny is observable (``record_ratelimit_denial`` — the vanilla
    denials counter, the postgres backend label). A registry/store
    dependency failure is the fail-closed denial (the vanilla
    pre-flight's own shape: an outage is not a job outcome; the snooze
    is budget-free). So is an UNKNOWN bucket name (the fail-closed arm —
    the row parks, the WARNING names it; never admitted unprotected).

    The gate is a DAMPER at the intercept only where the vanilla damper
    cannot see: the dispatch SQL's headroom fold reads
    ``reservation_slots.job_id → jobs.actor`` regardless of row kind, so
    a workflow row's held slot damps the fleet's next claim round the
    same way a vanilla row's does.

    It is also the RUN's admission: a node of a ``run_reservations`` run takes
    its run's seats HERE, through :func:`_take_run_seats` and before the
    step-level composition, once :func:`_run_reservation_plan` has resolved the
    row's terms (one primary-key header read that the execution door then
    reuses). The seats are taken LAST of the admission decisions and released by
    nobody here: a node the gate refuses never holds its run's exclusion, and a
    node that runs keeps it for the run. A ``None`` registry (the worker's scope
    never resolved one) is the no-CAPS fleet for step-level buckets — the vanilla
    path's own shape — but a GUARDED run on one parks fail-closed: an exclusion
    this worker cannot take is never an exclusion it may skip."""
    admission = await _run_reservation_plan(rl_registry, job, deps, job_log=job_log)
    header = admission.header
    if admission.failure is not None:
        return _FlowSlotGate(
            [],
            None,
            None,
            admission.failure,
            parked_kind=admission.parked_kind,
            header=header,
        )
    # A step never re-acquires a bucket its own run owns (the compile refuses the
    # overlap at authoring time; this drops the row-shaped residue of a
    # hand-crafted stamp instead of deadlocking on it).
    run_buckets: frozenset[str] = frozenset(admission.buckets)
    if rl_registry is None:
        # no registry — no step-level caps anywhere to honour
        return _FlowSlotGate([], None, None, None, header=header)
    # the names the fork/static insert stamped. A non-list or non-str entry is
    # the hand-crafted row's shape — the same fail-closed arm (the metadata
    # lies, the row parks).
    names_raw = _str_list_metadata(job.metadata, "rate_limits")
    if names_raw is None:
        # the same fail-closed arm — the row parks.
        job_log.warning(
            "dispatch-flow-rate-limit-metadata-malformed",
            job_id=str(job.id),
            queue=job.queue,
        )
        return _FlowSlotGate(
            [],
            None,
            None,
            _UnknownFlowRateLimitError(str(job.id)),
            parked_kind="flow-rate-limit-metadata-malformed",
            header=header,
        )
    names = names_raw
    # the reservation names the fork/static insert stamped beside
    # ``rate_limits`` — the claim path resolves them through this registry (the
    # instances live there — registered at boot from
    # ``collect_workflow_reservations`` with the rebind) and acquires them in
    # the same composition. The same metadata walk (the jsonb boundary), the
    # same fail-closed arms.
    res_raw = _str_list_metadata(job.metadata, "reservations")
    if res_raw is None:
        job_log.warning(
            "dispatch-flow-reservation-metadata-malformed",
            job_id=str(job.id),
            queue=job.queue,
        )
        return _FlowSlotGate(
            [],
            None,
            None,
            _UnknownFlowRateLimitError(str(job.id)),
            parked_kind="flow-reservation-metadata-malformed",
            header=header,
        )
    res_names = [name for name in res_raw if name not in run_buckets]
    if admission.denied is not None:
        # Run-level keyed materialization already denied on the registry entry
        # cap; step-level metadata shape has passed fail-closed validation, so
        # return the run-reservation denial directly without redundant step-level
        # materialization work.
        return _FlowSlotGate(
            [],
            None,
            admission.denied,
            None,
            header=header,
            run_reservation_denied=True,
        )
    # a name this registry does not carry directly may be a fork-stamped keyed
    # concrete name ("base:key") — it resolves back through the boot's
    # collected keyed decls and the concrete bucket materializes on first claim
    # (the same lazy registration, cap and idle-eviction bound the vanilla
    # keyed acquire runs). The materialization's own denial (the entry cap's
    # raise after the opportunistic eviction) is the denial verdict here — the
    # budget-free park the settings doc promises, the same shape the acquire's
    # own denial takes below; a raise out of the gate would kill the worker's
    # loop and strand the claimed row. A name no declared ref claims stays
    # unknown — the fail-closed arm below owns it.
    keyed_unknown = [n for n in names if not rl_registry.has_rate_limit(n)]
    if keyed_unknown:
        try:
            keyed_unknown = await rl_registry.materialize_keyed_rate_limits(
                keyed_unknown, settings=deps.settings, pg_pool=deps.worker_pool
            )
        except ReservationUnavailable as exc:
            record_ratelimit_denial("postgres")
            return await _flow_denial(header, job, deps, exc, job_log=job_log)
    keyed_res_unknown = [n for n in res_names if not rl_registry.has_reservation(n)]
    if keyed_res_unknown:
        try:
            keyed_res_unknown = await rl_registry.materialize_keyed_reservations(
                keyed_res_unknown, settings=deps.settings, pg_pool=deps.worker_pool
            )
        except ReservationUnavailable as exc:
            record_ratelimit_denial("postgres")
            # Keyed materialization denies on the registry's entry cap, whose
            # exception names the ref's BASE, not a concrete bucket denied by
            # the store. That is not evidence for the ancestor bucket probe.
            return _FlowSlotGate([], None, exc, None, header=header)
        except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
            record_ratelimit_denial("postgres")
            return _FlowSlotGate(
                [],
                None,
                None,
                exc,
                parked_kind="flow-rate-limit-dependency-failure",
                header=header,
            )
    unknown = keyed_unknown
    if unknown:
        # the row names a bucket this worker's registry does not carry —
        # admitting it unprotected is the lie the authoring face exists to
        # refuse. Park budget-free, loud.
        job_log.warning(
            "dispatch-flow-rate-limit-unknown-bucket",
            job_id=str(job.id),
            queue=job.queue,
            buckets=unknown,
            remedy="the boot's collection pass warns on the declaration; "
            "register the bucket or fix the name",
        )
        return _FlowSlotGate(
            [],
            None,
            None,
            _UnknownFlowRateLimitError(", ".join(unknown)),
            parked_kind="flow-rate-limit-unknown-bucket",
            header=header,
        )
    unknown_res = keyed_res_unknown
    if unknown_res:
        # a strict cap this worker cannot resolve is the admitted-never-limited
        # lie's own shape — park budget-free, loud (the boot's collection pass
        # warns on the declaration; this is the defense in depth).
        job_log.warning(
            "dispatch-flow-reservation-unknown-bucket",
            job_id=str(job.id),
            queue=job.queue,
            reservations=unknown_res,
            remedy="the boot's collection pass registers the declared "
            "instances; register the reservation or fix the name",
        )
        return _FlowSlotGate(
            [],
            None,
            None,
            _UnknownFlowRateLimitError(", ".join(unknown_res)),
            parked_kind="flow-reservation-unknown-bucket",
            header=header,
        )
    # The row's own admission terms have resolved: take the run's seats NOW,
    # after every fail-closed arm, so a permanently parked node never holds its
    # run's exclusion merely because its metadata is corrupt. From here on the
    # seats are the run's: a step-level denial below must not release them.
    admission = await _take_run_seats(admission, rl_registry, job, deps, job_log=job_log)
    if admission.failure is not None:
        return _FlowSlotGate(
            [],
            None,
            None,
            admission.failure,
            parked_kind=admission.parked_kind,
            header=header,
        )
    if admission.conflict is not None:
        # A provable structural deadlock: admitted-not, snoozed-not — the caller
        # fails the node deterministically (see ``_FlowAdmission``).
        return _FlowSlotGate([], None, None, None, header=header, conflict=admission.conflict)
    if admission.denied is not None:
        return _FlowSlotGate(
            [],
            None,
            admission.denied,
            None,
            header=header,
            run_reservation_denied=True,
        )
    # The cap binds the queue the claim was ROUTED through, not the historical
    # label a re-pended row may still carry (the moved-actor tail): the same
    # resolution the vanilla admission gate makes. Everything else here — the
    # denial write, the logs, the snooze — keeps the label.
    admission_queue = job.claimed_routing_queue or job.queue
    queue_cap = queue_concurrency_reservation_name(admission_queue)
    capped = rl_registry.has_reservation(queue_cap)
    # The queue's per-partition budget, resolved from its live policy with no
    # query and no payload: the ref carries the claimed row's own fairness key.
    # It counts in the emptiness check below, so a partition-only capped queue
    # never bypasses admission just because nobody declared a bucket.
    partition_ref = rl_registry.partition_admission_ref(
        admission_queue, job.fairness_key, lease=timedelta(seconds=deps.settings.lock_lease)
    )
    warn_queue_partition_footguns(rl_registry, admission_queue, job.fairness_key)
    if not capped and partition_ref is None and not names and not res_names:
        # the common case: no caps anywhere
        return _FlowSlotGate([], None, None, None, header=header)
    try:
        acquired = await _acquire_for_actor_with_denial_retry(
            rl_registry,
            rate_limits=names,
            reservations=[
                *([queue_cap] if capped else []),
                *([partition_ref] if partition_ref is not None else []),
                *res_names,
            ],
            job_id=job.id,
            worker_id=worker_id,
            payload=None,  # plain names only — no keyed resolution on this path
            redis_client=None,
            pg_pool=deps.worker_pool,
            clock=clock,
            settings=deps.settings,
            job_log=job_log,
            deps=deps,
            wait_for_release=_wait_for_bucket_release,
        )
    except ReservationUnavailable as exc:
        record_ratelimit_denial("postgres")
        report_partition_denial(exc)
        return await _flow_denial(header, job, deps, exc, job_log=job_log)
    except _RATE_LIMIT_DEPENDENCY_EXCEPTIONS as exc:
        record_ratelimit_denial("postgres")
        return _FlowSlotGate(
            [],
            None,
            None,
            exc,
            parked_kind="flow-rate-limit-dependency-failure",
            header=header,
        )
    return _FlowSlotGate(acquired, rl_registry, None, None, header=header)


async def _snooze_flow_denial(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    deps: WorkerDeps,
    gate: _FlowSlotGate,
) -> None:
    """Park a refused claim back on the pending pool, marked with its own arm.

    No assert, no disown: the row goes back budget-free, the denial's class rides
    its counters (a capacity starvation must not read as an actor-requested
    snooze) and the arm's mark rides its metadata, so an operator reading the row
    sees which arm parked it and why. An operator-cancelled row terminalises
    ``cancelled`` instead of stranding (see ``_release_unstarted_claim``); a
    disown here would churn instead — the heartbeat stops renewing, the reclaim
    hands the row back, the re-claim re-denies, at lease cadence forever.

    The refusal's own terms are :func:`_flow_denial_terms`'.
    """
    delay, outcome, denial_reason = _flow_denial_terms(gate, job)
    if gate.denied is not None:
        _consumer_log.info(
            "dispatch-flow-rate-limit-denied",
            job_id=str(job.id),
            queue=job.queue,
            bucket=gate.denied.bucket_name,
            retry_after_s=delay.total_seconds(),
            outcome=outcome,
            denial_reason=denial_reason,
        )
    else:
        # the limiter's store could not answer — an outage is not a job
        # outcome; the snooze is budget-free, the warning names the
        # unavailability, and the denial is counted (an operator scaling
        # capacity on denial counts must not chase an outage).
        record_ratelimit_denial("postgres")
        _consumer_log.warning(
            "dispatch-flow-rate-limit-dependency-failure",
            job_id=str(job.id),
            queue=job.queue,
            error_class=type(gate.dependency_failure).__name__,
            parked_kind=gate.parked_kind,
        )
    await _release_unstarted_claim(
        backend,
        job,
        worker_id,
        deps,
        event_prefix="dispatch-flow-rate-limit",
        snooze_for=delay,
        # the release_reason names the arm's kind and the denied bucket's own
        # name rides beside it — a reservation denial's row names the
        # reservation.
        metadata_update=_flow_denial_snooze_metadata(gate.denied, parked_kind=gate.parked_kind),
        workflow_cancel=True,
        outcome=outcome,
        denial_reason=denial_reason,
    )


async def _terminalize_flow_operator_claim(
    deps: WorkerDeps,
    worker_id: UUID,
    job: JobRow,
    *,
    failure_event: str,
) -> WorkflowCancelVerdict | None:
    """Write the workflow's fenced operator verdict without losing cancellation."""
    try:
        return await shield_with_retrieval(
            terminalize_workflow_operator_cancel(
                deps,
                worker_id,
                job_id=job.id,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            )
        )
    except Exception as exc:  # Why: the cancellation this handler owns is the real signal and must survive; the terminal's failure is logged with its cause, and the cancel ladder's later workflow-aware write is the retry that owns it.
        _consumer_log.warning(
            failure_event,
            job_id=str(job.id),
            actor=job.actor,
            error_type=type(exc).__name__,
            stage=settlement_stage_of(exc) or "terminalize_workflow_operator_cancel",
            acquire_timeout_s=deps.settings.dispatcher_command_timeout,
            error=safe_str(exc),
        )
        return None


async def _cancel_fenced_unstarted_flow(
    deps: WorkerDeps, worker_id: UUID, job: JobRow
) -> Literal["cancelled", "noop", "failed", "not_workflow"]:
    """Settle an operator-cancelled workflow row that never registered.

    Returns ``"not_workflow"`` when the seam refuses the row as a workflow
    node: the dispatch intercept enters on ``metadata.flow_id`` alone, and a
    vanilla row may carry a user ``flow_id`` with no ``step_key``. The
    release's own generic cancel fall-through owns that row, so this door
    hands it back rather than reporting a noop nothing wrote.
    """
    verdict = await _terminalize_flow_operator_claim(
        deps, worker_id, job, failure_event="unstarted-flow-cancel-failed"
    )
    if verdict is None:
        _disown_job(deps.disowned_jobs, job)
        return "failed"
    if verdict is WorkflowCancelVerdict.NOT_WORKFLOW:
        return "not_workflow"
    match verdict:
        case WorkflowCancelVerdict.APPLIED:
            return "cancelled"
        case WorkflowCancelVerdict.FENCED:
            return "noop"
        case _ as unreachable:
            # A member added to the closed enum without a routing decision is
            # a compile-time error here, never a silent no-op write.
            assert_never(unreachable)


async def _terminalize_generic_claim(
    deps: WorkerDeps, backend: Backend, job: JobRow, worker_id: UUID
) -> bool | None:
    """Write the generic claim-fenced ``mark_cancelled`` for a claimed row.

    The fallback every workflow door takes when the seam answers
    ``WorkflowCancelVerdict.NOT_WORKFLOW``: the dispatch intercept enters on
    ``metadata.flow_id`` alone, so a vanilla row may carry a user flow id with
    no ``step_key`` and the generic terminal is its writer. Same contract as
    the vanilla cancel arms: one fenced write, bounded retry, an infra failure
    logged with its cause and the row disowned to the lease reclaim, and a
    cancellation disowned before it propagates.

    Returns whether this call terminalised the row, ``None`` when the write
    failed and the row was disowned.
    """
    try:
        ack = cancelled_ack_recovery(backend, job)
        row = await _terminal_write_with_retry(
            lambda: backend.mark_cancelled(
                job.id,
                worker_id,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            ),
            log=_consumer_log,
            job=job,
            write_name="mark_cancelled",
            is_fence_miss=ack.is_fence_miss,
            recover_committed=ack.recover_committed,
        )
        # The backend answers with the row the write produced or ``None``
        # when fenced; this door's callers need only the applied bit, so
        # the row folds to True/False and ``None`` stays reserved for the
        # failed-and-disowned arms below.
        return row is not None
    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
        _log_terminal_write_failed(_consumer_log, job, None, infra_exc)
        _disown_job(deps.disowned_jobs, job)
        return None
    except asyncio.CancelledError:
        _disown_job(deps.disowned_jobs, job)
        raise


async def _release_unstarted_claim_write(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    deps: WorkerDeps,
    *,
    event_prefix: str,
    snooze_for: timedelta,
    metadata_update: dict[str, object],
    cancel_fallback: (
        Callable[[], Awaitable[Literal["cancelled", "noop", "failed", "not_workflow"]]] | None
    ) = None,
    outcome: SnoozeOutcome = "snoozed",
    denial_reason: DenialReason = "capacity",
) -> UnstartedReleaseOutcome | None:
    """Hand a claimed-but-never-started row back, terminalising a cancel.

    The pre-dispatch release shared by every arm above that claims a row and
    then declines to run its body (a denied rate limit, a corrupt workflow
    root, an unresolvable workflow body, an unregistered actor). No registry
    entry exists on this path, so the cancel ladder cannot reach the row:
    the release write is its only writer.

    ``mark_snoozed`` fences on ``cancel_phase = 0``, so an operator-cancelled
    row no-ops it - and returning on that noop stranded the row ``running``
    under this worker's lock with no writer at all (the ladder's unheld walk
    later abandons it as ``failed``, or the worker shuts down first). A noop
    therefore falls through to the fenced ``mark_cancelled`` the consumer's
    other cancellation arms use by default: an operator's row terminalises
    ``cancelled`` now (and publishes the terminal transition), while a row
    that really moved no-ops the fence. ``cancel_fallback`` substitutes the
    workflow engine's fenced terminal where the row's protocol requires it;
    a fallback that answers ``"not_workflow"`` (the row is not a workflow
    node after all) falls through to that same generic terminal.

    Returns the snooze outcome (``"cancelled"`` when the fall-through
    terminalised the row, ``None`` when a write failed and the row was
    disowned), so a caller with an arm-specific log line for one of the
    outcomes can still speak it. The failure events are the literals
    ``unstarted-claim-release-failed`` / ``unstarted-claim-cancel-failed``
    (with their ``kind`` and ``error_class`` taxonomy), and the arm's own
    ``{event_prefix}-release-noop`` DEBUG line names the fence miss.

    The caller owns this whole sequence through cancellation
    (:func:`taskq._shield.shield_until_complete`); neither write is detached
    from the pool it needs.
    """
    return await _release_unstarted_row(
        backend,
        job,
        worker_id,
        event_prefix=event_prefix,
        snooze_for=snooze_for,
        metadata_update=metadata_update,
        log=_consumer_log,
        redis_client=deps.redis_client,
        settings=deps.settings,
        progress_buffers=deps.progress_buffers,
        disowned_jobs=deps.disowned_jobs,
        release_failed_event="unstarted-claim-release-failed",
        cancel_failed_event="unstarted-claim-cancel-failed",
        noop_event=f"{event_prefix}-release-noop",
        noop_kind=f"{event_prefix.replace('-', '_')}_release_noop",
        released_event=None,
        released_kind=None,
        cancel_fallback=cancel_fallback,
        outcome=outcome,
        denial_reason=denial_reason,
    )


async def _release_unstarted_claim(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    deps: WorkerDeps,
    *,
    event_prefix: str,
    snooze_for: timedelta,
    metadata_update: dict[str, object],
    workflow_cancel: bool = False,
    outcome: SnoozeOutcome = "snoozed",
    denial_reason: DenialReason = "capacity",
) -> UnstartedReleaseOutcome | None:
    """Keep the complete release-and-cancel sequence owned through teardown.

    The row has no registry entry yet, so this release is its only writer,
    and the pool it writes through is closed by the deps teardown that runs
    after the consumer loop is gone. The sequence is therefore finished
    before the loop's cancellation is re-raised, never detached from the
    resource it still needs.
    """
    return await shield_until_complete(
        _release_unstarted_claim_write(
            backend,
            job,
            worker_id,
            deps,
            event_prefix=event_prefix,
            snooze_for=snooze_for,
            metadata_update=metadata_update,
            cancel_fallback=(
                (lambda: _cancel_fenced_unstarted_flow(deps, worker_id, job))
                if workflow_cancel
                else None
            ),
            outcome=outcome,
            denial_reason=denial_reason,
        )
    )


async def _release_flow_shutdown_claim(
    *,
    backend: Backend,
    deps: WorkerDeps,
    job: JobRow,
    worker_id: UUID,
    ctx: JobContext[BaseModel],
) -> None:
    """Release a shutdown-cancelled workflow claim back to the fleet.

    The workflow node's SHUTDOWN disposition: the attempt is interrupted, not
    judged. ``mark_interrupted`` is the same claim-epoch-scoped release the
    vanilla consumer's arm writes — the spent attempt stands, ``interrupt_count``
    bumps, the lock columns clear, and the row lands back ``pending`` — and,
    because it writes no ``wf_step_ledger`` row, the workflow retry ladder's
    budget, the ``chain_source``'s logical attempt and the loop's iteration
    ledger are all untouched: the reclaim resumes from the flow's documented
    checkpoint. A successful SHUTDOWN release records no operator terminal.

    The hold is earned the vanilla way (``_interrupted_actor_hold``): a body
    that has provably unwound releases immediately; one still unwinding inside
    the deadline enforcement's detached task holds the row until this process
    is gone, so no peer touches what may still write.

    ``mark_interrupted``'s ``cancel_phase = 0`` fence is the operator's win: a
    ``"noop"`` there means an operator cancel (or a reclaim) reached the row
    first, so the row — not this attempt — is the arbiter, and the operator's
    own workflow-aware terminal is written instead. An unconfirmed write is
    disowned; a row still running then has the same lease-expiry backstop as
    every terminal write's infra failure.
    """
    hold = await _interrupted_actor_hold(ctx, deps=deps, settings=deps.settings)
    ack = interrupted_ack_recovery(backend, job)
    try:
        outcome = await _terminal_write_with_retry(
            lambda: backend.mark_interrupted(
                job.id,
                worker_id,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
                hold=hold,
            ),
            log=_consumer_log,
            job=job,
            write_name="mark_interrupted",
            is_fence_miss=ack.is_fence_miss,
            recover_committed=ack.recover_committed,
        )
    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
        # Best-effort, exactly like the vanilla release arm: the row stays
        # running and disowned, and lock-lease expiry reclaims it. The
        # CancelledError this handler already owns keeps propagating.
        _log_terminal_write_failed(_consumer_log, job, None, infra_exc)
        _disown_job(deps.disowned_jobs, job)
        return
    except asyncio.CancelledError:
        _disown_job(deps.disowned_jobs, job)
        raise
    if outcome != "noop":
        _consumer_log.info(
            "flow-shutdown-released",
            job_id=str(job.id),
            actor=job.actor,
            outcome=outcome,
            hold_seconds=hold.total_seconds(),
        )
        return
    # The fence declined. The row is the arbiter of what happened: an operator
    # cancel landed on it first (the operator's verdict wins), the RELEASING
    # phase already released it while this arm waited for its unwound body, or
    # a peer re-claimed it. Route to the workflow-aware cancelled terminal —
    # it re-checks the row's owner and status, so a row that moved (or is
    # already re-pended) refuses and nothing is written.
    verdict = await _terminalize_flow_operator_claim(
        deps, worker_id, job, failure_event="flow-shutdown-cancel-terminal-failed"
    )
    if verdict is not None:
        _consumer_log.info(
            "flow-shutdown-release-fenced",
            job_id=str(job.id),
            actor=job.actor,
            verdict=verdict.value,
        )
    if verdict is WorkflowCancelVerdict.NOT_WORKFLOW:
        # The row is not a workflow node at all, so the seam wrote nothing:
        # the generic fenced terminal is the writer this release displaced.
        await _terminalize_generic_claim(deps, backend, job, worker_id)


async def _dispatch_flow_job(
    *,
    deps: WorkerDeps,
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    enqueuer: SubJobEnqueuer,
    flow_seam: ModuleType,
    flow_slot: "tuple[list[AcquiredResource], RateLimitRegistry] | None" = None,
    header: "ClaimedFlowHeader | None" = None,
    admission_refusal: Exception | None = None,
) -> str:
    """one claimed workflow row's execution through the workflow
    machinery (the intercept's engine room).

    The same discipline the vanilla path keeps: the attempt runs in a
    per-job CHILD task, and the child is what ``active_jobs`` registers
    (so the cancel ladder's escalation scopes to the job, the loop
    survives, and the lost-claim reconcile sees the registry entry for
    as long as the body runs); the outcome is the execution tail's own
    label; the consumption metric records with the vanilla path's
    vocabulary.

    *backend* carries the claim's non-terminal release writes; *deps* the
    shutdown observables the same dispositions route on.

    *flow_slot* is the QUEUE'S RATE-LIMIT SLOT the intercept acquired
    (the one-mechanism law: the same queue-cap reservation the vanilla
    path prepends). Released once on every exit path — a HELD outcome
    releases too (the wait is not occupancy), and a cancelled, laddered or
    shutdown-handed-back attempt never leaks the slot. It is the ONLY seat
    released here: the run's ``run_reservations`` seats outlive this node (they
    belong to the run until its root terminalises), so this door must never
    release them.

    *header* is the attempt's admission header, read once by the gate that
    admitted it; *admission_refusal* is the structural deadlock that gate proved
    (``None`` otherwise), which the execution door settles as this node's
    deterministic terminal instead of running a body that can never be admitted.
    """
    flow_execute = flow_seam.execute_flow_job

    async def _release_slot() -> None:
        if flow_slot is None:
            return
        acquired_slot, slot_registry = flow_slot
        # A credential reload can swap ``deps.worker_pool`` and close the pool
        # this step was admitted on while its body still runs; the body's own
        # claim held that pool, this release is a separate round trip and must
        # use the live one, held under the reload gate so the drain cannot
        # close it mid-statement.
        async with _claim_live_worker_pool(deps, None) as release_pool:
            await slot_registry.release_for_actor(acquired_slot, pg_pool=release_pool)

    _shutdown_started = getattr(deps, "shutdown_started_at", None)
    if isinstance(_shutdown_started, float):
        # The take-to-register shutdown seam (the vanilla consumer's own):
        # the row was claimed before this door got here, and the shutdown
        # ladder only cancels and releases REGISTERED entries, so a body
        # started now would run past the drain or die unattended. Hand the
        # fresh claim back budget-free instead — a release that never
        # reached a body, so the workflow retry ladder is untouched.
        try:
            released = await _release_unstarted_claim(
                backend,
                job,
                worker_id,
                deps,
                event_prefix="dispatch-flow-shutdown",
                snooze_for=timedelta(seconds=10),
                metadata_update={"released_reason": "shutdown"},
                workflow_cancel=True,
                outcome="released",
            )
        finally:
            await shield_until_complete(_release_slot())
        if released == "failed":
            _consumer_log.warning(
                "dispatch-flow-shutdown-release-deadline-exceeded",
                job_id=str(job.id),
                actor=job.actor,
            )
            return "failed"
        if released == "cancelled":
            return "cancelled"
        if released == "scheduled":
            return "scheduled"
        return "noop"

    lineage = resolve_job_lineage(job)
    ctx: JobContext[BaseModel] = JobContext(
        job_id=job.id,
        actor=job.actor,
        queue=job.queue,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
        worker_id=worker_id,
        payload=cast(
            BaseModel, job.payload
        ),  # Why: the flow row's payload is the engine's own envelope dict, never the actor model — the generic's runtime face is the raw carrier.
        jobs=enqueuer,
        log=_consumer_log.bind(job_id=str(job.id), actor=job.actor, queue=job.queue),
        parent_id=job.parent_id,
        root_job_id=lineage.root_job_id,
        _decision_sink=as_decision_sink(backend),
    )

    async def _run() -> "FlowExecution":
        # Workflow steps use the concurrency-sized worker pool, never the
        # 4-connection dispatcher pool. They need no session state, so the
        # pooled role's topology selects the SQL render. The reload gate holds
        # the admitted pool until the claim unwinds; like vanilla jobs, steps
        # do not inherit the dispatcher pool's client-side command timeout.
        async with deps.reload_gate.claim(deps.worker_pool) as claim_pool:
            return await flow_execute(
                pool=claim_pool,
                schema=deps.settings.schema_name,
                worker_id=JobId(worker_id),
                job=job,
                default_start_to_close=deps.settings.default_start_to_close,
                cancel_state=ctx,
                acquire_timeout=deps.settings.dispatcher_command_timeout,
                on_node_classification=_classify_node,
                prefer_sql=role_reaches_pooler(deps.settings, direct_role=False),
                header=header,
                admission_refusal=admission_refusal,
                # The worker's claim lease: a body's caller-owned emit
                # re-stamps the source's lease with it when the caller's own
                # transaction commits a page.
                lock_lease=timedelta(seconds=deps.settings.lock_lease),
            )

    from taskq.worker.cancel import apply_node_classification

    classification: list[bool] = []

    def _classify_node(is_workflow_node: bool) -> None:
        classification.append(is_workflow_node)
        current = deps.active_jobs.get(job.id)
        if current is not None and current.ctx is ctx:
            apply_node_classification(current, is_workflow_node=is_workflow_node)

    task = asyncio.create_task(_run(), name=f"flow-attempt:{job.id}")
    entry = None
    try:
        try:
            entry = await deps.active_jobs.register(
                job.id,
                task,
                ctx,
                workflow_claim=True,
                # The execution door must prove this is a real node before
                # the poll may consume metadata.wf_cancel: the intercept also
                # admits vanilla rows with a coincidental user flow_id.
                operator_record_claim=False,
                routing_queue=job.claimed_routing_queue or job.queue,
            )
            if classification:
                apply_node_classification(entry, is_workflow_node=classification[-1])
        except BaseException:
            # The take-to-register WINDOW GUARD: a cancellation delivered while
            # the registration awaited would leave the child unattended and the
            # slot unreleased. Cancel and settle the child first. There is no
            # registry entry for the ordinary arm below, and execute_flow_job
            # writes only OPERATOR cancellations, so this frame owns the
            # shutdown release itself before re-raising the registration's
            # failure.
            task.cancel()
            # The child's unwind outcome (a cancellation) is not the failure
            # that ended this attempt; the bare raise below propagates it.
            with contextlib.suppress(BaseException):
                await task
            if deps.shutdown_phase is not ShutdownPhase.NONE:
                ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the door stamps its own context when the orchestration's teardown cancellation arrived before registration.
                await _release_flow_shutdown_claim(
                    backend=backend,
                    deps=deps,
                    job=job,
                    worker_id=worker_id,
                    ctx=ctx,
                )
            raise
        if not task.done() and isinstance(getattr(deps, "shutdown_started_at", None), float):
            # The child was created before registration and could run while
            # that await was suspended. If shutdown began in the interval, a
            # successful late registration must not let it run past the drain:
            # the orchestration's stamping pass missed this entry, so stamp
            # and cancel it here; the ordinary arm below owns the disposition.
            if entry.cancel_origin is CancelOrigin.NONE:
                entry.cancel_origin = CancelOrigin.SHUTDOWN
                ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the door completes the shutdown stamp for an entry the orchestration's pass could not see.
            ctx.cancel_event.set()
            task.cancel()
        try:
            execution = await task
        except asyncio.CancelledError:
            # Route by who was cancelled (the vanilla dispatch's own split):
            # this helper's caller cancelling (a shutdown signal's loop
            # teardown) re-raises — the loop dies with its job. The child
            # alone being cancelled (an operator cancel's phase-2 escalation,
            # or a force-cancel) is absorbed after the live origin's
            # disposition: OPERATOR terminalises through the workflow engine,
            # and SHUTDOWN releases the claim. A cancellation with NO origin
            # outside a shutdown (the stamping pass never saw it and no phase
            # is running) releases nothing here: the row stays running and
            # locked until lease expiry, which is the reclaim backstop — this
            # frame writes no interrupted-attempt release for it.
            entry_origin = entry.cancel_origin
            if entry_origin is CancelOrigin.NONE and deps.shutdown_phase is not ShutdownPhase.NONE:
                # A registration that landed after the shutdown's stamping
                # pass is torn down by the orchestration's own delivery with
                # no origin recorded — and while the orchestration runs it is
                # the only canceler that could be driving this task. Stamp the
                # interruption so the routing below releases the attempt back
                # to the fleet instead of treating it as an operator's. The
                # row stays the final arbiter: an operator cancel already on it
                # fences the release and keeps the operator's verdict.
                entry_origin = CancelOrigin.SHUTDOWN
                entry.cancel_origin = CancelOrigin.SHUTDOWN
                ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the door is the designated writer of its own context's origin stamp when it completes the orchestration's missed stamp (set alongside the registry entry's, per the field's contract).
            if entry_origin is CancelOrigin.SHUTDOWN:
                # The node row's disposition is the SHUTDOWN channel's: a
                # claim-epoch-scoped interruption back to the fleet, never a
                # terminal. OPERATOR takes the sibling arm below.
                await _release_flow_shutdown_claim(
                    backend=backend,
                    deps=deps,
                    job=job,
                    worker_id=worker_id,
                    ctx=ctx,
                )
            elif entry_origin is CancelOrigin.OPERATOR:
                # Usually execute_flow_job has already written this verdict.
                # The door repeats the fenced write because cancellation can
                # land during the child's initial pool acquisition / row read,
                # before that function's own CancelledError handler exists.
                verdict = await _terminalize_flow_operator_claim(
                    deps, worker_id, job, failure_event="flow-operator-cancel-terminal-failed"
                )
                if verdict is WorkflowCancelVerdict.NOT_WORKFLOW:
                    # The seam refused the row as a workflow node (a vanilla row
                    # carrying a user flow id): the generic terminal is the
                    # writer that keeps the operator's cancel from being lost.
                    await _terminalize_generic_claim(deps, backend, job, worker_id)
            current = asyncio.current_task()
            if (
                (current is not None and current.cancelling() > 0)
                or deps.producer_stop_event.is_set()
                or deps.shutdown_phase is not ShutdownPhase.NONE
            ):
                raise
            _consumer_log.info(
                "flow-force-cancelled-slot-continues",
                job_id=str(job.id),
                actor=job.actor,
            )
            return "cancelled"
    finally:

        async def _cleanup() -> None:
            try:
                if entry is not None:
                    await deps.active_jobs.deregister(job.id, entry)
            finally:
                # The flow attempt is over — succeeded, laddered, held (the
                # wait is not occupancy), cancelled — the queue's capacity is
                # back before this worker claims again, even if deregistration
                # itself fails.
                await _release_slot()

        # A second cancel (the loop's teardown racing shutdown forcing) must
        # not interrupt this attempt's only registry/slot cleanup.
        await shield_until_complete(_cleanup())
    consumed = _FLOW_OUTCOME_TO_CONSUMED.get(execution.outcome)
    if consumed is not None:
        record_consumed_message(job.actor, job.queue, outcome=consumed)
    _consumer_log.info(
        "flow-step-executed",
        job_id=str(job.id),
        actor=job.actor,
        queue=job.queue,
        # the dispatch decode drops the workflow's step identity (the vanilla
        # JobRow has no fields for it), so the metadata read here was always
        # empty — the door's bounded read is where the truth is, and the record
        # carries it back.
        step_key=execution.step_key,
        workflow=execution.workflow_name,
        flow_id=execution.flow_id,
        outcome=execution.outcome,
    )
    return execution.outcome


class _ConsumerTakeWaiter:
    """Loop-scoped take race shared by both consumer loops.

    The two stop-event waiter tasks are allocated once on enter and reused for
    every take, so a take with an item already queued allocates no task and an
    idle take allocates only its queue-get task. Exiting the context cancels
    and reaps the stop waiters on every path, and each take cancels and reaps
    its queue-get task when a stop wins or the loop is cancelled.
    """

    def __init__(
        self,
        local_queue: asyncio.Queue[JobRow],
        shutdown_event: asyncio.Event,
        producer_stop_event: asyncio.Event,
    ) -> None:
        self._local_queue = local_queue
        self._shutdown_event = shutdown_event
        self._producer_stop_event = producer_stop_event
        self._shutdown_wait: asyncio.Task[bool] | None = None
        self._producer_stop_wait: asyncio.Task[bool] | None = None

    async def __aenter__(self) -> "_ConsumerTakeWaiter":
        self._shutdown_wait = asyncio.create_task(self._shutdown_event.wait())
        self._producer_stop_wait = asyncio.create_task(self._producer_stop_event.wait())
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        waiters = [
            task for task in (self._shutdown_wait, self._producer_stop_wait) if task is not None
        ]
        await cancel_and_reap_tasks(waiters)

    async def take(self) -> JobRow | None:
        """Return the next job, or ``None`` when a stop signal ends the loop.

        A taken job is returned even when ``shutdown_event`` won the same
        turn, so the loop dispatches it before its next stop check. When
        ``producer_stop_event`` is set, including on a same-turn both-done
        race, the taken row belongs to the drain hand-back instead.
        """
        if self._shutdown_event.is_set() or self._producer_stop_event.is_set():
            return None
        # Yield one scheduler turn before taking: the task-based race this
        # replaces always suspended here, so same-turn queue and stop completions
        # keep their both-done classification instead of bypassing the race.
        await asyncio.sleep(0)
        try:
            job = self._local_queue.get_nowait()
        except asyncio.QueueEmpty:
            if self._shutdown_event.is_set() or self._producer_stop_event.is_set():
                return None
        else:
            # A shutdown-only both-done turn still dispatches the row it took;
            # producer-stop instead leaves the taken row to the drain hand-back.
            if self._producer_stop_event.is_set():
                return None
            return job
        assert self._shutdown_wait is not None
        assert self._producer_stop_wait is not None
        q_get: asyncio.Task[JobRow] = asyncio.create_task(self._local_queue.get())
        try:
            done, _pending = await asyncio.wait(
                [q_get, self._shutdown_wait, self._producer_stop_wait],
                return_when=asyncio.FIRST_COMPLETED,
            )
            if q_get not in done:
                return None
            if self._producer_stop_event.is_set():
                return None
            return q_get.result()
        finally:
            await cancel_and_reap_tasks([q_get])


async def consumer_loop_stub(
    deps: WorkerDeps,
    local_queue: asyncio.Queue[JobRow],
    shutdown_event: asyncio.Event,
    *,
    backend: Backend,
    worker_id: UUID,
    stub_work_timeout: float = 60.0,
    slot_freed_event: asyncio.Event | None = None,
) -> None:
    """Pull one job per iteration, register, sleep sentinel, write terminal status.

    Outer loop: ``while not (shutdown_event.is_set() or deps.producer_stop_event.is_set())``.
    A queued job is taken without allocating a task, and an idle take races
    against the loop-scoped ``shutdown_event`` and ``producer_stop_event``
    waiters; on a stop win the queue waiter is cancelled and the stub returns
    cleanly. A job taken on a ``shutdown_event``-only both-done turn still
    dispatches, while ``producer_stop_event`` suppresses dispatch so draining
    owns the row.

    On job get the stub registers in ``deps.active_jobs``, awaits a cancellable
    sentinel, writes terminal state via ``backend`` (shielded), and deregisters
    in ``finally``.
    """
    async with _ConsumerTakeWaiter(local_queue, shutdown_event, deps.producer_stop_event) as waiter:
        while not (shutdown_event.is_set() or deps.producer_stop_event.is_set()):
            job = await waiter.take()
            if job is None:
                return

            # Record the claim intent before dispatch and registration: between
            # this take and register() the DB row is running, locked here, and
            # invisible to active_jobs without it. The token scopes this
            # iteration's resolve_claim below to its own claim: a same-worker
            # re-claim can re-mark the key before this iteration unwinds.
            _claim = deps.active_jobs.mark_claimed(
                job.id,
                job.claim_epoch,
                routing_queue=job.claimed_routing_queue or job.queue,
            )

            # No wake here: this take moves the slot from the queue to the
            # claim intent (qsize -1, intent_count +1), net availability
            # unchanged — the producer would wake only to re-park. The slot
            # is signalled when this iteration releases it, in the finally
            # below.

            current_task = asyncio.current_task()
            if current_task is None:
                raise RuntimeError("consumer_loop_stub must run inside a TaskGroup")

            # The one parent context: tag inheritance and the fan-out lineage
            # stamps — every child enqueue in the actor body carries this job's id
            # as parent_id and the tree's root as root_job_id, the exact
            # pending-children accounting the client's backpressure read serves
            # and the tree identity descendant progress publishing keys on.
            lineage = resolve_job_lineage(job)
            with parent_tags(
                tuple(job.tags),
                job_id=job.id,
                root_job_id=lineage.children_root_job_id,
            ):
                ctx: JobContext[_StubPayload] = JobContext(
                    job_id=job.id,
                    actor=job.actor,
                    queue=job.queue,
                    attempt=job.attempt,
                    claim_epoch=job.claim_epoch,
                    snooze_count=job.snooze_count,
                    worker_id=worker_id,
                    payload=_StubPayload(),
                    parent_id=job.parent_id,
                    root_job_id=lineage.root_job_id,
                    _decision_sink=as_decision_sink(backend),
                    jobs=SubJobEnqueuer(
                        loop_scope_resolved=None,
                        worker_pool=None,
                        backend=backend,
                        actor_defaults=validate_actor_defaults_mode(
                            getattr(
                                getattr(deps, "settings", None),
                                "actor_defaults",
                                "literal",
                            )
                        ),
                        idempotency_max_bytes=int(
                            getattr(
                                getattr(deps, "settings", None),
                                "idempotency_key_max_bytes",
                                MAX_IDEMPOTENCY_KEY_BYTES,
                            )
                        ),
                    ),
                    log=bind_job_context(
                        _consumer_log,
                        job_id=job.id,
                        actor=job.actor,
                        queue=job.queue,
                        attempt=job.attempt,
                        identity_key=job.identity_key,
                        trace_id=job.trace_id or "",
                    ),
                )

                # The registration is captured for the exit path below (issue
                # 461): deregister must pop this attempt's entry, not a
                # bare-id pop of whatever the key holds if a re-claim
                # overwrote it mid-run.
                _stub_entry = await deps.active_jobs.register(
                    job.id,
                    current_task,
                    ctx,  # type: ignore[arg-type]  # Why: JobContext[_StubPayload] is a JobContext[BaseModel]; pyright cannot widen Generic[TChild] to Generic[TParent] without explicit covariance.
                    routing_queue=job.claimed_routing_queue or job.queue,
                )

                try:
                    try:
                        await asyncio.wait_for(
                            ctx.cancel_event.wait(),
                            timeout=stub_work_timeout,
                        )
                    except asyncio.CancelledError:
                        # shield_with_retrieval, not plain asyncio.shield: a second
                        # cancel landing while this write is detached must not
                        # strand its outcome unretrieved (see taskq._shield).
                        with contextlib.suppress(asyncio.CancelledError):
                            await _stub_terminal_write(backend, job, worker_id, cancelled=True)
                        raise
                    except TimeoutError:
                        pass

                    await _stub_terminal_write(
                        backend, job, worker_id, cancelled=ctx.cancellation_requested
                    )
                    # fallback_result_ttl is not forwarded here: the stub path has
                    # no actor registry and therefore no @actor(result_ttl=...)
                    # literal to supply. If the stored actor_config.result_ttl is
                    # cleared (NULL), the enqueue-pinned expiry survives, the
                    # original bug, on the one path that structurally cannot fix
                    # itself. This is acceptable because the stub is a test/dev
                    # sentinel, not a production consumer. The real consumer
                    # (_consumer.py) resolves the literal from the registry and
                    # passes it through mark_succeeded_with_conn.

                except asyncio.CancelledError:
                    with contextlib.suppress(asyncio.CancelledError):
                        await _stub_terminal_write(backend, job, worker_id, cancelled=True)
                    raise

                except Exception:
                    _consumer_log.exception("consumer-stub-error", job_id=str(job.id))

                finally:
                    deps.active_jobs.resolve_claim(job.id, _claim)
                    await deps.active_jobs.deregister(job.id, _stub_entry)
                    # The slot release: the producer's availability
                    # subtracts active jobs, so the slot frees here, at the
                    # resolve/deregister that end the claim's occupancy —
                    # wake the producer the moment accounting settles.
                    if slot_freed_event is not None:
                        slot_freed_event.set()


async def di_consumer_loop(
    deps: WorkerDeps,
    local_queue: asyncio.Queue[JobRow],
    shutdown_event: asyncio.Event,
    *,
    backend: Backend,
    worker_id: UUID,
    registry: ProviderRegistry,
    process_scope: ProcessScope,
    thread_scope: ThreadScope,
    loop_scope: LoopScope,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    enqueuer: SubJobEnqueuer,
    slot_freed_event: asyncio.Event | None = None,
) -> None:
    """Pull one job per iteration and dispatch via dispatch_one_job.

    Outer loop: ``while not (shutdown_event.is_set() or deps.producer_stop_event.is_set())``.
    A queued job is taken without allocating a task, and an idle take races
    against the loop-scoped ``shutdown_event`` and ``producer_stop_event``
    waiters; on a stop win the queue waiter is cancelled and the loop returns
    cleanly. A job taken on a ``shutdown_event``-only both-done turn still
    dispatches, while ``producer_stop_event`` suppresses dispatch so draining
    owns the row.

    Each job is dispatched through dispatch_one_job which composes
    build_actor_scope + consume_one_job, providing DI-aware actor
    invocation with per-invocation TRANSIENT scope teardown.
    """
    clock_obj = process_scope.get(Clock)
    if clock_obj is None or not isinstance(clock_obj, Clock):
        raise MissingProvider(
            type_name="Clock",
            required_by="worker.di_consumer_loop (ProcessScope must have a cached Clock after bootstrap)",
        )
    clock: Clock = clock_obj

    async with _ConsumerTakeWaiter(local_queue, shutdown_event, deps.producer_stop_event) as waiter:
        while not (shutdown_event.is_set() or deps.producer_stop_event.is_set()):
            _fork_at = take_parent_fork_event()
            if _fork_at is not None:
                # The heartbeat loop carries the same report; this one gets the
                # job's log context on a fork that landed mid-dispatch. Report
                # and continue: the parent's connections were not written by
                # the child unless the child also used them, and a protocol
                # -dead pooled connection is discarded and rebuilt by the pool
                # (the in-flight job sees a transient error, not silence).
                _consumer_log.error(
                    "fork-detected-in-worker-process",
                    fork_age_secs=round(time.monotonic() - _fork_at, 3),
                    detail=(
                        "a fork() happened in this worker process while its "
                        "connections were live; the child inherits every socket "
                        "(pools, LISTEN, redis, the loop's pipes). A job body or "
                        "library must not fork: use subprocess.Popen (default "
                        "close_fds=True drops the inherited descriptors), or "
                        "open fresh resources in the child after the fork."
                    ),
                )
            job = await waiter.take()
            if job is None:
                return

            # Record the claim intent before dispatch and registration: between
            # this take and register() the DB row is running, locked here, and
            # invisible to active_jobs without it. The token scopes this
            # iteration's resolve_claim below to its own claim: a same-worker
            # re-claim's take can re-mark the key while this iteration's attempt unwinds.
            _claim = deps.active_jobs.mark_claimed(
                job.id,
                job.claim_epoch,
                routing_queue=job.claimed_routing_queue or job.queue,
            )

            # No wake here: this take moves the slot from the queue to the
            # claim intent (qsize -1, intent_count +1), net availability
            # unchanged — the producer would wake only to re-park. Every
            # path below that releases the slot (the resolve_claim that
            # ends the claim's occupancy) sets the event exactly there.

            # A claimed row carrying the flow lineage (metadata.flow_id — the
            # engine's stamp on every node row) executes through the workflow
            # machinery, never through the actor registry: the body resolves from
            # the registered definition (the flow root's stamped workflow
            # name) and runs via the runner's ledger-claim/finalize machinery (the
            # same tx1/tx2 + the fences — not a second execution semantics; the
            # in-process driver and this door differ only in who claimed). The seam
            # resolves lazily (the import law): a worker that never installed
            # taskq[flows] has no seam — and the dispatch fence (the workers row's
            # workflow_execution capability) never hands it a workflow row in the
            # first place, so falling through to the actor-not-found parking below
            # is the defined legacy behavior, not a snooze loop.
            if job.metadata.get("flow_id") is not None:
                _flow_seam = _workflow_execution_seam()
                if _flow_seam is not None:
                    # the same queue-cap reservation the vanilla path prepends for
                    # its jobs, acquired from the same registry through the same
                    # denial-retry helper. A denial holds the step's claim — the
                    # row snoozed back to the pending pool (the slot law the holds
                    # keep), the deny observable (the denials counter), the worker
                    # not parked (the loop moves on).
                    _raw_flow_rl = loop_scope.resolved_cache().get(RateLimitRegistry)
                    _flow_gate = await _flow_rate_limit_gate(
                        _raw_flow_rl if isinstance(_raw_flow_rl, RateLimitRegistry) else None,
                        clock,
                        job,
                        worker_id,
                        deps,
                        job_log=_consumer_log.bind(
                            job_id=str(job.id), actor=job.actor, queue=job.queue
                        ),
                    )
                    if _flow_gate.conflict is None and (
                        _flow_gate.denied is not None or _flow_gate.dependency_failure is not None
                    ):
                        try:
                            await _snooze_flow_denial(backend, job, worker_id, deps, _flow_gate)
                        finally:
                            deps.active_jobs.resolve_claim(job.id, _claim)
                            if slot_freed_event is not None:
                                slot_freed_event.set()
                        continue
                    try:
                        _flow_outcome = await _dispatch_flow_job(
                            deps=deps,
                            backend=backend,
                            job=job,
                            worker_id=worker_id,
                            enqueuer=enqueuer,
                            flow_seam=_flow_seam,
                            # the acquired queue-cap reservation rides the door —
                            # released in the door's own finally (the hold's slot
                            # law: a held outcome releases too, the wait is not
                            # occupancy). The run's own seats do NOT ride it: they
                            # belong to the run, and this door's finally must never
                            # release them.
                            flow_slot=(
                                (_flow_gate.acquired, _flow_gate.registry)
                                if _flow_gate.acquired and _flow_gate.registry is not None
                                else None
                            ),
                            # the attempt's admission header (one read, shared with
                            # the execution door) and the structural deadlock the
                            # gate proved, if any: the door fails the node
                            # deterministically instead of running it.
                            header=_flow_gate.header,
                            admission_refusal=_flow_gate.conflict,
                        )
                    except _flow_seam.WorkflowRootMissingError:
                        # Durable run-root corruption: the run's __flow__ row is
                        # gone, so the run cannot progress. Re-running cannot help
                        # until the root is restored, so perform a single bounded
                        # budget-free release at the configured delay rather than
                        # misclassifying it as a body-resolution failure or looping
                        # in generic dispatch recovery. The stranded-jobs detector's
                        # workflow_root_missing leg surfaces it.
                        _consumer_log.error(
                            "dispatch-workflow-root-missing",
                            job_id=str(job.id),
                            actor=job.actor,
                            flow_id=str(job.metadata.get("flow_id")),
                        )
                        try:
                            await _release_unstarted_claim(
                                backend,
                                job,
                                worker_id,
                                deps,
                                event_prefix="dispatch-workflow-root-missing",
                                snooze_for=timedelta(seconds=10),
                                metadata_update={"released_reason": "workflow-root-missing"},
                                workflow_cancel=True,
                            )
                        finally:
                            deps.active_jobs.resolve_claim(job.id, _claim)
                            if slot_freed_event is not None:
                                slot_freed_event.set()
                        continue
                    except _flow_seam.WorkflowBodyUnresolvableError:
                        # a stamped workflow name no process carries, a
                        # hand-crafted row. the same defined parking an
                        # unregistered actor gets — the snooze cadence,
                        # budget-free, the stranded-jobs detector the witness.
                        # loud, never a silent wedge.
                        _consumer_log.error(
                            "dispatch-workflow-body-unresolvable",
                            job_id=str(job.id),
                            actor=job.actor,
                            flow_id=str(job.metadata.get("flow_id")),
                        )
                        try:
                            await _release_unstarted_claim(
                                backend,
                                job,
                                worker_id,
                                deps,
                                event_prefix="dispatch-workflow-unresolvable",
                                snooze_for=timedelta(seconds=10),
                                metadata_update={"released_reason": "workflow-body-unresolvable"},
                                workflow_cancel=True,
                            )
                        finally:
                            deps.active_jobs.resolve_claim(job.id, _claim)
                            if slot_freed_event is not None:
                                slot_freed_event.set()
                        continue
                    except SlotPoolAcquireError:
                        # The vanilla leg's own shape, mirrored: the door's
                        # pool acquire failed — infrastructure, not a job outcome.
                        # The row is still running under this worker's lock with no
                        # runner left to move it: disown it (the heartbeat stops
                        # renewing the lease, the reclaim sweep hands it back)
                        # exactly as the vanilla leg disowns its own
                        # SlotPoolAcquireError. the loop must survive: an uncaught
                        # transient here would kill the whole consumer loop (every
                        # co-resident job stalled behind the corpse) and leak the
                        # claim intent (the hand-back fences firing forever).
                        _disown_job(deps.disowned_jobs, job)
                        deps.active_jobs.resolve_claim(job.id, _claim)
                        if slot_freed_event is not None:
                            slot_freed_event.set()
                        continue
                    except Exception:
                        # The door's other failures (the ledger claim's
                        # transient, a finalize write's connection loss): the
                        # vanilla leg's own generic arm, mirrored — counted,
                        # logged, the claim resolved, the loop alive. The row
                        # recovers by the same machinery that owns every
                        # interrupted attempt (the reconcile's refund, the
                        # reclaim sweep's re-claim; the ledger's arbiter
                        # dedupes the completed side effects).
                        _consumer_log.exception(
                            "dispatch-flow-failed",
                            job_id=str(job.id),
                            actor=job.actor,
                        )
                        deps.drain_failures += 1
                        deps.active_jobs.resolve_claim(job.id, _claim)
                        if slot_freed_event is not None:
                            slot_freed_event.set()
                        continue
                    if _flow_outcome == "failed":
                        deps.drain_failures += 1
                    deps.active_jobs.resolve_claim(job.id, _claim)
                    if slot_freed_event is not None:
                        slot_freed_event.set()
                    continue

            if job.actor not in actor_registry:
                _consumer_log.error(
                    "dispatch-actor-not-found",
                    job_id=str(job.id),
                    actor=job.actor,
                )
                # Release the claimed job instead of leaving it 'running' until
                # lease expiry, a worker whose registry has the actor can then
                # pick it up. The short delay keeps this worker from re-claiming
                # it in a hot loop.
                #
                # Contract: an unregistered actor parks the job budget-free using
                # ``outcome="released"`` so ``mark_snoozed`` refunds the claim's
                # attempt increment without incrementing ``snooze_count`` or
                # ``rate_limit_blocked_count``, recording ``released_reason`` and
                # the short backoff delay in one bounded transition; the
                # stranded-jobs detector surfaces it.
                try:
                    release_outcome = await _release_unstarted_claim(
                        backend,
                        job,
                        worker_id,
                        deps,
                        event_prefix="dispatch-actor-not-found",
                        snooze_for=timedelta(seconds=10),
                        metadata_update={"released_reason": "actor-not-found"},
                        outcome="released",
                    )
                finally:
                    # This exit path bypasses the dispatch finally below: drop the
                    # claim intent here, or a stale id would fence a future claim
                    # of the same row out of every hand-back pass. The release
                    # ends the claim's occupancy, so it signals the producer here
                    # too — the path's own slot release.
                    deps.active_jobs.resolve_claim(job.id, _claim)
                    if slot_freed_event is not None:
                        slot_freed_event.set()
                # The release outcome must be read, not dropped: "scheduled"
                # released the row, "failed" terminalised it on the deadline arm,
                # "cancelled" means the operator's cancel landed on the row and
                # this worker's fenced fall-through terminalised it (see
                # _release_unstarted_claim), and "noop" means the row stopped being
                # this worker's to move between claim and release (a reclaim
                # re-pended it, or the fence declined it), so the new owner holds
                # it and there is nothing to release. A discarded outcome would
                # make the fenced-out write indistinguishable from a landed one,
                # and a landed cancel indistinguishable from a no-op.
                if release_outcome == "failed":
                    _consumer_log.info(
                        "dispatch-actor-not-found-release-deadline-exceeded",
                        job_id=str(job.id),
                        actor=job.actor,
                    )
                continue

            actor_ref = actor_registry[job.actor]
            # The attempt runs in a per-job child task, and the child is what
            # consume_one_job registers as the job's inflight attempt
            # (asyncio.current_task() inside the child). Registering this loop
            # task instead (awaiting dispatch_one_job inline) would let the
            # cancel ladder's phase-2 escalation
            # (cancel.py's deliver_first_cancel(active.task)) cancel the whole loop:
            # CancelledError is a BaseException, the handlers below catch only
            # SlotPoolAcquireError and Exception, so it would propagate out of the
            # while, the TaskGroup would discard the cancelled sibling, nothing
            # would respawn it, and the slot would never serve another row (the producer's
            # availability counts queue depth minus active jobs, never live
            # consumers, so the worker stranded max_concurrency rows and parked).
            # The child scopes every cancel of a registered attempt task to the
            # one job: phase-2 escalation, the shutdown orchestrator's
            # cancelling/forcing phases, and the isolate path all cancel the
            # child, this loop survives, and the cancel's delivery semantics are
            # the inline ones (a cancel of this loop while it awaits the child
            # propagates into the child first, through the same frames an inline
            # cancel hits).
            dispatch_task = asyncio.create_task(
                dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=job,
                    worker_id=worker_id,
                    registry=registry,
                    process_scope=process_scope,
                    thread_scope=thread_scope,
                    loop_scope=loop_scope,
                    actor_ref=actor_ref,  # type: ignore[arg-type]  # Why: ActorRef[Any, Any] is not ActorRef[BaseModel, BaseModel | None]; pyright cannot widen the generic parameters, but the runtime contract is sound, actor_ref carries the correct payload_type and fn.
                    actor_config=actor_ref.config,
                    clock=clock,
                    active_jobs=deps.active_jobs,
                    max_retry_backoff=deps.settings.max_retry_backoff,
                    enqueuer=enqueuer,
                ),
                name=f"job-attempt:{job.id}",
            )
            try:
                try:
                    outcome = await dispatch_task
                except asyncio.CancelledError:
                    # Route by who was cancelled. This loop task's own
                    # cancellation (the TaskGroup's teardown cancel, count
                    # elevated) or any shutdown signal means the child was killed
                    # as part of the worker coming down: re-raise, the loop dies
                    # with its job. The
                    # remaining case is the child alone being cancelled while
                    # this loop lives: an operator cancel's phase-2 escalation
                    # (or an actor that raised CancelledError itself). The child
                    # already terminalised the job through its own CancelledError
                    # handler (mark_cancelled, or mark_interrupted on a shutdown
                    # origin); the CancelledError out of the await is the job's
                    # outcome surfacing, not this loop's death. Absorb it as the
                    # cancelled outcome and keep serving: the loop's survival is
                    # the invariant, one stuck job must not take the slot with
                    # it. No uncancel() is owed: this task was never cancelled,
                    # its count is untouched on this path.
                    current = asyncio.current_task()
                    if (
                        (current is not None and current.cancelling() > 0)
                        or shutdown_event.is_set()
                        or deps.producer_stop_event.is_set()
                        or deps.shutdown_phase is not ShutdownPhase.NONE
                    ):
                        raise
                    outcome = "cancelled"
                    _consumer_log.info(
                        "dispatch-force-cancelled-slot-continues",
                        job_id=str(job.id),
                        actor=job.actor,
                    )
                if outcome == "failed":
                    deps.drain_failures += 1
            except SlotPoolAcquireError:
                # Infrastructure, not a job outcome: counting this as a drain
                # failure would make a Kubernetes Job / CI drain step report
                # job failures that never happened. The acquire was recorded
                # (counter) and logged (per-occurrence cause, job id) at the
                # raise site. The row though is still running under this
                # worker's lock with no runner left to move it: disown it so
                # the heartbeat stops renewing the lease and the reclaim
                # sweep hands it back - the same treatment the
                # actor-not-found release-failure arm above gets (leaving
                # the job to lease reclaim would be a no-op: the tick's
                # renewal keeps that lease alive forever, so the recovery
                # it names never comes and the row stays lost).
                _disown_job(deps.disowned_jobs, job)
                continue
            except Exception:
                _consumer_log.exception("dispatch-failed", job_id=str(job.id))
                deps.drain_failures += 1
            finally:
                # The claim intent's life ends here on every path: register()
                # absorbed it when the job ran, and every non-running path
                # (skip, release, acquire failure, error) is past the window
                # the intent exists to fence. Resolving in the loop's own
                # finally cannot straddle a drain: the row is no longer
                # running-and-unowned by the time this runs. Identity-scoped
                # to this iteration's token: a
                # same-worker re-claim's take can have re-marked the key
                # while this iteration's attempt was unwinding, and this
                # resolve must not erase the live claim's intent.
                deps.active_jobs.resolve_claim(job.id, _claim)
                # The slot release: the producer's availability subtracts
                # active jobs, so the slot this job held frees at the
                # deregister dispatch_one_job's own finally has run by every
                # path that reaches here. The wake is what re-arms the
                # producer the moment accounting settles; without it a
                # finished job's replacement claim would wait for the
                # fallback poll tick.
                if slot_freed_event is not None:
                    slot_freed_event.set()


async def register_worker(
    pool: asyncpg.Pool,
    settings: WorkerSettings,
    *,
    workflow_execution: bool = False,
) -> UUID:
    """Register the current worker in ``taskq.workers`` and return its UUID.

    Generates a UUIDv7, inserts a row into ``{schema}.workers``, and returns
    the new UUID.  Acquires from *pool* with a 2.0 s timeout; on timeout or
    connection error the failure is logged and re-raised (registering is
    fatal).

    If ``settings.worker_label`` or ``settings.workgroup_instance`` are set,
    they are stored directly for cross-process correlation and health checking.

    The row's metadata records the worker's runtime facts: whether NOTIFY
    dispatch is enabled, ``max_concurrency``, the capacity the worker
    runs at (which sizes ``local_queue`` and bounds every dispatch), and
    ``workflow_execution`` — whether this worker's process imported the
    flow definitions (the boot's F3 projection ran). The dispatch claim's
    EXECUTION fence reads that fact as data: a workflow row is claimable
    only by a worker that can resolve its body, so a worker that never
    imported the definitions is never handed one to snooze-loop on.

    ``workflow_execution`` defaults ``False``: a caller that did not run
    the projection is not capable, by the same predicate the projection
    itself answers (``workflow_execution_capable``).
    """
    worker_id = new_uuid()
    schema = settings.schema_name
    require_schema(schema)

    sql = WORKER_REGISTRATION_SQL_TEMPLATE.format(schema=schema)
    params = worker_registration_params(settings, workflow_execution=workflow_execution)

    try:
        async with pool.acquire(timeout=2.0) as conn:
            await conn.execute(sql, worker_id, *params)
    except TRANSIENT_PG_ERRORS as e:
        _reg_log.error("register-worker-failed", error=str(e))
        raise

    return worker_id


async def deregister_worker(pool: asyncpg.Pool, settings: WorkerSettings, worker_id: UUID) -> bool:
    """Remove the worker row from ``{schema}.workers`` (best-effort).

    Acquires from *pool* with a 2.0 s timeout.  On timeout or connection
    error, logs a structured warning ``deregister_worker_failed`` and
    reports the failure without raising: shutdown MUST not block on this
    cleanup, and the caller's backstop (the deps-teardown retry, then the
    recovery sweep) decides what a still-unknown row fate means.

    Returns the DELETE's outcome: ``True`` when the row is confirmed gone
    (the DELETE executed and reported ``rowcount > 0``), ``False`` when the
    delete is not confirmed, either because a transient failure was
    swallowed here (the dominant class: pool-acquire timeout, conn loss;
    the row's fate is unknown) or because the DELETE matched no row (the
    sweep or a peer already removed it, so there was nothing to delete).
    A non-transient failure still raises: it would reproduce identically
    in any retry, so reporting it as transient-shaped ``False`` would
    livelock the backstop while logging like a blip.
    """
    schema = settings.schema_name
    require_schema(schema)

    sql = f'DELETE FROM "{schema}".workers WHERE id = $1'  # noqa: S608  # Why: schema validated against _IDENT_RE before interpolation; asyncpg cannot bind identifiers as parameters.

    try:
        async with pool.acquire(timeout=2.0) as conn:
            status: object = await conn.execute(sql, worker_id)
    except TRANSIENT_PG_ERRORS as e:
        _reg_log.warning(
            "deregister_worker_failed",
            worker_id=worker_id,
            error=str(e),
        )
        return False
    return _delete_status_confirmed(status)


#: Sentinel reported for an actor-level cap the operator deliberately left
#: unset. A blank field reads as missing data; this reads as configuration.
_UNCAPPED = "uncapped"


def _delete_status_confirmed(status: object) -> bool:
    """Read asyncpg's DELETE status tag as "the row is confirmed gone".

    asyncpg reports the statement as ``DELETE <n>``; a trailing count of
    0 means the row was already gone (the sweep or a peer beat this
    DELETE, nothing to remove). A non-str status is not a DELETE report
    (a test-pool stub standing in for the driver); the statement executed
    either way, so treat it as confirmed rather than guessing at a
    failure the stub never raised.
    """
    if not isinstance(status, str):
        return True
    try:
        rowcount = int(status.rpartition(" ")[2])
    except ValueError:
        return True
    return rowcount > 0


def _emit_resolved_capacity_startup_lines(
    settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    *,
    stored_rows: Mapping[str, ActorConfigRow],
    queue_rows: Mapping[str, QueueRow],
    log: structlog.stdlib.BoundLogger,
    capacity_policy: QueueCapacityPolicy | None,
) -> None:
    """Publish the concurrency each registered actor actually resolves to.

    Four independent surfaces cap an actor and no configuration view shows
    them together: the worker's own ``max_concurrency``, the stored
    ``actor_config.max_concurrent``, the ``queues`` row's cap for the queue
    the actor is assigned to, and the actor's declared reservations or
    ``singleton=True``. Whichever is smallest binds, so raising any of the
    other three changes nothing, the failure an operator reports as "I
    bumped the cap and nothing happened". Each line carries both the
    resolved number and the layer that produced it, so the answer is a grep
    rather than a four-surface reconstruction.

    A second line rides the same pass: the startup UPSERT leaves an
    operator-owned or omitted (``UNSET``) capacity column alone once a row
    exists, so a changed explicit ``@actor(...)`` literal is silently
    overridden by the stored value. That precedence is deliberate, stored
    capacity is operator-owned under ``capacity_owner="operator"``, but it
    is exactly the state in which a deployed change appears to be ignored.
    The check compares the DECLARED cap, so an omitted ``max_concurrent``
    preserves the stored value without reporting a divergence it never
    declared.

    Never raises and never refuses boot: every condition reported here is
    diagnosable-but-workable, and a worker able to do work must start.
    """
    for name in sorted(actor_registry):
        ref = actor_registry[name]
        stored = stored_rows.get(name)
        reservation_entries = list(ref.reservations or ())
        # ``ref.reservations`` carries whatever the actor declared: a bare
        # ``str`` name (resolved against the rate-limit registry elsewhere,
        # so its slot count is not knowable from this ref alone), or a
        # materialised ``ConcurrencyReservation`` / ``KeyedReservationRef``
        # object, both of which carry ``.slots`` directly. The object forms
        # are not JSON-serializable (``taskq._json.dumps`` has no fallback
        # for them, nor for ``KeyedReservationRef``'s ``key_fn`` callable),
        # and structlog's JSON renderer is not exception-wrapped, logging
        # the raw object drops the entire line. Report each entry as its
        # name plus its slot count when the count is knowable.
        reservation_names: list[str] = []
        reservation_slots: list[int] = []
        for entry in reservation_entries:
            if isinstance(entry, ConcurrencyReservation | KeyedReservationRef):
                entry_name = (
                    entry.name if isinstance(entry, ConcurrencyReservation) else entry.base_name
                )
                reservation_names.append(entry_name)
                reservation_slots.append(entry.slots)
            else:
                reservation_names.append(entry)

        if stored is None:
            # The dispatch capacity gate joins actor_config, so an actor
            # with no stored row dispatches nothing at all. Reporting the
            # code literal here would name a number that never applies.
            log.info(
                "actor-resolved-capacity",
                actor=name,
                queue=ref.queue,
                resolved=0,
                binding="no-stored-row",
                actor_cap=_UNCAPPED,
                process_cap=settings.max_concurrency,
                reservations=reservation_names,
                drain_mode=False,
                note=(
                    "no actor_config row: the dispatch capacity gate joins "
                    "actor_config, so this actor dispatches nothing until a "
                    "row exists"
                ),
            )
            continue

        queue_cap = (
            queue_rows.get(stored.queue) or QueueRow(stored.queue, "", None, None)
        ).max_concurrent

        # Layers in reported-precedence order, least first. Ties keep the
        # earlier entry, which is why the numeric layers are ordered
        # narrowest-scope first: an actor cap equal to the process cap is
        # the one an operator can act on.
        layers: list[tuple[int, str]] = [(settings.max_concurrency, "process")]
        if stored.max_concurrent is not None:
            layers.insert(0, (stored.max_concurrent, "actor"))
        if queue_cap is not None:
            layers.insert(0, (queue_cap, "queue"))
        if ref.singleton:
            layers.insert(0, (1, "singleton"))
        if reservation_slots:
            # A materialised reservation's slot count is authoritative and
            # is what actually gates admission, reporting the process cap
            # here would print a number that is wrong whenever the
            # reservation is narrower (or wider) than it.
            layers.insert(0, (min(reservation_slots), "reservation"))
        elif reservation_names:
            # Only bare-name entries are present, the concrete slot count
            # lives in the rate-limit registry, not on this ref, so it
            # cannot be reported as a specific number without risking a
            # wrong one. Still named as the binding layer whenever no
            # numeric layer is provably narrower.
            layers.insert(0, (settings.max_concurrency, "reservation"))

        resolved, binding = min(layers, key=lambda layer: layer[0])

        log.info(
            "actor-resolved-capacity",
            actor=name,
            queue=stored.queue,
            resolved=resolved,
            binding=binding,
            actor_cap=_UNCAPPED if stored.max_concurrent is None else stored.max_concurrent,
            queue_cap=_UNCAPPED if queue_cap is None else queue_cap,
            process_cap=settings.max_concurrency,
            reservations=reservation_names,
            singleton=ref.singleton,
            # Zero is the value most likely to be read as "unset", by an
            # operator and by a falsy check alike; drain mode is stated so
            # an actor that dispatches nothing on purpose does not look
            # identical to a broken one.
            drain_mode=binding == "actor" and resolved == 0,
        )

        if capacity_field_diverges(ref.declared_max_concurrent, stored.max_concurrent):
            if ref.capacity_owner == CAPACITY_OWNER_CODE:
                divergence_note = (
                    "the stored actor_config capacity differs from this code-owned "
                    "actor's declared value (for example, a concurrent peer boot "
                    "wrote between sync and read-back); this worker enforces the "
                    "stored row until a subsequent code-owned sync converges it"
                )
            else:
                divergence_note = (
                    "the stored actor_config capacity wins for this operator-owned "
                    "actor: the startup upsert leaves the capacity columns alone "
                    "once a row exists, so "
                    "the declared value has no effect until the stored row is "
                    "changed"
                )
            log.warning(
                "actor-config-capacity-divergence",
                actor=name,
                declared=ref.declared_max_concurrent,
                stored=_UNCAPPED if stored.max_concurrent is None else stored.max_concurrent,
                note=divergence_note,
            )

    # Zero-extra-query per-queue boot-time capacity diagnostics using the
    # already-fetched queue_rows snapshot and pre-validated capacity policy
    # (never re-validates settings here, preserving the never-raises contract).
    _emit_queue_capacity_boot_diagnostics(
        capacity_policy,
        queue_rows=queue_rows,
        log=log,
    )


def _emit_queue_capacity_boot_diagnostics(
    capacity_policy: QueueCapacityPolicy | None,
    *,
    queue_rows: Mapping[str, QueueRow],
    log: structlog.stdlib.BoundLogger,
) -> None:
    """Emit zero-extra-query boot-time warning for configured per-queue capacity budgets.

    ``worker-queue-reserved-exceeds-fleet-cap``: a subscribed queue's
    worker-local reserved slots exceed its fleet-wide ``queues.max_concurrent``
    cap (the excess reserved slots are non-borrowable and sit permanently idle).
    """
    if capacity_policy is None:
        return

    for queue in capacity_policy.queues:
        res = capacity_policy.reserved.get(queue, 0)
        if res <= 0:
            continue
        q_row = queue_rows.get(queue)
        fleet_cap = q_row.max_concurrent if q_row is not None else None
        if fleet_cap is not None and res > fleet_cap:
            log.warning(
                "worker-queue-reserved-exceeds-fleet-cap",
                queue=queue,
                reserved=res,
                fleet_cap=fleet_cap,
                max_concurrency=capacity_policy.max_concurrency,
                remedy=(
                    f"queue {queue!r} reserves {res} worker slot(s), which exceeds "
                    f"its fleet-wide queues.max_concurrent cap ({fleet_cap}); because "
                    "reserved slots are non-borrowable, the surplus slot(s) sit "
                    "permanently idle. Lower queue_concurrency_reserved or raise "
                    "queues.max_concurrent."
                ),
            )
