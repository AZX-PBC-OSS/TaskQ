"""Two-phase shutdown orchestration.

Consumers (``orchestrate_shutdown``, health endpoints) MUST observe
``deps.shutdown_phase`` set at the START of each phase, before any
per-phase work.  Value ``NONE (0)`` means the worker is running normally.

Phase ordering invariant:
NONE (0) → DRAINING (1) → CANCELLING (2) → FORCING (3) → RELEASING (4).

The early handover: ``shutdown_start_event`` fires before phase 1
touches any row, and the leader runtime's election loop obeys it (park,
no attempts; a leader resigns at shutdown START, before the drain -
leader.py's shutdown-ordering contract). The worker-wide
``shutdown_event`` does not fire until the phases complete; nothing in
the phases below reads leadership state.

SIGQUIT is not registered; produces a core dump on Linux. Use tini or
``ulimit -c 0`` for containerised deployments.

The second-SIGTERM contract: if the second SIGTERM arrives during
FORCING or RELEASING, setting ``escalate_event`` is a no-op, the
orchestrator is already past CANCELLING.

What the phases owe the work: a deploy is an infrastructure event, so it
never terminalises a job. Rows claimed but
never started are handed back at DRAINING (attempt refunded; the producer
repeats the hand-back on exit so a claim round in flight at the signal is
caught too). Rows mid-execution get the cooperative cancel at CANCELLING
and the forced cancel at FORCING; an actor that unwinds is *interrupted* ,
released back to the fleet, the spent attempt standing; and one still
alive past
both graces is interrupted with a hold at RELEASING (released only once
the process is provably gone). ``abandoned`` is never a shutdown verdict:
an operator-cancelled row the process dies with is terminalised with the
operator's own verdict (``mark_cancelled``, forced) at RELEASING - the
same write its unwinding consumer races - never relabelled ``abandoned``.
"""

import asyncio
import os
import signal
import sys
from datetime import timedelta
from enum import IntEnum
from typing import TYPE_CHECKING, NamedTuple, assert_never
from uuid import UUID

import asyncpg
import structlog

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._shield import shield_with_retrieval
from taskq.backend._protocol import Backend, CancelFlag, CancelPhase, JobId
from taskq.backend._sql import (
    parse_rowcount,  # pyright: ignore[reportPrivateUsage]  # Why: parse_rowcount is the canonical command-tag parser; used identically in worker/cancel.py.
)
from taskq.backend._sql_fragments import (
    ATTEMPT_REFUND_SQL,
    CALLER_EMIT_HOLD_ROW_SQL,
    WORKFLOW_NODE_ROW_SQL,
)
from taskq.constants import (
    require_schema,
)
from taskq.context import CancelOrigin
from taskq.exceptions import settlement_stage_of
from taskq.obs import get_logger, record_cancel_actored
from taskq.progress._buffer import (
    _terminal_seq_and_state,  # pyright: ignore[reportPrivateUsage]  # Why: the release write carries the coalesced buffer exactly as the consumer's own terminal writes do, one seq/state projection, not a second copy.
)
from taskq.worker._cancel_delivery import deliver_first_cancel
from taskq.worker._transient import TRANSIENT_PG_ERRORS
from taskq.worker._watchdog import dump_task_stacks
from taskq.worker._wf_seam import WorkflowCancelVerdict, terminalize_workflow_operator_cancel

if TYPE_CHECKING:
    from taskq.settings import WorkerSettings
    from taskq.worker.cancel import _ActiveJob
    from taskq.worker.deps import WorkerDeps

__all__ = [
    "ShutdownPhase",
    "drain_local_queue_to_pending",
    "install_signal_handlers",
    "orchestrate_shutdown",
]

_log: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The drain's bounded wait for a dispatcher connection. Anything longer
#: parks the shutdown behind a contended pool; the failure record names this
#: same value so an operator can tell a pool-acquire timeout from a statement
#: failure.
_DRAIN_POOL_ACQUIRE_TIMEOUT_S = 2.0

#: How long a shutdown phase may wait for the entries it just cancelled before
#: it returns without them. The arms wrap their statements in
#: ``shield_with_retrieval``, so an ordinary straggler settles the moment the
#: cancellation lands and the join is a formality; the cap exists for the arm
#: that *absorbs* the cancellation instead (``worker/cancel.py::
#: hydrate_operator_record`` catches the first ``CancelledError`` and issues a
#: second bounded checkout, up to ``2 * dispatcher_command_timeout``). Long
#: enough to keep a write that is already answering, far short of the rate the
#: watchdog's ``os._exit`` and the following phases need.
_STRAGGLER_JOIN_GRACE_SECONDS = 0.25

#: The DRAINING phase's hand-back (and the producer loop's exit pass): re-pend
#: this worker's claimed-but-unstarted rows, refunding the claim's attempt.
#: ``$1`` is the worker id; the exclusion clauses (held claims, disowned ids)
#: are appended by the caller when it has something to exclude.
_DRAIN_LOCAL_QUEUE_SQL_TEMPLATE = (
    "UPDATE \"{schema}\".jobs j SET status='pending', locked_by_worker=NULL, "  # noqa: S608  # Why: {schema} is rendered only after require_schema validates it; asyncpg has no parameter binding for identifiers.
    # A drain re-pend hands the row back to the fleet, so it routes by the
    # actor's current assignment from here on (the routing contract in
    # taskq/backend/_dispatch_sql.py) -- the same re-pend class as
    # _SWEEP_1_SQL and the isolate template.
    f"lock_expires_at=NULL, assignment_routed=true, attempt = {ATTEMPT_REFUND_SQL}, "
    # The caller-held-page mark is an episode fact and never survives the
    # hand-back: the reclaim would defer to a hold whose transaction is gone.
    # Only a canonical workflow node can carry the mark, so the strip is
    # gated -- a vanilla job's caller-owned metadata is not rewritten here.
    f"metadata = CASE WHEN {CALLER_EMIT_HOLD_ROW_SQL} "
    "THEN j.metadata - 'wf_caller_emit_hold' ELSE j.metadata END "
    "WHERE locked_by_worker=$1 AND status='running' AND j.cancel_phase = 0 "
    # The pre-column workflow cancel rides metadata alone. Keep that node
    # running for the workflow estate's cancelled-claim recovery; vanilla
    # rows with coincidental metadata remain on this generic hand-back.
    f"AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase') "
    "AND NOT EXISTS ("
    '    SELECT 1 FROM "{schema}".job_attempts a'
    "    WHERE a.job_id = j.id AND a.attempt = j.attempt"
    ")"
    # The exactly-once refund fence across the two refund writers (the
    # docstring's conjunct paragraph): a running-and-locked row with a NULL
    # started_at is the heartbeat reconcile's refunded output, already
    # refunded once, and the drain must leave it for Sweep 1's reclaim.
    " AND j.started_at IS NOT NULL"
)


def _orchestration_in_progress(
    orchestrator_holder: list[asyncio.Task[int]],
    deps: "WorkerDeps",
) -> bool:
    """Check whether a shutdown orchestration is already running.

    Shared guard used by both the SIGTERM signal handler and the drain
    monitor's ``_trigger_drain_shutdown`` to prevent double-orchestration.
    Returns True if ``orchestrator_holder`` is non-empty (an
    orchestration task was already created) or ``deps.shutdown_phase`` is
    past ``NONE`` (an orchestration has started executing phases).
    """
    return bool(orchestrator_holder) or deps.shutdown_phase is not ShutdownPhase.NONE


class ShutdownPhase(IntEnum):
    """Worker shutdown phase.

    NONE      , running normally.
    DRAINING  , stop accepting new dispatch, hand back claimed-but-unstarted
                 jobs (attempt refunded).
    CANCELLING, cooperative cancel of remaining jobs; stamps the shutdown
                 origin on each signalled job.
    FORCING   , force-cancel grace, terminal writes shielded; the cancel
                 escalation write doubles as the origin probe (it lands only
                 on rows already carrying an operator's cancel request).
    RELEASING , release jobs whose actors never unwound back to the fleet
                 (``mark_interrupted``: the spent attempt stands, held
                 until this process is provably gone); jobs under an
                 operator cancel are terminalised with the operator's own
                 verdict (``mark_cancelled``, forced) here.

    The value 4 was ``ABANDONING`` before the release phase stopped
    abandoning, the integer is unchanged, so ``/health`` JSON and the CLI
    table keep their numbers; only the label moved to what the phase does.
    """

    NONE = 0
    DRAINING = 1
    CANCELLING = 2
    FORCING = 3
    RELEASING = 4


async def drain_local_queue_to_pending(
    deps: "WorkerDeps",
    worker_id: UUID,
    *,
    call_site: str = "shutdown",
) -> int:
    """Re-pend every job this worker claimed but never started.

       Issues a single bounded-timeout UPDATE that clears the lock on rows
       where ``locked_by_worker = $worker_id and status = 'running'``,
       excluding the claims with live consumers (``deps.active_jobs``):
       CANCELLING owns those, and re-pending one would unlock a row
       another worker can claim while its consumer still executes it. The
       exclusion names the claim, not the row: a ``(job_id, claim_epoch)``
       pair, because this process can hold an older attempt of a row while
       a claim round in flight re-claims that same row at a newer epoch,
       and a row-scoped exclusion would shield the newer unstarted claim
       and leave it locked to the worker on its way out. On
       pool exhaustion or connection error the helper logs a warning and
       returns 0 so the recovery sweep acts as the backstop rather than a
       deadlocked shutdown.

       Two callers, one pass each, both on this worker's way out: the
       orchestrator's DRAINING phase, and the producer loop's own exit (a
       claim round in flight when the stop event landed commits after the
       DRAINING pass; the producer's exit pass is the one write that cannot
       be overtaken by this worker's next claim, because there is none).
       Both refund the claim's attempt increment through the shared
       ``ATTEMPT_REFUND_SQL`` fragment, a claim that never reached an
       actor bought nothing, so it spends nothing (the same idiom the
       snooze arms carry; the refund is floored at 0
       and a second pass matches no rows, so the two passes together are
       exactly-once). ``mark_interrupted`` is the deliberate exception: its
    attempt DID start executing, so it keeps the increment.

       The caller-held-page strip: a canonical workflow node handed back here
       drops ``wf_caller_emit_hold``, an episode fact whose transaction (and
       whose renewal, the mark's other spender) is gone. The strip is gated on
       ``CALLER_EMIT_HOLD_ROW_SQL`` because this statement also touches vanilla
       rows, whose metadata belongs to the caller.

       Why the ``started_at IS not NULL`` conjunct: the dispatch claim CTE
       stamps ``started_at = clock_timestamp()`` AT CLAIM
       (backend/_dispatch_sql.py), so every row the drain exists for is
       stamped and the conjunct never fences a claimed-but-unstarted row.
       What it fences is the OTHER refund writer's output: the heartbeat's
       claim-loss reconcile (worker/heartbeat.py) refunds through the same
       fragment and UN-STAMPS ``started_at`` while leaving the row
       ``running`` and locked (Sweep 1 owns that reclaim). On a
       running-and-locked row a NULL ``started_at`` means exactly "this
       claim was already refunded", so without the conjunct the drain
       re-pends the reconciled row and refunds the same claim a second
       time: the counter drops below the epoch a genuine execution's
       ``job_attempts`` row holds, and the row is yanked out of the
       Sweep-1 reclaim the reconcile preserved. The conjunct is a
       row-version check, not a memory snapshot, so it holds on the
       concurrent interleave too: the drain's UPDATE blocking on the
       reconcile's open transaction re-evaluates the row when the
       reconcile commits (EvalPlanQual) and the committed NULL stamp
       drops it from the write set. The refund is exactly-once per claim
       across both writers.

       The disowned exclusion: a row this worker DISOWNED (a terminal
       write that failed on infrastructure, a slot-pool acquire failure)
       is not this helper's population. The disown arms cover attempts
       that may have STARTED executing, and refunding a started attempt
       re-creates the exact epoch the first execution ran under - the
       successor's re-claim would re-run the body at the same attempt
       number. The row's recovery stays where the disown arms put it: the
       lease lapses unrenewed and Sweep 1 reclaims at the charged attempt
       (the reconcile's documented owner).

       The DB row carries no
       "a consumer took it" mark, so the only honest discriminator for
       "never started" is this process's own active-jobs registry; the
       claim-to-register window (a job taken off local_queue but not yet
       in ``active_jobs``) is invisible to every shutdown arm, CANCELLING
       iterates the same registry, and stays outside this predicate's
       guarantee.

       Args:
           deps: The worker's dependency bundle.
           worker_id: This worker's id; the hand-back is scoped to its rows.
           call_site: Which of the two passes is calling (``"draining_phase"``
               or ``"producer_exit"``). It rides the failure record so an
               operator can tell the orchestrator's pass from the producer's
               when a rolling deploy leaves one of them unaccounted for.

       Returns:
           Number of rows updated, or 0 on timeout / connection error.
    """
    schema = deps.settings.schema_name
    require_schema(schema)

    # The attempt refund: the claim stamped attempt + 1 for an execution
    # this hand-back says never happened, so the increment goes back ,
    # the same non-consuming-release idiom the snooze/unavailable and
    # interruption arms carry through ATTEMPT_REFUND_SQL. Without it
    # every rolling deploy spends
    # one retry of every claimed-but-unstarted job's budget. The alias
    # ``j`` is what the shared fragment qualifies on.
    sql = _DRAIN_LOCAL_QUEUE_SQL_TEMPLATE.format(schema=schema)
    # The ledger guard (the NOT EXISTS above): the refund's premise - "a
    # claim that never reached an actor bought nothing" - is enforced
    # with data, not just the registry's absence. An attempt row already
    # recorded for the row's current attempt number (the isolate-self
    # write, the sweep's reclaim INSERT, a retried terminal write) is a
    # started attempt: its charge stands, and refunding it would make
    # the next claim revisit the number the pk already carries - the
    # exact collision the ATTEMPT_REFUND_SQL fragment's safety argument
    # excludes. A never-started claim (no registry entry, no ledger row
    # - the drain's whole design) matches nothing and refunds unchanged;
    # a guard-blocked row stays running under its lease, which lapse
    # hands to Sweep 1, the same owner every other started attempt's
    # reclaim has.
    # The cancel fence (the column phase, plus a workflow node's metadata
    # carrier): a row carrying an operator cancel in flight must not re-enter
    # the fleet through the drain: the
    # same fence every other deferral/release arm carries (the snooze and
    # retry-after arms, mark_interrupted's release arm, sweep-1's
    # cancel-first case, the isolate template). Without it, a cancel
    # stamped between the operator's write and the consumer's next flag
    # poll would be handed back to dispatch, and the row would execute
    # again under the next holder before any ladder terminalises it. The
    # fenced row stays here: running, owned by this worker, refund never
    # applied; its lease expiry hands it to the appropriate cancelled-claim
    # recovery owner (Sweep 1 for vanilla rows, the workflow estate for nodes),
    # which terminalises it with the operator's audit intact.
    # The exclusion clauses are only bound when there is something to
    # exclude: an empty registry (the common drained-worker case) keeps
    # the single-parameter statement shape the helper has always issued.
    stage = "pool_acquire"
    try:
        async with deps.dispatcher_pool.acquire(timeout=_DRAIN_POOL_ACQUIRE_TIMEOUT_S) as conn:
            stage = "execute"
            # The exclusion arrays are captured here, after the pool
            # acquire and immediately before the bind - never before it.
            # The capture is the row's classification ("a consumer of
            # this process holds this row, the hand-back must not touch
            # it"), and the statement is the writer that acts on it: any
            # take (a claim intent's mark) or registration landing
            # between an earlier capture and this statement's execution
            # would be invisible to the exclusion array, and the UPDATE
            # would re-pend the row under its live consumer - the
            # consumer's terminal write then fences out
            # (JOB_FENCE_BOUND_SQL requires status='running' and
            # locked_by_worker, both cleared by this re-pend) and the
            # row is stranded 'pending' with its body mid-flight. The
            # pool acquire is the one await between the function's entry
            # and the statement, and on a contended pool (the shared-CI
            # shape) it parks this task for as long as the contention
            # lasts - exactly the window a take or a registration lands
            # in. Capturing after it leaves the bind-to-execute round
            # trip as the only gap, the same order every other
            # capture-then-write arm of the shutdown uses.
            #
            # Why the explicit list[UUID] annotation: JobId is
            # NewType(UUID), so the bare comprehension infers
            # list[JobId], and list invariance would refuse the uuid[]
            # bind parameter's declared type below. held_claims() covers
            # both maps: registered consumers (executing now) and claim
            # intents (taken off local_queue, not yet registered, the
            # window the registry's comment documents).
            held_claims: list[tuple[JobId, int]] = deps.active_jobs.held_claims()
            active_ids: list[JobId] = [job_id for job_id, _epoch in held_claims]
            active_epochs: list[int] = [epoch for _job_id, epoch in held_claims]
            # The disowned rows are never this pass's population (the
            # docstring's disowned-exclusion paragraph): their attempts
            # may have started, so the refund is wrong for them, and
            # Sweep 1 owns their reclaim. Why the comprehension instead
            # of sorted(): JobId is NewType(UUID), sorted() erases the
            # NewType, and list invariance would refuse the uuid[] bind
            # parameter's declared type below.
            disowned_ids: list[JobId] = [JobId(job_id) for job_id in sorted(deps.disowned_jobs)]
            params: list[UUID | list[JobId] | list[int]] = [worker_id]
            if active_ids:
                # The exclusion pairs each held row with the claim epoch
                # this process holds it at. A bare job_id exclusion lets
                # a dying attempt still registered under the same id
                # shield a newer, unstarted claim of that row: the
                # UPDATE matches nothing, the worker exits rc=0, and the
                # fresh claim stays running and locked to the process
                # that just left. Postgres stamps claim_epoch
                # monotonically on every claim, so the pair names exactly
                # one attempt and a re-claim never collides with it.
                sql += (
                    " AND NOT EXISTS (SELECT 1"
                    " FROM unnest($2::uuid[], $3::bigint[]) AS h(id, claim_epoch)"
                    " WHERE h.id = j.id AND h.claim_epoch = j.claim_epoch)"
                )
                params.append(active_ids)
                params.append(active_epochs)
            if disowned_ids:
                sql += f" AND NOT j.id = ANY(${len(params) + 1}::uuid[])"
                params.append(disowned_ids)
            tag = await conn.execute(sql, *params)
            rowcount = parse_rowcount(tag)
            # Both counts, side by side: ``active_jobs_excluded`` is the
            # distinct rows the hand-back spared, ``active_claims_excluded``
            # the claim pairs the exclusion bound. One row can legitimately
            # be held at two epochs while a stale attempt unwinds, so the
            # pair count can exceed the row count; the row count is what
            # "how much work did we spare" means.
            _log.info(
                "drain-local-queue-completed",
                worker_id=worker_id,
                rows_re_pended=rowcount,
                active_jobs_excluded=len(set(active_ids)),
                active_claims_excluded=len(active_ids),
                call_site=call_site,
            )
            return rowcount
    except TRANSIENT_PG_ERRORS as exc:
        # The failure record names its class, its call site and its stage,
        # so an operator can tell a connection blip from a permanently
        # refused statement without reconstructing which pass ran. A
        # statement/argument-contract ``InterfaceError`` ("the server
        # expects N arguments for this query") is the shape of the
        # statement, not the weather: it is escalated to ERROR with an
        # explicit marker, but still returns 0 so shutdown never deadlocks
        # on it (the lease-expiry sweep remains the backstop).
        statement_contract_error = isinstance(exc, asyncpg.InterfaceError) and (
            "the server expects" in str(exc)
        )
        failure_fields: dict[str, object] = {
            "worker_id": worker_id,
            "error_class": type(exc).__name__,
            "error": str(exc),
            "call_site": call_site,
            "stage": stage,
        }
        if stage == "pool_acquire":
            failure_fields["acquire_timeout_s"] = _DRAIN_POOL_ACQUIRE_TIMEOUT_S
        if statement_contract_error:
            failure_fields["statement_contract_error"] = True
            _log.error("drain-local-queue-failed", **failure_fields)
        else:
            _log.warning("drain-local-queue-failed", **failure_fields)
        return 0


def _watchdog_exit_tail(settings: "WorkerSettings") -> float:
    """Seconds past the termination deadline the process can still be alive.

    The deadline trip is not instantaneous. ``ShutdownWatchdog`` checks the
    deadline once per ``watchdog_dump_interval`` sleep (clipped to the
    deadline, so real check lag is loop jitter and the dump-interval term
    is margin), then ``trip()`` renders every live task's stack
    (synchronous, on the loop thread) and joins the bounded metrics flush
    (``WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS``) before ``os._exit``. The
    stack render and the critical log write have no bound of their own, so
    the fixed slack covers them. A hold that ends at the bare deadline
    leaves exactly this window in which the row is claimable while the
    dying process can still touch it: the overlap the hold exists to
    prevent. The composition itself lives on the settings
    (``WorkerSettings.release_exit_tail_seconds``) so the disown-path
    lease floor reads the identical arithmetic; this reader exists so the
    worker layer's call sites stay named.
    """
    return settings.release_exit_tail_seconds


def _release_hold(
    deps: "WorkerDeps | None",
    settings: "WorkerSettings",
    loop: asyncio.AbstractEventLoop,
) -> timedelta:
    """The hold a RELEASING-phase release carries.

    A job released while its coroutine may still be alive in this process
    must not be claimable by another pod until this process cannot touch it
    any more. The shutdown watchdog force-exits at
    ``termination_grace_period`` counted from the shutdown's start, so the
    hold is the budget's remaining share plus the exit tail past the
    deadline itself: the dump-interval lag before the trip is observed and
    the bounded flush the trip performs before ``os._exit``
    (:func:`_watchdog_exit_tail`). Zero is fine: the release then lands
    pending, and a past-budget process is already on borrowed time the tail
    still covers. With ``watchdog_enabled = False`` there is no guaranteed
    exit, so the hold is ``lock_lease``: the bound the lease-expiry path
    already imposes today, now without spending the attempt.

    *deps* may be ``None`` (the consumer's release arm on a bare direct
    call): there is no shutdown start to anchor on, so the defensive full
    budget applies: the same bound the watchdog enforces from the first
    signal.
    """
    if not settings.watchdog_enabled:
        return timedelta(seconds=settings.lock_lease)
    tail = _watchdog_exit_tail(settings)
    started_at = deps.shutdown_started_at if deps is not None else None
    if started_at is None:
        # Unreachable through orchestrate_shutdown (draining stamps it
        # first); the defensive shape is the full budget, the same bound
        # the watchdog enforces from the first signal.
        return timedelta(seconds=settings.termination_grace_period + tail)
    remaining = settings.termination_grace_period - (loop.time() - started_at)
    return timedelta(seconds=max(0.0, remaining) + tail)


class _ReleaseTally(NamedTuple):
    """One RELEASING entry's disposition: exactly one count is 1.

    The four fields partition the entries the phase started, so
    ``released + noop + cancelled + unsettled`` equals the phase's entry count.
    ``noop`` means **cleanly fenced** (the row already moved or settled under
    another writer), never a write that failed or was cut; those are
    ``unsettled``.
    """

    released: int = 0
    noop: int = 0
    cancelled: int = 0
    unsettled: int = 0


def _phase_budget(
    deps: "WorkerDeps", settings: "WorkerSettings", loop: asyncio.AbstractEventLoop
) -> float:
    """The seconds a per-claim phase may spend, from the shutdown's own start.

    Derived from ``deps.shutdown_started_at``, never a phase-local instant, so
    a caller that stamped the shutdown before entering the orchestrator is
    honoured. The arithmetic matches :func:`_release_hold`'s: the watchdog
    force-exits at ``termination_grace_period`` counted from the first signal,
    and a phase that outlives it races that exit. Zero or negative is a real
    answer (the budget is gone) — the phase then starts nothing new.
    """
    started_at = deps.shutdown_started_at
    if started_at is None:
        # Unreachable through orchestrate_shutdown (draining stamps it first);
        # the defensive shape is the full budget.
        return float(settings.termination_grace_period)
    return max(0.0, settings.termination_grace_period - (loop.time() - started_at))


async def _run_bounded[T](
    calls: dict[asyncio.Task[T], JobId], budget: float, *, phase: str
) -> dict[JobId, T]:
    """Await one phase's per-entry tasks within the shutdown's remaining budget.

    Bounded by one ``asyncio.wait`` over all the entries, not a per-entry
    timeout: every claim's share of the remaining budget is concurrent, so one
    stalled write cannot starve the rest and the phase cannot outlive the
    clock the watchdog counts down. At the deadline the still-pending tasks are
    cancelled and joined for at most :data:`_STRAGGLER_JOIN_GRACE_SECONDS`
    more; an entry that settles inside that grace is part of the phase's
    answer (a write that answered must not be reported as unprobed), and one
    that does not is detached with its only entry absent from the result.

    The grace exists because the arms are allowed to absorb the cancellation:
    ``worker/cancel.py::hydrate_operator_record`` deliberately catches the
    first ``CancelledError`` and issues a second bounded checkout, so an
    unbounded join would let one arm hold the phase open for
    ``2 * dispatcher_command_timeout`` — starving the phases after this one
    and overrunning the watchdog's ``os._exit``. A detached straggler keeps
    running (its statement is already shielded), so its eventual outcome is
    retrieved by a done-callback rather than left to asyncio's
    "Task exception was never retrieved" path, and the detachment is said out
    loud with the phase and the entry IDs.

    An external cancellation is delivered into the per-entry tasks and joined
    under the same grace: if every arm absorbs it and answers, the phase
    completes and says so; if any arm ends cancelled, or one is still pending
    past the grace, the cancellation is re-raised so a stalled absorbing arm
    cannot hold the orchestrator open.

    A task that raised propagates, as the serial phase it replaces did.

    *phase* names the phase for the absorbed-cancellation and detachment
    records: a responder asking why the drain did not stop needs to know which
    phase it was.
    """
    if not calls:
        return {}
    if budget <= 0:
        # The callers create these tasks but yield nowhere before calling us,
        # so cancelling here prevents their first step: an exhausted shutdown
        # clock must not launch a fresh shielded write that then outlives it.
        await _cancel_and_bounded_join(calls, phase=phase)
        return {}

    joined: set[asyncio.Task[T]] = set()
    answered: set[asyncio.Task[T]] = set()
    try:
        done, _ = await asyncio.wait(calls, timeout=budget)
        answered = set(done)
    except asyncio.CancelledError:
        # Mirror the serial walk's cancellation semantics exactly: the serial
        # phase awaited each entry's write inline, so a cancellation landed in
        # THAT arm and the arm's own handler decided (the operator-record read
        # retries and absorbs; the release's CancelledError arm returns and the
        # walk continues). Deliver the cancel into the per-entry tasks and give
        # them the straggler grace: an arm that absorbs it lets the phase
        # complete, and one that ends cancelled — or never answers — re-raises.
        finished, detached = await _cancel_and_bounded_join(calls, phase=phase)
        joined = finished | detached
        if detached or any(task.cancelled() for task in finished):
            raise
        # The orchestrator was cancelled and every arm absorbed it: the phase
        # ran to completion. Logged at warning because a responder asking why
        # the drain did not stop needs the record.
        _log.warning(
            "shutdown-phase-cancel-absorbed",
            kind="shutdown_phase_cancel_absorbed",
            phase=phase,
            entries=len(calls),
            note="an external cancellation of the orchestrator was absorbed by "
            "the per-entry arms; the phase continued, and an arm that detached "
            "its shielded write did so without awaiting its completion",
        )
        answered = {task for task in finished if not task.cancelled()}
    finally:
        remaining = {task: calls[task] for task in calls if task not in joined}
        if remaining:
            finished, _detached = await _cancel_and_bounded_join(remaining, phase=phase)
            # A straggler that answered during the bounded join answered for
            # its entry. Dropping it here reported settled entries as
            # unprobed/unsettled in the phase summary.
            answered |= {task for task in finished if not task.cancelled()}
    return {calls[task]: task.result() for task in answered if not task.cancelled()}


def _retrieve_detached_outcome(task: "asyncio.Task[object]") -> None:
    """Read a detached task's outcome so asyncio does not log it later.

    The task was cancelled once and given the join grace. It is still pending
    because an arm absorbed that cancellation, and nothing awaits its result.
    Reading the exception here marks it retrieved; the alternative is a delayed
    "Task exception was never retrieved" pointing at a phase that has already
    returned.
    """
    if not task.cancelled():
        task.exception()


async def _cancel_and_bounded_join[T](
    calls: dict["asyncio.Task[T]", JobId], *, phase: str
) -> tuple[set["asyncio.Task[T]"], set["asyncio.Task[T]"]]:
    """:func:`_run_bounded`'s straggler join: cancel *calls*, wait the grace.

    Returns ``(finished, detached)``: the tasks that settled inside the grace
    and the ones still pending after it. Detached tasks are left running and
    warned about here, once, so every caller that gives up on an arm reports
    it the same way.
    """
    for task in calls:
        task.cancel()
    if not calls:
        return set(), set()
    finished, detached = await asyncio.wait(set(calls), timeout=_STRAGGLER_JOIN_GRACE_SECONDS)
    if detached:
        for task in detached:
            task.add_done_callback(_retrieve_detached_outcome)
        _log.warning(
            "shutdown-phase-straggler-detached",
            kind="shutdown_phase_straggler_detached",
            phase=phase,
            detached=len(detached),
            job_ids=sorted(str(calls[task]) for task in detached),
            note="the phase budget expired and these entries absorbed the "
            "cancellation past the join grace; the phase returned without "
            "them and their statements finish detached",
        )
    return finished, detached


def _cancel_origin_counts(deps: "WorkerDeps") -> dict[str, int]:
    """Active-job cancel-origin tallies for the CANCELLING phase log."""
    counts: dict[str, int] = {"operator": 0, "shutdown": 0}
    for active in deps.active_jobs.all():
        if active.cancel_origin is CancelOrigin.OPERATOR:
            counts["operator"] += 1
        elif active.cancel_origin is CancelOrigin.SHUTDOWN:
            counts["shutdown"] += 1
    return counts


async def _shielded_mark_cancelled(
    backend: Backend,
    job_id: JobId,
    worker_id: UUID,
    *,
    attempt: int,
    claim_epoch: int | None,
) -> bool | None:
    """One shielded ``mark_cancelled`` write: True when this write landed,
    False when the fence declined it (another writer owns the row), and
    ``None`` when the write did not answer at all — cancelled or failed
    (warned as ``cancel-pg-write-failed``, never raised, the shutdown walk
    continues past it). "Did not land" and "did not answer" are different
    operational facts and the phase's account must not blur them."""
    try:
        # The backend answers with the row the write produced or ``None``
        # when fenced; this walk's account only needs the applied bit, so
        # the row folds to True/False here and ``None`` stays reserved for
        # the did-not-answer arms below.
        row = await shield_with_retrieval(
            backend.mark_cancelled(
                job_id,
                worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
            )
        )
        return row is not None
    except asyncio.CancelledError:
        return None
    except Exception as exc:
        _log.warning(
            "cancel-pg-write-failed",
            job_id=str(job_id),
            error_type=type(exc).__name__,
            error=str(exc),
        )
        return None


async def _shielded_workflow_cancel(
    deps: "WorkerDeps",
    worker_id: UUID,
    active: "_ActiveJob",
) -> WorkflowCancelVerdict | None:
    """One shielded workflow-aware operator-cancel terminal.

    The same contract as :func:`_shielded_mark_cancelled`: the shutdown walk
    must continue past a failed or interrupted write. The seam's own verdict
    is passed through unchanged; a cancellation or an infra failure returns
    ``None`` — this write did not answer — after logging
    (``workflow-cancel-write-failed``) with the failure class, the settlement
    stage and the pool-checkout bound, so a pool-acquire timeout and a
    Postgres error are distinguishable in the record. ``None`` is never
    ``NOT_WORKFLOW``, which would send the caller back to the generic verdict
    this route exists to avoid.
    """
    try:
        return await shield_with_retrieval(
            terminalize_workflow_operator_cancel(
                deps,
                worker_id,
                job_id=active.job_id,
                attempt=active.ctx.attempt,
                claim_epoch=active.ctx.claim_epoch,
            )
        )
    except asyncio.CancelledError:
        return None
    except Exception as exc:
        _log.warning(
            "workflow-cancel-write-failed",
            job_id=str(active.job_id),
            error_type=type(exc).__name__,
            stage=settlement_stage_of(exc) or "terminalize_workflow_operator_cancel",
            acquire_timeout_s=deps.settings.dispatcher_command_timeout,
            error=str(exc),
        )
        return None


async def _release_operator_verdict(
    deps: "WorkerDeps",
    backend: Backend,
    worker_id: UUID,
    active: "_ActiveJob",
) -> "_ReleaseTally":
    """Write one operator-cancel verdict for a still-registered entry.

    A workflow claim's terminal belongs to the workflow engine (its step
    ledger, reservation release and completion wake-ups settle with the row).
    A vanilla claim takes the generic fenced ``mark_cancelled`` — and so does
    a claim the seam refuses as ``NOT_WORKFLOW``: the dispatch intercept enters
    on ``metadata.flow_id`` alone, so a vanilla row may carry a user flow id
    with no ``step_key``, and returning on that verdict would drop the
    operator's cancel entirely.

    Returns this entry's single-unit disposition: ``cancelled`` when the
    verdict landed, ``noop`` when a peer owns the row (a clean refusal), and
    ``unsettled`` when the write did not answer.
    """
    if active.workflow_claim:
        verdict = await _shielded_workflow_cancel(deps, worker_id, active)
        if verdict is None:
            return _ReleaseTally(unsettled=1)
        match verdict:
            case WorkflowCancelVerdict.APPLIED:
                return _ReleaseTally(cancelled=1)
            case WorkflowCancelVerdict.FENCED:
                return _ReleaseTally(noop=1)
            case WorkflowCancelVerdict.NOT_WORKFLOW:
                pass  # the vanilla row's generic verdict below owns it
            case _ as unreachable:
                assert_never(unreachable)
    landed = await _shielded_mark_cancelled(
        backend,
        active.job_id,
        worker_id,
        attempt=active.ctx.attempt,
        claim_epoch=active.ctx.claim_epoch,
    )
    if landed is None:
        return _ReleaseTally(unsettled=1)
    return _ReleaseTally(cancelled=1) if landed else _ReleaseTally(noop=1)


async def orchestrate_shutdown(
    deps: "WorkerDeps",
    settings: "WorkerSettings",
    worker_id: UUID,
    shutdown_event: asyncio.Event,
    escalate_event: asyncio.Event | None = None,
    *,
    backend: Backend,
) -> int:
    """Run the four-phase shutdown orchestration.

    Phases are DRAINING → CANCELLING → FORCING → RELEASING, followed by
    TaskQ-owned ``leader_conn`` close and ``shutdown_event.set()``.  Each
    phase is assigned to ``deps.shutdown_phase`` before any per-phase work.
    Returns 0 on clean exit.
    """
    loop = asyncio.get_running_loop()
    t0 = loop.time()

    try:
        # ── Phase 1: draining ──────────────────────────────────────────
        # The early handover (leader.py's shutdown-ordering contract):
        # the stop signal fires before any phase work, so the leader
        # runtime's election loop parks (no attempts, no renewals) and a
        # leading pod resigns the lease while this pod still drains its
        # jobs - the successor elects into the drain window instead of
        # waiting for it. Everything downstream of this line is written
        # with no leadership premise: the drain's machinery is
        # self-contained (dispatcher pool + backend writes).
        deps.shutdown_start_event.set()
        if deps.shutdown_started_at is None:
            deps.shutdown_started_at = t0
        deps.shutdown_phase = ShutdownPhase.DRAINING
        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="DRAINING",
            active_jobs_count=deps.active_jobs.count(),
            elapsed_seconds=0.0,
        )
        deps.producer_stop_event.set()
        # The draining failure containment: the helper contains the
        # transient-PG shapes itself (log + return 0, its backstop
        # doctrine), but a non-transient one - a data error, a dropped
        # table, the schema-identifier contract - escapes it. Uncontained
        # here, the exception collapses the phase train: cancelling never
        # stamps the in-flight jobs' origins, forcing never delivers its
        # cancel, releasing never releases, and the jobs the
        # shutdown owes its writes are thrown to the watchdog's os._exit
        # and the lease-expiry sweep while the exception sits unretrieved
        # in the orchestrator task until _main joins it after the whole
        # worker has exited. One pass, no retry (the watchdog owns the
        # budget; the sweep is the backstop - the same no-retry doctrine
        # the release arm carries), the failure loud and the train
        # continuing.
        try:
            await drain_local_queue_to_pending(deps, worker_id, call_site="draining_phase")
        except Exception as exc:
            _log.error(
                "drain-phase-failed",
                kind="drain_phase_failed",
                worker_id=str(worker_id),
                error_class=type(exc).__name__,
                error=str(exc),
            )

        # ── Phase 2: cancelling ────────────────────────────────────────
        deps.shutdown_phase = ShutdownPhase.CANCELLING
        cancel_grace = settings.cancellation_grace_period
        for active in deps.active_jobs.all():
            # Stamp the shutdown as the cancel's origin BEFORE the event is
            # set (the CancelOps field contract: the origin is readable the
            # instant the event is), unless an operator's cancel was already
            # observed (the controller's PG-observation arms stamp operator;
            # the row says who asked). The consumer's terminal routing reads
            # the origin: shutdown releases the attempt back to the fleet
            # (interrupted), an operator's keeps the cancel ladder. A later
            # operator cancel still wins: the controller overrides the stamp
            # on its next observation, and mark_interrupted's cancel_phase = 0
            # fence declines the row either way.
            if active.cancel_origin is CancelOrigin.NONE:
                active.cancel_origin = CancelOrigin.SHUTDOWN
                active.ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the orchestrator is the designated shutdown-side writer of the context's origin stamp (set before cancel_event.set(), per the field's contract).
            active.ctx.cancel_event.set()
            if active.cancel_phase < CancelPhase.COOPERATIVE:
                active.cancel_phase = CancelPhase.COOPERATIVE
                active.cancel_observed_at = loop.time()
            elif active.cancel_observed_at is None:
                active.cancel_observed_at = loop.time()
        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="CANCELLING",
            active_jobs_count=deps.active_jobs.count(),
            cancel_origin_counts=_cancel_origin_counts(deps),
            elapsed_seconds=loop.time() - t0,
        )

        deadline = loop.time() + cancel_grace
        while loop.time() < deadline and deps.active_jobs.count() > 0:
            if escalate_event is not None and escalate_event.is_set():
                break
            await asyncio.sleep(0.1)

        # ── Phase 3: forcing ───────────────────────────────────────────
        deps.shutdown_phase = ShutdownPhase.FORCING
        cleanup_grace = settings.cleanup_grace_period
        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="FORCING",
            active_jobs_count=deps.active_jobs.count(),
            elapsed_seconds=loop.time() - t0,
        )
        deliveries_delivered = 0
        deliveries_refused = 0
        force_budget = _phase_budget(deps, settings, loop)

        # Coalesce the fallback cancel-flag poll to one shared query per
        # FORCING phase: during an ordinary rolling deploy with N non-cancelled
        # active jobs, every probe sees escalated=False and would otherwise fan
        # out N identical full-worker queries against the pool at once.
        shared_poll_task: asyncio.Task[list[CancelFlag]] | None = None

        async def _shared_poll_cancel_flags() -> list[CancelFlag]:
            nonlocal shared_poll_task
            if shared_poll_task is None:
                shared_poll_task = asyncio.create_task(
                    backend.poll_cancel_flags(worker_id),
                    name="shutdown-force-poll-cancel-flags",
                )
            return await asyncio.shield(shared_poll_task)

        async def _probe(active: "_ActiveJob") -> bool | None:
            """One entry's row-side forcing half, run inside the phase budget.

            ``shield_with_retrieval``, not plain ``asyncio.shield``: shutdown
            races escalating cancellation, so a detached write here can be
            double-cancelled and its outcome must be retrieved (see
            ``taskq._shield``).

            The escalation write doubles as the origin probe: it lands on a
            column-carried phase-1 request or a genuine workflow node's legacy
            metadata request. An entry whose probe lands was racing an
            unobserved operator cancel (the heartbeat poll had not seen the row
            yet), whether its origin is SHUTDOWN or still NONE after a late
            registration; the row says who asked, so the entry re-stamps
            operator and stays on the operator ladder (releasing abandons it
            past the graces).

            ``None`` means the row-side half could not answer at all (the
            write or fallback poll failed, already warned): the caller's
            post-wait pass still delivers the local cancel, but has no
            escalation verdict to judge.
            """
            try:
                escalated = await shield_with_retrieval(
                    backend.write_cancel_escalation(active.job_id, worker_id, phase=2)
                )
            except Exception as e:
                _log.warning(
                    "force-cancel-pg-write-failed",
                    job_id=str(active.job_id),
                    error=str(e),
                )
                # The local cancel is delivered even when the row-side write
                # failed: skipping it let a cancellable actor run untouched
                # into releasing and be released-with-hold while still alive,
                # the exact overlap the hold exists to prevent. The escalation
                # probe is the row-side half of forcing, deliver_first_cancel
                # is the process-side half, and only both together advance the
                # entry (the caller's post-wait pass owns the second half).
                return None
            if not escalated and active.cancel_origin is not CancelOrigin.OPERATOR:
                # A false escalation can mean the row already reached FORCED
                # under another writer, not that no operator request exists.
                # Read the effective dual-carrier request (shared once across
                # this FORCING pass) before choosing the deploy's release path;
                # a moved/terminal row has no match.
                try:
                    flags = await _shared_poll_cancel_flags()
                except Exception as exc:
                    _log.warning(
                        "force-cancel-pg-write-failed",
                        job_id=str(active.job_id),
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
                    return None
                if isinstance(flags, list):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the protocol returns a list, but lightweight shutdown test doubles may return a Mock instead; treating that shape as no matching request keeps the fallback safe.
                    escalated = any(
                        flag.job_id == active.job_id
                        and flag.cancel_phase >= CancelPhase.COOPERATIVE
                        for flag in flags
                    )
            if escalated and active.cancel_origin is not CancelOrigin.OPERATOR:
                # The probe can be the FIRST observer of the operator's
                # request (the row's column or legacy metadata carrier was
                # still live, so the poll's phase-1 arm never saw it). Deliver that
                # observation WHOLE: the operator's record is stamped onto
                # the attempt before the origin flip, so the body this arm
                # cancels reads one coherent state and no later tick has to
                # fill in a reason/principal for an attempt that is already
                # unwinding. Why the function-level import: taskq.worker.cancel
                # imports ShutdownPhase and the registry from here.
                from taskq.worker.cancel import hydrate_operator_record

                await hydrate_operator_record(deps, worker_id, active)
                # The metadata read yields to the heartbeat. If that tick took
                # the operator takeover first, it also recorded the request;
                # only a probe still seeing a non-OPERATOR origin is the first observer.
                first_operator_observation = active.cancel_origin is not CancelOrigin.OPERATOR  # pyright: ignore[reportUnnecessaryComparison]  # Why: the heartbeat can take the operator origin while this probe awaits its metadata read.
                active.cancel_origin = CancelOrigin.OPERATOR
                active.ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: the orchestrator is the designated shutdown-side writer of the context's origin stamp (per the field's contract).
                active.ctx.cancel_event.set()
                active.ctx._abort_requested.set()  # pyright: ignore[reportPrivateUsage]  # Why: set alongside cancel_origin so late-registered async/sync actors never observe OPERATOR with cancellation_requested=False.
                if first_operator_observation:
                    # Count the request the worker now acts on; the OPERATOR
                    # stamp closes the controller's first-observation arms, so
                    # no later tick or probe can count it a second time.
                    record_cancel_actored(active.ctx.actor)
                    _log.info(
                        "force-cancel-escalation-observed-operator-cancel",
                        kind="cancel_origin",
                        job_id=str(active.job_id),
                        worker_id=str(worker_id),
                    )
            return escalated

        # The row-side half of every entry runs concurrently under the one
        # remaining-budget clock: a serial walk is unfair (one stalled write
        # spends every later entry's share) and unbounded (N claims, N writes,
        # no budget). A local FORCED stamp can describe an escalation whose
        # heartbeat transaction rolled back, so those entries probe too: the
        # write re-issues a live request on either carrier, while an already-durable phase-2 row
        # simply returns False.
        probes = {
            asyncio.create_task(
                _probe(active), name=f"shutdown-force-probe:{active.job_id}"
            ): active.job_id
            for active in deps.active_jobs.all()
            if active.cancel_phase <= CancelPhase.FORCED
        }
        try:
            escalated_by_job = await _run_bounded(probes, force_budget, phase="FORCING")
        finally:
            if shared_poll_task is not None:
                if not shared_poll_task.done():
                    shared_poll_task.cancel()
                    done_poll, pending_poll = await asyncio.wait(
                        {shared_poll_task}, timeout=_STRAGGLER_JOIN_GRACE_SECONDS
                    )
                    for pending_task in pending_poll:
                        pending_task.add_done_callback(_retrieve_detached_outcome)
                    if done_poll:
                        _retrieve_detached_outcome(shared_poll_task)
                else:
                    _retrieve_detached_outcome(shared_poll_task)

        # The process-side half of forcing for every entry the drain has not
        # already taken over, run outside the budget clock: the local cancel
        # must not be lost to an exhausted or timed-out PG write.
        for active in deps.active_jobs.all():
            # The abandon drain owns an entry already queued for abandonment:
            # its mark_abandoned write is the terminal verdict, and cancelling
            # here would unwind and deregister the entry while that write may
            # still roll back.
            if active.cancel_phase >= CancelPhase.ABANDON_PENDING:
                continue
            escalated = escalated_by_job.get(active.job_id)
            if (
                escalated is False
                and active.cancel_origin is CancelOrigin.OPERATOR
                and active.cancel_phase < CancelPhase.FORCED
            ):
                # Not when the phase already reached forced while the probes
                # ran: the controller's escalation won that race, and this
                # probe losing to it is not the vanished-bookkeeping shape the
                # warning exists for.
                _log.warning(
                    "force-cancel-escalation-unmatched",
                    job_id=str(active.job_id),
                    worker_id=str(worker_id),
                )
            # The delivery is first-delivery-only, so a consumer already
            # unwinding its terminal write is left alone. The probe above is
            # still required for a locally-forced entry whose escalation
            # rolled back; the PG-observation fast-advance can also raise an
            # entry to forced without cancelling anything.
            if deliver_first_cancel(active.task):
                deliveries_delivered += 1
            else:
                deliveries_refused += 1
                _log.debug(
                    "force-cancel-delivery-refused",
                    kind="cancel_delivery",
                    job_id=str(active.job_id),
                    worker_id=str(worker_id),
                    cancel_phase=int(active.cancel_phase),
                    deliveries_refused=deliveries_refused,
                )
            if active.cancel_phase < CancelPhase.FORCED:
                active.cancel_phase = CancelPhase.FORCED

        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="FORCING",
            active_jobs_count=deps.active_jobs.count(),
            deliveries_delivered=deliveries_delivered,
            deliveries_refused=deliveries_refused,
            # The probes that never answered: an exhausted budget cancels them
            # before their first step, so the phase's row-side half did not
            # run for those entries. ``probes_failed`` is the subset whose
            # write raised (already warned): it ran and could not answer.
            unprobed=len(probes) - len(escalated_by_job),
            probes_failed=sum(1 for value in escalated_by_job.values() if value is None),
            elapsed_seconds=loop.time() - t0,
        )

        deadline = loop.time() + cleanup_grace
        while loop.time() < deadline and deps.active_jobs.count() > 0:  # noqa: ASYNC110  # Why: poll-for-exit with deadline is the intentional design for shutdown phases; the timed grace period cannot be expressed with Event alone.
            await asyncio.sleep(0.1)

        # ── Phase 4: releasing ─────────────────────────────────────────
        # Every entry still registered belongs to an actor that ignored
        # both cancels. The shutdown owes it a release, not a verdict:
        # mark_interrupted hands the row back to the fleet with the spent
        # attempt standing (no refund; the attempt started executing),
        # held behind the rest of this
        # process's termination budget: plus the watchdog's exit tail
        # past the deadline itself (the dump-interval lag before the trip
        # is observed and the bounded flush before os._exit), so no other
        # pod can claim the row while this one might still touch it. The
        # release is ordered before the process dies, never after, and the
        # hold closes the overlap where the row is claimable while the
        # dying process could still touch it.
        deps.shutdown_phase = ShutdownPhase.RELEASING
        hold = _release_hold(deps, settings, loop)
        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="RELEASING",
            active_jobs_count=deps.active_jobs.count(),
            elapsed_seconds=loop.time() - t0,
        )
        release_budget = _phase_budget(deps, settings, loop)

        async def _release(active: "_ActiveJob") -> "_ReleaseTally":
            """One entry's RELEASING disposition, run inside the phase budget."""
            # An operator entry belongs to the cancel ladder, never to a
            # release: one shielded write carrying the operator's own
            # verdict. mark_cancelled, fenced to this worker's attempt
            # (the fence mark_interrupted uses below), not mark_abandoned:
            # an entry still registered here is a consumer whose unwind
            # overran the cleanup grace - the forcing probe escalated its
            # row to phase 2 and delivered its cancel, and the
            # consumer's own mark_cancelled is in flight (the unwind's
            # commit lags the grace under co-tenant load; the system
            # tier's cancel-racing-SIGTERM scenario). Two writers racing
            # different verdicts on one row is the defect: whoever
            # committed first owned the terminal state, so a row the
            # operator cancelled could land `abandoned`. Writing the same
            # verdict from here dissolves the race - one of the two
            # mark_cancelled writes commits, the other's fence no-ops,
            # and the row reads `cancelled` at every timing.
            if active.cancel_origin is CancelOrigin.OPERATOR:
                # A WORKFLOW node row's terminal belongs to the workflow
                # engine (its step ledger, reservation release and completion
                # wake-ups settle with the row); the attempt's own
                # registration says which, so both arms are ONE shielded
                # write with no decision I/O in the cancellable window.
                return await _release_operator_verdict(deps, backend, worker_id, active)
            _buf = deps.progress_buffers.get(active.job_id)
            _seq, _state = _terminal_seq_and_state(_buf)
            try:
                outcome = await shield_with_retrieval(
                    backend.mark_interrupted(
                        active.job_id,
                        worker_id,
                        attempt=active.ctx.attempt,
                        claim_epoch=active.ctx.claim_epoch,
                        hold=hold,
                        progress_seq=_seq,
                        progress_state=_state if _buf is not None and _buf.dirty else None,
                    )
                )
            except asyncio.CancelledError:
                # The shielded write is detached, not awaited: its outcome is
                # unknown when the account is written, which is exactly
                # ``unsettled``.
                return _ReleaseTally(unsettled=1)
            except Exception as exc:
                # No retry, no disown. The row stays running and locked.
                # Its recovery is the lease-expiry reclaim sweep. What
                # keeps that fallback safe is not a settings-load
                # rejection. No such validation exists, by design. Two
                # real protections do the work, and both live in code:
                #
                # 1. The parked consumer's later release write usually
                #    saves the row outright. That park is lease-capped
                #    (WorkerSettings.release_park_lease_cap, applied in
                #    _actor_exit_wait_budget): the cap is exactly the
                #    bound that puts the parked release write ahead of the
                #    earliest lease reclaim for every config that loads.
                #    Do not remove the cap on the belief that startup
                #    validation catches a bad config here. It does not.
                #    With the cap gone, a lease shorter than the
                #    termination budget lets the sweep re-pend this row
                #    while its actor thread still executes.
                # 2. When both writes fail (this one and the consumer's,
                #    whose exhausted retries disown the row), the residue
                #    is the WorkerSettings.release_disown_lease_floor
                #    bound. That one is surfaced as a startup warning by
                #    _emit_startup_warnings, again not a rejection.
                #
                # If you are tempted to add a retry here, first read the
                # mark_cancelled arm's comment in _consumer.py: a retry
                # wait inside this phase races the watchdog's deadline and
                # the teardown that deadline bounds. The sweep is the
                # designed backstop.
                _log.warning(
                    "release-pg-write-failed",
                    job_id=str(active.job_id),
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
                return _ReleaseTally(unsettled=1)
            if outcome == "noop":
                # The fence declined: the row is no longer this worker's to
                # release (its own consumer already terminalised it, or an
                # operator cancel landed on it between forcing and
                # releasing). The row is the arbiter of origin: a
                # cancel-carrying row gets the operator's own verdict -
                # the workflow engine's fenced finalize for a workflow
                # claim, generic mark_cancelled otherwise. Either is the
                # same verdict the consumer's unwind is racing, so only
                # one fence lands. A row that moved to another owner
                # no-ops the fence either way.
                _log.debug(
                    "release-interrupted-noop",
                    job_id=str(active.job_id),
                    worker_id=str(worker_id),
                    cancel_origin=int(active.cancel_origin),
                )
                # ONE disposition for this entry: the operator verdict's own
                # (cancelled / noop / unsettled). Counting the fence refusal
                # here as well reported two dispositions for one entry.
                return await _release_operator_verdict(deps, backend, worker_id, active)
            return _ReleaseTally(released=1)

        # One task per entry, settled concurrently inside the remaining
        # shutdown budget: a stalled claim (up to ten dispatcher round trips on
        # a workflow terminal) must not spend every later entry's share, and
        # the whole phase must not outlive the budget the watchdog counts down.
        release_calls = {
            asyncio.create_task(
                _release(active), name=f"shutdown-release:{active.job_id}"
            ): active.job_id
            for active in deps.active_jobs.all()
        }
        tallies = await _run_bounded(release_calls, release_budget, phase="RELEASING")
        released_count = sum(tally.released for tally in tallies.values())
        noop_count = sum(tally.noop for tally in tallies.values())
        cancelled_count = sum(tally.cancelled for tally in tallies.values())
        # Every started entry lands in exactly one bucket: the tallies that
        # answered, plus the entries whose task answered nothing at all (the
        # budget expired first).
        unsettled_count = sum(tally.unsettled for tally in tallies.values()) + (
            len(release_calls) - len(tallies)
        )
        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="RELEASING",
            released=released_count,
            held_seconds=hold.total_seconds(),
            # The partition's denominator: the entries this phase started, so
            # ``released + noop + cancelled + unsettled == entries`` is
            # checkable from the log line alone.
            entries=len(release_calls),
            noop=noop_count,
            cancelled=cancelled_count,
            # Entries whose write did not answer inside the remaining budget
            # (the watchdog owns their residue), whether the budget expired
            # before the task answered or the write itself was detached/failed.
            # ``noop`` is the clean refusal (a peer settled the row), never a
            # write that did not land. Surfaced so an exhausted phase never
            # reads as a clean one.
            unsettled=unsettled_count,
            elapsed_seconds=loop.time() - t0,
        )

        # ── leader_conn close ──────────────────────────────────
        # Why the owns_leader_conn guard: the ownership contract ("TaskQ
        # never closes caller-owned resources") forbids closing a
        # caller-provided leader_conn even during shutdown. The reference
        # is also left in place for caller-owned conns.
        #
        # By this point the election loop has long been parked: the
        # shutdown-start event (set before draining) is the signal it
        # obeys, and a leader handed the lease over before the drain via
        # its fenced resign. The leader runtime's teardown resign
        # (leader.py's run() finally) stays as the backstop for exits
        # that never run this orchestrator (a sibling crash, a bare
        # cancel of _main); on this path it finds no row of ours and
        # no-ops.
        #
        # Why set → null → close, in that order (two races, one ordering):
        # (a) the bounded close can park for seconds, so shutdown_event is
        # set first to stop the loops still reading this event; the
        # election loop itself parked much earlier, on the shutdown-start
        # event, and cannot swap in a fresh (possibly lock-holding) conn
        # mid-park. (b) the early set also releases
        # _main's ``await shutdown_event.wait()`` inside the
        # open_worker_deps context (the orchestrator is awaited only after
        # that context exits), so the deps exit-stack guard unwinds
        # concurrently with this parked close, nulling before the park is
        # what stops the guard entering a second close_conn_bounded on the
        # same conn (one closer's terminate would abort the other's
        # in-flight close and log a spurious conn-teardown-close-error on
        # real asyncpg). A conn swapped in mid-park keeps its reference
        # (nothing nulls after the park); the exit-stack guard closes it.
        conn = deps.leader_conn
        if conn is not None and deps.owns_leader_conn:
            # Why this can be a module-level import from taskq._close:
            # taskq._close imports nothing from taskq.worker, so the
            # deps↔shutdown cycle (deps imports ShutdownPhase from this
            # module) is not re-introduced. The bounded helper never raises
            # (timeout → terminate, error → log), so a dead PG cannot wedge
            # shutdown on an unbounded close.
            shutdown_event.set()  # stop the election loop before the close park
            # before the park: the deps exit-stack guard unwinds concurrently
            # once shutdown_event is set; it must not enter a second
            # close_conn_bounded on this same conn while the close below is
            # parked.
            deps.leader_conn = None
            await close_conn_bounded(conn, "leader", CLOSE_TIMEOUT_SECS)

        return 0
    finally:
        # ── Signal siblings and exit ───────────────────────────────────
        shutdown_event.set()
        _log.info(
            "shutdown-phase",
            kind="shutdown_phase",
            phase="EXITED",
            active_jobs_count=deps.active_jobs.count(),
            elapsed_seconds=loop.time() - t0,
        )


def install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    deps: "WorkerDeps",
    worker_id: UUID,
    shutdown_event: asyncio.Event,
    escalate_event: asyncio.Event,
    backend: Backend,
    orchestrator_holder: list[asyncio.Task[int]],
) -> None:
    """Register SIGTERM/SIGINT/SIGHUP handlers.

    **SIGTERM/SIGINT**: three-signal escalation counter.  First signal
    schedules ``orchestrate_shutdown`` via ``loop.create_task`` and
    appends the created task to ``orchestrator_holder`` so that ``_main``
    can later await it for the exit code.  Second signal sets
    ``escalate_event`` to fast-advance CANCELLING → FORCING.  Third signal
    calls ``sys.exit(1)`` (Kubernetes SIGKILL is the hard backstop).

    **SIGHUP**: sets ``deps.reload_event`` to signal the hot-reload
    coordinator (:func:`~taskq.worker.deps.reload_credentials`) that a
    credential refresh has been requested. The coordinator runs as a
    sibling task in the worker's ``TaskGroup`` and performs the actual
    pool/connection swap. SIGHUP can be sent multiple times, each one
    sets the event. The coordinator clears the event *before* each
    reload and never after, so a SIGHUP arriving mid-reload (success or
    failure) is honored with exactly one follow-up reload: N signals
    during one reload coalesce into one follow-up, not N. Reload
    requests arriving while shutdown orchestration is in progress
    (``deps.shutdown_phase`` is not NONE) are skipped.

    The signal counter is closure-scoped, each call to this function
    creates a fresh, independent counter.  The handler callable contains
    zero ``await`` or I/O.
    """
    _sig_count = 0

    def _on_shutdown_signal() -> None:
        nonlocal _sig_count
        _sig_count += 1
        if _sig_count == 1:
            # Double-orchestration guard: skip if orchestration is already in progress
            # (e.g., drain monitor triggered first). The _sig_count is
            # not reset, the next SIGTERM correctly escalates the
            # already-running orchestration rather than starting a new one.
            if _orchestration_in_progress(orchestrator_holder, deps):
                return
            task = loop.create_task(
                orchestrate_shutdown(
                    deps,
                    deps.settings,
                    worker_id,
                    shutdown_event,
                    escalate_event,
                    backend=backend,
                )
            )
            orchestrator_holder.append(task)
        elif _sig_count == 2:
            escalate_event.set()
        else:
            sys.exit(1)

    def _on_reload_signal() -> None:
        deps.reload_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _on_shutdown_signal)
        except NotImplementedError:
            _log.warning(
                "signal-handlers-unavailable",
                os_name=os.name,
            )
            return
    # SIGHUP, credential hot-reload. Not available on Windows.
    if hasattr(signal, "SIGHUP"):
        try:
            loop.add_signal_handler(signal.SIGHUP, _on_reload_signal)
        except NotImplementedError:
            _log.warning("sighup-handler-unavailable", os_name=os.name)

    # SIGUSR2, on-demand asyncio task-stack dump (names, coros, await
    # sites; no locals or payload values). Live debugging without an
    # image rebuild. Not available on Windows.
    if hasattr(signal, "SIGUSR2"):

        def _on_dump_signal() -> None:
            dump_task_stacks("sigusr2", detector="sigusr2")

        try:
            loop.add_signal_handler(signal.SIGUSR2, _on_dump_signal)
        except NotImplementedError:
            _log.warning("sigusr2-handler-unavailable", os_name=os.name)
