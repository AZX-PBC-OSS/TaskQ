"""Heartbeat loop and cancel-poll seam.

Each tick acquires one connection from heartbeat_pool, opens a single
transaction, and atomically extends workers.last_seen_at, jobs lock /
heartbeat columns, and reservation_slots leases for jobs locked by this
worker (worker-leased rows only: a non-worker-leased hold carries no lease
to renew, and stamping one onto it would hand the abandonment signal a hold
nobody renews again), except the jobs the worker has disowned
(``WorkerDeps.disowned_jobs``:
finished with, outcome unrecordable), whose leases must lapse so the
reclaim sweep can hand them back. The tick's whole command sequence runs
under one command-timeout budget (see the tick block and
:func:`_lease_renewal_threshold` for the lease-model arithmetic that
depends on it), with a bounded rollback-or-close teardown. The jobs-lock
renewal is threshold-gated (:func:`_lease_renewal_threshold`): a row
whose lease is still comfortably fresh is left alone so a healthy beat
stops paying a non-HOT update per running row per tick, while
rows carrying a per-job ``heartbeat_timeout`` (the reclaim sweep's
heartbeat arm needs their beats fresh) and rows at/under the threshold
renew on every beat. After max_heartbeat_failures consecutive failed
ticks, transient connection failures and unexpected errors alike, with
the count reset only by a fully successful tick, isolate_self
proactively transitions running jobs and signals shutdown.

The job statements are owed, not unconditional: a tick whose worker holds
nothing in memory and has no claim-side activity outstanding (see
:class:`taskq.worker.deps.JobDmlWindow`) runs only the ``workers``
liveness update, because nothing it could renew, reconcile, or poll is
out there under this worker's lock.
"""

import asyncio
import contextlib
import time
from datetime import datetime, timedelta
from typing import cast
from uuid import UUID

import asyncpg
import structlog

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._dsn import dsn_host
from taskq._forkguard import guarded_connection_class, take_parent_fork_event
from taskq._reaper import reap_cancelled_child
from taskq._shield import shield_with_retrieval
from taskq.backend._pg_capabilities import probe_pg_capabilities, require_supported_pg
from taskq.backend._protocol import CancelPhase, JobId
from taskq.backend._records import jsonb_param
from taskq.backend._sql import (
    INSERT_EVENTS_DETAIL_BATCH_SQL,
    build_heartbeat_sql,
    parse_rowcount,
)
from taskq.backend._sql_fragments import ATTEMPT_REFUND_SQL, CALLER_EMIT_HOLD_ROW_SQL
from taskq.backend._sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: isolate and the reclaim sweep must decide a job's budget and its hand-back delay identically, one fragment, no second hand-maintained copy.
    _RECLAIM_ATTEMPTS_BATCH_SQL,
    _RECLAIM_DELAY_SQL,
    _RECLAIM_HAS_BUDGET_SQL,
    WORKFLOW_NODE_ROW_SQL,
)
from taskq.connections import direct_tls_kwargs, role_reaches_pooler
from taskq.constants import (
    ERROR_CLASS_HEARTBEAT_LOST,
    require_schema,
)
from taskq.context import CancelOrigin
from taskq.obs import (
    get_logger,
    get_meter,
    record_heartbeat_miss,
    record_lease_renewal_skipped,
    record_lock_expires_in_seconds,
    update_heartbeat_consecutive_failures,
)
from taskq.worker._cancel_delivery import deliver_first_cancel
from taskq.worker._registration import reregister_worker
from taskq.worker._transient import TRANSIENT_PG_ERRORS
from taskq.worker.cancel import CancelController
from taskq.worker.deps import WorkerDeps

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_meter = get_meter()

#: The fraction of ``heartbeat_interval`` a failed tick waits before its
#: prompt retry. A failed tick is not a beat - the one-beat-per-interval
#: cadence promise counts beats, and a tick that raised stamped nothing -
#: so the failed tick must not also consume the full inter-beat sleep:
#: that made the gap between good beats after one transient blip twice
#: the interval, exactly the ``heartbeat_timeout >= 2x interval`` floor
#: the ops guidance calls safe, and a sweep running in the
#: deadline-crossing window reclaimed a live, lease-valid worker. The
#: retry waits a quarter interval: prompt enough that the recovery beat
#: lands at ``<= (1 + this) * interval`` (comfortably inside the 2x
#: floor), bounded so repeated failures never spin (each failure pays
#: the backoff again, and the tick's own pool acquire is bounded at the
#: interval), and small enough that the failed-cycle gap stays under the
#: ``interval + heartbeat_command_timeout`` worst-beat-cycle the lease
#: arithmetic sizes against (see _lease_renewal_threshold - the bound is
#: unchanged by this pacing, every failed cycle only gets shorter).
_FAILED_TICK_RETRY_FRACTION = 0.25

#: How long a sustained at-risk skip stays quiet after its WARNING. The first
#: committed beat that sees an at-risk skip warns immediately; while the hold
#: persists the reminder repeats at most this often (the counter stays exact on
#: every beat). A caller-owned transaction can hold one row for minutes, and one
#: warning per beat would bury the signal it exists to give.
_SKIPPED_WARNING_REMINDER_S = 60.0


def _lease_renewal_threshold(
    lock_lease: timedelta,
    heartbeat_interval: float,
    max_heartbeat_failures: int,
    heartbeat_command_timeout: float,
) -> timedelta:
    """The remaining-lease floor below which the heartbeat renews a row.

    Renewing every held row on every beat rewrites ``lock_expires_at`` ,
    the key of ``jobs_running_lock_expires_idx``, so every beat is a
    non-HOT update per running row (new index entries in every index a
    running row satisfies, fleet-wide, forever). Renewing only
    rows whose remaining lease is at or under this threshold spaces the
    rewrites out instead of paying them every beat.

    Sizing, measured against the ENFORCED failed-tick bound, not a
    hoped-for one. The heartbeat's tick runs its whole command sequence
    (BEGIN, the three writes, the still-held probe, the cancel hook's
    statements, COMMIT) under one ``asyncio.timeout(
    heartbeat_command_timeout)`` budget, and its teardown - the
    rollback and the bounded close - SHARES that one budget's remainder
    (the close's bound is recomputed from the deadline at its own
    instant, never a second full budget). A failed tick is therefore
    bounded by, with every term enforced:

    * the pool acquire: at most ``heartbeat_interval`` (its own timeout;
      an acquire that takes the whole timeout fails the tick with no
      commands and no teardown at all);
    * the command sequence PLUS its teardown: at most one
      ``heartbeat_command_timeout`` (the budget, shared).

    so a failed tick costs at most ``acquire + budget`` and the worst
    failed cycle (tick start to tick start) is
    ``heartbeat_interval + heartbeat_command_timeout``. The cascade to
    the isolate decision adds one more span the failed cycles do not
    cover: the last good beat's TAIL, from its renewal point (mid-tick,
    where the gate re-stamped the lease) to the next tick's start -
    bounded by ``max(heartbeat_interval, heartbeat_command_timeout)``
    (the cadence when the last beat was cheap, the budget's remainder
    when the acquire ate most of it). The floor is that tail plus
    ``(F+1)`` failed cycles, the loop isolates on the (F+1)-th
    consecutive failure, and the lease must still be valid at that
    decision.

    A premise: a failed tick is not bounded by
    "acquire-block then a timed-out command"
    (interval + one command timeout): the tick
    issues >= 3 commands each separately bounded by the pool's
    per-query command timeout, and the transaction's teardown adds its
    own round trip, so a brownout tick (a contended acquire, then two
    just-under-timeout statements, then a timeout) lasted acquire +
    ~3 command-timeouts, which a floor of (F+1) * (interval +
    command_timeout) without the tail term did not cover: a legal skip at 49.5s of a 60s lease
    followed by four such failed ticks let the lease expire 3.2-9.2s
    before the isolate decision while the unconditional renewal
    survived. The per-tick command budget above makes the bound true by
    enforcement, and this floor sizes against it.
    * The integration attack measured the ENFORCED
      cascade with worst-case ticks - a stalled-but-successful acquire,
      a budget-cut sequence, a teardown close stalling to its bound -
      and found the observed cascade running PAST the validator's own
      floor: the accounting counted (F+1) failed cycles from the last
      renewal but not the last good beat's tail, and a teardown whose
      close burned a SECOND full command budget after the
      rollback had consumed the remainder (the measured cascade:
      2.758s against a 2.4s floor at F=2, I=0.5, c=0.15). The
      shared-remainder teardown makes the per-tick cost
      ``acquire + one budget`` by enforcement, and the tail term in the
      floor below makes the accounting cover the measured span.

    Consequences, stated directly:

    * Healthy beats: a skip happens only while remaining > threshold, so
      the next beat's remaining is > ``threshold - worst_beat_gap``; at
      the floor that is ``F * worst_beat_gap + tail`` (>= one full worst
      gap for F >= 1), a healthy-but-slow worker never lets a lease
      lapse.
    * The failure cascade: the worst case is a skip at remaining
      ``threshold + eps`` followed by the last good beat's tail and
      ``F+1`` failed beats, each cycle STRICTLY under one worst gap
      (an acquire that consumed its whole timeout fails with no
      commands and no teardown, a cycle of exactly the interval; a tick
      that ran commands consumed strictly less than its whole acquire
      allowance). The lease at the isolate decision is then > 0 by
      construction, and a worker that recovers after F failures still
      holds a full worst gap of lease and renews it.
    * At the DEFAULT settings the floor is
      ``10 + 4 * (10 + 2) = 58s`` against a 60s lease: the gate renews
      every beat, byte-identical cadence to the unconditional renewal
      (a beat consumes the 10s interval, the lease-threshold slack is
      2s, so no row is ever far enough above the threshold to skip),
      and the enforced budget independently makes the default-config
      cascade survivable with margin (the tail 10s + 4 cycles x 12s =
      58s against the 60s lease), which the un-enforced per-statement
      bound (statement-count-dependent, up to ``interval + (k+1) *
      command_timeout`` per tick) is not.
    * The gate saves again from ``lock_lease`` ≈ 70s upward (2x at 70,
      4x at 90, and the ``lock_lease / 2`` arm dominates from ≈ 112,
      giving ~6x at 120+). Raising ``heartbeat_command_timeout`` (for a
      loaded or cross-region Postgres whose beat needs more than one
      command-timeout in total) raises the floor with it, the gate
      harvests only slack that actually exists.
    * Whenever the floor meets or exceeds the lease itself, the gate
      renews every row on every beat, zero savings, exactly the
      unconditional behaviour, because there is no slack that is safe to
      harvest.

    The comparison itself is server-side (``lock_expires_at <=
    statement_timestamp() + $4`` in the gated statement), on the clock
    that stamped the lease - worker-clock skew cannot move the
    threshold. ``statement_timestamp()`` rather than
    ``clock_timestamp()`` is deliberate: the VOLATILE
    ``clock_timestamp()`` bound cannot be an index condition, and the
    gated renewal's expiry arm must drive
    ``jobs_running_lock_expires_idx`` as an Index Cond to stay O(due
    rows) instead of O(held rows) per beat (see
    UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE and backend/_sweeps.py's
    module docstring, whose sweep made the same trade for the same
    reason). ``statement_timestamp()`` is the same server clock, read
    at the renewal statement's start - at most the tick's
    in-transaction elapsed time (bounded by the command budget,
    milliseconds) earlier than a ``clock_timestamp()`` read, which can
    only make the gate renew EARLIER, the strictly safe direction of
    that error.

    Pacing correction: a FAILED tick is not a
    beat. After a tick that raised, the loop retries promptly, after
    ``min(remaining, _FAILED_TICK_RETRY_FRACTION * interval)`` rather than
    the full remaining interval - so the worst-case arithmetic above is
    derived against that pacing. A failed cycle's gap is
    ``duration + min(max(0, interval - duration), retry_backoff)``, which
    is bounded by ``max(interval, duration)``: a fast failed tick (the
    common transient shape - a refused connection, an immediately-raised
    acquire) gaps at ``duration + retry_backoff`` (< the interval),
    a failed tick that consumed its whole acquire allowance gaps at
    exactly the interval, and a tick that ran past the interval gaps at
    its own duration. The worst failed cycle is unchanged in SHAPE - a
    failed tick still costs at most ``acquire + budget`` = up to
    ``heartbeat_interval + heartbeat_command_timeout``, and the failed
    cycle is bounded by ``max(interval, duration)`` - so the
    floor formula and every number above stay true; the prompt retry
    only ever SHORTENS failed cycles, and every bound here is an
    upper bound on the cascade's wall clock. What the retry buys is
    the recovery side of the ledger: after one transient blip the next
    GOOD beat lands within ``(1 + _FAILED_TICK_RETRY_FRACTION) *
    interval`` of the last one instead of at twice the interval, which
    is what makes the ops guidance's ``heartbeat_timeout >= 2x
    interval`` sizing actually tolerate the blip it exists to absorb
    (see the wait block at the bottom of ``heartbeat_loop``).
    """
    worst_beat_gap = heartbeat_interval + heartbeat_command_timeout
    # The last good beat's tail: from its renewal point (mid-tick) to
    # the next tick's start - the cadence when the last beat was cheap,
    # the budget's remainder when the acquire ate most of it.
    last_beat_tail = max(heartbeat_interval, heartbeat_command_timeout)
    safety_floor = timedelta(
        seconds=last_beat_tail + (max_heartbeat_failures + 1) * worst_beat_gap,
    )
    return max(safety_floor, lock_lease / 2)


# Which disowned ids still name a running row locked to this worker: the
# rest have been reclaimed (re-pended, or claimed by another worker) and
# leave the set. Only issued on a tick whose set is non-empty.
_SELECT_STILL_HELD_SQL_TEMPLATE = (
    'SELECT id FROM "{schema}".jobs '
    "WHERE id = ANY($1::uuid[]) AND locked_by_worker = $2 AND status = 'running'"
)
# The claim-loss reconcile: rows this worker claimed (running, locked
# here, ``started_at`` stamped by the claim CTE) that no in-memory
# structure holds - no registry entry, no claim intent, never queued,
# never disowned. Exactly one producer-side event loses the ids: a
# ``dispatch_batch`` whose commit landed server-side but whose response
# died with the connection (the transient arm logs
# ``dispatch-batch-transient`` and moves on). Unreconciled, the renewal
# below keeps such a row's lease alive for as long as the process
# lives - the lock-lease-expiry backstop can never fire and the job is
# lost (the grand-mixin soak's settle-timeout signature: running rows
# the heartbeat itself extends). The probe disowns what it finds: the
# renewal stops (the shared exclusion core), the lease lapses within
# one lease of the disown, and Sweep 1 reclaims the row with its own
# attempt rows, reclaim events and budget predicates - the recovery
# every "recovers by lock-lease expiry" docstring already promises.
#
# The disown refunds the claim-time increment. Dispatch stamps
# ``attempt = j.attempt + 1`` at claim (backend/_dispatch_sql.py), before
# any actor sees the job, and this reconcile's rows are exactly the ones
# the increment was charged for and no execution ever covered: no
# registry entry means no actor, no intent means no take, never queued
# means never handed out. Without the refund, the disowned row carries
# the charged attempt into Sweep 1's budget predicate, and a
# ``max_attempts=1`` job (or a ``non_retryable`` one at its budget edge)
# terminalises 'crashed' there having never executed, with a crashed
# ``job_attempts`` row asserting the execution and attributing it to a
# worker that never held a running actor (issue 458's measured record).
# The refund is the shutdown drain's rule, applied at the same
# discriminator: a claim that never reached an actor bought nothing, so
# it spends nothing (worker/shutdown.py's ``drain_local_queue_to_pending``,
# the third sink for a lost grip, refunds through the same
# ``ATTEMPT_REFUND_SQL`` fragment this statement reuses - one fragment,
# the alias-qualified spelling, for every never-started hand-back).
#
# The row itself stays ``running`` and locked: unlike the drain, which
# re-pends and hands the row to the fleet directly, the reconcile's tick
# has already run its renewal, so the disowned row keeps the lease it
# holds until it lapses and Sweep 1 owns the reclaim with its own
# attempt rows, reclaim events and budget predicates (issue 418's
# recovery contract, preserved).
#
# The refund is exactly-once per claim. Within a process the tick's
# exclusion array folds the disowned set, so the refunded row stops
# matching. Across a worker restart ``disowned_jobs`` is empty and the
# row still satisfies this predicate, so the statement un-stamps
# ``started_at`` as it refunds: the claim's stamp named an execution that
# never started, and with it gone the ``started_at <`` bound below stops
# matching the row whatever id re-probes it. NULL is the honest value,
# the same "never started" the attempt-ledger arms already exclude (the
# sweep's reclaim INSERT fences a NULL stamp out of the ledger entirely -
# the standing-claim fence in _sweeps.py's _SWEEP_1_ATTEMPTS_BATCH_SQL: a
# refunded number records no attempt row, so the next claim's re-mint of
# the number cannot double-count - and the next claim stamps it fresh),
# so no reader learns a new shape - only the fabrication goes away.
#
# The reconcile never touches a phase-carrying row (``cancel_phase <> 0``).
# The cancel ladder's poll owns those rows - mark_retry's header grants
# every phase-carrying row to the ladder ("a phase-carrying row matches no
# arm ... for the cancel ladder to terminalise") - and the ladder's
# unheld walk abandons them within the graces, its fused attempt INSERT
# writing the ledger row of whatever attempt the row carries. The
# reconcile's predicate cannot see that distinction: a cancel-fenced
# outcome write (the body ran, the write matched no arm, the consumer's
# finally deregistered) leaves the row running, locked here, carrying its
# phase, held by NOTHING - every in-memory exclusion passes, and once the
# claim-stamped started_at ages past the lease the reconcile reads the
# executed attempt as "a claim that never reached an actor" and refunds
# it. The refund steals the ledger row the abandon's INSERT is about to
# write, and the un-stamp poisons that INSERT besides: job_attempts.
# started_at is not NULL, the abandon's fused write raises
# NotNullViolationError, the drain re-queues and re-raises, the heartbeat
# burns its failure budget on the same poisoned row every tick, and the
# isolate it finally declares fails the same way - one fenced row under a
# tight lease wedges the worker's heartbeat loop and strands the row
# (running, attempt refunded, started_at NULL, no ledger, no owner). The
# phase-carve-out hands the row back to the writer the header already
# named: the walk escalates and abandons it, ledger and effects balance.
# A phase-0 row carrying a bare cancel_requested_at (no real writer
# produces that shape - the request-carrying writers stamp phase 1
# together) stays reconcile-eligible on purpose: the walk's arms key on
# the phase, so only a phase-carrying row is provably the ladder's.
#
# the registry is not the only proof an attempt started - the attempt ledger is
# the durable one. The isolate-self write (this module's shutdown path), the
# sweep's reclaim INSERT and a retried terminal write each record (job_id,
# attempt) before their row's charge is settled, and a body whose session died
# under connection chaos drops its registry entry while that record stands.
# Refunding such a row erases the executed attempt's charge while the ledger
# keeps it: the counter and the ledger diverge (the soak's reconciliation pin
# reads exactly that divergence as a double-applied claim), and the next claim
# revisits the attempt number the PK already carries - the collision the
# ATTEMPT_REFUND_SQL fragment's safety argument explicitly excludes ("a
# non-terminal release writes no job_attempts row"). The conjunct enforces the
# fragment's premise with data: a row the ledger has recorded is a started
# attempt, its charge stands, and the lease lapse - not this refund - owns its
# reclaim. The designed refund (a claim whose reply was lost before any actor,
# registry entry or ledger row existed) matches nothing here and proceeds
# unchanged.
_RECONCILE_LOST_CLAIMS_SQL_TEMPLATE = (
    'UPDATE "{schema}".jobs j SET '  # noqa: S608  # Why: schema validated against _IDENT_RE before interpolation; asyncpg has no parameter binding for identifiers (the still-held template's same shape).
    # A lost claim carrying a pre-column workflow cancel transfers to the
    # disowned set so its lease can lapse into the engine's recovery, but its
    # attempt identity is NOT refunded: that terminal still needs the real
    # attempt and start instant. Every other eligible row keeps the ordinary
    # never-started refund. Vanilla metadata is deliberately not a match.
    f"attempt = CASE WHEN {{workflow_node}} AND j.metadata ? 'cancel_phase' "
    f"THEN j.attempt ELSE {ATTEMPT_REFUND_SQL} END, "
    "started_at = CASE WHEN {workflow_node} AND j.metadata ? 'cancel_phase' "
    "THEN j.started_at ELSE NULL END "
    "WHERE j.locked_by_worker = $1 AND j.status = 'running' "
    "AND j.cancel_phase = 0 "
    "AND NOT (j.id = ANY($2::uuid[])) "
    "AND j.started_at < clock_timestamp() - $3::interval "
    "AND NOT EXISTS ("
    '    SELECT 1 FROM "{schema}".job_attempts a'
    "    WHERE a.job_id = j.id AND a.attempt = j.attempt"
    ") "
    "RETURNING j.id"
).replace("{workflow_node}", WORKFLOW_NODE_ROW_SQL)
_tick_duration = _meter.create_histogram(
    name="taskq.heartbeat.tick_duration_seconds",
    unit="s",
    description="Wall-clock seconds for one heartbeat tick.",
    # Sub-second scaled: a healthy tick is a few statements (the tick's
    # own budget is heartbeat_command_timeout); the SDK's default
    # 0..10000 boundaries render every healthy tick as one le=5 sample.
    explicit_bucket_boundaries_advisory=(
        0.0005,
        0.001,
        0.0025,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
        10.0,
    ),
)
# Bounded buckets: the value is a fraction in [0, 1], so the boundary set
# covers the whole range and nothing spills into an unbounded tail. One
# sample per heartbeat window (drained at the tick's metadata merge), not
# per beat of the underlying sampler: the distribution answers "what share
# of windows was this loop mostly idle in", the same granularity the
# windowed stall tally publishes at.
_loop_idle_fraction = _meter.create_histogram(
    name="taskq.worker.loop_idle_fraction",
    unit="1",
    description="Sampled idle fraction of this worker's event loop, one "
    "sample per heartbeat window: the share of the lag watchdog's polls "
    "in the window whose event-loop thread was parked in its idle "
    "selector wait (the CPython asyncio loop's no-ready-callbacks state; "
    "the zero-timeout select of a mid-dispatch loop is classified busy "
    "via the _run_once frame's timeout local), "
    "published beside the windowed stall tally in the workers row "
    "metadata. A sampled proportion, not an integral: sub-interval busy "
    "bursts below the watchdog poll cadence are invisible, unreadable "
    "frame samples count as not parked (samples_unreadable in the "
    "metadata carries that share), and the signal measures the loop "
    "thread, not job concurrency. Read beside the windowed stall tally: "
    "a window with stalls attributed and a low idle fraction is a loop "
    "with no spare scheduling capacity; a healed worker's idle fraction "
    "recovers while its cumulative stall counts stand still.",
    explicit_bucket_boundaries_advisory=(
        0.0,
        0.05,
        0.1,
        0.2,
        0.3,
        0.4,
        0.5,
        0.6,
        0.7,
        0.8,
        0.9,
        1.0,
    ),
)


def _observe_skipped_renewals(
    worker_id: UUID,
    *,
    skipped: int,
    at_risk_skipped: int,
    safe_skipped: int,
    soonest_remaining_s: object,
    next_beat_gap_s: float,
    warn: bool,
) -> None:
    """Report the due leases this beat's lock-first renewal stepped over.

    The renewal takes ``FOR NO KEY UPDATE ... SKIP LOCKED``, so a row another
    transaction holds is skipped instead of waited for (the waiting shape
    stalled the whole beat into self-isolation). The skip is counted, split by
    the fact that matters: a skipped row whose earliest reclaim deadline — its
    lock lease, or an active per-job ``heartbeat_timeout`` deadline when that
    is sooner — falls under the worst gap to the next beat (``interval +
    heartbeat_command_timeout``) lapses before any beat can renew it, so the
    reclaim sweep will hand back a job this worker still holds. A skipped row
    with a comfortable deadline — another writer's short statement, a reclaim
    mid-flight — is counted without alarm.

    The counter is recorded on EVERY committed beat, exactly, with each row
    attributed to its own class (the instrument is declared ``unit="{row}"``).
    The WARNING is *warn*'s caller's decision: a sustained caller hold makes
    this beat at risk indefinitely, and one warning per beat is a flood an
    operator learns to ignore.

    ``skipped_min_remaining_s`` is the statement's server-side measurement of
    the soonest effective deadline (a row with no lease reads as already
    lapsed): the reclaim's own clock, never a client timestamp.
    """
    if at_risk_skipped:
        record_lease_renewal_skipped(at_risk_skipped, at_risk=True)
    if safe_skipped:
        record_lease_renewal_skipped(safe_skipped, at_risk=False)
    if not skipped:
        return
    remaining_s: float | None = None
    if soonest_remaining_s is not None:
        remaining_s = float(cast("float", soonest_remaining_s))
    if warn and at_risk_skipped:
        logger.warning(
            "heartbeat-lease-renewal-skipped",
            kind="state_change",
            worker_id=str(worker_id),
            skipped=skipped,
            skipped_at_risk=at_risk_skipped,
            skipped_safe=safe_skipped,
            skipped_min_remaining_s=round(remaining_s, 3) if remaining_s is not None else None,
            next_beat_gap_s=round(next_beat_gap_s, 3),
            detail=(
                "a due job-lock lease could not be renewed this beat (the "
                "row is held by another transaction) and the row's earliest "
                "reclaim deadline (lock lease or heartbeat_timeout) passes "
                "before the next beat; the reclaim sweep may hand the job back"
            ),
        )
    else:
        logger.debug(
            "heartbeat-lease-renewal-skipped-benign",
            worker_id=str(worker_id),
            skipped=skipped,
            skipped_at_risk=at_risk_skipped,
            skipped_safe=safe_skipped,
            skipped_min_remaining_s=(round(remaining_s, 3) if remaining_s is not None else None),
        )


async def _failed_tick_ledger(
    deps: WorkerDeps,
    worker_id: UUID,
    shutdown: asyncio.Event,
    exc: BaseException,
) -> bool:
    """Record a failed heartbeat tick and decide whether the worker isolates.

    both failure arms of the tick funnel here, the transient arm (a PG
    blip: connection loss, 40001, a timeout) and the unexpected arm
    (anything else). The ledger is deliberately one threshold, not two: a
    persistent non-transient fault (a REVOKE'd UPDATE, a driver contract
    violation) fails every tick exactly as a dead PG does, and a
    two-threshold ledger (the transient arm counts, the unexpected
    arm only logs) would let such a fault loop forever on a worker that
    looked perfectly healthy: ``heartbeat_failures`` pinned at 0, the
    consecutive-failures gauge at 0, ``record_heartbeat_miss`` never
    called, /ready green with no reasons, while the lock expired
    underneath every running job and the reclaim sweep handed them back.
    Both arms now share ``max_heartbeat_failures``, the
    consecutive-failures gauge, the miss counter, the halfway early
    warning, and the isolate decision; only a fully successful tick
    resets the count (the loop body's own reset, the same
    reset-on-success contract :class:`UnexpectedLoopErrorGuard` enforces
    for the leader loops).

    Why not wrap this loop in :class:`UnexpectedLoopErrorGuard` as the
    leader loops are: the guard's contract is deliberately fatal, it
    re-raises into the worker TaskGroup and leaves recovery to the
    lease-expiry sweeps. The heartbeat's failure doctrine is older and
    stronger than the guard's, and it is the right one for THIS loop:
    ``isolate_self`` proactively transitions the running rows (pending /
    crashed / cancelled, with ``HeartbeatLost`` attempt rows) on a fresh
    direct connection before signalling shutdown, because the loop that
    keeps every lease alive is the one component that must never die by
    exception. The lease arithmetic also binds to this one threshold:
    :func:`_lease_renewal_threshold` sizes the renewal gate against
    ``max_heartbeat_failures + 1`` failed beats, so a second, independent
    budget for the unexpected arm would desynchronise the isolate
    decision from the very floor the ``lock_lease`` invariant enforces.

    The in-tx cancel-hook failure keeps its carve-out: it increments
    ``deps.heartbeat_failures`` itself, then re-raises as ``OSError``,
    which the transient arm classifies. The transient call site guards its
    own increment on the ``_in_tx_failed`` flag - when the in-tx hook
    already counted this tick, the arm skips the second increment so the
    tick counts exactly once - and then funnels into this ledger either
    way, so the miss record, the early warning, and the isolate decision
    run for every failed tick.

    Returns True when the threshold tripped and isolate_self ran; the
    caller exits the loop.
    """
    # A tick that did not commit still owes its job statements: the reconcile
    # and the cancel poll it was running did not land, so the next beat must
    # run them whatever the in-memory hold maps say (see JobDmlWindow).
    deps.job_dml_window.note()
    record_heartbeat_miss(str(worker_id))
    early_warn_threshold = deps.settings.max_heartbeat_failures // 2
    if early_warn_threshold > 0 and deps.heartbeat_failures == early_warn_threshold:
        logger.warning(
            "heartbeat-failures-approaching-limit",
            worker_id=str(worker_id),
            consecutive_failures=deps.heartbeat_failures,
            max_heartbeat_failures=deps.settings.max_heartbeat_failures,
            error_class=type(exc).__name__,
        )
    if deps.heartbeat_failures > deps.settings.max_heartbeat_failures:
        await isolate_self(deps, worker_id, shutdown)
        return True
    return False


async def heartbeat_loop(
    deps: WorkerDeps,
    worker_id: UUID,
    shutdown: asyncio.Event,
    *,
    cancel_controller: CancelController | None = None,
    cancel_wake_event: asyncio.Event | None = None,
) -> None:
    # Every elapsed time this loop measures comes from the loop's own clock,
    # the same clock asyncio.timeout and asyncio.sleep wait on: one clock
    # domain means the command budget's deadline and the timer that enforces
    # it can never disagree, and the cadence is drivable in tests.
    loop = asyncio.get_running_loop()
    interval = deps.settings.heartbeat_interval
    lock_lease = timedelta(seconds=deps.settings.lock_lease)
    schema = deps.settings.schema_name
    # The tick's single command budget: one
    # heartbeat_command_timeout for the tick's whole command sequence
    # (begin + writes + probes + hook + COMMIT, and the post-tx drain's
    # share). See the tick block below for why the sequence, not each
    # statement, is the unit the lease model needs bounded.
    tick_command_budget = deps.settings.heartbeat_command_timeout
    # The renewal threshold: a healthy beat only rewrites leases
    # whose remaining time is at or under this. See
    # _lease_renewal_threshold for the sizing derivation (against the
    # tick budget's enforced bound) and the failure-cascade margin
    # proof.
    renewal_threshold = _lease_renewal_threshold(
        lock_lease,
        interval,
        deps.settings.max_heartbeat_failures,
        deps.settings.heartbeat_command_timeout,
    )
    # The worst gap between this beat's renewal and the next one (the lease
    # model's own ``worst_beat_gap`` term, see _lease_renewal_threshold): a
    # renewal the winner set had to SKIP leaves a row whose earliest reclaim
    # deadline (lock lease or an active heartbeat_timeout) may pass before the
    # next beat can renew it, and that is the shape the alarm in
    # _observe_skipped_renewals names.
    renewal_at_risk_gap_s = interval + tick_command_budget
    (
        update_worker_liveness_sql,
        update_jobs_lock_sql,
        update_reservation_leases_sql,
    ) = build_heartbeat_sql(schema, renewal_threshold=renewal_threshold)
    select_still_held_sql = _SELECT_STILL_HELD_SQL_TEMPLATE.format(schema=schema)
    refund_lost_claims_sql = _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE.format(schema=schema)

    # The age a lost claim must reach before the reconcile can see it: the
    # window that keeps the tick's job statements owed closes on the beat
    # that sweeps past it (see JobDmlWindow). Add a small clock-skew cushion
    # over lock_lease so minor drift between Python's monotonic clock and
    # PostgreSQL's wall clock (clock_timestamp()) cannot settle the window
    # one beat too early.
    job_dml_window = deps.job_dml_window
    job_dml_aging = lock_lease.total_seconds() + min(interval, 2.0)
    # The first beat of a loop is always a full beat: a fresh (or reloaded)
    # process has no observation yet of which rows it holds.
    job_dml_window.note()
    # The registry's release count as of the last beat. A hold that ended
    # between two beats has left every map by the time the next tick reads
    # them, and only the count shows it happened.
    observed_holds_released: int = deps.active_jobs.holds_released()

    # Loop-clock stamp of the last jobs-lock renewal that landed: the
    # reference the next tick measures its remaining lease against. None
    # until the first renewal, there is nothing to measure before it.
    last_renewal_at: float | None = None
    # Loop-clock stamp of the last at-risk-skip WARNING. A caller hold that
    # outlives many beats would otherwise warn on every beat; the warning
    # fires on entry and then at most once per reminder interval while the
    # hold persists, and re-arms as soon as a committed beat sees no at-risk
    # skip. The counter stays exact on every beat either way.
    skipped_warning_at: float | None = None
    while not shutdown.is_set():
        _fork_at = take_parent_fork_event()
        if _fork_at is not None:
            # The loop's guaranteed cadence is what makes this the fork
            # report's floor: even a worker idle between jobs learns of a
            # fork within one interval. The parent keeps running - its
            # connections were not written by the child unless the child
            # used them too, and a protocol-dead pooled connection is
            # discarded and rebuilt by the pool - but the operator now has
            # the one line that says a fork happened and what it inherited.
            logger.error(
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
        deps.liveness.tick("heartbeat", period=interval)
        _in_tx_failed = False
        _tick_failed = False
        # Set when this tick's liveness UPDATE matched zero rows and the
        # in-transaction re-registration below restored the row: the
        # "worker-registration-restored" warning is emitted only after the
        # commit confirms, so a rolled-back repair never reports a
        # durability that did not happen.
        restored_registration = False
        tick_start = loop.time()
        # Whether this tick owes the job statements (lock and reservation-lease
        # renewal, the still-held probe, the claim-loss reconcile, the cancel
        # poll). Skipping them is only safe when this process provably holds
        # no row and no claim-side activity could have orphaned one: any
        # in-memory hold (registered, intent, queued, disowned), a hold that
        # ended since the last beat, or an armed activity window. The worker's
        # own liveness write runs either way.
        #
        # A cancel NOTIFY observed by the inter-tick wait arms the activity
        # window before the event is cleared, so the next beat polls even when
        # every hold map is empty. No separate event read is needed here.
        holds_released = deps.active_jobs.holds_released()
        run_job_dml = (
            holds_released != observed_holds_released
            or deps.active_jobs.count() > 0
            or deps.active_jobs.intent_count() > 0
            or bool(deps.active_jobs.queued_ids())
            or bool(deps.disowned_jobs)
            or job_dml_window.armed()
        )
        observed_holds_released = holds_released
        try:
            _tick_raised = False
            # The tick's single command budget: None
            # until the acquire lands -- the acquire is bounded by its
            # own timeout (the interval) outside this budget -- then the
            # deadline every later phase of the tick shares.
            budget_deadline: float | None = None
            try:
                async with deps.heartbeat_pool.acquire(timeout=interval) as conn:
                    budget_deadline = loop.time() + tick_command_budget
                    tx = conn.transaction()
                    try:
                        # one command-timeout for the tick's whole command
                        # sequence: begin, the liveness write, the gated
                        # renewal, the reservation-lease write, the
                        # still-held probe, the lost-claim reconcile
                        # probe, the cancel hook's statements,
                        # COMMIT. Each statement's own pool-level
                        # command_timeout stays as the inner backstop; the
                        # budget is what bounds the SEQUENCE, because a
                        # failed tick's cost to the lease model is the
                        # whole tick, not any one statement: a brownout
                        # tick whose first two statements each take just
                        # under one timeout and whose third times out
                        # lasts acquire + ~3 command-timeouts when only
                        # the per-statement bounds apply, which is the
                        # gap bound the tail-less threshold arithmetic
                        # assumed away (the reproduced default-settings
                        # lease-lapse window). A tick whose statements
                        # legitimately need more than one command-timeout
                        # in total now fails fast here instead: raise
                        # TASKQ_HEARTBEAT_COMMAND_TIMEOUT for that regime
                        # (the renewal threshold's floor absorbs the
                        # raised value automatically -- see
                        # _lease_renewal_threshold).
                        async with asyncio.timeout(tick_command_budget):
                            await tx.start()
                            # Snapshot: consumers add to the set while this tick
                            # awaits, and an id that arrives mid-tick belongs to
                            # the next tick's exclusion, the prune below must
                            # not read it as "still held" and drop it.
                            disowned = list(deps.disowned_jobs)
                            # The stall-attribution tally rides the liveness write:
                            # one dict merge in the statement the tick already
                            # issues, no extra round trip. An empty tally merges a
                            # no-op, so a quiet process leaves the registered
                            # metadata keys untouched. The idle-fraction window
                            # drains at the same seam (the watchdog thread is its
                            # writer, this loop its reader): the drained aggregate
                            # publishes as ``loop_idle`` beside the stall keys and
                            # feeds the per-window histogram. A failed tick's
                            # drain is metrics-only - the histogram sample stands,
                            # the row's payload dies with the rolled-back
                            # transaction, and the next tick's window starts
                            # fresh (never double-counted).
                            metadata_payload = deps.stall_tally.metadata_value()
                            idle_window = deps.loop_idle.drain()
                            if idle_window is not None:
                                metadata_payload["loop_idle"] = idle_window.as_metadata()
                                _loop_idle_fraction.record(idle_window.idle_fraction)
                            liveness_tag = await conn.execute(
                                update_worker_liveness_sql,
                                worker_id,
                                jsonb_param(metadata_payload),
                            )
                            if parse_rowcount(liveness_tag) == 0:
                                # The liveness UPDATE matched zero rows: the
                                # row boot registration inserted is gone (the
                                # stale sweep reaped it while this process was
                                # alive - a stalled tick or a slow phase can
                                # cross the grace). A bare UPDATE reports
                                # success here, the exact failure that looks
                                # like a success; restore the registration
                                # idempotently inside this same transaction
                                # (it shares the tick's command budget and
                                # commits atomically with the lease renewals)
                                # and merge this tick's payload under the
                                # full registration metadata, registration
                                # keys winning so a tick payload can never
                                # shadow the capability keys the dispatch
                                # fence reads. A concurrent repair (the
                                # leader election's own FK recovery) no-ops
                                # via ON CONFLICT; any error from the repair
                                # is this tick's failure and rolls back into
                                # the failed-tick arms below, never a catch
                                # here - a repair that cannot land must count
                                # as a beat that did not happen. No stop gate
                                # here, unlike the election loop's FK arm: the
                                # drain's terminal writes resolve
                                # job_attempts.worker_id through the holder
                                # FOR KEY SHARE CTE, which records NULL when the
                                # row is gone, so a beat that stopped restoring
                                # would silently strip the attribution from
                                # every attempt a draining, reaped worker hands
                                # back. The row restored here lives only until
                                # _bootstrap._main's finally runs
                                # deregister_worker.
                                await reregister_worker(
                                    conn,
                                    worker_id,
                                    deps.settings,
                                    workflow_execution=deps.workflow_execution_capable,
                                    tick_metadata=metadata_payload,
                                )
                                restored_registration = True
                            renewal_at = loop.time()
                            # The two statement results the post-commit block
                            # reads, empty when this tick skipped the job DML.
                            jobs_renewed = 0
                            lost_rows: list[asyncpg.Record] = []
                            job_dml_swept_at: float | None = None
                            # This tick's skip facts, reported AFTER the commit:
                            # a rolled-back tick renewed and skipped nothing, so
                            # publishing them from inside the transaction would
                            # count skips that never happened.
                            skipped_renewals = 0
                            skipped_at_risk = 0
                            skipped_safe = 0
                            skipped_min_remaining_s: object = None
                            if run_job_dml:
                                # The gated renewal: binds the threshold as
                                # $4 and the worst gap to the next beat as $5.
                                # Rows with a per-job heartbeat_timeout, rows
                                # with no lease stamp, and rows at/under the
                                # threshold renew; fresh leases are left alone so a
                                # healthy beat stops paying a non-hot update per
                                # running row per tick. The statement's facts are
                                # its returned row: rows renewed this tick (not
                                # rows held), the due rows the lock-first
                                # winner set had to step over, and that skipped
                                # set split by whether the lease can lapse before
                                # the next beat.
                                renewal = await conn.fetchrow(
                                    update_jobs_lock_sql,
                                    worker_id,
                                    lock_lease,
                                    disowned,
                                    renewal_threshold,
                                    renewal_at_risk_gap_s,
                                )
                                if (
                                    renewal is None
                                ):  # pragma: no cover - the statement always returns one row
                                    raise RuntimeError(
                                        "the jobs-lock renewal returned no facts row"
                                    )
                                jobs_renewed = int(renewal["renewed_count"])
                                skipped_renewals = int(renewal["skipped_count"])
                                skipped_at_risk = int(renewal["skipped_at_risk_count"])
                                skipped_safe = int(renewal["skipped_safe_count"])
                                skipped_min_remaining_s = renewal["skipped_min_remaining_s"]
                                await conn.execute(
                                    update_reservation_leases_sql,
                                    worker_id,
                                    lock_lease,
                                    disowned,
                                )
                                if disowned:
                                    held_rows = await conn.fetch(
                                        select_still_held_sql, disowned, worker_id
                                    )
                                    still_held = {row["id"] for row in held_rows}
                                    deps.disowned_jobs.difference_update(set(disowned) - still_held)
                                # The claim-loss reconcile: running rows locked
                                # here that nothing holds. The exclusion binds
                                # the three maps in one array - registered +
                                # intents (held_ids), queued (parked in the
                                # local queue), and this tick's disowned
                                # snapshot - and the lease-length grace on
                                # started_at spares every in-flight handoff
                                # (see the template's comment). Found ids are
                                # refunded (the claim-time increment of a
                                # never-started execution goes back) and
                                # disowned: this tick's renewal has already
                                # run, the next tick stops renewing them, and
                                # Sweep 1 owns the reclaim from there.
                                lost_excluded = sorted(
                                    {
                                        *deps.active_jobs.held_ids(),
                                        *deps.active_jobs.queued_ids(),
                                        *disowned,
                                    }
                                )
                                # Settling uses the reconcile's instant, not the
                                # later commit: only this sweep's eligible rows
                                # are covered, and fresh activity stays armed.
                                job_dml_swept_at = job_dml_window.sweep_started()
                                lost_rows = await conn.fetch(
                                    refund_lost_claims_sql, worker_id, lost_excluded, lock_lease
                                )
                                if lost_rows:
                                    lost_ids: list[UUID] = [row["id"] for row in lost_rows]
                                    logger.warning(
                                        "claim-loss-reconciled",
                                        kind="claim_loss_reconciled",
                                        worker_id=str(worker_id),
                                        job_ids=[str(j) for j in lost_ids],
                                    )
                                if cancel_controller is not None:
                                    try:
                                        await cancel_controller.run_in_tx(conn)  # type: ignore[arg-type]  # Why: asyncpg PoolConnectionProxy is a Connection subclass at runtime; pyright types don't reflect this delegation.
                                    except Exception as hook_exc:
                                        _in_tx_failed = True
                                        deps.heartbeat_failures += 1
                                        update_heartbeat_consecutive_failures(
                                            str(worker_id), deps.heartbeat_failures
                                        )
                                        logger.warning(
                                            "heartbeat-hook-failure",
                                            kind="state_change",
                                            cause="heartbeat_hook_failure",
                                            worker_id=str(worker_id),
                                            error=repr(hook_exc),
                                        )
                                        raise OSError(
                                            f"cancel_controller.run_in_tx failed: {hook_exc!r}"
                                        ) from hook_exc
                            # The commit rides the same budget: a commit
                            # that would push the sequence past the
                            # command-timeout is cut, the tick fails
                            # without the commit having been confirmed,
                            # and the teardown below closes the
                            # connection (the writes are idempotent
                            # re-stamps, so an unconfirmed commit is
                            # benign: the next tick rewrites them).
                            await tx.commit()
                            # The disown lands after the commit, never
                            # before: the disown is memory state with no
                            # rollback, and the reconcile's exclusion set
                            # folds it - a disown applied before a tick
                            # whose commit then failed (the in-tx cancel
                            # hook's OSError above, a cut commit, a
                            # dropped connection) would survive the
                            # rollback while the refund it belongs to
                            # un-applies, and the row would match neither
                            # the renewal nor the reconcile ever again:
                            # the refund is lost permanently, the lease
                            # lapses, and Sweep 1 reclaims at the charged
                            # attempt - issue 458's "crashed, never ran"
                            # record, resurrected by a brownout tick.
                            # Applied post-commit there is no await
                            # between the commit's return and this
                            # synchronous update, so no other task can
                            # observe the gap; a failed commit leaves the
                            # disown unset, the row still matching, and
                            # the next tick re-reconciles it.
                            if lost_rows:
                                deps.disowned_jobs.update(lost_ids)  # pyright: ignore[reportPossiblyUnboundVariable]  # Why: lost_ids is bound exactly when lost_rows is truthy - the same guard guards both; the pair is not reassigned between.
                            # Post-commit, like the disown: this beat's sweep
                            # covered every row the window at its start owed.
                            if job_dml_swept_at is not None:
                                job_dml_window.settle(job_dml_aging, swept_at=job_dml_swept_at)
                            if run_job_dml:
                                # Post-commit: a committed beat is the unit that
                                # owns these facts. Rolled-back ticks published
                                # nothing above, so nothing is published here
                                # either.
                                now = loop.time()
                                if skipped_at_risk:
                                    warn = (
                                        skipped_warning_at is None
                                        or now - skipped_warning_at >= _SKIPPED_WARNING_REMINDER_S
                                    )
                                    if warn:
                                        skipped_warning_at = now
                                else:
                                    skipped_warning_at = None
                                    warn = False
                                _observe_skipped_renewals(
                                    worker_id,
                                    skipped=skipped_renewals,
                                    at_risk_skipped=skipped_at_risk,
                                    safe_skipped=skipped_safe,
                                    soonest_remaining_s=skipped_min_remaining_s,
                                    next_beat_gap_s=renewal_at_risk_gap_s,
                                    warn=warn,
                                )
                            else:
                                # An idle committed beat is recovery too: no
                                # held row can be at risk when this worker owes
                                # no job DML. Do not carry the previous hold's
                                # reminder window into the next unrelated hold.
                                skipped_warning_at = None
                            if restored_registration:
                                # Post-commit: the durability boundary the
                                # disown already uses. The warning names the
                                # restoration for whoever operates the
                                # system - the repaired row IS a fresh
                                # started_at and a reaped-and-returned row,
                                # and an operator tracking reap churn reads
                                # this line's rate.
                                logger.warning(
                                    "worker-registration-restored",
                                    kind="worker_registration_restored",
                                    worker_id=str(worker_id),
                                    source="heartbeat",
                                )
                    except BaseException:
                        # Teardown, bounded by the same budget's
                        # remainder, deliberately outside the expired
                        # asyncio.timeout scope: an await started after
                        # the scope expired is not re-cancelled (measured
                        # , asyncio.timeout fires once), so the teardown
                        # must carry its own bound rather than hide
                        # inside the dead scope. The ROLLBACK and the
                        # close share that one remainder - the close's
                        # bound is recomputed from the deadline at its
                        # own instant, so a rollback that consumed the
                        # remainder leaves the close an immediate
                        # terminate, never a second full command budget.
                        # This is what holds the failed tick's enforced
                        # cost to acquire + one budget (see
                        # _lease_renewal_threshold): a close that took
                        # a full second budget after the rollback
                        # had already consumed the remainder would run a
                        # cascade of such ticks
                        # (F+1) * (interval + 2 * command_timeout) past
                        # the last renewal plus the last good beat's
                        # tail - measurably past the very cascade floor
                        # the settings validator enforces (the
                        # attack test pins the observed overrun).
                        left = budget_deadline - loop.time()
                        rolled_back = False
                        if left > 0:
                            try:
                                async with asyncio.timeout(left):
                                    await tx.rollback()
                                rolled_back = True
                            except TimeoutError:
                                # The rollback did not fit what the tick
                                # had left; fall through to the close.
                                pass
                        if not rolled_back:
                            # Close instead of awaiting a rollback round
                            # trip: the server rolls the transaction back
                            # on disconnect, the close is a local
                            # Terminate write (bounded, terminate() on
                            # timeout, close_conn_bounded never raises),
                            # and the pool discards the closed connection
                            # on release. Bounded by what the budget
                            # still has left (shared with the rollback
                            # above, not a second budget): this is the
                            # budget-exhausted path, so it is also the
                            # path that keeps the failed tick inside the
                            # lease model's h + c bound.
                            await close_conn_bounded(
                                conn,  # type: ignore[arg-type]  # Why: PoolConnectionProxy delegates close()/terminate() to the underlying Connection at runtime; pyright's stubs model the proxy as unrelated, the same delegation the run_in_tx call below relies on.
                                "heartbeat-tick-budget",
                                max(0.0, budget_deadline - loop.time()),
                                family="mid_run",
                            )
                        # Re-raise the tick's original exception (a bare
                        # raise re-raises it identically): a teardown
                        # timeout or the close's bounds must never
                        # displace what actually failed the tick, least
                        # of all an external cancellation, which must
                        # stay a cancellation.
                        raise
            except BaseException:
                _tick_raised = True
                raise
            finally:
                # Why finally: run_post_tx must follow run_in_tx on every tick
                # (see taskq.worker.cancel's module docstring).  Phase-3 jobs
                # queued before an error would otherwise never be drained, and
                # the drain is also where an abandon that could not apply is
                # handed back for a later tick.  Row locks are gone either way
                # by the time this runs, the transaction has committed or
                # rolled back, so mark_abandoned cannot self-deadlock here.
                if cancel_controller is not None:
                    # post_tx shares the tick's one command budget: it
                    # runs under whatever the deadline has left, and is
                    # deferred to the next tick when nothing is left (an
                    # expired asyncio.timeout does not re-cancel an
                    # await that starts after expiry, measured, so the
                    # remaining time is enforced with a fresh scope).
                    # The controller's deque persists, so a deferred
                    # drain loses nothing. When the acquire itself
                    # failed, no budget was consumed: post_tx drains the
                    # previous ticks' queue under a full budget of its
                    # own (the acquire's own timeout already bounds that
                    # tick).
                    left = (
                        budget_deadline - loop.time()
                        if budget_deadline is not None
                        else tick_command_budget
                    )
                    if left <= 0:
                        logger.debug(
                            "heartbeat-post-tx-deferred",
                            worker_id=str(worker_id),
                            reason="tick_command_budget_exhausted",
                        )
                    else:
                        try:
                            async with asyncio.timeout(left):
                                await cancel_controller.run_post_tx()
                        except Exception as post_exc:
                            # A post-tx failure on a healthy tick is the tick's
                            # failure and propagates to the handlers below; on an
                            # already-failing tick it must not displace the
                            # original error, which is the root cause worth
                            # reporting. (A mid-drain budget cut lands here as
                            # TimeoutError: the in-flight abandon is shielded
                            # from the tick and re-queued by the drain itself,
                            # so the deferred work rides the next tick.)
                            if not _tick_raised:
                                raise
                            logger.warning(
                                "heartbeat-post-tx-failure",
                                worker_id=str(worker_id),
                                error=repr(post_exc),
                            )
            deps.heartbeat_failures = 0
            update_heartbeat_consecutive_failures(str(worker_id), 0)
            tick_duration_s = loop.time() - tick_start
            _tick_duration.record(tick_duration_s)
            # The lease the previous beat's UPDATE stamped had this much
            # left when this one landed: lease minus the gap between the
            # two UPDATEs (both measured at the same point, so network
            # latency cancels). A failed or late tick widens the gap and
            # lowers the sample, which is the signal the lock-expiry
            # alert reads; the config constant would never move. Clamped
            # at 0: a renewal that lands after expiry renews an
            # already-expired lease.
            # Under threshold-gated renewal the sample keeps this
            # beat-cadence meaning deliberately: it is stamped on every
            # successful tick, whether or not the gate renewed any rows,
            # so a late or failing beat lowers it exactly as before and
            # alert thresholds calibrated to the beat cadence
            # keep their semantics. Rows the renewal skipped are of two
            # kinds, and neither is measured here: rows above the threshold
            # (their true remaining is anywhere up to the full lease) and
            # rows SKIP LOCKED because another transaction holds the row —
            # a caller-owned emit's own open transaction, whose lease can be
            # BELOW the threshold and still not be renewable by this beat.
            # The sample is therefore the "if this beat renewed everything"
            # floor, never an overstatement of a renewed row's remaining,
            # and the threshold's own sizing is pinned by the
            # _lease_renewal_threshold unit and property tests rather than by
            # this histogram.
            if last_renewal_at is not None:
                record_lock_expires_in_seconds(
                    str(worker_id),
                    max(0.0, lock_lease.total_seconds() - (renewal_at - last_renewal_at)),
                )
            last_renewal_at = renewal_at
            logger.debug(
                "heartbeat-tick-success",
                worker_id=str(worker_id),
                tick_duration_ms=int(tick_duration_s * 1000),
                jobs_extended=jobs_renewed,
                job_dml_skipped=not run_job_dml,
                is_leader=deps.is_leader.is_set(),
            )
        except TRANSIENT_PG_ERRORS as e:
            tick_duration_s = loop.time() - tick_start
            _tick_duration.record(tick_duration_s)
            _tick_failed = True
            if not _in_tx_failed:
                deps.heartbeat_failures += 1
                update_heartbeat_consecutive_failures(str(worker_id), deps.heartbeat_failures)
            logger.warning(
                "heartbeat-tick-failure",
                worker_id=str(worker_id),
                consecutive_failures=deps.heartbeat_failures,
                error_class=type(e).__name__,
                error=str(e),
            )
            if await _failed_tick_ledger(deps, worker_id, shutdown, e):
                return
        except Exception as e:
            # The unexpected arm counts toward the same isolate threshold
            # as the transient arm (see _failed_tick_ledger): a persistent
            # non-transient error must isolate the worker, not loop
            # forever as a functional zombie whose counter never moves.
            tick_duration_s = loop.time() - tick_start
            _tick_duration.record(tick_duration_s)
            _tick_failed = True
            deps.heartbeat_failures += 1
            update_heartbeat_consecutive_failures(str(worker_id), deps.heartbeat_failures)
            logger.exception(
                "heartbeat-tick-unexpected-error",
                worker_id=str(worker_id),
                consecutive_failures=deps.heartbeat_failures,
                error_class=type(e).__name__,
            )
            if await _failed_tick_ledger(deps, worker_id, shutdown, e):
                return
        # The wait is anchored to the tick's start, not its end, so the
        # beat cadence is the interval however long a successful tick
        # took. A fixed post-tick sleep instead makes the cadence
        # tick_duration + interval, and a tick may legitimately run for
        # nearly a whole interval, the pool acquire above is bounded at
        # exactly that. A tick that overruns the interval waits zero
        # wall-clock time and re-enters after one cooperative yield: it is
        # already late, but a synchronously failing pool must not run the
        # whole failure cascade in one event-loop turn.
        #
        # A failed tick is not a beat, so it does not get the inter-beat
        # wait either. Sleeping the full remaining interval after a tick
        # that raised made the gap between good beats twice the interval
        # after one transient blip (the failed tick stamped nothing, then
        # the loop slept a whole interval anyway): the recovery beat
        # landed at the ``heartbeat_timeout >= 2x interval`` floor the
        # ops guidance calls safe rather than inside it, and a sweep
        # running in the deadline-crossing window reclaimed a live,
        # lease-valid worker's job - a phantom cancel, a duplicate
        # execution of work that was never lost. So a failed tick
        # retries promptly: it waits at most a quarter interval (bounded
        # by what the cadence still owes, so an overrun tick still waits
        # zero), then re-enters. The next tick after a successful
        # recovery beat resumes the normal anchored cadence. The retry
        # cannot starve the event loop: each fast failure pays the bounded
        # backoff again, and an overrun failure yields once before
        # re-entering. The ledger counts the blip exactly
        # once - the failed tick incremented the counter, its prompt
        # retry succeeds and resets it - so one transient failure never
        # consumes the isolate budget, and repeated failures still
        # isolate on the (max_heartbeat_failures + 1)-th consecutive
        # one (each failed cycle is now shorter, which only moves that
        # decision earlier inside the lease the cascade floor sizes -
        # see _lease_renewal_threshold).
        remaining = max(0.0, interval - (loop.time() - tick_start))
        if _tick_failed:
            remaining = min(remaining, _FAILED_TICK_RETRY_FRACTION * interval)
        if remaining > 0.0 and not shutdown.is_set():
            if cancel_wake_event is not None:
                # Wait out the remainder, waking immediately on either a cancel
                # NOTIFY or worker shutdown (so graceful teardown never sits
                # idle for a full heartbeat_interval).
                cancel_task = asyncio.create_task(cancel_wake_event.wait())
                shutdown_task = asyncio.create_task(shutdown.wait())
                try:
                    await asyncio.wait(
                        {cancel_task, shutdown_task},
                        timeout=remaining,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for waiter in (cancel_task, shutdown_task):
                        if not waiter.done():
                            waiter.cancel()
                    # Suppress TimeoutError from cancel_task so a test double
                    # modeling wait_for's expiry window matches the bounded
                    # wait contract; external cancellation still propagates via
                    # reap_cancelled_child.
                    with contextlib.suppress(TimeoutError):
                        await reap_cancelled_child(cancel_task)
                    await reap_cancelled_child(shutdown_task)
                if cancel_wake_event.is_set():
                    # The request may have committed after this tick's poll. Keep
                    # the next beats full rather than clearing its only observation
                    # into an idle skip with no in-memory holder to re-arm it.
                    deps.job_dml_window.note()
                cancel_wake_event.clear()
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(shutdown.wait(), timeout=remaining)
        elif not shutdown.is_set():
            # An overrun tick waits zero wall-clock time; yield once so it
            # still cooperates. Without this, a pool that fails or hangs up
            # synchronously lets the loop burn the whole failed-beat cascade
            # (acquire -> tick -> counter flip -> isolate) inside one
            # event-loop turn, starving shutdown, cancel wakes, readiness
            # probes, and any task waiting on the tick's side effects.
            await asyncio.sleep(0)


_SELECT_RUNNING_JOBS_SQL_TEMPLATE = (
    "SELECT id "
    'FROM "{schema}".jobs j '
    "WHERE locked_by_worker = $1 AND status = 'running'"
    # A cancel-flagged workflow node belongs to the workflow estate's
    # cancelled-claim recovery, not the generic job-row terminal below:
    # that engine finalize also settles the step ledger and reservation.
    # The mark rides EITHER carrier (the estate's fences read both), so
    # a node carrying the column phase OR the metadata stamp is handed
    # to the recovery arm. Vanilla rows stay immediate, including
    # free-form flow_id metadata; cancel-free workflow nodes keep their
    # existing crash/retry arms.
    " AND (NOT {workflow_node}"
    "      OR (cancel_phase = 0 AND NOT metadata ? 'cancel_phase'))"
    # The still-owned claims, paired: a bare id array would spare every
    # epoch of a held row, including an unstarted re-claim this process
    # took while an older attempt of the same row was still unwinding.
    " AND NOT EXISTS (SELECT 1"
    " FROM unnest($2::uuid[], $3::bigint[]) AS h(id, claim_epoch)"
    " WHERE h.id = j.id AND h.claim_epoch = j.claim_epoch)"
).replace("{workflow_node}", WORKFLOW_NODE_ROW_SQL)

# Recovery transitions via isolate_self: running→cancelled when a
# cancel is in-flight (any retry budget); running→pending when no
# cancel is in-flight and retries remain; running→crashed otherwise.
# All are present in VALID_TRANSITIONS.
# The heartbeat-pool failure forces a fresh asyncpg
# connection, so the worker cannot rely on its in-memory status being
# current.  The statement's own guard (WHERE status='running' AND
# locked_by_worker=$2) is the arbiter: it accepts exactly the rows this
# worker still owns at the moment the row locks are taken, so a row the
# leader's sweep reclaimed in the meantime is left alone and counted as a
# lost race.  Note:
# error_class='HeartbeatLost' is intentionally distinct from Sweep 1's
# 'WorkerCrashed', a heartbeat-lost worker may still be alive but
# partitioned, while Sweep 1 assumes the worker is gone.

# Branch-for-branch mirror of _sweeps.py's _SWEEP_1_SQL set clause,
# sharing its budget predicate and hand-back delay verbatim, the
# property test tests/test_leader_property.py asserts row-state
# equivalence between this path and the sweep, so any branch change
# there (the operator-intent-first case ordering: cancel_phase != 0
# terminalises 'cancelled' ahead of the budget arm, cancel-column
# preservation on the cancel arm, clock_timestamp() for terminal
# timestamps) must be mirrored here. The mirror covers the set
# clause's shape; the crashed arm's error_class/error_message VALUES
# are deliberately distinct: 'HeartbeatLost' plus this module's own
# message, where the sweep stamps 'WorkerCrashed' plus the
# deadline-naming message from _ATTEMPT_MESSAGES, for the same
# reason the attempt rows differ: the sweep's reclaim means the
# leader declared the holder dead, isolate means the worker itself
# declared PG unreachable and is walking away. The job row must
# self-describe on the crashed arm either way (leaving both fields
# NULL would claim the mirror without honoring it).
# Note the mirror covers the set clause, not the
# selection predicate: the sweep leaves cancel-in-flight jobs alone until
# cancel_grace + cleanup_grace + 60s has passed (a merely-slow
# cancellation isn't pre-empted), while isolate applies the 'cancelled'
# arm immediately to vanilla rows, deliberate asymmetry, since isolate
# means this worker is going away now and there is no lock-holder left to
# complete the cooperative protocol. Cancel-flagged workflow nodes are the
# ownership exception: the workflow cancelled-claim arm applies their engine
# terminal instead of this generic statement writing around its ledger.
#
# Isolate writes the reclaim event row. Every reclaim rides the
# crash-reclaim outbox channel (kind='state_change', detail
# reason='lock_expired', the slice poll_reclaim_events tails and the
# event-retention carve-out keeps): without it, an isolate-reclaimed job
# is invisible to poll_reclaim_events and watch_reclaims, and a consumer
# fanning out on the feed counts the job outstanding forever while the
# row, the attempt history and the admin views all agree it is long
# gone. The event's cause key names the origin ('isolate_self', where
# the sweep's rows name 'lock_expired' / 'heartbeat_timeout', the
# deadline that fired), so a feed consumer can tell a worker's own
# heartbeat-loss walk-away from a leader-declared crash reclaim. The
# visibility-delay co-monotonicity motivation for clock_timestamp()
# (id and occurred_at stamped by the same INSERT) now applies to this
# path too, and is satisfied by the same batched event writer the sweep
# uses, microsecond ladder included.
#
# The re-pend arm wakes nobody: an UPDATE never fires the INSERT-only
# wake trigger and this worker is on its way out, so the fleet claims
# the handed-back row within the producer's poll floor
# (notify_poll_interval / poll_interval), the same wake source every
# release arm in backend/_sql_templates.py relies on.
#
#: The job-row error message the isolate's crashed arm stamps, the
#: isolate-path twin of ``_sweeps._ATTEMPT_MESSAGES``' deadline-naming
#: messages ("lock expired before worker reported terminal state" /
#: "heartbeat timeout passed before worker reported terminal state").
#: Isolate has no per-arm deadline to name (it is a whole-worker event,
#: not a row-level one), so the message names what actually fired: the
#: worker lost its heartbeat connection and never reported a terminal
#: state. One constant, not a map: the template renders it by name
#: (``str.replace``) so ``{schema}`` stays the only ``format``
#: placeholder the caller renders, the same discipline
#: ``_SWEEP_1_SQL``'s message fragments follow.
_ISOLATE_CRASHED_MESSAGE = "worker heartbeat connection lost before terminal state was reported"
#
#: The statement is built as one constant: the literal with the sweep's
#: shared fragments substituted by name (``str.replace``, not ``format``,
#: so ``{schema}`` stays the only placeholder the caller renders).
#: ``$1`` is the batch of ids this worker's snapshot selected (a ``uuid[]``),
#: ``$2`` the worker id and ``$3`` the effective-cap ceiling
#: (max_retry_backoff, seconds): the sweep's shared delay fragment carries the
#: placeholder as ``{max_backoff_seconds}`` precisely so each statement binds
#: the index its own parameter layout assigns.
#:
#: One statement for the whole batch, not one per row: this path runs exactly
#: when the database link is degraded, so every round trip is paid on the
#: path that can least afford it, and the per-row form made the walk-away
#: take `1 + 2N` of them. The guard is the arbiter for the batch, so rows the
#: leader's sweep took in the meantime simply do not come back.
_ISOLATE_JOBS_SQL_TEMPLATE = (
    """\
UPDATE "{schema}".jobs j
SET status = CASE
        -- Operator intent outranks retry budget, mirroring
        -- _SWEEP_1_SQL's CASE ordering verbatim: a cancel in flight
        -- terminalises 'cancelled' whatever the budget, so an
        -- operator's request cannot be laundered away by this
        -- worker's own departure. The re-pend arm therefore reads
        -- cancel_phase = 0 by construction.
        WHEN j.cancel_phase != 0
            THEN 'cancelled'::"{schema}".job_status
        WHEN {has_budget}
            THEN 'pending'::"{schema}".job_status
        ELSE 'crashed'::"{schema}".job_status
    END,
    locked_by_worker = NULL,
    lock_expires_at = NULL,
    -- Mirror _SWEEP_1_SQL on walk-away: retain wf_emit_reservation on nonterminal
    -- re-pend, drop it on terminal cancelled/crashed arms, and always strip the
    -- per-episode wf_caller_emit_hold mark on workflow nodes only.
    metadata = CASE
        WHEN {caller_emit_hold} THEN
            CASE
                WHEN j.cancel_phase = 0 AND ({has_budget})
                    THEN j.metadata - 'wf_caller_emit_hold'
                ELSE j.metadata - 'wf_emit_reservation' - 'wf_caller_emit_hold'
            END
        ELSE
            CASE
                WHEN j.cancel_phase = 0 AND ({has_budget})
                    THEN j.metadata
                ELSE j.metadata - 'wf_emit_reservation'
            END
    END,
    -- Cancel columns survive the arm that honoured them (the
    -- mark_cancelled/mark_abandoned audit-trail doctrine); the
    -- re-pend and crashed arms read 0/NULL by construction, so the
    -- CASE arms are no-ops there, kept as defence-in-depth.
    cancel_phase = CASE WHEN j.cancel_phase != 0 THEN j.cancel_phase ELSE 0 END,
    cancel_requested_at = CASE
        WHEN j.cancel_phase != 0 THEN j.cancel_requested_at
        ELSE NULL END,
    -- An isolate re-pend hands the row back to the fleet, so it routes
    -- by the actor's current assignment from here on (the routing
    -- contract in taskq/backend/_dispatch_sql.py) -- the same SET this
    -- template mirrors branch-for-branch from _SWEEP_1_SQL. After the
    -- CASE reorder the re-pend arm alone reschedules.
    assignment_routed = true,
    scheduled_at = CASE
        WHEN j.cancel_phase = 0 AND {has_budget}
            THEN clock_timestamp() + {reclaim_delay}
        ELSE j.scheduled_at
    END,
    finished_at = CASE
        WHEN j.cancel_phase != 0 OR NOT ({has_budget})
            THEN clock_timestamp()
        ELSE j.finished_at
    END,
    -- The crashed arm self-describes on the row, mirroring the sweep's
    -- crashed arm in shape: 'HeartbeatLost' plus this module's own
    -- message, not the sweep's 'WorkerCrashed': the same distinction
    -- the attempt rows have always carried (documented above); the
    -- crashed arm stamps its own fields, a NULL stamp would claim the
    -- branch-for-branch mirror without honoring it. The re-pend and cancelled arms keep
    -- their error fields: a handed-back row has no failure to
    -- describe, and a cancel-honouring row's record is the in-flight
    -- request the row preserves above.
    error_class = CASE
        WHEN j.cancel_phase = 0 AND NOT ({has_budget})
            THEN '{heartbeat_lost_class}'
        ELSE j.error_class
    END,
    error_message = CASE
        WHEN j.cancel_phase = 0 AND NOT ({has_budget})
            THEN '{isolate_crashed_message}'
        ELSE j.error_message
    END
WHERE j.id = ANY($1::uuid[]) AND j.status = 'running' AND j.locked_by_worker = $2
RETURNING j.id, j.attempt, j.started_at, j.status,
          -- The claim-time due time the batched attempt INSERT stamps, read
          -- off this write's own pre-update row: the re-pend arm above has
          -- already rescheduled the live row, so OLD is where the value
          -- survives (01.00.20_04_pre_attempt_due_at.sql). Same projection as
          -- the sweep's reclaim, one contract for both.
          OLD.scheduled_at AS due_at""".replace("{has_budget}", _RECLAIM_HAS_BUDGET_SQL)
    .replace("{reclaim_delay}", _RECLAIM_DELAY_SQL)
    .replace("{caller_emit_hold}", CALLER_EMIT_HOLD_ROW_SQL)
    .replace("{max_backoff_seconds}", "$3")
    .replace("{isolate_crashed_message}", _ISOLATE_CRASHED_MESSAGE)
    .replace("{heartbeat_lost_class}", ERROR_CLASS_HEARTBEAT_LOST)
)

#: The batched crashed-attempt INSERT for the rows the statement above
#: transitioned: the sweep's own batch (``_sweeps._RECLAIM_ATTEMPTS_BATCH_SQL``,
#: one holder probe, the standing-claim fence, the ON CONFLICT guard), bound to
#: this path's error class so an attempt row names the isolate as the one that
#: declared the holder gone. One statement for the whole batch, the same shape
#: the sweep writes: a per-row insert here is what made the walk-away cost grow
#: with the worker's concurrency.
_ISOLATE_ATTEMPTS_BATCH_SQL = _RECLAIM_ATTEMPTS_BATCH_SQL.replace(
    "{error_class}", ERROR_CLASS_HEARTBEAT_LOST
)


async def isolate_self(
    deps: WorkerDeps,
    worker_id: UUID,
    shutdown: asyncio.Event,
) -> None:
    assert deps.settings.pg_dsn_direct is not None
    pg_dsn = str(deps.settings.pg_dsn_direct)
    host = dsn_host(pg_dsn)
    schema = deps.settings.schema_name
    require_schema(schema)
    # Stop the claim path first, before any snapshot or join: this worker
    # is walking away, so the producer must start no new claim rounds, and
    # the producer's own exit pass (drain_local_queue_to_pending) hands
    # back what it claimed but never dispatched. The stop event also
    # closes the residual gap the late exclusion capture inside _inner
    # cannot close (a claim committed to the jobs table but not yet marked
    # in either map, one scheduler step wide): after it, a row a consumer
    # has taken is never dispatched (run.py's stop guard), so a re-pend of
    # such a row cannot double-run.
    deps.producer_stop_event.set()
    # Enter the stopping contract now, not at the finally's shutdown.set():
    # MaintenanceLeader reads shutdown_start_event to park the election
    # loop attempt-free (no elect, no renew, no workers-row re-insert,
    # a held lease handed over) for the whole actor-join and DB
    # hand-back window below. The orchestrator's timestamps stay unset:
    # shutdown_started_at belongs to orchestrate_shutdown/watchdog
    # shutdown start, which stamps it itself.
    deps.shutdown_start_event.set()
    select_running_jobs_sql = _SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=schema)
    isolate_jobs_sql = _ISOLATE_JOBS_SQL_TEMPLATE.format(schema=schema)
    insert_attempts_sql = _ISOLATE_ATTEMPTS_BATCH_SQL.format(schema=schema)
    # The reclaim delay's effective ceiling, bound per statement, the
    # same operator knob the sweep binds as its own parameter, so a
    # heartbeat-lost hand-back lands on the same schedule the leader's
    # reclaim would have stamped.
    max_backoff_seconds = deps.settings.max_retry_backoff.total_seconds()
    jobs_pending_count = 0
    jobs_crashed_count = 0
    jobs_cancelled_count = 0
    # Rows whose guarded UPDATE no-oped, transitioned by the leader's
    # sweep between this path's SELECT and the batch statement; their
    # attempt rows belong to the winner, and the count keeps the complete
    # log's arithmetic explainable (selected rows = pending + crashed +
    # cancelled + lost_race).
    jobs_lost_race_count = 0
    # The re-pend's exclusion set is deliberately not captured here: a
    # snapshot taken this early re-pends every row claimed
    # during the join window below (the producer keeps claiming for the
    # window's whole bound), handing back rows whose local handlers were
    # live. The capture lives inside _inner, after the join, immediately
    # before the SELECT that binds it.
    # Actors still executing in this process: their rows are excluded by
    # that late capture, and they take the same route the shutdown
    # orchestrator's
    # cancelling phase gives them: the shutdown origin stamp plus the cancel event
    # routes each consumer's unwinding through its mark_interrupted arm,
    # which earns the exit-proving hold and releases the row with the
    # spent attempt standing. Where PG is truly unreachable and the
    # interrupt writes fail, the rows stay running and lock-lease expiry
    # reclaims them, the honest residual.
    active_entries = deps.active_jobs.all()
    loop = asyncio.get_running_loop()
    for active in active_entries:
        if active.cancel_origin is CancelOrigin.NONE:
            active.cancel_origin = CancelOrigin.SHUTDOWN
            active.ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: the isolate path is the other designated shutdown-side writer of the context's origin stamp, set before the event per the field's contract.
        active.ctx.cancel_event.set()
        if active.cancel_phase < CancelPhase.COOPERATIVE:
            active.cancel_phase = CancelPhase.COOPERATIVE
            active.cancel_observed_at = loop.time()
        # First delivery only (deliver_first_cancel): a consumer the cancel
        # ladder already forced is unwinding through its terminal write, and a
        # second cancel here interrupts that write, disowns the job and
        # deregisters it - the row then strands 'running' behind a
        # walking-away worker.
        deliver_first_cancel(active.task)
    if active_entries:
        # The interrupt writes run inside the consumers' own unwinding,
        # bounded by the terminal-write retry budget; the join here is the
        # outer bound (the grace periods the actor's own unwinding may
        # take, plus close slack). Entries still alive when the join ends
        # keep their rows excluded from the re-pend: the exclusion is
        # captured after this join (inside _inner), so both they and every
        # claim this process took while it ran are in it. Lock-lease
        # expiry is the backstop for rows whose unwinding never finishes.
        join_bound = (
            deps.settings.cancellation_grace_period
            + deps.settings.cleanup_grace_period
            + CLOSE_TIMEOUT_SECS
        )
        live_tasks = [active.task for active in active_entries if not active.task.done()]
        if live_tasks:
            _done, still_running = await asyncio.wait(live_tasks, timeout=join_bound)
            if still_running:
                logger.warning(
                    "isolate-self-actor-join-timeout",
                    kind="isolate_self_actor_join_timeout",
                    worker_id=worker_id,
                    still_running=[
                        str(active.job_id) for active in active_entries if not active.task.done()
                    ],
                )

    try:
        # command_timeout, not just the connect timeout: the connect budget
        # bounds the handshake only, and every statement inside _inner() would
        # otherwise block on the socket read for asyncpg's default 60s each,
        # against the browned-out PG (accepts connections, answers slowly)
        # that a heartbeat-failure cascade produces. The isolate must finish
        # or give up promptly either way: shutdown.set() in the finally is
        # what ends the worker, and an unbounded transaction park would turn
        # the graceful-walk-away path into the watchdog's force exit.
        conn = await asyncpg.connect(
            pg_dsn,
            # The operator's handshake bound, not a second hardcoded one:
            # TASKQ_PG_CONNECT_TIMEOUT is the deployment's answer to how long
            # a TCP/TLS handshake may take, and isolate_self must not
            # disagree with the pools it is replacing.
            timeout=deps.settings.pg_connect_timeout,  # pyright: ignore[reportCallIssue]  # Why: asyncpg-stubs does not declare timeout kwarg on connect(); the parameter exists at runtime at 0.32.0.
            command_timeout=deps.settings.dispatcher_command_timeout,
            connection_class=guarded_connection_class(),
            **direct_tls_kwargs(deps.settings.pg_direct_tls, dsn=pg_dsn),
        )
        try:
            # This connection is a fresh session on the direct DSN, which a
            # split topology can point at a server the role pools do not
            # reach: it gets the same floor check every pool gets, before the
            # re-pend's PG 18 statements run. The metadata path costs no round
            # trip; a pooler answers through the operator's declaration.
            require_supported_pg(
                await probe_pg_capabilities(
                    conn, prefer_sql=role_reaches_pooler(deps.settings, direct_role=True)
                )
            )

            async def _inner() -> tuple[int, int, int, int]:
                pending = 0
                crashed = 0
                cancelled = 0
                lost_race = 0
                # The reclaim events, batched into one insert at the end
                # of the transaction (the sweep's own event writer shape:
                # the microsecond ladder on the row ordinal keeps
                # occurred_at co-monotonic with the bigserial id the
                # watermark protocol reads).
                event_job_ids: list[JobId] = []
                event_details: list[object] = []
                # The re-pend's exclusion set, captured at the TOP of the
                # transaction below: entering ``async with`` awaits the
                # ``BEGIN`` round trip, so a capture taken before it would
                # leave that round trip as a window between the snapshot
                # and the SELECT that binds it. Inside, the capture and the
                # fetch are adjacent with no await between them.
                # held_claims() covers both maps, the
                # registered consumers (executing now) and the claim
                # intents (taken off local_queue, not yet registered), each
                # paired with the claim epoch this process holds it at.
                # The intents are the easy one to miss: a consumer parked in
                # the take-to-register window has already claimed its row
                # (running, locked, this worker) but owns no registry
                # entry, so a snapshot of ``all()`` alone misses it and the
                # re-pend would hand the row back to the fleet while the
                # local body is about to execute it, a peer claims the
                # re-pended row the moment its scheduled_at arrives and
                # runs it concurrently with the local body, a double run,
                # and the local terminal write then loses the
                # attempt-epoch fence (silently discarded).
                # queued_claims() is included here even though the draining
                # exit hand-back excludes it on purpose (held_claims' own
                # docstring): a row parked in local_queue during this
                # window is still this process's to execute - the consumer
                # loops are free to take and run it (only their next
                # iteration honours the stop events, and the
                # shutdown_event-only fall-through runs a job taken on the
                # final turn even after shutdown.set()) - so re-pending it
                # hands it to a peer while the local body runs. If the
                # process dies before the take, lock-lease expiry is the
                # backstop, the same honest residual the interrupt arms
                # carry. The residual one-scheduler-step gap (a claim
                # committed but not yet marked in either map) is closed by
                # the producer_stop_event set at entry, not by this
                # capture: after it, a taken row is never dispatched.
                async with conn.transaction():
                    excluded_claims: list[tuple[JobId, int]] = [
                        *deps.active_jobs.held_claims(),
                        *deps.active_jobs.queued_claims(),
                    ]
                    excluded_ids: list[JobId] = [job_id for job_id, _epoch in excluded_claims]
                    excluded_epochs: list[int] = [epoch for _job_id, epoch in excluded_claims]
                    selected = cast(
                        "list[asyncpg.Record]",
                        await conn.fetch(  # pyright: ignore[reportUnknownVariableType]  # Why: conn type suppressed above due to asyncpg-stubs limitation on connect().
                            select_running_jobs_sql,
                            worker_id,
                            excluded_ids,
                            excluded_epochs,
                        ),
                    )
                    selected_ids = [JobId(row["id"]) for row in selected]
                    transitioned: list[asyncpg.Record] = []
                    # The batch arbiter, one statement for every row this
                    # worker's snapshot named: its guard (status='running' AND
                    # locked_by_worker=$2) decides, per row, whether this
                    # worker still owns the transition. A row the leader's
                    # Sweep 1 reclaimed in the SELECT->arbiter window does not
                    # come back, which is the lost race - one awaited round
                    # trip per WORKER, not per job, is the whole point here:
                    # this path runs when the database link is already
                    # degraded.
                    if selected_ids:
                        transitioned = cast(
                            "list[asyncpg.Record]",
                            await conn.fetch(  # pyright: ignore[reportUnknownVariableType]  # Why: conn type suppressed above due to asyncpg-stubs limitation on connect().
                                isolate_jobs_sql, selected_ids, worker_id, max_backoff_seconds
                            ),
                        )
                    lost_race = len(selected_ids) - len(transitioned)
                    # The rows whose attempt the arbiter shows still standing:
                    # the batched INSERT below is fed these parallel arrays,
                    # one entry per row, so the unnest cannot silent-truncate
                    # to the shortest of them.
                    attempt_ids: list[JobId] = []
                    attempt_numbers: list[int] = []
                    attempt_started_ats: list[datetime] = []
                    attempt_worker_ids: list[UUID] = []
                    attempt_durations: list[int | None] = []
                    attempt_messages: list[str | None] = []
                    attempt_due_ats: list[datetime] = []
                    for row in transitioned:
                        # The classification reads the ARBITER's RETURNING -
                        # the same trustworthy-read doctrine the attempt
                        # row's fence below runs on: a refund that commits
                        # in the SELECT->arbiter window de-charges and
                        # un-stamps the row before the arbiter takes its
                        # lock, and the arbiter's own case then re-pends it
                        # (the budget conjunct re-evaluates on the live
                        # row). A classification from the SELECT snapshot
                        # would call that same row 'crashed' - its snapshot
                        # attempt was already spent - and fabricate a
                        # verdict the row never wrote: the ledger says
                        # pending, the reclaim event's to_state and this
                        # counter say crashed.
                        new_status: str = str(row["status"])
                        if new_status == "pending":
                            pending += 1
                        elif new_status == "cancelled":
                            cancelled += 1
                        else:
                            # The arbiter's case has exactly one remaining
                            # arm: crashed - the not-pending,
                            # not-operator-cancelled outcome of the budget
                            # case. Total by construction: no unmapped
                            # status can reach here without a case
                            # evolution, and the exhaustiveness pin
                            # (tests/test_obs_reclaim_counters.py) fails CI
                            # before that day comes - the same doctrine as
                            # the sweep's _reclaim_disposition.
                            crashed += 1
                        # The reclaim rides the crash-reclaim outbox
                        # channel exactly like the sweep's rows (see the
                        # module comment). reason='lock_expired' is the
                        # channel key -- the slice poll_reclaim_events
                        # tails and the retention carve-out keeps -- not
                        # a per-row lease claim: this row's lease may
                        # still be live (isolate fires on heartbeat-
                        # connection loss, not lease expiry), exactly as
                        # the sweep's heartbeat_timeout arm stamps the
                        # same channel value for rows whose global lease
                        # never expired. The per-event truth is
                        # cause='isolate_self' (the sweep's rows name the
                        # deadline that fired); worker_id is the
                        # last-known holder, the sweep's detail shape.
                        detail: dict[str, object] = {
                            "from_state": "running",
                            "to_state": new_status,
                            "reason": "lock_expired",
                            "cause": "isolate_self",
                            "worker_id": str(worker_id),
                        }
                        event_job_ids.append(JobId(row["id"]))
                        event_details.append(jsonb_param(detail))
                        # The standing-claim fence, read from the arbiter's
                        # RETURNING - never from the SELECT snapshot above. The
                        # gap this closes: the claim-loss reconcile's
                        # refund (_RECONCILE_LOST_CLAIMS_SQL, the same worker's
                        # heartbeat pool, or the shutdown drain's
                        # ATTEMPT_REFUND_SQL arm) can commit in the window
                        # between this path's SELECT and the arbiter -
                        # the SELECT takes no row lock, the refund matches
                        # exactly the row it sees there (running, locked by
                        # this worker, its charge de-charged and its started_at
                        # un-stamped), and an arbiter judging only (status +
                        # holder, no standing-claim conjunct) would win the
                        # transition anyway, then the INSERT below would write
                        # the snapshot's (attempt, started_at) - an epoch
                        # minted after the refund that the live counter never
                        # carried. The next claim re-mints that number (the
                        # refund's whole point) and the ledger closes the
                        # lineage with more attempt rows than the counter. The
                        # arbiter is the trustworthy read: it takes the row
                        # lock, so no refund can interleave after it, and a
                        # refund before it shows up in the RETURNING as the
                        # un-stamped, de-charged row. A returned NULL stamp is
                        # a charge this isolate never owned: record no attempt
                        # row (the reclaim event above still lands - the
                        # reclaim happened and is audited; the execution the
                        # crashed row would assert never did), and leave the
                        # re-pend standing, the same fenced shape Sweep 1's
                        # reclaim leaves (its batched INSERT carries the twin
                        # fence, _RECLAIM_ATTEMPTS_BATCH_SQL's ``WHERE
                        # a.started_at is not NULL``). The fence also keeps
                        # job_attempts.started_at's not NULL satisfied on
                        # exactly this shape (a NotNullViolation here would
                        # abort the whole isolation transaction and strand
                        # every sibling row with it).
                        if row["started_at"] is not None:
                            attempt_ids.append(JobId(row["id"]))
                            attempt_numbers.append(int(row["attempt"]))
                            # The unnest arrays are typed by their SQL casts
                            # ($3 timestamptz[], $4 uuid[], $7 timestamptz[]);
                            # the values arrive untyped off the driver, so the
                            # shape each array declares is asserted here.
                            attempt_started_ats.append(cast("datetime", row["started_at"]))
                            attempt_worker_ids.append(worker_id)
                            # NULL duration and message, as this path has
                            # always recorded: the crashed attempt's span is
                            # unknown (the worker lost the link) and the
                            # explaining text is the job row's own stamp.
                            attempt_durations.append(None)
                            attempt_messages.append(None)
                            # The attempt's due time: the claim-time
                            # scheduled_at off the arbiter's OLD row (the
                            # re-pend arm already rescheduled the live row,
                            # so the statement's RETURNING is where it
                            # survives).
                            attempt_due_ats.append(cast("datetime", row["due_at"]))
                    if attempt_ids:
                        await conn.execute(
                            insert_attempts_sql,
                            attempt_ids,
                            attempt_numbers,
                            attempt_started_ats,
                            attempt_worker_ids,
                            attempt_durations,
                            attempt_messages,
                            attempt_due_ats,
                        )
                    if event_job_ids:
                        await conn.execute(
                            INSERT_EVENTS_DETAIL_BATCH_SQL.format(schema=schema),
                            event_job_ids,
                            event_details,
                            "state_change",
                        )
                return pending, crashed, cancelled, lost_race

            # shield_with_retrieval, not plain asyncio.shield: on outer
            # cancel the isolation tx keeps running detached on a conn the
            # finally below closes, its late failure must be retrieved and
            # logged, not lost as "Task exception was never retrieved" noise
            # (see taskq._shield).
            (
                jobs_pending_count,
                jobs_crashed_count,
                jobs_cancelled_count,
                jobs_lost_race_count,
            ) = await shield_with_retrieval(_inner())
        finally:
            # Why bounded: isolate_self only runs when PG is already
            # suspected dead (heartbeat failures exceeded), so this close is
            # exactly the dead-PG hang case, unbounded, it would
            # wedge shutdown.set() below. The helper never raises, so a
            # close error cannot mask an in-flight exception or be
            # misreported as an isolate-self failure.
            await close_conn_bounded(conn, "isolate-self", CLOSE_TIMEOUT_SECS, family="mid_run")
    except Exception as exc:
        logger.warning(
            "isolate-self-failure",
            kind="isolate_self_failure",
            worker_id=str(worker_id),
            dsn_host=host,
            error=repr(exc),
        )
    finally:
        shutdown.set()
        logger.warning(
            "isolate-self-complete",
            worker_id=str(worker_id),
            jobs_pending_count=jobs_pending_count,
            jobs_crashed_count=jobs_crashed_count,
            jobs_cancelled_count=jobs_cancelled_count,
            jobs_lost_race_count=jobs_lost_race_count,
        )
