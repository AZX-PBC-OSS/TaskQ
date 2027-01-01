"""Sweep loop functions for MaintenanceLeader.

The sweep loop functions (``_sweep_loop``, ``_prune_loop``,
``_archive_expiry_loop``, ``_queue_depth_loop``,
``_reservation_slots_loop``, ``_stranded_jobs_loop``,
``_backlog_detection_loop``) live here as
module-level functions taking a :class:`~taskq.worker._leader_shared.SweepContext`
as the first parameter, the subset of ``MaintenanceLeader`` state the
sweeps need, so this module has no dependency on ``leader.py``.
"""

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import partial
from typing import Final, cast

import asyncpg
import croniter as cr
import structlog

from taskq._advisory import (
    DEFAULT_ADVISORY_UNLOCK_DRAIN_ROUNDS,
    release_session_advisory_lock_bounded,
)
from taskq.backend._protocol import ConnLike
from taskq.backend._sql_fragments import (
    RECLAIM_CANCEL_LADDER_SQL,
    WORKFLOW_NODE_ROW_SQL,
    effective_routing_queue_sql,
)
from taskq.backend._sweeps import SweepBatchSizer
from taskq.backend._txn_gucs import (
    _derive_transaction_timeout_ms,  # pyright: ignore[reportPrivateUsage]  # Why: the drain-gate liveness period must derive from the exact transaction_timeout arithmetic the bounded batches arm, not a restatement of it.
    bounded_batch_gucs,
    is_transaction_timeout,
)
from taskq.backend.clock import SystemClock
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.connections import dispatcher_command_timeout_secs, role_reaches_pooler
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    WF_ON_TERMINAL_PENDING_KEY,
    schema_lock_name,
)
from taskq.insights import StrandedActorJobs, fetch_stranded_jobs
from taskq.obs import (
    QueuePartitionSample,
    StrandedReason,
    clear_disabled_schedules_count,
    clear_queue_partition_cache,
    clear_run_reservations_cache,
    get_logger,
    otel_enabled,
    record_lock_contention,
    record_sweep_batch_size,
    record_sweep_batch_size_configured,
    record_sweep_success,
    record_sweep_timeout,
    record_sweep_unexpected_error,
    update_actor_backlog_cache,
    update_actor_oldest_pending_age_cache,
    update_actor_oldest_running_age_cache,
    update_cancel_pending_cache,
    update_chain_barriers_armed_cache,
    update_dead_letter_cache,
    update_dead_letter_prune_backlog_cache,
    update_disabled_schedules_count,
    update_failure_disabled_schedules_count,
    update_jobs_by_status_cache,
    update_jobs_retry_headroom_cache,
    update_jobs_retrying_cache,
    update_jobs_running_cache,
    update_oldest_due_age_cache,
    update_queue_depth_by_status_cache,
    update_queue_depth_cache,
    update_queue_live_workers_cache,
    update_queue_partition_cache,
    update_queue_paused_age_cache,
    update_queue_paused_cache,
    update_queue_utilization_cache,
    update_ratelimit_bucket_tokens_cache,
    update_reservation_slots_cache,
    update_run_reservations_cache,
    update_running_lease_expired_cache,
    update_scheduled_count_cache,
    update_scheduled_horizon_cache,
    update_stranded_jobs_cache,
    update_terminal_hooks_backlog_cache,
    update_wf_progress_cache,
)
from taskq.ratelimit.decision import RateLimitState
from taskq.ratelimit.registry import (
    _KEYED_IDLE_THRESHOLD,  # pyright: ignore[reportPrivateUsage]  # Why: shared constant, centralised in registry.py so the sweep and the opportunistic eviction path never drift.
    RateLimitRegistry,
)
from taskq.ratelimit.registry import (
    registry as rl_registry,
)
from taskq.worker._leader_shared import (
    _ARCHIVE_EXPIRY_DRAIN_MAX_STATEMENTS,
    _EK2,
    _EK3,
    _PRUNE_DRAIN_MAX_STATEMENTS,
    _QUERY_CANCEL_PENDING_SQL_TEMPLATE,
    _QUERY_DEAD_LETTER_PRUNE_BACKLOG_SQL_TEMPLATE,
    _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE,
    _QUERY_JOBS_RETRYING_SQL_TEMPLATE,
    _QUERY_QUEUE_DEPTH_BY_STATUS_SQL_TEMPLATE,
    _QUERY_QUEUE_DEPTH_SQL_TEMPLATE,
    _QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE,
    _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE,
    _QUERY_QUEUE_PAUSED_SQL_TEMPLATE,
    _QUERY_RESERVATION_SLOTS_SQL_TEMPLATE,
    _QUERY_SCHEDULED_HORIZON_SQL_TEMPLATE,
    SweepContext,
    _archive_expiry_sweep_with_progress,
    _build_retention_per_status,
    _dbg,
    _err,
    _load_actor_retention_overrides,
    _metric_duration,
    _metric_rows,
    _OrphanScanProgress,
    _park_while_not_leading,
    _schedule_utc_to_cron,
    _wait_for_any,
    cleanup_stale_workers,
    complete_stale_batches,
    prune_terminal_jobs,
)
from taskq.worker._transient import TRANSIENT_PG_ERRORS, UnexpectedLoopErrorGuard
from taskq.worker.cron_loop import fetch_cron_disabled_counts
from taskq.worker.deps import LeaderFlag, WorkerDeps
from taskq.worker.queue_caps import reconcile_drifted_queue_caps

__all__ = [
    "_archive_expiry_loop",
    "_backlog_detection_loop",
    "_prune_loop",
    "_queue_caps_loop",
    "_queue_depth_loop",
    "_queue_partition_gauges_loop",
    "_ratelimit_buckets_loop",
    "_reservation_slots_loop",
    "_stranded_jobs_loop",
    "_sweep_loop",
]

log: structlog.stdlib.BoundLogger = get_logger(__name__)

#: How long before an already-warned stranded actor is warned about again.
#: The condition is persistent by nature (it needs an operator to create
#: the actor_config row or point a worker's subscription at the queue),
#: so re-warning every tick would be noise; never re-warning made a
#: permanent, growing backlog invisible after one line.
_STRANDED_REWARN_SECS: float = 3600.0

#: Server-side batch bound for the prune family, as a fraction of the
#: dispatcher pool's client-side command_timeout. The batches run on
#: dispatcher-pool connections, whose command_timeout fires as an opaque
#: client ``TimeoutError``; keeping the server-side bound below it means
#: an overloaded database aborts the batch server-side
#: (``QueryCanceledError``, the transient family the SweepBatchSizer
#: breaker counts) and the next attempt runs at the latched reduced tier,
#: instead of the client cancelling with no degradation signal. 80% leaves
#: a full round-trip margin at the default 5 s pool timeout (4 s server
#: bound). Pairing a per-query timeout with a reduced-batch circuit breaker
#: ensures the server-side bound is the tighter ceiling this family lives
#: under, so the reduced tier, not a longer timeout, is what makes a
#: loaded database drainable.
_PRUNE_TIMEOUT_FRACTION: Final[float] = 0.8

#: Intra-day retry backoff for a failed prune/archive-expiry attempt: 60 s
#: doubling, capped at 30 min. The once-per-successful-attempt-per-day
#: guard is deliberate policy and stays, the retry fills only the
#: failure half, so a prune that keeps failing under load retries within
#: the day instead of waiting for tomorrow's cron fire, while a day that
#: succeeded is never pruned twice. 60 s is fast enough to drain behind a
#: passing load spike, yet slow enough not to pile onto the database that
#: just aborted the batch. Module-level (not settings) so tests shrink it
#: without threading a knob through every loop, the same contract
#: DEFAULT_MAX_CONSECUTIVE_UNEXPECTED carries.
_PRUNE_RETRY_BACKOFF_INITIAL_SECS: float = 60.0
_PRUNE_RETRY_BACKOFF_CAP_SECS: float = 1800.0

#: The flow-history arms' ROOTLESS-pass cadence (the two-pass law):
#: each arm's flows-side pass runs EVERY call; the rootless pass — the
#: orphan class (the row's pointee absent or not a flow root), a
#: PK-ordered walk that visits AT MOST the batch per pass and seeks
#: strictly past its arm's persisted cursor (``wf_rootless_sweep_state``,
#: migration 01.00.36_01 — the walk ADVANCES at a live PK
#: front instead of re-reading the same first batch forever) — runs
#: every Nth call of that arm. Coarser cadence by design: the walk is
#: batch-bounded (O(batch) visited, one jobs PK probe per visited row)
#: but its steady-state cost still stays off the every-tick path, and
#: the orphan class is rare by construction (the jobs prune deletes the
#: root, the wf rows await) — it drains over passes.
#: the five arms' gates are OFFSET — ``turns % N == arm_index % N`` — because
#: five counters in lockstep put all five walks + all five flows-side passes in
#: one tick (the tick-8 spike measured under load); the offsets spread them, at
#: most one rootless pass per tick.
_WF_ROOTLESS_PASS_EVERY: Final[int] = 8


def _wf_rootless_gate(arm: str, phase: int) -> Callable[[], bool]:
    """The every-Nth-call gate for one flow-history arm's rootless pass
    (see ``_WF_ROOTLESS_PASS_EVERY``), OFFSET by the arm's index (lockstep
    counters spiked one tick with five walks
    at once — ``turns % N == phase % N`` puts each arm's fire on its own
    turn, never two in one tick). The counter is the gate's own closure
    state — one per arm, advancing once per arm call (the retention
    specs run once per tick, never drained), so the cadence is the
    arm's own calls, not the tick clock's."""
    turns = 0

    def gate() -> bool:
        nonlocal turns
        turns += 1
        return turns % _WF_ROOTLESS_PASS_EVERY == phase % _WF_ROOTLESS_PASS_EVERY

    gate.__name__ = f"_wf_rootless_gate({arm!r}, {phase})"
    return gate


def _prune_statement_timeout_ms(command_timeout_secs: float) -> int:
    """The prune family's per-batch server-side bound under the pool it
    runs on (see ``_PRUNE_TIMEOUT_FRACTION``). Never below 1 ms: a
    sub-millisecond bound is ``statement_timeout = 0``-adjacent
    (0 disables the safety net), and the batch helpers reject it at the
    typed boundary anyway."""
    return max(1, int(command_timeout_secs * _PRUNE_TIMEOUT_FRACTION * 1000.0))


def _next_retry_backoff(current: float | None) -> float:
    """The backoff after one more failed attempt: the initial delay, then
    doubling, capped, the ladder the prune loops retry on."""
    if current is None:
        return _PRUNE_RETRY_BACKOFF_INITIAL_SECS
    return min(current * 2.0, _PRUNE_RETRY_BACKOFF_CAP_SECS)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _leader_failover_window_secs(ctx: SweepContext) -> float:
    """Worst-case single-leader failover bound derived from ``leader.py``.

    Covers lease lapse (``resolved_leader_lease``), the follower election tick
    (``heartbeat_interval``), the election upsert and courtesy advisory-lock
    probe (two ``dispatcher_command_timeout`` round trips), the two sequential
    dedicated connection opens in ``_assume_leadership``
    (``leader_monitor_conn`` and ``cron_conn``, each bounded by
    ``reload_factory_timeout`` on factory deployments or
    ``pg_connect_timeout`` on direct DSN deployments), plus the observed
    pre-promotion stale-auto-disable recovery duration carried by the
    leadership term. Sums to 120.0 s at the default settings when no recovery
    ran.
    """
    settings = ctx.deps.settings
    dedicated_open_timeout = max(
        settings.reload_factory_timeout,
        settings.pg_connect_timeout,
    )
    term = ctx.deps.leader_term
    return float(
        settings.resolved_leader_lease
        + settings.heartbeat_interval
        + 2.0 * settings.dispatcher_command_timeout
        + 2.0 * dedicated_open_timeout
        + (term.takeover_recovery_secs if term is not None else 0.0)
    )


def _demotion_count(deps: WorkerDeps) -> int:
    flag = getattr(deps, "is_leader", None)
    return int(getattr(flag, "demotion_count", 0))


def _same_leadership_term(ctx: SweepContext, demotion_count: int) -> bool:
    """Whether a completion still belongs to the term that started its read."""
    return ctx.deps.leading() and _demotion_count(ctx.deps) == demotion_count


def _can_publish(
    ctx: SweepContext,
    demotion_count: int,
    *,
    shutdown: asyncio.Event,
) -> bool:
    """Whether a sample read under *demotion_count* may publish its gauges.

    Demotion clears the leader-sampled caches synchronously, so a read that
    returns afterward must not refill them. Checking the demotion count as
    well as ``leading()`` also catches a demote-then-re-elect that happens
    while the read is in flight. Either stop signal closes the same window
    before the election loop's asynchronous handover. Callers must have no
    await between this check and every cache write.
    """
    return not _retention_stopping(ctx, shutdown) and _same_leadership_term(ctx, demotion_count)


def _demotion_edge_and_count(deps: WorkerDeps) -> tuple[asyncio.Event | None, int]:
    """Return ``(demoted_event, demotion_count)`` for real ``LeaderFlag`` deps.

    Only ``LeaderFlag`` pairs its release edge with a monotonic transition
    counter; plain ``asyncio.Event`` test stubs carry neither atomically and
    stay shutdown-only so they can neither spin nor wake early on re-election.
    """
    flag = deps.is_leader
    if isinstance(flag, LeaderFlag):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: test stand-ins pass a plain asyncio.Event without the transition counter.
        edge = flag.demoted if not flag.demoted.is_set() else None
        return edge, _demotion_count(deps)
    return None, _demotion_count(deps)


def _leadership_token(deps: WorkerDeps) -> tuple[datetime | None, int]:
    """The leadership term and demotion generation a tick started under.

    Comparing this token detects a demote-then-re-elect that happens
    entirely between two observations (both ``leading()`` reads see True),
    while a lease renewal that preserves the election timestamp leaves it
    unchanged.
    """
    term = getattr(deps, "leader_term", None)
    return (term.elected_at if term is not None else None, _demotion_count(deps))


def _leader_tick_active(
    ctx: SweepContext,
    shutdown: asyncio.Event,
    token: tuple[datetime | None, int],
) -> bool:
    """Whether leader-only work may still run in the tick that captured *token*."""
    return (
        not _retention_stopping(ctx, shutdown)
        and ctx.deps.leading()
        and _leadership_token(ctx.deps) == token
    )


def _most_recent_scheduled_fire(cron_expr: str, now_utc: datetime) -> datetime | None:
    if not callable(getattr(cr.croniter, "get_prev", None)):
        return None
    try:
        # croniter.get_prev is strictly < base; +1 us yields the fire <= now_utc.
        it = cr.croniter(cron_expr, now_utc + timedelta(microseconds=1))
        return it.get_prev(datetime).replace(tzinfo=UTC)
    except (ValueError, KeyError):
        return None


@dataclass(slots=True)
class _ScheduledSweepState:
    last_completed_date: date | None = None
    retry_backoff: float | None = None
    retry_fire_date: date | None = None
    armed_fire: datetime | None = None

    def arm_retry(self, fire_date: date) -> float:
        self.retry_backoff = _next_retry_backoff(self.retry_backoff)
        self.retry_fire_date = fire_date
        return self.retry_backoff

    def clear_retry(self) -> None:
        self.retry_backoff = None
        self.retry_fire_date = None


@dataclass(frozen=True, slots=True)
class _ScheduledTurn:
    next_fire: datetime
    check_lane: bool
    fire_date: date
    catchup_fire: datetime | None = None


def _retention_stopping(ctx: SweepContext, shutdown: asyncio.Event) -> bool:
    """Whether this worker's shutdown has begun, on either stop signal.

    The retention loops' twin of ``MaintenanceLeader._stopping``
    (worker/leader.py): the shutdown orchestrator and ``isolate_self`` arm
    ``deps.shutdown_start_event`` first and hand leadership over on it,
    while the worker-wide ``shutdown`` stays unset until the final phase,
    so a cut classifier that watched only ``shutdown`` would read a
    routine graceful deploy's drain cut as a demotion and arm retry debt
    for it.
    """
    start_event = getattr(ctx.deps, "shutdown_start_event", None)
    return shutdown.is_set() or (start_event is not None and start_event.is_set())


async def _await_scheduled_leader_turn(
    ctx: SweepContext,
    shutdown: asyncio.Event,
    state: _ScheduledSweepState,
    *,
    resolve_cron_expr: Callable[[], str],
    liveness_name: str,
) -> _ScheduledTurn | None:
    """Wait for the next scheduled fire, retry, or failover catch-up turn.

    Stop-exit contract: once shutdown has begun (either signal, see
    :func:`_retention_stopping`), this wait parks until the worker-wide
    ``shutdown`` fires and then returns ``None`` (never reaching
    ``just_promoted``, catch-up, or another scheduled sleep), so no fresh
    retention turn is armed under a worker that is stopping, even in the
    window before the election loop's ``_demote()`` clears ``leading()``.
    """
    while not shutdown.is_set():
        if not ctx.deps.leading() or ctx.deps.shutdown_start_event.is_set():
            park_started_mono = time.monotonic()
            park_started_utc = _utc_now()
            while not shutdown.is_set() and (
                not ctx.deps.leading() or ctx.deps.shutdown_start_event.is_set()
            ):
                await _park_while_not_leading(ctx.deps, shutdown, liveness_name=liveness_name)
            if shutdown.is_set():
                return None
            now_utc = _utc_now()
            # Why: taking the max of monotonic and UTC wall-clock deltas resists
            # backward NTP jumps in production while letting virtual-UTC tests
            # simulate long follower stays without wall-clock sleeps.
            parked_secs = max(
                time.monotonic() - park_started_mono,
                (now_utc - park_started_utc).total_seconds(),
            )
            if state.retry_backoff is not None:
                retry_horizon = max(
                    _leader_failover_window_secs(ctx), _PRUNE_RETRY_BACKOFF_CAP_SECS
                )
                if parked_secs > retry_horizon:
                    state.clear_retry()
            just_promoted = True
        else:
            just_promoted = False
            now_utc = _utc_now()

        cron_expr = resolve_cron_expr()
        next_fire: datetime = cr.croniter(cron_expr, now_utc).get_next(datetime).replace(tzinfo=UTC)
        check_lane = _sub_daily(cron_expr)
        failover_window = _leader_failover_window_secs(ctx)

        if not check_lane and state.retry_backoff is None:
            if state.armed_fire is not None:
                elapsed = (now_utc - state.armed_fire).total_seconds()
                if 0.0 <= elapsed <= failover_window:
                    due_fire = state.armed_fire
                    state.armed_fire = None
                    if state.last_completed_date != due_fire.date():
                        if not ctx.deps.leading():
                            state.armed_fire = due_fire
                            continue
                        return _ScheduledTurn(
                            next_fire=next_fire,
                            check_lane=False,
                            fire_date=due_fire.date(),
                            catchup_fire=due_fire,
                        )
                elif elapsed > failover_window:
                    state.armed_fire = None
            if just_promoted and state.armed_fire is None:
                prev_fire = _most_recent_scheduled_fire(cron_expr, now_utc)
                if prev_fire is not None:
                    elapsed = (now_utc - prev_fire).total_seconds()
                    if (
                        0.0 <= elapsed <= failover_window
                        and state.last_completed_date != prev_fire.date()
                    ):
                        if not ctx.deps.leading():
                            continue
                        return _ScheduledTurn(
                            next_fire=next_fire,
                            check_lane=False,
                            fire_date=prev_fire.date(),
                            catchup_fire=prev_fire,
                        )

        if not check_lane and state.retry_backoff is None:
            state.armed_fire = next_fire
        demoted, demotion_before = _demotion_edge_and_count(ctx.deps)
        woke_for_retry = await _sleep_until_next_attempt(
            shutdown,
            next_fire,
            state.retry_backoff,
            tick_period_secs=ctx.deps.settings.sweep_interval if check_lane else None,
            demoted=demoted,
        )
        if shutdown.is_set():
            return None
        _, demotion_after = _demotion_edge_and_count(ctx.deps)
        if (
            not ctx.deps.leading()
            or demotion_after != demotion_before
            or ctx.deps.shutdown_start_event.is_set()
        ):
            continue
        state.armed_fire = None
        if woke_for_retry:
            fire_date = state.retry_fire_date or next_fire.date()
        else:
            state.clear_retry()
            fire_date = next_fire.date()
        return _ScheduledTurn(
            next_fire=next_fire,
            check_lane=check_lane,
            fire_date=fire_date,
        )
    return None


async def _sleep_until_next_attempt(
    shutdown: asyncio.Event,
    next_fire: datetime,
    retry_backoff: float | None,
    *,
    tick_period_secs: float | None = None,
    demoted: asyncio.Event | None = None,
) -> bool:
    """Sleep until the next scheduled cron fire, or, after a failed
    attempt, the next backoff retry, whichever is earlier; interruptible
    by shutdown.

    ``tick_period_secs``: when set,
    a SCHEDULED wake (no
    retry pending) sleeps no longer than the tick period, so a sub-daily
    retention policy is CHECKED every leader tick instead of waiting for
    the next cron fire — the soak observed the coupling (a ``*/5`` cron with a
    180 s retention sat on its hands between fires while the hot table
    grew unbounded under a LIVE-LOOKING policy). The retry ladder is
    untouched: a pending retry still governs the wake, and the
    retry-vs-scheduled classification reads the TRUE fire horizon, never
    the tick-bounded wake, so the ladder's semantics are identical on
    both paths.

    A ``LeaderFlag`` demotion edge (*demoted*) interrupts the wait so a
    leader that loses the role parks immediately instead of holding a
    dangling timer. An already-set edge is not awaited (it would return
    at once and spin); the caller's transition fence handles that race.

    Returns True when a backoff retry was planned earlier than the next
    scheduled fire (the failure sequence continues from its current rung);
    False when the scheduled fire governs (a fresh sequence starts, so
    yesterday's capped rung does not carry into today's attempt). If
    shutdown or demotion cuts the wait short while retry debt is pending,
    this function still returns True, so callers must check shutdown and
    leadership before acting on the return value.
    """
    until_fire = max(0.0, (next_fire - _utc_now()).total_seconds())
    if retry_backoff is not None:
        secs = min(retry_backoff, until_fire)
    elif tick_period_secs is not None:
        secs = min(until_fire, tick_period_secs)
    else:
        secs = until_fire
    if demoted is not None and not demoted.is_set():
        await _wait_for_any(shutdown, demoted, timeout=secs)
    else:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(shutdown.wait(), timeout=secs)
    return retry_backoff is not None and retry_backoff < until_fire


def _sub_daily(cron_expr: str) -> bool:
    """Whether *cron_expr* fires more than once per UTC day — the
    RETENTION-CHECK LANE's predicate.

    The day-latch (``state.last_completed_date``) exists for the genuinely-daily
    lane: a day that pruned is done. On a SUB-DAILY schedule the latch
    was a silent at-most-daily conversion (measured in the soak: 80+ minutes
    with ``*/5`` + a 180 s retention produced zero prunes and zero log
    lines — the hot table grew unbounded under a policy that said 180 s).
    The fix decouples the two: a sub-daily schedule is a RETENTION
    POLICY (the thresholds live in the per-status retention fields), so
    the arm checks every tick and the latch does not gate it; a daily-or-
    slower schedule keeps the once-per-day policy untouched.

    A croniter parse that fails (the loop's own fire computation raises
    on the same expression moments later) conservatively answers False —
    the daily lane's behavior, never an unvalidated fast lane."""
    try:
        it = cr.croniter(cron_expr, _utc_now())
        first: datetime = it.get_next(datetime).replace(tzinfo=UTC)
        second: datetime = it.get_next(datetime).replace(tzinfo=UTC)
    except (ValueError, KeyError):  # pragma: no cover - the loop's own parse fires first
        return False
    return (second - first) < timedelta(hours=24)


def _retention_drain_period_secs(ctx: SweepContext, batch_bound_secs: float) -> float:
    """The drain-gate liveness period covering one full batch-bound of work.

    The gate ticks liveness between batches, so its period must cover the
    worst-case stamp-to-stamp work between two ticks - the batch bound the
    caller derives (see ``_prune_loop`` and ``_archive_expiry_loop``). The
    grace-factor compensation keeps the detector's budget
    ``max(period x watchdog_tick_grace_factor, watchdog_stale_floor)``
    above the batch bound for every legal ``watchdog_tick_grace_factor > 0``:
    at normal factors the period is the batch bound itself, while a small
    legal factor (0.5, 1.0) widens the period so ``period x grace`` still
    clears the bound by a second - without rejecting those configurations
    at load time.
    """
    return max(
        batch_bound_secs,
        (batch_bound_secs + 1.0) / ctx.deps.settings.watchdog_tick_grace_factor,
    )


def _batch_drain_gate(
    ctx: SweepContext,
    shutdown: asyncio.Event,
    *,
    loop_name: str,
    period_secs: float,
) -> Callable[[], bool]:
    """The between-batches gate the prune-family drains receive: False once
    shutdown has begun on either stop signal (worker-wide ``shutdown`` or
    ``deps.shutdown_start_event``, see ``_retention_stopping``; the drain
    stops; committed batches stay committed), a detector-2 liveness tick
    otherwise.

    The DEMOTION clause: the gate also returns False once ``leading()``
    is false, so a leader demoted mid-drain stops between batches - the
    same boundary ``_drain_bounded`` pins for the every-tick sweeps. The
    retention loops wrap it with their attempt's demotion-count parity so a
    demote/re-elect gap closes the same boundary before the final cut fence.
    Committed batches stay committed and nothing further starts under a
    pod that no longer leads: the retention deletes and the schema's
    session-advisory lock must not outlive the authority that started
    them (pinned by ``test_prune_drain_gate_stops_on_demotion`` and
    ``test_demoted_leader_stops_pruning_mid_drain``). The caller treats
    the cut as an UNFINISHED day - the date latch stays unstamped, and
    only a demotion arms the retry ladder - see ``_prune_loop``.

    The prune loops are cron-driven, up to a day between attempts, so an
    always-registered liveness entry with the cron cadence would give
    detector 2 a multi-day staleness budget and detect nothing. Instead
    the drain registers on its first tick and the loop forgets the entry
    when the attempt ends (the gated-loop pattern the leadership watchdog
    uses), with the period set to the per-batch bound so a wedged drain
    trips the detector within a few batches' worth of budget.
    """

    def gate() -> bool:
        if _retention_stopping(ctx, shutdown) or not ctx.deps.leading():
            return False
        ctx.deps.liveness.tick(loop_name, period=period_secs)
        return True

    return gate


async def _sleep_interruptible(shutdown: asyncio.Event, seconds: float) -> None:
    """Sleep that returns as soon as *shutdown* is set.

    ``MaintenanceLeader.run``'s TaskGroup waits for its children on exit,
    so a bare ``asyncio.sleep(interval)`` keeps the worker hanging for the
    full in-flight sleep after SIGTERM, with an operator-configured
    interval (e.g. ``TASKQ_STRANDED_JOBS_INTERVAL=3600``) that is an
    hour-long shutdown hang. Same pattern as the cron waits in
    ``_prune_loop`` / ``_archive_expiry_loop``; callers re-check
    ``shutdown.is_set()`` at the top of their ``while`` loop.
    """
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(shutdown.wait(), timeout=seconds)


def _is_deadline_family(exc: BaseException) -> bool:
    """Whether *exc* is the deadline family (client deadline or server cancel).

    Includes ``TimeoutError`` subclasses, server-side ``QueryCanceledError``,
    and cumulative ``transaction_timeout`` aborts (FATAL 25P04) carried on the
    exception cause chain.
    """
    return isinstance(exc, (TimeoutError, asyncpg.QueryCanceledError)) or is_transaction_timeout(
        exc
    )


def _sampler_read_failed(
    ctx: SweepContext, sampler_name: str, event: str, exc: BaseException
) -> None:
    """Report a gauge sampler whose read did not complete.

    Leader samplers clear their own gauges to absent before calling this, so a
    failed read never leaves stale values looking current; a gauge left frozen
    would make depth stop rising and age stop growing, the same flat picture a
    drained queue can paint. No job fails and nothing is retried, so the
    alertable signal is the sweep-timeout counter: this function increments
    ``taskq_maintenance_leader_sweep_timeouts_total{sweep_name=...}`` (the
    ``TaskQSweepTimeouts`` alert) and logs the warning beside it. Every
    failure is counted, not just the deadline family a completed-but-aborted
    sweep reports: for a detector, "the read did not happen" is the whole
    fault regardless of which error carried it.
    """
    record_sweep_timeout(sampler_name)
    log.warning(
        event,
        kind=f"{sampler_name}_sampling_failed",
        worker_id=str(ctx.worker_id),
        error=repr(exc),
    )


async def _sampled_sweep_batch(
    ctx: SweepContext,
    *,
    sweep_name: str,
    call: Callable[[], Awaitable[int]],
    warn_event: str,
    warn_kind: str,
    still_leading: Callable[[], bool],
) -> tuple[bool, int | None]:
    """Run one committed maintenance batch under the sweep sample discipline.

    Duration is sampled on EVERY path (the ``finally``); the row count and the
    success stamp only when the awaited call returned, so a timed-out batch
    cannot masquerade as an empty one. The success stamp is additionally
    fenced by ``still_leading`` (the caller tick's stop and leadership-term
    check), so a batch finishing after demotion or stop cannot republish the
    sweep-health gauge ``_demote`` cleared. A tolerated PG error is logged and
    counted (``record_sweep_timeout`` on the deadline family) and reported as
    ``(False, None)``; anything outside the transient set propagates to the
    caller's own backstop.

    Returns ``(clean, rows)``.
    """
    start = time.monotonic()
    rows: int | None = None
    clean = True
    try:
        rows = await call()
    except TRANSIENT_PG_ERRORS as exc:
        clean = False
        if _is_deadline_family(exc):
            record_sweep_timeout(sweep_name)
        log.warning(
            warn_event,
            kind=warn_kind,
            worker_id=str(ctx.worker_id),
            error=repr(exc),
        )
    finally:
        _metric_duration(sweep_name, start)
        if rows is not None:
            _metric_rows(sweep_name, rows)
            if still_leading():
                record_sweep_success(sweep_name)
    return clean, rows


async def _drain_bounded(
    ctx: SweepContext,
    shutdown: asyncio.Event,
    *,
    sweep_name: str,
    call: Callable[[], Awaitable[int]],
    warn_event: str,
    warn_kind: str,
    liveness_name: str = "leader.sweep",
    still_leading: Callable[[], bool] | None = None,
) -> bool:
    """Drain additional committed batches after a non-empty sweep call.

    Every batch commits, so a stopped drain is a pause, not a rollback: the
    next tick resumes where this one stopped. Up to
    ``sweep_drain_batches - 1`` further calls (the initial call already
    ran), each its own committed batch, the backend applies the batch size
    internally, so the same callable is re-invoked with no extra arguments.

    ``still_leading`` is the caller tick's stop and leadership fence; when
    omitted, the drain captures its own leadership token and stop check at
    entry. Returns False when a transient PG error ended the drain early; the
    caller marks the iteration unclean so the backstop streak is not reset.
    """
    is_active: Callable[[], bool]
    if still_leading is None:
        token = _leadership_token(ctx.deps)

        def _default_is_active() -> bool:
            return _leader_tick_active(ctx, shutdown, token)

        is_active = _default_is_active
    else:
        is_active = still_leading
    for _ in range(ctx.deps.settings.sweep_drain_batches - 1):
        # Demotion or stop begins at the same batch boundary as shutdown:
        # each batch is committed, so stopping is a pause the successor
        # resumes from rather than work lost. The tick's leadership token
        # fence also catches a demote-then-re-elect that happened mid-batch.
        if not is_active():
            break
        # Ticking between calls keeps detector 2 from ageing the loop out
        # during a long drain; name and period match the caller's outer tick.
        ctx.deps.liveness.tick(liveness_name, period=ctx.deps.settings.sweep_interval)
        clean, rows = await _sampled_sweep_batch(
            ctx,
            sweep_name=sweep_name,
            call=call,
            warn_event=warn_event,
            warn_kind=warn_kind,
            still_leading=is_active,
        )
        if not clean:
            return False
        if rows == 0:
            break
    return True


@dataclass(frozen=True, slots=True)
class _SweepSpec:
    """One leader sweep's wiring, the tick table's row.

    The hand-unrolled blocks this table replaced differed only in these
    fields (plus two structural booleans for the stale-batches sweep's
    drain-within-its-own-tolerance arm); everything around them — the
    try/except/finally skeleton, the metric sample discipline, the
    bounded drain — is one shared runner (:func:`_sweep_loop`'s
    ``run_sweep``).  Adding a sweep is appending a spec, never a
    sixth copy of the boilerplate.
    """

    #: The sweep's label across the metrics, the drain, and the debug
    #: events (``_metric_duration``/``_metric_rows``/``record_sweep_*``).
    name: str
    #: The zero-argument call: the sweep's single bounded batch.
    call: Callable[[], Awaitable[int]]
    #: The transient-failure warning's event and kind. The stale-batches
    #: sweep's warning predates the worker_id convention and omits the
    #: field — pinned verbatim (``warn_without_worker_id``), not unified.
    warn_event: str
    warn_kind: str
    #: Backend attribute names every one of which must exist to run
    #: (``hasattr`` gates: only PostgresBackend implements the
    #: maintenance sweeps, so an in-memory backend skips them).
    gated_on: tuple[str, ...] = ()
    #: True for workflow-specific sweeps gated on ``settings.workflows_enabled``.
    requires_workflows: bool = False
    #: The settings attribute whose ``timedelta(0)`` disable sentinel
    #: turns the sweep off for the deployment. For the retention arms it
    #: is the row-age window; for a ``cadence_gated`` arm it is how often
    #: the sweep runs (see that field).
    period_setting: str | None = None
    #: ``period_setting`` names how OFTEN the sweep runs rather than a
    #: row-age window: the arm runs on the first eligible tick, then at
    #: most once per period. Only the arms whose setting is documented as
    #: a cadence set this — a retention window throttles its arm to the
    #: window, i.e. an hourly prune once a day.
    cadence_gated: bool = False
    #: Extra exception types the tolerance set covers (pre-migration
    #: columns/tables riding a rolling deploy as a per-tick warn).
    extra_except: tuple[type[BaseException], ...] = ()
    #: The one-shot NotImplementedError arm (sweeps 1/2): the error event
    #: and kind, warned exactly once per process. None for the sweeps
    #: whose absence a backend signals by not having the attribute.
    unimplemented: tuple[str, str] | None = None
    #: Drain to zero within the tick after a non-empty first batch
    #: (every batch commits, so a stopped drain is a pause, not a
    #: rollback). Single-batch sweeps (retention) leave it False.
    drain: bool = False
    #: stale-batches only: the drain runs inside the tolerated call, so
    #: the pre-migration tolerance covers the drain too.
    drain_in_try: bool = False
    #: The warning log omits the worker_id field (the stale-batches
    #: sweep's original shape, preserved verbatim).
    warn_without_worker_id: bool = False
    #: Success-path debug line (rows, start); the deadline sweep names
    #: its own kind, the rest share the ``_dbg`` shape.
    dbg_tick: Callable[[int, float], None] | None = None
    #: Called when the first batch returned rows (the stale-batches
    #: sweep's completion log).
    on_rows: Callable[[int], None] | None = None


async def _evict_and_drain_process_local_state(ctx: SweepContext) -> None:
    """Run the sweep loop's non-leader process-local bookkeeping pass.

    Keyed-primitive eviction and pending reservation reclaim are per-process
    work, not leader-gated: every worker sweeps its own registry each tick, and
    the pending set is this process's own evictions. The single awaited leg
    (the pending reclaim drain) runs inside the sweep loop's tick deadline.
    """
    rl = ctx.rate_limit_registry if ctx.rate_limit_registry is not None else rl_registry
    if rl.has_keyed_reservations:
        try:
            # Why max_pending_reclaims: the pending-reclaim set's cap
            # tracks the operator's keyed-reservation ceiling, the
            # constant fallback (10 000) would let pending grow far
            # past a deliberately small setting while the tracked
            # entries themselves are capped at it.
            evicted = rl.evict_idle_keyed_reservations(
                idle_for=_KEYED_IDLE_THRESHOLD,
                max_pending_reclaims=ctx.deps.settings.max_keyed_reservations,
            )
            if evicted:
                log.debug(
                    "sweep-evicted-idle-keyed-reservations",
                    kind="evict_idle_keyed_reservations",
                    count=evicted,
                )
        except Exception as exc:
            log.warning(
                "sweep-evict-idle-keyed-reservations-failed",
                kind="evict_idle_keyed_reservations_failed",
                worker_id=str(ctx.worker_id),
                error=repr(exc),
            )
    if rl.has_keyed_rate_limits:
        try:
            # Why max_pending_reclaims: the same settings-derived bound
            # the reservation eviction above applies and the rate-limit
            # opportunistic eviction already applies, the pending set
            # mirrors the tracked entries, so the constant fallback
            # (10 000) would let pending grow far past a deliberately
            # small max_keyed_rate_limits while the tracked entries
            # themselves are capped at it.
            evicted = rl.evict_idle_keyed_rate_limits(
                idle_for=_KEYED_IDLE_THRESHOLD,
                max_pending_reclaims=ctx.deps.settings.max_keyed_rate_limits,
            )
            if evicted:
                log.debug(
                    "sweep-evicted-idle-keyed-rate-limits",
                    kind="evict_idle_keyed_rate_limits",
                    count=evicted,
                )
        except Exception as exc:
            log.warning(
                "sweep-evict-idle-keyed-rate-limits-failed",
                kind="evict_idle_keyed_rate_limits_failed",
                worker_id=str(ctx.worker_id),
                error=repr(exc),
            )
    if rl.has_partition_reservations:
        try:
            # Why its own setting: partition buckets come from
            # caller-controlled fairness-key cardinality, so their tracked
            # entries and pending reclaims share a ceiling with neither
            # keyed reservations nor keyed rate limits. One noisy tenant
            # population must not be able to evict (or refuse) a user's
            # declared keyed reservations, and the reverse.
            evicted = rl.evict_idle_partition_reservations(
                idle_for=_KEYED_IDLE_THRESHOLD,
                max_pending_reclaims=ctx.deps.settings.max_partition_reservations,
            )
            if evicted:
                log.debug(
                    "sweep-evicted-idle-partition-reservations",
                    kind="evict_idle_partition_reservations",
                    count=evicted,
                )
        except Exception as exc:
            log.warning(
                "sweep-evict-idle-partition-reservations-failed",
                kind="evict_idle_partition_reservations_failed",
                worker_id=str(ctx.worker_id),
                error=repr(exc),
            )
    # The evictions above drop registry entries only; the evicted
    # buckets' reservation_slots rows are deleted by the drain, on
    # this same non-leader-gated path (the pending set is this
    # process's own evictions, and the keyed machinery only runs on
    # workers that dispatch jobs). Nothing pending → no connection
    # acquired. The pool wait is bounded by the dispatcher command
    # timeout, the loop's convention for every pool acquire here.
    # The drain records its own failure/duration/rows metrics and
    # raises on failure; this guard (same shape as the eviction
    # blocks above) keeps a transient PG blip from tearing down the
    # sweep loop, the next tick retries with the pending set intact.
    if rl.has_pending_reservation_reclaims:
        try:
            drained = await rl.drain_pending_reservation_reclaims(
                ctx.deps.dispatcher_pool,
                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
            )
            if drained:
                log.debug(
                    "sweep-drained-pending-reservation-reclaims",
                    kind="drain_pending_reservation_reclaims",
                    count=drained,
                )
        except Exception as exc:
            log.warning(
                "sweep-drain-pending-reservation-reclaims-failed",
                kind="drain_pending_reservation_reclaims_failed",
                worker_id=str(ctx.worker_id),
                error=repr(exc),
            )


async def _sweep_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Leader sweep loop: sweeps 1/2/4, result TTL, stale workers, batches.

    The tick is TABLE-DRIVEN: every leader sweep is a :class:`SweepSpec`
    entry — name, call, tolerance, gates, drain discipline, debug event —
    and one runner executes them all, so adding a sweep is appending a
    spec, never a sixth hand-copied try/except/finally block (the copy
    the previous shape accrued per sweep, and the drift it invited: the
    stale-batches block's hand-rolled transient tuple predated the shared
    set and missed ``QueryCanceledError`` — see its spec's
    ``extra_except`` below).  Tick ORDER, gates, log events, metric
    names, and the per-sweep tolerance exceptions are carried by the
    specs verbatim; the runner is the one implementation of the sample
    discipline (duration always; rows and the success stamp only when
    the awaited call returned, so a timed-out call cannot masquerade as
    an empty sweep).

    An arm whose ``cadence_gated`` spec setting names how OFTEN it runs
    (rather than a row-age window) is gated by elapsed monotonic time: it
    runs on the first eligible tick, then skips until its period has
    elapsed; ``timedelta(0)`` still disables it outright.

    Unexpected (non-transient) errors are backstopped by
    :class:`UnexpectedLoopErrorGuard` exactly like the election, watchdog,
    cron, and scheduled-wake loops: tolerated and logged loudly for a few
    consecutive iterations, then deliberately fatal, never an instant
    silent leader teardown (which leaves the cluster with no sweeper and
    orphans 'running' forever), never an infinite silent retry. Only a
    fully successful work iteration resets the streak; a transiently
    failing one must not buy a fault more time.
    """
    guard = UnexpectedLoopErrorGuard("leader.sweep")
    # The one-shot NotImplementedError warnings: sweeps 1/2 predate the
    # hasattr-gated maintenance sweeps, their absence on a backend is a
    # warn-once error (not a silent gate), so a backend that implements
    # neither logs it exactly once per process instead of every tick.
    unimplemented_warned: set[str] = set()
    # The cadence-gated arms' last-run monotonic stamps (see
    # ``_SweepSpec.cadence_gated``): empty at loop start, so every arm's
    # first eligible tick runs — the leader that just took over owes the
    # pass, never an hour of waiting on a predecessor's clock.
    cadence_last_run: dict[str, float] = {}
    # The election timestamp stays fixed across renewals; the demotion count
    # distinguishes terms for embedders that drive the flag without a lease
    # term. Together they catch a demote/re-elect with no follower pass.
    cadence_leader_token: tuple[datetime | None, int] | None = None
    # Loop-invariant sweep-1 arguments; hoisted so the drain closure below
    # binds outer names, not per-iteration locals.
    cancellation_grace = timedelta(seconds=ctx.deps.settings.cancellation_grace_period)
    cleanup_grace = timedelta(seconds=ctx.deps.settings.cleanup_grace_period)
    stale_workers_grace = timedelta(
        seconds=ctx.deps.settings.heartbeat_interval
        * (ctx.deps.settings.max_heartbeat_failures + 3)
    )

    async def sweep_1_call() -> int:
        return await ctx.backend.reclaim_expired_locks(cancellation_grace, cleanup_grace)

    async def sweep_2_call() -> int:
        return await ctx.backend.deadline_sweep()

    async def leaked_slots_call() -> int:
        # PG-only sweeps: each call acquires its own dispatcher connection
        # so every committed batch of a drain is independent, and the
        # bound is the operator-tunable event_writer_batch_size, mirroring
        # the stale-batch sweep's wiring.
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=ctx.deps.settings.dispatcher_command_timeout
        ) as conn:
            return cast(
                "int",
                await ctx.backend.sweep_leaked_reservation_slots(  # type: ignore[reportAttributeAccessIssue]  # Why: guarded by the spec's hasattr gate; only PostgresBackend implements these maintenance sweeps.
                    conn,
                    schema=ctx.deps.settings.schema_name,
                    batch_size=ctx.deps.settings.event_writer_batch_size,
                ),
            )

    async def expired_results_call() -> int:
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=ctx.deps.settings.dispatcher_command_timeout
        ) as conn:
            return cast(
                "int",
                await ctx.backend.sweep_expired_results(  # type: ignore[reportAttributeAccessIssue]  # Why: guarded by the spec's hasattr gate; only PostgresBackend implements these maintenance sweeps.
                    conn,
                    schema=ctx.deps.settings.schema_name,
                    batch_size=ctx.deps.settings.event_writer_batch_size,
                    workflows_enabled=ctx.deps.settings.workflows_enabled,
                ),
            )

    # Lazy sizer: built on the first retention tick so the breaker's one-way
    # latch survives across ticks without reading settings on backends that
    # never enter this gated arm.
    event_retention_sizer: SweepBatchSizer | None = None

    async def event_retention_call() -> int:
        nonlocal event_retention_sizer
        demotion_count = _demotion_count(ctx.deps)
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=ctx.deps.settings.dispatcher_command_timeout
        ) as conn:
            if event_retention_sizer is None:
                event_retention_sizer = SweepBatchSizer(
                    default_size=ctx.deps.settings.event_retention_batch_size,
                    divisor=ctx.deps.settings.event_writer_reduced_batch_divisor,
                    failure_threshold=ctx.deps.settings.sweep_breaker_failure_threshold,
                    window_secs=ctx.deps.settings.sweep_breaker_window_secs,
                )
            size = event_retention_sizer.effective_size()
            # The pool checkout can outlive this tick's leadership term. The
            # demotion path clears these caches, so re-check with no await
            # before either write instead of refilling them from the old term.
            if _can_publish(ctx, demotion_count, shutdown=shutdown):
                record_sweep_batch_size("job_events_retention", size)
                record_sweep_batch_size_configured(
                    "job_events_retention", event_retention_sizer.default_size
                )
            try:
                count = cast(
                    "int",
                    await ctx.backend.sweep_expired_events(  # type: ignore[reportAttributeAccessIssue]  # Why: guarded by the spec's hasattr gate; only PostgresBackend implements these maintenance sweeps.
                        conn,
                        schema=ctx.deps.settings.schema_name,
                        retention=ctx.deps.settings.event_retention_period,
                        batch_size=size,
                        statement_timeout_ms=_prune_statement_timeout_ms(
                            ctx.deps.settings.dispatcher_command_timeout
                        ),
                    ),
                )
            except Exception as exc:
                if _is_deadline_family(exc):
                    event_retention_sizer.on_timeout()
                raise
            event_retention_sizer.on_success()
            return count

    async def keyed_reclaim_call() -> int:
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=ctx.deps.settings.dispatcher_command_timeout
        ) as conn:
            return cast(
                "int",
                await ctx.backend.sweep_idle_keyed_rows(  # type: ignore[reportAttributeAccessIssue]  # Why: guarded by the spec's hasattr gate; only PostgresBackend implements these maintenance sweeps.
                    conn,
                    schema=ctx.deps.settings.schema_name,
                    horizon=ctx.deps.settings.keyed_row_reclaim_period,
                    batch_size=ctx.deps.settings.keyed_row_reclaim_batch_size,
                ),
            )

    async def dlq_prune_call() -> int:
        # The closed-episode prune: an episode is a REFERENCE to its source
        # job, so once it is closed and prune-ready (discarded /
        # source_reopened, or redriven with the source gone from hot jobs) the
        # row is dead weight and nothing else ever deletes it.
        # Open episodes are never age-deleted, and a redriven episode whose
        # source is still in jobs is retained however old it is - it is the
        # record the source-retry guard reads (src/taskq/backend/_dlq.py). The
        # backend keeps each batch under SET LOCAL statement_timeout, and the
        # spec's drain re-invokes this call until it returns an empty batch,
        # so a deep backlog lands across committed batches rather than one
        # long transaction. The batch is the prune family's own knob.
        return await ctx.backend.prune_closed_dead_letters(
            ctx.deps.settings.dlq_closed_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
        )

    async def stale_workers_call() -> int:
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=ctx.deps.settings.dispatcher_command_timeout
        ) as conn:
            return await cleanup_stale_workers(
                conn,
                worker_id=ctx.worker_id,
                staleness=stale_workers_grace,
                schema=ctx.deps.settings.schema_name,
                batch_size=ctx.deps.settings.event_writer_batch_size,
            )

    async def stale_batches_call() -> int:
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=ctx.deps.settings.dispatcher_command_timeout
        ) as conn:
            return await complete_stale_batches(
                conn,
                schema=ctx.deps.settings.schema_name,
                batch_size=ctx.deps.settings.event_writer_batch_size,
            )

    async def wf_join_rederive_call() -> int:
        # the workflow healing arms — wired here, not in the backend: the
        # import law keeps every workflows import out of module scope outside
        # the package (the arms live in taskq.workflows._sweep; this is their
        # registration), so each call imports lazily. The arms take the
        # dispatcher pool and manage their own bounded transactions; each
        # returns a count.
        from taskq.workflows._sweep import sweep_join_rederive
        from taskq.workflows.engine import render_workflow_sql

        wsql = render_workflow_sql(ctx.deps.settings.schema_name)
        summary = await sweep_join_rederive(
            ctx.deps.dispatcher_pool,
            wsql,
            batch_size=ctx.deps.settings.event_writer_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        return (
            summary.blocked
            + summary.blocked_required
            + summary.cancelled_parent
            + summary.flow_fenced
            + summary.reconciled
            + summary.roots_updated
            + summary.barriers_released
            + summary.barriers_fenced
            + summary.barriers_cancelled_source
            + len(summary.fired)
        )

    async def wf_terminal_hook_settle_call() -> int:
        # The run-level terminal hook's isolated backstop: settling a run's hook
        # is bounded row work of its own, so it never rides the re-derive arm's
        # transaction (which fires joins and delivers their consumers). One
        # bounded batch per pass over ``jobs_wf_on_terminal_pending_idx``; the
        # drain loop pulls the remainder. The lazy import keeps the import law.
        from taskq.workflows._effects import settle_terminal_hooks
        from taskq.workflows.engine import render_workflow_sql

        return await settle_terminal_hooks(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            batch_size=ctx.deps.settings.event_writer_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_outbox_drain_call() -> int:
        from taskq.workflows._sweep import drain_outbox
        from taskq.workflows.engine import render_workflow_sql

        return await drain_outbox(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            batch_size=ctx.deps.settings.event_writer_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_child_join_wake_call() -> int:
        # the child flow's terminal is the join hold's resolver — the terminal
        # child CAS-delivers the held join, the parent node resumes, the
        # transport knocks. The lazy import keeps the import law.
        from taskq.workflows.api._hitl import sweep_child_joins
        from taskq.workflows.engine import render_workflow_sql

        return await sweep_child_joins(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_signal_sweep_call() -> int:
        # the expiry arm — the deadline is DB-CLOCK compared; the expired human
        # hold → the defined 'abandoned' state (never a silent orphan) — and
        # the timer arm (the hold whose resolver is the clock): the due timer
        # hold → resolved 'delivered' with the clock's own wake record (the
        # inverted face: the wake, never the fail-close). The lazy import keeps
        # the import law.
        from taskq.workflows.api._hitl import sweep_due_timers, sweep_expired_signals

        expired = await sweep_expired_signals(
            ctx.deps.dispatcher_pool,
            schema=ctx.deps.settings.schema_name,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        fired = await sweep_due_timers(
            ctx.deps.dispatcher_pool,
            schema=ctx.deps.settings.schema_name,
            # the leader's arm empties the due set per tick (batch-bounded per
            # iteration) — the one-batch-per-pass face measured a ~50-minute
            # worst-case tail at 10k due timers.
            drain=True,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        return expired + fired

    async def wf_hold_stamp_reconcile_call() -> int:
        # measured in the soak: the SIGKILL-during-a-held-loop wedge — a
        # pending node whose metadata.hold stamp survived its hold's resolution
        # is unclaimable forever under the claimable fence; the soak measured
        # 20 runs wedged this way, undetected, unnamed. . The arm's law: the
        # hold's state decides — still 'held' → the held representation stands
        # (the resume re-dispatches); delivered/abandoned/cancelled/absent →
        # the stamp cleared + the row re-claims (the body's re-execution lands
        # the next named state). The lazy import keeps the import law.
        #
        # The batch knob is event_writer_batch_size (this arm writes no
        # job_events rows; it borrows the committed-batch bound every
        # drain-bodied sweep uses), and the spec is drain=True:
        # sweep_drain_batches re-invocations per tick. The production ceiling
        # is therefore event_writer_batch_size x sweep_drain_batches —
        # 100 x 8 = 800 cleared rows per sweep tick at the defaults — and a
        # wider backlog drains over further ticks. An operator who lowers the
        # event-writer batch size for its own documented reason lowers this
        # repair's throughput by the same factor. Pinned at the wiring by
        # tests/test_leader_sweep_tick_table.py.
        from taskq.workflows._sweep import sweep_hold_stamps
        from taskq.workflows.engine import render_workflow_sql

        return await sweep_hold_stamps(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            batch_size=ctx.deps.settings.event_writer_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    # Bounded emit recovery arms: pending-intent selection (global rotation
    # over `wf_emit_capacity`) and the bounded exact-marker sweep (for missed
    # terminal notifications). Both stop immediately when their index query
    # returns empty; neither performs a full scan of parked jobs.
    async def wf_emit_intent_drain_call() -> int:
        from taskq.workflows._emit import drain_pending_emit_intents
        from taskq.workflows.engine import render_workflow_sql

        lock = ctx.wf_emit_drain_lock
        if lock is not None:
            # The periodic sweep is a fallback for missed notifications. If
            # the leader's event/backfill drain arm is already running a pass,
            # skip this tick rather than contending on the same rotation cursor
            # and per-flow advisory locks (or stalling the rest of _sweep_loop).
            if lock.locked():
                return 0
            async with lock:
                return await drain_pending_emit_intents(
                    ctx.deps.dispatcher_pool,
                    render_workflow_sql(ctx.deps.settings.schema_name),
                    # The maintenance-interval selection (the M family's own read).
                    trigger="interval",
                    acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
                )
        return await drain_pending_emit_intents(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            # The maintenance-interval selection (the M family's own read).
            trigger="interval",
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_emit_marker_sweep_call() -> int:
        from taskq.workflows._emit import sweep_emit_markers
        from taskq.workflows.engine import render_workflow_sql

        return await sweep_emit_markers(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(
                ctx.deps.settings.schema_name,
                # Capacity adoption rides per-flow transactions on this pool.
                # Give its PG 19 render the same stale-pooler protection as the
                # runner-owned create and emit paths.
                prefer_sql=role_reaches_pooler(ctx.deps.settings, direct_role=True),
            ),
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_outbox_retention_call() -> int:
        # delivered outbox rows retained forever — measured at 5.9k and
        # growing, monotone, no pruner. . The retention policy's own row: the
        # delivered rows past the TTL delete, one bounded batch per pass;
        # undelivered rows are the drain's. The period gate is the
        # settings-level disable sentinel (timedelta(0) → the spec's period
        # gate skips the arm — a brand-new deletion loop's safe
        # misconfiguration is off). the batch is the prune family's own knob
        # (prune_batch_size: the borrowed event_writer_batch_size(100) drains a
        # monotone population 100 rows per pass). The lazy import keeps the
        # import law.
        from taskq.workflows._sweep import prune_delivered_outbox
        from taskq.workflows.engine import render_workflow_sql

        return await prune_delivered_outbox(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            retention=ctx.deps.settings.workflow_outbox_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_step_cache_retention_call() -> int:
        # the cross-run cache's expired rows pruned — the lookup's freshness
        # leg already refuses them (a miss; the body re-runs and the store's
        # CAS re-fills), this arm deletes the dead weight so the expired
        # population never grows monotone-forever (the delivered-outbox arm's
        # own defect class). The period gate is the settings-level disable
        # sentinel (timedelta(0) → the spec's period gate skips the arm — a
        # brand-new deletion loop's safe misconfiguration is off).
        # UndefinedTableError rides the tolerance set (pre-migration tolerance,
        # the rolling-deploy pattern): a rolling deploy runs this code against
        # a schema whose wf_step_cache has not landed yet, which is a per-tick
        # warn until migration 01.00.33 applies, not the arm's death. the batch
        # is the prune family's own knob (prune_batch_size, the outbox arm's
        # mirror). The lazy import keeps the import law.
        from taskq.workflows._sweep import prune_expired_step_cache
        from taskq.workflows.engine import render_workflow_sql

        return await prune_expired_step_cache(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

        # one per arm, the coarser cadence the orphan class rides (every Nth arm

    # call — see _WF_ROOTLESS_PASS_EVERY), OFFSET per arm (the phase spreads
    # the five walks across the ticks — never two in one tick).
    edge_rootless_gate = _wf_rootless_gate("wf_edge", 0)
    join_fire_rootless_gate = _wf_rootless_gate("wf_join_fire", 1)
    step_ledger_rootless_gate = _wf_rootless_gate("wf_step_ledger", 2)
    signals_rootless_gate = _wf_rootless_gate("wf_signals", 3)
    node_progress_rootless_gate = _wf_rootless_gate("wf_node_progress", 4)

    async def wf_edge_retention_call() -> int:
        # the flow-history tables (wf_edge, wf_step_ledger, wf_join_fire,
        # wf_signals, wf_node_progress + the stream's fold into the
        # node_progress arm) grew monotone-forever — no retention arm, no FK
        # for the job prune to cascade. the two-pass law: the flows-side pass
        # selects the terminal-aged roots first (a tiny jobs-side set via
        # jobs_finished_at_idx) and deletes each selected flow's rows via the
        # table's flow_id index — the zero-doomed steady state is O(terminal
        # flows), never the full-table walk with 2 jobs-probes per row (that
        # walk hit TimeoutError at 3M rows); the rootless leg (the orphan
        # class: the pointee absent or not a flow root) rides the batch-bounded
        # walk on the coarser cadence above, seeking strictly past its arm's
        # persisted cursor (migration 01.00.36_01: a live pk front's rows are
        # visited once and the walk moves past them; without the cursor it
        # would re-read the same first batch forever, the orphans stranded).
        # The period gate is the settings-level disable sentinel (timedelta(0)
        # → the spec's period gate skips the arm), and the arms default off —
        # they prune the flow history, not derived data (the operator opts in;
        # the upgrade deletes nothing by surprise). the batch is the prune
        # family's own knob (prune_batch_size: the borrowed
        # event_writer_batch_size(100) would drain a 10M backlog in ~35 days
        # per table). The lazy import keeps the import law.
        from taskq.workflows._sweep import prune_wf_edge, prune_wf_edge_rootless
        from taskq.workflows.engine import render_workflow_sql

        deleted = await prune_wf_edge(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            retention=ctx.deps.settings.workflow_edge_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        if edge_rootless_gate():
            deleted += await prune_wf_edge_rootless(
                ctx.deps.dispatcher_pool,
                render_workflow_sql(ctx.deps.settings.schema_name),
                batch_size=ctx.deps.settings.prune_batch_size,
                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
            )
        return deleted

    async def wf_join_fire_retention_call() -> int:
        # the exactly-once ledger is dead weight on a terminal flow (a terminal
        # flow never re-fires). Two-pass law, prune-family batch knob, rootless
        # cadence: see wf_edge_retention_call's note. The lazy import keeps the
        # import law.
        from taskq.workflows._sweep import prune_wf_join_fire, prune_wf_join_fire_rootless
        from taskq.workflows.engine import render_workflow_sql

        deleted = await prune_wf_join_fire(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            retention=ctx.deps.settings.workflow_join_fire_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        if join_fire_rootless_gate():
            deleted += await prune_wf_join_fire_rootless(
                ctx.deps.dispatcher_pool,
                render_workflow_sql(ctx.deps.settings.schema_name),
                retention=ctx.deps.settings.workflow_join_fire_retention_period,
                batch_size=ctx.deps.settings.prune_batch_size,
                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
            )
        return deleted

    async def wf_step_ledger_retention_call() -> int:
        # one row per attempt — the hot table's fastest grower. Two-pass law,
        # prune-family batch knob, rootless cadence: see
        # wf_edge_retention_call's note. The lazy import keeps the import law.
        from taskq.workflows._sweep import prune_wf_step_ledger, prune_wf_step_ledger_rootless
        from taskq.workflows.engine import render_workflow_sql

        deleted = await prune_wf_step_ledger(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            retention=ctx.deps.settings.workflow_step_ledger_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        if step_ledger_rootless_gate():
            deleted += await prune_wf_step_ledger_rootless(
                ctx.deps.dispatcher_pool,
                render_workflow_sql(ctx.deps.settings.schema_name),
                retention=ctx.deps.settings.workflow_step_ledger_retention_period,
                batch_size=ctx.deps.settings.prune_batch_size,
                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
            )
        return deleted

    async def wf_signals_retention_call() -> int:
        # a terminal flow's held signals are exactly the abandoned-hold class —
        # they delete with the flow; a live flow's holds are never touched.
        # Two-pass law, prune-family batch knob, rootless cadence: see
        # wf_edge_retention_call's note. The lazy import keeps the import law.
        from taskq.workflows._sweep import prune_wf_signals, prune_wf_signals_rootless
        from taskq.workflows.engine import render_workflow_sql

        deleted = await prune_wf_signals(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            retention=ctx.deps.settings.workflow_signals_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        if signals_rootless_gate():
            deleted += await prune_wf_signals_rootless(
                ctx.deps.dispatcher_pool,
                render_workflow_sql(ctx.deps.settings.schema_name),
                retention=ctx.deps.settings.workflow_signals_retention_period,
                batch_size=ctx.deps.settings.prune_batch_size,
                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
            )
        return deleted

    async def wf_node_progress_retention_call() -> int:
        # the state channel outlives its flows forever; the flow is reached
        # through the node's jobs row. Two-pass law (the flows-side join
        # through the node rows; the node-gone / no-flow_id / non-root-pointee
        # legs on the rootless cadence), prune-family batch knob: see
        # wf_edge_retention_call's note. the sixth TABLE'S fold (the documented
        # call): the same arm's statement also deletes the doomed flows'
        # wf_node_stream rows (a dead node's ring — nodes x 64 — never had a
        # pruner; the stream rows carry flow_id directly, its own LIMIT bounds
        # the second delete), and the arm's rootless pass runs the stream's
        # orphan walk off the stream's own cursor (wf_rootless_sweep_state).
        # One pass, two batch-bounded deletes/walks — the family's
        # one-batch-per-pass law's documented allowance. The lazy import keeps
        # the import law.
        from taskq.workflows._sweep import (
            prune_wf_node_progress,
            prune_wf_node_progress_rootless,
        )
        from taskq.workflows.engine import render_workflow_sql

        deleted = await prune_wf_node_progress(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            retention=ctx.deps.settings.workflow_node_progress_retention_period,
            batch_size=ctx.deps.settings.prune_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )
        if node_progress_rootless_gate():
            deleted += await prune_wf_node_progress_rootless(
                ctx.deps.dispatcher_pool,
                render_workflow_sql(ctx.deps.settings.schema_name),
                retention=ctx.deps.settings.workflow_node_progress_retention_period,
                batch_size=ctx.deps.settings.prune_batch_size,
                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
            )
        return deleted

    async def wf_loop_budget_call() -> int:
        # the budget sweep — the budget wall + the iteration-cap wall, one arm,
        # `AND NOT budget_paused` (the held-loop inertness); the exhaustion is
        # the named state and the flow terminalizes in the same tx. The lazy
        # import keeps the import law.
        from taskq.workflows._sweep import sweep_loop_budget
        from taskq.workflows.engine import render_workflow_sql

        return await sweep_loop_budget(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_phantom_reap_call() -> int:
        from taskq.workflows._sweep import reap_phantom_ledger
        from taskq.workflows.engine import render_workflow_sql

        return await reap_phantom_ledger(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_cancelled_claims_call() -> int:
        # The operator's cancelled claims' crash recovery: a held workflow
        # node whose cancel outlived the grace ladder terminalises through
        # the engine's operator-cancel door (the generic reclaim sweep
        # excludes workflow nodes from its cancel leg — a node's terminal is
        # the engine's). The lazy import keeps the import law.
        from taskq.workflows._sweep import reclaim_cancelled_claims
        from taskq.workflows.engine import render_workflow_sql

        return await reclaim_cancelled_claims(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            cancellation_grace=cancellation_grace,
            cleanup_grace=cleanup_grace,
            batch_size=ctx.deps.settings.event_writer_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_run_reservation_reclaim_call() -> int:
        # A run that died holding its run_reservations seats (a SIGKILL, a
        # cancelled run whose drain never finished) would otherwise deny its
        # bucket forever: this is the third leak-defense layer, the durable
        # backstop behind the transactional doors and the acquire-time steal.
        # Bounded per call (the statement's own MATERIALIZED LIMIT window, one
        # committed batch) and registered as a drain, so a backlog deeper than
        # one batch drains over further calls inside the same tick. The spec's
        # failure-path instrumentation is the shared one: duration always in the
        # `finally`, `record_sweep_timeout("wf_run_reservation_reclaim")` on the
        # deadline family, and rows only when the call returned (a batch is one
        # atomic statement, so a failed batch committed nothing to count). The
        # lazy import keeps the import law.
        from taskq.workflows._run_reservations import reclaim_dead_run_slots
        from taskq.workflows.engine import render_workflow_sql

        return await reclaim_dead_run_slots(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            batch_size=ctx.deps.settings.event_writer_batch_size,
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_nodeless_root_reap_call() -> int:
        # a root row with zero node rows — the orphan shape a future
        # statement-order regression could commit — past the grace is reaped
        # 'failed' loudly (the maintenance derivation can never develop it: its
        # rollup inner-joins the node rows). The lazy import keeps the import
        # law.
        from taskq.workflows._sweep import reap_nodeless_roots
        from taskq.workflows.engine import render_workflow_sql

        return await reap_nodeless_roots(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    async def wf_progress_ring_prune_call() -> int:
        # the stream channel's backstop — leaked rings (emissions that stopped
        # before the append-trim could hold, any future writer bug's unpruned
        # shape) are trimmed back to the ring bound, rank-based per node. The
        # lazy import keeps the import law.
        from taskq.workflows._sweep import sweep_progress_ring_prune
        from taskq.workflows.engine import render_workflow_sql

        return await sweep_progress_ring_prune(
            ctx.deps.dispatcher_pool,
            render_workflow_sql(ctx.deps.settings.schema_name),
            acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
        )

    def _dbg_tick(event: str) -> Callable[[int, float], None]:
        """The standard success-path debug line: the sweep's tick event."""

        def _log(rows: int, start: float) -> None:
            _dbg(event, event, rows, start)

        return _log

    def _dbg_deadline_exceeded_tick(rows: int, start: float) -> None:
        # The deadline sweep's debug line predates _dbg and names its own
        # kind; the shape is pinned verbatim so the log schema does not move.
        log.debug(
            "sweep_deadline_exceeded_tick",
            kind="deadline_exceeded_sweep",
            count=rows,
            sweep_duration_ms=int((time.monotonic() - start) * 1000),
        )

    def _log_stale_batches_completed(rows: int) -> None:
        log.info("stale-batches-completed", kind="batch", count=rows)

    # The tick's sweep table, in execution order.  Each entry's comments
    # carry the design rationale the hand-unrolled blocks documented.
    specs: tuple[_SweepSpec, ...] = (
        _SweepSpec(
            # Sweep 1: reclaim_expired_locks.
            name="expired_locks",
            call=sweep_1_call,
            warn_event="sweep-expired-locks-failed",
            warn_kind="sweep_expired_locks_failed",
            drain=True,
            dbg_tick=_dbg_tick("sweep_expired_locks_tick"),
            unimplemented=("sweep_expired_locks_unimplemented", _EK2),
        ),
        _SweepSpec(
            # Sweep 2: deadline_sweep.
            name="deadline_exceeded",
            call=sweep_2_call,
            warn_event="sweep-deadline-exceeded-failed",
            warn_kind="sweep_deadline_exceeded_failed",
            drain=True,
            dbg_tick=_dbg_deadline_exceeded_tick,
            unimplemented=("sweep_deadline_exceeded_unimplemented", _EK3),
        ),
        _SweepSpec(
            # Sweep 4: leaked reservation slots.
            name="leaked_slots",
            call=leaked_slots_call,
            warn_event="sweep-leaked-slots-failed",
            warn_kind="sweep_leaked_slots_failed",
            gated_on=("sweep_leaked_reservation_slots",),
            drain=True,
            dbg_tick=_dbg_tick("sweep_leaked_slots_tick"),
        ),
        _SweepSpec(
            # Result TTL expiry.
            name="expired_results",
            call=expired_results_call,
            warn_event="sweep-expired-results-failed",
            warn_kind="sweep_expired_results_failed",
            gated_on=("sweep_leaked_reservation_slots",),
            drain=True,
            dbg_tick=_dbg_tick("sweep_expired_results_tick"),
        ),
        _SweepSpec(
            # Event retention: one committed batch per tick, deliberately
            # not a _drain_bounded drain.  The design settles
            # slow-and-constant: at the default 30 s sweep_interval and
            # 10 000-row batch that is ~333 deletions/s against the
            # measured ~200 events/s steady insert rate, so a 6.5 M-row
            # backlog (a retention reduction from 30 d to 7 d) drains in
            # ~5.4 h idle / ~13.6 h loaded, every batch committed, every
            # tick short, and the tick's cost stays independent of the
            # backlog it is recovering from.  The period gate is the
            # settings-level disable sentinel: timedelta(0) disables the
            # sweep, and a disabled sweep acquires no connection and logs
            # nothing.
            name="job_events_retention",
            call=event_retention_call,
            warn_event="sweep-job-events-retention-failed",
            warn_kind="sweep_job_events_retention_failed",
            gated_on=("sweep_leaked_reservation_slots", "sweep_expired_events"),
            period_setting="event_retention_period",
            dbg_tick=_dbg_tick("job_events_retention_tick"),
        ),
        _SweepSpec(
            # Fleet-wide keyed-row reclaim: one bounded, committed batch
            # per table per tick, deliberately not a _drain_bounded
            # drain, the same slow-and-constant discipline the
            # event-retention sweep settled.  This is the fleet half of
            # keyed reclamation: the per-worker eviction+drain below only
            # ever names rows its own process materialised, so keyed
            # reservation_slots / rate_limit_buckets rows orphan when the
            # worker that created them dies (the residual the keyed-row
            # lifecycle exists to close).  The rows carry their own
            # staleness, the keyed mark plus last_used_at, refreshed by
            # the acquire/release/upsert statements that already touch
            # them, and sweep_idle_keyed_rows deletes marked rows unused
            # past the horizon, bounded per tick (static buckets and
            # redis-backend keyed rows are never marked, never deleted).
            # Period gate as above.  UndefinedColumnError rides the
            # tolerance set (pre-migration tolerance, the stale-batches
            # sweep's pattern): a rolling deploy runs this code against a
            # schema whose keyed/last_used_at columns have not landed
            # yet, which is a per-tick warn until migration
            # 01.00.10_02 (keyed_row_fleet_reclaim) applies, not the
            # deliberately-fatal unexpected-error streak.
            name="keyed_row_reclaim",
            call=keyed_reclaim_call,
            warn_event="sweep-keyed-row-reclaim-failed",
            warn_kind="sweep_keyed_row_reclaim_failed",
            gated_on=("sweep_leaked_reservation_slots", "sweep_idle_keyed_rows"),
            period_setting="keyed_row_reclaim_period",
            extra_except=(asyncpg.exceptions.UndefinedColumnError,),
            dbg_tick=_dbg_tick("keyed_row_reclaim_tick"),
        ),
        _SweepSpec(
            # The closed dead-letter episodes' prune: a closed episode is a
            # reference to a source job whose redrive/discard already happened,
            # so past the retention window it is dead weight and nothing else
            # deletes it. Two classes are never age-deleted: an OPEN episode
            # (nobody has worked it, so it must stay visible no matter how old
            # it is, which is exactly what the oldest-age gauge measures) and a
            # 'redriven' episode whose source row is still in jobs (it is the
            # record retry_job's redriven-source guard reads, so deleting it
            # would let the already-redriven source run twice). The period gate
            # is the deletion-sweep family's zero-means-off sentinel
            # (`TASKQ_DLQ_CLOSED_RETENTION_PERIOD=0` disables the arm). Schema
            # mismatch is NOT tolerated here: boot refuses to start while any
            # pre-phase migration is pending (worker/_bootstrap.py), so a
            # missing table or column after boot can only be schema drift, a
            # broken half-revert, or a SQL defect - the unexpected-error
            # backstop, never an indefinite warn with pruning silently off.
            name="dlq_prune",
            call=dlq_prune_call,
            warn_event="sweep-dlq-prune-failed",
            warn_kind="sweep_dlq_prune_failed",
            period_setting="dlq_closed_retention_period",
            drain=True,
            dbg_tick=_dbg_tick("dlq_prune_tick"),
        ),
        _SweepSpec(
            # Stale-worker cleanup: one bounded batch per call, drained
            # the same way.  The window bounds workers per call, which
            # bounds the DDL on DELETE fan-out (the job_attempts set NULL
            # rewrites) per transaction.
            name="stale_workers",
            call=stale_workers_call,
            warn_event="cleanup-stale-workers-failed",
            warn_kind="cleanup_stale_workers_failed",
            gated_on=("sweep_leaked_reservation_slots",),
            drain=True,
            dbg_tick=_dbg_tick("cleanup_stale_workers_tick"),
        ),
        _SweepSpec(
            # Stale-batch completion is a leader sweep
            # (docs/guides/workers.md; docs/architecture.md
            # "``complete_stale_batches`` leader sweep"): batches whose
            # completion hook was lost (consumer crash between the
            # terminal write and complete_batch/abort_batch) stay
            # `active` forever without it, wait_for_batch can snooze
            # indefinitely and prune_old_batches only deletes completed
            # rows.  Deliberately not nested under the keyed-registry
            # conditions below: those are process-local and, in the
            # default deployment, empty.
            # UndefinedTableError rides the tolerance set (pre-migration
            # tolerance): the hand-rolled tuple here predated the shared
            # transient set and missed QueryCanceledError, a server-side
            # cancel of the (now batched) completion statement escaped to
            # the unexpected-error backstop as though it were a bug,
            # counting toward the deliberately-fatal streak.
            name="stale_batches",
            call=stale_batches_call,
            warn_event="stale-batches-sweep-failed",
            warn_kind="batch",
            gated_on=("sweep_leaked_reservation_slots",),
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            drain_in_try=True,
            warn_without_worker_id=True,
            on_rows=_log_stale_batches_completed,
        ),
        _SweepSpec(
            # the workflow healing arms — the three sweep arms registered into
            # the tick's table . Gated on this backend's own workflow
            # capability marker — the same hasattr seam every other sweep is
            # admitted through, each capability its own marker ; the lazy
            # imports keep the import law (nothing outside the package imports
            # taskq.workflows at module scope). * wf_join_rederive — the
            # lock-first re-derive + fire: heals the tx1→tx2 crash window (the
            # parent terminalized, the decrement/fire never ran) by reconciling
            # the counter cache from the edge ledger, firing the firable joins
            # and delivering their consumers (the fire's outbox rows ride the
            # pass's transaction; a fired join whose stamped workflow name is
            # not registered in this process is stamped ``body_unavailable``
            # and warned — the deployment defect is loud, never a wedged join).
            # * wf_outbox_drain — the delivery half: inserts the fired
            # joins' consumer rows idempotently (the composite arbiter) and
            # flips the undelivered flag in the same tx. * wf_phantom_reap —
            # fences 'running' ledger rows on terminal flows (the rows-alone
            # reconstruction reconciles, pin 15). UndefinedTableError
            # tolerance: a rolling deploy may run this code against a schema
            # the 01.00.24 round has not landed on yet — a per-tick warn until
            # the migration applies, never the deliberately-fatal streak (the
            # keyed-row sweep's pattern).
            name="wf_join_rederive",
            call=wf_join_rederive_call,
            warn_event="sweep-wf-join-rederive-failed",
            warn_kind="sweep_wf_join_rederive_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_join_rederive_tick"),
        ),
        _SweepSpec(
            # wf_terminal_hook_settle — the run-level terminal hook's isolated
            # backstop, deliberately its own short arm: settlement is bounded
            # row work and must not ride the re-derive arm's fire transaction.
            # It sits between the re-derive (whose maintenance leg
            # terminalizes drained roots eagerly) and the drain that delivers
            # what it wrote, so a run settled here materializes its hook in the
            # same tick. A drain: every batch commits, so a backlog deeper than
            # one batch resumes from the next tick.
            name="wf_terminal_hook_settle",
            call=wf_terminal_hook_settle_call,
            warn_event="sweep-wf-terminal-hook-settle-failed",
            warn_kind="sweep_wf_terminal_hook_settle_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_terminal_hook_settle_tick"),
        ),
        _SweepSpec(
            name="wf_outbox_drain",
            call=wf_outbox_drain_call,
            warn_event="sweep-wf-outbox-drain-failed",
            warn_kind="sweep_wf_outbox_drain_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_outbox_drain_tick"),
        ),
        _SweepSpec(
            # wf_signal_sweep — the held rows' timer: the expiry
            # arm (the only live timer on a held row; the DB-clock
            # comparison).
            name="wf_signal_sweep",
            call=wf_signal_sweep_call,
            warn_event="sweep-wf-signal-sweep-failed",
            warn_kind="sweep_wf_signal_sweep_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=False,
            dbg_tick=_dbg_tick("wf_signal_sweep_tick"),
        ),
        _SweepSpec(
            # wf_child_join_wake — the child-join wake: the child
            # flow's terminal is the join hold's resolver; a lost resume
            # is the hold-stamp reconcile arm's belt.
            name="wf_child_join_wake",
            call=wf_child_join_wake_call,
            warn_event="sweep-wf-child-join-wake-failed",
            warn_kind="sweep_wf_child_join_wake_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_child_join_wake_tick"),
        ),
        _SweepSpec(
            # wf_hold_stamp_reconcile — the hold-stamp reconcile (the
            # SIGKILL wedge's repair): the hold's state decides — still 'held' →
            # the held representation stands; delivered/abandoned/
            # cancelled/absent → the stamp cleared + the row re-claims.
            # Bounded drain: the fleet's dispatch fence never claims
            # a stamped row, so this arm is a dead stamp's only repair; the
            # predicate self-consumes (a cleared row loses the stamp; a live
            # hold never takes a batch slot), so the drain stops on the
            # first empty pass.
            name="wf_hold_stamp_reconcile",
            call=wf_hold_stamp_reconcile_call,
            warn_event="sweep-wf-hold-stamp-reconcile-failed",
            warn_kind="sweep_wf_hold_stamp_reconcile_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_hold_stamp_reconcile_tick"),
        ),
        _SweepSpec(
            # Pending-intent selection: one indexed 100-flow read using the
            # persistent rotation cursor, then each selected flow's bounded
            # drain transaction. Heals NOTIFY loss and queue overflow; an
            # empty index costs one short read.
            name="wf_emit_intent_drain",
            call=wf_emit_intent_drain_call,
            warn_event="sweep-wf-emit-intent-drain-failed",
            warn_kind="sweep_wf_emit_intent_drain_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            drain=False,
            dbg_tick=_dbg_tick("wf_emit_intent_drain_tick"),
        ),
        _SweepSpec(
            # Bounded exact-marker sweep: visits only the
            # jobs_wf_emit_park_idx partial index and creates any missing
            # drain intent for a marked bounded flow.
            name="wf_emit_marker_sweep",
            call=wf_emit_marker_sweep_call,
            warn_event="sweep-wf-emit-marker-sweep-failed",
            warn_kind="sweep_wf_emit_marker_sweep_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            drain=False,
            dbg_tick=_dbg_tick("wf_emit_marker_sweep_tick"),
        ),
        _SweepSpec(
            # wf_outbox_retention — the delivered outbox's TTL: delivered rows are narration; past the period
            # they delete (one bounded batch per pass, undelivered rows
            # never). The period gate is the settings-level disable
            # sentinel: timedelta(0) disables the arm — a brand-new
            # deletion loop's safe misconfiguration is off (the
            # event-retention sweep's polarity).
            name="wf_outbox_retention",
            call=wf_outbox_retention_call,
            warn_event="sweep-wf-outbox-retention-failed",
            warn_kind="sweep_wf_outbox_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_outbox_retention_period",
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_outbox_retention_tick"),
        ),
        _SweepSpec(
            # wf_loop_budget — the loop's walls: the budget wall +
            # the iteration-cap wall, one arm, `AND NOT budget_paused`
            # (the held-loop inertness — the budget is not consumed while
            # a hold waits); the exhaustion is the named state and the flow
            # terminalizes in the same tx (stranded-flow). not a drain:
            # the exhaustion is idempotent (a terminal loop row updates
            # nothing), a second pass returns zero.
            name="wf_loop_budget",
            call=wf_loop_budget_call,
            warn_event="sweep-wf-loop-budget-failed",
            warn_kind="sweep_wf_loop_budget_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedColumnError,),
            drain=False,
            dbg_tick=_dbg_tick("wf_loop_budget_tick"),
        ),
        _SweepSpec(
            # one full-table-scoped pass per tick, deliberately not a
            # drain: the reap's UPDATE is statement-bounded by the
            # phantom population itself (every reaped row leaves the
            # predicate), so a second pass returns zero and a drain loop
            # would only re-run the empty statement.
            name="wf_phantom_reap",
            call=wf_phantom_reap_call,
            warn_event="sweep-wf-phantom-reap-failed",
            warn_kind="sweep_wf_phantom_reap_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_phantom_reap_tick"),
        ),
        _SweepSpec(
            # wf_cancelled_claims — the operator's cancelled claims' crash
            # recovery: a held node whose cancel request outlived the grace
            # ladder settles through the engine's own operator-cancel
            # terminal (the generic reclaim excludes workflow nodes from its
            # cancel leg). A drain: a backlog deeper than one batch drains
            # over passes, every settled row leaving the predicate.
            name="wf_cancelled_claims",
            call=wf_cancelled_claims_call,
            warn_event="sweep-wf-cancelled-claims-failed",
            warn_kind="sweep_wf_cancelled_claims_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_cancelled_claims_tick"),
        ),
        _SweepSpec(
            # wf_run_reservation_reclaim — run-scoped strict exclusion's third
            # leak-defense layer: a run that died holding its run_reservations
            # seats must not deny its bucket forever. The predicate requires the
            # owning root to be terminal or absent AND the cooperative-cancel
            # barrier to be clear, so a running graph's seat is never taken. A
            # drain: a backlog deeper than one batch keeps draining inside the
            # tick, every reclaimed seat leaving the predicate. No pre-migration
            # tolerance is owed — reservation_slots has existed since the first
            # schema round.
            name="wf_run_reservation_reclaim",
            call=wf_run_reservation_reclaim_call,
            warn_event="sweep-wf-run-reservation-reclaim-failed",
            warn_kind="sweep_wf_run_reservation_reclaim_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            drain=True,
            dbg_tick=_dbg_tick("wf_run_reservation_reclaim_tick"),
        ),
        _SweepSpec(
            # wf_nodeless_root_reap — the orphan root's belt (the
            # create-seam's second fence): a nodeless flow root (pending
            # or running, past the grace — the create's atomicity makes
            # it unrepresentable on the shipped path; the belt reaps any
            # future statement-order regression's debris) reaped 'failed'
            # loudly. not a drain either: every reaped root leaves the
            # predicate; the batch bound is the debris population's own
            # cap.
            name="wf_nodeless_root_reap",
            call=wf_nodeless_root_reap_call,
            warn_event="sweep-wf-nodeless-root-reap-failed",
            warn_kind="sweep_wf_nodeless_root_reap_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_nodeless_root_reap_tick"),
        ),
        _SweepSpec(
            # wf_progress_ring_prune — the stream ring's backstop:
            # leaked rings trimmed back to the bound, rank-based per
            # node. A drain: a leak deeper than one pass's owner batch
            # drains over passes (the PoC's 801-row leak pruned in one,
            # but the arm never assumes it).
            name="wf_progress_ring_prune",
            call=wf_progress_ring_prune_call,
            warn_event="sweep-wf-progress-ring-prune-failed",
            warn_kind="sweep_wf_progress_ring_prune_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            drain=True,
            dbg_tick=_dbg_tick("wf_progress_ring_prune_tick"),
        ),
        _SweepSpec(
            # wf_step_cache_retention — the cross-run step cache's
            # expiry arm: the in-DB TTL's corpses deleted — the
            # lookup's freshness leg already refuses them (a miss; the
            # body re-runs and the store's CAS re-fills), this arm
            # deletes the dead weight. not a drain (the retention
            # family's one-batch-per-pass discipline). The period gate
            # is the zero-means-off sentinel, and the setting is this arm's
            # CADENCE (how often the prune runs), not a row-age window — the
            # runner's elapsed-time gate honors it (`cadence_gated`).
            name="wf_step_cache_retention",
            call=wf_step_cache_retention_call,
            warn_event="sweep-wf-step-cache-retention-failed",
            warn_kind="sweep_wf_step_cache_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_step_cache_sweep_period",
            cadence_gated=True,
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_step_cache_retention_tick"),
        ),
        _SweepSpec(
            # wf_edge_retention — the edge ledger's flow-history arm: the
            # five flow-history tables (wf_edge,
            # wf_step_ledger, wf_join_fire, wf_signals, wf_node_progress)
            # grew monotone-forever — no retention arm, no FK for the job
            # prune to cascade. the two-pass law: the flows-side
            # pass selects the terminal-aged roots first (a tiny
            # jobs-side set) and deletes each selected flow's rows via
            # the flow_id indexes — O(terminal flows + batch), never the
            # full-table walk; the rootless leg (the pointee absent or
            # not a flow root) rides the batch-bounded walk on the
            # coarser cadence _WF_ROOTLESS_PASS_EVERY gives. not a drain
            # (the retention family's one-batch-per-pass discipline).
            # The period gate is the zero-means-off sentinel, and all
            # five default off — they prune the flow history, not
            # derived data (the operator opts in; the upgrade deletes
            # nothing by surprise).
            name="wf_edge_retention",
            call=wf_edge_retention_call,
            warn_event="sweep-wf-edge-retention-failed",
            warn_kind="sweep_wf_edge_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_edge_retention_period",
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_edge_retention_tick"),
        ),
        _SweepSpec(
            # wf_join_fire_retention — the fire ledger's flow-history
            # arm (the exactly-once ledger is dead weight on a terminal
            # flow). Same family discipline as wf_edge_retention's.
            name="wf_join_fire_retention",
            call=wf_join_fire_retention_call,
            warn_event="sweep-wf-join-fire-retention-failed",
            warn_kind="sweep_wf_join_fire_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_join_fire_retention_period",
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_join_fire_retention_tick"),
        ),
        _SweepSpec(
            # wf_step_ledger_retention — the step ledger's flow-history
            # arm (one row per attempt, the hot table's fastest
            # grower). Same family discipline as wf_edge_retention's.
            name="wf_step_ledger_retention",
            call=wf_step_ledger_retention_call,
            warn_event="sweep-wf-step-ledger-retention-failed",
            warn_kind="sweep_wf_step_ledger_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_step_ledger_retention_period",
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_step_ledger_retention_tick"),
        ),
        _SweepSpec(
            # wf_signals_retention — the signal ledger's flow-history
            # arm (a terminal flow's held signals are exactly the
            # abandoned-hold class; a live flow's holds are never
            # touched). Same family discipline as wf_edge_retention's.
            name="wf_signals_retention",
            call=wf_signals_retention_call,
            warn_event="sweep-wf-signals-retention-failed",
            warn_kind="sweep_wf_signals_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_signals_retention_period",
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_signals_retention_tick"),
        ),
        _SweepSpec(
            # wf_node_progress_retention — the progress state's
            # flow-history arm (the state channel outlives its flows;
            # the flow is reached through the node's jobs row). The
            # Stream rows fold in here: this arm's statement deletes the doomed
            # flows' wf_node_stream rows too, and its rootless pass runs
            # the stream's orphan walk off the stream's own cursor —
            # one pass, two batch-bounded deletes/walks (documented).
            # Same family discipline as wf_edge_retention's.
            name="wf_node_progress_retention",
            call=wf_node_progress_retention_call,
            warn_event="sweep-wf-node-progress-retention-failed",
            warn_kind="sweep_wf_node_progress_retention_failed",
            gated_on=("workflow_sweeps_capable",),
            requires_workflows=True,
            period_setting="workflow_node_progress_retention_period",
            extra_except=(asyncpg.exceptions.UndefinedTableError,),
            dbg_tick=_dbg_tick("wf_node_progress_retention_tick"),
        ),
    )

    async def run_sweep(spec: _SweepSpec, *, still_leading: Callable[[], bool]) -> bool:
        """One leader sweep's tick: call, tolerance, metrics, drain.

        Returns True when the iteration stayed clean; False marks it
        unclean so the backstop streak is not reset by a failing tick.
        Any error OUTSIDE the spec's tolerance set propagates — the
        loop's ``UnexpectedLoopErrorGuard`` is the backstop, exactly as
        the hand-unrolled blocks' uncaught arms were.
        """
        clean = True
        start = time.monotonic()
        # The arm's own repeat interval when its setting names a cadence (see
        # ``_SweepSpec.cadence_gated``): the health view's stall bound follows
        # it, so an hourly arm is not reported stalled between ordinary passes.
        cadence_s = (
            getattr(ctx.deps.settings, spec.period_setting).total_seconds()
            if spec.cadence_gated and spec.period_setting is not None
            else None
        )
        # Bound only by the awaited call; the deadline that aborts it also
        # aborts the binding, so the failure path records duration without
        # a row sample (a 0-row sample would be indistinguishable from a
        # healthy empty sweep).
        rows: int | None = None
        try:
            rows = await spec.call()
            if spec.on_rows is not None and rows:
                spec.on_rows(rows)
            # Every batch commits, so a stopped drain is a pause, not
            # a rollback (the stale-batches sweep drains within its
            # tolerated call, the pre-migration arm covering the drain
            # too).
            if (
                spec.drain
                and spec.drain_in_try
                and rows
                and not await _drain_bounded(
                    ctx,
                    shutdown,
                    sweep_name=spec.name,
                    call=spec.call,
                    warn_event=spec.warn_event,
                    warn_kind=spec.warn_kind,
                    still_leading=still_leading,
                )
            ):
                clean = False
        except NotImplementedError as exc:
            if spec.unimplemented is None:
                # A backend raising this outside the two warn-once sweeps
                # was never tolerated: re-raise into the guard.
                raise
            clean = False
            if spec.name not in unimplemented_warned:
                unimplemented_warned.add(spec.name)
                _err(spec.unimplemented[0], spec.unimplemented[1], ctx.worker_id, exc)
        except (*TRANSIENT_PG_ERRORS, *spec.extra_except) as exc:
            # PG loss is transient here: tolerated per tick, marked unclean,
            # never a leader teardown.
            clean = False
            if _is_deadline_family(exc):
                record_sweep_timeout(spec.name)
            if spec.warn_without_worker_id:
                log.warning(spec.warn_event, kind=spec.warn_kind, error=repr(exc))
            else:
                log.warning(
                    spec.warn_event,
                    kind=spec.warn_kind,
                    worker_id=str(ctx.worker_id),
                    error=repr(exc),
                )
        finally:
            # The sample discipline: duration always; rows and the success
            # stamp only when the awaited call returned, so a timed-out
            # sweep records duration without a row sample, and
            # success-path-only instrumentation never hides a failure.
            _metric_duration(spec.name, start)
            if rows is not None:
                _metric_rows(spec.name, rows)
                if still_leading():
                    record_sweep_success(spec.name, cadence_s=cadence_s)
                if spec.dbg_tick is not None:
                    spec.dbg_tick(rows, start)
        if (
            spec.drain
            and not spec.drain_in_try
            and rows
            and not await _drain_bounded(
                ctx,
                shutdown,
                sweep_name=spec.name,
                call=spec.call,
                warn_event=spec.warn_event,
                warn_kind=spec.warn_kind,
                still_leading=still_leading,
            )
        ):
            clean = False
        return clean

    while not shutdown.is_set():
        ctx.deps.liveness.tick("leader.sweep", period=ctx.deps.settings.sweep_interval)
        tick_token = _leadership_token(ctx.deps)
        tick_budget = ctx.deps.settings.leader_sweep_tick_timeout()
        # The outer scope bounds the cancellation unwind asyncio.timeout
        # performs once the tick deadline expires (asyncpg's awaited pool
        # release): without it a small-floor config's cleanup alone can
        # outlive the staleness budget. The liveness refresh before the
        # trailing sleep below then starts the sleep at age zero, so the
        # stamp-to-stamp gap stays inside the
        # deadline + unwind + period arithmetic the settings reserve.
        unwind_bound = ctx.deps.settings.cancellation_unwind_bound(
            deadline=tick_budget, period=ctx.deps.settings.sweep_interval
        )
        current_spec: str | None = None
        iteration_clean = True
        leader_tick_completed = False
        try:
            async with asyncio.timeout(tick_budget + unwind_bound):
                async with asyncio.timeout(tick_budget):
                    if ctx.deps.leading() and not _retention_stopping(ctx, shutdown):
                        if tick_token != cadence_leader_token:
                            cadence_last_run.clear()
                        cadence_leader_token = tick_token
                        iteration_clean = True
                        leader_tick_completed = True
                        still_leading = partial(_leader_tick_active, ctx, shutdown, tick_token)
                        try:
                            for spec in specs:
                                if not still_leading():
                                    leader_tick_completed = False
                                    break
                                # Refresh the in-flight iteration's liveness at
                                # every spec boundary, so a healthy multi-spec tick
                                # never ages out between the top tick and the trailing
                                # sleep while iteration accounting stays one tick per
                                # loop iteration.
                                ctx.deps.liveness.refresh(
                                    "leader.sweep", period=ctx.deps.settings.sweep_interval
                                )
                                if (
                                    spec.requires_workflows
                                    and not ctx.deps.settings.workflows_enabled
                                ):
                                    continue
                                # The hasattr gates keep the maintenance sweeps off the
                                # backends that do not implement them (InMemoryBackend):
                                # a pure attribute probe, the same check per spec the
                                # hand-unrolled nesting applied per block.
                                if any(not hasattr(ctx.backend, attr) for attr in spec.gated_on):
                                    continue
                                # The period gates: the settings-level disable sentinel
                                # timedelta(0) disables the sweep, and a disabled sweep
                                # acquires no connection and logs nothing. A
                                # cadence-gated arm additionally skips until its period
                                # has elapsed since the previous run.
                                if spec.period_setting is not None:
                                    period = getattr(ctx.deps.settings, spec.period_setting)
                                    if period <= timedelta(0):
                                        continue
                                    if spec.cadence_gated:
                                        last_run = cadence_last_run.get(spec.name)
                                        if last_run is not None and (
                                            time.monotonic() - last_run < period.total_seconds()
                                        ):
                                            continue
                                current_spec = spec.name
                                spec_clean = await run_sweep(spec, still_leading=still_leading)
                                current_spec = None
                                if spec_clean:
                                    if spec.cadence_gated:
                                        cadence_last_run[spec.name] = time.monotonic()
                                else:
                                    iteration_clean = False
                        except Exception as exc:
                            # Backstop (see _transient.py): a non-transient error here is
                            # a bug, not a PG moment, loud, counted, tolerated briefly,
                            # then deliberately fatal. An unguarded escape goes straight into
                            # MaintenanceLeader.run's TaskGroup and tears down the whole
                            # worker on the first hit.
                            leader_tick_completed = False
                            guard.unexpected(exc)
                    else:
                        # The loop task survives demotion; a later election is a fresh
                        # leadership term and owes the cadence-gated arm's first pass.
                        cadence_last_run.clear()
                        cadence_leader_token = None
                    # The process-local tail is its own named phase, not the
                    # finished spec's name: a timeout during it attributes
                    # process_local_cleanup on a leader or a follower alike,
                    # never a follower's timeout dressed as leader.sweep. The
                    # reset keeps the loop-wide fallback for a timeout that
                    # lands between named specs or on a future loop-level
                    # await.
                    current_spec = "process_local_cleanup"
                    await _evict_and_drain_process_local_state(ctx)
                    current_spec = None
        except TimeoutError:
            # The tick deadline is a bounded, expected degradation: the next
            # tick retries, and an unclean iteration must not reset the
            # unexpected-error backstop's streak.
            iteration_clean = False
            leader_tick_completed = False
            record_sweep_timeout(current_spec or "leader.sweep")
            log.warning(
                "leader-sweep-tick-timeout",
                kind="leader_sweep_tick_timeout",
                worker_id=str(ctx.worker_id),
                sweep_name=current_spec,
                tick_budget=tick_budget,
                error="the leader sweep tick exceeded its deadline",
            )
        else:
            # A fully successful work iteration resets the streak; any
            # tolerated failure, stop cut, or deadline leaves it unclean.
            # Re-check after the process-local tail too: the last spec has no
            # later spec boundary to notice a leadership cut, and the tail awaits.
            if (
                leader_tick_completed
                and iteration_clean
                and _leader_tick_active(ctx, shutdown, tick_token)
            ):
                guard.ok()
        # Start the trailing sleep at liveness age zero: the detector's
        # stamp-to-stamp gap is then bounded by the work phase alone
        # (deadline + unwind), never work stacked onto the sleep. This is a
        # refresh of the in-flight iteration, not a new tick, so the next
        # top-of-iteration tick still counts one iteration per loop cycle.
        ctx.deps.liveness.refresh("leader.sweep", period=ctx.deps.settings.sweep_interval)
        await _sleep_interruptible(shutdown, ctx.deps.settings.sweep_interval)


async def _release_session_lock(conn: ConnLike, lock_name: str, *, kind: str) -> None:
    """Release a session-level advisory lock on *conn*, loudly, to zero.

    Delegates the verdict-reading bounded drain to
    :func:`taskq._advisory.release_session_advisory_lock_bounded` and emits
    the sweep loops' structured recovery/strand diagnostics. Non-transient
    errors propagate unchanged.
    """
    result = await release_session_advisory_lock_bounded(
        conn,
        lock_name,
        max_drain_rounds=DEFAULT_ADVISORY_UNLOCK_DRAIN_ROUNDS,
        use_initial_execute=True,
        transient_errors=TRANSIENT_PG_ERRORS,
    )
    if result.initial_attempt_error is not None:
        log.warning(
            "advisory-unlock-attempt-failed",
            kind=kind,
            lock=lock_name,
            error=repr(result.initial_attempt_error),
        )
    for _ in range(result.released_count):
        log.info(
            "advisory-unlock-recovered",
            kind=kind,
            lock=lock_name,
            released_by_retry=True,
        )
    if result.outcome in ("released", "not_held"):
        return
    if result.outcome == "session_closed":
        log.warning(
            "advisory-unlock-session-gone",
            kind=kind,
            lock=lock_name,
        )
        return
    if result.outcome == "unconfirmed" and result.drain_exhausted:
        log.error(
            "advisory-unlock-drain-exhausted",
            kind=kind,
            lock=lock_name,
            rounds=DEFAULT_ADVISORY_UNLOCK_DRAIN_ROUNDS,
            error="the session still holds the lock after the release drain",
        )
        return
    if result.outcome == "unconfirmed":
        log.error(
            "advisory-unlock-unconfirmed",
            kind=kind,
            lock=lock_name,
            error="pg_advisory_unlock returned no verdict",
        )
        return
    log.error(
        "advisory-unlock-unconfirmed",
        kind=kind,
        lock=lock_name,
        error=repr(result.error),
    )


async def _prune_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Retention prune: TWO lanes, one policy scaffold.

    RETENTION-CHECK LANE (sub-daily schedules): a ``prune_cron_expr``
    that fires more than once per UTC day is a RETENTION POLICY, not a
    daily appointment — the arm wakes every leader tick
    (``sweep_interval``) with its own interval/threshold pair (the tick is
    the interval, the per-status retention fields are the threshold) and
    checks, so a 180 s retention is honored on a 180 s horizon, never
    converted to at-most-daily by the day-latch (measured: a
    ``*/5`` cron + 180 s retention + 88k eligible rows pruned NOTHING for
    80+ minutes, silently — the hot table grew unbounded under a
    live-looking policy; the direct call purged 89,383 rows in seconds,
    so the defect was the ARM). The day-latch does not gate this lane,
    and the check is cheap when idle: the candidate statement returns
    nothing, no batch runs.

    DAILY LANE (daily-or-slower schedules): the once-per-SUCCESSFUL-
    prune-per-day guard (``state.last_completed_date``) is deliberate
    policy: a day that pruned is done, and the latch's truth is SURFACED (the
    ``prune-skipped-day-latch`` event names every deferral; silence read
    as "nothing to prune" is the misleading operator signal).

    The failure half of both lanes retries with backoff (60 s doubling,
    capped) until success or the next scheduled fire, so a prune that
    keeps failing under load does not wait for tomorrow, see
    ``_PRUNE_RETRY_BACKOFF_INITIAL_SECS``.
    Every batch is a committed, server-side-bounded statement
    (:func:`~taskq.worker._leader_shared.prune_terminal_jobs`), and the
    drain stops between batches once shutdown has begun on either stop
    signal (worker-wide ``shutdown`` or ``deps.shutdown_start_event``,
    see ``_retention_stopping``) or once ``leading()`` is false (the
    demotion clause, see ``_batch_drain_gate``).

    The demotion clause makes a demotion-cut drain an UNFINISHED day,
    not a done one: the gate stopped the drain between batches with
    prunable rows left, so the date latch stays unstamped and the retry
    ladder arms. A stop on either signal cuts the drain the same way but
    arms no retry: shutdown is routine (every rolling deploy, every
    self-isolation), so its cut is recorded at INFO instead. The ladder's
    wake (bounded by the doubling cap, never a
    hot loop) lands the remainder within the day: the successor pod's
    own cron fire prunes sooner, and if THIS pod regains leadership its
    next ladder wake resumes the remainder at the (possibly latched)
    reduced tier - instead of the cut silently deferring it to the next
    scheduled fire, up to 24h away. The attempt snapshots
    ``LeaderFlag.demotion_count``: a demote-then-reelect gap remains a
    cut even when the final ``leading()`` read is true. A fully-drained
    attempt that demotes right after the last batch arms the ladder once,
    and the retry finds nothing left and stamps the day.

    The batch cleanup that follows the terminal prune obeys the same
    once-a-day ordering: it receives the drain gate and the derived
    statement bound, and only a finished attempt stamps the day. A
    shutdown or demotion cut leaves the day unstamped and starts no
    further cleanup; a deadline or transient PG abort leaves it
    unstamped, counts the abort once on the sweep-timeout metric, and
    arms the ladder; a permanent optional-capability gap (no batch lane,
    no batch tables yet) is warned and still lets the terminal prune's
    day complete; anything else re-raises into the loop's backstop, so a
    real defect hits the guard's fatal cap instead of retrying forever.

    Non-leading workers park the loop with no timer, no database checkout,
    no new retry debt, and no missed-fire warning, and the leader sleep wakes on
    demotion. A daily fire missed within the derived leader failover window
    is caught up on promotion and recorded as ``prune-fire-catchup``; the
    originating scheduled fire's UTC date carries through day-latch checks
    and stamps.
    """
    loop_name = "leader.prune"
    guard = UnexpectedLoopErrorGuard(loop_name)
    state = _ScheduledSweepState()
    lock_name = schema_lock_name("prune", ctx.deps.settings.schema_name)
    # Loop-invariant policy, built once for the process lifetime: the
    # breaker's latch state must outlive any single attempt (a database
    # that needed smaller bites yesterday needs them today, the one-way
    # latch is the point), and the batch bound derives from the pool the
    # batches run on (see _PRUNE_TIMEOUT_FRACTION).
    prune_sizer = SweepBatchSizer(
        default_size=ctx.deps.settings.prune_batch_size,
        divisor=ctx.deps.settings.event_writer_reduced_batch_divisor,
        failure_threshold=ctx.deps.settings.sweep_breaker_failure_threshold,
        window_secs=ctx.deps.settings.sweep_breaker_window_secs,
    )
    statement_timeout_ms = _prune_statement_timeout_ms(ctx.deps.settings.dispatcher_command_timeout)
    # The worst-case stamp-to-stamp work between two drain-gate ticks: one
    # archive-compatibility run_batch iteration can pair a catalog selection,
    # a compatibility re-probe, and transaction start (all outside the bounded
    # transaction's armed GUCs, each bounded by the dispatcher pool's applied
    # per-query command_timeout) with the statement-count-derived bounded
    # transaction. The drain gate runs between those retry batches too.
    # The applied pool bound re-derives upward from widened admission lock
    # budgets or a raised event-writer statement budget, hence
    # dispatcher_command_timeout_secs and not the configured value. The
    # period and the SQL transaction_timeout derive from one source of truth,
    # so a legal multi-statement batch can never age the loop past its
    # detector-2 staleness budget.
    dispatcher_query_bound = dispatcher_command_timeout_secs(ctx.deps.settings)
    prune_drain_period_secs = _retention_drain_period_secs(
        ctx,
        3.0 * dispatcher_query_bound
        + _derive_transaction_timeout_ms(statement_timeout_ms, _PRUNE_DRAIN_MAX_STATEMENTS)
        / 1000.0,
    )
    drain_gate = _batch_drain_gate(
        ctx,
        shutdown,
        loop_name=loop_name,
        period_secs=prune_drain_period_secs,
    )

    while not shutdown.is_set():
        turn = await _await_scheduled_leader_turn(
            ctx,
            shutdown,
            state,
            resolve_cron_expr=lambda: (
                ctx.deps.settings.prune_cron_expr
                or _schedule_utc_to_cron(ctx.deps.settings.prune_schedule_utc)
            ),
            liveness_name=loop_name,
        )
        if turn is None:
            break
        if turn.catchup_fire is not None:
            log.info(
                "prune-fire-catchup",
                kind="prune",
                worker_id=str(ctx.worker_id),
                scheduled_fire=turn.catchup_fire.isoformat(),
                delay_secs=round(max(0.0, (_utc_now() - turn.catchup_fire).total_seconds()), 3),
            )
        if not turn.check_lane and state.last_completed_date == turn.fire_date:
            # the deferral is a named event, never silence (the soak's
            # observation — the latch deferred every sub-daily fire for 80+
            # minutes with zero log lines, so silence read as "nothing to
            # prune"). The record states when the latch defers and what it
            # defers to.
            log.info(
                "prune-skipped-day-latch",
                kind="prune",
                worker_id=str(ctx.worker_id),
                pruned_date=turn.fire_date.isoformat(),
                next_fire=turn.next_fire.isoformat(),
            )
            # The day's prune is done, so a ladder armed by an earlier
            # miss or failure has nothing left to retry; clearing it
            # keeps the loop from waking at the rung cadence until the
            # next fire.
            state.clear_retry()
            continue

        try:
            async with ctx.deps.dispatcher_pool.acquire(
                timeout=ctx.deps.settings.dispatcher_command_timeout
            ) as conn:
                lock_acquired: bool = await conn.fetchval(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", lock_name
                )
                if not lock_acquired:
                    # The losing side is the detector: a sustained contention
                    # rate equal to the attempt rate means this worker never
                    # prunes at all.
                    record_lock_contention(lock_name)
                    if turn.catchup_fire is not None:
                        retry_in_secs = state.arm_retry(turn.fire_date)
                        log.warning(
                            "prune-skipped-advisory-lock-held",
                            kind="prune",
                            worker_id=str(ctx.worker_id),
                            lock=lock_name,
                            retry_in_secs=retry_in_secs,
                        )
                    else:
                        log.warning(
                            "prune-skipped-advisory-lock-held",
                            kind="prune",
                            worker_id=str(ctx.worker_id),
                            lock=lock_name,
                        )
                    continue

                attempt_start = time.monotonic()
                demotion_count = ctx.deps.is_leader.demotion_count

                def attempt_drain_gate(demotion_count: int = demotion_count) -> bool:
                    # A demote/re-elect gap cuts this attempt even when the
                    # replacement term already has leading() true again.
                    return ctx.deps.is_leader.demotion_count == demotion_count and drain_gate()

                batch_count: int | None = None
                try:
                    try:
                        retention_per_status = _build_retention_per_status(ctx.deps.settings)
                        actor_overrides = await _load_actor_retention_overrides(
                            conn, schema=ctx.deps.settings.schema_name
                        )
                        result = await prune_terminal_jobs(
                            conn,
                            retention_per_status=retention_per_status,
                            archive_retention=ctx.deps.settings.archive_retention_period,
                            schema=ctx.deps.settings.schema_name,
                            actor_overrides=actor_overrides if actor_overrides else None,
                            drain_gate=attempt_drain_gate,
                            statement_timeout_ms=statement_timeout_ms,
                            sizer=prune_sizer,
                            workflows_enabled=ctx.deps.settings.workflows_enabled,
                        )
                    except Exception as exc:
                        # The failure half of the once-a-day policy: this
                        # attempt did not prune, so the day is not marked and
                        # the loop retries on the backoff ladder instead of
                        # sleeping to tomorrow's fire. Partially-drained
                        # batches are already committed; the retry resumes the
                        # remainder at the (possibly latched) reduced tier.
                        retry_in_secs = state.arm_retry(turn.fire_date)
                        if _is_deadline_family(exc):
                            record_sweep_timeout("prune")
                        log.error(
                            "prune-failed",
                            kind="prune",
                            error=repr(exc),
                            duration_ms=int((time.monotonic() - attempt_start) * 1000),
                            retry_in_secs=retry_in_secs,
                        )
                        continue

                    # `cutoffs` carries one entry per terminal status, each
                    # anchored to the database clock inside
                    # prune_terminal_jobs, so the widest (most recent) of
                    # them is the batch cutoff: a batch is prunable once no
                    # status could still be holding a job for it.
                    max_cutoff = max(result.cutoffs.values())
                    # Batch cleanup is part of the same finished attempt: a
                    # capped drain still has terminal rows to archive, and a
                    # demote/re-elect gap cuts this attempt even when leading()
                    # reads true again. Neither may start the follow-up write.
                    if (
                        result.exhausted
                        and not _retention_stopping(ctx, shutdown)
                        and ctx.deps.leading()
                        and ctx.deps.is_leader.demotion_count == demotion_count
                    ):
                        # The batch lane opens its own worker-pool checkout
                        # before its first gate tick; refresh so the
                        # checkout starts from liveness age zero instead of
                        # stacking onto the final terminal-prune batch.
                        ctx.deps.liveness.tick(loop_name, period=prune_drain_period_secs)
                        try:
                            batch_count = await ctx.backend.prune_old_batches(
                                max_cutoff,
                                drain_gate=attempt_drain_gate,
                                acquire_timeout=ctx.deps.settings.dispatcher_command_timeout,
                                statement_timeout_ms=statement_timeout_ms,
                            )
                        except (NotImplementedError, asyncpg.exceptions.UndefinedTableError) as exc:
                            # A capability this deployment does not carry (a
                            # backend without the batch lane, a schema the
                            # batch migration has not reached). Permanent, so a
                            # transient ladder would re-fail identically: keep
                            # the completed terminal prune's day and name the
                            # gap loudly instead of spinning.
                            log.warning(
                                "batch-prune-unavailable",
                                kind="batch",
                                worker_id=str(ctx.worker_id),
                                error=repr(exc),
                            )
                        except Exception as exc:
                            if _is_deadline_family(exc):
                                record_sweep_timeout("batch_prune")
                            else:
                                record_sweep_unexpected_error("batch_prune")
                            if not isinstance(exc, TRANSIENT_PG_ERRORS) and not _is_deadline_family(
                                exc
                            ):
                                # Outside the recognised PG and deadline sets:
                                # the outer backstop owns the retry rung and the
                                # consecutive-unexpected-failure budget.
                                raise
                            # A PG moment or a deadline abort: the day is not
                            # done. The committed batches stay committed and the
                            # retry resumes the remainder; deadline aborts land
                            # on sweep_timeouts and non-deadline errors land on
                            # sweep_unexpected_errors under batch_prune, once
                            # per attempt. The predicate also covers a raw
                            # transaction_timeout, which is not a member of
                            # TRANSIENT_PG_ERRORS.
                            retry_in_secs = state.arm_retry(turn.fire_date)
                            log.warning(
                                "batch-prune-failed",
                                kind="batch",
                                worker_id=str(ctx.worker_id),
                                error=repr(exc),
                                retry_in_secs=retry_in_secs,
                            )
                            continue

                    if (
                        ctx.deps.is_leader.demotion_count != demotion_count
                        or _retention_stopping(ctx, shutdown)
                        or not ctx.deps.leading()
                    ):
                        # The drain was cut, not exhausted: the gate returned
                        # False on the stop or demotion boundary (see
                        # _batch_drain_gate) with prunable rows left. Not a
                        # done day: the latch stays unstamped, so a day that
                        # stopped short is never recorded as complete. A
                        # demotion also arms the ladder, so the remainder is
                        # not deferred to the next cron fire (up to 24h) if
                        # this pod regains leadership. The demotion-count
                        # fence keeps a demote-then-reelect gap visible after
                        # the backend's awaited pool release; a fully-drained
                        # attempt that demotes right after arms the ladder
                        # once, and the retry finds nothing left and stamps
                        # the day. The committed batches stay committed, and
                        # no further leader-only work runs past the boundary.
                        cut_fields: dict[str, object] = {
                            "kind": "prune",
                            "worker_id": str(ctx.worker_id),
                            "deleted_so_far": result.total_deleted,
                        }
                        if batch_count is not None:
                            cut_fields["batches_pruned"] = batch_count
                        if _retention_stopping(ctx, shutdown):
                            log.info("prune-drain-cut-shutdown", **cut_fields)
                        else:
                            retry_in_secs = state.arm_retry(turn.fire_date)
                            log.warning(
                                "prune-drain-cut-demotion",
                                **cut_fields,
                                retry_in_secs=retry_in_secs,
                            )
                        continue

                    if not result.exhausted:
                        # The drain stopped at its bounded attempt cap (or its
                        # gate) with eligible rows remaining. Like a cut, the
                        # day is not done: leave the latch unstamped and let
                        # the retry ladder land the remainder.
                        retry_in_secs = state.arm_retry(turn.fire_date)
                        log.warning(
                            "prune-drain-capped",
                            kind="prune",
                            worker_id=str(ctx.worker_id),
                            deleted_so_far=result.total_deleted,
                            retry_in_secs=retry_in_secs,
                        )
                        continue

                    # Only a finished attempt stamps the day: every cut and
                    # every failure above left the latch unstamped, so the
                    # retry ladder (never tomorrow's cron fire) lands the
                    # remainder.
                    state.last_completed_date = turn.fire_date
                    state.clear_retry()
                    # A fully successful attempt is what resets the backstop's
                    # streak (the reset-on-success contract,
                    # worker/_transient.py): a skipped or failed day, even a
                    # tolerated unexpected one, must not buy the fault more
                    # time. A cut day above is such a not-done day: the streak
                    # is left standing there.
                    guard.ok()
                    for status, count in result.by_status.items():
                        log.info(
                            "prune-completed",
                            kind="prune",
                            status=status,
                            count=count,
                            cutoff=result.cutoffs[status].isoformat(),
                            duration_ms=result.duration_ms,
                        )
                finally:
                    # The drain's detector-2 registration is attempt-scoped
                    # (the gated-loop pattern, see _batch_drain_gate):
                    # forget it whether the attempt succeeded, failed, or
                    # stopped on shutdown, so the once-a-day loop cannot
                    # read as a stale sibling between attempts.
                    ctx.deps.liveness.forget(loop_name)
                    # A session-scoped lock outlives this attempt's
                    # transactions and dies only with its session, so the
                    # release is loud and self-recovering (see
                    # _release_session_lock): a suppressed failure here
                    # would strand the fleet's prune lock on the pooled
                    # session until pool recycle.
                    await _release_session_lock(conn, lock_name, kind="prune")
        except TRANSIENT_PG_ERRORS as exc:
            # The lock attempt itself failed, same failure half, same
            # ladder (a PG blip at 03:00 must not defer the prune to
            # tomorrow).
            retry_in_secs = state.arm_retry(turn.fire_date)
            log.warning(
                "prune-lock-attempt-failed",
                kind="prune_lock_failed",
                worker_id=str(ctx.worker_id),
                error=repr(exc),
                retry_in_secs=retry_in_secs,
            )
        except Exception as exc:
            # Backstop (see _transient.py): the acquire and the lock probe
            # above sit outside the attempt body's broad failure half, so
            # before this arm a non-transient shape there (a revoked grant
            # on pg_try_advisory_lock, a partial-migration AttributeError)
            # escaped into the leader TaskGroup and tore down the whole
            # worker for a once-a-day sweep's blip. Tolerate it loudly a
            # few times, arm the retry ladder so the attempt re-runs on
            # the backoff cadence rather than tomorrow's fire, and go
            # deliberately fatal at the cap.
            state.arm_retry(turn.fire_date)
            guard.unexpected(exc)


async def _archive_expiry_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Daily archive expiry with intra-day retry on failure, the same
    policy shape as :func:`_prune_loop` (once per successful attempt per
    day; failures retry on the shared backoff ladder; a drain cut by a
    stop on either signal or by demotion is an unfinished day, with the
    ladder armed only for a demotion, see ``_prune_loop``). The attempt
    snapshots ``LeaderFlag.demotion_count`` so a demote-then-reelect gap
    remains a cut even when the final ``leading()`` read is true.

    Mirror-maintained on purpose: extracting the shared scaffold into one
    parameterized loop would risk reordering the demotion-cut latch and the
    ``leading()`` read whose no-await-between-them contract the demotion race
    tests pin, so the two loops stay line-aligned by review instead.

    Non-leading workers park the loop with no timer, no database checkout,
    no new retry debt, and no missed-fire warning, and the leader sleep wakes on
    demotion. A daily fire missed within the derived leader failover window
    is caught up on promotion and recorded as ``archive-expiry-fire-catchup``;
    the originating scheduled fire's UTC date carries through day-latch
    checks and stamps.

    The loop owns one in-process orphan scan cursor for its lifetime, so a
    capped automatic orphan pass resumes on the next run and advances across
    days without blocking the day latch. A new process or loop starts from the
    initial cursor (best-effort failover reset; durable state would need a
    migration).
    """
    loop_name = "leader.archive_expiry"
    guard = UnexpectedLoopErrorGuard(loop_name)
    state = _ScheduledSweepState()
    orphan_progress = _OrphanScanProgress()
    lock_name = schema_lock_name("archive_expiry", ctx.deps.settings.schema_name)
    # Same loop-invariant policy as _prune_loop: the latch outlives any
    # single attempt, and the batch bound derives from the dispatcher
    # pool's command timeout.
    expiry_sizer = SweepBatchSizer(
        default_size=ctx.deps.settings.prune_batch_size,
        divisor=ctx.deps.settings.event_writer_reduced_batch_divisor,
        failure_threshold=ctx.deps.settings.sweep_breaker_failure_threshold,
        window_secs=ctx.deps.settings.sweep_breaker_window_secs,
    )
    statement_timeout_ms = _prune_statement_timeout_ms(ctx.deps.settings.dispatcher_command_timeout)
    # The worst-case stamp-to-stamp work between two drain-gate ticks: every
    # batch or orphan slice runs inside one bounded transaction of at most
    # _ARCHIVE_EXPIRY_DRAIN_MAX_STATEMENTS statements, and its BEGIN first
    # waits up to the dispatcher pool's applied per-query bound before the
    # transaction's GUCs are armed. That pool bound can widen above the
    # configured dispatcher_command_timeout with the admission/event-writer
    # budgets, so include it alongside the derived transaction bound. The
    # period and SQL transaction_timeout derive from one source of truth, so
    # a legal transaction start plus bounded transaction cannot age the loop
    # past its detector-2 staleness budget.
    expiry_drain_period_secs = _retention_drain_period_secs(
        ctx,
        dispatcher_command_timeout_secs(ctx.deps.settings)
        + _derive_transaction_timeout_ms(statement_timeout_ms, _ARCHIVE_EXPIRY_DRAIN_MAX_STATEMENTS)
        / 1000.0,
    )
    drain_gate = _batch_drain_gate(
        ctx,
        shutdown,
        loop_name=loop_name,
        period_secs=expiry_drain_period_secs,
    )

    while not shutdown.is_set():
        turn = await _await_scheduled_leader_turn(
            ctx,
            shutdown,
            state,
            resolve_cron_expr=lambda: (
                ctx.deps.settings.archive_expiry_cron_expr
                or _schedule_utc_to_cron(ctx.deps.settings.archive_expiry_schedule_utc)
            ),
            liveness_name=loop_name,
        )
        if turn is None:
            break
        if turn.catchup_fire is not None:
            log.info(
                "archive-expiry-fire-catchup",
                kind="archive_expiry",
                worker_id=str(ctx.worker_id),
                scheduled_fire=turn.catchup_fire.isoformat(),
                delay_secs=round(max(0.0, (_utc_now() - turn.catchup_fire).total_seconds()), 3),
            )
        if not turn.check_lane and state.last_completed_date == turn.fire_date:
            # the record states when the latch defers and what it defers to —
            # never silence.
            log.info(
                "archive-expiry-skipped-day-latch",
                kind="archive_expiry",
                worker_id=str(ctx.worker_id),
                expired_date=turn.fire_date.isoformat(),
                next_fire=turn.next_fire.isoformat(),
            )
            # The day's expiry is done, same ladder-clearing rule as
            # _prune_loop's date gate.
            state.clear_retry()
            continue

        try:
            async with ctx.deps.dispatcher_pool.acquire(
                timeout=ctx.deps.settings.dispatcher_command_timeout
            ) as conn:
                lock_acquired: bool = await conn.fetchval(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                    lock_name,
                )
                if not lock_acquired:
                    # The losing side is the detector: a sustained contention
                    # rate equal to the attempt rate means this worker never
                    # expires archives at all.
                    record_lock_contention(lock_name)
                    if turn.catchup_fire is not None:
                        retry_in_secs = state.arm_retry(turn.fire_date)
                        log.warning(
                            "archive-expiry-skipped-advisory-lock-held",
                            kind="archive_expiry",
                            worker_id=str(ctx.worker_id),
                            lock=lock_name,
                            retry_in_secs=retry_in_secs,
                        )
                    else:
                        log.warning(
                            "archive-expiry-skipped-advisory-lock-held",
                            kind="archive_expiry",
                            worker_id=str(ctx.worker_id),
                            lock=lock_name,
                        )
                    continue

                attempt_start = time.monotonic()
                demotion_count = ctx.deps.is_leader.demotion_count

                def attempt_drain_gate(demotion_count: int = demotion_count) -> bool:
                    # Keep the post-attempt demotion fence inside every
                    # parent-expiry and orphan-cleanup batch boundary too.
                    return ctx.deps.is_leader.demotion_count == demotion_count and drain_gate()

                try:
                    result = await _archive_expiry_sweep_with_progress(
                        conn,
                        schema=ctx.deps.settings.schema_name,
                        drain_gate=attempt_drain_gate,
                        statement_timeout_ms=statement_timeout_ms,
                        sizer=expiry_sizer,
                        orphan_progress=orphan_progress,
                    )
                    if (
                        ctx.deps.is_leader.demotion_count != demotion_count
                        or _retention_stopping(ctx, shutdown)
                        or not ctx.deps.leading()
                    ):
                        # Same fence as _prune_loop: a cut attempt does not
                        # stamp the day, and only demotion arms the ladder.
                        # A stop on either signal arms no retry; the
                        # demotion-count snapshot keeps a demote-then-reelect
                        # gap visible after the awaited sweep, including when
                        # the final leading() read is true.
                        cut_fields: dict[str, object] = {
                            "kind": "archive_expiry",
                            "worker_id": str(ctx.worker_id),
                            "deleted_so_far": result.total_deleted,
                        }
                        if _retention_stopping(ctx, shutdown):
                            log.info("archive-expiry-drain-cut-shutdown", **cut_fields)
                        else:
                            retry_in_secs = state.arm_retry(turn.fire_date)
                            log.warning(
                                "archive-expiry-drain-cut-demotion",
                                **cut_fields,
                                retry_in_secs=retry_in_secs,
                            )
                        continue
                    if not result.exhausted:
                        # Only the expired-parent cap or a drain-gate stop
                        # (including during the automatic no-FK orphan phase)
                        # leaves the day unstamped and arms the retry ladder.
                        retry_in_secs = state.arm_retry(turn.fire_date)
                        log.warning(
                            "archive-expiry-drain-capped",
                            kind="archive_expiry",
                            worker_id=str(ctx.worker_id),
                            deleted_so_far=result.total_deleted,
                            retry_in_secs=retry_in_secs,
                        )
                        continue
                    state.last_completed_date = turn.fire_date
                    state.clear_retry()
                    # Reset-on-success, same contract as _prune_loop's
                    # guard: only a completed attempt buys the streak
                    # down. The cut day above is not a completed attempt.
                    guard.ok()
                    for status, count in result.by_status.items():
                        log.info(
                            "archive-expiry-completed",
                            kind="archive_expiry",
                            status=status,
                            count=count,
                            expire_before=result.expire_before.isoformat(),
                            duration_ms=result.duration_ms,
                        )
                except Exception as exc:
                    # Same failure half as _prune_loop: retry on the ladder,
                    # never a second successful expiry in one day.
                    retry_in_secs = state.arm_retry(turn.fire_date)
                    if _is_deadline_family(exc):
                        record_sweep_timeout("archive_expiry")
                    log.error(
                        "archive-expiry-failed",
                        kind="archive_expiry",
                        error=repr(exc),
                        duration_ms=int((time.monotonic() - attempt_start) * 1000),
                        retry_in_secs=retry_in_secs,
                    )
                finally:
                    # Attempt-scoped detector-2 registration, same as
                    # _prune_loop's forget.
                    ctx.deps.liveness.forget(loop_name)
                    # Same session-scoped-lock discipline as _prune_loop's
                    # finally: loud, self-recovering release, a suppressed
                    # failure would strand the fleet's archive-expiry lock
                    # on the pooled session until pool recycle.
                    await _release_session_lock(conn, lock_name, kind="archive_expiry")
        except TRANSIENT_PG_ERRORS as exc:
            retry_in_secs = state.arm_retry(turn.fire_date)
            log.warning(
                "archive-expiry-lock-attempt-failed",
                kind="archive_expiry_lock_failed",
                worker_id=str(ctx.worker_id),
                error=repr(exc),
                retry_in_secs=retry_in_secs,
            )
        except Exception as exc:
            # Backstop (see _transient.py), same rationale as
            # _prune_loop's: the acquire and lock probe sit outside the
            # attempt body's broad failure half, and a non-transient shape
            # there must count loudly and retry on the ladder, not tear
            # the worker down for a once-a-day sweep's blip.
            state.arm_retry(turn.fire_date)
            guard.unexpected(exc)


#: Live workers per subscribed queue. statement_timestamp() (stable) for
#: the liveness bound, the same two-clock rule as every sibling sampler: a
#: volatile bound cannot be a btree index condition on workers_last_seen_idx.
#: The window is the admin UI's own liveness setting
#: (``admin_worker_liveness_seconds``), so the gauge, the admin banner and
#: the stranded-jobs detector all agree on which worker counts as alive.
_QUERY_QUEUE_LIVE_WORKERS_SQL_TEMPLATE = (
    "SELECT q AS queue, count(*) AS count "
    'FROM "{schema}".workers w, unnest(w.queues) AS q '
    "WHERE w.last_seen_at > statement_timestamp() - make_interval(secs => $1) "
    "GROUP BY q"
)

#: Routed actor capacity per queue: the sum of ``actor_config.max_concurrent``
#: over the actors routed to the queue. This is the capacity input of
#: ``taskq.queue.utilization`` — the same definition
#: :func:`taskq.insights.fetch_queue_imbalance`'s ``cap`` CTE reports (the
#: effective capacity multiplies the sum by the live worker count, because
#: each worker can run every actor's jobs and the cap is enforced per
#: worker). The table is operator-sized (one row per registered actor
#: routing), so the grouped read is a config-table scan, not a hot-ledger
#: one.
_QUERY_QUEUE_ACTOR_CAPACITY_SQL_TEMPLATE = (
    "SELECT queue, sum(max_concurrent)::int AS actor_capacity "
    'FROM "{schema}".actor_config '
    "WHERE max_concurrent IS NOT NULL "
    "GROUP BY queue"
)


def _queue_utilization(
    depth: dict[str, int], live_workers: dict[str, int], capacity: dict[str, int]
) -> dict[str, float]:
    """Compute the per-queue utilization ratio the utilization gauge
    exports: due depth ÷ effective capacity, the definition
    :func:`taskq.insights.fetch_queue_imbalance`'s ``utilization`` column
    reports. A queue whose effective capacity is zero is OMITTED: the
    insights row's NULL. A missing series can mean starvation or uncapped
    actors, so the actor counts must distinguish them; a frozen 0.0 would
    read as "idle".
    """
    utilization: dict[str, float] = {}
    for queue, d in depth.items():
        effective = capacity.get(queue, 0) * live_workers.get(queue, 0)
        if effective > 0:
            utilization[queue] = d / effective
    return utilization


async def _queue_depth_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Sample per-queue depth and per-queue live workers every
    ``queue_depth_interval`` on the leader.

    Both reads run on one connection in one tick so the two gauges can be
    joined on ``queue`` (``TaskQQueueUnserved``: depth with no live
    worker) without describing different moments.
    """
    schema = ctx.deps.settings.schema_name
    if not _IDENT_RE.match(schema):
        # Why error, not warning: this returns, permanently muting the
        # sampler for the process lifetime while the worker keeps running
        # normally, a silent loss of a safety net, not a skipped tick
        # (same rationale as the stranded-jobs detector).
        log.error(
            "queue-depth-sampler-disabled",
            kind="queue_depth_sampler_disabled",
            schema=schema,
            reason="schema name failed identifier validation",
        )
        return
    sql = _QUERY_QUEUE_DEPTH_SQL_TEMPLATE.format(schema=schema)
    by_status_sql = _QUERY_QUEUE_DEPTH_BY_STATUS_SQL_TEMPLATE.format(schema=schema)
    live_workers_sql = _QUERY_QUEUE_LIVE_WORKERS_SQL_TEMPLATE.format(schema=schema)
    capacity_sql = _QUERY_QUEUE_ACTOR_CAPACITY_SQL_TEMPLATE.format(schema=schema)
    due_depth_sql = _QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE.format(schema=schema)
    paused_sql = _QUERY_QUEUE_PAUSED_SQL_TEMPLATE.format(schema=schema)
    cancel_pending_sql = _QUERY_CANCEL_PENDING_SQL_TEMPLATE.format(schema=schema)
    dead_letter_sql = _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE.format(schema=schema)
    # The sample reads one row past the cap so a saturated gauge is
    # distinguishable from an exactly-at-cap one (see the constant).
    dead_letter_limit = DEAD_LETTER_DEPTH_SAMPLE_CAP + 1
    dead_letter_prune_backlog_sql = _QUERY_DEAD_LETTER_PRUNE_BACKLOG_SQL_TEMPLATE.format(
        schema=schema
    )
    liveness_secs = ctx.deps.settings.admin_worker_liveness_seconds
    while not shutdown.is_set():
        ctx.deps.liveness.tick("leader.queue_depth", period=ctx.deps.settings.queue_depth_interval)
        if ctx.deps.leading() and not _retention_stopping(ctx, shutdown):
            demotion_count = _demotion_count(ctx.deps)

            def can_clear(demotion_count: int = demotion_count) -> bool:
                return _same_leadership_term(ctx, demotion_count)

            def can_publish(demotion_count: int = demotion_count) -> bool:
                return _can_publish(ctx, demotion_count, shutdown=shutdown)

            try:
                async with ctx.deps.dispatcher_pool.acquire(
                    timeout=ctx.deps.settings.dispatcher_command_timeout
                ) as conn:
                    rows = await conn.fetch(sql)
                    worker_rows = await conn.fetch(live_workers_sql, liveness_secs)
                    capacity_rows = await conn.fetch(capacity_sql)
                    due_rows = await conn.fetch(due_depth_sql)
                    by_status_rows = await conn.fetch(by_status_sql)
                    # The paused-queue gauges: sampled in this same tick (the
                    # TaskQQueueDepthHigh exclusion and the operator surfaces
                    # read them beside the depth gauges), behind their own try so
                    # a failure reading ``queues`` cannot abort the tick and
                    # freeze the four established depth/worker/utilization
                    # gauges above. Same isolation the cancel and wf-progress
                    # reads below take, for the same reason.
                    try:
                        paused_rows = await conn.fetch(paused_sql)
                        # Demotion clears both caches while this read is in
                        # flight. Re-check with no await before publishing so
                        # the old leader cannot refill them afterward.
                        if can_publish():
                            update_queue_paused_cache(
                                {str(row["name"]): int(row["paused"]) for row in paused_rows}
                            )
                            update_queue_paused_age_cache(
                                {
                                    str(row["name"]): float(row["paused_age_seconds"])
                                    for row in paused_rows
                                    if row["paused_age_seconds"] is not None
                                }
                            )
                    except Exception as exc:
                        # Clear only this sub-read's gauges; the tick's other
                        # gauges stay as published by their own arms.
                        if can_clear():
                            update_queue_paused_cache({})
                            update_queue_paused_age_cache({})
                        _sampler_read_failed(
                            ctx, "queue_paused", "queue-paused-sampling-failed", exc
                        )
                    # The durable cancel surface: sampled in this same
                    # tick so a cancel's scrape trace moves on the same
                    # cadence (and the same leader authority) as the
                    # queue gauges it is read beside. An isolated read
                    # behind its own try (the actor-backlog pattern): a
                    # count this cheap must not cost the tick the four
                    # established gauges above, and a failed read
                    # goes absent rather than freezing: a cancel gauge
                    # frozen at a stale level reads as "still pending",
                    # the opposite of the truth.
                    try:
                        cancel_pending: int = int(await conn.fetchval(cancel_pending_sql) or 0)
                        if can_publish():
                            update_cancel_pending_cache(cancel_pending)
                    except Exception as exc:
                        if can_clear():
                            update_cancel_pending_cache(None)
                        _sampler_read_failed(
                            ctx, "cancel_pending", "cancel-pending-sampling-failed", exc
                        )
                    # The open dead-letter queue: depth and oldest-episode age
                    # from ONE statement, read on this tick's connection so
                    # both gauges describe the same moment. Isolated behind
                    # its own try (the cancel_pending / wf_progress pattern):
                    # the episodes are operator-worked state, not the live
                    # queue, so a failed read of a table the fleet may not have
                    # migrated yet must not cost the tick the queue gauges it
                    # was sampled beside. A failure CLEARS both gauges rather
                    # than freezing them: a frozen depth and age read as a
                    # quiet queue, the opposite of the truth.
                    try:
                        # The two-scalar SELECT always yields exactly one row.
                        # Asserting the shape keeps that invariant unmistakable:
                        # an empty result is a FAILED sample (gauges cleared,
                        # loss counted), never a plausible empty queue.
                        sample_rows = await conn.fetch(dead_letter_sql, dead_letter_limit)
                        if len(sample_rows) != 1:
                            raise RuntimeError(
                                f"dead-letter sample returned {len(sample_rows)} rows, expected 1"
                            )
                        oldest_age_seconds = sample_rows[0]["oldest_age_seconds"]
                        # Demotion may have cleared the caches while this read
                        # was in flight. Publish only in the same leadership
                        # term, with no await between the check and the write.
                        if can_publish():
                            update_dead_letter_cache(
                                int(sample_rows[0]["depth"]),
                                None if oldest_age_seconds is None else float(oldest_age_seconds),
                            )
                    except Exception as exc:
                        if can_clear():
                            update_dead_letter_cache(None, None)
                        _sampler_read_failed(ctx, "dead_letter", "dead-letter-sampling-failed", exc)
                    # The closed-episode prune backlog: what the dlq_prune
                    # sweep owes (aged ready rows, and legacy rows whose
                    # verdict is still unset), read on this tick's connection
                    # beside the open pair so a backlog the prune is not
                    # draining is visible next to the triage queue it sits
                    # under. Its own statement and its own try, for the same
                    # isolation the open read takes: this read carries
                    # 01.00.52's column and retention parameter, so its
                    # failure (or a disabled retention) must not cost the
                    # open pair above its tick. The sampler failure
                    # label stays "dead_letter" — one dead-letter sampler
                    # family, both reads' losses counted in the same series
                    # the shipped alert reads — while the log event names
                    # which read failed.
                    dlq_retention = ctx.deps.settings.dlq_closed_retention_period
                    if dlq_retention <= timedelta(0):
                        # The deletion-sweep family's zero-means-off sentinel:
                        # with no prune there is no backlog to claim, so the
                        # series goes absent rather than freezing at the last
                        # level (which would read as an owed backlog).
                        if can_clear():
                            update_dead_letter_prune_backlog_cache(None, None)
                    else:
                        try:
                            backlog_rows = await conn.fetch(
                                dead_letter_prune_backlog_sql, dead_letter_limit, dlq_retention
                            )
                            if len(backlog_rows) != 1:
                                raise RuntimeError(
                                    f"dead-letter prune-backlog sample returned "
                                    f"{len(backlog_rows)} rows, expected 1"
                                )
                            # Same leadership-term guard as the open pair,
                            # with no await before the write.
                            if can_publish():
                                backlog = backlog_rows[0]
                                oldest_due = backlog["oldest_age_seconds"]
                                update_dead_letter_prune_backlog_cache(
                                    {
                                        "ready": int(backlog["ready"]),
                                        "unverified": int(backlog["unverified"]),
                                    },
                                    None if oldest_due is None else float(oldest_due),
                                )
                        except Exception as exc:
                            if can_clear():
                                update_dead_letter_prune_backlog_cache(None, None)
                            _sampler_read_failed(
                                ctx,
                                "dead_letter",
                                "dead-letter-prune-backlog-sampling-failed",
                                exc,
                            )
                    # Cron disabled-schedule counts (total disabled and
                    # failure-count auto-disables): sampled on the leader's
                    # periodic metrics cadence rather than the 1 Hz cron tick so
                    # out-of-process disables (disable_schedules_for_actors,
                    # operator pauses), recoveries, and deletes settle even when
                    # zero schedules are due, without scanning cron_schedules
                    # every second. Auto-disabling cron ticks also refresh both
                    # gauges immediately on commit.
                    if otel_enabled():
                        try:
                            disabled_counts = await fetch_cron_disabled_counts(conn, schema)
                            if can_publish():
                                update_disabled_schedules_count(disabled_counts.disabled)
                                update_failure_disabled_schedules_count(
                                    disabled_counts.failure_disabled
                                )
                        except Exception as exc:
                            if can_clear():
                                clear_disabled_schedules_count()
                            _sampler_read_failed(
                                ctx,
                                "cron_disabled",
                                "cron-disabled-sampling-failed",
                                exc,
                            )
                    # The workflow node view: the maintenance leader is the
                    # PG-rollup reader, and the WORKER process it runs in is
                    # the reading plane — this worker's own TASKQ_METRICS_PORT
                    # pull listener serves the gauge (an admin-only scrape
                    # never does: no admin process runs a leader).
                    # One grouped read (the same read class the
                    # admin's status panel uses — one query per status read),
                    # index-driven (jobs_wf_flow_nodes_idx, 01.00.26_02 — the
                    # uuid-cast expression, the workflow-rows-only partial).
                    # The declared-workflow dimension: the registered names
                    # keep their series; every other workflow's runs collapse
                    # onto `_other_` (summed) — never per-node labels (the
                    # cardinality doctrine). The registry read is the arms'
                    # lazy-import pattern (the import law: nothing outside
                    # taskq.workflows imports it at module scope). The fleet
                    # sampler SQL lives beside `absorbed_exists` in
                    # `_sql_status` so the gauge's absorption record can never
                    # drift from the derivation's.
                    if ctx.deps.settings.workflows_enabled:
                        try:
                            from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL
                            from taskq.workflows.definitions import get_registry

                            wf_rows = await conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=schema))
                            registered = frozenset(get_registry()._workflows)  # pyright: ignore[reportPrivateUsage]  # Why: the sampler reads the same registry the definitions' import populated; the registry exposes membership via `in` — the names walk is the declared-workflow dimension's source.
                            collapsed: dict[tuple[str, str], int] = {}
                            for row in wf_rows:
                                name = str(row["workflow"])
                                if name not in registered:
                                    name = "_other_"
                                key = (name, str(row["state"]))
                                collapsed[key] = collapsed.get(key, 0) + int(row["count"])
                            # Demotion may have cleared caches while this read was
                            # in flight; publish only in that same term, with no
                            # await between the check and the write.
                            if can_publish():
                                update_wf_progress_cache(collapsed)
                        except Exception as exc:
                            if can_clear():
                                update_wf_progress_cache({})
                            _sampler_read_failed(
                                ctx, "wf_progress", "wf-progress-sampling-failed", exc
                            )
                cache: dict[str, int] = {row["queue"]: row["count"] for row in rows}
                live_workers = {str(row["queue"]): int(row["count"]) for row in worker_rows}
                capacity = {str(row["queue"]): int(row["actor_capacity"]) for row in capacity_rows}
                due_depth = {str(row["queue"]): int(row["count"]) for row in due_rows}
                depth_by_status = {
                    (str(row["queue"]), str(row["status"])): int(row["count"])
                    for row in by_status_rows
                }
                # The reads above can outlive their leadership term. Demotion
                # clears these caches; publish only in that same term, with no
                # await between the check and the writes.
                if can_publish():
                    update_queue_depth_cache(cache)
                    update_queue_depth_by_status_cache(depth_by_status)
                    update_queue_live_workers_cache(live_workers)
                    # All four reads share the tick's connection, so the ratio
                    # describes the same moment its due-depth and live-worker
                    # operands do - a join across ticks would mix a pre-burst
                    # depth with a post-scale capacity. The numerator is the
                    # due population (fetch_queue_imbalance's own `depth`
                    # definition), not the pending+scheduled population the
                    # depth gauge carries: a future-armed wave must not read
                    # as starvation.
                    update_queue_utilization_cache(
                        _queue_utilization(due_depth, live_workers, capacity)
                    )
            except Exception as exc:
                # A failure in an earlier queue read bypasses the isolated
                # samplers below; clear every gauge this loop owns so stale
                # samples do not look current.
                if can_clear():
                    update_queue_depth_cache({})
                    update_queue_depth_by_status_cache({})
                    update_queue_live_workers_cache({})
                    update_queue_utilization_cache({})
                    update_queue_paused_cache({})
                    update_queue_paused_age_cache({})
                    update_cancel_pending_cache(None)
                    update_dead_letter_cache(None, None)
                    update_dead_letter_prune_backlog_cache(None, None)
                    clear_disabled_schedules_count()
                    update_wf_progress_cache({})
                _sampler_read_failed(ctx, "queue_depth", "queue-depth-sampling-failed", exc)
        await _sleep_interruptible(shutdown, ctx.deps.settings.queue_depth_interval)


#: Jobs-by-status sample for the backlog detectors: one row per live status
#: (``ACTIVE_STATUSES``, pending/scheduled/running, the statemachine's
#: single source of truth for the live set), counted exactly, and no
#: terminal statuses at all.
#:
#: Why exact for the live set: the series feeds
#: ``TaskQScheduledBacklogGrowing``, whose stalled-plateau arm is
#: ``changes(taskq_jobs_scheduled_count[5m]) == 0``, a capped or sampled
#: count reads a constant once the backlog crosses the cap, so a bounded
#: estimate would fire the "stalled" alert continuously on a deep but
#: healthy backlog and stop tracking growth exactly when growth matters.
#: Exactness is the alert operand's requirement, so this is the one read
#: in the tick whose cost tracks the live backlog; each branch is served
#: index-only by its status's partial index (jobs_dispatch_idx /
#: jobs_scheduled_wake_idx / jobs_running_lock_expires_idx), which never
#: carries a terminal row.
#:
#: Why terminal statuses left the sample: the pre-bound shape was a
#: full-table ``GROUP BY status``, so every unpruned terminal row, the
#: one dimension that grows without bound between retention sweeps, was
#: re-counted by every worker every ``queue_depth_interval`` (this loop
#: is deliberately not leader-gated). And a terminal count from this
#: series was never a history truth anyway: pruned rows vanish from it,
#: so the tables and the admin surfaces carry that story. No alert
#: operand reads a terminal status from this gauge. The reader-visible
#: contract is "the live statuses, exact";
#: tests/test_jobs_by_status_sampler_history_bound.py pins both halves
#: (history-independent row work, exact live counts).
_QUERY_JOBS_BY_STATUS_SQL_TEMPLATE = " UNION ALL ".join(
    f"SELECT '{status}' AS status, count(*) AS count FROM \"{{schema}}\".jobs "  # noqa: S608  # Why: the only interpolations are {schema} (an identifier validated at WorkerSettings load and re-checked against _IDENT_RE in the loop before use) and the status literals from ACTIVE_STATUSES, the statemachine's fixed JobStatus vocabulary, never caller input.
    f"WHERE status = '{status}' HAVING count(*) > 0"
    for status in sorted(ACTIVE_STATUSES)
)
# statement_timestamp() (stable), not clock_timestamp() (volatile), for
# the due bound, the same two-clock split as every sibling sampler: a
# volatile comparison cannot be a btree index condition, so the bound
# would degrade jobs_scheduled_wake_idx (partial on status='scheduled',
# keyed on scheduled_at) from an Index Cond that terminates at the
# boundary to a post-scan Filter walking the whole scheduled population ,
# per worker, per interval, during the exact promotion-stall incident
# this gauge exists to expose. The extract(...) age it feeds is a
# measured value and stays clock_timestamp().
_QUERY_OLDEST_DUE_AGE_SQL_TEMPLATE = (
    "SELECT EXTRACT(EPOCH FROM (clock_timestamp() - MIN(scheduled_at)))::float8 "
    'FROM "{schema}".jobs '
    "WHERE status = 'scheduled' AND scheduled_at <= statement_timestamp()"
)
# statement_timestamp() (stable), not clock_timestamp() (volatile), for the
# expiry bound, the same two-clock rule as the oldest-due bound above and the
# reclaim sweep's own predicate (backend/_sweeps.py): a volatile comparison
# cannot be a btree index condition, so the bound would degrade
# jobs_running_lock_expires_idx (partial on status='running', keyed on
# lock_expires_at) from an Index Cond that terminates at the boundary to a
# post-scan Filter walking the whole running population, per worker, per
# interval. The zombie count is the zombie-running detector: running
# rows with a past lease are invisible in jobs.by_status (a healthy running
# count) and in the miss counters (a dead worker emits nothing), and this one
# statement is the direct count.
#
# The cancel carve-out is the sweep's OWN grace ladder, on both carriers.
# A row with a cancel in flight (cancel_phase != 0 on the column, or the
# pre-column `metadata.cancel_phase` carrier on a workflow node) is in the
# cancellation protocol's own window, where an expired lease is expected,
# not a zombie: the reclaim sweep's lease arm deliberately waits
# cancel_grace + cleanup_grace + 60 s past lease expiry before it pre-empts
# one (backend/_sweeps.py's `cancel_phase = 0 OR lock_expires_at < now -
# <grace ladder>`), so a merely slow cancel is not mistaken for a crash.
# Counting those rows unconditionally made TaskQRunningLeaseExpired page on
# reclaim working exactly as designed: with the alert's 5-minute `for`, the
# gauge stays non-zero for roughly grace + 60 s plus a sweep interval and a
# sampling interval, and combined graces from about four minutes up crossed
# the firing line on every cancel.
#
# So the carve-out is bounded by that same ladder rather than keyed on the
# phase alone: a cancelling row is carved out only while the ladder still
# owns it (lock_expires_at is inside cancel_grace + cleanup_grace + 60 s)
# and falls back into the zombie count once it is past the whole ladder.
# Phase-only was wrong because the two recovery owners are not equally
# available: this sampler runs on every worker while `wf_cancelled_claims` is
# leader-gated, so a cancel-marked workflow node stranded across a leaderless
# window read 0 here for as long as the outage lasted. Past the ladder the row
# is stuck (reclaim takes a vanilla one long before), and a cancel that never
# completes has its own pager in TaskQAbandonedJobs. The ladder term is a
# post-scan Filter over the expired-lease candidates the Index Cond already
# bounded: the top-level `lock_expires_at < statement_timestamp()` stays the
# index condition, and count(*) visits those rows anyway.
# The armed chain-barrier population: its exact size and its oldest member's
# age, from ONE statement so the two operands describe the same instant. Both
# ride ``jobs_wf_chain_barrier_walk_idx``, which is partial to the armed shape
# (pending, still owing its reserved dependency, still carrying the
# chain_barrier marker) and INCLUDEs created_at, so one index-only aggregate
# covers a one-row-per-declaring-run population without touching terminal
# history. MIN(created_at), not the lowest UUID, is the age authority: ids are
# minted on independently clocked workers while created_at uses the server
# clock. Exact, never capped: a capped backlog count reads a constant past its
# cap and hides growth during exactly the stall these gauges expose.
_QUERY_CHAIN_BARRIERS_ARMED_SQL_TEMPLATE = (
    "SELECT count(*)::int AS armed, "
    "EXTRACT(EPOCH FROM (clock_timestamp() - min(j.created_at)))::float8 AS oldest_age_s "
    'FROM "{schema}".jobs j '
    "WHERE j.status = 'pending' AND j.deps_pending > 0 "
    'AND j.metadata @> \'{{"blocking_reason": "chain_barrier"}}\'::jsonb'
)
# The run-level terminal hook backlog: per-status depth and the oldest age,
# from ONE bounded statement so both operands describe the same instant. Each
# status contributes its oldest SAMPLE_CAP rows through
# ``jobs_wf_on_terminal_pending_status_idx``'s (status, finished_at, id)
# ordering, so a slice visits unsettled roots only; the global oldest is still
# exact because it is necessarily in its own status's sample. A capped depth is
# a lower bound, never an under-count, while the age keeps growing even after
# every status reaches the cap. Bounding the samples matters most during a
# settlement outage: the gauge must not make every worker scan the growing
# backlog it exists to expose, nor the settled history behind it.
_TERMINAL_HOOK_BACKLOG_SAMPLE_CAP: Final[int] = 1000


_QUERY_TERMINAL_HOOKS_BACKLOG_SQL_TEMPLATE = (
    "WITH status_samples AS (\n"  # noqa: S608  # Why: interpolations are the validated schema identifier, fixed terminal-status literals, and the module-level integer sample cap; every other value is database-owned.
    "SELECT s.status, sample.finished_at\n"
    "FROM (VALUES "
    + ", ".join(f"('{status}'::\"{{schema}}\".job_status)" for status in sorted(TERMINAL_STATUSES))
    + ") AS s(status)\n"
    "CROSS JOIN LATERAL (\n"
    'SELECT j.finished_at FROM "{schema}".jobs j\n'
    "WHERE j.step_key = '__flow__'\n"
    "  AND j.status = s.status\n"
    # The marker is the settlement writer's own key (``taskq.constants``),
    # tested in the containment form that IS the pending indexes' predicate —
    # an ``->>`` comparison matches neither, so the planner cannot prove the
    # partial index and falls back to a status scan of settled history.
    "  AND j.metadata @> '{{\"" + WF_ON_TERMINAL_PENDING_KEY + "\": true}}'::jsonb\n"
    # The outer status is a variable to the planner, so the status-led index
    # supplies this ordering and the LIMIT cannot walk another status first.
    "ORDER BY j.status, j.finished_at, j.id\n"
    f"LIMIT {_TERMINAL_HOOK_BACKLOG_SAMPLE_CAP}\n"
    ") sample\n"
    ")\n"
    "SELECT status::text AS status, count(*)::int AS pending,\n"
    "       EXTRACT(EPOCH FROM (clock_timestamp() - min(finished_at)))::float8 AS oldest_age_s\n"
    "FROM status_samples\n"
    "GROUP BY GROUPING SETS ((status), ())"
)
_QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE = (
    (
        'SELECT count(*) FROM "{schema}".jobs '
        "WHERE status = 'running' AND lock_expires_at < statement_timestamp() "
        "AND ((cancel_phase = 0"
        # The pre-column workflow cancel belongs to the same ladder as the
        # column carrier. Scope the metadata leg to genuine nodes so a vanilla
        # row's coincidental keys cannot hide a genuinely stuck job.
        " AND (NOT {workflow_node} OR NOT metadata ? 'cancel_phase'))"
        " OR lock_expires_at < {cancel_ladder})"
    )
    .replace("{workflow_node}", WORKFLOW_NODE_ROW_SQL)
    .replace("{cancel_ladder}", RECLAIM_CANCEL_LADDER_SQL)
)
# Running jobs per actor, and the age of the oldest running attempt per
# actor, from one grouped read so count and age never describe two moments.
# The running population is bounded by the fleet's total concurrency, never
# by history, so an exact grouped read is cheap; jobs_running_lock_expires_idx
# (partial on status='running') serves it. Per actor, not (actor, queue): a
# running row's queue label is not what dispatched it (re-pended rows route
# by the actor's assignment), and the capacity question is which actors hold
# the slots. started_at is the attempt clock: an attempt older than the
# actor's normal runtime with taskq.jobs.timeouts flat is an actor with no
# start_to_close, which nothing else can show. The age is a measured value
# and stays on clock_timestamp().
_QUERY_RUNNING_BY_ACTOR_SQL_TEMPLATE = (
    "SELECT actor, count(*) AS running, "
    "EXTRACT(EPOCH FROM (clock_timestamp() - MIN(started_at)))::float8 AS oldest_age "
    'FROM "{schema}".jobs '
    "WHERE status = 'running' GROUP BY actor"
)
#: Per-pair sample cap for the actor-backlog sampler (rows read per
#: (actor, queue) pair per tick). The sampler runs on every worker every
#: ``queue_depth_interval``, deliberately not leader-gated (see
#: :func:`_backlog_detection_loop`), so its cost must be independent of
#: the adopter's pending depth: an exact GROUP BY count is O(depth) with
#: no possible LIMIT (measured 10k→~1.6 ms/300 buffers, 100k→~13.5 ms/
#: 2668 buffers per worker per tick), which is the unbounded cost centre
#: tests/test_backlog_detection_sampler_depth_bound.py forbids. 1000 is
#: far above the per-pair depth any alert threshold keys on (the bundled
#: depth alert fires on oldest-pending age, which the head sample carries
#: exactly), and bounds one tick at (#pairs with pending work) x 1000 row
#: visits, deployment-shaped, never depth-shaped.
_ACTOR_BACKLOG_SAMPLE_CAP: Final[int] = 1000

# Depth and oldest-pending age per (actor, queue), from one grouped
# aggregate so the two can never describe different moments: depth alone
# is ambiguous (a deep queue that drains is healthy throughput) and age
# alone cannot say how much is waiting.
#
# The shape is bounded, not exact, by construction:
#
# * ``backlog_pairs`` enumerates the DISTINCT pending (actor, queue)
#   pairs with a recursive loose index scan over jobs_actor_dispatch_idx
#  , (actor, queue, priority desc, scheduled_at, id) partial on
#   status='pending', one bounded seek per pair (the same geometry as
#   the dispatch CTE's keys walks), so enumeration costs one visit per
#   pair, never one per row, and no pair's depth is ever walked. Every
#   pair appears, however small: an unconsumed actor whose backlog is
#   still shallow stays attributable (bounded enumeration does not
#   trade away small backlogs for the bound).
# * ``sampled`` reads each pair's first _ACTOR_BACKLOG_SAMPLE_CAP
#   pending rows in the index's own (priority desc, scheduled_at, id)
#   order, an ordered index probe that stops at the cap with no sort.
#   Reading the routing columns adds bounded heap probes to that sample and
#   one actor_config lookup per raw pair. The probe order is dispatch-head
#   order: the rows a consumer would take first.
# * the outer GROUP BY aggregates the bounded sample by the shared effective
#   routing queue, so overrides and assignment-routed rows appear under the
#   queue that will actually consume them. Sampling still walks the raw
#   placement pairs above; combining several raw pairs into one effective
#   queue clamps their summed sample at the cap, preserving the lower-bound
#   depth semantics. One tick's jobs row work is
#   Σ min(depth_pair, cap) + #pairs, flat at
#   fixed pair counts as the backlog grows (the depth-bound pin's oracle).
#
# Series semantics under the cap, which the gauge descriptions in
# docs/guides/ops.md state for operators: ``depth`` is exact below the
# cap and reads the cap at or above it (a lower bound, never an
# under-count); ``oldest_age`` is the oldest timestamp across the raw-pair
# samples merged into that effective pair, exactly the oldest pending row
# whenever the effective pair is below the cap or priorities are uniform, and
# in every case the head-of-line age an unconsumed actor grows without bound,
# which is
# the condition TaskQQueueDepthHigh fires on. scheduled_at, not
# created_at, is the waiting-since clock for a pending row: it is when
# the job became eligible, and it is the column the index already
# carries. pending, not scheduled: the unconsumed-actor condition is
# rows no consumer takes, distinct from scheduled rows awaiting
# promotion.
_QUERY_ACTOR_BACKLOG_SQL_TEMPLATE = (
    "WITH RECURSIVE backlog_pairs AS ( "  # noqa: S608  # Why: the one non-placeholder interpolation is the module-level int cap baked in at import (the f-string LIMIT clause below); the only call-site interpolation is {schema}, an identifier validated at WorkerSettings load and re-checked against _IDENT_RE in the loop before use.
    "( "
    'SELECT j.actor, j.queue FROM "{schema}".jobs j '
    "WHERE j.status = 'pending' "
    "ORDER BY j.actor, j.queue "
    "LIMIT 1 "
    ") "
    "UNION ALL "
    "SELECT nxt.actor, nxt.queue "
    "FROM backlog_pairs cur "
    "CROSS JOIN LATERAL ( "
    'SELECT j2.actor, j2.queue FROM "{schema}".jobs j2 '
    "WHERE j2.status = 'pending' "
    "AND (j2.actor, j2.queue) > (cur.actor, cur.queue) "
    "ORDER BY j2.actor, j2.queue "
    "LIMIT 1 "
    ") nxt "
    "), "
    "sampled AS ( "
    f"SELECT p.actor, {effective_routing_queue_sql('s', 'ac')} AS queue, s.scheduled_at "
    "FROM backlog_pairs p "
    'LEFT JOIN "{schema}".actor_config ac ON ac.actor = p.actor '
    "CROSS JOIN LATERAL ( "
    "SELECT j3.scheduled_at, j3.queue, j3.queue_override, j3.assignment_routed "
    'FROM "{schema}".jobs j3 '
    "WHERE j3.status = 'pending' "
    "AND j3.actor = p.actor "
    "AND j3.queue = p.queue "
    "ORDER BY j3.priority DESC, j3.scheduled_at, j3.id "
    f"LIMIT {_ACTOR_BACKLOG_SAMPLE_CAP} "
    ") s "
    ") "
    f"SELECT actor, queue, LEAST(count(*), {_ACTOR_BACKLOG_SAMPLE_CAP}) AS depth, "
    "EXTRACT(EPOCH FROM (clock_timestamp() - MIN(scheduled_at)))::float8 AS oldest_age "
    "FROM sampled "
    "GROUP BY actor, queue"
)


async def _backlog_detection_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Sample the backlog detectors (jobs-by-status, oldest due age,
    running-lease-expired, per-actor backlog) every ``queue_depth_interval``.

    Why not leader-gated, unlike every sibling sampler here: a detector
    hosted behind the leadership gate emits nothing under the very failure
    it exists to expose, another schema's worker holding the old-style
    lock, or any election loss, mutes every leader-gated sampler at once.
    Every worker samples instead, accepting N times the query cost, and the
    per-target series are deduplicated by the scrape target.

    The N-times cost is why every read in the tick must not grow with the
    wrong dimension. The by-status read counts only the LIVE statuses,
    exactly, the alert operands forbid a capped estimate, since a capped
    count reads a constant past its cap and false-fires the stalled-plateau
    arm of ``TaskQScheduledBacklogGrowing`` (see
    ``_QUERY_JOBS_BY_STATUS_SQL_TEMPLATE``), through per-status partial
    indexes, so its cost tracks the live backlog and never touches the
    terminal history that made the pre-bound full-table GROUP BY grow
    without bound between retention sweeps. The per-actor read enumerates
    distinct pending (actor, queue) pairs with a loose index scan and
    probes each pair up to ``_ACTOR_BACKLOG_SAMPLE_CAP`` rows (see
    ``_QUERY_ACTOR_BACKLOG_SQL_TEMPLATE``), so one tick's pair walk costs
    at most #pairs x cap row visits, never O(pending depth) per worker.
    """
    schema = ctx.deps.settings.schema_name
    if not _IDENT_RE.match(schema):
        # Why error, not warning: same permanently-muted-sampler rationale
        # as _queue_depth_loop above, a silent loss of a safety net, not a
        # skipped tick.
        log.error(
            "backlog-detection-sampler-disabled",
            kind="backlog_detection_sampler_disabled",
            schema=schema,
            reason="schema name failed identifier validation",
        )
        return
    by_status_sql = _QUERY_JOBS_BY_STATUS_SQL_TEMPLATE.format(schema=schema)
    oldest_due_sql = _QUERY_OLDEST_DUE_AGE_SQL_TEMPLATE.format(schema=schema)
    expired_lease_sql = _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE.format(schema=schema)
    actor_backlog_sql = _QUERY_ACTOR_BACKLOG_SQL_TEMPLATE.format(schema=schema)
    running_by_actor_sql = _QUERY_RUNNING_BY_ACTOR_SQL_TEMPLATE.format(schema=schema)
    retrying_sql = _QUERY_JOBS_RETRYING_SQL_TEMPLATE.format(schema=schema)
    scheduled_horizon_sql = _QUERY_SCHEDULED_HORIZON_SQL_TEMPLATE.format(schema=schema)
    chain_barriers_armed_sql = _QUERY_CHAIN_BARRIERS_ARMED_SQL_TEMPLATE.format(schema=schema)
    terminal_hooks_sql = _QUERY_TERMINAL_HOOKS_BACKLOG_SQL_TEMPLATE.format(schema=schema)
    while not shutdown.is_set():
        ctx.deps.liveness.tick(
            "leader.backlog_detection", period=ctx.deps.settings.queue_depth_interval
        )
        try:
            # One connection for every statement: the gauges answer one
            # question (is work moving?) and must not straddle two
            # snapshots.
            async with ctx.deps.dispatcher_pool.acquire(
                timeout=ctx.deps.settings.dispatcher_command_timeout
            ) as conn:
                status_rows = await conn.fetch(by_status_sql)
                oldest_due: float | None = await conn.fetchval(oldest_due_sql)
                expired_lease: int | None = await conn.fetchval(
                    expired_lease_sql,
                    timedelta(seconds=ctx.deps.settings.cancellation_grace_period),
                    timedelta(seconds=ctx.deps.settings.cleanup_grace_period),
                )
                # The retry ladder's per-actor read: isolated like the
                # running-by-actor read below and for the same reason —
                # a haunt read that fails must not cost the tick the
                # fleet-wide samples already taken, and the empty
                # fallback clears the series rather than freezing it.
                # Both gauges are built from one statement, so count and
                # headroom can never describe two moments.
                try:
                    retrying_snapshot = [
                        (str(row["actor"]), int(row["retrying"]), int(row["min_headroom"]))
                        for row in await conn.fetch(retrying_sql)
                    ]
                except Exception as exc:
                    _sampler_read_failed(ctx, "retry_ladder", "retry-ladder-sampling-failed", exc)
                    retrying_snapshot = []
                # NULL (nothing scheduled) is 0.0, not a missing sample —
                # the same not-a-missing-sample convention
                # oldest_due_age follows at its own empty arm.
                scheduled_horizon: float | None = await conn.fetchval(scheduled_horizon_sql)
                # Isolated like the per-actor reads: an armed-barrier sample
                # that fails must not cost the tick its fleet-wide operands.
                # A failed read publishes NO sample (`None`), never a healthy-
                # looking zero: zero-on-failure would claim "no armed barriers"
                # during exactly the incident that broke the read, and the
                # gauges would go quiet at the moment they matter.
                try:
                    armed_row = await conn.fetchrow(chain_barriers_armed_sql)
                    chain_barriers_armed: int | None = (
                        int(armed_row["armed"] or 0) if armed_row else 0
                    )
                    oldest_armed_age: float | None = (
                        float(armed_row["oldest_age_s"])
                        if armed_row and armed_row["oldest_age_s"] is not None
                        else 0.0
                    )
                except Exception as exc:
                    _sampler_read_failed(
                        ctx, "chain_barriers", "chain-barriers-sampling-failed", exc
                    )
                    chain_barriers_armed = None
                    oldest_armed_age = None
                # The run-level hook backlog, isolated like the barrier sample
                # and for the same reason: a failed read must not cost the tick
                # its other operands, and it publishes NO sample rather than a
                # healthy-looking zero (zero-on-failure would claim "nothing is
                # waiting on settlement" during exactly the incident that broke
                # the read).
                try:
                    terminal_hooks_by_status: dict[str, int] | None = {}
                    oldest_unsettled_hook_age: float | None = None
                    for hook_row in await conn.fetch(terminal_hooks_sql):
                        status = hook_row["status"]
                        if status is None:
                            oldest_unsettled_hook_age = (
                                0.0
                                if hook_row["oldest_age_s"] is None
                                else float(hook_row["oldest_age_s"])
                            )
                        else:
                            terminal_hooks_by_status[str(status)] = int(hook_row["pending"])
                except Exception as exc:
                    _sampler_read_failed(
                        ctx, "terminal_hooks", "terminal-hooks-sampling-failed", exc
                    )
                    terminal_hooks_by_status = None
                    oldest_unsettled_hook_age = None
                # Isolated like the per-actor backlog read below, and for the
                # same reason: a grouped per-actor read that fails must not
                # cost the tick its fleet-wide samples. The empty fallback
                # clears the running series rather than freezing it; the
                # rows are shaped here so a malformed row is contained too.
                try:
                    running_snapshot = [
                        (str(row["actor"]), int(row["running"]), row["oldest_age"])
                        for row in await conn.fetch(running_by_actor_sql)
                    ]
                except Exception as exc:
                    log.warning(
                        "running-by-actor-sampling-failed",
                        kind="running_by_actor_sampling_failed",
                        worker_id=str(ctx.worker_id),
                        error=repr(exc),
                    )
                    running_snapshot = []
                # This read is isolated from the fleet-wide ones above: a
                # grouped read over every pending (actor, queue) pair is
                # the widest-shaped statement in the tick and the first
                # to hit the statement timeout under the incident it
                # exists to expose (the pairs walk and the per-pair caps
                # bound its row visits, not its latency, when the engine
                # itself is stalling), and its failure must not cost the
                # tick the samples below, frozen scheduled-count /
                # oldest-due-age operands make the backlog-growing
                # comparison silently false while the loop stays alive.
                # The empty fallback clears the per-actor caches below
                # rather than freezing them at readings the worker can no
                # longer see, which is also why the failure must ride the
                # metric plane, not only the log: clearing the series
                # resolves TaskQQueueDepthHigh (its operand is the
                # oldest-pending age) at the exact moment the incident it
                # alerts on is killing the read, and a warn line is not
                # alertable. The except below routes through
                # _sampler_read_failed so the failure counts on
                # taskq.maintenance_leader.sweep_timeouts under this
                # sampler's own sweep_name (TaskQSweepTimeouts): the tick
                # degrades visibly and alertably, never silently.
                try:
                    actor_rows = await conn.fetch(actor_backlog_sql)
                except Exception as exc:
                    _sampler_read_failed(ctx, "actor_backlog", "actor-backlog-sampling-failed", exc)
                    actor_rows = []
            status_counts = {str(row["status"]): int(row["count"]) for row in status_rows}
            update_jobs_by_status_cache(status_counts)
            # Label-less twin of the "scheduled" row above, see
            # update_scheduled_count_cache's docstring for why it exists
            # separately from the by-status gauge.
            update_scheduled_count_cache(status_counts.get("scheduled", 0))
            # min(scheduled_at) over an empty set is NULL, nothing is due,
            # which the gauge expresses as 0.0, not as a missing sample.
            update_oldest_due_age_cache(oldest_due if oldest_due is not None else 0.0)
            # count(*) never returns NULL; the None arm only tolerates a
            # stubbed/aborted read, expressed as 0 for the same
            # not-a-missing-sample reason as the age above.
            update_running_lease_expired_cache(
                int(expired_lease) if expired_lease is not None else 0
            )
            update_scheduled_horizon_cache(
                float(scheduled_horizon) if scheduled_horizon is not None else 0.0
            )
            update_chain_barriers_armed_cache(chain_barriers_armed, oldest_armed_age)
            update_terminal_hooks_backlog_cache(terminal_hooks_by_status, oldest_unsettled_hook_age)
            # Rebuilt whole from the snapshot: an actor whose retrying
            # rows all resolved (succeeded or gone terminal) vanishes
            # from both series instead of freezing at its last depth.
            # Both caches are built before either is written, the same
            # mixed-state guard the per-actor backlog pair below pins.
            retrying_counts = {actor: count for actor, count, _headroom in retrying_snapshot}
            retry_headrooms = {
                actor: max(0, headroom) for actor, _count, headroom in retrying_snapshot
            }
            update_jobs_retrying_cache(retrying_counts)
            update_jobs_retry_headroom_cache(retry_headrooms)
            # Rebuilt whole from the snapshot: an actor that finished its
            # last running job vanishes from both series instead of freezing.
            # min(started_at) is NULL only when every running row of the
            # actor has no started_at (a raced write); 0.0 says "no measured
            # age", never a missing sample.
            update_jobs_running_cache({actor: running for actor, running, _age in running_snapshot})
            update_actor_oldest_running_age_cache(
                {
                    actor: float(age) if age is not None else 0.0
                    for actor, _running, age in running_snapshot
                }
            )
            # Per-actor attribution is isolated end to end from the
            # fleet-wide detectors above, which are already written by this
            # point: a failed fetch substituted the empty snapshot (counted
            # on the actor sampler's own failure path) and a malformed row
            # is caught here, so neither costs the tick its promotion-stall
            # and zombie-running samples. An actor that drains to empty must
            # also stop reporting rather than freeze at its last depth, so
            # both caches are rebuilt whole from the snapshot and a
            # vanished (actor, queue) pair vanishes from the series instead
            # of ageing forever at a stale value.
            #
            # both snapshots are built before either cache is written: the
            # comprehensions are plain locals, not call arguments. As
            # arguments, a row valid for depth but malformed for
            # oldest_age ran the first update and then raised in the second
            # comprehension, landing a fresh depth cache beside a frozen
            # age cache: a mixed state whose frozen half is exactly the
            # TaskQQueueDepthHigh operand. Built first, a malformed row
            # leaves both caches at their last values together: the
            # failure stays atomic, and it still counts on the metric plane
            # below.
            try:
                actor_depths = {
                    (str(row["actor"]), str(row["queue"])): int(row["depth"]) for row in actor_rows
                }
                actor_ages = {
                    (str(row["actor"]), str(row["queue"])): float(row["oldest_age"] or 0.0)
                    for row in actor_rows
                }
                update_actor_backlog_cache(actor_depths)
                update_actor_oldest_pending_age_cache(actor_ages)
            except Exception as exc:
                # Same failure surface as the fetch above, so same routing:
                # a malformed row leaves the per-actor caches stale exactly
                # as a failed fetch leaves them empty: either way this
                # read did not happen, and a read that did not happen is
                # the whole fault a detector must report (warnings are not
                # alertable). Counted under the sampler's own sweep_name,
                # never only logged.
                _sampler_read_failed(ctx, "actor_backlog", "actor-backlog-sampling-failed", exc)
        except Exception as exc:
            _sampler_read_failed(ctx, "backlog_detection", "backlog-detection-sampling-failed", exc)
        await _sleep_interruptible(shutdown, ctx.deps.settings.queue_depth_interval)


async def _read_run_hold_sample(ctx: SweepContext, conn: ConnLike) -> tuple[int, int, float]:
    """One run-coupled hold sample (``live``, ``reclaimable``, oldest due age)
    for the reservation-slot sampler.

    The lazy import keeps the import law (nothing outside the workflows package
    imports it at module scope), and the read comes from its one owner so the
    sampler and every other reader of the split decode the statement
    identically.
    """
    from taskq.workflows._run_reservations import read_run_reservation_backlog
    from taskq.workflows.engine import render_workflow_sql

    return await read_run_reservation_backlog(
        conn, render_workflow_sql(ctx.deps.settings.schema_name)
    )


async def _reservation_slots_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    schema = ctx.deps.settings.schema_name
    if not _IDENT_RE.match(schema):
        # Why error, not warning: same permanently-muted-sampler rationale
        # as _queue_depth_loop above.
        log.error(
            "reservation-slots-sampler-disabled",
            kind="reservation_slots_sampler_disabled",
            schema=schema,
            reason="schema name failed identifier validation",
        )
        return
    sql = _QUERY_RESERVATION_SLOTS_SQL_TEMPLATE.format(schema=schema)
    # The run-coupled backlog (live vs reclaimable holds, and the oldest due
    # hold's age): the per-bucket count above cannot separate a healthy set of
    # live runs from holds orphaned behind repeated reclaim failures. Gated on
    # the backend's workflow capability like every other workflow arm, and read
    # on the same leader-only tick.
    run_backlog = (
        hasattr(ctx.backend, "workflow_sweeps_capable") and ctx.deps.settings.workflows_enabled
    )
    while not shutdown.is_set():
        ctx.deps.liveness.tick(
            "leader.reservation_slots", period=ctx.deps.settings.reservation_slots_interval
        )
        if ctx.deps.leading() and not _retention_stopping(ctx, shutdown):
            demotion_count = _demotion_count(ctx.deps)
            try:
                async with ctx.deps.dispatcher_pool.acquire(
                    timeout=ctx.deps.settings.dispatcher_command_timeout
                ) as conn:
                    rows = await conn.fetch(sql)
                    backlog = await _read_run_hold_sample(ctx, conn) if run_backlog else None
                if _can_publish(ctx, demotion_count, shutdown=shutdown):
                    cache: dict[str, int] = {row["bucket_name"]: row["count"] for row in rows}
                    update_reservation_slots_cache(cache)
                    if backlog is not None:
                        live, reclaimable, oldest_age = backlog
                        update_run_reservations_cache(
                            live=live,
                            reclaimable=reclaimable,
                            oldest_reclaimable_age_seconds=oldest_age,
                        )
            except Exception as exc:
                if _same_leadership_term(ctx, demotion_count):
                    update_reservation_slots_cache({})
                    clear_run_reservations_cache()
                _sampler_read_failed(
                    ctx, "reservation_slots", "reservation-slots-sampling-failed", exc
                )
        await _sleep_interruptible(shutdown, ctx.deps.settings.reservation_slots_interval)


async def _queue_partition_load_sample(
    ctx: SweepContext, sql: str, *, shutdown: asyncio.Event | None = None
) -> dict[str, QueuePartitionSample] | None:
    """Read the namespace in bounded batches, or return ``None`` if interrupted.

    Each batch is ``event_writer_batch_size`` partitions in its own short
    transaction under ``statement_timeout``. Liveness advances per batch, and
    shutdown or demotion stops the next batch. A queue may span batches; only
    a completed pass is returned for publication.
    """
    settings = ctx.deps.settings
    batch_size = settings.event_writer_batch_size
    statement_timeout_ms = int(settings.event_writer_statement_timeout_ms)
    samples: dict[str, QueuePartitionSample] = {}
    # The keyset cursor: the last (queue, bucket) pair in database order.
    cursor_queue = ""
    cursor_bucket = ""
    while True:
        if shutdown is not None and (not ctx.deps.leading() or _retention_stopping(ctx, shutdown)):
            return None
        ctx.deps.liveness.tick(
            "leader.queue_partitions", period=settings.reservation_slots_interval
        )
        async with (
            ctx.deps.dispatcher_pool.acquire(timeout=settings.dispatcher_command_timeout) as conn,
            bounded_batch_gucs(conn, statement_timeout_ms=statement_timeout_ms, statement_count=1),
        ):
            rows = await conn.fetch(sql, cursor_queue, cursor_bucket, batch_size)
        if not rows:
            return samples
        for row in rows:
            queue = str(row["queue"])
            held_slots = int(row["held_slots"])
            occupied_in_cap = int(row["occupied_in_cap"])
            cap = row["max_concurrent_per_key"]
            previous = samples.get(queue)
            saturated = 1 if cap is not None and occupied_in_cap >= int(cap) else 0
            samples[queue] = QueuePartitionSample(
                active_partitions=(previous.active_partitions if previous else 0) + 1,
                saturated_partitions=(previous.saturated_partitions if previous else 0) + saturated,
                held_slots=(previous.held_slots if previous else 0) + held_slots,
            )
        cursor_queue = str(rows[-1]["queue"])
        cursor_bucket = str(rows[-1]["bucket_name"])
        if len(rows) < batch_size:
            return samples


async def _queue_partition_gauges_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Publish the queue-only gauges for the tenant-partition namespace.

    A round-robin queue's tenant partitions are the busy tenants an operator
    cannot otherwise see: ``taskq.reservation.slots_used`` deliberately
    excludes the namespace (its buckets are per fairness key, so they would
    mint one series per tenant), and the admission denial and reconciliation
    counters say a budget is being spent without saying where. This sampler
    publishes three queue-labelled aggregates - how many partitions hold
    slots, how many hold their whole ``max_concurrent_per_key`` budget, and
    how many slots they hold between them.

    The gauges go ABSENT rather than stale or zero on any incomplete read:
    a batch failure clears the cache and counts on
    ``taskq.maintenance_leader.sweep_timeouts`` under ``queue_partitions``,
    and demotion clears it with the other leader-sampled series, so a
    demoted process never keeps claiming partition load it no longer reads.

    Runs on the reservation-slots tick: the two describe the same slot table
    and one operator knob is enough to tune their cadence.
    """
    settings = ctx.deps.settings
    schema = settings.schema_name
    if not _IDENT_RE.match(schema):
        # Why error, not warning: same permanently-muted-sampler rationale
        # as _queue_depth_loop above.
        log.error(
            "queue-partitions-sampler-disabled",
            kind="queue_partitions_sampler_disabled",
            schema=schema,
            reason="schema name failed identifier validation",
        )
        return
    sql = _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE.format(schema=schema)
    try:
        while not shutdown.is_set():
            ctx.deps.liveness.tick(
                "leader.queue_partitions", period=settings.reservation_slots_interval
            )
            if ctx.deps.leading() and not _retention_stopping(ctx, shutdown):
                started = time.monotonic()
                published_partitions: int | None = None
                term = ctx.deps.leader_term
                elected_at = term.elected_at if term is not None else None
                demotion_count = _demotion_count(ctx.deps)

                def can_clear(
                    demotion_count: int = demotion_count,
                    elected_at: datetime | None = elected_at,
                ) -> bool:
                    current_term = ctx.deps.leader_term
                    return (
                        _same_leadership_term(ctx, demotion_count)
                        and (current_term.elected_at if current_term is not None else None)
                        == elected_at
                    )

                def can_publish() -> bool:
                    return not _retention_stopping(ctx, shutdown) and can_clear()

                try:
                    samples = await _queue_partition_load_sample(ctx, sql, shutdown=shutdown)
                    if samples is not None and can_publish():
                        update_queue_partition_cache(samples)
                        published_partitions = sum(
                            sample.active_partitions for sample in samples.values()
                        )
                    elif can_clear():
                        # An interrupted pass in the current term goes absent. A
                        # stale pass must not clear values published by a new term.
                        clear_queue_partition_cache()
                except Exception as exc:
                    # No partial aggregate is ever published: the queues a
                    # stopped pass never reached would read as absent beside
                    # the ones it did, which is a claim about the population
                    # this process cannot back. Cleared, not zeroed - the
                    # gauges go absent, exactly as they do on demotion. The
                    # term fence keeps an old failure from clearing a new term.
                    if can_clear():
                        clear_queue_partition_cache()
                    _sampler_read_failed(
                        ctx, "queue_partitions", "queue-partitions-sampling-failed", exc
                    )
                finally:
                    _metric_duration("queue_partitions", started)
                    if published_partitions is not None:
                        _metric_rows("queue_partitions", published_partitions)
            await _sleep_interruptible(shutdown, settings.reservation_slots_interval)
    finally:
        ctx.deps.liveness.forget("leader.queue_partitions")


async def _queue_caps_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Reconcile stored queue caps against their slot buckets, in rotation.

    The backstop behind the operator seam and the workers' live refresh: a
    direct ``UPDATE queues SET max_concurrent = ...`` fires the
    queue-control notification (so live workers refresh their registries) but
    touches no ``reservation_slots`` row, and a queue no live worker consumes
    has nobody to notice either. This loop is that writer — it measures every
    stored ``queues`` row's bucket and reconciles the drifted ones through
    the shared ``sync_slots_with_conn`` seam (the same one the operator setter
    and the worker's live refresh use), which is also what retires expired
    ``draining`` rows: a free or expired excess row is deleted, a live-held
    one stays marked and non-acquirable.

    Bounded like every maintenance arm: one rotation slice of
    ``event_writer_batch_size`` queue rows per batch, up to
    ``sweep_drain_batches`` batches per tick, and each drifted bucket
    reconciled in its own short transaction under
    ``event_writer_statement_timeout_ms``
    (:func:`~taskq.backend._txn_gucs.bounded_batch_gucs`). A slice that sorts
    only live-held surplus — drift the reconcile cannot retire yet — rotates
    past on the next batch instead of starving the queues behind it.

    Telemetry follows the sweep discipline (``_sampled_sweep_batch``): the row
    count — buckets reconciled, the unit this arm's write set is bounded in —
    and the success stamp on the success path, the duration and the timeout
    counter on every path including the failure one.
    """
    schema = ctx.deps.settings.schema_name
    if not _IDENT_RE.match(schema):
        # Why error, not warning: a malformed schema mutes this arm for the
        # process lifetime while the worker keeps running normally, the same
        # silent-safety-net-loss rationale as _queue_depth_loop above.
        log.error(
            "queue-caps-reconcile-disabled",
            kind="queue_caps_reconcile_disabled",
            schema=schema,
            reason="schema name failed identifier validation",
        )
        return
    settings = ctx.deps.settings
    batch_size = settings.event_writer_batch_size
    statement_timeout_ms = int(settings.event_writer_statement_timeout_ms)
    # The rotation cursor: the last queue examined by the previous batch. It
    # lives for the loop (not the leadership term) because a successor's first
    # batch starting at the beginning of the name order is exactly right.
    cursor = ""

    async def reconcile_batch() -> int:
        nonlocal cursor
        async with ctx.deps.dispatcher_pool.acquire(
            timeout=settings.dispatcher_command_timeout
        ) as conn:
            rows, cursor = await reconcile_drifted_queue_caps(
                conn,
                batch_size=batch_size,
                after=cursor,
                schema=schema,
                statement_timeout_ms=statement_timeout_ms,
            )
        return rows

    guard = UnexpectedLoopErrorGuard("leader.queue_caps")
    try:
        while not shutdown.is_set():
            ctx.deps.liveness.tick("leader.queue_caps", period=settings.sweep_interval)
            if ctx.deps.leading() and not _retention_stopping(ctx, shutdown):
                iteration_clean = True
                still_leading = partial(
                    _leader_tick_active, ctx, shutdown, _leadership_token(ctx.deps)
                )
                try:
                    clean, rows = await _sampled_sweep_batch(
                        ctx,
                        sweep_name="queue_caps",
                        call=reconcile_batch,
                        warn_event="sweep-queue-caps-failed",
                        warn_kind="sweep_queue_caps_failed",
                        still_leading=still_leading,
                    )
                    iteration_clean = clean
                    if clean and rows:
                        iteration_clean = await _drain_bounded(
                            ctx,
                            shutdown,
                            sweep_name="queue_caps",
                            call=reconcile_batch,
                            warn_event="sweep-queue-caps-failed",
                            warn_kind="sweep_queue_caps_failed",
                            liveness_name="leader.queue_caps",
                            still_leading=still_leading,
                        )
                except Exception as exc:
                    # The loop's own backstop (see _transient.py): a
                    # non-transient error here is a bug, not a PG moment —
                    # loud, counted, tolerated briefly, then deliberately
                    # fatal. An unguarded escape would tear the whole worker
                    # down on the first hit, and a silent retry forever is
                    # the zombie-tick state the guard exists to end.
                    guard.unexpected(exc)
                else:
                    if iteration_clean and still_leading():
                        guard.ok()
            await _sleep_interruptible(shutdown, settings.sweep_interval)
    finally:
        ctx.deps.liveness.forget("leader.queue_caps")


async def _stranded_jobs_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Periodically surface pending/scheduled jobs that cannot make
    progress, with the reason each carries.

    Four strand shapes, one gauge (actor -> stranded row count):

    - **no actor_config row** (dispatch-invisible): dispatch derives its
      candidate set from ``per_actor_capacity``, which is ``FROM
      actor_config``, so a row whose actor has no config row is invisible
      to every dispatch round — no dispatch round and no deadline sweep
      will ever touch it.
    - **unserved queue** (dispatch-invisible): dispatch probes only the
      queues in the dispatching worker's subscription (the candidates
      lateral's ``j2.queue = sq.queue_name`` annihilates every other
      pair), so a row on a queue no registered worker serves is invisible
      fleet-wide while its actor_config row exists and no deadline can
      fail it. The queue tested is the one dispatch would actually route
      on, which for a re-pended row (``pending`` with ``started_at`` set)
      is its actor's stored assignment rather than the label the row
      carries, that label survives only as an audit trail of where the
      row was first placed. Testing the label instead reports healthy for
      exactly the strand a queue move leaves behind when the target
      queue's consumers were never started: the rows are pending and due,
      and every label-keyed surface names a queue the fleet does serve.
    - **stamp_unresolved** (dispatch-invisible): the row carries a
      ``metadata.hold`` stamp — the held representation's marker — whose
      ``wf_signals`` hold is no longer ``'held'`` (delivered, abandoned,
      cancelled, or absent). The fleet's dispatch fence refuses every stamped
      row (``AND NOT metadata ? 'hold'``, the in-process claim CAS's twin),
      so nothing but the leader's ``wf_hold_stamp_reconcile`` arm can clear
      the stamp; until it does the row is ``pending``, due and unclaimable.
      A LIVE hold is excluded (the row legitimately rests in the held
      representation).
    - **workflow_root_missing** (claim-fenced): a workflow node whose
      run's own ``__flow__`` root row is gone. No claim fence admits the
      row, because its body resolves from the root's workflow stamp;
      what cannot progress is the RUN — every remaining node of a root
      -less flow is stranded work. This is control-plane data corruption
      (restore the exact missing root, or quarantine the orphaned rows
      and recreate the run — see the runbook); actor registration and
      queue moves do not repair it. Root-missing takes PRECEDENCE for a
      row that also carries a dispatch-invisible condition; among the
      dispatch-invisible legs the routing conditions keep precedence and
      the dead stamp is the residual shape (a row that is otherwise
      ROUTABLE — config row present, a live worker on its routing queue —
      which the fence alone makes invisible). One row owns one reason,
      never a double count.

    The unserved-queue predicate is fleet-wide by construction: the
    ``workers`` table carries every registered worker's subscription, and
    a worker row counts as serving only while its ``last_seen_at`` is
    inside the liveness window, so a fleet-wide restart does not read as
    stranded once the restarting workers re-register, while a queue whose
    every subscriber has gone quiet reads unserved immediately instead of
    hiding behind a dead row until the stale-worker sweep prunes it.

    Off the hot dispatch path, runs every 60 s when this worker is leader.
    """
    # The statement is taskq.insights' shared stranded-jobs read: the same
    # statement doctor answers with on demand, so the tick's gauge, its
    # per-shape warnings and the report can never describe one fleet
    # differently. Its per-shape predicates, precedence and the routing
    # discriminator are documented there.

    # actor -> (last warned count, monotonic timestamp of that warning).
    # not a plain set: a set that is only ever added to means the first tick
    # logs once per actor and every later tick for the life of the process is
    # silent, so a condition that starts small and grows unboundedly looks
    # identical to one that resolved itself.
    warned: dict[str, tuple[int, float]] = {}
    schema = ctx.deps.settings.schema_name
    if not _IDENT_RE.match(schema):
        # Why error, not warning: this returns, permanently disabling the
        # detector for the process lifetime while the worker keeps running
        # normally. That is a silent loss of a safety net, not a skipped tick.
        log.error(
            "stranded-jobs-detector-disabled",
            kind="stranded_jobs_detector_disabled",
            schema=schema,
            reason="schema name failed identifier validation",
        )
        return
    liveness_secs = ctx.deps.settings.admin_worker_liveness_seconds

    while not shutdown.is_set():
        ctx.deps.liveness.tick(
            "leader.stranded_jobs", period=ctx.deps.settings.stranded_jobs_interval
        )
        await _sleep_interruptible(shutdown, ctx.deps.settings.stranded_jobs_interval)
        # Refresh after the sleep so the read's deadline and its cancellation
        # unwind start from age zero instead of stacking onto the sleep: the
        # stamp-to-stamp gap the detector sees is then bounded by
        # deadline + unwind, the arithmetic WorkerSettings.cancellation_unwind_bound
        # reserves inside the staleness budget.
        ctx.deps.liveness.tick(
            "leader.stranded_jobs", period=ctx.deps.settings.stranded_jobs_interval
        )
        if not ctx.deps.leading() or _retention_stopping(ctx, shutdown):
            continue
        demotion_count = _demotion_count(ctx.deps)
        unwind_bound = ctx.deps.settings.cancellation_unwind_bound(
            deadline=ctx.deps.settings.dispatcher_command_timeout,
            period=ctx.deps.settings.stranded_jobs_interval,
        )
        try:
            # The worker pool deliberately carries no command_timeout (the
            # admission acquire contract), so the read's own deadline is
            # this explicit wrapper: it bounds both the checkout and the
            # materialized stranded-jobs query, including on pool doubles
            # that model no command timeout. The outer scope bounds the
            # cancellation unwind the inner one awaits after expiry
            # (asyncpg's pool release), so the read phase cannot outlive
            # the staleness budget; the shielded release finishes in the
            # background with no connection leak.
            async with asyncio.timeout(ctx.deps.settings.dispatcher_command_timeout + unwind_bound):
                async with asyncio.timeout(ctx.deps.settings.dispatcher_command_timeout):
                    async with ctx.deps.worker_pool.acquire(
                        timeout=ctx.deps.settings.dispatcher_command_timeout
                    ) as conn:
                        stranded_rows = await fetch_stranded_jobs(
                            conn,
                            schema=schema,
                            worker_liveness_seconds=liveness_secs,
                            workflows_enabled=ctx.deps.settings.workflows_enabled,
                        )
        except Exception as exc:
            if _same_leadership_term(ctx, demotion_count):
                update_stranded_jobs_cache({})
            # error_class/error_message (not the shared helper's error=repr(exc))
            # and the stranded-jobs-query-failed name are a documented log
            # contract (docs/guides/upgrading/breaking-changes.md,
            # "Sub-enqueue failure events carry error_class and error_message"),
            # preserved here even though
            # the read-failed-detector shape is otherwise shared.
            record_sweep_timeout("stranded_jobs")
            log.warning(
                "stranded-jobs-query-failed",
                kind="stranded_jobs_query_failed",
                worker_id=str(ctx.worker_id),
                error_class=type(exc).__name__,
                error_message=str(exc),
            )
            continue
        current: dict[str, int] = {}
        # actor -> the stranded read's own record, the per-shape facts each
        # warning event reports (the shared statement's typed row, so the
        # tick's events and doctor's report read one shape).
        shapes: dict[str, StrandedActorJobs] = {}
        # (actor, reason) -> rows: the gauge's own shape, so a series says
        # which condition held.
        by_reason: dict[tuple[str, StrandedReason], int] = {}
        for entry in stranded_rows:
            actor = entry.actor
            current[actor] = entry.total
            shapes[actor] = entry
            if entry.no_actor_config:
                by_reason[(actor, "no_actor_config")] = entry.no_actor_config
            if entry.unserved_queue:
                by_reason[(actor, "unserved_queue")] = entry.unserved_queue
            if entry.workflow_root_missing:
                by_reason[(actor, "workflow_root_missing")] = entry.workflow_root_missing
            if entry.stamp_unresolved:
                by_reason[(actor, "stamp_unresolved")] = entry.stamp_unresolved

        # Always publish the gauge, including the empty case: an operator needs
        # to see the condition persist, grow, and clear. A log line at onset
        # cannot express any of that. A read that outlived its leadership term
        # must not refill the cache demotion cleared.
        if _can_publish(ctx, demotion_count, shutdown=shutdown):
            update_stranded_jobs_cache(by_reason)

        now = time.monotonic()
        for actor, cnt in current.items():
            previous = warned.get(actor)
            if previous is None:
                should_warn = True
            else:
                last_count, last_time = previous
                # Re-warn when the backlog grows, or on a slow cadence so a
                # steady-state stall is not invisible in logs forever.
                should_warn = cnt > last_count or (now - last_time) >= _STRANDED_REWARN_SECS
            if should_warn:
                warned[actor] = (cnt, now)
                shape = shapes[actor]
                if shape.no_actor_config:
                    log.warning(
                        "stranded-jobs-no-actor-config",
                        kind="stranded_jobs_no_actor_config",
                        actor=actor,
                        pending_count=shape.no_actor_config,
                        first_seen=previous is None,
                    )
                if shape.unserved_queue:
                    # Why its own event (not the no-actor-config one): the
                    # remediation is different, subscribe a worker to the
                    # queue or re-route the enqueue, and the queue names are
                    # the actionable payload for it.
                    log.warning(
                        "stranded-jobs-unserved-queue",
                        kind="stranded_jobs_unserved_queue",
                        actor=actor,
                        pending_count=shape.unserved_queue,
                        queues=list(shape.unserved_queues),
                        first_seen=previous is None,
                    )
                if shape.workflow_root_missing:
                    # Why its own event: the remediation is control-plane
                    # recovery (restore the missing root, or quarantine the
                    # orphans and recreate the run — the runbook's plan),
                    # never actor registration or a queue move. The bounded
                    # flow-id detail (at most 10, lexicographic — the SQL's
                    # own slice) names the affected runs; the ids are log
                    # detail, never metric labels.
                    log.warning(
                        "stranded-jobs-workflow-root-missing",
                        kind="stranded_jobs_workflow_root_missing",
                        actor=actor,
                        pending_count=shape.workflow_root_missing,
                        flow_ids=list(shape.root_missing_flow_ids),
                        first_seen=previous is None,
                    )
                if shape.stamp_unresolved:
                    # Why its own event: the repair is the leader's
                    # hold-stamp reconcile arm (`wf_hold_stamp_reconcile`),
                    # not actor registration or a queue move. The bounded
                    # flow-id detail names the wedged runs so an operator can
                    # correlate them with the heal's own
                    # `wf-hold-stamp-reclaimed` event.
                    log.warning(
                        "stranded-jobs-stamp-unresolved",
                        kind="stranded_jobs_stamp_unresolved",
                        actor=actor,
                        pending_count=shape.stamp_unresolved,
                        flow_ids=list(shape.stamp_unresolved_flow_ids),
                        first_seen=previous is None,
                    )

        # Drop actors that recovered, so a recurrence warns again instead of
        # being suppressed for the life of the process.
        for actor in list(warned):
            if actor not in current:
                del warned[actor]
                log.info(
                    "stranded-jobs-cleared",
                    kind="stranded_jobs_cleared",
                    actor=actor,
                )


def _rate_limit_kind(prim: object) -> str:
    """The ``kind`` label for a rate-limit primitive, the admin page's own
    derivation (``web/admin/ops.py``'s ``rate_limits_page``): a
    ``TokenBucket`` is ``token_bucket``; a primitive exposing
    ``style``/``limit``/``window`` (``SlidingWindow`` and any future
    sibling) is ``sliding_window_<style>`` with style bounded to
    ``log``/``gcra``. Bounded by construction — the derivation is a
    closed enum, never caller text — and shared with the page so the
    gauge's kind values and the page's rows cannot drift.
    """
    from taskq.ratelimit.token_bucket import TokenBucket

    if isinstance(prim, TokenBucket):
        return "token_bucket"
    style = getattr(prim, "style", None)
    if style is not None:
        return f"sliding_window_{style}"
    return "unknown"


def _bucket_tokens_by_kind(
    rl: "RateLimitRegistry",
    states: Mapping[str, "RateLimitState"],
) -> dict[tuple[str, str], float]:
    """Partition peeked bucket states into the gauge's (bucket, kind) series.

    Statically-registered buckets (``is_keyed_rate_limit(name)`` False —
    the operator's own ``register`` calls, bounded by the code the user
    ships) keep a named series. Keyed-materialised buckets
    (``base_name:key``, caller-controlled cardinality) are summed PER
    KIND onto one ``('_other_', kind)`` aggregate — the
    ``taskq.ratelimit.reclaim_pending`` precedent: keyed values never
    become labels. The state's own remaining budget is
    ``tokens_remaining`` for a token bucket and ``remaining`` for a
    sliding window, the two fields the peek contract populates.
    """
    series: dict[tuple[str, str], float] = {}
    keyed_totals: dict[str, float] = {}
    for name, state in states.items():
        prim = rl.get_rate_limit(name)
        kind = _rate_limit_kind(prim)
        value = float(state.tokens_remaining if kind == "token_bucket" else state.remaining)
        if rl.is_keyed_rate_limit(name):
            keyed_totals[kind] = keyed_totals.get(kind, 0.0) + value
        else:
            series[(name, kind)] = value
    for kind, total in keyed_totals.items():
        series[("_other_", kind)] = total
    return series


async def _ratelimit_buckets_loop(ctx: SweepContext, shutdown: asyncio.Event) -> None:
    """Sample every registered rate-limit bucket's live token state every
    ``reservation_slots_interval`` on the leader.

    Reuses the admin page's own peek (``RateLimitRegistry.peek_all`` —
    the exact call ``web/admin/ops.py``'s rate-limits page renders from),
    so the scrape and the page can never disagree about what a bucket's
    level is. Before this loop that state was page-render-only: a bucket
    parked at zero tokens was invisible in metrics, its denial rate the
    only trace. Static buckets get named series; keyed buckets are
    aggregated per kind under ``_other_`` (``_bucket_tokens_by_kind``).
    The whole pass is bounded by ``dispatcher_command_timeout`` (the
    loop's convention for every backend wait): a black-holed broker
    degrades the tick into a counted sampler failure
    (``_sampler_read_failed``) instead of parking the leader.

    Non-leader processes run no peek and clear nothing: the series is
    simply absent (the leader-observable pattern — a demoted pod's
    frozen series would claim authority over buckets it no longer
    samples; ``_demote`` clears the cache on the way down).
    """
    rl = ctx.rate_limit_registry if ctx.rate_limit_registry is not None else rl_registry
    clock = SystemClock()
    while not shutdown.is_set():
        ctx.deps.liveness.tick(
            "leader.ratelimit_buckets", period=ctx.deps.settings.reservation_slots_interval
        )
        if ctx.deps.leading() and not _retention_stopping(ctx, shutdown) and rl.rate_limits:
            demotion_count = _demotion_count(ctx.deps)
            try:
                states = await rl.peek_all(
                    redis_client=ctx.deps.redis_client,
                    pg_pool=ctx.deps.dispatcher_pool,
                    clock=clock,
                    settings=ctx.deps.settings,
                    # The same bound every other backend wait in the
                    # sweep loops takes (dispatcher_command_timeout);
                    # peek_all raises TimeoutError through it.
                    timeout=ctx.deps.settings.dispatcher_command_timeout,
                )
                if _can_publish(ctx, demotion_count, shutdown=shutdown):
                    update_ratelimit_bucket_tokens_cache(_bucket_tokens_by_kind(rl, states))
            except Exception as exc:
                if _same_leadership_term(ctx, demotion_count):
                    update_ratelimit_bucket_tokens_cache({})
                _sampler_read_failed(
                    ctx, "ratelimit_buckets", "ratelimit-buckets-sampling-failed", exc
                )
        await _sleep_interruptible(shutdown, ctx.deps.settings.reservation_slots_interval)
