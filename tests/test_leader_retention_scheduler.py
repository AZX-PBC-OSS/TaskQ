"""Unit tests for daily and sub-daily retention scheduling and failover catch-up.

Covers follower parking, demotion-interruptible leader sleep, demote-then-reelect
fencing, failover-window catch-up across both same-pod flaps and cross-pod
promotions, real ``MaintenanceLeader._assume_leadership`` timing seams,
midnight rollover date stamping, retry-debt horizon expiry, and waiter reaping.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

import pytest
import structlog.testing

import taskq.worker._leader_shared as leader_shared_mod
import taskq.worker._leader_sweeps as sweeps_mod
import taskq.worker.leader as leader_mod
from taskq._ids import new_uuid
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.cron import CronScheduleSpec
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import LeaderTerm, WorkerDeps
from taskq.worker.leader import LeaderElection, MaintenanceLeader
from tests._leader_sweep_fixtures import (
    FakeConn,
    FakePool,
    RetentionLoopObserver,
    VirtualUtcClock,
    _FakeConnForPrune,
    _FakeRecord,
    _HookedRetentionBatchConn,
    _is_prune_candidate_sql,
    _leader_term,
    _lock_attempts,
    _worker_settings,
    install_virtual_retention_clock,
    record_guard_ok_instants,
)

_SCHEDULER_KINDS = [
    pytest.param("prune", id="prune"),
    pytest.param("archive_expiry", id="archive-expiry"),
]


def _scheduler_event_name(kind: str, suffix: str) -> str:
    prefix = "prune" if kind == "prune" else "archive-expiry"
    return f"{prefix}-{suffix}"


def _scheduler_settings(
    *,
    sweep_interval: float = 30.0,
    leader_lease: float = 40.0,
    heartbeat_interval: float = 10.0,
    dispatcher_command_timeout: float = 5.0,
    reload_factory_timeout: float = 30.0,
    pg_connect_timeout: float = 10.0,
) -> WorkerSettings:
    return _worker_settings(
        HEARTBEAT_INTERVAL=str(heartbeat_interval),
        LEADER_LEASE=str(leader_lease),
        DISPATCHER_COMMAND_TIMEOUT=str(dispatcher_command_timeout),
        RELOAD_FACTORY_TIMEOUT=str(reload_factory_timeout),
        PG_CONNECT_TIMEOUT=str(pg_connect_timeout),
        SWEEP_INTERVAL=str(sweep_interval),
        HEARTBEAT_COMMAND_TIMEOUT="0.1",
        LOCK_LEASE="60.0",
        WATCHDOG_LOOP_LAG_BUDGET="1.2",
        WATCHDOG_LOOP_LAG_WARN_BUDGET="0.5",
        WATCHDOG_CHECK_INTERVAL="0.25",
        MAX_HEARTBEAT_FAILURES="3",
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
    )


def _scheduler_rig(
    kind: str,
    *,
    cron_expr: str = "0 3 * * *",
    is_leader: bool = False,
    sweep_interval: float = 30.0,
    conn: _FakeConnForPrune | None = None,
    leader_conn: FakeConn | None = None,
    leader_conn_factory: Callable[[], Awaitable[Any]] | None = None,
    cron_specs: Sequence[CronScheduleSpec] | None = None,
) -> tuple[MaintenanceLeader, WorkerDeps, _FakeConnForPrune, FakePool, UUID]:
    settings = _scheduler_settings(sweep_interval=sweep_interval)
    if kind == "prune":
        settings.prune_cron_expr = cron_expr
        settings.prune_schedule_utc = "03:00"
    else:
        settings.archive_expiry_cron_expr = cron_expr
        settings.archive_expiry_schedule_utc = "03:00"
    fake_conn = conn or _CompletionConn(kind)
    pool = FakePool(conn=fake_conn)
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # pyright: ignore[reportArgumentType]  # Why: pool double stands in for asyncpg.Pool at the loop's only pool touchpoint.
        heartbeat_pool=pool,  # pyright: ignore[reportArgumentType]  # Why: same stand-in.
        worker_pool=pool,  # pyright: ignore[reportArgumentType]  # Why: same stand-in.
        notify_conn=None,
        leader_conn=leader_conn or FakeConn(fetchval_result=True),  # pyright: ignore[reportArgumentType]  # Why: FakeConn is a drop-in for asyncpg.Connection in unit tests.
        leader_conn_factory=leader_conn_factory,
    )
    if is_leader:
        deps.is_leader.set()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    worker_id = new_uuid()
    leader = MaintenanceLeader(deps, worker_id, backend, clock=clock, cron_specs=cron_specs)
    return leader, deps, fake_conn, pool, worker_id


def _retention_loop_for(
    leader: MaintenanceLeader, kind: str
) -> Callable[[asyncio.Event], Awaitable[None]]:
    if kind == "prune":
        return leader._prune_loop  # pyright: ignore[reportPrivateUsage]  # Why: drive the production loop method directly in unit tests.
    return leader._archive_expiry_loop  # pyright: ignore[reportPrivateUsage]  # Why: drive the production loop method directly in unit tests.


async def _stop_retention_tasks(shutdown: asyncio.Event, *tasks: asyncio.Task[None]) -> None:
    shutdown.set()
    await asyncio.wait_for(asyncio.gather(*tasks), timeout=2.0)


async def _let_waiters_register() -> None:
    """Let Event.wait child tasks enter their wait before a set/clear race."""
    for _ in range(5):
        await asyncio.sleep(0)


class _CompletionConn(_FakeConnForPrune):
    """Answers one bounded sweep batch on every attempt so each completed
    cycle emits its completion event."""

    def __init__(self, kind: str) -> None:
        super().__init__(batch_rows=[], fetchval_result=True, actor_config_rows=[])
        self._kind = kind

    def _next_scripted_batch(self) -> list[_FakeRecord]:
        if self._kind == "archive_expiry":
            return [_FakeRecord({"status": "succeeded", "cnt": 1})]
        return [_FakeRecord({"actor": "a", "status": "succeeded", "cnt": 1})]


class _DailyCompletionConn(_CompletionConn):
    """Advances the virtual clock one day after the first advisory-lock attempt
    so a daily cron fires on two consecutive days."""

    def __init__(self, kind: str, clock: VirtualUtcClock) -> None:
        super().__init__(kind)
        self._clock = clock
        self._advanced = False

    async def fetchval(self, sql: str, *args: object) -> object:
        result = await super().fetchval(sql, *args)
        if "pg_try_advisory_lock" in sql and not self._advanced:
            self._advanced = True
            self._clock.advance(timedelta(days=1).total_seconds())
        return result


class _FailFirstLockConn(_CompletionConn):
    """Reports advisory-lock contention on the first attempt, then acquires."""

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self._attempts = 0

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            self._attempts += 1
            self.fetchval_calls.append((sql, args))
            return self._attempts > 1
        return await super().fetchval(sql, *args)


class _DemoteOnFirstLockConn(_CompletionConn):
    """Demotes the pod when the first advisory lock is acquired."""

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.on_first_lock: Callable[[], None] | None = None
        self._demoted = False

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            self.fetchval_calls.append((sql, args))
            if not self._demoted and self.on_first_lock is not None:
                self._demoted = True
                self.on_first_lock()
            return True
        return await super().fetchval(sql, *args)


class _FailOnceAtMidnightConn(_CompletionConn):
    """Fails the first sweep batch once, after rolling the clock past midnight."""

    def __init__(self, kind: str, clock: VirtualUtcClock) -> None:
        super().__init__(kind)
        self._clock = clock
        self._failed = False

    async def fetch(self, sql: str, *args: object) -> list[Any]:
        should_fail = (
            "expired" in sql if self._kind == "archive_expiry" else _is_prune_candidate_sql(sql)
        )
        if should_fail and not self._failed:
            self._failed = True
            self._clock.set(datetime(2026, 1, 3, 0, 0, 10, tzinfo=UTC))
            raise RuntimeError("retry crosses UTC midnight")
        return await super().fetch(sql, *args)


class _DemoteAndReelectInsideDrainConn(_HookedRetentionBatchConn):
    """A contended catch-up lock, then a demote-then-reelect cut and retry.

    The first lock refusal seeds retry debt. Two full batches follow, then
    the demote-and-reelect seam fires inside the third awaited batch-fetch
    whose empty result ends that attempt's drain (the prune drain walks one
    window per terminal status, so every remaining status's window is
    scripted empty too). One partial batch lets the next retry complete.
    """

    def __init__(self, kind: str, *, batch_size: int, demote_reelect: Callable[[], None]) -> None:
        super().__init__(kind, batch_size=batch_size, on_batch=lambda _n: None)
        if kind == "archive_expiry":
            full = _FakeRecord({"status": "succeeded", "cnt": batch_size})
            partial = _FakeRecord({"status": "succeeded", "cnt": batch_size - 1})
            batch_rows: list[list[_FakeRecord]] = [[full], [full], [], [partial]]
        else:
            full = _FakeRecord({"actor": "a", "status": "succeeded", "cnt": batch_size})
            partial = _FakeRecord({"actor": "a", "status": "succeeded", "cnt": batch_size - 1})
            batch_rows = [[full], [full], []]
            batch_rows += [[] for _ in range(len(TERMINAL_STATUSES) - 1)]
            batch_rows.append([partial])
        self._batch_rows = batch_rows
        self._batch_index = 0
        self._demote_reelect = demote_reelect
        self._flipped = False
        self.batches = 0

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql and _lock_attempts(self) == 0:
            self.fetchval_calls.append((sql, args))
            return False
        return await super().fetchval(sql, *args)

    def _next_scripted_batch(self) -> list[_FakeRecord]:
        self.batches += 1
        if not self._flipped and self.batches == 3:
            self._flipped = True
            self._demote_reelect()
        # The pops come from the base double's scripted sequence, not the
        # hook layer's always-full answer.
        return _FakeConnForPrune._next_scripted_batch(self)


class _FailFirstBatchConn(_FakeConnForPrune):
    """Fails the first sweep batch once, moving the virtual clock past the
    daily fire so the backoff retry (not tomorrow's cron) governs the next
    wake; the retry then answers one partial batch and completes the day."""

    def __init__(self, kind: str, clock: VirtualUtcClock, *, past_fire: datetime) -> None:
        partial = (
            _FakeRecord({"status": "succeeded", "cnt": 9})
            if kind == "archive_expiry"
            else _FakeRecord({"actor": "a", "status": "succeeded", "cnt": 9})
        )
        super().__init__(batch_rows=[[partial]], fetchval_result=True, actor_config_rows=[])
        self._kind = kind
        self._clock = clock
        self._past_fire = past_fire
        self._failed = False

    async def fetch(self, sql: str, *args: object) -> list[Any]:
        should_fail = (
            "expired" in sql if self._kind == "archive_expiry" else _is_prune_candidate_sql(sql)
        )
        if should_fail and not self._failed:
            self._failed = True
            self._clock.set(self._past_fire)
            raise RuntimeError("sweep batch failed")
        return await super().fetch(sql, *args)


def test_failover_window_derives_from_leader_promotion_bounds() -> None:
    """The derived catch-up window bounds lease lapse, election poll, both
    dispatcher-bounded round trips, both sequential dedicated conn opens, and
    the observed pre-promotion recovery duration."""
    default_settings = _scheduler_settings()
    default_pool = FakePool()
    default_deps = WorkerDeps(
        settings=default_settings,
        dispatcher_pool=default_pool,  # pyright: ignore[reportArgumentType]
        heartbeat_pool=default_pool,  # pyright: ignore[reportArgumentType]
        worker_pool=default_pool,  # pyright: ignore[reportArgumentType]
        notify_conn=None,
        leader_conn=FakeConn(),  # pyright: ignore[reportArgumentType]
    )
    ctx = SweepContext(
        deps=default_deps,
        backend=InMemoryBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC))),
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )
    assert sweeps_mod._leader_failover_window_secs(ctx) == 120.0  # pyright: ignore[reportPrivateUsage]
    default_deps.leader_term = LeaderTerm(
        elected_at=datetime(2026, 1, 2, 3, 0, tzinfo=UTC),
        trusted_until=0.0,
        takeover_recovery_secs=20.0,
    )
    assert sweeps_mod._leader_failover_window_secs(ctx) == 140.0  # pyright: ignore[reportPrivateUsage]
    default_deps.stop_leading()
    assert default_deps.leader_term is None

    dsn_dominant = _scheduler_settings(
        leader_lease=20.0,
        heartbeat_interval=10.0,
        dispatcher_command_timeout=4.0,
        reload_factory_timeout=5.0,
        pg_connect_timeout=15.0,
    )
    default_deps.settings = dsn_dominant
    # resolved_leader_lease floors at 4 * heartbeat_interval = 40.0;
    # dedicated open uses max(reload_factory_timeout=5.0, pg_connect_timeout=15.0).
    assert sweeps_mod._leader_failover_window_secs(ctx) == 40.0 + 10.0 + 8.0 + 30.0  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_retention_follower_is_silent_across_daily_leader_cycles(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    RetentionLoopObserver(monkeypatch)

    leader_conn = _DailyCompletionConn(kind, clock)
    leader, _leader_deps, _lconn, _lpool, _lwid = _scheduler_rig(
        kind, is_leader=True, conn=leader_conn
    )
    follower, follower_deps, follower_conn, follower_pool, _fwid = _scheduler_rig(
        kind, is_leader=False
    )
    completed_event = _scheduler_event_name(kind, "completed")
    missed_event = _scheduler_event_name(kind, "fire-missed-leaderless")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        tasks = [
            asyncio.create_task(_retention_loop_for(leader, kind)(shutdown)),
            asyncio.create_task(_retention_loop_for(follower, kind)(shutdown)),
        ]
        try:
            await wait_for_condition(
                lambda: sum(1 for e in captured if e.get("event") == completed_event) >= 2,
                description="the leader must complete two daily retention cycles",
                timeout=5.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, *tasks)

    assert follower_pool.acquire_count == 0
    assert _lock_attempts(follower_conn) == 0
    assert follower_deps.liveness.ages() == {}
    assert not any(e.get("event") == missed_event for e in captured)
    assert _lock_attempts(leader_conn) >= 2, "fixture fidelity: the leader ran two cycles"


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_retention_follower_is_silent_across_sub_daily_leader_cycles(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    RetentionLoopObserver(monkeypatch)

    leader, _leader_deps, leader_conn, _lpool, _lwid = _scheduler_rig(
        kind, cron_expr="*/5 * * * *", is_leader=True, sweep_interval=0.01
    )
    follower, follower_deps, follower_conn, follower_pool, _fwid = _scheduler_rig(
        kind, cron_expr="*/5 * * * *", is_leader=False, sweep_interval=0.01
    )
    completed_event = _scheduler_event_name(kind, "completed")
    missed_event = _scheduler_event_name(kind, "fire-missed-leaderless")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        tasks = [
            asyncio.create_task(_retention_loop_for(leader, kind)(shutdown)),
            asyncio.create_task(_retention_loop_for(follower, kind)(shutdown)),
        ]
        try:
            await wait_for_condition(
                lambda: sum(1 for e in captured if e.get("event") == completed_event) >= 2,
                description="the leader must complete two sub-daily retention cycles",
                timeout=5.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, *tasks)

    assert follower_pool.acquire_count == 0
    assert _lock_attempts(follower_conn) == 0
    assert follower_deps.liveness.ages() == {}
    assert not any(e.get("event") == missed_event for e in captured)
    assert _lock_attempts(leader_conn) >= 2


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_retention_follower_never_evaluates_cron(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    real_croniter = sweeps_mod.cr.croniter
    cron_calls: list[str] = []

    def observe_croniter(expr: str, start_time: datetime) -> Any:
        cron_calls.append(expr)
        return real_croniter(expr, start_time)

    monkeypatch.setattr(sweeps_mod.cr, "croniter", observe_croniter)
    leader, _deps, conn, pool, _wid = _scheduler_rig(kind, is_leader=False)
    shutdown = asyncio.Event()

    task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
    try:
        await observer.wait_park_calls(1)
        await _let_waiters_register()

        assert cron_calls == []
        assert pool.acquire_count == 0
        assert _lock_attempts(conn) == 0
    finally:
        await _stop_retention_tasks(shutdown, task)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_demoted_leader_wakes_immediately_and_parks(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=True)
    missed_event = _scheduler_event_name(kind, "fire-missed-leaderless")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_sleep_calls(1)
            await _let_waiters_register()

            deps.stop_leading()
            await observer.wait_park_calls(1)
            assert not task.done()
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) == 0
    assert not any(e.get("event") == missed_event for e in captured)
    assert not any(e.get("event") == _scheduler_event_name(kind, "fire-catchup") for e in captured)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_demote_and_reelect_mid_sleep_never_runs_an_early_sweep(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=True)
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_sleep_calls(1)
            await _let_waiters_register()

            deps.stop_leading()
            deps.lead(_leader_term())
            await observer.wait_sleep_calls(2)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) == 0
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert not any(e.get("event") == _scheduler_event_name(kind, "fire-catchup") for e in captured)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_short_leadership_flap_with_park_across_fire_catches_up_immediately(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """A leader that loses leadership right before a daily fire, parks, and
    re-elects inside the failover window catches up immediately instead of
    deferring 24 hours."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 57, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, worker_id = _scheduler_rig(kind, is_leader=True)
    shutdown = asyncio.Event()
    catchup_event = _scheduler_event_name(kind, "fire-catchup")
    missed_event = _scheduler_event_name(kind, "fire-missed-leaderless")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_sleep_calls(1)
            await _let_waiters_register()

            clock.set(datetime(2026, 1, 2, 2, 59, 59, tzinfo=UTC))
            deps.stop_leading()
            await observer.wait_park_calls(1)

            clock.set(datetime(2026, 1, 2, 3, 0, 5, tzinfo=UTC))
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: _lock_attempts(conn) > 0,
                description="a parked leadership flap across the daily fire must catch up",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert len(observer.park_calls) == 1
    assert not any(e.get("event") == missed_event for e in captured)
    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert len(catchups) == 1
    assert catchups[0]["kind"] == kind
    assert catchups[0]["worker_id"] == str(worker_id)
    assert catchups[0]["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    assert catchups[0]["delay_secs"] == 5.0


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_demote_and_reelect_across_fire_catches_up_without_parking(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=True)
    shutdown = asyncio.Event()
    catchup_event = _scheduler_event_name(kind, "fire-catchup")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_sleep_calls(1)
            await _let_waiters_register()

            clock.set(datetime(2026, 1, 2, 3, 0, 5, tzinfo=UTC))
            deps.stop_leading()
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: _lock_attempts(conn) > 0,
                description="a same-turn re-election must catch up its armed daily fire",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert observer.park_calls == []
    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert len(catchups) == 1
    assert catchups[0]["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    assert catchups[0]["delay_secs"] == 5.0


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_demote_and_reelect_after_failover_window_defers_to_next_fire(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=True)
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_sleep_calls(1)
            await _let_waiters_register()

            clock.set(datetime(2026, 1, 2, 3, 2, 1, tzinfo=UTC))
            deps.stop_leading()
            deps.lead(_leader_term())
            await observer.wait_sleep_calls(2)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert observer.park_calls == []
    assert _lock_attempts(conn) == 0
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert not any(e.get("event") == _scheduler_event_name(kind, "fire-catchup") for e in captured)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
@pytest.mark.parametrize(
    "promotion_time", ["03:00:00", "03:00:45", "03:01:25", "03:01:55", "03:02:00"]
)
async def test_cross_pod_promotion_inside_failover_window_catches_up(
    monkeypatch: pytest.MonkeyPatch, kind: str, promotion_time: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, worker_id = _scheduler_rig(kind, is_leader=False)
    shutdown = asyncio.Event()
    catchup_event = _scheduler_event_name(kind, "fire-catchup")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.set(datetime.fromisoformat(f"2026-01-02T{promotion_time}+00:00"))
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: _lock_attempts(conn) > 0,
                description="an inside-window promotion must catch up the daily fire",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert len(catchups) == 1
    assert catchups[0]["kind"] == kind
    assert catchups[0]["worker_id"] == str(worker_id)
    assert catchups[0]["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    expected_delay = {
        "03:00:00": 0.0,
        "03:00:45": 45.0,
        "03:01:25": 85.0,
        "03:01:55": 115.0,
        "03:02:00": 120.0,
    }[promotion_time]
    assert catchups[0]["delay_secs"] == expected_delay
    assert not any(
        e.get("event") == _scheduler_event_name(kind, "fire-missed-leaderless") for e in captured
    )


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
@pytest.mark.parametrize("promotion_time", ["03:02:01", "14:00:00"])
async def test_promotion_outside_failover_window_waits_for_next_fire(
    monkeypatch: pytest.MonkeyPatch, kind: str, promotion_time: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=False)
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.set(datetime.fromisoformat(f"2026-01-02T{promotion_time}+00:00"))
            deps.lead(_leader_term())
            await observer.wait_sleep_calls(1)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) == 0
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert observer.sleep_calls[-1][1] is None
    assert not any(e.get("event") == _scheduler_event_name(kind, "fire-catchup") for e in captured)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_slow_sequential_dedicated_conn_opens_during_assume_catch_up_inside_window(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Real ``MaintenanceLeader._assume_leadership`` opens ``leader_monitor_conn``
    and ``cron_conn`` sequentially before calling ``deps.lead(term)``. A slow
    but valid promotion whose sequential opens push completion past 85 s while
    staying within ``trusted_until`` and the 120 s bound must still catch up
    the missed daily fire."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    factory_opens = 0

    async def slow_dedicated_factory() -> FakeConn:
        nonlocal factory_opens
        factory_opens += 1
        # Two sequential dedicated opens (17 s each) keep the assume under
        # resolved_leader_lease - 1 s (39 s) while pushing promotion to 88 s.
        clock.advance(17.0)
        return FakeConn(fetchval_result=True)

    leader, deps, conn, _pool, worker_id = _scheduler_rig(
        kind,
        is_leader=False,
        leader_conn=FakeConn(fetchval_result=True),
        leader_conn_factory=slow_dedicated_factory,
    )
    completed_event = _scheduler_event_name(kind, "completed")
    catchup_event = _scheduler_event_name(kind, "fire-catchup")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)

            # Lease lapse (40 s) + follower election tick (10 s) + elect (4 s) = 54 s.
            clock.set(datetime(2026, 1, 2, 3, 0, 54, tzinfo=UTC))
            election = LeaderElection(
                elected_at=clock(),
                transition="took_over",
                previous_worker_id=new_uuid(),
            )
            assumed = await leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real sequential dedicated-conn assume seam into the parked retention loop.
                election,
                attempt_started=asyncio.get_running_loop().time(),
            )
            assert assumed is True
            assert factory_opens == 2
            assert deps.leading() is True

            await wait_for_condition(
                lambda: any(e.get("event") == completed_event for e in captured),
                description="slow sequential assume opens past 85 s must still catch up inside 120 s",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert len(catchups) == 1
    assert catchups[0]["worker_id"] == str(worker_id)
    assert catchups[0]["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    assert catchups[0]["delay_secs"] == 88.0
    assert _lock_attempts(conn) >= 1


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_takeover_recovery_delay_extends_failover_catchup_window(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Pre-promotion cron recovery is part of failover time: a valid slow
    multi-spec pass must not push promotion past the retention catch-up window
    and defer the missed daily run until the next day."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    specs = [
        CronScheduleSpec(
            actor=f"recovery_actor_{index}",
            name="hourly",
            cron_expr="0 * * * *",
            timezone="UTC",
        )
        for index in range(14)
    ]

    async def fast_dedicated_factory() -> FakeConn:
        clock.advance(1.0)
        return FakeConn(fetchval_result=True)

    async def slow_recovery(*_args: object, **_kwargs: object) -> int:
        # Fourteen dispatcher-bounded specs may legally spend 20s here.
        monotonic[0] += 20.0
        clock.advance(20.0)
        return 0

    monkeypatch.setattr(leader_mod, "revert_stale_auto_disables", slow_recovery)
    leader, deps, conn, _pool, worker_id = _scheduler_rig(
        kind,
        is_leader=False,
        leader_conn=FakeConn(fetchval_result=True),
        leader_conn_factory=fast_dedicated_factory,
        cron_specs=specs,
    )
    completed_event = _scheduler_event_name(kind, "completed")
    catchup_event = _scheduler_event_name(kind, "fire-catchup")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            # A healthy successor starts with a fresh term at 106s, after an
            # earlier pod's unassumable-lease episode consumed the old leader's
            # trust window. Its own term remains valid throughout this assume.
            clock.set(datetime(2026, 1, 2, 3, 1, 46, tzinfo=UTC))
            real_monotonic = leader_mod.time.monotonic
            monotonic = [asyncio.get_running_loop().time()]
            monkeypatch.setattr(leader_mod.time, "monotonic", lambda: monotonic[0])
            try:
                assumed = await leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]  # Why: exercise the real pre-promotion recovery seam into the parked retention loop.
                    LeaderElection(
                        elected_at=clock(),
                        transition="took_over",
                        previous_worker_id=new_uuid(),
                    ),
                    attempt_started=asyncio.get_running_loop().time(),
                )
            finally:
                monkeypatch.setattr(leader_mod.time, "monotonic", real_monotonic)
            assert assumed is True
            assert deps.leading() is True
            assert deps.leader_term is not None
            assert deps.leader_term.takeover_recovery_secs == pytest.approx(20.0)
            assert deps.leader_conn is not None
            renewed = await leader._renew_lease(  # pyright: ignore[reportPrivateUsage]  # Why: the observed recovery cost must survive the term's ordinary heartbeat renewal.
                deps.leader_conn,
                deps.leader_term,
                "renew",
            )
            assert renewed is not None
            assert renewed.takeover_recovery_secs == pytest.approx(20.0)
            deps.leader_term = renewed
            await observer.wait_sleep_calls(1)
        finally:
            await _stop_retention_tasks(shutdown, task)

    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert len(catchups) == 1, (
        "the 128s promotion (106s failed-over election + 2s dedicated opens + 20s recovery) "
        "must catch up rather than deferring to tomorrow"
    )
    assert catchups[0]["worker_id"] == str(worker_id)
    assert catchups[0]["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    assert catchups[0]["delay_secs"] == 128.0
    assert any(e.get("event") == completed_event for e in captured)
    assert _lock_attempts(conn) >= 1


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_won_but_unassumable_hand_back_failover_catches_up_inside_window(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """When a broken pod wins the row, spends its trust window, fails on its
    second sequential dedicated open, and hands the row back via
    ``_hand_back_unassumable_lease``, the healthy successor promoted past 85 s
    still catches up inside the 120 s failover window."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)

    broken_call = 0

    async def failing_dedicated_factory() -> FakeConn:
        nonlocal broken_call
        broken_call += 1
        if broken_call == 1:
            # First cycle fails after spending the initial trust window.
            clock.advance(39.0)
            raise TimeoutError("monitor factory timed out")
        if broken_call == 2:
            # Second cycle opens leader_monitor_conn slowly, then cron_conn times out.
            clock.advance(25.0)
            return FakeConn(fetchval_result=True)
        clock.advance(30.0)
        raise TimeoutError("cron factory timed out")

    broken_leader, broken_deps, _bconn, _bpool, _bwid = _scheduler_rig(
        kind,
        is_leader=False,
        leader_conn=FakeConn(fetchval_result=True, execute_result="DELETE 1"),
        leader_conn_factory=failing_dedicated_factory,
    )

    async def healthy_dedicated_factory() -> FakeConn:
        clock.advance(1.0)
        return FakeConn(fetchval_result=True)

    survivor, survivor_deps, survivor_conn, _spool, survivor_id = _scheduler_rig(
        kind,
        is_leader=False,
        leader_conn=FakeConn(fetchval_result=True),
        leader_conn_factory=healthy_dedicated_factory,
    )
    completed_event = _scheduler_event_name(kind, "completed")
    catchup_event = _scheduler_event_name(kind, "fire-catchup")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        survivor_task = asyncio.create_task(_retention_loop_for(survivor, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)

            # Broken pod wins at 03:00:00 and spends its first trust window (39 s).
            clock.set(datetime(2026, 1, 2, 3, 0, 0, tzinfo=UTC))
            now_mono = asyncio.get_running_loop().time()
            first_assumed = await broken_leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]
                LeaderElection(
                    elected_at=clock(),
                    transition="elected",
                    previous_worker_id=None,
                ),
                attempt_started=now_mono - 40.0,
            )
            assert first_assumed is False

            # Broken pod re-wins past anchor.trusted_until, spends 25 s + 30 s
            # across its two dedicated opens, then hands the row back fenced.
            broken_deps.leader_conn = FakeConn(fetchval_result=True, execute_result="DELETE 1")  # pyright: ignore[reportAttributeAccessIssue]
            second_assumed = await broken_leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]
                LeaderElection(
                    elected_at=clock(),
                    transition="re_elected",
                    previous_worker_id=broken_leader._worker_id,  # pyright: ignore[reportPrivateUsage]
                ),
                attempt_started=asyncio.get_running_loop().time(),
            )
            assert second_assumed is False
            assert any(e.get("event") == "leader-resigned-unassumable" for e in captured)

            # Healthy survivor wins on its next heartbeat tick (+10 s) and
            # completes two fast dedicated opens (+2 s) at 106 s past 03:00:00.
            clock.advance(10.0)
            survivor_assumed = await survivor._assume_leadership(  # pyright: ignore[reportPrivateUsage]
                LeaderElection(
                    elected_at=clock(),
                    transition="took_over",
                    previous_worker_id=broken_leader._worker_id,  # pyright: ignore[reportPrivateUsage]
                ),
                attempt_started=asyncio.get_running_loop().time(),
            )
            assert survivor_assumed is True
            assert survivor_deps.leading() is True

            await wait_for_condition(
                lambda: any(e.get("event") == completed_event for e in captured),
                description="survivor promoted after unassumable hand-back must catch up inside 120 s",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, survivor_task)

    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert len(catchups) == 1
    assert catchups[0]["worker_id"] == str(survivor_id)
    assert catchups[0]["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    assert catchups[0]["delay_secs"] == 106.0
    assert _lock_attempts(survivor_conn) >= 1


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_catchup_lock_contention_arms_retry_instead_of_deferring_a_day(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_CAP_SECS", 0.2)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    conn = _FailFirstLockConn(kind)
    leader, deps, _conn, _pool, _wid = _scheduler_rig(kind, is_leader=False, conn=conn)
    shutdown = asyncio.Event()
    completed_event = _scheduler_event_name(kind, "completed")
    held_event = _scheduler_event_name(kind, "skipped-advisory-lock-held")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.set(datetime(2026, 1, 2, 3, 0, 20, tzinfo=UTC))
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: any(e.get("event") == completed_event for e in captured),
                description="the catch-up retry after lock contention must complete the sweep",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) >= 2
    held_warnings = [e for e in captured if e.get("event") == held_event]
    assert len(held_warnings) == 1
    assert held_warnings[0]["retry_in_secs"] == 0.02
    events = [e.get("event") for e in captured]
    assert completed_event in events
    assert _scheduler_event_name(kind, "fire-missed-leaderless") not in events


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_retry_debt_survives_a_short_follower_stay(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    conn = _DemoteOnFirstLockConn(kind)
    leader, deps, _conn, _pool, _wid = _scheduler_rig(kind, is_leader=True, conn=conn)
    conn.on_first_lock = deps.stop_leading
    completed_event = _scheduler_event_name(kind, "completed")
    cut_event = _scheduler_event_name(kind, "drain-cut-demotion")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.advance(600.0)
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: any(e.get("event") == completed_event for e in captured),
                description="preserved retry debt must resume the unfinished day within the horizon",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [e.get("event") for e in captured]
    assert cut_event in events
    assert completed_event in events
    assert _lock_attempts(conn) >= 2


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_retry_debt_expires_past_the_follower_horizon(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    conn = _DemoteOnFirstLockConn(kind)
    leader, deps, _conn, _pool, _wid = _scheduler_rig(kind, is_leader=True, conn=conn)
    conn.on_first_lock = deps.stop_leading
    completed_event = _scheduler_event_name(kind, "completed")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.advance(2100.0)
            deps.lead(_leader_term())
            await observer.wait_sleep_calls(2)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert observer.sleep_calls[-1][1] is None
    assert _lock_attempts(conn) == 1
    assert not any(e.get("event") == completed_event for e in captured)
    assert not any(e.get("event") == _scheduler_event_name(kind, "fire-catchup") for e in captured)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_midnight_catchup_stamps_the_originating_date(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 23, 58, 50, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, cron_expr="59 23 * * *", is_leader=False)
    completed_event = _scheduler_event_name(kind, "completed")
    catchup_event = _scheduler_event_name(kind, "fire-catchup")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.set(datetime(2026, 1, 3, 0, 0, 10, tzinfo=UTC))
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: any(e.get("event") == completed_event for e in captured),
                description="the 23:59 fire caught up after midnight must complete",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(1)
            assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 23, 59, tzinfo=UTC)

            clock.set(datetime(2026, 1, 3, 23, 59, 5, tzinfo=UTC))
            deps.stop_leading()
            await observer.wait_park_calls(2)
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: sum(1 for e in captured if e.get("event") == completed_event) >= 2,
                description="the next UTC day's 23:59 fire must still run",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    catchups = [e for e in captured if e.get("event") == catchup_event]
    assert catchups[0]["scheduled_fire"] == "2026-01-02T23:59:00+00:00"
    assert catchups[0]["delay_secs"] == 70.0
    assert _lock_attempts(conn) >= 2


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_midnight_retry_stamps_the_originating_date(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_CAP_SECS", 0.2)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 23, 58, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    conn = _FailOnceAtMidnightConn(kind, clock)
    leader, deps, _conn, _pool, _wid = _scheduler_rig(
        kind, cron_expr="59 23 * * *", is_leader=True, conn=conn
    )
    completed_event = _scheduler_event_name(kind, "completed")
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await wait_for_condition(
                lambda: any(e.get("event") == completed_event for e in captured),
                description="the retry crossing midnight must complete the originating day",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(3)
            assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 23, 59, tzinfo=UTC)

            clock.set(datetime(2026, 1, 3, 23, 59, 5, tzinfo=UTC))
            deps.stop_leading()
            await observer.wait_park_calls(1)
            deps.lead(_leader_term())
            await wait_for_condition(
                lambda: sum(1 for e in captured if e.get("event") == completed_event) >= 2,
                description="the next UTC day's 23:59 fire must still run after a midnight retry",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) >= 3


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_trust_lapsed_flag_parks_without_spinning_or_sweeping(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=False)
    deps.lead(
        LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() - 1.0,
        )
    )
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            for _ in range(10):
                await asyncio.sleep(0)
            assert len(observer.park_calls) == 1
            assert not task.done()
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) == 0
    assert not any(
        e.get("event") == _scheduler_event_name(kind, "fire-missed-leaderless") for e in captured
    )


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_plain_event_leadership_flap_does_not_wake_retention_sleep(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=True)
    plain_flag = asyncio.Event()
    plain_flag.set()
    cast(Any, deps).is_leader = plain_flag
    shutdown = asyncio.Event()

    task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
    try:
        await observer.wait_sleep_calls(1)
        await _let_waiters_register()

        plain_flag.clear()
        plain_flag.set()
        for _ in range(10):
            await asyncio.sleep(0)

        assert len(observer.sleep_calls) == 1
        assert _lock_attempts(conn) == 0
    finally:
        await _stop_retention_tasks(shutdown, task)


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
@pytest.mark.parametrize("mode", ["parked-follower", "sleeping-leader"])
async def test_shutdown_exits_parked_and_sleeping_retention_loops(
    monkeypatch: pytest.MonkeyPatch, kind: str, mode: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, _deps, conn, _pool, _wid = _scheduler_rig(kind, is_leader=(mode == "sleeping-leader"))
    shutdown = asyncio.Event()

    task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
    try:
        if mode == "sleeping-leader":
            await observer.wait_sleep_calls(1)
        else:
            await observer.wait_park_calls(1)
        shutdown.set()
        await asyncio.wait_for(task, timeout=1.0)
    finally:
        await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) == 0


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
@pytest.mark.parametrize("mode", ["parked-follower", "sleeping-leader"])
async def test_cancelling_retention_loop_reaps_child_waiters(
    monkeypatch: pytest.MonkeyPatch, kind: str, mode: str
) -> None:
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    leader, _deps, _conn, _pool, _wid = _scheduler_rig(kind, is_leader=(mode == "sleeping-leader"))
    shutdown = asyncio.Event()
    baseline = set(asyncio.all_tasks())
    task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
    child_tasks: set[asyncio.Task[Any]] = set()
    try:
        if mode == "sleeping-leader":
            await observer.wait_sleep_calls(1)
        else:
            await observer.wait_park_calls(1)
        await _let_waiters_register()
        child_tasks = set(asyncio.all_tasks()) - baseline - {task}
        assert child_tasks, "the wait helper must create Event.wait child tasks"

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert all(child.done() for child in child_tasks)
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_wait_for_any_yields_to_event_loop_when_event_already_set() -> None:
    """Awaiting ``_wait_for_any`` with a set event must yield to scheduled tasks."""
    ready = asyncio.Event()
    ready.set()
    other = asyncio.Event()
    peer_ran = False

    async def peer() -> None:
        nonlocal peer_ran
        peer_ran = True

    peer_task = asyncio.create_task(peer())
    try:
        await leader_shared_mod._wait_for_any(ready, other)  # pyright: ignore[reportPrivateUsage]  # Why: exercising the shared waiter helper's event-loop yield contract directly.
        assert peer_ran
    finally:
        if not peer_task.done():
            peer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await peer_task


async def test_virtual_clock_wait_preserves_event_loop_yield_when_event_already_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shared virtual-wait helper matches production ``_wait_for_any`` yield
    semantics when an awaited event is already set."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 14, 0, 0, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock, virtual_wait=True)
    ready = asyncio.Event()
    ready.set()
    other = asyncio.Event()
    peer_ran = False

    async def peer() -> None:
        nonlocal peer_ran
        peer_ran = True

    peer_task = asyncio.create_task(peer())
    try:
        await sweeps_mod._wait_for_any(ready, other, timeout=30.0)  # pyright: ignore[reportPrivateUsage]
        assert peer_ran
    finally:
        if not peer_task.done():
            peer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await peer_task


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_orchestrator_shutdown_mid_drain_classifies_as_shutdown_without_retry(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Under the production orchestrator shutdown ordering, ``shutdown_start_event``
    fires and the leader demotes mid-drain while the worker-wide ``shutdown`` event
    stays unset until RELEASING. Both prune and archive-expiry must classify the
    cut as INFO ``*-drain-cut-shutdown`` with no retry debt, no completion event,
    and clean liveness and advisory-lock teardown."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    ok_instants = record_guard_ok_instants(monkeypatch)
    shutdown = asyncio.Event()
    loop_name = "leader.prune" if kind == "prune" else "leader.archive_expiry"
    leader_holder: list[tuple[MaintenanceLeader, WorkerDeps]] = []

    def on_batch(batch_number: int) -> None:
        if batch_number == 2:
            leader_ref, deps_ref = leader_holder[0]
            # Production ordering: orchestrate_shutdown sets shutdown_start_event
            # at Phase 1 entry, then MaintenanceLeader._hand_over_at_stop demotes
            # while the worker-wide shutdown event remains unset until RELEASING.
            deps_ref.shutdown_start_event.set()
            leader_ref._demote()  # pyright: ignore[reportPrivateUsage]  # Why: reproduces _hand_over_at_stop's synchronous demotion on shutdown_start_event.

    conn = _HookedRetentionBatchConn(kind, batch_size=10, on_batch=on_batch)
    leader, deps, _conn, _pool, worker_id = _scheduler_rig(kind, is_leader=True, conn=conn)
    deps.settings.prune_batch_size = 10
    leader_holder.append((leader, deps))

    batch_prune_calls: list[object] = []
    if kind == "prune":

        async def _record_batch_prune(cutoff: object, **_bounds: object) -> int:
            batch_prune_calls.append(cutoff)
            return 0

        monkeypatch.setattr(leader._sweep_ctx.backend, "prune_old_batches", _record_batch_prune)  # pyright: ignore[reportPrivateUsage]

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            assert not shutdown.is_set()
            assert not task.done()
            assert conn.batches == 2
            assert loop_name not in deps.liveness.ages()
            assert any("pg_advisory_unlock" in sql for sql, _ in conn.execute_calls)
            assert any("pg_advisory_unlock" in sql for sql, _ in conn.fetchval_calls)
            assert batch_prune_calls == []
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    cut_events = [event for event in captured if "drain-cut" in str(event.get("event"))]
    assert len(cut_events) == 1, f"expected one drain-cut event; got {events!r}"
    cut_event = cut_events[0]
    assert cut_event.get("event") == _scheduler_event_name(kind, "drain-cut-shutdown"), (
        f"orchestrator shutdown mid-drain must classify as shutdown cut; got {cut_event!r}"
    )
    assert cut_event.get("log_level") == "info"
    assert cut_event.get("kind") == kind
    assert cut_event.get("worker_id") == str(worker_id)
    assert cut_event.get("deleted_so_far") == 20
    assert "retry_in_secs" not in cut_event
    assert "batches_pruned" not in cut_event
    assert _scheduler_event_name(kind, "drain-cut-demotion") not in events
    assert _scheduler_event_name(kind, "completed") not in events
    assert "advisory-unlock-drain-exhausted" not in events
    assert _lock_attempts(conn) == 1
    assert ok_instants == [], (
        "a shutdown-cut attempt is not a completed one; it must not reset "
        "the backstop's reset-on-success streak"
    )


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_shutdown_start_event_mid_drain_cuts_and_parks_before_demotion(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """The early stop signal alone must cut the drain and park the loop:
    ``shutdown_start_event`` lands mid-drain while the election loop is
    still inside the round trip that precedes ``_demote()``, so
    ``leading()`` stays true and the worker-wide ``shutdown`` event stays
    unset. Stopping must not wait for the demotion: the drain stops at the
    batch boundary, the cut classifies as INFO shutdown with no retry
    debt, and the loop parks until worker-wide shutdown instead of arming
    another turn."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    ok_instants = record_guard_ok_instants(monkeypatch)
    shutdown = asyncio.Event()
    loop_name = "leader.prune" if kind == "prune" else "leader.archive_expiry"
    deps_holder: list[WorkerDeps] = []

    def on_batch(batch_number: int) -> None:
        if batch_number == 2:
            # Graceful shutdown began; the election loop has not yet run
            # _demote(), so leading() is still true here.
            deps_holder[0].shutdown_start_event.set()

    conn = _HookedRetentionBatchConn(kind, batch_size=10, on_batch=on_batch)
    leader, deps, _conn, _pool, worker_id = _scheduler_rig(kind, is_leader=True, conn=conn)
    deps.settings.prune_batch_size = 10
    deps_holder.append(deps)

    batch_prune_calls: list[object] = []
    if kind == "prune":

        async def _record_batch_prune(cutoff: object, **_bounds: object) -> int:
            batch_prune_calls.append(cutoff)
            return 0

        monkeypatch.setattr(leader._sweep_ctx.backend, "prune_old_batches", _record_batch_prune)  # pyright: ignore[reportPrivateUsage]

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            assert not shutdown.is_set()
            assert not task.done()
            # Only the shutdown_start_event clause of the park guard can be
            # holding the loop here: leadership never moved.
            assert deps.leading() is True
            assert conn.batches == 2
            assert loop_name not in deps.liveness.ages()
            assert any("pg_advisory_unlock" in sql for sql, _ in conn.execute_calls)
            assert any("pg_advisory_unlock" in sql for sql, _ in conn.fetchval_calls)
            assert len(observer.sleep_calls) == 1, (
                "a loop that is stopping must not arm another scheduled turn"
            )
            assert _lock_attempts(conn) == 1
            assert ok_instants == []
            if kind == "prune":
                assert batch_prune_calls == []
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    cut_events = [event for event in captured if "drain-cut" in str(event.get("event"))]
    assert len(cut_events) == 1, f"expected one drain-cut event; got {events!r}"
    cut_event = cut_events[0]
    assert cut_event.get("event") == _scheduler_event_name(kind, "drain-cut-shutdown"), (
        f"the early stop signal must classify as a shutdown cut; got {cut_event!r}"
    )
    assert cut_event.get("log_level") == "info"
    assert cut_event.get("kind") == kind
    assert cut_event.get("worker_id") == str(worker_id)
    assert cut_event.get("deleted_so_far") == 20
    assert "retry_in_secs" not in cut_event
    assert "batches_pruned" not in cut_event
    assert _scheduler_event_name(kind, "drain-cut-demotion") not in events
    assert _scheduler_event_name(kind, "completed") not in events
    assert len(observer.sleep_calls) == 1
    assert _lock_attempts(conn) == 1


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_shutdown_start_event_during_scheduled_sleep_parks_before_demotion(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """An early stop observed as the scheduled sleep ends starts no new attempt.

    The election loop has not demoted yet, so leadership still reads true and
    only the post-sleep stop fence can prevent the due fire from running.
    """
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock, virtual_wait=True)
    observer = RetentionLoopObserver(monkeypatch)
    conn = _CompletionConn(kind)
    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(kind, is_leader=True, conn=conn)
    shutdown = asyncio.Event()
    completed_event = _scheduler_event_name(kind, "completed")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_sleep_calls(1)
            deps.shutdown_start_event.set()
            clock.set(datetime(2026, 1, 2, 3, 0, 0, tzinfo=UTC))
            await observer.wait_park_calls(1)

            assert not shutdown.is_set()
            assert deps.leading() is True
            assert _lock_attempts(conn) == 0
            assert not any(event.get("event") == completed_event for event in captured)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert _lock_attempts(conn) == 0


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_worker_wide_shutdown_mid_drain_cuts_without_retry(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """The worker-wide ``shutdown`` event set mid-drain cuts the drain at
    the batch boundary, exits the loop on its own with no cancellation,
    and records the cut as INFO shutdown with no retry debt, no completion
    stamp, and clean liveness and advisory-lock teardown."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    ok_instants = record_guard_ok_instants(monkeypatch)
    shutdown = asyncio.Event()
    loop_name = "leader.prune" if kind == "prune" else "leader.archive_expiry"

    def on_batch(batch_number: int) -> None:
        if batch_number == 2:
            shutdown.set()

    conn = _HookedRetentionBatchConn(kind, batch_size=10, on_batch=on_batch)
    leader, deps, _conn, _pool, worker_id = _scheduler_rig(kind, is_leader=True, conn=conn)
    deps.settings.prune_batch_size = 10

    batch_prune_calls: list[object] = []
    if kind == "prune":

        async def _record_batch_prune(cutoff: object, **_bounds: object) -> int:
            batch_prune_calls.append(cutoff)
            return 0

        monkeypatch.setattr(leader._sweep_ctx.backend, "prune_old_batches", _record_batch_prune)  # pyright: ignore[reportPrivateUsage]

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        # No cancel, no suppress: a shutdown-responsive drain lets the loop
        # task complete on its own.
        await asyncio.wait_for(task, timeout=5.0)

    assert conn.batches == 2, (
        f"{conn.batches} batches ran after shutdown was set mid-drain; the "
        "drain must stop between batches"
    )
    assert loop_name not in deps.liveness.ages()
    assert any("pg_advisory_unlock" in sql for sql, _ in conn.execute_calls)
    assert any("pg_advisory_unlock" in sql for sql, _ in conn.fetchval_calls)
    if kind == "prune":
        assert batch_prune_calls == []
    events = [event.get("event") for event in captured]
    cut_events = [event for event in captured if "drain-cut" in str(event.get("event"))]
    assert len(cut_events) == 1, f"expected one drain-cut event; got {events!r}"
    cut_event = cut_events[0]
    assert cut_event.get("event") == _scheduler_event_name(kind, "drain-cut-shutdown")
    assert cut_event.get("log_level") == "info"
    assert cut_event.get("kind") == kind
    assert cut_event.get("worker_id") == str(worker_id)
    assert cut_event.get("deleted_so_far") == 20
    assert "retry_in_secs" not in cut_event
    assert "batches_pruned" not in cut_event
    assert _scheduler_event_name(kind, "drain-cut-demotion") not in events
    assert _scheduler_event_name(kind, "completed") not in events
    assert ok_instants == []


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_demote_and_reelect_inside_drain_preserves_ladder_and_finishes_day(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """A demote-and-reelect gap inside the awaited sweep is a cut even
    though ``leading()`` reads true at the post-drain fence: only the
    ``demotion_count`` snapshot witnesses the gap. The cut leaves the day
    unstamped and preserves existing retry debt, so its WARNING and wake
    carry the next backoff rung rather than restarting the ladder. The cut
    does not call ``guard.ok()``; the later uninterrupted retry completes
    the day and clears the debt."""
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_CAP_SECS", 0.2)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    ok_instants = record_guard_ok_instants(monkeypatch)
    shutdown = asyncio.Event()
    deps_holder: list[WorkerDeps] = []

    def demote_and_reelect() -> None:
        deps = deps_holder[0]
        deps.stop_leading()
        deps.lead(_leader_term())
        # Past today's fire, so the retry backoff (not tomorrow's cron)
        # governs the next wake.
        clock.set(datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))

    conn = _DemoteAndReelectInsideDrainConn(kind, batch_size=10, demote_reelect=demote_and_reelect)
    leader, deps, _conn, _pool, worker_id = _scheduler_rig(kind, is_leader=False, conn=conn)
    deps.settings.prune_batch_size = 10
    deps_holder.append(deps)
    completed_event = _scheduler_event_name(kind, "completed")
    batch_prune_calls: list[object] = []
    if kind == "prune":

        async def _record_batch_prune(cutoff: object, **_bounds: object) -> int:
            batch_prune_calls.append(cutoff)
            return 0

        monkeypatch.setattr(leader._sweep_ctx.backend, "prune_old_batches", _record_batch_prune)  # pyright: ignore[reportPrivateUsage]

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await observer.wait_park_calls(1)
            clock.set(datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))
            deps.lead(_leader_term())

            # The catch-up lock refusal arms the first rung. The demotion
            # cut's sleep must advance that debt, not clear and restart it.
            await observer.wait_sleep_calls(2)
            assert observer.sleep_calls[0][1] == 0.02
            assert observer.sleep_calls[1][1] == 0.04, (
                "the demotion cut must preserve and advance the existing backoff rung"
            )
            assert ok_instants == [], (
                "the demotion-cut attempt must not reset the reset-on-success "
                "streak; that reset belongs to the completed retry alone"
            )
            await wait_for_condition(
                lambda: any(event.get("event") == completed_event for event in captured),
                description="the retry after the demotion cut must finish the day",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(3)
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    cut_event = next(
        event
        for event in captured
        if event.get("event") == _scheduler_event_name(kind, "drain-cut-demotion")
    )
    assert cut_event.get("log_level") == "warning"
    assert cut_event.get("kind") == kind
    assert cut_event.get("worker_id") == str(worker_id)
    assert cut_event.get("deleted_so_far") == 20
    assert cut_event.get("retry_in_secs") == 0.04
    assert _scheduler_event_name(kind, "drain-cut-shutdown") not in events
    completed = [event for event in captured if event.get("event") == completed_event]
    assert completed and completed[0].get("count") == 9
    assert _lock_attempts(conn) == 3
    if kind == "prune":
        assert conn.batches == 8, (
            "the cut attempt must stop at its third batch instead of walking the "
            "remaining status arms under the replacement term; the retry owns "
            "one partial window and the four other empty status windows"
        )
        assert len(batch_prune_calls) == 1, (
            "batch cleanup belongs only to the uninterrupted retry, never the cut attempt"
        )
    else:
        remaining_reads = sum("AS remaining" in sql for sql, _ in conn.fetch_calls)
        assert remaining_reads == 1, (
            "the demote/re-elect cut must not run the remaining-rows read; "
            "only the uninterrupted retry may do so"
        )
    assert len(ok_instants) == 1, "exactly the completed retry may reset the streak"
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert observer.sleep_calls[-1][1] is None, (
        "a finished day leaves no retry debt; the next wake is tomorrow's fire"
    )


async def test_capped_prune_drain_arms_retry_without_stamping_the_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A prune drain capped with eligible rows remaining is not a done day:
    the latch stays unstamped, the retry ladder arms, and only the later
    exhausted retry completes the day."""
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_CAP_SECS", 0.2)
    monkeypatch.setattr(leader_shared_mod, "_PRUNE_DRAIN_MAX_ATTEMPTS", 2)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    ok_instants = record_guard_ok_instants(monkeypatch)
    shutdown = asyncio.Event()
    batch_size = 10
    full = _FakeRecord({"actor": "a", "status": "succeeded", "cnt": batch_size})
    partial = _FakeRecord({"actor": "a", "status": "succeeded", "cnt": batch_size - 1})

    class _CappedThenPartialConn(_FakeConnForPrune):
        """Caps every status arm once, moves the clock past today's fire, then
        answers one partial (fully written) batch on the retry."""

        def __init__(self) -> None:
            super().__init__(
                batch_rows=[[full] for _ in range(2 * len(TERMINAL_STATUSES))] + [[partial]],
                fetchval_result=True,
                actor_config_rows=[],
            )
            self._candidate_fetches = 0

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            if _is_prune_candidate_sql(sql):
                self._candidate_fetches += 1
                if self._candidate_fetches == 2 * len(TERMINAL_STATUSES):
                    clock.set(datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))
            return await super().fetch(sql, *args)

    conn = _CappedThenPartialConn()
    leader, deps, _conn, _pool, worker_id = _scheduler_rig("prune", is_leader=True, conn=conn)
    deps.settings.prune_batch_size = batch_size
    completed_event = "prune-completed"
    batch_prune_calls: list[object] = []

    async def _record_batch_prune(cutoff: object, **_bounds: object) -> int:
        batch_prune_calls.append(cutoff)
        return 0

    monkeypatch.setattr(leader._sweep_ctx.backend, "prune_old_batches", _record_batch_prune)  # pyright: ignore[reportPrivateUsage]

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "prune")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == completed_event for event in captured),
                description="the retry after the capped drain must complete the day",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(3)
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    capped_events = [event for event in captured if event.get("event") == "prune-drain-capped"]
    assert len(capped_events) == 1, f"expected one capped-drain warning; got {events!r}"
    capped_event = capped_events[0]
    assert capped_event.get("log_level") == "warning"
    assert capped_event.get("kind") == "prune"
    assert capped_event.get("worker_id") == str(worker_id)
    assert capped_event.get("deleted_so_far") == 2 * len(TERMINAL_STATUSES) * batch_size
    assert capped_event.get("retry_in_secs") == 0.02
    arm_capped = [event for event in captured if event.get("event") == "prune-drain-arm-capped"]
    assert len(arm_capped) == len(TERMINAL_STATUSES)
    assert all(event.get("attempts") == 2 for event in arm_capped)
    completed = [event for event in captured if event.get("event") == completed_event]
    assert completed and completed[0].get("count") == batch_size - 1
    assert events.index("prune-drain-capped") < events.index(completed_event)
    assert len(batch_prune_calls) == 1, (
        "a capped terminal drain must not prune batch rows before the exhausted retry"
    )
    assert len(ok_instants) == 1, "only the exhausted retry resets the backstop streak"
    assert observer.sleep_calls[1][1] == 0.02, "the capped drain must arm the retry ladder"
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert observer.sleep_calls[-1][1] is None, (
        "the completed retry leaves no retry debt for the next wake"
    )


async def test_archive_expiry_retries_zero_row_batch_without_stamping_early(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A zero-row archive-expiry batch with remaining expired rows continues
    within the attempt, and only the completed retry emits the completion event."""
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    RetentionLoopObserver(monkeypatch)
    conn = _FakeConnForPrune(
        batch_rows=[[], [_FakeRecord({"status": "succeeded", "cnt": 1})]],
        expiry_remaining_sequence=[True, False],
        fetchval_result=True,
    )
    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(
        "archive_expiry", is_leader=True, conn=conn
    )
    deps.settings.prune_batch_size = 10
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == "archive-expiry-completed" for event in captured),
                description="the retried archive-expiry drain must complete the day",
                timeout=2.0,
            )
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    assert "archive-expiry-drain-capped" not in events
    completed = [event for event in captured if event.get("event") == "archive-expiry-completed"]
    assert completed and completed[0].get("count") == 1


async def test_capped_archive_expiry_drain_arms_retry_without_stamping_the_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An archive-expiry drain capped with expired rows remaining leaves the
    day unstamped, arms the retry ladder, and only the later exhausted retry
    completes the day."""
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_CAP_SECS", 0.2)
    monkeypatch.setattr(leader_shared_mod, "_EXPIRY_DRAIN_MAX_ATTEMPTS", 2)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    ok_instants = record_guard_ok_instants(monkeypatch)
    shutdown = asyncio.Event()
    batch_size = 10
    full = _FakeRecord({"status": "succeeded", "cnt": batch_size})
    partial = _FakeRecord({"status": "succeeded", "cnt": 1})

    class _CappedThenPartialConn(_FakeConnForPrune):
        def __init__(self) -> None:
            super().__init__(batch_rows=[[full], [full], [partial]], fetchval_result=True)
            self._expiry_batches = 0

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            if "WITH expired AS MATERIALIZED" in sql:
                self._expiry_batches += 1
                if self._expiry_batches == 2:
                    clock.set(datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))
            return await super().fetch(sql, *args)

    conn = _CappedThenPartialConn()
    leader, deps, _conn, _pool, worker_id = _scheduler_rig(
        "archive_expiry", is_leader=True, conn=conn
    )
    deps.settings.prune_batch_size = batch_size

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == "archive-expiry-completed" for event in captured),
                description="the retry after the capped archive-expiry drain must complete the day",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(3)
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    capped_events = [
        event for event in captured if event.get("event") == "archive-expiry-drain-capped"
    ]
    assert len(capped_events) == 1, f"expected one capped-drain warning; got {events!r}"
    capped = capped_events[0]
    assert capped.get("kind") == "archive_expiry"
    assert capped.get("worker_id") == str(worker_id)
    assert capped.get("deleted_so_far") == 2 * batch_size
    assert capped.get("retry_in_secs") == 0.02
    assert any(event.get("event") == "archive-expiry-batch-capped" for event in captured)
    completed = [event for event in captured if event.get("event") == "archive-expiry-completed"]
    assert completed and completed[0].get("count") == 1
    assert len(ok_instants) == 1, "only the exhausted retry resets the backstop streak"
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert observer.sleep_calls[-1][1] is None


async def test_orphan_cap_does_not_block_archive_expiry_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A capped automatic orphan pass leaves the parent-expiry day complete:
    no drain-capped retry warning, the day latches, and the next wake targets
    tomorrow's fire with no retry debt."""
    monkeypatch.setattr(leader_shared_mod, "_ORPHAN_DRAIN_MAX_ATTEMPTS", 1)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    key_three = UUID(int=3)

    class _AdvancePastFireConn(_FakeConnForPrune):
        async def fetchval(self, sql: str, *args: object) -> object:
            result = await super().fetchval(sql, *args)
            if "pg_try_advisory_lock" in sql:
                clock.set(datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))
            return result

    deleted = new_uuid()
    conn = _AdvancePastFireConn(
        batch_rows=[
            # The no-FK batch's candidate window, then its guarded parent
            # delete: one parent deleted against a window of one.
            [_FakeRecord({"id": deleted})],
            [_FakeRecord({"id": deleted, "status": "succeeded"})],
        ],
        archive_attempts_fk=False,
        present_parent_ids={key_one, key_two, key_three},
        orphan_slices=[
            [
                _FakeRecord({"job_id": key_one, "attempt": 1}),
                _FakeRecord({"job_id": key_two, "attempt": 1}),
                _FakeRecord({"job_id": key_three, "attempt": 1}),
            ]
        ],
        fetchval_result=True,
        actor_config_rows=[],
    )
    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(
        "archive_expiry", is_leader=True, conn=conn
    )
    deps.settings.prune_batch_size = 2
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == "archive-expiry-completed" for event in captured),
                description="a capped orphan pass must still complete the archive-expiry day",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(2)
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    assert "archive-expiry-drain-capped" not in events
    assert any(event.get("event") == "archive-orphan-cleanup-capped" for event in captured)
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert observer.sleep_calls[-1][1] is None


async def test_archive_expiry_loop_retains_orphan_cursor_across_days(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One production archive-expiry loop keeps its orphan cursor across days.

    The orphan drain is capped on day one while the parent-expiry day still
    completes (the slice returns 3 rows for batch size 2, so has_more is true
    and the cap leaves the cursor after the second committed row). The same
    loop task/leader then runs the next day on the advanced clock and its
    first orphan slice binds that advanced cursor exactly.
    """
    monkeypatch.setattr(leader_shared_mod, "_ORPHAN_DRAIN_MAX_ATTEMPTS", 1)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    key_three = UUID(int=3)

    class _AdvanceOneDayOnFirstLockConn(_FakeConnForPrune):
        def __init__(self) -> None:
            self._advanced = False
            super().__init__(
                batch_rows=[
                    # Day one's no-FK expiry window, then its guarded parent
                    # delete.
                    [_FakeRecord({"id": new_uuid()})],
                    [_FakeRecord({"id": new_uuid(), "status": "succeeded"})],
                    # Day two's pair, so the second day also completes.
                    [_FakeRecord({"id": new_uuid()})],
                    [_FakeRecord({"id": new_uuid(), "status": "succeeded"})],
                ],
                archive_attempts_fk=False,
                present_parent_ids={key_one, key_two, key_three},
                orphan_slices=[
                    [
                        _FakeRecord({"job_id": key_one, "attempt": 1}),
                        _FakeRecord({"job_id": key_two, "attempt": 1}),
                        _FakeRecord({"job_id": key_three, "attempt": 1}),
                    ],
                    [],
                ],
                fetchval_result=True,
                actor_config_rows=[],
            )

        async def fetchval(self, sql: str, *args: object) -> object:
            result = await super().fetchval(sql, *args)
            if "pg_try_advisory_lock" in sql and not self._advanced:
                self._advanced = True
                clock.advance(timedelta(days=1).total_seconds())
            return result

    conn = _AdvanceOneDayOnFirstLockConn()
    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(
        "archive_expiry", is_leader=True, conn=conn
    )
    deps.settings.prune_batch_size = 2
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
        try:
            await wait_for_condition(
                lambda: (
                    sum(1 for event in captured if event.get("event") == "archive-expiry-completed")
                    >= 2
                ),
                description="the single archive-expiry loop must complete two days",
                timeout=3.0,
            )
            await observer.wait_sleep_calls(3)
        finally:
            await _stop_retention_tasks(shutdown, task)

    slice_calls = [
        args
        for sql, args in conn.fetch_calls
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
    ]
    assert len(slice_calls) == 2, f"expected one orphan slice per day; got {slice_calls!r}"
    assert list(slice_calls[0]) == [UUID(int=0), -32768, 3]
    assert list(slice_calls[1]) == [key_two, 1, 3], (
        "the next day's orphan slice must resume after the last committed key, "
        f"not restart from the initial cursor; got {list(slice_calls[1])!r}"
    )
    events = [event.get("event") for event in captured]
    assert "archive-orphan-cleanup-capped" in events
    assert events.count("archive-expiry-completed") == 2
    assert "archive-expiry-drain-capped" not in events


async def test_new_archive_expiry_loop_starts_orphan_cursor_at_beginning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new leader loop starts its orphan cursor from the initial key even
    after an earlier loop advanced through capped slices (best-effort failover
    reset)."""
    monkeypatch.setattr(leader_shared_mod, "_ORPHAN_DRAIN_MAX_ATTEMPTS", 1)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    key_one = UUID(int=1)
    key_two = UUID(int=2)
    key_three = UUID(int=3)

    def make_conn() -> _FakeConnForPrune:
        deleted = new_uuid()
        return _FakeConnForPrune(
            batch_rows=[
                # The no-FK batch's candidate window, then its guarded
                # parent delete: one parent deleted against a window of one.
                [_FakeRecord({"id": deleted})],
                [_FakeRecord({"id": deleted, "status": "succeeded"})],
            ],
            archive_attempts_fk=False,
            present_parent_ids={key_one, key_two, key_three},
            orphan_slices=[
                [
                    _FakeRecord({"job_id": key_one, "attempt": 1}),
                    _FakeRecord({"job_id": key_two, "attempt": 1}),
                    _FakeRecord({"job_id": key_three, "attempt": 1}),
                ]
            ],
            fetchval_result=True,
            actor_config_rows=[],
        )

    async def run_loop(conn: _FakeConnForPrune, expected_sleep_calls: int) -> list[Any]:
        leader, deps, _conn, _pool, _worker_id = _scheduler_rig(
            "archive_expiry", is_leader=True, conn=conn
        )
        deps.settings.prune_batch_size = 2
        shutdown = asyncio.Event()
        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
            try:
                await wait_for_condition(
                    lambda: any(
                        event.get("event") == "archive-expiry-completed" for event in captured
                    ),
                    description="the archive-expiry attempt must complete",
                    timeout=2.0,
                )
                await observer.wait_sleep_calls(expected_sleep_calls)
            finally:
                await _stop_retention_tasks(shutdown, task)
        return [
            args
            for sql, args in conn.fetch_calls
            if "ORDER BY job_id" in sql and "job_attempts_archive" in sql
        ]

    first_conn = make_conn()
    first_slices = await run_loop(first_conn, expected_sleep_calls=1)
    assert first_slices
    assert list(first_slices[0][:2]) == [UUID(int=0), -32768]

    clock.set(datetime(2026, 1, 3, 2, 59, 59, 990_000, tzinfo=UTC))
    second_conn = make_conn()
    second_slices = await run_loop(second_conn, expected_sleep_calls=2)
    assert second_slices
    assert list(second_slices[0][:2]) == [UUID(int=0), -32768]


@pytest.mark.parametrize("kind", _SCHEDULER_KINDS)
async def test_uninterrupted_retry_completes_the_day_and_resets_the_streak(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """A failed attempt arms the retry ladder; the uninterrupted retry
    then completes the day: the INFO completion event is emitted with the
    retried batch's count, the backstop's reset-on-success streak is reset
    exactly once, and the next wake targets tomorrow's fire with no retry
    debt left."""
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_INITIAL_SECS", 0.02)
    monkeypatch.setattr(sweeps_mod, "_PRUNE_RETRY_BACKOFF_CAP_SECS", 0.2)
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)
    ok_instants = record_guard_ok_instants(monkeypatch)
    conn = _FailFirstBatchConn(kind, clock, past_fire=datetime(2026, 1, 2, 3, 0, 30, tzinfo=UTC))
    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(kind, is_leader=True, conn=conn)
    deps.settings.prune_batch_size = 10
    shutdown = asyncio.Event()
    failed_event = _scheduler_event_name(kind, "failed")
    completed_event = _scheduler_event_name(kind, "completed")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, kind)(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == completed_event for event in captured),
                description="the backoff retry must complete the day",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(3)
        finally:
            await _stop_retention_tasks(shutdown, task)

    events = [event.get("event") for event in captured]
    failed = [event for event in captured if event.get("event") == failed_event]
    assert failed and failed[0].get("log_level") == "error"
    assert failed[0].get("retry_in_secs") == 0.02
    completed = [event for event in captured if event.get("event") == completed_event]
    assert completed and completed[0].get("kind") == kind
    assert completed[0].get("count") == 9
    assert not any("drain-cut" in str(event) for event in events)
    assert _lock_attempts(conn) == 2
    assert len(ok_instants) == 1
    assert observer.sleep_calls[1][1] == 0.02, (
        "the failed attempt's retry debt must govern the second wake"
    )
    assert observer.sleep_calls[-1][0] == datetime(2026, 1, 3, 3, 0, tzinfo=UTC)
    assert observer.sleep_calls[-1][1] is None, (
        "a finished day leaves no retry debt; the next wake is tomorrow's fire"
    )


@pytest.mark.parametrize(
    "slow_phase",
    ["expiry_batch", "policy_probed_orphan_slice"],
    ids=["expiry-batch-statement-count-5", "orphan-slice-statement-count-10"],
)
async def test_archive_expiry_drain_liveness_covers_bounded_transaction_duration(
    monkeypatch: pytest.MonkeyPatch,
    slow_phase: str,
) -> None:
    """A legal multi-statement bounded transaction inside ``_archive_expiry_loop``
    (``statement_count=5`` for parent expiry -> 29s ``transaction_timeout``;
    ``statement_count=10`` for the first policy-probed orphan slice -> 49s) must
    not age ``leader.archive_expiry`` past its detector-2 staleness budget while
    every individual statement stays below ``statement_timeout_ms`` (4s)."""
    from taskq.backend._retention_floor import RetentionPolicyProbe
    from taskq.worker._watchdog import LoopLiveness

    mono = [0.0]
    liveness = LoopLiveness(grace_factor=5.0, stale_floor=10.0, clock=lambda: mono[0])
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)

    stale_observations: list[list[str]] = []
    deleted_id = new_uuid()
    orphan_id = new_uuid()
    tx_index = [0]
    in_tx = [False]

    class _TrackingTransaction:
        async def start(self) -> None:
            in_tx[0] = True

        async def commit(self) -> None:
            in_tx[0] = False

        async def rollback(self) -> None:
            in_tx[0] = False

    class _SlowLegalBatchConn(_FakeConnForPrune):
        def is_in_transaction(self) -> bool:
            # A pooled dispatcher connection begins outside a transaction so
            # bounded_batch_gucs owns the transaction and arms transaction_timeout.
            return in_tx[0]

        def transaction(self, **kwargs: object) -> Any:
            del kwargs
            tx_index[0] += 1
            return _TrackingTransaction()

        def _in_target_tx(self) -> bool:
            # Transaction 1 is the no-FK parent-expiry batch (statement_count=5,
            # 6 statements including bounded_batch_gucs's GUC capture -> 29s bound).
            # Transaction 2 is _expiry_rows_remaining (statement_count=1).
            # Transaction 3 is the first policy-probed orphan slice (statement_count=10,
            # 11 statements including GUC capture + 2 policy reads -> 49s bound).
            if slow_phase == "expiry_batch":
                return tx_index[0] == 1
            return tx_index[0] == 3

        def _advance_if_in_phase(self, *, step_secs: float = 3.8) -> None:
            if not in_tx[0] or not self._in_target_tx():
                return
            mono[0] += step_secs
            stale_observations.append(liveness.stale())

        async def execute(self, sql: str, *args: object) -> str:
            self._advance_if_in_phase()
            return await super().execute(sql, *args)

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            self._advance_if_in_phase()
            return await super().fetch(sql, *args)

    conn = _SlowLegalBatchConn(
        batch_rows=[
            [_FakeRecord({"id": deleted_id})],
            [_FakeRecord({"id": deleted_id, "status": "succeeded"})],
        ],
        archive_attempts_fk=False,
        present_parent_ids=set(),
        orphan_slices=[[_FakeRecord({"job_id": orphan_id, "attempt": 1})]],
        fetchval_result=True,
        actor_config_rows=[],
    )

    async def _slow_policy_probe(
        _conn: object, _schema: str, _table: str, _col: str, *, now: datetime
    ) -> RetentionPolicyProbe:
        del now
        if slow_phase == "policy_probed_orphan_slice":
            # Two catalog statements inside the policy probe, each strictly below 4s.
            mono[0] += 3.8
            stale_observations.append(liveness.stale())
            mono[0] += 3.8
            stale_observations.append(liveness.stale())
        return RetentionPolicyProbe(horizon=None, ambiguous=False)

    monkeypatch.setattr(
        leader_shared_mod,
        "probe_retention_policy_with_availability",
        _slow_policy_probe,
    )

    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(
        "archive_expiry", is_leader=True, conn=conn
    )
    deps.liveness = liveness
    deps.settings.prune_batch_size = 10
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == "archive-expiry-completed" for event in captured),
                description="the archive-expiry attempt must complete",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(1)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert stale_observations, "expected liveness observations during the bounded transaction"
    stale_hits = [s for s in stale_observations if "leader.archive_expiry" in s]
    assert stale_hits == [], (
        f"leader.archive_expiry went stale during a legal bounded {slow_phase} "
        f"transaction (elapsed={mono[0]:.1f}s): {stale_hits}"
    )


@pytest.mark.parametrize("slow_begin", [False, True], ids=["slow-statements", "slow-begin"])
async def test_archive_expiry_drain_liveness_survives_a_small_legal_grace_factor(
    monkeypatch: pytest.MonkeyPatch,
    slow_begin: bool,
) -> None:
    """A sub-1.0 ``watchdog_tick_grace_factor`` is legal at load time; the
    drain-gate period must widen so the detector's budget covers both a legal
    multi-statement transaction and a transaction start that legally uses the
    dispatcher pool's widened per-query bound."""
    from taskq.worker._watchdog import LoopLiveness

    mono = [0.0]
    liveness = LoopLiveness(grace_factor=0.5, stale_floor=10.0, clock=lambda: mono[0])
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)

    stale_observations: list[list[str]] = []
    deleted_id = new_uuid()
    in_tx = [False]
    tx_index = [0]

    class _TrackingTransaction:
        async def start(self) -> None:
            if slow_begin and tx_index[0] == 1:
                # event_writer_statement_timeout_ms=40000 widens the pool's
                # applied command timeout to 50s. BEGIN may legally occupy
                # 49s before the server starts the bounded transaction.
                mono[0] += 49.0
                stale_observations.append(liveness.stale())
            in_tx[0] = True

        async def commit(self) -> None:
            in_tx[0] = False

        async def rollback(self) -> None:
            in_tx[0] = False

    class _SlowExpiryConn(_FakeConnForPrune):
        """Advances the fake clock across every statement of the first
        bounded transaction (the no-FK parent-expiry batch), each strictly
        below statement_timeout_ms."""

        def is_in_transaction(self) -> bool:
            return in_tx[0]

        def transaction(self, **kwargs: object) -> Any:
            del kwargs
            tx_index[0] += 1
            return _TrackingTransaction()

        async def fetchval(self, sql: str, *args: object) -> object:
            # Only the attempt's advisory lock answers true; the
            # pg_extension availability probe then reads a vanilla
            # Postgres and the policy probe short-circuits to a clean
            # no-policy without any timescaledb_information SQL.
            if "pg_try_advisory_lock" in sql:
                return True
            return await super().fetchval(sql, *args)

        def _advance_if_in_batch_tx(self) -> None:
            if slow_begin or not in_tx[0] or tx_index[0] != 1:
                return
            mono[0] += 3.8
            stale_observations.append(liveness.stale())

        async def execute(self, sql: str, *args: object) -> str:
            self._advance_if_in_batch_tx()
            return await super().execute(sql, *args)

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            self._advance_if_in_batch_tx()
            return await super().fetch(sql, *args)

    conn = _SlowExpiryConn(
        batch_rows=[
            [_FakeRecord({"id": deleted_id})],
            [_FakeRecord({"id": deleted_id, "status": "succeeded"})],
        ],
        archive_attempts_fk=False,
        present_parent_ids=set(),
        actor_config_rows=[],
    )

    leader, deps, _conn, _pool, _worker_id = _scheduler_rig(
        "archive_expiry", is_leader=True, conn=conn
    )
    deps.liveness = liveness
    deps.settings.watchdog_tick_grace_factor = 0.5
    if slow_begin:
        deps.settings.event_writer_statement_timeout_ms = 40000.0
    deps.settings.prune_batch_size = 10
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "archive_expiry")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == "archive-expiry-completed" for event in captured),
                description="the archive-expiry attempt must complete",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(1)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert stale_observations, "expected liveness observations during the bounded transaction"
    stale_hits = [s for s in stale_observations if "leader.archive_expiry" in s]
    assert stale_hits == [], (
        f"leader.archive_expiry went stale under the legal 0.5 grace factor "
        f"(elapsed={mono[0]:.1f}s): {stale_hits}"
    )


@pytest.mark.parametrize("slow_begin", [False, True], ids=["slow-statements", "slow-begin"])
async def test_prune_drain_liveness_covers_catalog_probe_and_bounded_transaction(
    monkeypatch: pytest.MonkeyPatch,
    slow_begin: bool,
) -> None:
    """A legal prune drain window - the archive catalog selection on the
    dispatcher pool (bounded by the pool's derived per-query bound, widened
    here past the configured timeout by a raised event-writer statement
    budget) plus the statement_count=3 bounded transaction - must not age
    ``leader.prune`` past its detector-2 staleness budget, with every
    in-transaction statement below statement_timeout_ms."""
    from taskq.worker._watchdog import LoopLiveness

    mono = [0.0]
    liveness = LoopLiveness(
        grace_factor=0.5 if slow_begin else 5.0,
        stale_floor=10.0,
        clock=lambda: mono[0],
    )
    clock = VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 59, 990_000, tzinfo=UTC))
    install_virtual_retention_clock(monkeypatch, clock)
    observer = RetentionLoopObserver(monkeypatch)

    # The dispatcher pool's applied per-query bound widens to
    # 16000ms / 0.8 = 20s while statement_timeout_ms stays 4000ms (derived
    # from the CONFIGURED dispatcher_command_timeout), so the bounded
    # transaction's bound is 4 x 4000 + 5000 = 21s and the drain window's
    # bound is 20 + 21 = 41s.
    catalog_secs = 19.0
    tx_step_secs = 3.8
    stale_observations: list[list[str]] = []
    in_tx = [False]

    class _TrackingTransaction:
        async def start(self) -> None:
            if slow_begin:
                # A second legal 20s pool-bound wait may follow the 19s
                # catalog read before BEGIN reaches the server.
                mono[0] += 20.0
                stale_observations.append(liveness.stale())
            in_tx[0] = True

        async def commit(self) -> None:
            in_tx[0] = False

        async def rollback(self) -> None:
            in_tx[0] = False

    class _SlowLegalPruneConn(_FakeConnForPrune):
        def is_in_transaction(self) -> bool:
            return in_tx[0]

        def transaction(self, **kwargs: object) -> Any:
            del kwargs
            return _TrackingTransaction()

        def _advance(self, sql: str) -> None:
            if "pg_catalog.pg_attribute" in sql:
                # The archive catalog selection runs OUTSIDE the bounded
                # transaction, bounded only by the pool's widened per-query
                # bound - the part of the window the old single-statement
                # period never covered.
                mono[0] += catalog_secs
            elif in_tx[0] and not slow_begin:
                mono[0] += tx_step_secs
            else:
                return
            stale_observations.append(liveness.stale())

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            self._advance(sql)
            return await super().fetch(sql, *args)

    conn = _SlowLegalPruneConn(
        batch_rows=[[_FakeRecord({"actor": "a", "status": "succeeded", "cnt": 1})]],
        fetchval_result=True,
        actor_config_rows=[],
    )

    async def _record_batch_prune(cutoff: object, **_bounds: object) -> int:
        del cutoff
        return 0

    leader, deps, _conn, _pool, _worker_id = _scheduler_rig("prune", is_leader=True, conn=conn)
    deps.liveness = liveness
    deps.settings.watchdog_tick_grace_factor = 0.5 if slow_begin else 5.0
    deps.settings.event_writer_statement_timeout_ms = 16000.0
    monkeypatch.setattr(leader._sweep_ctx.backend, "prune_old_batches", _record_batch_prune)  # pyright: ignore[reportPrivateUsage]  # Why: the batch lane is a different contract; this pin covers the terminal drain's liveness window.
    shutdown = asyncio.Event()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_retention_loop_for(leader, "prune")(shutdown))
        try:
            await wait_for_condition(
                lambda: any(event.get("event") == "prune-completed" for event in captured),
                description="the prune attempt must complete",
                timeout=2.0,
            )
            await observer.wait_sleep_calls(1)
        finally:
            await _stop_retention_tasks(shutdown, task)

    assert stale_observations, "expected liveness observations during the drain window"
    stale_hits = [s for s in stale_observations if "leader.prune" in s]
    assert stale_hits == [], (
        f"leader.prune went stale during a legal catalog-probe + bounded-batch "
        f"drain window (elapsed={mono[0]:.1f}s): {stale_hits}"
    )
