"""Unit tests for daily and sub-daily retention scheduling and failover catch-up.

Covers follower parking, demotion-interruptible leader sleep, demote-then-reelect
fencing, failover-window catch-up across both same-pod flaps and cross-pod
promotions, real ``MaintenanceLeader._assume_leadership`` timing seams,
midnight rollover date stamping, retry-debt horizon expiry, and waiter reaping.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

import pytest
import structlog.testing

import taskq.worker._leader_shared as leader_shared_mod
import taskq.worker._leader_sweeps as sweeps_mod
from taskq._ids import new_uuid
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
    _is_prune_candidate_sql,
    _leader_term,
    _lock_attempts,
    _worker_settings,
    install_virtual_retention_clock,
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
    leader = MaintenanceLeader(deps, worker_id, backend, clock=clock)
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


def test_failover_window_derives_from_leader_promotion_bounds() -> None:
    """The derived catch-up window bounds lease lapse, election poll, both
    dispatcher-bounded round trips, and both sequential dedicated conn opens."""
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
