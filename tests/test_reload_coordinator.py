"""Tests for the SIGHUP reload coordinator loop (taskq.worker._bootstrap).

The coordinator is the only production caller of reload_credentials - it
watches deps.reload_event (set by the SIGHUP handler) and an optional
interval timer, invokes the reload, refreshes the DI LOOP-scope pool,
and handles failure/shutdown semantics. Uses fakes - no real
Postgres/Redis required.
"""

from __future__ import annotations

import asyncio
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import structlog.testing

import taskq.worker._bootstrap as bootstrap_mod
from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._di.scopes import LoopScope, ProcessScope
from taskq.auth import PgCredential
from taskq.connections import WorkerConnections
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.worker._bootstrap import _reload_coordinator_loop, _worker_reload_schedule
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.shutdown import ShutdownPhase
from tests._lease_provider import LeaseProvider
from tests._ns_patch import patch_ns
from tests._pg_capability_stub import pg_capability_checkout

# ── Test helpers ───────────────────────────────────────────────────────


def _make_settings(**overrides: str) -> WorkerSettings:
    """Build WorkerSettings from a dict, bypassing .env discovery."""
    base: dict[str, str] = {
        "TASKQ_PG_DSN": "postgresql://fake:fake@fake:5432/fake",
        "TASKQ_PG_DSN_DIRECT": "postgresql://fake:fake@fake:5432/fake",
        "TASKQ_PG_DSN_POOLED": "postgresql://fake:fake@fake:5432/fake",
        "TASKQ_HEALTH_ENABLED": "false",
        "TASKQ_NOTIFY_ENABLED": "false",
    }
    base.update(overrides)
    return WorkerSettings.load_from_dict(base)


class _FakePool:
    """Fake asyncpg.Pool that tracks close() calls."""

    def __init__(self, name: str = "") -> None:
        self.name = name
        self.closed = False
        # Why an event alongside the flag: the flag is the assertion
        # surface; the event is the wait surface - the coordinator's
        # reload closes the old pool on a background drain task spawned
        # strictly after the swap, so awaiting this event is a bounded
        # wait that cannot observe a half-applied reload (and never a
        # fixed sleep racing the drain under load).
        self.closed_event = asyncio.Event()

    def acquire(self, timeout: float | None = None) -> Any:
        # The startup capability probe's one checkout (see
        # tests/_pg_capability_stub).
        return pg_capability_checkout()

    async def close(self) -> None:
        self.closed = True
        self.closed_event.set()

    async def __aenter__(self) -> _FakePool:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class _FakeConn:
    """Fake asyncpg.Connection tracking close() and execute() calls."""

    def __init__(self) -> None:
        self.closed = False

    async def execute(self, sql: str, *_args: object) -> str:
        return "OK"

    async def close(self) -> None:
        self.closed = True

    def is_closed(self) -> bool:
        return self.closed


def _make_pool_factory(fakes: list[_FakePool]) -> Any:
    """Build a factory that returns successive _FakePool instances.

    Accepts and ignores keyword arguments so it also stands in for
    ``asyncpg.create_pool`` under a provider-backed factory.
    """
    idx = 0

    async def factory(**_kwargs: Any) -> asyncpg.Pool:
        nonlocal idx
        pool = fakes[idx]
        idx += 1
        return pool  # type: ignore[return-value]

    return factory


def _basic_conns(**kw: Any) -> WorkerConnections:
    base: dict[str, Any] = {
        "dispatcher_pool": _FakePool("dp"),
        "heartbeat_pool": _FakePool("hb"),
        "worker_pool": _FakePool("wk"),
        "notify_conn": _FakeConn(),
        "leader_conn": _FakeConn(),
    }
    base.update(kw)
    # WorkerConnections rejects concrete + factory for the same role.
    for role in ("dispatcher_pool", "heartbeat_pool", "worker_pool", "notify_conn", "leader_conn"):
        if f"{role}_factory" in kw:
            base[role] = None
    return WorkerConnections(**base)


async def _run_coordinator(
    deps: WorkerDeps,
    shutdown: asyncio.Event,
    **kw: Any,
) -> asyncio.Task[None]:
    """Start the coordinator as a task."""
    return asyncio.create_task(_reload_coordinator_loop(deps, shutdown, **kw))


async def _stop(task: asyncio.Task[None], shutdown: asyncio.Event) -> None:
    shutdown.set()
    await asyncio.wait_for(task, timeout=2.0)


class _CoordinatorClock:
    """Deterministic monotonic clock and sleep driver scoped to ``_bootstrap``."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, start: float = 0.0) -> None:
        self.now = start
        self.timers: list[tuple[float, asyncio.Event, asyncio.Event]] = []
        self.armed: asyncio.Queue[tuple[float, float]] = asyncio.Queue()

        async def controlled_sleep(seconds: float) -> None:
            deadline = self.now + seconds
            fired = asyncio.Event()
            cancelled = asyncio.Event()
            self.timers.append((deadline, fired, cancelled))
            self.armed.put_nowait((seconds, deadline))
            try:
                await fired.wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        patch_ns(monkeypatch, bootstrap_mod, "time", monotonic=lambda: self.now)
        patch_ns(monkeypatch, bootstrap_mod, "asyncio", sleep=controlled_sleep)

    async def next_armed(self) -> tuple[float, float]:
        """Return ``(seconds, deadline)`` for the next armed sleep."""
        try:
            return await asyncio.wait_for(self.armed.get(), timeout=5.0)
        except TimeoutError:
            raise AssertionError("the coordinator never armed a timer") from None

    def advance_to(self, target: float) -> None:
        """Move virtual time forward and fire any timers whose deadline arrived."""
        assert target >= self.now
        self.now = target
        for deadline, fired, _cancelled in self.timers:
            if deadline <= self.now:
                fired.set()


# ── Event-driven reload ────────────────────────────────────────────────


async def test_coordinator_reloads_on_event_and_clears_it() -> None:
    """Setting reload_event triggers a real reload and clears the event."""
    settings = _make_settings()
    old_worker = _FakePool("old-worker")
    new_worker = _FakePool("new-worker")
    conns = _basic_conns(worker_pool_factory=_make_pool_factory([old_worker, new_worker]))
    async with open_worker_deps(settings, connections=conns) as deps:
        shutdown = asyncio.Event()
        task = await _run_coordinator(deps, shutdown)

        deps.reload_event.set()
        # The reload swaps deps.worker_pool and only then spawns the old
        # pool's background drain, so the old pool's closed event is a
        # bounded wait that cannot resume before the swap has landed.
        await wait_for(old_worker.closed_event, timeout=5.0)
        assert (
            deps.worker_pool is cast(object, new_worker)
        )  # Why: pool typed asyncpg.Pool; _FakePool has no type overlap, so plain `is` trips pyright's no-overlap check.
        assert not deps.reload_event.is_set()

        await _stop(task, shutdown)


async def test_coordinator_exits_on_shutdown() -> None:
    """The coordinator returns promptly when shutdown is set."""
    settings = _make_settings()
    async with open_worker_deps(settings, connections=_basic_conns()) as deps:
        shutdown = asyncio.Event()
        task = await _run_coordinator(deps, shutdown)
        shutdown.set()
        await asyncio.wait_for(task, timeout=2.0)


async def test_coordinator_reloads_exactly_once_per_trigger(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One trigger → exactly one reload_credentials call. (Regression: a
    leftover second call reloaded twice per event, re-fetching credentials
    and double-draining pools on every SIGHUP.)"""
    settings = _make_settings()
    async with open_worker_deps(settings, connections=_basic_conns()) as deps:
        shutdown = asyncio.Event()
        first_reload_started = asyncio.Event()
        second_reload_started = asyncio.Event()
        reload_calls = 0

        def _on_reload_call(*_args: object, **_kwargs: object) -> tuple[list[str], list[str]]:
            # Why a side_effect: the observable is "the coordinator made
            # its Nth reload_credentials call" - the event fires at the
            # exact point that flips, so the waits below never race the
            # coordinator's loop under load. Accepts (and ignores) the
            # call args mock passes through, and returns the mock's
            # contract value (reloaded, failed) for the coordinator.
            nonlocal reload_calls
            reload_calls += 1
            if reload_calls == 1:
                first_reload_started.set()
            else:
                second_reload_started.set()
            return ([], [])

        mock_reload = AsyncMock(return_value=([], []), side_effect=_on_reload_call)
        monkeypatch.setattr("taskq.worker.deps.reload_credentials", mock_reload)

        task = await _run_coordinator(deps, shutdown)
        deps.reload_event.set()
        await wait_for(first_reload_started, timeout=5.0)
        # Exact-once is safe to assert here without further settling: the
        # event fires inside the coordinator's own step, and a buggy
        # back-to-back second call would run in that same continuation
        # (before the coordinator suspends) - i.e. before this test task
        # can resume.
        assert mock_reload.await_count == 1

        deps.request_reload()
        await wait_for(second_reload_started, timeout=5.0)
        assert mock_reload.await_count == 2

        await _stop(task, shutdown)


async def test_coordinator_honors_sighup_arriving_during_failed_reload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SIGHUP arriving while a reload is FAILING must not be discarded -
    the operator's retry signal is the only recovery path when credentials
    are expiring."""
    settings = _make_settings()
    async with open_worker_deps(settings, connections=_basic_conns()) as deps:
        shutdown = asyncio.Event()
        gate = asyncio.Event()
        second_call_seen = asyncio.Event()
        calls = 0

        async def flaky_reload(_deps: WorkerDeps, **_kw: object) -> tuple[list[str], list[str]]:
            nonlocal calls
            calls += 1
            if calls == 1:
                # Simulate a slow, failing reload; SIGHUP arrives mid-flight.
                gate.set()
                await asyncio.sleep(0.05)
                raise RuntimeError("simulated reload failure")
            # Why an event at the point reached: "the coordinator honored
            # the mid-failure SIGHUP with a follow-up reload" is exactly
            # "the second call started" - awaiting it is bounded and never
            # a fixed sleep racing the coordinator under load.
            second_call_seen.set()
            return ([], [])

        monkeypatch.setattr("taskq.worker.deps.reload_credentials", flaky_reload)

        task = await _run_coordinator(deps, shutdown)
        deps.reload_event.set()
        await gate.wait()  # first reload in flight
        deps.reload_event.set()  # operator retry during the failure

        await wait_for(second_call_seen, timeout=5.0)
        assert calls >= 2

        await _stop(task, shutdown)


async def test_coordinator_skips_reload_during_shutdown_orchestration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SIGHUP arriving while the worker is draining must be a no-op -
    reloading would churn pools and let the leader watchdog re-acquire
    leadership mid-shutdown."""
    settings = _make_settings()
    async with open_worker_deps(settings, connections=_basic_conns()) as deps:
        shutdown = asyncio.Event()
        mock_reload = AsyncMock(return_value=([], []))
        monkeypatch.setattr("taskq.worker.deps.reload_credentials", mock_reload)

        deps.shutdown_phase = ShutdownPhase.DRAINING
        task = await _run_coordinator(deps, shutdown)
        deps.reload_event.set()
        # Poll-asserted, not a bare sleep: the contract is the draining phase
        # consumes the reload event (clears it) without awaiting the reload.
        # 2.0 s = generous loop-turn slack for the coordinator to reach the
        # consume; the regression this pins (reload awaited during draining,
        # or the event retried forever) leaves it set, so the poll still
        # times out red.
        await wait_for_condition(
            lambda: not deps.reload_event.is_set(),
            description="the DRAINING coordinator to consume (clear) the reload event",
            timeout=2.0,
        )

        mock_reload.assert_not_awaited()
        assert not deps.reload_event.is_set()  # consumed, not retried forever

        await _stop(task, shutdown)


# ── Interval-driven reload (signal-less platforms / scheduled rotation) ─


async def test_coordinator_interval_triggers_reload_without_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With reload_interval set, reloads fire on the timer alone - the
    rotation path for Windows and for hands-off scheduled rotation."""
    settings = _make_settings(TASKQ_RELOAD_INTERVAL="0.05")
    async with open_worker_deps(settings, connections=_basic_conns()) as deps:
        shutdown = asyncio.Event()
        interval_reload_fired = asyncio.Event()

        def _on_reload_call(*_args: object, **_kwargs: object) -> tuple[list[str], list[str]]:
            # Why a side_effect: "the interval timer fired a reload" is
            # exactly "reload_credentials was called" - the event fires at
            # that point, so the wait below never races the timer or the
            # coordinator's loop under load. Accepts (and ignores) the
            # call args mock passes through, and returns the mock's
            # contract value (reloaded, failed) for the coordinator.
            interval_reload_fired.set()
            return ([], [])

        mock_reload = AsyncMock(return_value=([], []), side_effect=_on_reload_call)
        monkeypatch.setattr("taskq.worker.deps.reload_credentials", mock_reload)

        task = await _run_coordinator(deps, shutdown)
        await wait_for(interval_reload_fired, timeout=5.0)
        mock_reload.assert_awaited()

        await _stop(task, shutdown)


async def test_coordinator_derives_its_timer_from_the_granted_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no TASKQ_RELOAD_INTERVAL, a worker pool built through a
    provider that reports a lease is rebuilt at half that lease's TTL: the
    provider is asked once at bootstrap and again on the derived tick, with
    no signal sent."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=0.2)
    fakes = [_FakePool("wk-1"), _FakePool("wk-2"), _FakePool("wk-3")]
    monkeypatch.setattr(asyncpg, "create_pool", _make_pool_factory(fakes))
    factory = make_pg_pool_factory(
        "postgresql://fake:fake@fake:5432/fake",
        provider,
        reload_schedule=ReloadSchedule(configured=settings.reload_interval),
    )
    conns = _basic_conns(worker_pool_factory=factory)
    with structlog.testing.capture_logs() as logs:
        async with open_worker_deps(settings, connections=conns) as deps:
            assert provider.fetch_calls == 1
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            await wait_for(fakes[0].closed_event, timeout=5.0)
            assert provider.fetch_calls >= 2
            assert deps.worker_pool is not cast(object, fakes[0])
            await _stop(task, shutdown)
    derived = [e for e in logs if e["event"] == "reload-interval-derived-from-lease"]
    assert len(derived) == 1
    assert derived[0]["reload_interval"] == pytest.approx(0.1)
    assert derived[0]["lease_duration"] == pytest.approx(0.2)


async def test_coordinator_adopts_a_shared_legacy_schedule_without_a_worker_override() -> None:
    """A unanimous legacy declaration carries its configured worker cadence.

    ``build_worker_connections`` accepts every ``ReloadSchedule``, not only
    capped ones. With no separate ``TASKQ_RELOAD_INTERVAL`` override, wrapping
    the shared legacy schedule in an unconfigured parent would silence its
    interval entirely when the provider reports no lease duration.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=None)
    declared = ReloadSchedule(configured=600.0)
    fakes = [_FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=declared,
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            schedule = _worker_reload_schedule(deps)

    assert schedule.interval == 600.0


@pytest.mark.parametrize("other_cap_by_lease", [False, True], ids=["legacy", "capped"])
async def test_coordinator_honours_a_legacy_interval_beside_an_unconfigured_schedule(
    other_cap_by_lease: bool,
) -> None:
    """An unconfigured slot-pool schedule must not erase the roles' cadence.

    A different explicit slot-pool provider deliberately keeps its own default
    schedule. That unconfigured schedule must not erase the legacy configured
    interval another factory declares by composing an unconfigured parent. The
    same rule holds when the other factory declares a capped schedule.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=None)
    fakes = [_FakePool("dp-1"), _FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        dispatcher_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=ReloadSchedule(configured=600.0),
        )
        worker_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=ReloadSchedule(cap_by_lease=other_cap_by_lease),
        )
        async with open_worker_deps(
            settings,
            connections=_basic_conns(
                dispatcher_pool_factory=dispatcher_factory,
                worker_pool_factory=worker_factory,
            ),
        ) as deps:
            schedule = _worker_reload_schedule(deps)

    assert schedule.interval == 600.0
    assert schedule.cap_by_lease is other_cap_by_lease


@pytest.mark.parametrize(
    ("worker_interval", "declared_interval", "lease_duration", "expected_interval", "derived"),
    [
        pytest.param(None, 600.0, 3600, 600.0, False, id="declared_ceiling"),
        pytest.param("600", 600.0, 120, 60.0, True, id="matching_interval"),
    ],
)
async def test_coordinator_preserves_a_shared_capped_schedule(
    worker_interval: str | None,
    declared_interval: float | None,
    lease_duration: float,
    expected_interval: float,
    derived: bool,
) -> None:
    """The worker adopts a shared capped schedule without an override or
    with a matching interval, rather than wrapping away the active-lease cap."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings(
        **({} if worker_interval is None else {"TASKQ_RELOAD_INTERVAL": worker_interval})
    )
    provider = LeaseProvider(lease_duration=lease_duration)
    fakes = [_FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=ReloadSchedule(configured=declared_interval, cap_by_lease=True),
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            schedule = _worker_reload_schedule(deps)
            assert schedule.interval == expected_interval
            assert schedule.derived is derived
            assert schedule.lease_duration == lease_duration
            with structlog.testing.capture_logs() as logs:
                shutdown = asyncio.Event()
                task = await _run_coordinator(deps, shutdown)
                await _stop(task, shutdown)

    startup_events = [e for e in logs if e["event"] == "reload-interval-derived-from-lease"]
    if not derived:
        assert startup_events == []
        return
    assert len(startup_events) == 1
    assert startup_events[0]["configured_interval"] == 600.0
    assert startup_events[0]["cap_by_lease"] is True
    assert "TASKQ_RELOAD_INTERVAL is unset" not in startup_events[0]["reason"]


async def test_a_worker_interval_that_conflicts_warns_over_the_declared_ceiling() -> None:
    """A fleet-wide TASKQ_RELOAD_INTERVAL wins over a shared capped schedule,
    and the worker says so: the composed cadence is the setting alone - the
    lease the factory recorded no longer tightens it - instead of the
    wrapping silently dropping the ceiling the embedder declared."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings(TASKQ_RELOAD_INTERVAL="600")
    provider = LeaseProvider(lease_duration=120)
    declared = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    fakes = [_FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=declared,
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            with structlog.testing.capture_logs() as logs:
                schedule = _worker_reload_schedule(deps)
            # While the pool is live its declared ledger tightens to the lease;
            # the composed cadence the worker arms on does not.
            assert declared.interval == 60.0

    assert schedule.configured == 600.0
    assert schedule.cap_by_lease is False
    assert schedule.sources == (declared,)
    assert schedule.interval == 600.0
    overridden = [e for e in logs if e["event"] == "pg-lease-cap-overridden"]
    assert len(overridden) == 1
    assert overridden[0]["role"] == "worker"
    assert overridden[0]["reload_interval"] == 600.0
    assert overridden[0]["configured_interval"] == 3600.0


async def test_coordinator_preserves_capped_ceilings_across_factory_schedules() -> None:
    """Composing factories must not discard the ceilings their capped schedules declare."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=None)
    capped = ReloadSchedule(configured=600.0, cap_by_lease=True)
    fakes = [_FakePool("dp-1"), _FakePool("hb-1"), _FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        dispatcher_factory = make_pg_pool_factory("postgresql://fake:fake@fake:5432/fake", provider)
        worker_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=capped
        )
        heartbeat_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=capped
        )
        async with open_worker_deps(
            settings,
            connections=_basic_conns(
                dispatcher_pool_factory=dispatcher_factory,
                worker_pool_factory=worker_factory,
                heartbeat_pool_factory=heartbeat_factory,
            ),
        ) as deps:
            schedule = _worker_reload_schedule(deps)

    assert schedule.interval == 600.0
    assert schedule.derived is False


@pytest.mark.parametrize(
    "second_cap_by_lease",
    [
        pytest.param(True, id="both_capped"),
        pytest.param(False, id="capped_and_legacy"),
    ],
)
async def test_coordinator_preserves_cap_across_distinct_schedules_when_interval_matches(
    second_cap_by_lease: bool,
) -> None:
    """Multiple distinct schedules whose configured interval all match
    ``TASKQ_RELOAD_INTERVAL`` compose without overriding or discarding
    ``cap_by_lease`` (for example, a capped role schedule alongside a legacy
    slot-pool schedule on the same 600s interval)."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings(TASKQ_RELOAD_INTERVAL="600")
    provider = LeaseProvider(lease_duration=120.0)
    first = ReloadSchedule(configured=600.0, cap_by_lease=True)
    second = ReloadSchedule(configured=600.0, cap_by_lease=second_cap_by_lease)
    fakes = [_FakePool("dp-1"), _FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        dispatcher_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=first,
        )
        worker_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=second,
        )
        async with open_worker_deps(
            settings,
            connections=_basic_conns(
                dispatcher_pool_factory=dispatcher_factory,
                worker_pool_factory=worker_factory,
            ),
        ) as deps:
            with structlog.testing.capture_logs() as logs:
                composed = _worker_reload_schedule(deps)
            assert composed.cap_by_lease is True
            assert composed.configured == 600.0
            assert composed.interval == 60.0

    warnings = [entry for entry in logs if entry["event"] == "pg-lease-cap-overridden"]
    assert warnings == []


async def test_coordinator_overrides_multiple_schedules_when_interval_conflicts() -> None:
    """When ``TASKQ_RELOAD_INTERVAL`` differs from at least one declared
    schedule, the explicit override still wins and warns on each capped source."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings(TASKQ_RELOAD_INTERVAL="600")
    provider = LeaseProvider(lease_duration=120.0)
    matching = ReloadSchedule(configured=600.0, cap_by_lease=True)
    conflicting = ReloadSchedule(configured=900.0, cap_by_lease=True)
    fakes = [_FakePool("dp-1"), _FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        dispatcher_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=matching,
        )
        worker_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=conflicting,
        )
        async with open_worker_deps(
            settings,
            connections=_basic_conns(
                dispatcher_pool_factory=dispatcher_factory,
                worker_pool_factory=worker_factory,
            ),
        ) as deps:
            with structlog.testing.capture_logs() as logs:
                composed = _worker_reload_schedule(deps)
            assert composed.cap_by_lease is False
            assert composed.configured == 600.0
            assert composed.interval == 600.0

    warnings = [entry for entry in logs if entry["event"] == "pg-lease-cap-overridden"]
    assert len(warnings) == 2


@pytest.mark.parametrize(
    ("dispatcher_ceiling", "worker_ceiling", "lease_duration", "expected_interval", "derived"),
    [
        pytest.param(300.0, 600.0, None, 300.0, False, id="tightest_ceiling"),
        pytest.param(None, 600.0, None, 600.0, False, id="one_declares_a_ceiling"),
        pytest.param(None, None, None, None, False, id="no_ceiling_declared"),
        pytest.param(600.0, 600.0, 120, 60.0, True, id="active_lease_under_the_ceiling"),
    ],
)
async def test_coordinator_composes_several_capped_declarations(
    dispatcher_ceiling: float | None,
    worker_ceiling: float | None,
    lease_duration: float | None,
    expected_interval: float | None,
    derived: bool,
) -> None:
    """Every capped factory keeps overriding its own ceiling with the lease it
    is serving, so a composite of several takes the tightest ceiling they
    declare and still follows an active lease below it. A capped declaration
    without a ceiling contributes none, and a set with none leaves the timer
    off rather than inventing a cadence."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=lease_duration)
    fakes = [_FakePool("dp-1"), _FakePool("wk-1")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        dispatcher_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=ReloadSchedule(configured=dispatcher_ceiling, cap_by_lease=True),
        )
        worker_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=ReloadSchedule(configured=worker_ceiling, cap_by_lease=True),
        )
        async with open_worker_deps(
            settings,
            connections=_basic_conns(
                dispatcher_pool_factory=dispatcher_factory,
                worker_pool_factory=worker_factory,
            ),
        ) as deps:
            schedule = _worker_reload_schedule(deps)
            assert schedule.interval == expected_interval
            assert schedule.derived is derived


async def test_coordinator_rearms_when_an_out_of_band_build_tightens_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A notify/leader reconnect can shorten the lease while the coordinator sleeps.

    The coordinator must pull the parked deadline in to the newly tightened
    interval; otherwise the fresh pair can expire before the previous, longer
    timer fires.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=7200)
    schedule = ReloadSchedule(cap_by_lease=True)
    with patch.object(asyncpg, "create_pool", _make_pool_factory([_FakePool("wk-1")])):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            assert schedule.interval == 3600.0
            clock = _CoordinatorClock(monkeypatch)
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            try:
                assert await clock.next_armed() == (3600.0, 3600.0)

                # A health-check reconnect or leader open records outside the
                # coordinator's own reload call while its timer is parked.
                clock.advance_to(10.0)
                schedule.record(
                    PgCredential(password="pw", username="notify", lease_duration=120),
                    source="notify",
                )
                assert schedule.interval == 60.0
                assert await clock.next_armed() == (60.0, 70.0)
            finally:
                await _stop(task, shutdown)


async def test_coordinator_rearms_when_an_out_of_band_release_relaxes_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Releasing a short lease keeps the armed deadline monotone, adopts the
    recovered cadence after the next reload, and disarms when no lease remains.

    A change is not a reload request, so relaxing does not rebuild immediately
    and never postpones an already-armed deadline.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory, release_active_lease

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=120)
    schedule = ReloadSchedule(cap_by_lease=True)
    worker_pool = _FakePool("wk-1")
    rebuilt_pool = _FakePool("wk-2")
    with patch.object(asyncpg, "create_pool", _make_pool_factory([worker_pool, rebuilt_pool])):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            assert schedule.interval == 60.0
            clock = _CoordinatorClock(monkeypatch)
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            try:
                assert await clock.next_armed() == (60.0, 60.0)

                # Out of band, a shorter-lived resource appears and pulls the
                # deadline in from t=60 to t=20.
                clock.advance_to(5.0)
                schedule.record(
                    PgCredential(password="pw", username="notify", lease_duration=30),
                    source="notify",
                )
                assert await clock.next_armed() == (15.0, 20.0)

                # Releasing it relaxes the schedule back to 60s, but the
                # already-armed deadline at t=20 stays monotone (never postponed).
                clock.advance_to(10.0)
                schedule.release(source="notify")
                assert schedule.interval == 60.0
                assert await clock.next_armed() == (10.0, 20.0)

                # A re-arm is not a reload: nothing was rebuilt yet.
                assert (
                    deps.worker_pool is cast(object, worker_pool)
                )  # Why: pool typed asyncpg.Pool; _FakePool has no type overlap, so plain `is` trips pyright's no-overlap check.

                # Once the armed deadline fires, the reload resets the timer to
                # the recovered 60s cadence.
                clock.advance_to(20.0)
                await wait_for(worker_pool.closed_event, timeout=5.0)
                assert await clock.next_armed() == (60.0, 80.0)

                # Releasing the final active lease leaves no interval and
                # disarms the timer completely.
                last_cancelled = clock.timers[-1][2]
                release_active_lease(factory)
                assert schedule.interval is None
                await wait_for(last_cancelled, timeout=5.0)
                for _ in range(5):
                    await asyncio.sleep(0)
                assert clock.armed.empty()

                # A later lease arms a fresh timer again from the disarmed state.
                clock.advance_to(100.0)
                schedule.record(
                    PgCredential(password="pw", username="notify", lease_duration=90),
                    source="notify",
                )
                assert await clock.next_armed() == (45.0, 145.0)
            finally:
                await _stop(task, shutdown)


async def test_an_unrelated_lease_change_does_not_postpone_the_current_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A longer lease on another resource must not restart the short pair's timer.

    The effective interval is still 60 seconds, so the rebuild already due at t=60
    must remain due there. Restarting that interval at t=50 moves it to t=110;
    repeated unrelated reconnects could then postpone the short pair past its TTL.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=120)
    schedule = ReloadSchedule(cap_by_lease=True)
    with patch.object(asyncpg, "create_pool", _make_pool_factory([_FakePool("wk-1")])):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            clock = _CoordinatorClock(monkeypatch)
            reload_called = asyncio.Event()

            async def record_reload(
                _deps: WorkerDeps, **_kwargs: object
            ) -> tuple[list[str], list[str]]:
                reload_called.set()
                return [], []

            monkeypatch.setattr("taskq.worker.deps.reload_credentials", record_reload)
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            try:
                assert await clock.next_armed() == (60.0, 60.0)
                assert schedule.interval == 60.0

                clock.advance_to(50.0)
                schedule.record(
                    PgCredential(password="pw", username="leader", lease_duration=7200),
                    source="leader",
                )
                assert schedule.interval == 60.0
                assert await clock.next_armed() == (10.0, 60.0)

                clock.advance_to(60.0)
                await wait_for(reload_called, timeout=5.0)
            finally:
                await _stop(task, shutdown)


async def test_relaxing_a_transient_lease_does_not_outlive_the_remaining_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Re-arming after a transient short lease leaves must never postpone the
    armed deadline.

    A short-lived resource can appear and leave between the live resource's
    reloads; keeping the deadline monotone ensures the live resource is still
    rebuilt at its original deadline before its TTL expires.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=100)
    schedule = ReloadSchedule(cap_by_lease=True)
    with patch.object(asyncpg, "create_pool", _make_pool_factory([_FakePool("wk-1")])):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            clock = _CoordinatorClock(monkeypatch)
            reload_called = asyncio.Event()

            async def record_reload(
                _deps: WorkerDeps, **_kwargs: object
            ) -> tuple[list[str], list[str]]:
                reload_called.set()
                return [], []

            monkeypatch.setattr("taskq.worker.deps.reload_credentials", record_reload)
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            try:
                assert await clock.next_armed() == (50.0, 50.0)
                assert schedule.interval == 50.0

                # A transient 60-second lease arrives at t=40, then leaves at
                # t=45. Neither event postpones the t=50 rebuild deadline.
                clock.advance_to(40.0)
                schedule.record(
                    PgCredential(password="pw", username="transient", lease_duration=60),
                    source="transient",
                )
                assert await clock.next_armed() == (10.0, 50.0)

                clock.advance_to(45.0)
                schedule.release(source="transient")
                assert await clock.next_armed() == (5.0, 50.0)

                clock.advance_to(50.0)
                await wait_for(reload_called, timeout=5.0)
            finally:
                await _stop(task, shutdown)


async def test_repeated_transient_leases_do_not_postpone_the_reload_past_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated flapping transient leases must never walk an armed deadline
    forward past the live pinned pair's expiry.

    When a transient short lease arrives close enough to an existing deadline
    that the deadline stays unchanged, its subsequent release must leave the
    deadline untouched rather than adding an unabsorbed interval delta.
    """
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=100)
    schedule = ReloadSchedule(cap_by_lease=True)
    with patch.object(asyncpg, "create_pool", _make_pool_factory([_FakePool("wk-1")])):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=factory)
        ) as deps:
            clock = _CoordinatorClock(monkeypatch)
            reload_called = asyncio.Event()

            async def record_reload(
                _deps: WorkerDeps, **_kwargs: object
            ) -> tuple[list[str], list[str]]:
                reload_called.set()
                return [], []

            monkeypatch.setattr("taskq.worker.deps.reload_credentials", record_reload)
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            try:
                assert await clock.next_armed() == (50.0, 50.0)
                assert schedule.interval == 50.0

                # Three flapping 60-second transient leases arrive and leave
                # within the final 30 seconds before t=50. Each arrival has
                # now + 30 > 50, so every arrival and release must keep the
                # rebuild deadline pinned at t=50 (well before the 100s expiry).
                for appear_at, leave_at in ((25.0, 28.0), (32.0, 35.0), (40.0, 45.0)):
                    clock.advance_to(appear_at)
                    schedule.record(
                        PgCredential(password="pw", username="transient", lease_duration=60),
                        source="transient",
                    )
                    assert await clock.next_armed() == (50.0 - appear_at, 50.0)

                    clock.advance_to(leave_at)
                    schedule.release(source="transient")
                    assert await clock.next_armed() == (50.0 - leave_at, 50.0)

                clock.advance_to(50.0)
                await wait_for(reload_called, timeout=5.0)
            finally:
                await _stop(task, shutdown)


async def test_coordinator_rearms_when_a_rejected_rebuild_restores_the_live_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reconnect can wake the coordinator with its new lease and then fail LISTEN.

    The optimistic longer lease must not postpone the armed deadline, and once
    the unpublished replacement rolls back, the live connection's shorter
    cadence is restored for subsequent reloads.
    """
    from taskq.auth import (
        ReloadSchedule,
        make_dedicated_conn_factory,
        make_pg_pool_factory,
        rollback_unpublished_lease,
    )

    settings = _make_settings()
    schedule = ReloadSchedule(cap_by_lease=True)
    pool_provider = LeaseProvider(lease_duration=7200)
    notify_provider = LeaseProvider(lease_duration=120)
    with (
        patch.object(asyncpg, "create_pool", _make_pool_factory([_FakePool("wk-1")])),
        patch.object(asyncpg, "connect", AsyncMock(return_value=_FakeConn())),
    ):
        pool_factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            pool_provider,
            reload_schedule=schedule,
        )
        notify_factory = make_dedicated_conn_factory(
            "postgresql://fake:fake@fake:5432/fake",
            notify_provider,
            reload_schedule=schedule,
        )
        async with open_worker_deps(
            settings, connections=_basic_conns(worker_pool_factory=pool_factory)
        ) as deps:
            with rollback_unpublished_lease(notify_factory):
                await notify_factory()
            assert schedule.interval == 60.0

            clock = _CoordinatorClock(monkeypatch)
            reload_called = asyncio.Event()

            async def record_reload(
                _deps: WorkerDeps, **_kwargs: object
            ) -> tuple[list[str], list[str]]:
                reload_called.set()
                return [], []

            monkeypatch.setattr("taskq.worker.deps.reload_credentials", record_reload)
            shutdown = asyncio.Event()
            task = await _run_coordinator(deps, shutdown)
            replacement_built = asyncio.Event()
            reject_replacement = asyncio.Event()

            async def build_then_refuse_notify_conn() -> None:
                with rollback_unpublished_lease(notify_factory):
                    await notify_factory()
                    replacement_built.set()
                    await reject_replacement.wait()
                    raise RuntimeError("LISTEN failed")

            refused: asyncio.Task[None] | None = None
            try:
                assert await clock.next_armed() == (60.0, 60.0)

                clock.advance_to(10.0)
                notify_provider.lease_duration = 7200
                refused = asyncio.create_task(build_then_refuse_notify_conn())
                await asyncio.wait_for(replacement_built.wait(), timeout=5.0)
                assert schedule.interval == 3600.0
                # Monotone: the unpublished 7200s lease never postpones t=60.
                assert await clock.next_armed() == (50.0, 60.0)

                clock.advance_to(15.0)
                reject_replacement.set()
                with pytest.raises(RuntimeError, match="LISTEN failed"):
                    await refused

                assert schedule.interval == 60.0
                assert await clock.next_armed() == (45.0, 60.0)

                # When t=60 arrives, the reload resets onto the restored 60s
                # cadence rather than the rejected 3600s lease.
                clock.advance_to(60.0)
                await wait_for(reload_called, timeout=5.0)
                assert await clock.next_armed() == (60.0, 120.0)
            finally:
                reject_replacement.set()
                if refused is not None:
                    with pytest.raises(RuntimeError, match="LISTEN failed"):
                        await refused
                await _stop(task, shutdown)


async def test_coordinator_has_no_timer_when_no_lease_and_no_interval() -> None:
    """A username-bearing provider that reports no lease, with no
    TASKQ_RELOAD_INTERVAL, leaves the coordinator waiting on SIGHUP alone:
    the pool build warned, and nothing rebuilds by itself."""
    from taskq.auth import ReloadSchedule, make_pg_pool_factory

    settings = _make_settings()
    provider = LeaseProvider(lease_duration=None)
    fakes = [_FakePool("wk-1"), _FakePool("wk-2")]
    with patch.object(asyncpg, "create_pool", _make_pool_factory(fakes)):
        factory = make_pg_pool_factory(
            "postgresql://fake:fake@fake:5432/fake",
            provider,
            reload_schedule=ReloadSchedule(configured=settings.reload_interval),
        )
        with structlog.testing.capture_logs() as logs:
            async with open_worker_deps(
                settings, connections=_basic_conns(worker_pool_factory=factory)
            ) as deps:
                shutdown = asyncio.Event()
                task = await _run_coordinator(deps, shutdown)
                await asyncio.sleep(0.1)
                assert provider.fetch_calls == 1
                assert not fakes[0].closed
                await _stop(task, shutdown)
    assert any(e["event"] == "pg-lease-pair-pinned-without-reload" for e in logs)
    assert not any(e["event"] == "reload-interval-derived-from-lease" for e in logs)


async def test_request_reload_sets_the_event() -> None:
    """deps.request_reload() is the programmatic trigger for embedders."""
    settings = _make_settings()
    async with open_worker_deps(settings, connections=_basic_conns()) as deps:
        assert not deps.reload_event.is_set()
        deps.request_reload()
        assert deps.reload_event.is_set()


# ── di loop-scope refresh ──────────────────────────────────────────────


async def _bootstrap_loop_scope_with_pool(pool: object) -> LoopScope:
    """Register asyncpg.Pool at LOOP scope and bootstrap a LoopScope."""

    async def _stub_resolver(func: object, **kw: object) -> dict[str, object]:
        return {}

    registry = ProviderRegistry()
    registry.register_value(asyncpg.Pool, Scope.LOOP, pool)
    loop_scope = LoopScope(resolver=_stub_resolver)  # type: ignore[arg-type]
    await loop_scope.bootstrap(registry, ProcessScope(resolver=_stub_resolver))  # type: ignore[arg-type]
    return loop_scope


async def test_coordinator_refreshes_di_pool_after_worker_reload() -> None:
    """After a successful worker-pool reload, DI consumers must resolve
    the NEW pool - otherwise actors injected with db: asyncpg.Pool hold a
    closed pool 5s after SIGHUP."""
    settings = _make_settings()
    old_worker = _FakePool("old-worker")
    new_worker = _FakePool("new-worker")
    conns = _basic_conns(worker_pool_factory=_make_pool_factory([old_worker, new_worker]))
    async with open_worker_deps(settings, connections=conns) as deps:
        loop_scope = await _bootstrap_loop_scope_with_pool(deps.worker_pool)
        shutdown = asyncio.Event()
        task = await _run_coordinator(
            deps, shutdown, loop_scope=loop_scope, refresh_worker_pool_di=True
        )

        deps.reload_event.set()
        # The old pool's background drain is spawned strictly after the
        # worker-pool swap, and the di cache refresh happens before the
        # coordinator suspends again - so the old pool's closed event is a
        # bounded wait that cannot resume before both have landed.
        await wait_for(old_worker.closed_event, timeout=5.0)
        assert loop_scope.get(asyncpg.Pool) is cast(object, new_worker)

        await _stop(task, shutdown)
        await loop_scope.shutdown()


async def test_coordinator_does_not_refresh_di_when_flag_off() -> None:
    """When the user registered their own asyncpg.Pool provider, the worker
    must not overwrite it after a reload."""
    settings = _make_settings()
    old_worker = _FakePool("old-worker")
    new_worker = _FakePool("new-worker")
    user_pool = _FakePool("user-pool")
    conns = _basic_conns(worker_pool_factory=_make_pool_factory([old_worker, new_worker]))
    async with open_worker_deps(settings, connections=conns) as deps:
        loop_scope = await _bootstrap_loop_scope_with_pool(user_pool)
        shutdown = asyncio.Event()
        task = await _run_coordinator(
            deps, shutdown, loop_scope=loop_scope, refresh_worker_pool_di=False
        )

        deps.reload_event.set()
        # Same witness as the di-refresh test: the old pool's drain runs
        # only after the swap, so its closed event is a bounded wait that
        # cannot resume before the swap has landed.
        await wait_for(old_worker.closed_event, timeout=5.0)
        assert (
            deps.worker_pool is cast(object, new_worker)
        )  # Why: pool typed asyncpg.Pool; _FakePool has no type overlap, so plain `is` trips pyright's no-overlap check.
        assert loop_scope.get(asyncpg.Pool) is user_pool  # untouched

        await _stop(task, shutdown)
        await loop_scope.shutdown()
