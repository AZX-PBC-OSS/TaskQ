"""Regression tests for worker watchdog and health safety invariants.

Each test validates a specific behavioral contract that was found violated
during review. These are permanent regression tests - they describe what
the code must do, not what a PR comment said.
"""

import asyncio
import contextlib
import os
import sys
import threading
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import pytest

from taskq.worker._watchdog import (
    LoopLiveness,
    ShutdownWatchdog,
)
from taskq.worker.deps import WorkerDeps
from tests._leader_stub_deps import stub_deps
from tests._ns_patch import module_ns_proxy
from tests._pg_capability_stub import pg_capability_checkout


class _ExitSentinelError(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(f"os._exit({code})")
        self.code = code


@pytest.fixture
def exit_codes(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    codes: list[int] = []

    def _fake_exit(code: int) -> None:
        codes.append(code)
        raise _ExitSentinelError(code)

    monkeypatch.setattr("taskq.worker._watchdog.os._exit", _fake_exit)
    return codes


def _clock(start: float = 0.0) -> tuple[list[float], Callable[[], float]]:
    t = [start]
    return t, lambda: t[0]


# ── Producer liveness must be forgotten when the loop exits during drain ─
#
# orchestrate_shutdown sets producer_stop_event in Phase 1 but shutdown_event
# only at the very end. The producer exits its while-loop (stops ticking)
# while loop_watchdog_loop is still running. Without forget("producer"),
# detector 2 sees a stale loop and kills the worker mid-drain.


async def test_producer_loop_forgets_liveness_registration_on_exit() -> None:
    """Behavioral pin for the drain fix: the REAL producer_loop must call
    liveness.forget('producer') when it exits. If the forget line in
    run.py is removed, the registration goes stale and detector 2 kills a
    normally-draining worker - this test fails without it."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.worker.deps import JobDmlWindow, WorkerDeps
    from taskq.worker.run import producer_loop

    t, clock = _clock()
    liveness = LoopLiveness(grace_factor=1.0, stale_floor=10.0, clock=clock)

    class _Backend:
        async def dispatch_batch(
            self,
            *,
            worker_id: object,
            queues: object,
            limit: object,
            lock_lease: object,
        ) -> list[object]:
            return []

    settings = SimpleNamespace(
        queues=["default"],
        lock_lease=30.0,
        notify_enabled=False,
        poll_interval=0.05,
        notify_poll_interval=0.05,
        max_concurrency=4,
    )
    deps = cast(
        WorkerDeps,
        SimpleNamespace(
            settings=settings,
            liveness=liveness,
            # The producer's availability subtracts active jobs.
            active_jobs=SimpleNamespace(count=lambda: 0, intent_count=lambda: 0),
            # The dispatch round brackets its claim in the DML window the
            # heartbeat reconciles against; this stand-in stands alone.
            job_dml_window=JobDmlWindow(),
        ),
    )
    local_queue: asyncio.Queue[object] = asyncio.Queue(maxsize=4)
    shutdown_event = asyncio.Event()
    producer_stop_event = asyncio.Event()

    task = asyncio.create_task(
        producer_loop(
            deps,
            local_queue,
            shutdown_event,
            producer_stop_event,
            backend=cast(Backend, _Backend()),
            worker_id=new_uuid(),
        )
    )
    try:
        for _ in range(100):
            if "producer" in liveness.ages():
                break
            await asyncio.sleep(0.01)
        assert "producer" in liveness.ages(), "producer must tick once per iteration"

        # Phase 1 of orchestrate_shutdown: stop the producer while the
        # rest of the worker keeps draining (shutdown_event not set).
        producer_stop_event.set()
        await asyncio.wait_for(task, timeout=5.0)

        assert "producer" not in liveness.ages(), (
            "producer_loop must forget its liveness registration on exit - "
            "a lingering registration goes stale during the drain and trips "
            "detector 2"
        )
        t[0] += 11.0  # past the staleness budget
        assert liveness.stale() == [], (
            f"detector 2 would trip on the exited producer: {liveness.stale()}"
        )
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


# ── LoopLiveness must be thread-safe ─────────────────────────────────────
#
# LoopLagWatchdog._armed() calls ages() from a daemon thread while the
# event-loop thread mutates _ticks via tick() and forget(). Without
# synchronization, ages() raises RuntimeError: dictionary changed size
# during iteration, the _run exception handler logs once, and detector 4
# is silently disabled for the life of the process.


def test_loopliveness_ages_thread_safe_against_concurrent_tick() -> None:
    old_interval = sys.getswitchinterval()
    sys.setswitchinterval(0.000001)
    try:
        liveness = LoopLiveness()
        liveness.tick("heartbeat", period=1.0)

        errors: list[Exception] = []
        stop = threading.Event()

        def _reader() -> None:
            while not stop.is_set():
                try:
                    liveness.ages()
                except RuntimeError as e:
                    errors.append(e)
                    return

        reader = threading.Thread(target=_reader, daemon=True)
        reader.start()

        for i in range(50_000):
            liveness.tick(f"loop_{i}", period=1.0)
            if errors:
                break

        stop.set()
        reader.join(timeout=5.0)

        assert not errors, f"ages() must be thread-safe against concurrent tick(): {errors}"
    finally:
        sys.setswitchinterval(old_interval)


def test_loopliveness_ages_thread_safe_against_concurrent_forget() -> None:
    old_interval = sys.getswitchinterval()
    sys.setswitchinterval(0.000001)
    try:
        liveness = LoopLiveness()
        for i in range(20):
            liveness.tick(f"loop_{i}", period=1.0)

        errors: list[Exception] = []
        stop = threading.Event()

        def _reader() -> None:
            while not stop.is_set():
                try:
                    liveness.ages()
                except RuntimeError as e:
                    errors.append(e)
                    return

        reader = threading.Thread(target=_reader, daemon=True)
        reader.start()

        for i in range(20):
            liveness.forget(f"loop_{i}")
            if errors:
                break

        stop.set()
        reader.join(timeout=2.0)

        assert not errors, f"ages() must be thread-safe against concurrent forget(): {errors}"
    finally:
        sys.setswitchinterval(old_interval)


def test_tick_age_gauge_callback_thread_safe_against_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The OTel observable-gauge callback runs on the SDK reader thread and
    reads the module-global _tick_age_cache while ages() and forget() mutate
    it. Same failure shape as the _ticks race: RuntimeError from a dict
    changing size mid-iteration, except it silently breaks the gauge
    instead of taking detector 4 down. The slow items() forces the collision
    window deterministically instead of relying on scheduler luck."""
    import taskq.worker._watchdog as mod

    class _SlowItemsDict(dict[str, float]):  # type: ignore[type-arg]
        def items(self) -> Iterator[tuple[str, float]]:  # type: ignore[override]
            for item in super().items():
                time.sleep(0.001)  # widen the iteration window: force a thread switch
                yield item

    monkeypatch.setattr(mod, "_tick_age_cache", _SlowItemsDict())

    liveness = LoopLiveness()
    for i in range(20):
        liveness.tick(f"loop_{i}", period=1.0)
    liveness.ages()  # populate the cache

    errors: list[Exception] = []
    stop = threading.Event()

    def _reader() -> None:
        while not stop.is_set():
            try:
                for _observation in mod._observe_tick_age(None):  # type: ignore[arg-type]
                    pass
            except RuntimeError as e:
                errors.append(e)
                return

    reader = threading.Thread(target=_reader, daemon=True)
    reader.start()

    for i in range(200):
        liveness.ages()
        liveness.forget(f"loop_{i % 20}")
        liveness.tick(f"loop_{i % 20}", period=1.0)
        if errors:
            break

    stop.set()
    reader.join(timeout=10.0)

    assert not errors, (
        f"the tick-age gauge callback must be thread-safe against ages()/forget(): {errors}"
    )


# ── trip() must flush OTel metrics before os._exit ───────────────────────
#
# os._exit skips atexit handlers and finalizers, so the OTel SDK's periodic
# exporter never runs. The watchdog_trips_total increment is lost, meaning
# you cannot alert on watchdog trips - the primary thing you'd alert on.
# trip() must call force_flush before exiting, and must still exit when the
# provider has no flush capability.


async def test_trip_flushes_metrics_before_force_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import _watchdog as mod

    events: list[str] = []

    class _Provider:
        def force_flush(self, timeout_millis: int = 30_000) -> bool:
            events.append("force_flush")
            return True

    def _fake_exit(code: int) -> None:
        events.append(f"exit:{code}")
        raise _ExitSentinelError(code)

    monkeypatch.setattr(
        mod, "os", module_ns_proxy(os, _exit=_fake_exit)
    )  # Why: patch where _watchdog looks up os, not the global module (tests/_ns_patch.py).
    monkeypatch.setattr(mod.otel_metrics, "get_meter_provider", lambda: _Provider())

    with pytest.raises(_ExitSentinelError):
        mod.trip("test-detector", "ordering check")

    assert events == ["force_flush", f"exit:{mod.EXIT_WATCHDOG}"], (
        "force_flush must run BEFORE os._exit or the watchdog_trips_total "
        f"increment is never exported. Got: {events}"
    )


async def test_trip_still_exits_when_meter_provider_cannot_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import _watchdog as mod

    events: list[str] = []

    def _fake_exit(code: int) -> None:
        events.append(f"exit:{code}")
        raise _ExitSentinelError(code)

    monkeypatch.setattr(
        mod, "os", module_ns_proxy(os, _exit=_fake_exit)
    )  # Why: patch where _watchdog looks up os, not the global module (tests/_ns_patch.py).
    monkeypatch.setattr(mod.otel_metrics, "get_meter_provider", lambda: object())

    with pytest.raises(_ExitSentinelError):
        mod.trip("test-detector", "no-op provider")

    assert events == [f"exit:{mod.EXIT_WATCHDOG}"], (
        f"A provider without force_flush must not block the exit. Got: {events}"
    )


async def test_trip_flush_is_bounded_against_a_hung_exporter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """force_flush has no usable timeout against a hung OTLP collector (the
    gRPC exporter ignores timeout_millis), so an
    unbounded flush would stall the force-exit it precedes, exactly when
    the process is already known to be wedged. The flush must run on a
    thread with a hard join deadline so trip() still exits promptly."""
    from taskq.worker import _watchdog as mod

    exporter_replied = threading.Event()

    class _HungProvider:
        def force_flush(self, timeout_millis: int = 30_000) -> bool:
            exporter_replied.wait()  # collector accepted the connection, never replies
            return True

    monkeypatch.setattr(mod.otel_metrics, "get_meter_provider", lambda: _HungProvider())
    monkeypatch.setattr(mod, "_METRICS_FLUSH_TIMEOUT_SECS", 0.2)

    codes: list[int] = []

    def _fake_exit(code: int) -> None:
        codes.append(code)
        raise _ExitSentinelError(code)

    monkeypatch.setattr(
        mod, "os", module_ns_proxy(os, _exit=_fake_exit)
    )  # Why: patch where _watchdog looks up os, not the global module (tests/_ns_patch.py).

    outcome: list[str] = []

    def _run() -> None:
        try:
            mod.trip("test-detector", "hung exporter")
        except _ExitSentinelError:
            outcome.append("exited")

    thread = threading.Thread(target=_run, daemon=True)
    started = time.monotonic()
    thread.start()
    try:
        thread.join(timeout=10.0)

        assert outcome == ["exited"], (
            "trip() must force-exit even when the exporter never answers; "
            "an unbounded force_flush turns the watchdog's exit into a second hang"
        )
        assert codes == [mod.EXIT_WATCHDOG]
        # Derived bound: the exporter's flush deadline (1s) bounds trip()'s
        # wait; 5.0 s = the deadline plus 4x loop/thread scheduling epsilon,
        # half the enclosing join(timeout=10.0) — the pin trips strictly
        # inside the guard, and the unbounded shape hung on the exporter
        # forever.
        assert time.monotonic() - started < 5.0, (
            f"trip() must not wait on the exporter beyond the flush deadline "
            f"(took {time.monotonic() - started:.1f}s)"
        )
    finally:
        exporter_replied.set()  # release the parked flush thread; do not leak it


# ── detector 4 (event-loop lag) must flush before its own exit path ─────
#
# _watch() does not go through trip(): it logs, dumps faulthandler frames,
# and calls os._exit inline. Without the same force_flush the
# watchdog_trips_total{detector="event-loop-lag"} increment is dropped:
# the trip you least want to be guessing about after the fact.


async def test_lag_watchdog_flushes_metrics_before_force_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import _watchdog as mod

    events: list[str] = []

    class _Provider:
        def force_flush(self, timeout_millis: int = 30_000) -> bool:
            events.append("force_flush")
            return True

    def _fake_exit(code: int) -> None:
        events.append(f"exit:{code}")
        raise _ExitSentinelError(code)

    monkeypatch.setattr(
        mod, "os", module_ns_proxy(os, _exit=_fake_exit)
    )  # Why: patch where _watchdog looks up os, not the global module (tests/_ns_patch.py).
    monkeypatch.setattr(mod.otel_metrics, "get_meter_provider", lambda: _Provider())
    monkeypatch.setattr(
        mod.faulthandler, "dump_traceback", lambda **_kwargs: None
    )  # keep test stderr readable; the frames are not under test

    t, clock = _clock()
    watchdog = mod.LoopLagWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(clock=clock),
        budget=30.0,
        warn_budget=100.0,  # above the terminal budget: the flush path under test is tier 2's
        startup_grace=0.0,  # armed immediately
        poll_interval=0.01,
        clock=clock,
    )
    t[0] = 100.0  # first poll sees 100s of lag, over the 30s budget

    with pytest.raises(_ExitSentinelError):
        watchdog._watch()

    assert events == ["force_flush", f"exit:{mod.EXIT_WATCHDOG}"], (
        "detector 4's inline exit path must flush metrics BEFORE os._exit, "
        f"same as trip(). Got: {events}"
    )


async def test_watchdog_trip_does_not_kill_the_test_process(
    intercepted_force_exits: list[tuple[str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A terminal watchdog trip in-process is a recorded event, not a dead
    pytest worker.

    The worker watchdog's contract is ``os._exit(EXIT_WATCHDOG)`` - right for a
    production worker, fatal for the harness: in-process the "worker" IS the
    pytest worker, so an un-intercepted trip kills the whole xdist node
    mid-suite, and the trip's dump is lost to the captured-output buffer a hard
    exit never flushes. Root ``conftest.py`` replaces ``os._exit`` for the test
    process: the dump goes to fd 2, the trip is recorded, and ``SystemExit``
    propagates in the calling thread instead. This pin drives the real detector
    through that seam on a fake clock - no wall-clock stall and no load lottery
    - and asserts the trip is both survivable and named.
    """
    from taskq.worker import _watchdog as mod

    seen_before = len(intercepted_force_exits)

    t, clock = _clock()
    watchdog = mod.LoopLagWatchdog(
        asyncio.get_running_loop(),
        mod.LoopLiveness(clock=clock),
        budget=0.3,
        warn_budget=30.0,  # above the terminal budget: the exit path under test is tier 2's
        startup_grace=0.0,  # armed immediately
        poll_interval=0.01,
        clock=clock,
    )
    t[0] = 1.0  # one beat-less second: past the budget, inside the warn budget

    # Let the real _watch loop poll once. If the terminal trip regresses, the
    # next wait stops the loop so the missing SystemExit fails immediately
    # instead of spinning on the fixed fake clock until pytest's outer timeout.
    waits = 0

    def _stop_after_one_poll(_timeout: float | None = None) -> bool:
        nonlocal waits
        waits += 1
        return waits > 1

    monkeypatch.setattr(watchdog._stop, "wait", _stop_after_one_poll)

    with pytest.raises(SystemExit):
        watchdog._watch()

    intercepted = intercepted_force_exits[seen_before:]
    assert intercepted, (
        "the watchdog trip was not intercepted - the detector never reached "
        "os._exit, so the seam's regression protection is vacuous"
    )
    code, site = intercepted[-1]
    assert code == str(mod.EXIT_WATCHDOG), (
        f"the intercepted exit code is not EXIT_WATCHDOG: {code!r} at {site}"
    )
    assert "_poll" in site, f"the trip must name the watchdog's caller frame: {site}"


def test_intercepted_force_exit_summary_does_not_depend_on_network_blocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A watchdog-only session still lists its intercepted exit and call site."""
    import conftest as root_conftest

    summary_lines: list[str] = []

    class _Terminal:
        def section(self, name: str, **_kwargs: object) -> None:
            summary_lines.append(name)

        def line(self, line: str) -> None:
            summary_lines.append(line)

    code = "2"
    site = "worker.py:100 (_poll)"
    monkeypatch.setattr(root_conftest, "_BLOCKED_ATTEMPTS", [])
    monkeypatch.setattr(root_conftest, "_WATCHDOG_FORCE_EXITS", [(code, site)])

    root_conftest.pytest_terminal_summary(_Terminal())  # type: ignore[arg-type]  # Why: the terminal reporter's section/line output surface is the behaviour under test.

    assert summary_lines == ["intercepted force-exits", f"  code={code} at {site}"]


async def test_trip_kills_isolated_pgids_before_force_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``trip()`` invokes ``kill_all_isolated_pgids()`` before ``os._exit``."""
    import signal

    from taskq.worker import _watchdog as mod

    events: list[tuple[object, ...]] = []
    pgid = 424242

    def _fake_killpg(target_pgid: int, sig: int) -> None:
        events.append(("killpg", target_pgid, sig))

    def _fake_exit(code: int) -> None:
        events.append(("exit", code))
        raise _ExitSentinelError(code)

    monkeypatch.setattr(mod, "os", module_ns_proxy(os, killpg=_fake_killpg, _exit=_fake_exit))
    monkeypatch.setattr(mod.otel_metrics, "get_meter_provider", lambda: object())

    mod.register_isolated_pgid(pgid)
    try:
        with pytest.raises(_ExitSentinelError):
            mod.trip("test-detector", "isolated pgid cleanup check")
    finally:
        mod.unregister_isolated_pgid(pgid)

    assert events == [("killpg", pgid, signal.SIGKILL), ("exit", mod.EXIT_WATCHDOG)]


async def test_lag_watchdog_kills_isolated_pgids_before_force_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``LoopLagWatchdog._poll()`` invokes ``kill_all_isolated_pgids()`` before ``os._exit``."""
    import signal

    from taskq.worker import _watchdog as mod

    events: list[tuple[object, ...]] = []
    pgid = 434343

    def _fake_killpg(target_pgid: int, sig: int) -> None:
        events.append(("killpg", target_pgid, sig))

    def _fake_exit(code: int) -> None:
        events.append(("exit", code))
        raise _ExitSentinelError(code)

    monkeypatch.setattr(mod, "os", module_ns_proxy(os, killpg=_fake_killpg, _exit=_fake_exit))
    monkeypatch.setattr(mod.otel_metrics, "get_meter_provider", lambda: object())
    monkeypatch.setattr(mod.faulthandler, "dump_traceback", lambda **_kwargs: None)

    t, clock = _clock()
    watchdog = mod.LoopLagWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(clock=clock),
        budget=30.0,
        warn_budget=100.0,
        startup_grace=0.0,
        poll_interval=0.01,
        clock=clock,
    )
    t[0] = 100.0

    mod.register_isolated_pgid(pgid)
    try:
        with pytest.raises(_ExitSentinelError):
            watchdog._poll()
    finally:
        mod.unregister_isolated_pgid(pgid)

    assert events == [("killpg", pgid, signal.SIGKILL), ("exit", mod.EXIT_WATCHDOG)]


# ── _shutdown_duration histogram must actually be recorded ───────────────
#
# The histogram is created but .record() is never called anywhere in the
# module, so it exports nothing - a missing series rather than a zero. The
# clean-teardown path (cancel) must record the anchored elapsed seconds.


async def test_shutdown_duration_recorded_on_clean_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import _watchdog as mod

    recorded: list[float] = []

    class _Histogram:
        def record(self, value: float, attributes: object = None) -> None:
            recorded.append(value)

    monkeypatch.setattr(mod, "_shutdown_duration", _Histogram())

    t, clock = _clock(start=100.0)
    watchdog = ShutdownWatchdog(
        asyncio.Event(),
        deadline=60.0,
        dump_interval=0.01,
        started_at=lambda: 100.0,
        clock=clock,
    )
    watchdog.start()
    t[0] = 123.0

    await watchdog.cancel()

    assert recorded == [23.0], (
        "cancel() must record clock()-started_at so the "
        f"shutdown_duration_seconds series is populated. Got: {recorded}"
    )


async def test_shutdown_duration_skipped_when_shutdown_never_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import _watchdog as mod

    recorded: list[float] = []

    class _Histogram:
        def record(self, value: float, attributes: object = None) -> None:
            recorded.append(value)

    monkeypatch.setattr(mod, "_shutdown_duration", _Histogram())

    watchdog = ShutdownWatchdog(
        asyncio.Event(),
        deadline=60.0,
        dump_interval=0.01,
        started_at=lambda: None,
        clock=_clock()[1],
    )
    watchdog.start()

    await watchdog.cancel()

    assert recorded == [], (
        f"No shutdown signal → no duration sample (missing series, not a "
        f"bogus zero). Got: {recorded}"
    )


# ── Health socket must be secured before or at bind time ─────────────────
#
# os.chmod(0o600) runs after start_unix_server has already bound the socket
# with 0777 & ~umask (typically 0755). Between bind and chmod any local
# process can connect and pull a /tasks stack dump when
# TASKQ_HEALTH_TASKS_ENABLED=true.


async def test_health_socket_secured_when_tasks_enabled(tmp_path: Path) -> None:
    """When TASKQ_HEALTH_TASKS_ENABLED=true, the socket must be created
    owner-only from bind time - no window where it is world-accessible.
    The fix uses umask before bind instead of chmod after bind.
    """
    import os
    import stat
    import sys
    from types import SimpleNamespace
    from typing import cast

    from taskq.settings import WorkerSettings
    from taskq.worker.health import HealthServer

    sock_path = str(tmp_path / "health.sock")
    # Why a length-guarded skip (environmental, not a code defect): macOS caps
    # AF_UNIX sun_path at 104 bytes (Linux: 108), and pytest's tmp_path on a
    # long-temp-dir machine renders this socket path ~128 bytes, so
    # asyncio.start_unix_server fails with "AF_UNIX path too long" before the
    # permission assertion can even run. The constraint is a property of the
    # test harness's path, not the code under test - production
    # TASKQ_HEALTH_SOCKET_PATH values (e.g. /run/taskq/health.sock) sit far
    # below the cap. Skipped only when the harness path itself cannot bind;
    # platforms with short tmp dirs (Linux CI) still execute the assertion.
    _sun_path_limit = 104 if sys.platform == "darwin" else 108
    if len(sock_path.encode()) >= _sun_path_limit:
        pytest.skip(
            f"AF_UNIX sun_path limit on this platform ({_sun_path_limit} bytes) is "
            f"below the pytest tmp_path socket path ({len(sock_path.encode())} "
            "bytes): the bind fails before the assertion can run"
        )
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_HEALTH_SOCKET_PATH": sock_path,
            "TASKQ_HEALTH_TASKS_ENABLED": "true",
        }
    )
    deps = cast(WorkerDeps, SimpleNamespace(settings=settings))

    server = HealthServer()
    await server.start(deps)
    try:
        mode = stat.S_IMODE(os.stat(sock_path).st_mode)
        assert mode & 0o077 == 0, (
            f"Health socket must be owner-only (no group/other bits) when "
            f"health_tasks_enabled=true, got {oct(mode)}"
        )
    finally:
        await server.stop()


# ── watchdog_enabled must gate detector 3's enforcement, not its signal ──
#
# The setting description says it switches off all four detectors, but
# detector 3 (sibling spawner clean-return contract) ran regardless of the
# flag. The exception path of the spawner is deliberately not gated: a
# crashing sibling must always signal shutdown, watchdog or not. The
# clean-return error log is not gated either: with enforcement off, the log
# is the only signal that the worker is running half-staffed.
#
# Readiness is likewise not gated: watchdog_enabled switches off the
# force-exit detectors, but a worker with dead loops must still report
# NotReady; otherwise the zombie keeps taking traffic with the one
# remaining signal suppressed.


def _spawner_deps(*, watchdog_enabled: bool) -> WorkerDeps:
    from types import SimpleNamespace

    from taskq.worker.shutdown import ShutdownPhase

    return stub_deps(
        SimpleNamespace(
            shutdown_phase=ShutdownPhase.NONE,
            producer_stop_event=asyncio.Event(),
            settings=SimpleNamespace(watchdog_enabled=watchdog_enabled),
        ),
    )


async def test_sibling_clean_return_tolerated_when_watchdog_disabled() -> None:
    from taskq.worker._bootstrap import _make_sibling_spawner

    async def _clean() -> None:
        return

    shutdown_event = asyncio.Event()
    async with asyncio.TaskGroup() as tg:
        spawn = _make_sibling_spawner(tg, shutdown_event, _spawner_deps(watchdog_enabled=False))
        spawn(_clean())

    assert not shutdown_event.is_set(), (
        "watchdog_enabled=False: a clean sibling return must not trip detector 3"
    )


async def test_sibling_clean_return_still_logs_when_watchdog_disabled() -> None:
    """Enforcement is gated, the signal is not: with watchdog_enabled=False a
    sibling returning cleanly outside shutdown must still emit the error log;
    otherwise the worker runs half-staffed with no log, no metric, no signal."""
    import structlog.testing

    from taskq.worker._bootstrap import _make_sibling_spawner

    async def _clean() -> None:
        return

    shutdown_event = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        async with asyncio.TaskGroup() as tg:
            spawn = _make_sibling_spawner(tg, shutdown_event, _spawner_deps(watchdog_enabled=False))
            spawn(_clean())

    assert not shutdown_event.is_set()
    assert any(
        entry.get("event") == "sibling-returned-unexpectedly" and entry.get("log_level") == "error"
        for entry in captured
    ), (
        "the sibling-returned-unexpectedly error log must be unconditional; "
        f"only shutdown_event.set() and the raise are gated: {captured}"
    )


async def test_sibling_clean_return_trips_detector3_when_watchdog_enabled() -> None:
    from taskq.worker._bootstrap import _make_sibling_spawner

    async def _clean() -> None:
        return

    shutdown_event = asyncio.Event()
    with pytest.raises(BaseExceptionGroup) as exc_info:
        async with asyncio.TaskGroup() as tg:
            spawn = _make_sibling_spawner(tg, shutdown_event, _spawner_deps(watchdog_enabled=True))
            spawn(_clean())

    assert shutdown_event.is_set(), (
        "watchdog_enabled=True: a clean sibling return with no shutdown in "
        "progress must set shutdown_event"
    )
    assert any(
        isinstance(e, RuntimeError) and "returned cleanly" in str(e)
        for e in exc_info.value.exceptions
    ), f"expected RuntimeError from detector 3, got {exc_info.value.exceptions!r}"


async def test_sibling_exception_always_signals_shutdown() -> None:
    """The exception path is not gated by watchdog_enabled: a crashing
    sibling must set shutdown_event even when the watchdog is disabled."""
    from taskq.worker._bootstrap import _make_sibling_spawner

    async def _failing() -> None:
        raise ValueError("boom")

    shutdown_event = asyncio.Event()
    with pytest.raises(BaseExceptionGroup) as exc_info:
        async with asyncio.TaskGroup() as tg:
            spawn = _make_sibling_spawner(tg, shutdown_event, _spawner_deps(watchdog_enabled=False))
            spawn(_failing())

    assert shutdown_event.is_set(), (
        "a sibling exception must set shutdown_event regardless of watchdog_enabled"
    )
    assert any(isinstance(e, ValueError) for e in exc_info.value.exceptions)


class _PingConn:
    async def execute(self, *args: object, **kwargs: object) -> str:
        return "SELECT 1"


class _PingPool:
    def acquire(self, **kwargs: object) -> object:
        class _CM:
            async def __aenter__(self) -> _PingConn:
                return _PingConn()

            async def __aexit__(self, *args: object) -> bool:
                return False

        return _CM()


def _health_deps(liveness: LoopLiveness, *, watchdog_enabled: bool) -> WorkerDeps:
    from types import SimpleNamespace

    from taskq.settings import WorkerSettings
    from taskq.worker.shutdown import ShutdownPhase

    # Real settings, not a hand-listed SimpleNamespace: compute_health reads a
    # growing set of fields, and a stub that enumerates them turns every new
    # read into an AttributeError in this test rather than a behaviour change.
    # load_from_dict (not the bare constructor) is what runs post_load, so the
    # defaults are the ones a deployed worker actually sees.
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://taskq:taskq@127.0.0.1:1/taskq"}
    )
    settings.watchdog_enabled = watchdog_enabled
    settings.redis_url = None
    settings.health_pg_ping_timeout = 0.2  # _PingPool answers instantly

    return stub_deps(
        SimpleNamespace(
            shutdown_phase=ShutdownPhase.NONE,
            dispatcher_pool=_PingPool(),
            heartbeat_pool=_PingPool(),
            # The per-slot transaction pool is conditional: None on every
            # shape these tests exercise, so the readiness ping skips it.
            slot_pool=None,
            settings=settings,
            is_leader=SimpleNamespace(is_set=lambda: False),
            active_jobs=SimpleNamespace(count=lambda: 0, intent_count=lambda: 0),
            heartbeat_failures=0,
            redis_client=None,
            liveness=liveness,
            shutdown_started_at=None,
        ),
    )


async def test_compute_health_stale_loop_flips_readiness_when_enabled() -> None:
    from taskq.worker.health import compute_health

    t, clock = _clock()
    liveness = LoopLiveness(grace_factor=1.0, stale_floor=10.0, clock=clock)
    liveness.tick("cron", period=1.0)
    t[0] += 100.0  # cron is far past its staleness budget

    report = await compute_health(_health_deps(liveness, watchdog_enabled=True))

    assert report.ready is False
    assert any("stale_loops=cron" in r for r in report.reasons), (
        f"enabled watchdog must surface the stale loop in readiness: {report.reasons}"
    )


async def test_compute_health_stale_loop_flips_readiness_when_watchdog_disabled() -> None:
    """watchdog_enabled gates the force-exit detectors, not the readiness
    signal: a worker whose loops have died must report NotReady even with
    the watchdog off, or the zombie keeps taking traffic with no signal."""
    from taskq.worker.health import compute_health

    t, clock = _clock()
    liveness = LoopLiveness(grace_factor=1.0, stale_floor=10.0, clock=clock)
    liveness.tick("cron", period=1.0)
    t[0] += 100.0

    report = await compute_health(_health_deps(liveness, watchdog_enabled=False))

    assert report.ready is False, (
        "a stale loop must flip readiness regardless of watchdog_enabled; "
        f"gating the signal hides the zombie and keeps traffic flowing: {report.reasons}"
    )
    assert any("stale_loops=cron" in r for r in report.reasons)


# ── ShutdownWatchdog must count from the first shutdown signal ───────────
#
# shutdown_event is set at the end of orchestrate_shutdown. Anchoring the
# deadline on the event alone would give the drain a free pass: the cancel
# and cleanup graces would not count against termination_grace_period.
# With started_at wired, the countdown starts at the first shutdown signal.


async def test_shutdown_watchdog_anchors_deadline_on_first_signal(
    exit_codes: list[int],
) -> None:
    t, clock = _clock()
    shutdown = asyncio.Event()

    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=10.0,
        dump_interval=0.01,
        started_at=lambda: 0.0,  # first shutdown signal arrived at t=0
        clock=clock,
    )
    watchdog.start()

    t[0] += 8.0  # 8s of drain before shutdown_event is set
    shutdown.set()
    t[0] += 3.0  # 11s since the first signal - over the 10s deadline
    # Poll-asserted, not a bare sleep: the trip must land within a few
    # dump intervals (0.01s each) of the deadline being crossed. 2.0 s =
    # ~200 intervals — pure scheduling slack; a watchdog that never trips
    # (the regression this pins) keeps the poll red.
    for _ in range(200):
        if exit_codes == [2]:
            break
        await asyncio.sleep(0.01)

    assert exit_codes == [2], (
        "Watchdog anchored on the first signal must trip at 11s > 10s "
        f"deadline even though only 3s passed since shutdown_event. Got {exit_codes}"
    )
    # Retrieve the tripped task so its intercepted os._exit does not leak
    # as an unretrieved task exception.
    with contextlib.suppress(_ExitSentinelError):
        await watchdog.cancel()


async def test_shutdown_watchdog_without_anchor_counts_from_event(
    exit_codes: list[int],
) -> None:
    t, clock = _clock()
    shutdown = asyncio.Event()

    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=10.0,
        dump_interval=0.01,
        clock=clock,
    )
    watchdog.start()

    t[0] += 8.0
    shutdown.set()
    t[0] += 3.0  # 3s since the event - under the deadline
    await asyncio.sleep(0.05)

    assert exit_codes == [], f"Unanchored watchdog must not trip at 3s < 10s. Got {exit_codes}"
    await watchdog.cancel()


async def test_shutdown_watchdog_cancel_leaves_no_pending_waiters() -> None:
    """Cancelling the watchdog while it is parked in the two-event wait must
    not leak the inner event.wait() tasks: _run is cancelled at the
    asyncio.wait() point, so without a finally-cleanup both child tasks
    stay pending until loop teardown."""
    shutdown = asyncio.Event()
    shutdown_started = asyncio.Event()
    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=60.0,
        dump_interval=0.05,
        started_at=lambda: None,
        shutdown_started_event=shutdown_started,
    )
    watchdog.start()
    await asyncio.sleep(0.05)  # let _run park in the two-task wait

    await watchdog.cancel()

    leftovers = [t for t in asyncio.all_tasks() if not t.done() and t is not asyncio.current_task()]
    assert leftovers == [], f"cancel() must clean up the inner event-wait tasks: {leftovers}"


# ── Straggler dumps must wait for the back half of the deadline ──────────
#
# Arming the ShutdownWatchdog on the first shutdown signal closes the hung-
# orchestration blind spot, but it also means the watchdog is awake for the
# whole drain. Dumping every dump_interval from t=0 spams ~34KB of stderr
# and 8 structured records on every ordinary job-bearing shutdown (measured:
# 8 dumps over a 40s drain against a 60s deadline). A drain still in the
# front half of its hard budget is within expectations; one in its back
# half is already abnormal. Gate the dumps there; the trip path still gets
# its dumps before dying.


async def test_shutdown_watchdog_straggler_dumps_wait_for_back_half(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import _watchdog as mod

    dumps: list[str] = []
    monkeypatch.setattr(
        mod,
        "dump_task_stacks",
        lambda reason, *, detector=None, tasks=None: dumps.append(reason),
    )

    t, clock = _clock()
    shutdown = asyncio.Event()
    started = asyncio.Event()
    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=0.6,
        dump_interval=0.05,
        started_at=lambda: 0.0,
        clock=clock,
        shutdown_started_event=started,
    )
    watchdog.start()
    try:
        started.set()  # t=0: phase-1 signal; shutdown_event never arrives
        await asyncio.sleep(0.15)  # ~3 dump intervals, still elapsed 0
        assert dumps == [], f"no straggler dumps before half the deadline is consumed: {dumps}"
        t[0] = 0.45  # past the 0.5 gate (0.3s), short of the 0.6s deadline
        # Poll-asserted, not a bare sleep: the dump must land within a few
        # dump intervals (0.05s) of the gate opening. Up to 1.0 s = 20
        # intervals — scheduling slack only; a watchdog that never dumps
        # (the regression this pins) keeps the poll red.
        for _ in range(20):
            if dumps:
                break
            await asyncio.sleep(0.05)
        assert dumps, "dumps must fire once shutdown is in the back half of its budget"
    finally:
        await watchdog.cancel()


def test_dump_after_fraction_validation() -> None:
    """The gate fraction must lie in (0, 1): 0 would dump from the first
    interval (the spam the gate exists to stop), 1.0 equals the deadline,
    the trip always fires first, silently disabling straggler dumps."""
    for bad in (0.0, -0.5, 1.0, 1.5):
        with pytest.raises(ValueError, match="dump_after_fraction"):
            ShutdownWatchdog(
                asyncio.Event(),
                deadline=60.0,
                dump_interval=5.0,
                dump_after_fraction=bad,
            )
    ShutdownWatchdog(asyncio.Event(), deadline=60.0, dump_interval=5.0, dump_after_fraction=0.5)


async def test_shutdown_watchdog_dumps_right_up_to_the_trip(
    exit_codes: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate must not eat the diagnostics that matter: once it opens,
    dumps keep firing every interval until the deadline trip: a hung
    shutdown dies with a fresh picture of what was still alive."""
    from taskq.worker import _watchdog as mod

    dumps: list[str] = []
    monkeypatch.setattr(
        mod,
        "dump_task_stacks",
        lambda reason, *, detector=None, tasks=None: dumps.append(reason),
    )

    t, clock = _clock()
    shutdown = asyncio.Event()
    started = asyncio.Event()
    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=0.6,
        dump_interval=0.05,
        started_at=lambda: 0.0,
        clock=clock,
        shutdown_started_event=started,
    )
    watchdog.start()
    started.set()
    t[0] = 0.55  # gate open (0.3), 0.05s short of the deadline
    try:
        for _ in range(20):  # up to 1s; a few intervals with the gate open
            if len(dumps) >= 2:
                break
            await asyncio.sleep(0.05)
        assert len(dumps) >= 2, f"dumps must fire once the gate is open: {dumps}"
        t[0] = 0.6  # deadline reached: the trip must land with fresh dumps behind it
        for _ in range(20):
            if exit_codes:
                break
            await asyncio.sleep(0.05)
        assert exit_codes == [2], f"deadline trip must still fire: {exit_codes}"
    finally:
        with contextlib.suppress(_ExitSentinelError):
            await watchdog.cancel()


async def test_shutdown_watchdog_logs_once_when_countdown_starts() -> None:
    """One record when the countdown starts: the front half of the budget
    is deliberately free of per-interval dumps, not blind: ops can see the
    watchdog is armed, the deadline, and when straggler dumps begin."""
    import structlog.testing

    shutdown = asyncio.Event()
    started = asyncio.Event()
    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=0.6,
        dump_interval=0.05,
        started_at=lambda: None,
        shutdown_started_event=started,
    )
    watchdog.start()
    try:
        with structlog.testing.capture_logs() as captured:
            await asyncio.sleep(0.1)  # parked: nothing armed yet
            assert not any(e.get("event") == "shutdown-watchdog-armed" for e in captured), (
                f"no countdown, no record: {captured}"
            )
            started.set()
            # Poll-asserted, not a bare sleep: the countdown-start record
            # must land within a few dump intervals (0.05s) of the phase-1
            # signal. Up to 1.0 s = 20 intervals — scheduling slack only.
            armed = []
            for _ in range(20):
                armed = [e for e in captured if e.get("event") == "shutdown-watchdog-armed"]
                if len(armed) == 1:
                    break
                await asyncio.sleep(0.05)
            assert len(armed) == 1, f"exactly one countdown-start record: {captured}"
    finally:
        await watchdog.cancel()


#
# Follower parking: no 1 Hz timer, no work, no liveness registration.
#
# While this worker does not lead, ``_cron_loop`` and ``_scheduled_wake_loop``
# park on ``is_leader`` (raced with shutdown) instead of spinning their 1 Hz
# timer, and they drop their ``LoopLiveness`` registration while parked: a
# parked loop cannot tick, so a lingering entry would trip detector 2 a grace
# period after every ordinary leadership change.

#: Longer than the loops' 1 Hz timer, so a follower still running the timer
#: would have produced work inside this window.
_FOLLOWER_OBSERVATION_SECS = 1.2

#: The loops tick at 1.0 s; with grace 3.0 and the 1.0 s floor the staleness
#: budget is max(period * grace, floor) = 3.0 s, which leaves room for a
#: loaded scheduler between a healthy leader's ticks.
_LEADER_LOOP_STALE_BUDGET_SECS = 3.0

#: Slack past the budget for the detector's own check cadence to fire.
_LEADER_LOOP_BUDGET_MARGIN_SECS = 0.3


class _CronTickConnStub:
    """Just enough connection for a cron tick whose work is stubbed out."""

    def transaction(self) -> Any:
        class _Transaction:
            async def __aenter__(self) -> None:
                return None

            async def __aexit__(self, *args: object) -> bool:
                return False

        return _Transaction()

    def is_closed(self) -> bool:
        return False

    async def close(self) -> None:
        pass

    async def reset(self) -> None:
        pass

    def terminate(self) -> None:
        pass


def _follower_loop_rig(
    *,
    liveness: LoopLiveness,
) -> tuple[Any, WorkerDeps, list[str], list[str]]:
    """A leader whose cron and scheduled-wake loops record every unit of
    work they run, so a parked follower and a ticking leader are told
    apart by observable behaviour rather than by registration internals."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.leader import MaintenanceLeader

    wake_calls: list[str] = []
    cron_calls: list[str] = []

    class _CountingBackend:
        async def scheduled_to_pending(self) -> int:
            wake_calls.append("sweep")
            return 0

    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=asyncio.Event(),
            settings=SimpleNamespace(
                schema_name="taskq",
                dispatcher_command_timeout=2.5,
                cron_tick_limit=10,
            ),
            dispatcher_pool=None,
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, _CountingBackend()), clock=SystemClock()
    )
    leader._cron_conn = _CronTickConnStub()  # type: ignore[assignment]  # Why: the cron conn is the loop's own dedicated-connection seam; the stub answers the transaction face the loop opens.
    return leader, deps, wake_calls, cron_calls


async def test_parked_follower_leader_loops_run_no_work_and_hold_no_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A follower's cron and scheduled-wake loops run neither unit of work
    for longer than their 1 Hz cadence, and hold no ``LoopLiveness``
    entry while parked: the registration goes with the work, so detector 2
    has nothing to age."""
    from taskq.worker import leader as leader_mod

    liveness = LoopLiveness(grace_factor=3.0, stale_floor=1.0)
    leader, _deps, wake_calls, cron_calls = _follower_loop_rig(liveness=liveness)

    async def _tick(*args: object, **kwargs: object) -> int:
        cron_calls.append("tick")
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", _tick)
    shutdown = asyncio.Event()
    tasks = (
        asyncio.create_task(leader._cron_loop(shutdown)),  # pyright: ignore[reportPrivateUsage]
        asyncio.create_task(leader._scheduled_wake_loop(shutdown)),  # pyright: ignore[reportPrivateUsage]
    )
    try:
        # The observation window is the assertion for an absence: longer
        # than the timer a follower used to spin, so a regression to the
        # 1 Hz poll shows up as work here instead of silence.
        await asyncio.sleep(_FOLLOWER_OBSERVATION_SECS)
        assert cron_calls == [], "a follower must not tick cron"
        assert wake_calls == [], "a follower must not run scheduled_to_pending"
        assert liveness.ages() == {}, (
            f"a parked loop must hold no liveness registration: {liveness.ages()}"
        )
    finally:
        shutdown.set()
        for task in tasks:
            await asyncio.wait_for(task, timeout=5.0)


async def test_parked_follower_loops_never_trip_the_stale_detector(
    monkeypatch: pytest.MonkeyPatch,
    exit_codes: list[int],
) -> None:
    """Across follower -> leader -> follower, neither loop trips detector 2:
    while parked they are unregistered, and while leading their 1 Hz
    cadence stays inside the staleness budget. Re-parking on demotion must
    forget the entry, or the parked loop ages out and force-exits a
    healthy non-leader worker."""
    from taskq.testing.assertions import wait_for_condition
    from taskq.worker import _watchdog as mod
    from taskq.worker import leader as leader_mod
    from taskq.worker.deps import LeaderTerm

    liveness = LoopLiveness(
        grace_factor=_LEADER_LOOP_STALE_BUDGET_SECS, stale_floor=1.0
    )  # budget 3.0s
    leader, deps, wake_calls, cron_calls = _follower_loop_rig(liveness=liveness)

    async def _tick(*args: object, **kwargs: object) -> int:
        cron_calls.append("tick")
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", _tick)
    shutdown = asyncio.Event()
    tasks = (
        asyncio.create_task(leader._cron_loop(shutdown)),  # pyright: ignore[reportPrivateUsage]
        asyncio.create_task(leader._scheduled_wake_loop(shutdown)),  # pyright: ignore[reportPrivateUsage]
        asyncio.create_task(mod.loop_watchdog_loop(liveness, shutdown, check_interval=0.02)),
    )
    try:
        # A window longer than the loops' old 1 Hz timer, spent parked: no
        # registration exists to age, and no timer runs the work.
        await asyncio.sleep(_FOLLOWER_OBSERVATION_SECS)
        assert liveness.ages() == {}, f"a parked follower registered loops: {liveness.ages()}"
        assert exit_codes == [], f"a parked follower tripped detector 2: {exit_codes}"

        deps.lead(
            LeaderTerm(
                elected_at=datetime.now(UTC),
                trusted_until=asyncio.get_running_loop().time() + 60.0,
            )
        )
        await wait_for_condition(
            lambda: bool(wake_calls) and bool(cron_calls),
            description="both loops must begin their cadence on promotion",
        )
        await wait_for_condition(
            lambda: {"leader.cron", "leader.scheduled_wake"} <= set(liveness.ages()),
            description="an elected leader's loops must be registered again",
        )

        deps.stop_leading()
        await wait_for_condition(
            lambda: liveness.ages() == {},
            description="a demoted loop must drop its liveness registration",
        )
        work_at_demotion = (len(wake_calls), len(cron_calls))
        # Past a full staleness budget from the demotion: a registration
        # that lingered instead of being forgotten would have gone stale
        # and force-exited the worker by now.
        await asyncio.sleep(_LEADER_LOOP_STALE_BUDGET_SECS + _LEADER_LOOP_BUDGET_MARGIN_SECS)
        assert exit_codes == [], f"re-parking on demotion tripped detector 2: {exit_codes}"
        assert (len(wake_calls), len(cron_calls)) == work_at_demotion, (
            f"the loops kept working after demotion: {wake_calls} / {cron_calls}"
        )
    finally:
        shutdown.set()
        for task in tasks:
            with contextlib.suppress(_ExitSentinelError):
                await asyncio.wait_for(task, timeout=5.0)


# ── Loop DB awaits must be bounded (detector 2 false-trip guard) ─────────
#
# Leader loops tick once per iteration, then await PG. Without a per-query
# timeout, a stalled PG hangs the await indefinitely - the loop stops
# ticking, the staleness budget expires, and detector 2 kills a healthy
# worker. The dispatcher pool and the leader's dedicated conns are bounded
# by dispatcher_command_timeout.


def test_dispatcher_command_timeout_setting_loads() -> None:
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "7.5",
        }
    )
    assert settings.dispatcher_command_timeout == 7.5


async def test_open_dedicated_conn_passes_command_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.worker import deps as deps_mod

    captured: dict[str, object] = {}

    class _Conn:
        def set_ssl_context(self, *args: object) -> None:
            pass

    async def _fake_connect(dsn: str, **kwargs: object) -> _Conn:
        captured.update(kwargs)
        return _Conn()

    monkeypatch.setattr(deps_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.setattr(deps_mod, "apply_keepalive_to_conn", lambda *a, **k: False)

    await deps_mod.open_dedicated_conn(
        "postgresql://x:x@localhost/x", label="cron", command_timeout=7.5
    )

    assert captured.get("command_timeout") == 7.5, (
        f"open_dedicated_conn must forward command_timeout to asyncpg.connect: {captured}"
    )


async def test_leader_dedicated_conn_uses_dispatcher_command_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import leader as leader_mod
    from taskq.worker.leader import MaintenanceLeader

    captured: dict[str, object] = {}

    async def _fake_open(
        dsn: str,
        *,
        label: str = "",
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> object:
        captured["command_timeout"] = command_timeout
        return SimpleNamespace(
            get_server_version=lambda: asyncpg.types.ServerVersion(18, 0, 6, "final", 0)
        )

    monkeypatch.setattr(leader_mod, "open_dedicated_conn", _fake_open)

    deps = stub_deps(
        SimpleNamespace(
            leader_conn_factory=None,
            settings=SimpleNamespace(
                pg_dsn_direct="postgresql://x:x@localhost/x",
                pg_is_pooled=False,
                pg_direct_tls=False,
                pg_tcp_keepalive=True,
                dispatcher_command_timeout=3.25,
                pg_connect_timeout=10.0,
            ),
        ),
    )
    leader = MaintenanceLeader(
        deps,
        new_uuid(),
        cast(Backend, SimpleNamespace()),
        clock=SystemClock(),
    )

    await leader._open_dedicated_conn("cron")

    assert captured["command_timeout"] == 3.25, (
        f"leader dedicated conns must be bounded by dispatcher_command_timeout: {captured}"
    )


async def test_open_leader_conn_dsn_fallback_applies_command_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The election conn (leader_conn) DSN fallback must be bounded too;
    it never passed the timeout at all, so a stalled advisory-lock probe
    could hang the election loop's tick past the detector-2 budget."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import leader as leader_mod
    from taskq.worker.leader import MaintenanceLeader

    captured: dict[str, object] = {}

    async def _fake_open(
        dsn: str,
        *,
        label: str = "",
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> object:
        captured["command_timeout"] = command_timeout
        return SimpleNamespace(
            get_server_version=lambda: asyncpg.types.ServerVersion(18, 0, 6, "final", 0)
        )

    monkeypatch.setattr(leader_mod, "open_dedicated_conn", _fake_open)

    deps = stub_deps(
        SimpleNamespace(
            leader_conn_factory=None,
            settings=SimpleNamespace(
                pg_dsn_direct="postgresql://x:x@localhost/x",
                pg_is_pooled=False,
                pg_direct_tls=False,
                pg_tcp_keepalive=True,
                dispatcher_command_timeout=3.25,
                pg_connect_timeout=10.0,
            ),
        ),
    )
    leader = MaintenanceLeader(
        deps,
        new_uuid(),
        cast(Backend, SimpleNamespace()),
        clock=SystemClock(),
    )

    await leader._open_leader_conn()

    assert captured["command_timeout"] == 3.25, (
        f"the election conn must be bounded by dispatcher_command_timeout: {captured}"
    )


async def test_open_worker_deps_leader_factory_applies_dispatcher_command_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The default-path wiring, not the fallback: on a stock deployment
    deps.leader_conn_factory is always set to the TaskQ-built
    _leader_dsn_factory, and _open_dedicated_conn/_open_leader_conn return
    through it before their own timeout lines run. The factory itself must
    carry dispatcher_command_timeout, or cron, monitor, and election conns
    stay unbounded while looking fixed."""
    from typing import cast

    import asyncpg

    from taskq.connections import WorkerConnections
    from taskq.settings import WorkerSettings
    from taskq.worker import deps as deps_mod
    from taskq.worker.deps import open_worker_deps

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "3.25",
        }
    )

    captured: list[dict[str, object]] = []

    class _FakeConn:
        def __init__(self) -> None:
            self._closed = False

        async def execute(self, *args: object, **kwargs: object) -> str:
            return "OK"

        def is_closed(self) -> bool:
            return self._closed

        async def close(self) -> None:
            self._closed = True

        def terminate(self) -> None:
            self._closed = True

    async def _fake_open(
        dsn: str,
        *,
        label: str,
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> _FakeConn:
        captured.append({"label": label, "command_timeout": command_timeout})
        return _FakeConn()

    monkeypatch.setattr(deps_mod, "open_dedicated_conn", _fake_open)

    class _FakePool:
        """Caller-owned pool: open_worker_deps never closes it."""

        def acquire(self, timeout: float | None = None) -> Any:
            # The startup capability probe's one checkout (see
            # tests/_pg_capability_stub).
            return pg_capability_checkout()

    connections = WorkerConnections(
        dispatcher_pool=cast(asyncpg.Pool, _FakePool()),
        heartbeat_pool=cast(asyncpg.Pool, _FakePool()),
        worker_pool=cast(asyncpg.Pool, _FakePool()),
        notify_conn=cast(asyncpg.Connection, _FakeConn()),
        # leader role unset: the one role that falls back to the TaskQ-built
        # DSN factory; this is the stock-deployment wiring under test.
    )

    async with open_worker_deps(settings, connections=connections) as deps:
        assert deps.leader_conn_factory is not None, (
            "stock deployments must have a leader_conn_factory (this is why "
            "leader.py's own timeout lines never run by default)"
        )
        leader_calls = [c for c in captured if c["label"] == "leader"]
        assert leader_calls, "the leader conn must be built via open_dedicated_conn"
        assert all(c["command_timeout"] == 3.25 for c in leader_calls), (
            f"the TaskQ-built leader factory must carry dispatcher_command_timeout: {captured}"
        )

        # Rebuilds (election reopen, cron/monitor conns via the leader) go
        # through the same factory and must stay bounded too.
        captured.clear()
        await deps.leader_conn_factory()
        assert captured == [{"label": "leader", "command_timeout": 3.25}], (
            f"factory rebuilds must stay bounded: {captured}"
        )


# ── ShutdownWatchdog must wake if orchestrate_shutdown hangs before shutdown_event ─
#
# _run() parks on shutdown_event.wait(). shutdown_event is only set at the
# very end of orchestrate_shutdown (finally block, line 265) or in the
# leader_conn close path (line 254). If orchestrate_shutdown hangs during
# drain/cancel/force phases - e.g. on an unbounded DB await - shutdown_event
# is never set, the watchdog never wakes, and the termination_grace_period
# deadline is never enforced. The watchdog exists to catch exactly this
# scenario but is blind to it.


async def test_shutdown_watchdog_wakes_when_shutdown_phase_changes(
    exit_codes: list[int],
) -> None:
    """The ShutdownWatchdog must wake when shutdown starts (producer_stop_event
    set in Phase 1), not only when shutdown_event is set at the very end. If
    orchestrate_shutdown hangs on an unbounded DB await before setting
    shutdown_event, the watchdog must still enforce the deadline."""
    shutdown = asyncio.Event()
    shutdown_started = asyncio.Event()
    t0 = time.monotonic()
    watchdog = ShutdownWatchdog(
        shutdown,
        deadline=0.1,
        dump_interval=0.01,
        started_at=lambda: t0,
        shutdown_started_event=shutdown_started,
    )
    watchdog.start()

    # Simulate Phase 1: producer_stop_event is set, but shutdown_event
    # is never set (orchestrate_shutdown hangs)
    shutdown_started.set()
    await asyncio.sleep(0.3)

    assert exit_codes == [2], (
        "ShutdownWatchdog must trip when the deadline is exceeded after "
        "shutdown_started_event fires, even if shutdown_event is never set. "
        f"Got exit_codes={exit_codes}"
    )
    # Retrieve the tripped task so its intercepted os._exit does not leak
    # as an unretrieved task exception.
    with contextlib.suppress(_ExitSentinelError):
        await watchdog.cancel()


# ── The command timeout + trailing 1s sleep must fit the stale budget ───
#
# leader.scheduled_wake ticks once per iteration, awaits PG (bounded by
# dispatcher_command_timeout), then sleeps 1.0s. Worst-case tick gap =
# timeout + 1.0s against a budget of max(period * grace_factor, floor).
# Measured on the real loops with the real loop_watchdog_loop: timeout 10.0
# vs budget 10.0 → gap 11.002s → detector 2 force-exited a healthy leader
# at age 10.008s; timeout 5.0 → gap 6.002s → no trip. These two tests pin
# the mechanism with scaled values; the settings invariant (test_settings)
# pins the default's arithmetic, and the loop shape below is what makes the
# arithmetic matter: change the trailing sleep or the tick placement and
# one of these fails.


class _CommandTimeoutBackend:
    """Backend stand-in whose scheduled_to_pending stalls for stall_secs and
    then raises TimeoutError, exactly what asyncpg does when the pool's
    command_timeout fires mid-query."""

    def __init__(self, stall_secs: float) -> None:
        self._stall_secs = stall_secs

    async def scheduled_to_pending(self) -> int:
        await asyncio.sleep(self._stall_secs)
        raise TimeoutError("simulated asyncpg command_timeout")


async def _wake_loop_under_watchdog(
    *,
    stall_secs: float,
    grace_factor: float,
    stale_floor: float,
) -> tuple[LoopLiveness, asyncio.Event, asyncio.Task[None], asyncio.Task[None]]:
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import _watchdog as mod
    from taskq.worker.leader import MaintenanceLeader

    liveness = LoopLiveness(grace_factor=grace_factor, stale_floor=stale_floor)
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            settings=SimpleNamespace(schema_name="taskq", dispatcher_command_timeout=stall_secs),
            dispatcher_pool=None,
        ),
    )
    leader = MaintenanceLeader(
        deps,
        new_uuid(),
        cast(Backend, _CommandTimeoutBackend(stall_secs)),
        clock=SystemClock(),
    )
    shutdown = asyncio.Event()
    wake_task = asyncio.create_task(leader._scheduled_wake_loop(shutdown))
    watchdog_task = asyncio.create_task(
        mod.loop_watchdog_loop(liveness, shutdown, check_interval=0.05)
    )
    return liveness, shutdown, wake_task, watchdog_task


async def _stop_wake_harness(*tasks: asyncio.Task[None]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError, _ExitSentinelError):
            await task


async def test_timeout_gap_over_budget_trips_stale_detector(
    exit_codes: list[int],
) -> None:
    """stall 2.5s + trailing sleep 1.0s = 3.5s gap vs budget max(1.0*3, 1)=3.0s
    → detector 2 trips. Measured on the real loops: timeout 10 vs
    floor 10 → 11s gap → force-exit of a healthy, still-leader worker."""
    _liveness, shutdown, wake_task, wd_task = await _wake_loop_under_watchdog(
        stall_secs=2.5, grace_factor=3.0, stale_floor=1.0
    )
    try:
        for _ in range(120):  # up to 6s; the trip lands at ~3s
            if exit_codes:
                break
            await asyncio.sleep(0.05)
        assert exit_codes == [2], (
            "a worst-case tick gap (timeout + 1.0s) above the staleness budget "
            f"must trip detector 2; got exit_codes={exit_codes}"
        )
    finally:
        shutdown.set()
        await _stop_wake_harness(wake_task, wd_task)


async def test_timeout_gap_within_budget_does_not_trip(
    exit_codes: list[int],
) -> None:
    """stall 0.5s + trailing sleep 1.0s = 1.5s gap vs budget 3.0s → no trip,
    and the loop keeps ticking. The control case: timeout below the floor
    with headroom for the trailing sleep behaves."""
    liveness, shutdown, wake_task, wd_task = await _wake_loop_under_watchdog(
        stall_secs=0.5, grace_factor=3.0, stale_floor=1.0
    )
    try:
        await asyncio.sleep(4.0)  # covers two full worst-case gaps
        assert exit_codes == [], (
            f"no trip while timeout + 1.0s period < staleness budget: {exit_codes}"
        )
        ages = liveness.ages()
        assert ages.get("leader.scheduled_wake", float("inf")) < 3.0, (
            f"the loop must still be ticking inside its budget: {ages}"
        )
    finally:
        shutdown.set()
        await _stop_wake_harness(wake_task, wd_task)


# ── A fired command_timeout must not crash the leader loops ─────────────
#
# asyncpg surfaces a fired command_timeout in two shapes: TimeoutError
# (client-side deadline) and asyncpg.QueryCanceledError (server-side 57014
# after the driver's cancel request lands). QueryCanceledError is a
# PostgresError, not a PostgresConnectionError and not an OSError, so the
# loops' conn-loss tuples miss it. Before the leader conns were bounded
# this shape could not occur; now it can, and an uncaught one escapes into
# the leader TaskGroup and tears the worker down mid-PG-degradation: the
# exact failure bounding the conns was supposed to absorb. heartbeat.py
# already catches both shapes for the same reason.


class _QueryCanceledConn:
    """Conn stand-in whose calls raise QueryCanceledError (server 57014)."""

    def __init__(self) -> None:
        self.calls = 0

    async def execute(self, *args: object, **kwargs: object) -> str:
        self.calls += 1
        raise asyncpg.QueryCanceledError("canceling statement due to user request")

    async def fetchval(self, *args: object, **kwargs: object) -> object:
        self.calls += 1
        raise asyncpg.QueryCanceledError("canceling statement due to user request")

    async def fetchrow(self, *args: object, **kwargs: object) -> object:
        self.calls += 1
        raise asyncpg.QueryCanceledError("canceling statement due to user request")

    def is_closed(self) -> bool:
        return False

    async def close(self) -> None:
        pass


def _leader_deps(**settings_overrides: object) -> WorkerDeps:
    from types import SimpleNamespace

    settings = SimpleNamespace(
        schema_name="taskq",
        heartbeat_interval=0.05,
        dispatcher_command_timeout=2.5,
        resolved_leader_lease=40.0,
        pg_dsn_direct=None,
        pg_connect_timeout=10.0,
        **settings_overrides,
    )
    return stub_deps(
        SimpleNamespace(
            liveness=LoopLiveness(),
            is_leader=asyncio.Event(),
            leader_conn=None,
            leader_conn_factory=None,
            owns_leader_conn=True,
            settings=settings,
            dispatcher_pool=None,
        ),
    )


async def test_election_loop_survives_query_canceled_probe() -> None:
    """A QueryCanceledError from the bounded election conn must be treated
    as transient PG loss (drop, warn, retry), not escape into the leader
    TaskGroup and tear the worker down."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.leader import MaintenanceLeader

    deps = _leader_deps()
    conn = _QueryCanceledConn()
    deps.leader_conn = cast(asyncpg.Connection, conn)
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        # Give the loop a few probe cycles to hit the QueryCanceledError.
        await asyncio.sleep(0.3)
        assert not task.done() or task.exception() is None, (
            f"election loop must ride out a QueryCanceledError, not die: "
            f"{task.exception() if task.done() else 'still running'}"
        )
        assert deps.leader_conn is None, (
            "the wedged conn must be dropped so a later attempt rebuilds it"
        )
        assert conn.calls > 0, (
            "the election statement never raised QueryCanceledError; the loop "
            "failed on the test double's missing driver method instead"
        )
    finally:
        shutdown.set()
        await asyncio.wait_for(task, timeout=5.0)


async def test_scheduled_wake_survives_query_canceled(
    exit_codes: list[int],
) -> None:
    """Same shape one loop over: scheduled_to_pending raising
    QueryCanceledError must log and retry on schedule, not crash the loop
    (and not trip detector 2; the loop keeps ticking)."""
    from types import SimpleNamespace
    from typing import cast

    import asyncpg

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import _watchdog as mod
    from taskq.worker.leader import MaintenanceLeader

    class _Backend:
        async def scheduled_to_pending(self) -> int:
            raise asyncpg.QueryCanceledError("canceling statement due to user request")

    liveness = LoopLiveness(grace_factor=3.0, stale_floor=1.0)
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            settings=SimpleNamespace(schema_name="taskq", dispatcher_command_timeout=2.5),
            dispatcher_pool=None,
        ),
    )
    leader = MaintenanceLeader(deps, new_uuid(), cast(Backend, _Backend()), clock=SystemClock())
    shutdown = asyncio.Event()
    wake_task = asyncio.create_task(leader._scheduled_wake_loop(shutdown))
    watchdog_task = asyncio.create_task(
        mod.loop_watchdog_loop(liveness, shutdown, check_interval=0.05)
    )
    try:
        await asyncio.sleep(1.5)  # several ticks' worth of QueryCanceledError
        assert exit_codes == [], f"no detector-2 trip while the loop retries: {exit_codes}"
        assert not wake_task.done(), "the loop must still be retrying"
        ages = liveness.ages()
        assert ages.get("leader.scheduled_wake", float("inf")) < 3.0, (
            f"the loop must keep ticking through QueryCanceledError: {ages}"
        )
    finally:
        shutdown.set()
        await _stop_wake_harness(wake_task, watchdog_task)


# ── The iteration must be bounded, not just each statement ──────────────
#
# leader.scheduled_wake awaits PG twice per iteration when work is due
# (scheduled_to_pending, then pool.acquire + pg_notify) and leader.cron
# runs a whole transaction. Per-statement timeouts alone admit a gap of
# k * timeout + 1.0s, over the budget whenever k > 1. The iteration body
# gets a single deadline (dispatcher_command_timeout), making the
# timeout + 1.0s model the invariant checks actually true.


class _StallAcquirePool:
    """Pool stand-in whose acquire() parks for stall_secs before yielding
    a conn, simulating a degraded/exhausted dispatcher pool."""

    def __init__(self, stall_secs: float) -> None:
        self._stall_secs = stall_secs

    def acquire(self, **kwargs: object) -> object:
        stall = self._stall_secs

        class _CM:
            async def __aenter__(self) -> object:
                await asyncio.sleep(stall)
                return object()

            async def __aexit__(self, *args: object) -> bool:
                return False

        return _CM()


async def test_scheduled_wake_notify_path_gap_stays_within_budget(
    exit_codes: list[int],
) -> None:
    """The count > 0 path awaits twice: scheduled_to_pending (2.4s) then
    pool.acquire (2.4s). Without an iteration-level deadline the gap is
    2.4 + 2.4 + 1.0 = 5.8s, over the 4.0s budget: a false trip. With the
    body bounded at 2.5s the gap is 3.5s and the leader rides it out."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import _watchdog as mod
    from taskq.worker.leader import MaintenanceLeader

    class _SlowButSuccessfulBackend:
        async def scheduled_to_pending(self) -> int:
            await asyncio.sleep(2.4)
            return 1  # due jobs: the loop proceeds to the notify leg

    liveness = LoopLiveness(grace_factor=4.0, stale_floor=1.0)  # budget 4.0s
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            settings=SimpleNamespace(schema_name="taskq", dispatcher_command_timeout=2.5),
            dispatcher_pool=_StallAcquirePool(2.4),
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, _SlowButSuccessfulBackend()), clock=SystemClock()
    )
    shutdown = asyncio.Event()
    wake_task = asyncio.create_task(leader._scheduled_wake_loop(shutdown))
    watchdog_task = asyncio.create_task(
        mod.loop_watchdog_loop(liveness, shutdown, check_interval=0.05)
    )
    try:
        await asyncio.sleep(4.5)  # past the first full iteration either way
        assert exit_codes == [], (
            "two slow statements in one iteration must not trip detector 2; "
            f"the iteration needs a single deadline, not per-statement ones: {exit_codes}"
        )
        ages = liveness.ages()
        assert ages.get("leader.scheduled_wake", float("inf")) < 4.0, (
            f"the loop must keep ticking inside its budget: {ages}"
        )
    finally:
        shutdown.set()
        await _stop_wake_harness(wake_task, watchdog_task)


async def test_cron_multi_statement_tick_gap_stays_within_budget(
    exit_codes: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cron tick is BEGIN + N statements + COMMIT, each under the
    per-statement timeout, summing past the staleness budget. The 5.5s
    stall stands in for a catch-up burst on a degraded PG: bounded at the
    iteration level (2.5s) the gap is 3.5s, unbounded it is 6.5s: a
    false trip of a healthy leader."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import _watchdog as mod
    from taskq.worker import leader as leader_mod
    from taskq.worker.leader import MaintenanceLeader

    async def _stall_tick_cron(*args: object, **kwargs: object) -> None:
        await asyncio.sleep(5.5)  # many statements, each just under the timeout

    monkeypatch.setattr(leader_mod, "tick_cron", _stall_tick_cron)

    class _CronConn:
        def transaction(self) -> object:
            class _Tx:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *args: object) -> bool:
                    return False

            return _Tx()

        def is_closed(self) -> bool:
            return False

        async def close(self) -> None:
            pass

        async def reset(self) -> None:
            # The deferred repair's interface on a real asyncpg connection;
            # a no-op here keeps the loop's retry cadence the test pins.
            pass

        def terminate(self) -> None:
            pass

    liveness = LoopLiveness(grace_factor=4.0, stale_floor=1.0)  # budget 4.0s
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            # cron_tick_limit: read by _cron_loop as the tick's cap (mirrors
            # the WorkerSettings default, DEFAULT_EVENT_WRITER_BATCH_SIZE).
            settings=SimpleNamespace(
                schema_name="taskq", dispatcher_command_timeout=2.5, cron_tick_limit=100
            ),
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )
    leader._cron_conn = _CronConn()  # type: ignore[assignment]

    shutdown = asyncio.Event()
    cron_task = asyncio.create_task(leader._cron_loop(shutdown))
    watchdog_task = asyncio.create_task(
        mod.loop_watchdog_loop(liveness, shutdown, check_interval=0.05)
    )
    try:
        await asyncio.sleep(4.5)
        assert exit_codes == [], (
            "a multi-statement cron tick must be bounded at the iteration "
            f"level, not per statement: {exit_codes}"
        )
    finally:
        shutdown.set()
        await _stop_wake_harness(cron_task, watchdog_task)


# ── The unexpected-error backstop ────────────────────────────────────────
#
# The transient set can never be complete: a driver upgrade, a new PG
# shape, an outright bug in the loop. Before, such errors either escaped
# into the TaskGroup (a crash with no distinct record) or, in cron's
# blanket catch, retried forever as a zombie that ticks but does no work,
# which detector 2 cannot see because the tick lands at the loop top. The
# guard makes the choice explicit: a few tolerated, loud occurrences, then
# deliberately fatal.


def test_unexpected_loop_error_guard_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import structlog.testing

    from taskq.worker import _transient as transient_mod
    from taskq.worker._transient import UnexpectedLoopErrorGuard

    counted: list[dict[str, object]] = []

    class _Counter:
        def add(self, amount: int, attributes: dict[str, object]) -> None:
            counted.append(attributes)

    monkeypatch.setattr(transient_mod, "_unexpected_loop_errors", _Counter())

    guard = UnexpectedLoopErrorGuard("leader.test", max_consecutive=3)
    with structlog.testing.capture_logs() as captured:
        guard.unexpected(ValueError("surprise one"))
        guard.unexpected(RuntimeError("surprise two"))
        assert [e.get("event") for e in captured] == [
            "loop-unexpected-error",
            "loop-unexpected-error",
        ]
        assert captured[0]["consecutive"] == 1
        assert captured[1]["consecutive"] == 2
        assert counted == [{"loop": "leader.test"}, {"loop": "leader.test"}]

        guard.ok()  # a clean iteration resets the streak
        guard.unexpected(ValueError("fresh streak"))
        assert captured[-1]["consecutive"] == 1

        guard.unexpected(ValueError("second"))
        with pytest.raises(ValueError, match="third time"):
            guard.unexpected(ValueError("third time"))


async def test_scheduled_wake_backstop_tolerates_then_goes_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Behavioral: a backend raising an unexpected error (a bug shape, not
    PG) is ridden out loudly for a few ticks, then the loop dies
    deliberately: never an infinite silent retry, never a quiet crash."""
    from types import SimpleNamespace
    from typing import cast

    import structlog.testing

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker import _transient as transient_mod
    from taskq.worker.leader import MaintenanceLeader

    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)

    calls = 0

    class _BuggyBackend:
        async def scheduled_to_pending(self) -> int:
            nonlocal calls
            calls += 1
            raise ValueError("this is a bug, not a PG moment")

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            settings=SimpleNamespace(schema_name="taskq", dispatcher_command_timeout=2.5),
            dispatcher_pool=None,
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, _BuggyBackend()), clock=SystemClock()
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._scheduled_wake_loop(shutdown))
    try:
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(ValueError, match="this is a bug"),
        ):
            await asyncio.wait_for(task, timeout=15.0)
        assert isinstance(task.exception(), ValueError), (
            f"the third consecutive unexpected error must be deliberately "
            f"fatal, not retried: {task.exception()!r}"
        )
        assert calls == 3, f"exactly max_consecutive attempts before death: {calls}"
        loud = [e for e in captured if e.get("event") == "loop-unexpected-error"]
        assert len(loud) == 3, f"every tolerated surprise is on the record: {captured}"
    finally:
        shutdown.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


# ── The transient set itself ─────────────────────────────────────────────
#
# asyncpg raises degraded-PG conditions in more shapes than the OSError
# family: server-side cancels, admin shutdown, crash recovery, connection
# saturation, transaction-rollback states, session timeouts. Every one of
# them is "PG is having a moment; retry next tick", and every one of them
# is a coin-flip away from crashing a loop that enumerates only
# the OSError flavours. The taxonomy pin locks the classification facts
# the set relies on (so an asyncpg re-parenting breaks it loudly), and the
# parametrized behavioral test drives each shape through a real loop.


def test_transient_pg_error_taxonomy_facts() -> None:
    """The facts that justify the set's members: if an asyncpg upgrade
    re-parents any of these out of their family, the classification must
    be revisited; this test is the alarm."""
    import asyncpg

    from taskq.worker._transient import TRANSIENT_PG_ERRORS

    # None of the OperatorIntervention/InsufficientResources/TransactionRollback
    # shapes are covered by an OSError-only enumeration;
    # that is exactly why they must be named explicitly.
    for cls in (
        asyncpg.QueryCanceledError,
        asyncpg.AdminShutdownError,
        asyncpg.CannotConnectNowError,
        asyncpg.TooManyConnectionsError,
        asyncpg.DeadlockDetectedError,
        asyncpg.SerializationError,
        asyncpg.IdleSessionTimeoutError,
        asyncpg.IdleInTransactionSessionTimeoutError,
    ):
        assert not issubclass(cls, asyncpg.PostgresConnectionError), (
            f"{cls.__name__} left the PostgresError-only family; re-check the set"
        )
        assert not issubclass(cls, OSError), f"{cls.__name__} is now an OSError; re-check the set"
        instance = cls("simulated")
        assert isinstance(instance, TRANSIENT_PG_ERRORS)

    # The conn-family members the set relies on for coverage.
    assert issubclass(asyncpg.ConnectionDoesNotExistError, TRANSIENT_PG_ERRORS)
    assert issubclass(asyncpg.ConnectionFailureError, TRANSIENT_PG_ERRORS)

    # Auth failures stay out: they must not retry silently (static DSN);
    # the credential-provider reopen path has its own deliberate catch.
    assert not issubclass(asyncpg.InvalidPasswordError, TRANSIENT_PG_ERRORS)


def test_pooled_transient_taxonomy_facts() -> None:
    """The pooled companion set's classification facts.

    26000/42P05 are statement-name errors: on a direct connection only an
    asyncpg bug can produce them (the driver's own cache authors every
    statement name), which is why they live OUTSIDE TRANSIENT_PG_ERRORS
    and join the transient set only through the pooled gate.
    """
    from taskq.worker._transient import (
        POOLED_TRANSIENT_PG_ERRORS,
        TRANSIENT_PG_ERRORS,
    )

    assert asyncpg.InvalidSQLStatementNameError.sqlstate == "26000"
    assert asyncpg.DuplicatePreparedStatementError.sqlstate == "42P05"
    for cls in POOLED_TRANSIENT_PG_ERRORS:
        assert not issubclass(cls, asyncpg.PostgresConnectionError), (
            f"{cls.__name__} entered the connection family; re-check the pooled set"
        )
        assert not issubclass(cls, OSError), (
            f"{cls.__name__} is now an OSError; re-check the pooled set"
        )
        assert not issubclass(cls, TRANSIENT_PG_ERRORS), (
            f"{cls.__name__} needs no pooled gate anymore; fold it into the base set"
        )


def test_sqlstate_26000_classifies_transient_under_pooled_and_not_direct() -> None:
    """The pooled gate: 26000/42P05 are transient only when the deployment
    declares a transaction-mode pooler (TASKQ_PG_IS_POOLED)."""
    from taskq.worker._transient import is_transient_pg_error

    remapped = asyncpg.InvalidSQLStatementNameError("unnamed prepared statement does not exist")
    duplicate = asyncpg.DuplicatePreparedStatementError("prepared statement _pq_42 already exists")
    assert is_transient_pg_error(remapped, pooled=True)
    assert is_transient_pg_error(duplicate, pooled=True)
    assert not is_transient_pg_error(remapped, pooled=False)
    assert not is_transient_pg_error(duplicate, pooled=False)


def test_pooled_gate_extends_never_narrows_the_transient_set() -> None:
    """The pooled flag only widens the classification: base-transient
    shapes stay transient either way, and permanent refusals (auth) are
    never laundered into retries by the pooled declaration."""
    from taskq.worker._transient import is_transient_pg_error

    conn_gone = asyncpg.ConnectionDoesNotExistError("gone")
    assert is_transient_pg_error(conn_gone, pooled=False)
    assert is_transient_pg_error(conn_gone, pooled=True)
    assert not is_transient_pg_error(asyncpg.InvalidPasswordError("revoked"), pooled=True)


_TRANSIENT_SHAPES: list[tuple[str, object]] = [
    ("TimeoutError", lambda: TimeoutError("local deadline")),
    ("OSError", lambda: OSError("socket died")),
    ("ConnectionDoesNotExistError", lambda: asyncpg.ConnectionDoesNotExistError("gone")),
    ("QueryCanceledError", lambda: asyncpg.QueryCanceledError("57014")),
    ("AdminShutdownError", lambda: asyncpg.AdminShutdownError("57P01")),
    ("CannotConnectNowError", lambda: asyncpg.CannotConnectNowError("57P03")),
    ("TooManyConnectionsError", lambda: asyncpg.TooManyConnectionsError("53300")),
    ("DeadlockDetectedError", lambda: asyncpg.DeadlockDetectedError("40P01")),
    ("SerializationError", lambda: asyncpg.SerializationError("40001")),
    ("IdleSessionTimeoutError", lambda: asyncpg.IdleSessionTimeoutError("57P05")),
    (
        "IdleInTransactionSessionTimeoutError",
        lambda: asyncpg.IdleInTransactionSessionTimeoutError("25P03"),
    ),
    ("InterfaceError", lambda: asyncpg.InterfaceError("bad state")),
]


@pytest.mark.parametrize(
    ("shape_name", "make_exc"),
    _TRANSIENT_SHAPES,
    ids=[name for name, _ in _TRANSIENT_SHAPES],
)
async def test_scheduled_wake_rides_out_every_transient_shape(
    shape_name: str,
    make_exc: object,
) -> None:
    """Every classified-transient error shape gets a warning and a retry on
    schedule, never a crash into the leader TaskGroup."""
    from collections.abc import Callable as _Callable
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.leader import MaintenanceLeader

    calls = 0
    exc_factory = cast(_Callable[[], BaseException], make_exc)

    class _FlakyBackend:
        async def scheduled_to_pending(self) -> int:
            nonlocal calls
            calls += 1
            raise exc_factory()

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            settings=SimpleNamespace(schema_name="taskq", dispatcher_command_timeout=2.5),
            dispatcher_pool=None,
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, _FlakyBackend()), clock=SystemClock()
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._scheduled_wake_loop(shutdown))
    try:
        for _ in range(50):  # up to 2.5s: first call, 1s sleep, second call
            if calls >= 2 or task.done():
                break
            await asyncio.sleep(0.05)
        assert not task.done(), (
            f"{shape_name} crashed the loop instead of being treated as transient: "
            f"{task.exception()!r}"
        )
        assert calls >= 2, f"{shape_name}: the loop must retry on schedule (calls={calls})"
    finally:
        shutdown.set()
        await asyncio.wait_for(task, timeout=5.0)


# ── Cron loop must classify all TRANSIENT_PG_ERRORS as retry, not fatal ─────


_CRON_TRANSIENT_SHAPES: list[tuple[str, object]] = [
    ("DeadlockDetectedError", lambda: asyncpg.DeadlockDetectedError("40P01")),
    ("SerializationError", lambda: asyncpg.SerializationError("40001")),
    ("AdminShutdownError", lambda: asyncpg.AdminShutdownError("57P01")),
    ("CannotConnectNowError", lambda: asyncpg.CannotConnectNowError("57P03")),
    ("TooManyConnectionsError", lambda: asyncpg.TooManyConnectionsError("53300")),
    ("IdleSessionTimeoutError", lambda: asyncpg.IdleSessionTimeoutError("57P05")),
    (
        "IdleInTransactionSessionTimeoutError",
        lambda: asyncpg.IdleInTransactionSessionTimeoutError("25P03"),
    ),
]


@pytest.mark.parametrize(
    ("exc_name", "make_exc"),
    _CRON_TRANSIENT_SHAPES,
    ids=[name for name, _ in _CRON_TRANSIENT_SHAPES],
)
async def test_cron_loop_treats_transient_error_as_retry_not_fatal(
    monkeypatch: pytest.MonkeyPatch,
    exc_name: str,
    make_exc: object,
) -> None:
    """Each transient PG error that the hand-rolled isinstance branches missed
    must be retried by the cron loop, not counted by the backstop guard."""
    from collections.abc import Callable
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.leader import MaintenanceLeader

    tick_count = 0

    async def _failing_tick_cron(*args: object, **kwargs: object) -> None:
        nonlocal tick_count
        tick_count += 1
        raise cast(Callable[[], BaseException], make_exc)()

    monkeypatch.setattr("taskq.worker.leader.tick_cron", _failing_tick_cron)
    monkeypatch.setattr("taskq.worker._transient.DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)

    class _FakeCronConn:
        def transaction(self) -> object:
            class _Tx:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *a: object) -> bool:
                    return False

            return _Tx()

        def is_closed(self) -> bool:
            return False

        async def close(self) -> None:
            pass

        async def reset(self) -> None:
            # The deferred repair's interface on a real asyncpg connection;
            # a no-op here keeps the loop's retry cadence the test pins.
            pass

        def terminate(self) -> None:
            pass

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            # cron_tick_limit: read by _cron_loop as the tick's cap (mirrors
            # the WorkerSettings default, DEFAULT_EVENT_WRITER_BATCH_SIZE).
            settings=SimpleNamespace(
                schema_name="taskq", dispatcher_command_timeout=2.5, cron_tick_limit=100
            ),
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )
    leader._cron_conn = _FakeCronConn()  # type: ignore[assignment]

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._cron_loop(shutdown))
    try:
        await asyncio.sleep(4.0)
        assert not task.done(), (
            f"cron loop must ride out {exc_name}, not die: "
            f"{task.exception() if task.done() else 'still running'}"
        )
        assert tick_count >= 3, f"cron loop must keep retrying: {tick_count} ticks"
    finally:
        shutdown.set()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(task, timeout=5.0)


# ── Election probe: cleanup before guard.unexpected, and continue ──────────


async def test_election_probe_cleanup_runs_before_guard_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """guard.unexpected must raise after cleanup so the fatal iteration still
    drops the conn and clears is_leader."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.leader import MaintenanceLeader

    monkeypatch.setattr("taskq.worker._transient.DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)

    class _BadConn:
        async def execute(self, *a: object, **k: object) -> str:
            raise ValueError("unexpected bug in probe")

        async def fetchval(self, *a: object, **k: object) -> object:
            raise ValueError("unexpected bug")

        async def fetchrow(self, *a: object, **k: object) -> object:
            raise ValueError("unexpected bug")

        def is_closed(self) -> bool:
            return False

        async def close(self) -> None:
            pass

        def terminate(self) -> None:
            pass

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            leader_conn=cast(asyncpg.Connection, _BadConn()),
            owns_leader_conn=True,
            leader_conn_factory=None,
            settings=SimpleNamespace(
                schema_name="taskq",
                heartbeat_interval=0.01,
                resolved_leader_lease=40.0,
                dispatcher_command_timeout=2.5,
                pg_dsn_direct=None,
            ),
            dispatcher_pool=None,
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )

    cleanup_calls: list[str] = []

    async def _tracking_drop(*a: object, **k: object) -> None:
        cleanup_calls.append("drop")

    async def _tracking_close(*a: object, **k: object) -> None:
        cleanup_calls.append("close")

    leader._drop_leader_conn = _tracking_drop  # type: ignore[assignment]
    leader._close_leader_owned_conns = _tracking_close  # type: ignore[assignment]

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        with pytest.raises(ValueError, match="unexpected bug"):
            await asyncio.wait_for(task, timeout=10.0)
        assert len(cleanup_calls) >= 2, (
            f"cleanup must run before guard.unexpected raises: {cleanup_calls}"
        )
    finally:
        shutdown.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_election_probe_unexpected_continues_not_falls_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The renewal's unexpected branch must continue so it doesn't fall through
    to re-election and guard.ok(), which would reset the streak."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.deps import LeaderTerm
    from taskq.worker.leader import MaintenanceLeader

    monkeypatch.setattr("taskq.worker._transient.DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)

    probe_calls = 0
    lock_attempts = 0

    class _ProbeFailsConn:
        async def execute(self, sql: str, *a: object) -> str:
            return "UPDATE 1"

        async def fetchval(self, sql: str, *a: object) -> object:
            nonlocal lock_attempts, probe_calls
            if "pg_try_advisory_lock" in sql:
                lock_attempts += 1
                return True
            # The renewal is this pod's own liveness check now: it is what
            # keeps the term, and a bug in it must not fall through to a
            # fresh election.
            probe_calls += 1
            raise ValueError("probe bug")

        def is_closed(self) -> bool:
            return False

        async def close(self) -> None:
            pass

        def terminate(self) -> None:
            pass

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            leader_conn=cast(asyncpg.Connection, _ProbeFailsConn()),
            owns_leader_conn=True,
            leader_conn_factory=None,
            settings=SimpleNamespace(
                schema_name="taskq",
                heartbeat_interval=0.01,
                resolved_leader_lease=40.0,
                dispatcher_command_timeout=2.5,
                pg_dsn_direct=None,
            ),
            dispatcher_pool=None,
        ),
        # A term with trust left, so the loop renews rather than re-electing:
        # renewal is the path whose unexpected branch this test pins.
        term=LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() + 60.0,
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )

    async def _noop(*a: object, **k: object) -> None:
        pass

    leader._close_leader_owned_conns = _noop  # type: ignore[assignment]
    leader._drop_leader_conn = _noop  # type: ignore[assignment]

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        with contextlib.suppress(ValueError, BaseExceptionGroup):
            await asyncio.wait_for(task, timeout=10.0)
    finally:
        shutdown.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert lock_attempts == 0, (
        f"probe failure must continue before re-election; lock attempted "
        f"{lock_attempts} time(s) - guard.ok() would reset the streak"
    )
    assert probe_calls >= 3, f"probe must be called at least 3 times: {probe_calls}"


# ── Cron timeout branch must sleep before re-issuing ───────────────────────


async def test_cron_timeout_branch_sleeps_before_next_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After a timeout, the cron loop must sleep, not re-issue back-to-back."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker.leader import MaintenanceLeader

    tick_times: list[float] = []

    async def _timeout_tick_cron(*a: object, **k: object) -> None:
        tick_times.append(time.monotonic())
        raise TimeoutError("iteration deadline")

    monkeypatch.setattr("taskq.worker.leader.tick_cron", _timeout_tick_cron)

    class _FakeCronConn:
        def transaction(self) -> object:
            class _Tx:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *a: object) -> bool:
                    return False

            return _Tx()

        def is_closed(self) -> bool:
            return False

        async def close(self) -> None:
            pass

        async def reset(self) -> None:
            # The deferred repair's interface on a real asyncpg connection;
            # a no-op here keeps the loop's retry cadence the test pins.
            pass

        def terminate(self) -> None:
            pass

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            # cron_tick_limit: read by _cron_loop as the tick's cap (mirrors
            # the WorkerSettings default, DEFAULT_EVENT_WRITER_BATCH_SIZE).
            settings=SimpleNamespace(
                schema_name="taskq", dispatcher_command_timeout=0.1, cron_tick_limit=100
            ),
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )
    leader._cron_conn = _FakeCronConn()  # type: ignore[assignment]

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._cron_loop(shutdown))
    try:
        await asyncio.sleep(3.5)
    finally:
        shutdown.set()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)

    assert len(tick_times) >= 3, f"expected at least 3 ticks: {len(tick_times)}"
    gaps = [tick_times[i + 1] - tick_times[i] for i in range(len(tick_times) - 1)]
    assert min(gaps) >= 0.8, (
        f"cron timeout branch must sleep before re-issuing; "
        f"min gap {min(gaps):.3f}s (expected >= ~1s). "
        f"Gaps: {[f'{g:.3f}' for g in gaps]}"
    )


# ── _active_leaders set must be thread-safe ────────────────────────────────


def test_active_leaders_set_thread_safe() -> None:
    """The OTel gauge callback iterates _active_leaders from a reader thread
    while run() adds/discards on the event-loop thread."""
    import taskq.worker.leader as leader_mod

    assert hasattr(leader_mod, "_active_leaders_lock"), (
        "_active_leaders must be guarded by a threading.Lock"
    )

    old_interval = sys.getswitchinterval()
    sys.setswitchinterval(0.000001)
    try:
        errors: list[Exception] = []
        stop = threading.Event()

        def _reader() -> None:
            while not stop.is_set():
                try:
                    with leader_mod._active_leaders_lock:
                        snapshot = list(leader_mod._active_leaders)
                    for _ in snapshot:
                        pass
                except RuntimeError as e:
                    errors.append(e)
                    return

        reader = threading.Thread(target=_reader, daemon=True)
        reader.start()

        sentinel = object()
        for _ in range(10_000):
            leader_mod._active_leaders.add(sentinel)  # type: ignore[arg-type]
            leader_mod._active_leaders.discard(sentinel)  # type: ignore[arg-type]
            if errors:
                break

        stop.set()
        reader.join(timeout=5.0)
        leader_mod._active_leaders.discard(sentinel)  # type: ignore[arg-type]

        assert not errors, f"_active_leaders must be thread-safe: {errors}"
    finally:
        sys.setswitchinterval(old_interval)


# ── Notify DSN factory must pass command_timeout ───────────────────────────


async def test_notify_dsn_factory_passes_command_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The notify connection must be bounded by dispatcher_command_timeout."""
    from typing import cast

    from taskq.connections import WorkerConnections
    from taskq.settings import WorkerSettings
    from taskq.worker import deps as deps_mod
    from taskq.worker.deps import open_worker_deps

    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://x:x@localhost/x", "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "3.25"}
    )

    captured: list[dict[str, object]] = []

    class _FakeConn:
        def __init__(self) -> None:
            self._closed = False

        async def execute(self, *a: object, **k: object) -> str:
            return "OK"

        def is_closed(self) -> bool:
            return self._closed

        async def close(self) -> None:
            self._closed = True

        def terminate(self) -> None:
            self._closed = True

    async def _fake_open(
        dsn: str,
        *,
        label: str,
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> _FakeConn:
        captured.append({"label": label, "command_timeout": command_timeout})
        return _FakeConn()

    monkeypatch.setattr(deps_mod, "open_dedicated_conn", _fake_open)

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            # The startup capability probe's one checkout (see
            # tests/_pg_capability_stub).
            return pg_capability_checkout()

    connections = WorkerConnections(
        dispatcher_pool=cast(asyncpg.Pool, _FakePool()),
        heartbeat_pool=cast(asyncpg.Pool, _FakePool()),
        worker_pool=cast(asyncpg.Pool, _FakePool()),
    )

    async with open_worker_deps(settings, connections=connections) as _:
        notify_calls = [c for c in captured if c["label"] == "notify"]
        assert notify_calls, "notify conn must be built via open_dedicated_conn"
        assert all(c["command_timeout"] == 3.25 for c in notify_calls), (
            f"notify DSN factory must pass dispatcher_command_timeout: {captured}"
        )


# ── open_dedicated_conn must pass timeout= to asyncpg.connect ──────────────


async def test_open_dedicated_conn_passes_connection_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """open_dedicated_conn must pass timeout= to asyncpg.connect so connection
    establishment is bounded, not just query execution."""
    from taskq.worker import deps as deps_mod

    captured: dict[str, object] = {}

    class _Conn:
        def set_ssl_context(self, *a: object) -> None:
            pass

    async def _fake_connect(dsn: str, **kwargs: object) -> _Conn:
        captured.update(kwargs)
        return _Conn()

    monkeypatch.setattr(deps_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.setattr(deps_mod, "apply_keepalive_to_conn", lambda *a, **k: False)

    await deps_mod.open_dedicated_conn(
        "postgresql://x:x@localhost/x", label="cron", connect_timeout=7.5
    )

    assert captured.get("timeout") == 7.5, (
        "open_dedicated_conn must pass the operator's handshake bound as "
        f"timeout= to asyncpg.connect: {captured}"
    )


# ── _transient.py doc must correctly describe QueryCanceledError ───────────


async def test_transient_pg_errors_doc_describes_query_canceled_correctly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """QueryCanceledError (server-side 57014 - pg_cancel_backend, or a
    server-side statement_timeout, not a fired client-side command_timeout,
    which raises TimeoutError instead) must be classified as transient:
    present in TRANSIENT_PG_ERRORS, and retried (not fatal) by the cron
    loop when raised. Follows the same drive-it-through-the-cron-loop
    approach as test_cron_loop_treats_transient_error_as_retry_not_fatal
    above."""
    from types import SimpleNamespace
    from typing import cast

    from taskq._ids import new_uuid
    from taskq.backend._protocol import Backend
    from taskq.backend.clock import SystemClock
    from taskq.worker._transient import TRANSIENT_PG_ERRORS
    from taskq.worker.leader import MaintenanceLeader

    assert asyncpg.QueryCanceledError in TRANSIENT_PG_ERRORS, (
        "QueryCanceledError must be classified as transient - a server-side "
        "cancel/statement_timeout is retryable, not fatal"
    )

    tick_count = 0

    async def _failing_tick_cron(*args: object, **kwargs: object) -> None:
        nonlocal tick_count
        tick_count += 1
        raise asyncpg.QueryCanceledError("57014")

    monkeypatch.setattr("taskq.worker.leader.tick_cron", _failing_tick_cron)
    monkeypatch.setattr("taskq.worker._transient.DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)

    class _FakeCronConn:
        def transaction(self) -> object:
            class _Tx:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *a: object) -> bool:
                    return False

            return _Tx()

        def is_closed(self) -> bool:
            return False

        async def close(self) -> None:
            pass

        async def reset(self) -> None:
            # The deferred repair's interface on a real asyncpg connection;
            # a no-op here keeps the loop's retry cadence the test pins.
            pass

        def terminate(self) -> None:
            pass

    liveness = LoopLiveness()
    is_leader = asyncio.Event()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness,
            is_leader=is_leader,
            # cron_tick_limit: read by _cron_loop as the tick's cap (mirrors
            # the WorkerSettings default, DEFAULT_EVENT_WRITER_BATCH_SIZE).
            settings=SimpleNamespace(
                schema_name="taskq", dispatcher_command_timeout=2.5, cron_tick_limit=100
            ),
        ),
    )
    leader = MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )
    leader._cron_conn = _FakeCronConn()  # type: ignore[assignment]

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._cron_loop(shutdown))
    try:
        await asyncio.sleep(4.0)
        assert not task.done(), (
            f"cron loop must ride out QueryCanceledError, not die: "
            f"{task.exception() if task.done() else 'still running'}"
        )
        assert tick_count >= 3, f"cron loop must keep retrying: {tick_count} ticks"
    finally:
        shutdown.set()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(task, timeout=5.0)
