"""Behavioural tests for the virtual-clock test helper.

Every test here drives the helper the way a heartbeat or scheduler test does:
a synchronous test body hands one coroutine to ``run_virtual`` and asserts on
the timeline and outcome it produced. The guards are proven by making the
scenario misbehave (deadlock, spin, overrun the ceiling, leak a task) and
checking the run fails loudly instead of hanging or passing.
"""

import asyncio
import time
import warnings

import pytest

from tests._virtual_clock import VirtualClockLoop, run_virtual


def test_timers_fire_at_their_scheduled_virtual_instant_and_in_order() -> None:
    """Sleeps complete on the instant they asked for, earliest first."""

    async def scenario() -> list[float]:
        loop = asyncio.get_running_loop()

        async def sleep_then_record(delay: float) -> None:
            await asyncio.sleep(delay)
            fired.append(loop.time())

        fired: list[float] = []
        await asyncio.gather(
            sleep_then_record(0.25),
            sleep_then_record(1.0),
            sleep_then_record(0.5),
        )
        return fired

    assert run_virtual(scenario) == pytest.approx([0.25, 0.5, 1.0], abs=1e-9)


def test_asyncio_timeout_cuts_a_stalled_coroutine_at_its_exact_instant() -> None:
    """The real ``asyncio.timeout`` fires at its deadline in virtual seconds."""

    async def scenario() -> float:
        loop = asyncio.get_running_loop()
        started = loop.time()
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(2.5):
                await asyncio.sleep(3600.0)
        return loop.time() - started

    assert run_virtual(scenario) == pytest.approx(2.5, abs=1e-9)


def test_a_loop_with_no_scheduled_timer_fails_loudly_instead_of_hanging() -> None:
    """A park with nothing scheduled is a deadlock, not an infinite wait."""

    async def scenario() -> None:
        await asyncio.Event().wait()

    with pytest.raises(RuntimeError, match="deadlock"):
        run_virtual(scenario)


def test_a_task_that_never_waits_for_a_timer_fails_loudly() -> None:
    """An ``asyncio.sleep(0)`` loop trips the no-progress guard."""

    async def scenario() -> None:
        while True:  # noqa: ASYNC110 # Why: the endless sleep(0) loop IS the scenario the guard must catch; replacing it with an event wait would test nothing.
            await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match="made no progress"):
        run_virtual(scenario, max_zero_time_turns=50)


def test_a_tripped_guard_still_lets_the_run_be_cancelled_and_reaped() -> None:
    """The guard explains the failure once, and the teardown still completes.

    Closing the runner cancels and awaits whatever the failed run left
    behind. If the guard fired again during that teardown it would replace the
    reported failure and destroy the run's tasks while they were still
    pending, so the scenario's own cleanup is the observable proof that the
    trip was not sticky.
    """
    reaped: list[str] = []

    async def scenario() -> None:
        try:
            while True:  # noqa: ASYNC110 # Why: the endless sleep(0) loop IS the scenario that trips the guard.
                await asyncio.sleep(0)
        finally:
            reaped.append("cancelled and awaited")

    with pytest.raises(RuntimeError, match="made no progress"):
        run_virtual(scenario, max_zero_time_turns=50)

    assert reaped == ["cancelled and awaited"], (
        "the runner could not cancel and await the failed run's task, so the "
        "guard fired again during teardown instead of letting it unwind"
    )


def test_a_run_past_the_virtual_time_ceiling_fails_loudly() -> None:
    """A scenario that schedules further out than the ceiling is refused."""

    async def scenario() -> None:
        await asyncio.sleep(10.0)

    with pytest.raises(RuntimeError, match="virtual-time ceiling"):
        run_virtual(scenario, max_virtual_time=5.0)


def test_a_leaked_task_fails_the_run_and_is_named() -> None:
    """A leaked task is cancelled and awaited, then named in the failure."""
    reaped: list[str] = []

    async def forgotten_timer() -> None:
        try:
            await asyncio.sleep(60.0)
        finally:
            reaped.append("cancelled and awaited")

    async def scenario() -> None:
        asyncio.get_running_loop().create_task(forgotten_timer(), name="forgotten-timer")
        await asyncio.sleep(0)  # Let the task park in its sleep before it is leaked.

    with pytest.raises(AssertionError, match="forgotten-timer"):
        run_virtual(scenario)

    assert reaped == ["cancelled and awaited"]


def test_inject_stall_advances_the_clock_without_yielding() -> None:
    """A stall moves ``loop.time()`` in place: no other task runs in between."""

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        assert isinstance(loop, VirtualClockLoop), "run_virtual must install its own loop"
        started: list[float] = []

        async def record_start() -> None:
            started.append(loop.time())

        scheduled = loop.create_task(record_start())
        before = loop.time()
        loop.inject_stall(2.0)

        assert loop.time() - before == pytest.approx(2.0, abs=1e-9)
        assert started == [], "inject_stall must not yield to another task"

        await asyncio.sleep(0)
        assert started == pytest.approx([2.0], abs=1e-9), (
            "the task scheduled before the stall must observe the stalled clock"
        )
        await scheduled

    run_virtual(scenario)


def _blocking_call() -> int:
    """A short real blocking call of the shape ``asyncio.to_thread`` carries."""
    time.sleep(0.05)
    return 42


def test_a_thread_backed_await_completes_instead_of_reporting_a_deadlock() -> None:
    """``asyncio.to_thread`` wakes the loop via the self-pipe instead of deadlocking."""

    async def scenario() -> int:
        return await asyncio.to_thread(_blocking_call)

    assert run_virtual(scenario) == 42


def test_a_thread_backed_await_inside_timeout_completes_before_deadline() -> None:
    """A real executor call inside ``asyncio.timeout`` is not cut immediately by virtual jumps."""

    async def scenario() -> int:
        async with asyncio.timeout(5.0):
            return await asyncio.to_thread(_blocking_call)

    assert run_virtual(scenario) == 42


def test_the_default_executor_shutdown_does_not_eat_the_virtual_time_ceiling() -> None:
    """Joining the default executor belongs to real time, not the virtual clock."""

    async def scenario() -> int:
        return await asyncio.to_thread(lambda: 1)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert run_virtual(scenario, max_virtual_time=5.0) == 1
    executor_warnings = [w for w in caught if "executor" in str(w.message)]
    assert not executor_warnings, (
        f"teardown warned about the default executor: {[str(w.message) for w in caught]}"
    )


def test_a_failing_scenario_keeps_its_own_exception_and_names_leaked_tasks() -> None:
    """A leaked task whose cleanup parks untimed never masks the scenario's own error."""

    async def scenario() -> None:
        async def leaked() -> None:
            try:
                await asyncio.sleep(60.0)
            finally:
                await asyncio.Event().wait()

        asyncio.get_running_loop().create_task(leaked(), name="leaked")
        await asyncio.sleep(0)
        raise AssertionError("the scenario's real diagnostic")

    with pytest.raises(AssertionError, match="the scenario's real diagnostic") as exc_info:
        run_virtual(scenario)

    notes = "\n".join(getattr(exc_info.value, "__notes__", []))
    assert "leaked" in notes, f"expected leaked task note on scenario exception, got: {notes!r}"
