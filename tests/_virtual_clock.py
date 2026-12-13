"""A deterministic virtual clock for driving asyncio logic in tests.

Production code reads loop-local elapsed times from the event loop's clock, so
a loop whose clock only moves when it has nothing left to run turns
timing-dependent tests into exact timeline assertions: no wall-clock sleeps,
no tolerance windows, and no dependence on scheduler jitter under a loaded CI
runner.

:class:`VirtualClockLoop` replaces the selector wait. Every time the loop is
about to park, the selector moves the virtual clock straight to the next
scheduled timer and reports that no file descriptor is ready. Everything the
logic under test puts on the loop's timer heap (``call_later`` / ``call_at``,
which back ``asyncio.sleep``, ``asyncio.timeout`` and ``asyncio.wait_for``)
therefore fires at exactly the instant it asked for, in virtual seconds, as
fast as the process can iterate.

Two guards keep a broken scenario from hanging the suite instead of failing
it: parking with nothing scheduled is a deadlock (raises ``RuntimeError``), and
a loop that keeps re-entering with ready callbacks but never reaches a timer
(``await asyncio.sleep(0)`` in a loop) raises once it has burned
``max_zero_time_turns`` turns. The clock is also capped at
``max_virtual_time`` so a scenario that spins on timers fails at a stated bound
instead of running for an hour of virtual time.

:func:`run_virtual` is the entry point: it runs one coroutine on a fresh
virtual loop and fails the run when the coroutine leaves another task pending,
before that task can outlive the test and write into the next one.
"""

import asyncio
import selectors
from collections.abc import Callable, Coroutine
from typing import Any

#: How far one park advances the clock when it is already at the next timer.
#: The base event loop pops a scheduled callback only while its ``_when`` is
#: strictly inside ``loop.time() + _clock_resolution``, so the virtual time
#: step must exceed zero by more than floating-point rounding for a timer to
#: fire on the instant it was scheduled for rather than one turn later.
_CLOCK_RESOLUTION = 1e-9


class _VirtualClock:
    """The virtual timeline a :class:`VirtualClockLoop` reads its time from.

    Owns the clock value, its ceiling, and the no-progress tally, so the loop
    and its selector share one source of truth for virtual time.
    """

    def __init__(self, *, max_virtual_time: float, max_zero_time_turns: int) -> None:
        self._now = 0.0
        self._max_virtual_time = max_virtual_time
        self._max_zero_time_turns = max_zero_time_turns
        self._zero_time_turns = 0
        self._guard_tripped = False

    def time(self) -> float:
        return self._now

    def inject_stall(self, seconds: float) -> None:
        """Advance the clock by *seconds* without letting any task run.

        Models an event-loop stall: the loop thread is busy (a GIL-holding
        body, a synchronous driver call) so elapsed time grows while no
        callback gets to run.
        """
        if seconds < 0.0:
            raise ValueError(f"a stall cannot rewind the clock, got {seconds!r}")
        self._now += seconds

    def advance_to_next_timer(self, timeout: float | None) -> None:
        """Move the clock to the loop's next scheduled timer.

        *timeout* is what the loop passed to the selector: ``None`` when it
        has nothing ready and nothing scheduled, zero when it has ready
        callbacks to run first, and otherwise the seconds left until its
        earliest timer.
        """
        if timeout is None:
            # Nothing is left to wake the loop, so it cannot unwind even after a
            # guard has tripped: raise instead of spinning on an empty wait.
            raise RuntimeError(
                "VirtualClockLoop deadlock: every task is parked and no timer is "
                "scheduled, so nothing can ever wake the loop"
            )
        if self._guard_tripped:
            # A guard has already explained why this run fails, and the run
            # still has to unwind: asyncio cancels and awaits whatever is left
            # on the loop, which needs a clock that keeps moving. Keep
            # advancing, but stop policing, so the reported failure is not
            # replaced by a guard firing again during teardown.
            if timeout > 0.0:
                self._now += timeout
            return
        if timeout > 0.0:
            self._zero_time_turns = 0
            self._now += max(timeout, _CLOCK_RESOLUTION)
            if self._now > self._max_virtual_time:
                self._guard_tripped = True
                raise RuntimeError(
                    f"VirtualClockLoop passed its {self._max_virtual_time}s virtual-time "
                    f"ceiling at {self._now}s; raise max_virtual_time if the scenario "
                    "legitimately needs more time"
                )
            return
        # Ready callbacks with no timer due: the clock does not move, because
        # the loop is not waiting for time to pass, it is working through what
        # is already runnable. One turn is normal; an unbounded run of them is
        # a task rescheduling itself without ever waiting for anything.
        self._zero_time_turns += 1
        if self._zero_time_turns > self._max_zero_time_turns:
            self._guard_tripped = True
            raise RuntimeError(
                "VirtualClockLoop made no progress across "
                f"{self._max_zero_time_turns} turns with ready callbacks and no timer, "
                "so a task keeps rescheduling itself without ever waiting (an "
                "asyncio.sleep(0) loop?)"
            )


class _VirtualSelector(selectors.DefaultSelector):
    """Selector that advances the virtual clock instead of blocking.

    The base selector is still consulted first with a zero timeout, so a
    self-pipe wakeup from another thread is served at the current instant
    instead of being deferred behind a virtual-time jump.
    """

    def __init__(self, *, clock: _VirtualClock) -> None:
        super().__init__()
        self._clock = clock

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        ready = super().select(0)
        if ready:
            return ready
        self._clock.advance_to_next_timer(timeout)
        return []


class VirtualClockLoop(asyncio.SelectorEventLoop):
    """An asyncio event loop whose clock only moves when it has no work left.

    A timer that no ready callback is competing with fires at exactly the
    instant it was scheduled for, so a scenario's whole timeline is a
    deterministic function of its own awaits.
    """

    def __init__(
        self,
        *,
        max_virtual_time: float = 3600.0,
        max_zero_time_turns: int = 10_000,
    ) -> None:
        self._clock = _VirtualClock(
            max_virtual_time=max_virtual_time,
            max_zero_time_turns=max_zero_time_turns,
        )
        super().__init__(selector=_VirtualSelector(clock=self._clock))
        # The base loop tolerates a whole clock tick of lateness when it
        # decides which scheduled callbacks are due; that tick is the host
        # clock's resolution. On a virtual clock it is the difference between
        # a timer firing on its instant and one turn later.
        self._clock_resolution = _CLOCK_RESOLUTION

    def time(self) -> float:
        return self._clock.time()

    def inject_stall(self, seconds: float) -> None:
        """Freeze every other task while the clock moves forward by *seconds*."""
        self._clock.inject_stall(seconds)


def _leaked_task_report(tasks: list[asyncio.Task[Any]]) -> str:
    lines = "\n".join(f"  - task {task.get_name()!r}: {task.get_coro()!r}" for task in tasks)
    return (
        f"run_virtual finished with {len(tasks)} other task(s) still pending; the "
        f"coroutine must cancel and await everything it starts:\n{lines}"
    )


async def _run_to_completion[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
) -> T:
    result = await coro_factory()
    loop = asyncio.get_running_loop()
    current = asyncio.current_task()
    leaked = sorted(
        (task for task in asyncio.all_tasks(loop) if task is not current),
        key=lambda task: task.get_name(),
    )
    if leaked:
        for task in leaked:
            task.cancel()
        await asyncio.gather(*leaked, return_exceptions=True)
        raise AssertionError(_leaked_task_report(leaked))
    return result


def run_virtual[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    *,
    max_virtual_time: float = 3600.0,
    max_zero_time_turns: int = 10_000,
) -> T:
    """Run the coroutine *coro_factory* builds on a fresh virtual-clock loop.

    Takes a factory rather than a coroutine so nothing is created until the
    virtual loop is the running one, and so a scenario that fails while
    building deps leaves no un-awaited coroutine behind.

    Call it from a synchronous test: :meth:`asyncio.Runner.run` refuses to
    start while another loop is already running in the thread, which rules out
    calling it from inside an ``async def`` test.
    """
    with asyncio.Runner(
        loop_factory=lambda: VirtualClockLoop(
            max_virtual_time=max_virtual_time,
            max_zero_time_turns=max_zero_time_turns,
        )
    ) as runner:
        return runner.run(_run_to_completion(coro_factory))
