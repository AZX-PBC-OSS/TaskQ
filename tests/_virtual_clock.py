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
import threading
import warnings
from collections.abc import Callable, Coroutine
from typing import Any, cast

#: Virtual clock resolution assigned to ``loop._clock_resolution`` and used as
#: the minimum non-zero step. CPython's ``BaseEventLoop._run_once`` treats
#: timers as due up to ``end_time = self.time() + self._clock_resolution``; a
#: coarser host clock resolution would fire future timers early and batch
#: distinct virtual instants together.
_CLOCK_RESOLUTION = 1e-9

#: Real wall-clock bound when waiting on the underlying selector for a pending
#: executor call to wake the loop through its self-pipe.
_EXTERNAL_WAKEUP_TIMEOUT_S = 30.0

#: Virtual-time bound per cancellation round when reaping leaked tasks so a
#: cleanup block parked on an untimed wait cannot deadlock teardown.
_LEAK_REAP_VIRTUAL_STEP_S = 1.0
_LEAK_REAP_ROUNDS = 2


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

    def begin_teardown(self) -> None:
        """Stop policing virtual-time bounds while leaked tasks are unwound."""
        self._guard_tripped = True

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

    Polls the base selector with a zero timeout first so already-pending
    self-pipe wakeups are served before advancing virtual time (best-effort: a
    wakeup arriving after that poll and before the clock jump is served on the
    next turn). When executor work is in flight, waits on the base selector up
    to a real-time bound so thread completions wake the loop instead of being
    misreported as a deadlock.
    """

    def __init__(
        self,
        *,
        clock: _VirtualClock,
        has_pending_external_work: Callable[[], bool],
        external_wakeup_timeout: float = _EXTERNAL_WAKEUP_TIMEOUT_S,
    ) -> None:
        super().__init__()
        self._clock = clock
        self._has_pending_external_work = has_pending_external_work
        self._external_wakeup_timeout = external_wakeup_timeout

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        ready = super().select(0)
        if ready:
            return ready
        if self._has_pending_external_work():
            if timeout is None:
                ready = super().select(self._external_wakeup_timeout)
                if ready:
                    return ready
                raise RuntimeError(
                    f"VirtualClockLoop timed out waiting {self._external_wakeup_timeout}s in "
                    "real time for a pending executor call to wake the loop"
                )
            if timeout > 0.0:
                ready = super().select(min(timeout, self._external_wakeup_timeout))
                if ready:
                    return ready
                if timeout > self._external_wakeup_timeout:
                    raise RuntimeError(
                        f"VirtualClockLoop timed out waiting {self._external_wakeup_timeout}s in "
                        "real time for a pending executor call to wake the loop"
                    )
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
        self._pending_executor_futures: set[asyncio.Future[Any]] = set()
        super().__init__(
            selector=_VirtualSelector(
                clock=self._clock,
                has_pending_external_work=self._has_pending_executor_work,
            )
        )
        # BaseEventLoop._run_once treats timers with _when <= self.time() +
        # _clock_resolution as due; shrinking _clock_resolution keeps distinct
        # virtual instants from being batched early on coarse host clocks.
        self._clock_resolution = _CLOCK_RESOLUTION

    def _has_pending_executor_work(self) -> bool:
        return any(not future.done() for future in self._pending_executor_futures)

    def time(self) -> float:
        return self._clock.time()

    def begin_teardown(self) -> None:
        """Disable virtual-time guard policing while leaked tasks are reaped."""
        self._clock.begin_teardown()

    def inject_stall(self, seconds: float) -> None:
        """Freeze every other task while the clock moves forward by *seconds*."""
        self._clock.inject_stall(seconds)

    def run_in_executor[T](
        self,
        executor: Any,
        func: Callable[..., T],
        *args: Any,
    ) -> asyncio.Future[T]:
        future = super().run_in_executor(executor, func, *args)
        self._pending_executor_futures.add(future)
        future.add_done_callback(self._pending_executor_futures.discard)
        return future

    async def shutdown_default_executor(
        self,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: overrides BaseEventLoop.shutdown_default_executor's stdlib signature.
    ) -> None:
        """Join the default executor in real time without touching the virtual clock."""
        self._executor_shutdown_called = True  # pyright: ignore[reportAttributeAccessIssue]  # Why: BaseEventLoop records shutdown on this private flag before joining the default executor.
        executor: Any = getattr(self, "_default_executor", None)
        if executor is None:
            return
        done = threading.Event()
        errors: list[BaseException] = []

        def _join_executor() -> None:
            try:
                executor.shutdown(wait=True)
            except BaseException as exc:
                errors.append(exc)
            finally:
                done.set()

        thread = threading.Thread(target=_join_executor, daemon=True)
        thread.start()
        if not done.wait(timeout=timeout):
            warnings.warn(
                f"The executor did not finish joining its threads within {timeout} seconds.",
                RuntimeWarning,
                stacklevel=2,
            )
            executor.shutdown(wait=False)
            return
        thread.join()
        if errors:
            raise errors[0]


def _leaked_task_report(tasks: list[asyncio.Task[Any]]) -> str:
    lines = "\n".join(f"  - task {task.get_name()!r}: {task.get_coro()!r}" for task in tasks)
    return (
        f"run_virtual finished with {len(tasks)} other task(s) still pending; the "
        f"coroutine must cancel and await everything it starts:\n{lines}"
    )


async def _reap_leaked_tasks(
    leaked: list[asyncio.Task[Any]],
    loop: VirtualClockLoop,
) -> None:
    """Cancel and await leaked tasks in bounded virtual-time rounds.

    Using bounded ``asyncio.wait`` rounds prevents a leaked task whose
    ``finally`` awaits an untimed event from hitting ``select(None)``: the
    first round expires on its virtual timer and the second cancels the stuck
    cleanup wait cleanly.
    """
    loop.begin_teardown()
    pending: set[asyncio.Task[Any]] = set(leaked)
    for _ in range(_LEAK_REAP_ROUNDS):
        if not pending:
            break
        for task in pending:
            task.cancel()
        done, pending = await asyncio.wait(pending, timeout=_LEAK_REAP_VIRTUAL_STEP_S)
        for task in done:
            if not task.cancelled():
                task.exception()


async def _run_to_completion[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
) -> T:
    body_error: BaseException | None = None
    result: T | None = None
    try:
        result = await coro_factory()
    except BaseException as exc:
        body_error = exc

    loop = asyncio.get_running_loop()
    current = asyncio.current_task()
    leaked = sorted(
        (task for task in asyncio.all_tasks(loop) if task is not current),
        key=lambda task: task.get_name(),
    )
    if leaked:
        if isinstance(loop, VirtualClockLoop):
            await _reap_leaked_tasks(leaked, loop)
        report = _leaked_task_report(leaked)
        if body_error is not None:
            body_error.add_note(report)
            raise body_error
        raise AssertionError(report)
    if body_error is not None:
        raise body_error
    return cast("T", result)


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
    runner = asyncio.Runner(
        loop_factory=lambda: VirtualClockLoop(
            max_virtual_time=max_virtual_time,
            max_zero_time_turns=max_zero_time_turns,
        )
    )
    primary_exc: BaseException | None = None
    try:
        return runner.run(_run_to_completion(coro_factory))
    except BaseException as exc:
        primary_exc = exc
        raise
    finally:
        try:
            runner.close()
        except BaseException as close_exc:
            if primary_exc is None:
                raise
            primary_exc.add_note(f"VirtualClockLoop teardown also failed: {close_exc!r}")
