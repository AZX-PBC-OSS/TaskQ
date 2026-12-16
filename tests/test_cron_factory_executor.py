"""Tests for the cron payload-factory daemon executor and process-wide residue bounds.

Covers pool isolation from the event loop's default executor, saturation
retirement, non-retirement under live load, cancelled queued calls, bounded
non-blocking admission, failed worker startup, retired generation worker exit,
``SystemExit`` containment, process-wide residue ceilings, and interpreter exit
after a hung factory times out.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import textwrap
import threading
from collections.abc import Callable
from pathlib import Path

import pytest
import structlog.testing

import taskq
from taskq.cron import (
    _FACTORY_POOL_RESIDUE_LIMIT,
    _FACTORY_POOL_SIZE,
    CronFactoryPoolRefusedError,
    _DaemonFactoryExecutor,
    resolve_payload,
)
from taskq.exceptions import SystemExitCarrierError
from taskq.testing.assertions import wait_for_condition


def _trivial_sync_factory() -> dict[str, object]:
    """Instantaneous sync factory used to probe healthy pool turnaround."""
    return {}


# ── A hung factory strands threads outside the actor pool ──────────────
#
# A sync factory that never returns is cut off at the per-factory
# deadline, but the thread already running it cannot be interrupted: it
# stays parked inside the factory. A schedule whose factory hangs every
# fire strands one such thread per tick, and cron ticks forever. Those
# stranded threads must come from cron's own bounded pool, never from the
# pool sync actor bodies check out of - otherwise one permanently hung
# schedule silently eats the fleet's actor execution capacity, a
# slow-motion outage no cron metric reports.


_HUNG_FACTORY_RELEASE = threading.Event()
"""Release flag for :func:`_hung_sync_factory` - module scope because the
factory is resolved by dotted path, so the test can only reach it here."""


def _hung_sync_factory() -> dict[str, object]:
    """Sync factory that blocks until the test releases it, recording the
    thread it was parked on so the test can identify that thread's pool."""
    current = threading.current_thread()
    _HUNG_PARKED_THREADS.append(current)
    _HUNG_FACTORY_ACTIVE.append(current)
    try:
        _HUNG_FACTORY_RELEASE.wait(60.0)
        return {}
    finally:
        _HUNG_FACTORY_ACTIVE.remove(current)


_HUNG_PARKED_THREADS: list[threading.Thread] = []
"""Threads :func:`_hung_sync_factory` was parked on, in call order."""

_HUNG_FACTORY_ACTIVE: list[threading.Thread] = []
"""Hung-factory bodies that have started but not yet returned."""


async def _release_hung_factories() -> None:
    """Release every parked factory and wait until none is still running.

    Draining before the next test clears the shared event prevents a released
    worker from missing the release and remaining parked into that test.
    """
    _HUNG_FACTORY_RELEASE.set()
    await wait_for_condition(
        lambda: not _HUNG_FACTORY_ACTIVE,
        description="released payload factories to finish",
    )


@pytest.mark.asyncio
async def test_resolve_payload_hung_factories_never_strand_actor_pool_threads() -> None:
    """Threads stranded by hung payload factories must belong to cron's own pool.

    The per-factory deadline bounds how long a tick waits, not how long the
    factory runs: each cut-off call leaves its thread parked inside the
    factory until the factory itself returns, which a truly hung one never
    does. Cron ticks indefinitely, so one permanently hung schedule strands
    a thread per tick. If those calls run on the loop's default thread pool
    (where sync actor bodies run), the hung schedule steadily consumes the
    worker's own execution capacity until sync actors have no thread left,
    with nothing in the cron telemetry to explain it. Cron must run sync
    factories only on its dedicated ``taskq-cron-factory-*`` threads, distinct
    from threads served by the loop's default executor.
    """
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    loop = asyncio.get_running_loop()

    dotted = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    probes = [asyncio.create_task(resolve_payload(dotted, {}, timeout_s=30.0)) for _ in range(3)]
    try:
        # Concurrent probes with the parks observed directly: a 0.05s cut
        # races the worker's claim of a queued call, and the abandoned
        # branch then cancels it so the factory never runs - a lazily
        # started pool thread can boot slower than such a cut.
        await wait_for_condition(
            lambda: len(_HUNG_PARKED_THREADS) == 3,
            description="every hung factory to reach a thread before the pool is judged",
        )
        default_thread = await loop.run_in_executor(None, threading.current_thread)
        assert not default_thread.name.startswith("taskq-cron-factory-")
        assert all(t.name.startswith("taskq-cron-factory-") for t in _HUNG_PARKED_THREADS), (
            "expected every hung payload factory to run on a dedicated "
            "taskq-cron-factory-* worker thread; got "
            f"{[t.name for t in _HUNG_PARKED_THREADS]!r}"
        )
        assert default_thread not in _HUNG_PARKED_THREADS, (
            "a hung payload factory ran on the loop's default executor thread "
            f"{default_thread.name!r} shared with sync actor bodies"
        )
    finally:
        for probe in probes:
            probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        await _release_hung_factories()


@pytest.mark.asyncio
async def test_resolve_payload_healthy_factory_survives_a_saturated_cron_pool() -> None:
    """A pool whose every thread is stranded on abandoned work must be
    retired, not queue new work behind it forever.

    The cron-dedicated factory pool is finite (_FACTORY_POOL_SIZE) and a
    stdlib executor cannot recall a parked thread, so that many hung sync
    factories strand the whole pool. Without recovery a healthy factory
    then queues behind the residue and misses every deadline for the rest
    of the process's life - cron's own contention against itself, one
    level in from where the actor-pool isolation fixed it. The contract:
    the submit path detects the fully-stranded pool, retires it loudly
    (one WARN, naming the residue), and the healthy factory resolves on a
    fresh pool. The parked threads are not reclaimed - they finish when
    their factories return, which the test's release forces so nothing
    outlives it.
    """
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    dotted = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    pool_size = _FACTORY_POOL_SIZE
    probes = [
        asyncio.create_task(resolve_payload(dotted, {}, timeout_s=30.0)) for _ in range(pool_size)
    ]
    try:
        # Saturate the dedicated cron factory pool with _FACTORY_POOL_SIZE
        # hung calls: each parks its worker thread until released. The
        # probes run concurrently with the parks observed directly, because
        # a 0.05s cut races the worker's claim of a queued call and the
        # abandoned branch then cancels it before the factory ever runs.
        await wait_for_condition(
            lambda: len(_HUNG_PARKED_THREADS) == pool_size,
            description="every hung factory to strand its own pool thread",
        )
        retired_generation_threads = list(_HUNG_PARKED_THREADS)
        # The waiters leave (cancelled here rather than by a deadline): the
        # parked calls are now abandoned residue, the shape retirement
        # exists to recognize.
        for probe in probes:
            probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)

        # A completely healthy, instantaneous factory must now resolve -
        # the saturated pool was retired instead of queueing this call
        # behind residue it could never pass.
        with structlog.testing.capture_logs() as captured:
            result = await asyncio.wait_for(
                resolve_payload(
                    f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}",
                    {},
                    timeout_s=5.0,
                ),
                timeout=5.0,
            )
        assert result == {}

        retired = [e for e in captured if e["event"] == "cron-factory-pool-saturated-retired"]
        assert len(retired) == 1, (
            f"expected exactly one pool-retirement WARN, got {len(retired)} - "
            "retirement must be loud (it is the only place an operator learns "
            "hung schedules stranded a pool) and must not spam per submit"
        )
        assert retired[0]["log_level"] == "warning"
        assert retired[0]["occupied"] == pool_size, (
            "the WARN must report the retired generation's occupancy as captured "
            "under the pool lock; a sample taken later races the workers"
        )
        assert retired[0]["abandoned"] == pool_size
    finally:
        for probe in probes:
            if not probe.done():
                probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        await _release_hung_factories()

    # The retired generation's threads leave as soon as their factories
    # return: retirement queued one exit sentinel per worker, so they do not
    # sit on the retired queue for the rest of the process's life.
    for thread in retired_generation_threads:
        thread.join(timeout=5)
        assert not thread.is_alive(), (
            "a thread of the retired generation is still parked on its queue "
            "after its factory returned: retirement never told it to exit"
        )


_SLOW_FACTORY_RELEASE = threading.Event()
_SLOW_FACTORY_STARTED: list[threading.Thread] = []


def _slow_sync_factory() -> dict[str, object]:
    """Slow-but-alive sync factory: holds its thread until the test releases it."""
    _SLOW_FACTORY_STARTED.append(threading.current_thread())
    _SLOW_FACTORY_RELEASE.wait(60.0)
    return {"slow": True}


@pytest.mark.asyncio
async def test_resolve_payload_busy_but_alive_cron_pool_is_not_retired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retirement is for ABANDONED residue, not busyness: a pool whose
    threads are all occupied by slow-but-alive factories their waiters
    still await must serve a queued call as soon as a thread frees, and
    must not be retired out from under live work.
    """
    import importlib

    cron_mod = importlib.import_module("taskq.cron")

    pool_size = _FACTORY_POOL_SIZE
    dotted_slow = f"{_slow_sync_factory.__module__}.{_slow_sync_factory.__qualname__}"
    dotted_trivial = f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}"
    _SLOW_FACTORY_RELEASE.clear()
    _SLOW_FACTORY_STARTED.clear()
    admitted: list[str] = []
    real_submit = cron_mod._submit_factory_call

    def _recording_submit(factory: Callable[[], object], *, name: str) -> tuple[object, object]:
        result = real_submit(factory, name=name)
        admitted.append(name)
        return result

    monkeypatch.setattr(cron_mod, "_submit_factory_call", _recording_submit)

    slow = [
        asyncio.create_task(resolve_payload(dotted_slow, {}, timeout_s=5.0))
        for _ in range(pool_size)
    ]
    healthy: asyncio.Task[dict[str, object]] | None = None
    try:
        await wait_for_condition(
            lambda: len(_SLOW_FACTORY_STARTED) == pool_size,
            description="every slow factory to occupy its pool thread",
        )
        with structlog.testing.capture_logs() as captured:
            # Queue a healthy call behind live work: it resolves as soon as
            # the release below frees the first slow call's thread.
            healthy = asyncio.create_task(resolve_payload(dotted_trivial, {}, timeout_s=5.0))
            await wait_for_condition(
                lambda: dotted_trivial in admitted,
                description="healthy call to be admitted behind the occupied workers",
            )
            _SLOW_FACTORY_RELEASE.set()
            results = await asyncio.wait_for(asyncio.gather(*slow, healthy), timeout=10.0)
    finally:
        _SLOW_FACTORY_RELEASE.set()
        await asyncio.gather(
            *slow,
            *(() if healthy is None else (healthy,)),
            return_exceptions=True,
        )
    assert results[:pool_size] == [{"slow": True}] * pool_size
    assert results[pool_size] == {}
    assert not [e for e in captured if e["event"] == "cron-factory-pool-saturated-retired"], (
        "a busy-but-alive pool was retired - retirement is only for pools "
        "whose every thread is stranded on work nobody waits for"
    )


# ── The factory executor: daemon workers, bounded residue ───────────
#
# A sync payload factory that never returns cannot be interrupted: its
# deadline only stops the waiter, leaving the thread parked until the
# factory itself returns. Those threads are why the executor is cron's own
# (never the loop's default pool, where sync actor bodies run) and why it
# is bounded: an interpreter waiting for them never exits, and a process
# spawning them without limit runs out of threads. The contracts below are
# pinned on the executor directly where the contract is the executor's own
# (admission, retirement, cancelled queued work), and through
# resolve_payload where the contract is cron's.

_FACTORY_BODY_RUNS: list[str] = []
"""Payload-factory bodies that actually ran, so a skipped call is observable."""


def _recording_factory() -> dict[str, object]:
    _FACTORY_BODY_RUNS.append("ran")
    return {}


def _exiting_sync_factory() -> dict[str, object]:
    """A sync factory whose own code calls ``sys.exit()``."""
    raise SystemExit("factory exited")


def _gated_factory(
    gate: threading.Event, started: threading.Event
) -> Callable[[], dict[str, object]]:
    """A factory that holds its thread until the test opens *gate*."""

    def factory() -> dict[str, object]:
        started.set()
        gate.wait(60.0)
        return {}

    return factory


def _test_executor(pending_limit: int) -> _DaemonFactoryExecutor:
    """A single-worker executor for the executor-contract tests."""
    return _DaemonFactoryExecutor(
        max_workers=1, pending_limit=pending_limit, thread_name_prefix="taskq-test-factory"
    )


def test_executor_skips_a_queued_call_whose_waiter_cancelled() -> None:
    """A call cancelled before a thread reaches it runs nothing.

    The waiter is gone, so running the body would enter user code nobody
    wants the result of and hold a thread a waiting call could have had.
    The cancellation is the future's own cancel, exactly what
    ``asyncio.wrap_future`` applies when a per-factory deadline cuts a call.
    """
    executor = _test_executor(pending_limit=4)
    gate = threading.Event()
    started = threading.Event()
    _FACTORY_BODY_RUNS.clear()
    try:
        first = executor.submit(_gated_factory(gate, started))
        assert started.wait(timeout=5), "the single worker never started the gating call"

        skipped = executor.submit(_recording_factory)
        assert skipped.cancel(), (
            "the queued call should still be waiting for a thread, so the "
            "waiter's cancellation applies to it"
        )

        gate.set()
        assert first.result(timeout=5) == {}
        # The queue is FIFO, so a call submitted after the cancelled one runs
        # only once the worker has passed over it.
        assert executor.submit(_recording_factory).result(timeout=5) == {}
    finally:
        gate.set()
        executor.shutdown(wait=True)

    assert _FACTORY_BODY_RUNS == ["ran"], (
        "the cancelled call ran its body: a call nobody waits for still entered "
        "user code and occupied a pool thread"
    )


@pytest.mark.asyncio
async def test_an_exhausted_budget_cancels_a_factory_still_queued() -> None:
    """A call that has not started must not run after its waiter times out.

    When the budget is already gone before the call can run, ``resolve_payload``
    fails immediately with ``TimeoutError`` and never executes the queued
    factory body even once a thread frees.
    """
    dotted_slow = f"{_slow_sync_factory.__module__}.{_slow_sync_factory.__qualname__}"
    dotted_recording = f"{_recording_factory.__module__}.{_recording_factory.__qualname__}"
    dotted_trivial = f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}"
    _SLOW_FACTORY_RELEASE.clear()
    _SLOW_FACTORY_STARTED.clear()
    _FACTORY_BODY_RUNS.clear()
    slow = [
        asyncio.create_task(resolve_payload(dotted_slow, {}, timeout_s=30.0))
        for _ in range(_FACTORY_POOL_SIZE)
    ]
    try:
        await wait_for_condition(
            lambda: len(_SLOW_FACTORY_STARTED) == _FACTORY_POOL_SIZE,
            description="every factory pool thread to be occupied before the timed-out call",
        )

        with pytest.raises(TimeoutError, match="whole budget"):
            await resolve_payload(dotted_recording, {}, timeout_s=0.0)

        _SLOW_FACTORY_RELEASE.set()
        await asyncio.gather(*slow)
        # FIFO draining followed by another resolved call proves the executor
        # has passed the timed-out call's queue position.
        assert await resolve_payload(dotted_trivial, {}, timeout_s=5.0) == {}
        assert _FACTORY_BODY_RUNS == [], (
            "the queued factory ran after its caller timed out: the early "
            "deadline branch never prevented execution"
        )
    finally:
        _SLOW_FACTORY_RELEASE.set()
        await asyncio.gather(*slow, return_exceptions=True)


def test_executor_refuses_a_call_when_its_queue_is_full() -> None:
    """Admission is bounded and refused immediately, never blocked.

    Submits come from the event loop, so a blocking put on a full queue
    would freeze every timer behind factories that may never return. The
    refusal is a named error the caller can act on, and the refused call
    never runs.
    """
    executor = _test_executor(pending_limit=2)
    gate = threading.Event()
    started = threading.Event()
    _FACTORY_BODY_RUNS.clear()
    try:
        executor.submit(_gated_factory(gate, started))
        assert started.wait(timeout=5), "the single worker never started the gating call"
        executor.submit(_recording_factory)
        executor.submit(_recording_factory)

        with pytest.raises(CronFactoryPoolRefusedError, match="queue is full"):
            executor.submit(_recording_factory)
    finally:
        gate.set()
        executor.shutdown(wait=True)

    assert _FACTORY_BODY_RUNS == ["ran", "ran"], (
        f"expected the two admitted calls to run and the refused one not to; saw {_FACTORY_BODY_RUNS}"
    )


def test_executor_never_runs_a_call_whose_worker_failed_to_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A submission exception must not leave the factory queued to run later.

    Thread creation can fail under process-wide resource pressure. If the
    call is already queued when that happens, a later successful submission
    starts a worker that runs the refused call after its caller recorded the
    failure, producing factory side effects nobody is waiting for.
    """
    executor = _DaemonFactoryExecutor(
        max_workers=2, pending_limit=4, thread_name_prefix="taskq-test-factory"
    )
    runs: list[str] = []
    workers: list[threading.Thread] = []

    def refused_factory() -> dict[str, object]:
        runs.append("refused")
        return {}

    def admitted_factory() -> dict[str, object]:
        runs.append("admitted")
        workers.append(threading.current_thread())
        return {}

    with monkeypatch.context() as patch:

        def fail_start_runtime(self: threading.Thread) -> None:
            raise RuntimeError("cannot start worker")

        patch.setattr(threading.Thread, "start", fail_start_runtime)
        with pytest.raises(CronFactoryPoolRefusedError, match="cannot start worker") as exc_info:
            executor.submit(refused_factory)
        assert isinstance(exc_info.value.__cause__, RuntimeError)

        def fail_start_oserror(self: threading.Thread) -> None:
            raise OSError("resource temporarily unavailable")

        patch.setattr(threading.Thread, "start", fail_start_oserror)
        with pytest.raises(
            CronFactoryPoolRefusedError, match="resource temporarily unavailable"
        ) as os_exc_info:
            executor.submit(refused_factory)
        assert isinstance(os_exc_info.value.__cause__, OSError)

    try:
        assert executor.submit(admitted_factory).result(timeout=5) == {}
        assert runs == ["admitted"], (
            "the factory whose submission raised ran anyway on the next worker; "
            "its caller was told it was refused and stopped waiting"
        )
    finally:
        executor.shutdown(wait=False)
        for worker in workers:
            worker.join(timeout=5)
            assert not worker.is_alive()


def test_retired_generation_exits_its_idle_workers_and_refuses_new_calls() -> None:
    """Retirement closes the generation for good and lets its workers leave.

    A retired generation can never serve new work, so a submit must fail
    immediately instead of queueing a call nobody will run, and an idle
    worker must exit rather than wait on the retired queue for the rest of
    the process's life. Retiring never waits: the caller retires a
    generation precisely because a thread may be parked in a factory that
    will not return.
    """
    executor = _test_executor(pending_limit=2)
    workers: list[threading.Thread] = []

    def record_worker_thread() -> dict[str, object]:
        workers.append(threading.current_thread())
        return {}

    try:
        assert executor.submit(record_worker_thread).result(timeout=5) == {}
    finally:
        executor.shutdown(wait=False)

    assert len(workers) == 1
    workers[0].join(timeout=5)
    assert not workers[0].is_alive(), (
        "the retired generation's idle worker is still waiting on its queue: "
        "retirement never told it to exit, so every retired generation would "
        "leave its threads behind"
    )
    with pytest.raises(CronFactoryPoolRefusedError, match="is retired"):
        executor.submit(record_worker_thread)


@pytest.mark.asyncio
async def test_systemexit_from_a_sync_factory_reaches_its_waiter_and_spares_the_worker() -> None:
    """A factory's ``sys.exit()`` is carried to the waiter, not raised on the thread.

    Raised out of the worker loop it would kill that worker for the
    process's life, shrinking the pool by one silently; swallowed it would
    turn a factory bug into a successful fire with an empty payload. It is
    attached to the future instead, so the waiter sees
    ``SystemExitCarrierError`` (an ordinary exception the tick's per-schedule
    handling records) and the thread returns to the queue.
    """
    dotted_exit = f"{_exiting_sync_factory.__module__}.{_exiting_sync_factory.__qualname__}"
    with pytest.raises(SystemExitCarrierError) as exc_info:
        await resolve_payload(dotted_exit, {}, timeout_s=5.0)
    assert isinstance(exc_info.value.original, SystemExit)

    # A dead worker would leave the pool one thread short, which shows up as
    # one of a full generation's hung calls never reaching a thread.
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    dotted_hung = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    probes = [
        asyncio.create_task(resolve_payload(dotted_hung, {}, timeout_s=30.0))
        for _ in range(_FACTORY_POOL_SIZE)
    ]
    try:
        # Concurrent probes with the parks observed directly: a 0.05s cut
        # races the worker's claim of a queued call, and the abandoned
        # branch then cancels it so the factory never runs - a lazily
        # started pool thread can boot slower than such a cut.
        await wait_for_condition(
            lambda: len(set(_HUNG_PARKED_THREADS)) == _FACTORY_POOL_SIZE,
            description=(
                "each hung call to reach its own thread of the generation the "
                "SystemExit factory ran on: a worker that died there leaves the "
                "generation permanently one thread short"
            ),
        )
    finally:
        for probe in probes:
            probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        await _release_hung_factories()


def test_interpreter_exits_after_a_hung_factory_times_out() -> None:
    """A process that times out on a permanently hung factory still exits.

    This is the failure the executor exists for, and it only shows up at the
    process boundary: a standard ``ThreadPoolExecutor``'s workers are
    non-daemon and joined at interpreter shutdown, so a factory blocked
    forever past its deadline parks the interpreter in
    ``concurrent.futures.thread._python_exit``. Process exit, and with it a
    worker's SIGTERM shutdown, then overruns whatever budget the supervisor
    allowed. The child is the real shape of it: resolve a sync factory, time
    out at the deadline, exit.
    """
    taskq_init = taskq.__file__
    assert taskq_init is not None, "taskq is a regular package, so it has a source file"
    # Pin the child to THIS checkout's tree: a shared .venv binds `taskq` to
    # whichever tree last installed it, which in a worktree is another commit.
    package_root = str(Path(taskq_init).resolve().parent.parent)
    script = textwrap.dedent(
        """
        import asyncio
        import threading

        from taskq.cron import resolve_payload


        started = threading.Event()


        def _never_returns() -> dict[str, object]:
            started.set()
            threading.Event().wait()
            return {}


        async def main() -> None:
            resolution = asyncio.create_task(
                resolve_payload("__main__._never_returns", {}, timeout_s=0.1)
            )
            if not await asyncio.to_thread(started.wait, 5):
                resolution.cancel()
                raise AssertionError("the hung factory never reached its blocking body")
            try:
                await resolution
            except TimeoutError:
                print("timed out", flush=True)
                return
            raise AssertionError("the hung factory did not time out")


        asyncio.run(main())
        """
    )
    try:
        completed = subprocess.run(  # noqa: S603  # Why: fixed argv running this interpreter on the project's own literal script; no untrusted input.
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=20,
            env={**os.environ, "PYTHONPATH": package_root},
        )
    except subprocess.TimeoutExpired:
        pytest.fail(
            "the child never exited: interpreter shutdown is waiting for the "
            "payload factory's thread, which is parked in a factory that will "
            "never return"
        )

    assert completed.returncode == 0, (
        f"the child exited {completed.returncode}\nstdout: {completed.stdout}\n"
        f"stderr: {completed.stderr}"
    )
    assert completed.stdout.strip() == "timed out", (
        f"the child did not report the factory deadline: {completed.stdout!r}"
    )


@pytest.mark.asyncio
async def test_abandoned_factory_threads_stop_at_the_process_residue_ceiling() -> None:
    """Repeated hangs stop at a process-wide ceiling instead of growing threads.

    Every retired generation brings fresh threads, so without a ceiling a
    factory that hangs on every fire lets a long-lived worker accumulate
    parked threads for the life of the process, each generation's warning
    reading like a one-off. Past the ceiling the pool must refuse loudly
    instead of retiring again, and the refusal must be temporary: a hung
    factory that finally returns frees its slot, and healthy work resumes.
    """
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    dotted_hung = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    dotted_trivial = f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}"
    hung = 0
    refused: CronFactoryPoolRefusedError | None = None
    try:
        while True:
            resolution = asyncio.create_task(resolve_payload(dotted_hung, {}, timeout_s=30.0))
            await wait_for_condition(
                lambda hung=hung, resolution=resolution: (
                    len(_HUNG_PARKED_THREADS) > hung or resolution.done()
                ),
                description="the next factory to park or the residue ceiling to refuse it",
            )
            if resolution.done():
                # A refusal happens before the factory starts. Any other early
                # outcome is not evidence that another thread was parked.
                try:
                    await resolution
                except CronFactoryPoolRefusedError as exc:
                    refused = exc
                    break
                raise AssertionError(
                    "a factory resolution finished before its body started, "
                    "without reaching the expected residue-ceiling refusal"
                )
            # The body is now parked. Abandoning its waiter, rather than merely
            # timing out a still-queued call, is what adds one thread of residue.
            resolution.cancel()
            with pytest.raises(asyncio.CancelledError):
                await resolution
            hung += 1
            assert hung <= _FACTORY_POOL_RESIDUE_LIMIT, (
                f"{hung} hung factories each still got a thread: nothing bounds "
                "the process's parked-thread residue, so one factory that hangs "
                "on every fire adds threads until the process cannot make them"
            )
    finally:
        await _release_hung_factories()

    assert refused is not None, (
        f"{hung} hung factories each got a thread and no refusal came: the "
        "process retires generations without a residue ceiling"
    )
    assert "residue ceiling" in str(refused), (
        "the refusal must name the bound it hit, so an operator can tell a pool "
        f"that is out of threads from one that is out of queue; got {refused}"
    )
    assert dotted_hung in str(refused), (
        "the refusal must name the factory it refused, so the schedule's "
        f"recorded error points at the culprit; got {refused}"
    )
    assert hung >= _FACTORY_POOL_SIZE, (
        "the ceiling refused a replacement generation before one generation's "
        f"worth of threads could be parked (hung={hung})"
    )
    parked_threads = set(_HUNG_PARKED_THREADS)
    assert len(parked_threads) == hung, (
        f"{hung} hung calls occupied {len(parked_threads)} distinct threads: "
        "each hung call must be its own parked thread, or the count this "
        "ceiling bounds is not the thread count"
    )

    # Every generation but the live one was retired, so those threads leave as
    # soon as the release above lets their factories return (the live
    # generation keeps its threads for reuse). Joining them is also what makes
    # the recovery assertion below independent of when the released factories
    # report back: their residue is gone by the time each thread terminates.
    retired_threads = _HUNG_PARKED_THREADS[: hung - _FACTORY_POOL_SIZE]
    for thread in retired_threads:
        thread.join(timeout=5)
        assert not thread.is_alive(), (
            "a thread of a retired generation is still parked on its queue "
            "after its factory returned: retirement never told it to exit"
        )

    # The ceiling is a live count, not a one-way ratchet: with the residue
    # back under it, healthy work runs again instead of being refused for the
    # rest of the process's life.
    assert await resolve_payload(dotted_trivial, {}, timeout_s=5.0) == {}


_INDIVIDUAL_FACTORY_GATES: list[threading.Event] = []
_INDIVIDUAL_FACTORY_ACTIVE: list[threading.Event] = []


def _individually_gated_factory() -> dict[str, object]:
    """Park one factory call behind its own release gate."""
    gate = threading.Event()
    _INDIVIDUAL_FACTORY_GATES.append(gate)
    _INDIVIDUAL_FACTORY_ACTIVE.append(gate)
    try:
        gate.wait(60.0)
        return {}
    finally:
        _INDIVIDUAL_FACTORY_ACTIVE.remove(gate)


@pytest.mark.asyncio
async def test_live_calls_in_retired_generations_respect_the_residue_ceiling() -> None:
    """A retired generation's live queue must not later bypass the ceiling.

    Retirement can leave queued calls with live waiters behind its four
    abandoned workers. When those workers return, the queued calls take their
    threads and can themselves be abandoned. The process bound must account for
    that later residue when deciding whether another generation is affordable.
    """
    _INDIVIDUAL_FACTORY_GATES.clear()
    _INDIVIDUAL_FACTORY_ACTIVE.clear()
    dotted = f"{_individually_gated_factory.__module__}._individually_gated_factory"
    tasks: list[asyncio.Task[dict[str, object]]] = []

    def start_call() -> asyncio.Task[dict[str, object]]:
        task = asyncio.create_task(resolve_payload(dotted, {}, timeout_s=30.0))
        tasks.append(task)
        return task

    async def wait_for_starts(count: int) -> None:
        await wait_for_condition(
            lambda: len(_INDIVIDUAL_FACTORY_GATES) >= count,
            description=f"{count} individually gated factories to start",
        )

    async def abandon(task_group: list[asyncio.Task[dict[str, object]]]) -> None:
        for task in task_group:
            task.cancel()
        outcomes = await asyncio.gather(*task_group, return_exceptions=True)
        assert all(isinstance(outcome, asyncio.CancelledError) for outcome in outcomes), (
            f"every parked call's waiter must be cancelled; got {outcomes!r}"
        )

    try:
        # The first generation has four abandoned workers and four queued calls
        # whose waiters remain live. Three later generations are fully parked.
        first_generation = [start_call() for _ in range(2 * _FACTORY_POOL_SIZE)]
        await wait_for_starts(_FACTORY_POOL_SIZE)
        await abandon(first_generation[:_FACTORY_POOL_SIZE])
        for _ in range(3):
            started = len(_INDIVIDUAL_FACTORY_GATES)
            current = [start_call() for _ in range(_FACTORY_POOL_SIZE)]
            await wait_for_starts(started + _FACTORY_POOL_SIZE)
            await abandon(current)

        # Release the first generation's abandoned calls. Their replacements
        # start with live waiters, leaving only the three later generations,
        # twelve abandoned threads, currently counted as residue.
        for gate in _INDIVIDUAL_FACTORY_GATES[:_FACTORY_POOL_SIZE]:
            gate.set()
        await wait_for_starts(5 * _FACTORY_POOL_SIZE)

        # The next generation is created while the old live calls are not yet
        # residue. Whether it starts or is refused, abandoning those old calls
        # afterwards must never leave more than the declared number parked.
        candidate = start_call()
        await wait_for_condition(
            lambda: len(_INDIVIDUAL_FACTORY_GATES) > 5 * _FACTORY_POOL_SIZE or candidate.done(),
            description="the next factory to start or the residue ceiling to refuse it",
        )
        if candidate.done():
            with pytest.raises(CronFactoryPoolRefusedError, match="residue ceiling"):
                await candidate
        else:
            await abandon([candidate])
        await abandon(first_generation[_FACTORY_POOL_SIZE:])

        assert len(_INDIVIDUAL_FACTORY_ACTIVE) <= _FACTORY_POOL_RESIDUE_LIMIT, (
            f"{len(_INDIVIDUAL_FACTORY_ACTIVE)} factories are parked past the "
            f"{_FACTORY_POOL_RESIDUE_LIMIT}-thread ceiling: calls queued in a "
            "retired generation became residue after a replacement was admitted"
        )
    finally:
        for task in tasks:
            task.cancel()
        for gate in _INDIVIDUAL_FACTORY_GATES:
            gate.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await wait_for_condition(
            lambda: not _INDIVIDUAL_FACTORY_ACTIVE,
            description="individually gated factories to finish",
        )
