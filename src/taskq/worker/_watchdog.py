"""In-worker hang/deadlock detection and last-resort teardown.

One module owns all four detectors plus the diagnostic dump, so nothing
else in the worker grows a health responsibility:

- :func:`dump_task_stacks`, one structured log record per live asyncio
  task (name, coro repr, await-site frames), shared by the trip dump,
  the SIGUSR2 handler, the ``/tasks`` endpoint, and the straggler
  logger. A raw stderr fallback follows the records so the bundle
  survives a broken logging pipeline.
- :class:`LoopLiveness`, per-loop monotonic tick stamps and ages.
- :class:`ShutdownWatchdog`, detectors 1 (shutdown hard deadline) and
  the straggler logger. Lives OUTSIDE the worker TaskGroup by design:
  as a group child it would be cancelled by the very sibling crash it
  exists to catch. Parks on ``shutdown_event``; once set, counts down
  ``termination_grace_period`` (finally making that setting enforceable
  rather than validation-only), logging still-alive siblings every
  ``watchdog_dump_interval`` once the shutdown is into the back half
  of its budget.
- :class:`LoopLagWatchdog`, detector 4, a daemon thread measuring
  event-loop scheduling lag. Thread-based (and ``faulthandler``-based
  for its dump) because a fully blocked loop cannot run an in-loop
  detector, and ``asyncio.all_tasks`` is not thread-safe.
- :func:`loop_watchdog_loop`, detector 2, the stale-tick sweep over
  :class:`LoopLiveness`. Interval-driven loops opt in via
  :meth:`LoopLiveness.tick`; deliberately parked loops (notify listener,
  consumers, reload coordinator) have no cadence and are covered by
  detectors 1, 3, and 4 instead.
- Detector 3 lives in the sibling spawner
  (:func:`_make_sibling_spawner`): a sibling returning cleanly while
  ``shutdown_event`` is clear is a contract violation and is re-raised.
- The stall-attribution sidecar (:mod:`taskq.worker._stall_tally`'s
  :class:`~taskq.worker._stall_tally.StallAttributionTally` and
  :class:`~taskq.worker._stall_tally.LoopIdleWindow`, wired through
  :class:`LoopLiveness`): the loop thread records what it was doing
  when a beat ran long (a blocking call, the GIL held), and the
  watchdog's stale-tick report reads the tally so the alert names a
  remedy, not just a delay.

Trip semantics (:func:`trip`): critical log + metric, dump, flush, then
``os._exit(EXIT_WATCHDOG)`` with no further awaits, a wedged process
cannot be trusted to unwind, and in-flight jobs are reclaimed by the
leader sweep on lock-lease expiry (the existing, tested recovery path).
The non-zero code guarantees the supervisor restarts the worker.
"""

import asyncio
import contextlib
import faulthandler
import functools
import os
import signal
import sys
import threading
import time
import weakref
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from typing import Any

import structlog
from opentelemetry import metrics as otel_metrics
from opentelemetry.metrics import CallbackOptions, Observation

from taskq._reaper import reap_cancelled_child
from taskq.constants import WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS
from taskq.obs import get_logger, get_meter, is_debug_events_enabled, record_loop_stall_attribution
from taskq.worker._stall_tally import (
    KIND_BLOCKING_CALL,
    KIND_GIL_HELD,
    LoopIdleWindow,
    StallAttributionTally,
    remedy_for_kind,
)

__all__ = [
    "EXIT_WATCHDOG",
    "LoopLagWatchdog",
    "LoopLiveness",
    "ShutdownWatchdog",
    "await_tracked_actor_reap",
    "build_actor_code_names",
    "dump_task_stacks",
    "kill_all_isolated_pgids",
    "live_tracked_actor_handles",
    "loop_watchdog_loop",
    "register_isolated_pgid",
    "register_tracked_actor_handle",
    "trip",
    "unregister_isolated_pgid",
]

EXIT_WATCHDOG = 2

# Stall attribution: how many stack samples the ring keeps while a stall
# persists, how many frames of the best sample the warning carries, and how
# far outward one sample walks before giving up on an actor boundary.
_STALL_SAMPLE_RING_SIZE = 16
_STALL_STACK_LIMIT = 8
_STALL_WALK_LIMIT = 64

# One frame of a sampled stack: (file, line, function, code-object id),
# innermost first. The code-object id is what matches against the actor
# registry; the rest is display material.
_StackFrame = tuple[str, int, str, int]
_StackSample = tuple[_StackFrame, ...]

# Hard wall on the pre-exit metrics flush. force_flush has no usable
# timeout against a hung otlp collector (the gRPC exporter ignores
# timeout_millis, and self-bounds at 10s+), so the
# flush runs on a daemon thread with this join deadline: a wedged exporter
# costs at most this many seconds, never more, and the thread dies with
# the process on os._exit. Canonical value: taskq.constants (it is one of
# the three terms of the release hold's exit tail, which the settings
# layer composes as WorkerSettings.release_exit_tail_seconds).
_METRICS_FLUSH_TIMEOUT_SECS = WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS

# Default lower bound on any staleness budget, overridden per worker by
# TASKQ_WATCHDOG_STALE_FLOOR. Kept as the single source of the documented
# default so the constant and the constructor cannot drift apart.
DEFAULT_STALE_FLOOR_SECS = 10.0

_log: structlog.stdlib.BoundLogger = get_logger(__name__)

_meter = get_meter()
_shutdown_duration = _meter.create_histogram(
    name="taskq.worker.shutdown_duration_seconds",
    unit="s",
    description="Wall-clock seconds from the first shutdown signal to clean "
    "worker teardown. Recorded only on clean exit (watchdog cancel); a "
    "watchdog trip force-exits without recording.",
)
_watchdog_trips = _meter.create_counter(
    "taskq.worker.watchdog_trips_total",
    unit="1",
    description="Watchdog trips leading to force-exit, labelled by detector.",
)
_loop_lag_warns = _meter.create_counter(
    "taskq.worker.watchdog_loop_lag_warns_total",
    unit="1",
    description="Non-terminal event-loop lag warnings (tier 1: thread dump + "
    "metric + deferred task dump), labelled by detector. The terminal tier "
    "is watchdog_trips_total.",
)
_event_loop_lag = _meter.create_histogram(
    name="taskq.worker.event_loop_lag_seconds",
    unit="s",
    description="Event-loop scheduling latency measured by the lag watchdog: "
    "seconds between the watchdog thread asking the loop to run a callback "
    "and the loop running it, one sample per landed beat (about one per "
    "poll interval on a healthy loop, microseconds each) plus the stall "
    "observed so far when the terminal tier trips. The continuous signal "
    "below the warn/trip thresholds: a rising p99 is a loop being blocked "
    "before it is blocked long enough to page. No dimensions.",
    # Microsecond-to-seconds scaled: healthy beats are microseconds and
    # the documented read is a rising p99; the SDK's default 0..10000
    # boundaries cannot distinguish a healthy microsecond beat from a
    # 5-second stall (both quantile to the le=5 bucket edge).
    explicit_bucket_boundaries_advisory=(
        0.000005,
        0.00001,
        0.00005,
        0.0001,
        0.0005,
        0.001,
        0.005,
        0.01,
        0.05,
        0.1,
        0.5,
        1.0,
        5.0,
        30.0,
    ),
)

# Tick-age observable gauge follows the codebase's cache + callback
# pattern (see taskq.obs.update_queue_depth_cache): ages() writes the
# cache, the synchronous OTel callback reads it.
_tick_age_cache: dict[str, float] = {}
# Guards _tick_age_cache against concurrent access: the OTel SDK reader
# thread invokes the gauge callback while the worker loop thread mutates
# the cache via ages()/forget(). Unsynchronized iteration raises
# RuntimeError: dictionary changed size during iteration, the same
# failure shape as the _ticks race but metrics-only. Lock order is always
# LoopLiveness._lock → _tick_age_cache_lock; the callback takes
# _tick_age_cache_lock alone. Never the reverse.
_tick_age_cache_lock = threading.Lock()


def _observe_tick_age(
    _options: CallbackOptions,
) -> Iterator[Observation]:
    with _tick_age_cache_lock:
        snapshot = list(_tick_age_cache.items())
    for loop_name, age in snapshot:
        yield Observation(age, {"loop": loop_name})


_loop_tick_age_gauge = _meter.create_observable_gauge(
    name="taskq.worker.loop_tick_age_seconds",
    description="Seconds since each interval-driven sibling loop last ticked.",
    unit="s",
    callbacks=[_observe_tick_age],
)


def _taskq_dir() -> str:
    return os.path.dirname(os.path.abspath(__file__)) + os.sep


_TASKQ_DIR = _taskq_dir()


def _frame_record(frame: Any) -> _StackFrame:
    """One frame's display record; the code-object id is the actor match key."""
    code = frame.f_code
    return (code.co_filename, frame.f_lineno, code.co_name, id(code))


def _sample_frame_stack(frame: Any) -> _StackSample:
    """Flatten a frame chain innermost first, bounded, keeping code ids."""
    frames: list[_StackFrame] = []
    while frame is not None and len(frames) < _STALL_WALK_LIMIT:
        frames.append(_frame_record(frame))
        frame = frame.f_back
    return tuple(frames)


def _innermost_non_taskq_frame(sample: _StackSample) -> str | None:
    """The deepest frame taskq does not own: the file:line the stall sits on.

    The innermost frame is usually the blocking callee itself (a user helper,
    a third-party client); a frame inside taskq's own package is skipped, so
    the cited line is code the operator can change.
    """
    for filename, lineno, funcname, _code_id in sample:
        if not filename.startswith(_TASKQ_DIR):
            return f"{filename}:{lineno}:{funcname}"
    return None


def build_actor_code_names(
    actor_registry: Mapping[str, Any] | None,
) -> dict[int, tuple[str, ...]]:
    """Map each registered actor handler code object id to its unique actor names.

    A parent actor and a renamed ``ActorRef.with_options(name=...)`` clone share
    one underlying ``fn.__code__`` object. Keeping every registered name per
    code object lets :func:`attribute_stall` disambiguate using active jobs
    rather than letting the last registered actor overwrite its sibling.
    """
    if not actor_registry:
        return {}
    grouped: dict[int, list[str]] = {}
    for ref in actor_registry.values():
        code_id = id(ref.fn.__code__)
        names = grouped.setdefault(code_id, [])
        if ref.name not in names:
            names.append(ref.name)
    return {code_id: tuple(names) for code_id, names in grouped.items()}


def _normalize_actor_code_names(
    actor_code_names: Mapping[int, str | tuple[str, ...]] | None,
) -> dict[int, tuple[str, ...]]:
    if not actor_code_names:
        return {}
    normalized: dict[int, tuple[str, ...]] = {}
    for code_id, entry in actor_code_names.items():
        if isinstance(entry, str):
            normalized[code_id] = (entry,)
        else:
            normalized[code_id] = tuple(dict.fromkeys(entry))
    return normalized


def attribute_stall(
    samples: list[_StackSample],
    actor_code_names: Mapping[int, str | tuple[str, ...]],
    *,
    active_actors: Collection[str] | None = None,
) -> tuple[str | None, str | None, list[str]]:
    """Name the actor and the frame behind a stall from its sampled stacks.

    Walks the newest sample outward to the actor boundary: the first frame
    whose code object is a registered actor function names the actor. When
    multiple registered actors share one code object (for instance, a parent
    and a renamed ``ActorRef.with_options`` clone), *active_actors*
    disambiguates to the sole currently running candidate; if zero or multiple
    candidates are active (or no active-job snapshot is available), the actor
    is reported as ``None`` rather than blaming an idle sibling. The innermost
    non-taskq frame of that same sample is the cited ``file:line:function``.
    When no sample names an actor the newest sample's deepest non-taskq frame
    is still cited and the actor is ``None`` (the block sits under taskq's own
    code or a non-actor coroutine). Returns ``(actor, frame, stack)`` with the
    stack the newest sample's frames, innermost first.
    """
    if not samples:
        return None, None, []
    stack = [f"{fn}:{lineno}:{funcname}" for fn, lineno, funcname, _ in samples[-1]]
    for sample in reversed(samples):
        matched = False
        actor: str | None = None
        for _filename, _lineno, _funcname, code_id in sample:
            entry = actor_code_names.get(code_id)
            if entry is None:
                continue
            candidates = (entry,) if isinstance(entry, str) else entry
            if not candidates:
                continue
            matched = True
            if len(candidates) == 1:
                actor = candidates[0]
            elif active_actors is not None:
                running_matches = [name for name in candidates if name in active_actors]
                if len(running_matches) == 1:
                    actor = running_matches[0]
            break
        if matched:
            return actor, _innermost_non_taskq_frame(sample), stack
    return None, _innermost_non_taskq_frame(samples[-1]), stack


class TaskDumpRecord:
    """One dumped task: name, coroutine qualifier, await-site frames."""

    def __init__(self, task: str, coro: str, sites: list[str]) -> None:
        self.task = task
        self.coro = coro
        self.sites = sites

    def as_dict(self) -> dict[str, object]:
        return {"task": self.task, "coro": self.coro, "sites": self.sites}


def _task_await_sites(task: asyncio.Task[Any]) -> list[str]:
    """'file:line' frames of a suspended task, innermost first."""
    try:
        stack = task.get_stack()
    except Exception:
        return ["?"]
    if not stack:
        return ["completed"]
    return [f"{f.f_code.co_filename}:{f.f_lineno}" for f in stack]


def dump_task_stacks(
    reason: str,
    *,
    detector: str | None = None,
    tasks: list[asyncio.Task[Any]] | None = None,
) -> list[TaskDumpRecord]:
    """Emit one structured log record per live task; return the records.

    The single implementation behind the trip dump, the SIGUSR2 handler,
    the ``/tasks`` endpoint, and the straggler logger. Callers that only
    need the payload (the endpoint) use the return value; ops paths also
    get a raw stderr fallback in case logging itself is the casualty.
    """
    live = tasks if tasks is not None else [t for t in asyncio.all_tasks() if not t.done()]
    records: list[TaskDumpRecord] = []
    for task in live:
        coro = task.get_coro()
        records.append(
            TaskDumpRecord(
                task=task.get_name(),
                coro=getattr(coro, "__qualname__", repr(coro)),
                sites=_task_await_sites(task),
            )
        )
    _log.warning(
        "worker-task-dump",
        kind="worker_task_dump",
        reason=reason,
        detector=detector,
        task_count=len(records),
        tasks=[rec.as_dict() for rec in records],
    )
    print(
        f"=== task dump ({reason}{'/' + detector if detector else ''}): "
        f"{len(records)} live task(s) ===",
        file=sys.stderr,
        flush=True,
    )
    for rec in records:
        print(f"--- {rec.task} {rec.coro} @ {', '.join(rec.sites)}", file=sys.stderr)
    sys.stderr.flush()
    return records


def _flush_metrics_before_exit() -> None:
    """Best-effort OTel flush before ``os._exit``, with a hard wall.

    ``os._exit`` skips the SDK's periodic exporter, so the trip counter
    increment only survives if it is flushed first. But an unbounded
    ``force_flush`` against a hung collector would stall the force-exit it
    precedes (exactly when the process is already known to be wedged).
    Run the flush on a daemon thread and join with the hard
    ``_METRICS_FLUSH_TIMEOUT_SECS`` deadline; both trip paths (``trip()``
    and detector 4's inline exit) share this. Providers without
    ``force_flush`` (the NoOp default) skip cleanly.
    """
    with contextlib.suppress(Exception):
        provider = otel_metrics.get_meter_provider()
        flush = getattr(provider, "force_flush", None)
        if flush is None:
            return

        def _flush() -> None:
            with contextlib.suppress(Exception):
                flush()

        thread = threading.Thread(target=_flush, name="taskq-metrics-flush", daemon=True)
        thread.start()
        thread.join(_METRICS_FLUSH_TIMEOUT_SECS)


_isolated_pgids: set[int] = set()
"""Process-group IDs of active isolated worker subprocesses.

Updated from the event-loop thread when isolated slots spawn or are reaped.
Read lock-free inside :func:`kill_all_isolated_pgids` immediately before
``os._exit(EXIT_WATCHDOG)`` so a wedged event loop or crashed thread cannot
deadlock watchdog teardown on a lock.
"""


def register_isolated_pgid(pgid: int) -> None:
    """Register an active isolated worker process group ID for emergency cleanup."""
    _isolated_pgids.add(pgid)


def unregister_isolated_pgid(pgid: int) -> None:
    """Remove a reaped isolated worker process group ID from emergency cleanup."""
    _isolated_pgids.discard(pgid)


def kill_all_isolated_pgids() -> None:
    """Lock-free best-effort SIGKILL to every active isolated worker process group.

    Called immediately before ``os._exit(EXIT_WATCHDOG)`` in :func:`trip` and
    :meth:`LoopLagWatchdog._poll`. Covers processes remaining in each child's
    process group (lifecycle containment, not a security sandbox).
    """
    killpg = getattr(os, "killpg", None)
    if killpg is None:
        return
    snapshot: tuple[int, ...] = ()
    for _ in range(3):
        try:
            snapshot = tuple(_isolated_pgids)
            break
        except RuntimeError:
            continue
    for pgid in snapshot:
        with contextlib.suppress(BaseException):
            killpg(pgid, signal.SIGKILL)


def trip(detector: str, reason: str) -> None:
    """Critical log + metric + dump + force-exit. Never returns."""
    try:
        # Inside the try, deliberately: a raising OTel counter add or a
        # log sink on a broken pipe must not kill this task before the
        # exit. The exit is the whole point of the trip. Everything
        # around it is best-effort observability. The tracked-exit gate
        # in the worker's shutdown path relies on this function always
        # reaching os._exit.
        _watchdog_trips.add(1, {"detector": detector})
        _log.critical(
            "worker-watchdog-trip",
            kind="worker_watchdog_trip",
            detector=detector,
            reason=reason,
        )
        dump_task_stacks(reason, detector=detector)
    finally:
        # Nothing before the exit may be allowed to raise: a broken pipe
        # on the flushes would otherwise skip the exit the trip exists
        # for, so the observability tail is suppressed, not trusted.
        with contextlib.suppress(BaseException):
            sys.stderr.flush()
            sys.stdout.flush()
            _flush_metrics_before_exit()
        with contextlib.suppress(BaseException):
            kill_all_isolated_pgids()
        os._exit(EXIT_WATCHDOG)


# ── Tracked actor handles: the exit bound a released row's hold models ──
#
# A sync actor's executor thread cannot be cancelled from the loop, and a
# transactional actor's tx task unwinds asynchronously after its cancel.
# Both leave a handle behind (JobContext._sync_actor_task /
# _tx_unwind_task) whose completion is the actor's *provable exit*: the
# event the consumer's release park waits on and the release hold's window
# is sized against. This registry is the process-wide view of those
# handles: the shutdown path keeps the watchdog armed until every one of
# them is reaped (or the deadline trip kills the process, and the threads
# with it), which is what makes "the row becomes claimable only once this
# process is provably gone" true by construction rather than by hope. See
# await_tracked_actor_reap for the shutdown-side half.

_tracked_actor_handles: "weakref.WeakSet[asyncio.Task[object]]" = weakref.WeakSet()
"""Live tracked actor handles (sync-actor thread tasks, transactional
unwind tasks). Weak: a completed task nobody references drops out on its
own, and a *pending* task is kept alive by the await chain that holds it
(the executor future's callbacks, the ctx stash), so membership while
alive is guaranteed without any unregister discipline to forget."""


def register_tracked_actor_handle(task: "asyncio.Task[object]") -> None:
    """Record a tracked actor handle. Called by the dispatch layer when a
    sync actor's body starts and by the transactional consumer when it
    detaches a still-unwinding tx task: the two designated writers, the
    same contract the matching JobContext setters document."""
    _tracked_actor_handles.add(task)


def live_tracked_actor_handles() -> "list[asyncio.Task[object]]":
    """The tracked actor handles that have not completed yet.

    Done-but-not-yet-collected entries are filtered out: only a pending
    handle means an actor body (or its transactional unwind) is still
    executing in this process.
    """
    return [t for t in _tracked_actor_handles if not t.done()]


_REAP_POLL_INTERVAL_SECS = 0.1
"""Cadence of the reap wait's liveness poll: the same quantum the shutdown
orchestrator's own grace loops use."""


async def await_tracked_actor_reap() -> bool:
    """Block until every tracked actor handle is reaped.

    The shutdown path's exit gate: the worker's TaskGroup has already
    exited when this runs, so nothing on the loop can deliver a cancel to
    an executor thread: the only exits from this wait are (a) every
    tracked handle completing (the actor bodies finished on their own) or
    (b) the caller's watchdog, still armed, tripping at its deadline and
    ``os._exit``-ing the process with the threads inside it. Both are
    inside the window a release hold models (deadline + exit tail), which
    is the point: without this gate the clean path disarmed the watchdog
    and then parked in the default executor's join
    (``THREAD_JOIN_TIMEOUT``, 300s) waiting for the very thread the hold
    assumed was gone: a released row became claimable while its actor
    still ran (the double-run built at the default budgets
    with an ordinary long sync actor).

    The thread's post-release completion accomplishes nothing: its row
    was already released-with-hold and the fleet re-attempts the work, so
    the trip losing the tail of an outlived actor is the cheap end of the
    trade.

    Returns:
        ``True`` when at least one handle was live and the wait actually
        parked; ``False`` when nothing needed reaping (the common clean
        shutdown, which pays nothing).
    """
    handles = live_tracked_actor_handles()
    if not handles:
        return False
    _log.warning(
        "shutdown-tracked-actor-reap-wait",
        kind="shutdown_tracked_actor_reap",
        handle_count=len(handles),
        handles=[t.get_name() for t in handles],
        note=(
            "actor handle(s) outlived the TaskGroup teardown; the shutdown "
            "watchdog stays armed while they are reaped (the deadline trip "
            "is the exit bound the release hold already models)"
        ),
    )
    # Poll-for-reap with the armed watchdog as the hard bound is the
    # intentional design: no Event can be set from an executor thread's
    # completion without a done-callback per handle, and the poll matches
    # the orchestrator's own grace-loop quantum (its loops carry the same
    # suppression for the same reason).
    while live_tracked_actor_handles():  # noqa: ASYNC110
        await asyncio.sleep(_REAP_POLL_INTERVAL_SECS)
    return True


class LoopLiveness:
    """Per-loop monotonic liveness stamps (detector 2 registry).

    Interval-driven loops call :meth:`tick` once per iteration with
    their period; the staleness budget is ``period * grace_factor`` with
    a 10s floor so tiny test intervals cannot false-trip under load.
    Long iterations refresh their in-flight stamp with :meth:`refresh` at
    internal boundaries without starting a new iteration. Loops that never
    tick are not tracked (not started, or event-driven and therefore out of
    scope for this detector).
    """

    def __init__(
        self,
        grace_factor: float = 5.0,
        stale_floor: float = DEFAULT_STALE_FLOOR_SECS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.grace_factor = grace_factor
        self.stale_floor = stale_floor
        self._clock = clock
        self._ticks: dict[str, float] = {}
        self._periods: dict[str, float] = {}
        self._lock = threading.Lock()

    def tick(self, name: str, *, period: float) -> None:
        """Record a new iteration of *name* with its configured *period*."""
        self._stamp(name, period=period)

    def refresh(self, name: str, *, period: float) -> None:
        """Refresh the liveness stamp of an in-flight iteration.

        Updates the last-seen time and period for *name* using the same
        locking and storage as :meth:`tick`, without defining a new
        iteration. Long-running loops call this between phases so detector 2
        does not age the loop out mid-iteration, while iteration accounting
        (``tick`` once per loop iteration) stays exact.
        """
        self._stamp(name, period=period)

    def _stamp(self, name: str, *, period: float) -> None:
        with self._lock:
            self._ticks[name] = self._clock()
            self._periods[name] = period

    def forget(self, name: str) -> None:
        """Drop a loop's registration entirely.

        For gated loops (e.g. the leadership watchdog): when the gate
        closes, the loop stops ticking through no fault of its own, and a
        lingering registration would false-trip the detector. The loop
        re-registers on its next tick when the gate reopens.
        """
        with self._lock:
            self._ticks.pop(name, None)
            self._periods.pop(name, None)
            with _tick_age_cache_lock:
                _tick_age_cache.pop(name, None)

    def ages(self) -> dict[str, float]:
        """Loop name -> seconds since its last tick (observability).

        Thread-safe: LoopLagWatchdog._armed() calls this from a daemon
        thread while the event-loop thread mutates _ticks via tick() and
        forget(). Without synchronization the dict iteration raises
        RuntimeError: dictionary changed size during iteration, silently
        disabling detector 4 for the life of the process.
        """
        with self._lock:
            now = self._clock()
            ages = {name: now - ts for name, ts in self._ticks.items()}
            with _tick_age_cache_lock:
                _tick_age_cache.clear()
                _tick_age_cache.update(ages)
            return ages

    def stale(self) -> list[str]:
        with self._lock:
            now = self._clock()
            return [
                name
                for name, ts in self._ticks.items()
                if now - ts > max(self._periods[name] * self.grace_factor, self.stale_floor)
            ]


async def loop_watchdog_loop(
    liveness: LoopLiveness,
    shutdown_event: asyncio.Event,
    *,
    check_interval: float = 1.0,
    enabled: bool = True,
) -> None:
    """Trip when an interval-driven sibling loop goes stale (detector 2)."""
    if not enabled:
        return
    while not shutdown_event.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(shutdown_event.wait(), timeout=check_interval)
        if shutdown_event.is_set():
            return
        liveness.ages()  # keep the tick-age gauge populated between /ready scrapes
        stale = liveness.stale()
        if stale:
            trip("stale-loop-tick", f"sibling loop(s) stopped ticking: {', '.join(stale)}")
            # Unreachable in production (trip force-exits). If os._exit is
            # ever intercepted, stop rather than re-trip every tick.
            return


class ShutdownWatchdog:
    """Detectors 1 (shutdown hard deadline) and the straggler logger.

    Lives outside the worker TaskGroup: parked on ``shutdown_event``,
    then counts down ``termination_grace_period``. While counting, logs
    still-alive siblings (names + await sites) every *dump_interval*,
    but only once the shutdown has consumed at least
    ``dump_after_fraction`` of its hard budget. A drain still in its
    front half is within expectations and gets silence; one in its back
    half is already abnormal enough to observe, and a genuinely hung
    shutdown still accumulates dumps right up to the trip. On deadline:
    trip: with a distinct reason when the straggler is a tracked actor
    handle (a thread the cancel could never reach) rather than a stall.
    Cancelled on clean exit, after the tracked-actor reap gate (see
    :func:`await_tracked_actor_reap`): the watchdog is what bounds the
    reap, so it must outlive the TaskGroup whenever a tracked actor does.
    """

    def __init__(
        self,
        shutdown_event: asyncio.Event,
        *,
        deadline: float,
        dump_interval: float,
        enabled: bool = True,
        on_shutdown_started: Callable[[float], None] | None = None,
        started_at: Callable[[], float | None] | None = None,
        clock: Callable[[], float] = time.monotonic,
        shutdown_started_event: asyncio.Event | None = None,
        dump_after_fraction: float = 0.5,
    ) -> None:
        if not 0.0 < dump_after_fraction < 1.0:
            raise ValueError(
                f"dump_after_fraction must be in (0, 1): at 1.0 the deadline trip "
                f"always fires first, silently disabling straggler dumps; got "
                f"{dump_after_fraction}"
            )
        self._shutdown_event = shutdown_event
        self._deadline = deadline
        self._dump_interval = dump_interval
        self._enabled = enabled
        self._on_shutdown_started = on_shutdown_started
        self._started_at = started_at
        self._clock = clock
        self._shutdown_started_event = shutdown_started_event
        self._dump_gate_secs = deadline * dump_after_fraction
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._enabled:
            self._task = asyncio.create_task(self._run(), name="worker.shutdown_watchdog")

    async def cancel(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await reap_cancelled_child(self._task)
            if self._started_at is not None:
                anchored = self._started_at()
                if anchored is not None:
                    _shutdown_duration.record(self._clock() - anchored)

    async def _run(self) -> None:
        if self._shutdown_started_event is not None:
            shutdown_started = asyncio.create_task(self._shutdown_started_event.wait())
            shutdown_task = asyncio.create_task(self._shutdown_event.wait())
            try:
                await asyncio.wait(
                    {shutdown_started, shutdown_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                # Cancel the loser AND cover our own cancellation: without
                # the finally, cancelling this task at the wait point leaks
                # both inner event-wait tasks until loop teardown.
                #
                # cancel all the pending waiters first, then reap each. The
                # one-per-lap shape let the reaper's own concurrent
                # cancellation (cancel() landing mid-reap) re-raise out of the
                # first reap and orphan the second waiter — the Event.wait leak
                # the pin exercises. Our own cancel still propagates: after the
                # bounded reap completes, never swallowed.
                pending = [t for t in (shutdown_started, shutdown_task) if not t.done()]
                for t in pending:
                    t.cancel()
                own: asyncio.CancelledError | None = None
                for t in pending:
                    try:
                        await reap_cancelled_child(t)
                    except asyncio.CancelledError as exc:
                        # the reaper re-raised our cancel: noted — the
                        # remaining children are reaped first.
                        own = exc
                if own is not None:
                    raise own
        else:
            await self._shutdown_event.wait()
        t0 = self._clock()
        if self._on_shutdown_started is not None:
            self._on_shutdown_started(t0)
        # Anchor the deadline on the first shutdown signal when known
        # (orchestration spends the cancel/cleanup graces before
        # shutdown_event is set, so anchoring on the event alone would
        # double-count them against termination_grace_period).
        anchored = self._started_at() if self._started_at is not None else None
        if anchored is not None:
            t0 = anchored
        # One record per countdown, not per interval: the front half of the
        # budget is deliberately free of straggler dumps (see the gate
        # below), but it must never be blind. This is how ops can tell the
        # deadline is counting and when the dumps will begin.
        _log.info(
            "shutdown-watchdog-armed",
            kind="shutdown_watchdog_armed",
            deadline_secs=self._deadline,
            dump_after_secs=self._dump_gate_secs,
        )
        while True:
            elapsed = self._clock() - t0
            if elapsed >= self._deadline:
                # The distinct reason matters: a live tracked actor handle
                # at the deadline is not a stall: the shutdown completed,
                # the TaskGroup exited, and an executor thread the cancel
                # could never reach is still running its body. The trip is
                # the designed exit for exactly that shape (the release
                # hold's window already covers it), and an operator reading
                # the dump must not chase a phantom deadlock.
                tracked = live_tracked_actor_handles()
                if tracked:
                    trip(
                        "shutdown-deadline",
                        f"tracked-actor-outlived-teardown: {len(tracked)} tracked actor "
                        f"handle(s) (sync-actor executor thread(s) / transactional "
                        f"unwind(s)) still live {elapsed:.1f}s into shutdown (deadline "
                        f"{self._deadline:.1f}s); force-exiting inside the release "
                        f"hold's window: the row was already released-with-hold and "
                        f"the fleet re-attempts the work, so ending the outlived "
                        f"attempt here loses nothing",
                    )
                trip(
                    "shutdown-deadline",
                    f"shutdown still incomplete {elapsed:.1f}s after shutdown_event "
                    f"(deadline {self._deadline:.1f}s)",
                )
            # Clipped to the deadline: the check must not lag the deadline
            # by a full dump interval. The release hold's exit tail models
            # a full dump interval of check lag as its margin: an
            # unclipped sleep consumes that margin exactly (a deadline
            # passing just after a check is observed up to
            # dump_interval late, and deadline + lag + flush then equals
            # the hold's scheduled_at, zero margin): while a clipped
            # final sleep lands the check on the deadline and keeps the
            # whole dump-interval term as real margin. Straggler dumps
            # keep their cadence except possibly one fewer dump in the
            # final partial interval.
            remaining = self._deadline - (self._clock() - t0)
            await asyncio.sleep(min(self._dump_interval, max(0.0, remaining)))
            # Re-read the clock after the sleep so the gate reflects when
            # the dump would actually fire, not when the iteration began.
            if self._clock() - t0 < self._dump_gate_secs:
                continue
            pending = [
                t for t in asyncio.all_tasks() if not t.done() and t is not asyncio.current_task()
            ]
            if pending:
                dump_task_stacks(
                    "shutdown-straggler",
                    detector="shutdown-deadline",
                    tasks=pending,
                )


#: Sentinel for "the ``_run_once`` frame's ``timeout`` local could not be
#: read" (a frame-shape drift across CPython versions, or a read that
#: raced the frame resuming). The classifier degrades to the shape-only
#: verdict, never raises: a missed discriminator is one sample of the
#: documented churn over-report, not a dead watchdog thread.
_TIMEOUT_UNREAD = object()


def _run_once_timeout(frame: Any) -> float | object | None:
    """The ``timeout`` argument the sampled ``base_events._run_once`` frame
    passed to its ``selector.select`` call, ``_TIMEOUT_UNREAD`` when the
    local is unreadable or of an unexpected shape.

    ``*frame*`` is already known to be the ``_run_once`` frame, so no walk
    is needed here: a thread suspended inside the select syscall has that
    frame frozen, and ``f_locals`` of a frozen frame is a plain snapshot.
    When the loop thread resumes mid-read the GIL serialises the local-cell
    read; the worst case is one poll's staleness, the same sampling noise
    every verdict here already carries.

    The value is the idle/churn discriminator: ``_run_once`` sets
    ``timeout = 0`` exactly when ready callbacks are queued (the loop is
    mid-dispatch, about to run work - not idle) and a positive or ``None``
    timeout when it is about to wait for timers/IO (the genuine park).
    """
    try:
        local = frame.f_locals.get("timeout", _TIMEOUT_UNREAD)
    except (
        Exception
    ):  # Why: a locals-read racing teardown must degrade, not kill the watchdog thread.
        return _TIMEOUT_UNREAD
    return local if isinstance(local, (int, float)) or local is None else _TIMEOUT_UNREAD


def _is_selector_park_pair(inner: _StackFrame, outer: _StackFrame) -> bool:
    """The one parked shape: the selector wait directly under ``_run_once``."""
    return (
        os.path.basename(inner[0]) == "selectors.py"
        and inner[2] == "select"
        and os.path.basename(outer[0]) == "base_events.py"
        and outer[2] == "_run_once"
    )


def _sample_park_frames(frame: Any) -> tuple[_StackSample, float | object | None]:
    """The frame sample and ``_run_once`` timeout local the park verdict reads,
    taken in a single pass over the loop thread's two innermost frames.

    ``*frame*`` is the loop thread's innermost live frame (the caller owns
    the read and its missing-frame verdict). The parked shape is the
    innermost selector call directly under ``_run_once``, so nothing deeper
    can change the verdict: two frames is the whole read (the 64-frame
    stall walk is not repeated per poll). The ``timeout`` local is
    materialized only once that shape matched, so a busy loop pays two
    ``f_code`` reads and no ``f_locals`` snapshot.
    """
    inner = _frame_record(frame)
    outer_frame = frame.f_back
    if outer_frame is None:
        return (inner,), _TIMEOUT_UNREAD
    outer = _frame_record(outer_frame)
    if not _is_selector_park_pair(inner, outer):
        return (inner, outer), _TIMEOUT_UNREAD
    return (inner, outer), _run_once_timeout(outer_frame)


def _classify_loop_parked(
    sample: _StackSample,
    *,
    run_once_timeout: float | object | None = _TIMEOUT_UNREAD,
) -> bool | None:
    """Is the event-loop thread parked in its idle selector wait?

    Reads the frame pair :func:`_sample_park_frames` took from the loop
    thread (the watchdog thread already samples frame chains for stall
    attribution - this is the same mechanism, applied every poll instead
    of only during stalls). A CPython asyncio loop with no ready callbacks
    parks inside its selector: the innermost Python frame is
    ``selectors.py:select`` directly under ``base_events.py:_run_once``.
    Any other readable shape means the loop thread was executing a
    callback (busy), and a chain too short to classify (the thread exited,
    the read raced teardown) returns None - the caller counts that as not
    parked, the conservative direction: the idle fraction may
    under-report, never over-report.

    The selector shape alone cannot distinguish the idle wait from the
    ZERO-TIMEOUT select ``_run_once`` makes when ready callbacks are
    queued (measured: a hot ``call_soon`` spinner sits inside
    ``select(0)`` for nearly all of its wall time, so shape-only
    classification read a 100%-busy loop as ~100% parked). The
    ``_run_once`` frame's ``timeout`` local is the discriminator: 0 means
    ready callbacks are queued (mid-dispatch, not parked); a positive or
    ``None`` timeout is the genuine park. Callers that could not read the
    local (``_TIMEOUT_UNREAD`` - a CPython frame-shape drift) fall back to
    the shape-only verdict, which keeps the churn over-report for that
    one sample rather than fabricating busy.
    """
    if len(sample) < 2:
        return None
    inner, outer = sample[0], sample[1]
    if not _is_selector_park_pair(inner, outer):
        return False
    if run_once_timeout is _TIMEOUT_UNREAD:
        return True
    # timeout == 0: ready callbacks are queued - the loop is mid-dispatch.
    # bool|None guard: the walker only passes float|None|_TIMEOUT_UNREAD.
    return run_once_timeout != 0


class LoopLagWatchdog:
    """Detector 4: daemon thread measuring event-loop scheduling lag.

    Arms after *startup_grace* seconds or the first liveness tick,
    whichever comes first, import-heavy startup and DI bootstrap must
    never trip it. Two tiers once armed:

    - Tier 1 (``warn_budget``): non-terminal. Once per stall, increments
      the ``watchdog_loop_lag_warns_total`` counter, logs a warning,
      dumps ``faulthandler`` thread frames (thread-safe off-loop), and
      schedules the asyncio task-stack dump to run ON the loop once it
      recovers (``asyncio.all_tasks`` is not thread-safe). The latch
      clears on the next beat, so each stall warns once.
    - Tier 2 (``budget``): terminal. When the loop has not scheduled a
      beat within *budget* seconds, dumps thread frames and trips
      (force-exit), because in-flight jobs are recovered by the leader
      sweep on lock-lease expiry, which is only safe while the trip
      lands inside the lease (see the lag-lease invariant in
      ``WorkerSettings.post_load``).

    Attribution (both tiers): while a stall persists the thread samples
    the event-loop thread's stack into a small ring, and each tier pairs
    its lag signal with a classifier before emitting. The classifier
    joins TWO signals:

    - loop lag (the beat gap): the loop is not scheduling; and
    - the watchdog thread's own wakeup gap: how far each
      ``_stop.wait(poll_interval)`` overshoots the requested interval.
      An overshoot beyond one full interval means the watchdog thread
      itself was starved of the GIL, which is what synchronous work that
      never releases the interpreter does to a bystander thread.

    Loop lag with a quiet watchdog thread classifies ``blocking_call``
    (the blocking frame released the GIL: an I/O wait, a subprocess);
    loop lag with an overshooting watchdog thread classifies
    ``gil_held`` (the interpreter is held: a C extension without GIL
    release, or a hot pure-Python loop). The threshold is generous
    because scheduler jitter on a loaded host can stretch a single wait;
    only sustained starvation past a whole extra interval counts.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        liveness: LoopLiveness,
        *,
        budget: float,
        warn_budget: float,
        startup_grace: float,
        poll_interval: float = 0.5,
        enabled: bool = True,
        clock: Callable[[], float] = time.monotonic,
        actor_code_names: Mapping[int, str | tuple[str, ...]] | None = None,
        stall_tally: StallAttributionTally | None = None,
        idle_window: LoopIdleWindow | None = None,
        list_running_jobs: Callable[[], list[tuple[str, str]]] | None = None,
    ) -> None:
        self._loop = loop
        self._liveness = liveness
        self._budget = budget
        self._warn_budget = warn_budget
        self._startup_grace = startup_grace
        self._poll_interval = poll_interval
        self._enabled = enabled
        self._clock = clock
        self._actor_code_names: dict[int, tuple[str, ...]] = _normalize_actor_code_names(
            actor_code_names
        )
        self._stall_tally = stall_tally
        self._idle_window = idle_window
        self._list_running_jobs = list_running_jobs
        self._last_beat = clock()
        self._started = clock()
        self._warned = False
        # Stall-attribution state, guarded by its own lock: the watchdog
        # thread samples and reads it, the loop thread clears it in _beat
        # when the stall ends.
        self._stall_lock = threading.Lock()
        self._stall_samples: list[_StackSample] = []
        self._gil_pressure = False
        # The beat request whose latency the lag histogram measures: the
        # request outstanding when a stall begins is the one that lands
        # when the loop recovers, so it is held (not re-stamped by the
        # polls during the stall) until its beat is sampled.
        self._beat_requested_at = clock()
        self._beat_sampled = True
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="taskq-loop-lag-watchdog",
            daemon=True,
        )

    def start(self) -> None:
        if self._enabled and not self._thread.is_alive():
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _beat(self) -> None:
        self._last_beat = self._clock()
        # A beat means the loop scheduled again: the stall is over. Clear
        # the latch so the next stall gets a fresh tier-1 warning instead
        # of riding this one's, and drop the stall's sample ring and
        # classifier signal with it.
        self._warned = False
        with self._stall_lock:
            self._stall_samples.clear()
            self._gil_pressure = False

    def _armed(self) -> bool:
        if self._clock() - self._started >= self._startup_grace:
            return True
        return bool(self._liveness.ages())

    def _run(self) -> None:
        """Thread entry point: never let an exception escape silently.

        A daemon thread that dies takes detector 4 with it, the worker
        would keep running with no protection against a blocked loop and
        no indication that the protection was gone. Log loudly instead of
        vanishing.
        """
        try:
            self._watch()
        # Why bare BaseException: a watchdog thread must never die quietly.
        # Anything escaping _watch is logged rather than lost to the
        # thread's default handler.
        except BaseException as exc:
            _log.error(
                "watchdog-lag-thread-exited",
                kind="watchdog_lag_thread_exited",
                error=repr(exc),
                note="event-loop-lag detection is no longer active in this process",
            )

    def _note_own_wait(self, elapsed: float) -> None:
        """Classifier signal 2: the watchdog thread's own wakeup gap.

        *elapsed* is how long one ``_stop.wait(poll_interval)`` actually
        took. Overshooting by more than a full extra interval means this
        thread could not get the GIL for the entire requested interval on
        top of it: scheduler jitter on a loaded host can stretch a wait,
        but only an interpreter held by the loop thread starves a bystander
        by that much. Recorded as pressure for the CURRENT stall; the next
        landed beat clears it.
        """
        if elapsed - self._poll_interval > self._poll_interval:
            with self._stall_lock:
                self._gil_pressure = True

    def _sample_main_thread(self) -> None:
        """Take one stack sample of the event-loop thread into the ring.

        Safe from this thread even while the loop is blocked: the sampler
        only reads the thread's current frame chain. The sample is
        flattened immediately (no frame objects are kept, so nothing pins
        a dead frame), and the ring keeps the last
        ``_STALL_SAMPLE_RING_SIZE`` samples so attribution sees the whole
        stall, not one instant of it.
        """
        ident = threading.main_thread().ident
        if ident is None:
            return
        frame = sys._current_frames().get(ident)
        if frame is None:
            return
        sample = _sample_frame_stack(frame)
        with self._stall_lock:
            self._stall_samples.append(sample)
            if len(self._stall_samples) > _STALL_SAMPLE_RING_SIZE:
                del self._stall_samples[0]

    def _stall_kind(self) -> str:
        with self._stall_lock:
            gil_pressure = self._gil_pressure
        return KIND_GIL_HELD if gil_pressure else KIND_BLOCKING_CALL

    def _loop_thread_parked(self) -> bool | None:
        """The event-loop thread's park classification for THIS instant.

        Same thread-safe off-loop frame read the stall sampler uses
        (``sys._current_frames`` needs no cooperation from a blocked
        loop), bounded to the two frames the verdict reads; an unreadable
        chain (thread gone, teardown race) degrades to None, which the
        window counts as not parked. No frame object outlives the call.
        """
        ident = threading.main_thread().ident
        if ident is None:
            return None
        frame = sys._current_frames().get(ident)
        if frame is None:
            return None
        # One pass serves both the shape sample and the timeout local:
        # two reads could straddle a scheduling boundary and mix verdicts
        # (the shape of one instant with the timeout of another).
        sample, run_once_timeout = _sample_park_frames(frame)
        return _classify_loop_parked(sample, run_once_timeout=run_once_timeout)

    def _snapshot_running_jobs(self) -> list[tuple[str, str]] | None:
        """Read ``(actor, job_id)`` pairs from the loop-owned active registry.

        The registry is quiescent while the loop is blocked (the loop thread is
        its only mutator), but a resize racing the read raises RuntimeError,
        and that must never kill the watchdog thread: degrade to ``None``.
        """
        if self._list_running_jobs is None:
            return None
        try:
            return list(self._list_running_jobs())
        except RuntimeError:
            return None

    def _unique_job_id(
        self,
        actor: str | None,
        running_jobs: Sequence[tuple[str, str]] | None = None,
    ) -> str | None:
        """The running job id when exactly one matches the attributed actor."""
        if actor is None:
            return None
        jobs = self._snapshot_running_jobs() if running_jobs is None else running_jobs
        if jobs is None:
            return None
        matches = [job_id for job_actor, job_id in jobs if job_actor == actor]
        if len(matches) == 1:
            return matches[0]
        return None

    def _emit_attribution(self, lag: float) -> None:
        """Attribute the current stall: counter, tally, and the warning.

        Shared by both tiers (warn and trip), so every stall the watchdog
        reports names the actor that caused it when the sampled stack can
        name one. The span of the running attempt is deliberately not
        recorded: OTel span operations are not thread-safe, and the
        attempt's span lives on the loop thread, so recording a span event
        from this daemon thread risks corrupting it mid-block.
        """
        with self._stall_lock:
            samples = list(self._stall_samples)
        kind = self._stall_kind()
        running_jobs = self._snapshot_running_jobs()
        active_actors = (
            {job_actor for job_actor, _job_id in running_jobs} if running_jobs is not None else None
        )
        actor, frame, stack = attribute_stall(
            samples, self._actor_code_names, active_actors=active_actors
        )
        record_loop_stall_attribution(actor, kind=kind)
        if self._stall_tally is not None:
            self._stall_tally.record(actor, kind=kind)
        _log.warning(
            "event-loop-stall-attributed",
            actor=actor,
            job_id=self._unique_job_id(actor, running_jobs),
            frame=frame,
            kind=kind,
            lag_seconds=round(lag, 3),
            samples=len(samples),
            # Not `stack`: structlog's console renderer consumes that key
            # for stack_info rendering, which would swallow the field.
            stack_frames=stack[:_STALL_STACK_LIMIT],
            remedy=remedy_for_kind(kind),
        )

    def _warn(self, lag: float) -> None:
        """Tier 1: diagnose a stall without killing the worker for it."""
        _loop_lag_warns.add(1, {"detector": "event-loop-lag-warn"})
        _log.warning(
            "worker-watchdog-lag-warn",
            kind="worker_watchdog_lag_warn",
            detector="event-loop-lag-warn",
            lag_seconds=round(lag, 3),
            warn_budget=self._warn_budget,
        )
        self._emit_attribution(lag)
        # Thread-state dump is safe from this thread even while the loop
        # is blocked; the task-stack dump is not (asyncio.all_tasks is not
        # thread-safe), so it is deferred onto the loop and lands once the
        # loop schedules again, hence the "recovered" reason.
        faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
        # contextlib.suppress, and functools.partial rather than keyword
        # arguments: call_soon_threadsafe forwards only positional args
        # (its sole keyword is `context`), so the detector label must
        # travel inside the callable, and a loop already closed by a
        # racing shutdown raises RuntimeError, which the faulthandler
        # dump above has already made moot. Swallowing keeps the thread
        # alive for the terminal tier.
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(
                functools.partial(
                    dump_task_stacks,
                    "loop-lag-recovered",
                    detector="event-loop-lag-warn",
                )
            )

    def _sample_landed_beat(self) -> None:
        """Record the latency of the outstanding beat request once it lands."""
        if self._beat_sampled or self._last_beat < self._beat_requested_at:
            return
        lag = self._last_beat - self._beat_requested_at
        _event_loop_lag.record(lag)
        # DEBUG_ONLY (TASKQ_LOG_EVENTS_LEVEL=debug; see
        # taskq.obs._structlog's classification table): the loop-lag trace,
        # one line per landed beat. Gated on the events level rather than
        # filtered by the chain: at this frequency the structlog entry is
        # the cost the knob exists to remove. The thread runs off-loop, so
        # the emit is the same best-effort shape the histogram record
        # above accepts.
        if is_debug_events_enabled():
            _log.info(
                "loop-lag",
                kind="debug",
                lag_seconds=round(lag, 4),
                detector="event-loop-lag",
            )
        self._beat_sampled = True

    def _watch(self) -> None:
        while True:
            wait_started = self._clock()
            stopped = self._stop.wait(self._poll_interval)
            # The overshoot of this very wait is the classifier's second
            # signal, measured before anything else so the stall's own
            # starvation is captured even when the poll that follows finds
            # the loop already recovered.
            self._note_own_wait(self._clock() - wait_started)
            if stopped:
                return
            self._poll()

    def _poll(self) -> None:
        """One watchdog iteration, split from the wait for testability."""
        if not self._armed():
            return
        self._sample_landed_beat()
        # One idle-fraction sample per poll, on the same cadence the beat
        # rides: parked = the loop thread was in its idle selector wait at
        # this instant. The stall sampler below reuses the same frame read
        # when a stall is in progress; this one runs every poll so a full
        # window's worth of samples lands beside the stall counts.
        if self._idle_window is not None:
            self._idle_window.record_sample(parked=self._loop_thread_parked())
        lag = self._clock() - self._last_beat
        if lag > self._warn_budget:
            # The loop has not scheduled for a warn budget: the stall is
            # real, so this poll joins a sample. Warn-tier attribution
            # walks these samples; the trip tier below walks the same ring.
            self._sample_main_thread()
            if not self._warned:
                self._warned = True
                self._warn(lag)
        if lag > self._budget:
            _watchdog_trips.add(1, {"detector": "event-loop-lag"})
            # The stall's own sample: no beat will land, so the time
            # since the last one is the lag the trip is reporting.
            _event_loop_lag.record(lag)
            self._beat_sampled = True
            self._emit_attribution(lag)
            _log.critical(
                "worker-watchdog-trip",
                kind="worker_watchdog_trip",
                detector="event-loop-lag",
                reason=f"event loop has not scheduled for {lag:.1f}s",
            )
            print(
                f"=== watchdog trip: event loop blocked for {lag:.1f}s ===",
                file=sys.stderr,
                flush=True,
            )
            faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
            sys.stderr.flush()
            # Same flush-before-exit as trip(): without it the
            # event-loop-lag increment of watchdog_trips_total never
            # reaches the exporter, and this is the trip you least want
            # to be guessing about after the fact.
            _flush_metrics_before_exit()
            with contextlib.suppress(BaseException):
                kill_all_isolated_pgids()
            os._exit(EXIT_WATCHDOG)
            # Unreachable in production. If os._exit is ever intercepted
            # (a test, an embedded host), stop rather than re-trip and
            # re-dump on every subsequent poll.
            return
        if self._beat_sampled:
            self._beat_requested_at = self._clock()
            self._beat_sampled = False
        try:
            self._loop.call_soon_threadsafe(self._beat)
        except RuntimeError:
            return
