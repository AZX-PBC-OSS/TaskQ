"""End-to-end attribution of event-loop stalls to the actor causing them.

Both classifier shapes run in-process against the REAL event loop on the
main thread, with the real ``LoopLagWatchdog`` thread sampling it:

- ``blocking_call``: an actor whose body blocks synchronously on a lock
  acquire releases the GIL, so the watchdog thread keeps ticking (its own
  waits stay on time) while the loop cannot schedule.
- ``gil_held``: an actor whose body parses a large document with meteorjson
  holds the GIL for the whole parse, starving even the watchdog thread's
  wakeups (the second classifier signal).

The asserts are the operator-facing contract: the warn carries the actor
name, the kind, a file:line:function frame, the job id when exactly one
running job matches, and the counter increments with the right labels.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
from collections.abc import Mapping
from typing import Any

import meteorjson
import pytest
import structlog
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq.actor import actor
from taskq.testing.otel import counter_data_points
from taskq.worker._stall_tally import (
    STALL_TALLY_UNATTRIBUTED,
    LoopIdleWindow,
    StallAttributionTally,
)
from taskq.worker._watchdog import (
    LoopLagWatchdog,
    LoopLiveness,
    build_actor_code_names,
)

#: Every pin here leans on real wall-clock thread sampling (a 20ms watchdog
#: cadence against a 50ms warn budget), so the module runs in the serial
#: load_sensitive lane where CPU contention cannot flake it.
pytestmark = [pytest.mark.load_sensitive]


class _Payload(BaseModel):
    value: int = 0


# A document sized so one meteorjson parse holds the GIL for far longer than
# the warn budget (about 60ms per parse against a 50ms warn budget): an
# unmistakable hold, not scheduler noise. Built once at import: building
# it inside the probe would itself stall the loop with pure-Python work
# and race the classifier before the parse ever ran.
_GIL_DOCUMENT = b"[" + b",".join(b"1.2345678901234" for _ in range(3_000_000)) + b"]"


# Pre-acquired lock owned by the active watchdog run and released once
# ``_warn`` finishes emitting. ``Lock.acquire(timeout=...)`` is C-implemented
# (pushing no Python frame above the actor body) and releases the GIL, so the
# innermost sampled frame stays on the actor itself while exiting as soon as
# ``_warn`` completes instead of sleeping blindly.
_active_warn_gate: threading.Lock | None = None


@actor(name="stall_blocking_probe", queue="default")
async def _blocking_probe(payload: _Payload) -> None:
    gate = _active_warn_gate
    assert gate is not None
    gate.acquire(timeout=5.0)


@actor(name="stall_gil_probe", queue="default")
async def _gil_probe(payload: _Payload) -> None:
    meteorjson.loads(_GIL_DOCUMENT)
    meteorjson.loads(_GIL_DOCUMENT)
    meteorjson.loads(_GIL_DOCUMENT)
    # Keep the loop blocked after the parses until the watchdog thread
    # finishes sampling and emitting the warning, keeping this frame
    # innermost on the sampled stack instead of racing loop recovery.
    gate = _active_warn_gate
    assert gate is not None
    gate.acquire(timeout=5.0)


_PROBES = {ref.name: ref for ref in (_blocking_probe, _gil_probe)}


class _StartupSyncedWatchdog(LoopLagWatchdog):
    """Watchdog subclass with deterministic startup, arming, and warn hooks.

    Constructed with a long ``startup_grace`` so the daemon thread starts and
    polls while unarmed, eliminating any window where a scheduler pause while
    waiting in ``select()`` could emit a pre-actor warning. Once the thread
    completes its first poll, callers arm it synchronously via ``arm_now()``
    immediately before invoking the blocking actor, and ``_warn`` releases
    ``warn_gate`` once attribution and logging have completed.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.warn_gate = threading.Lock()
        self.warn_gate.acquire()
        self._warn_gate_released = False
        self._poll_lock = threading.Lock()
        self._poll_count = 0
        self._armed_poll_count = 0
        self._waiters: list[tuple[bool, int, asyncio.Event]] = []

    def _notify_waiters(self) -> None:
        ready: list[asyncio.Event] = []
        with self._poll_lock:
            remaining: list[tuple[bool, int, asyncio.Event]] = []
            for armed_only, target, event in self._waiters:
                count = self._armed_poll_count if armed_only else self._poll_count
                if count >= target:
                    ready.append(event)
                else:
                    remaining.append((armed_only, target, event))
            self._waiters = remaining
        for event in ready:
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(event.set)

    def _poll(self) -> None:
        was_armed = self._armed()
        super()._poll()
        with self._poll_lock:
            self._poll_count += 1
            if was_armed:
                self._armed_poll_count += 1
        self._notify_waiters()

    def _warn(self, lag: float) -> None:
        try:
            super()._warn(lag)
        finally:
            if not self._warn_gate_released:
                self._warn_gate_released = True
                self.warn_gate.release()

    async def wait_for_polls(self, count: int, *, armed_only: bool = False) -> None:
        """Wait until the watchdog thread has completed *count* polls."""
        event = asyncio.Event()
        with self._poll_lock:
            current = self._armed_poll_count if armed_only else self._poll_count
            if current >= count:
                return
            self._waiters.append((armed_only, count, event))
        await asyncio.wait_for(event.wait(), timeout=5.0)

    def arm_now(self) -> None:
        """Refresh the beat stamp and arm via ``LoopLiveness`` synchronously.

        Called on the event-loop thread immediately before entering the actor
        so there is zero ``await`` / ``select()`` gap between arming and the
        intentional stall.
        """
        self._beat()
        self._liveness.tick("worker", period=1.0)


@pytest.fixture
def otel_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    from opentelemetry.sdk.metrics import MeterProvider

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME, otel_mod._version())  # pyright: ignore[reportPrivateUsage]  # Why: mirrors tests/test_obs_job_outcome_counters.py's otel_reader fixture.
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(obs_mod, "get_meter", lambda: meter)
    otel_mod.set_otel_enabled(True)
    return reader


def _points(reader: InMemoryMetricReader, name: str) -> list[tuple[int, dict[str, object]]]:
    return [(int(p.value), dict(p.attributes or {})) for p in counter_data_points(reader, name)]


async def _run_probe(
    probe_name: str,
    *,
    poll_interval: float = 0.02,
    warn_budget: float = 0.05,
    actor_code_names: Mapping[int, str | tuple[str, ...]] | None = None,
    running_jobs: list[tuple[str, str]] | None = None,
) -> tuple[list[dict[str, Any]], StallAttributionTally]:
    """Run one blocking actor on the real loop with the real watchdog thread.

    The warn budget sits above the poll interval so a single jittered
    poll can never warn, and the poll interval sits well above OS
    scheduler noise so the blocking shape cannot misclassify as GIL
    pressure (a 20ms wait would have to overshoot a further 20ms).
    """
    global _active_warn_gate
    tally = StallAttributionTally()
    code_map: Mapping[int, str | tuple[str, ...]] = (
        actor_code_names
        if actor_code_names is not None
        else {id(ref.fn.__code__): ref.name for ref in _PROBES.values()}
    )
    watchdog = _StartupSyncedWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(),
        budget=100.0,
        warn_budget=warn_budget,
        startup_grace=60.0,
        poll_interval=poll_interval,
        actor_code_names=code_map,
        stall_tally=tally,
        list_running_jobs=lambda: running_jobs or [],
    )
    _active_warn_gate = watchdog.warn_gate
    try:
        with structlog.testing.capture_logs() as logs:
            # Start unarmed so the daemon thread can come up without risking a
            # pre-actor warning during ``select()``, then arm synchronously
            # right before entering the actor body.
            watchdog.start()
            await watchdog.wait_for_polls(1)
            watchdog.arm_now()
            await _PROBES[probe_name](_Payload())
    finally:
        _active_warn_gate = None
        watchdog.stop()
    events: list[dict[str, Any]] = [
        dict(e) for e in logs if e["event"] == "event-loop-stall-attributed"
    ]
    return events, tally


async def test_blocking_call_stall_is_attributed_to_the_actor() -> None:
    events, tally = await _run_probe(
        "stall_blocking_probe",
        running_jobs=[("stall_blocking_probe", "job-block-1")],
    )
    assert events, "the warn tier must emit an attributed stall warning"
    event = events[0]
    assert event["actor"] == "stall_blocking_probe"
    assert event["kind"] == "blocking_call"
    assert event["job_id"] == "job-block-1"
    assert event["frame"] is not None and ":_blocking_probe" in event["frame"]
    assert event["samples"] >= 1
    assert len(event["stack_frames"]) <= 8
    assert "asyncio.to_thread" in event["remedy"]
    assert tally.snapshot() == {"stall_blocking_probe": {"blocking_call": 1}}


async def test_gil_held_stall_is_attributed_to_the_actor() -> None:
    events, tally = await _run_probe("stall_gil_probe")
    assert events, "the warn tier must emit an attributed stall warning"
    event = events[0]
    assert event["actor"] == "stall_gil_probe"
    assert event["kind"] == "gil_held"
    assert event["frame"] is not None and ":_gil_probe" in event["frame"]
    assert "chunk" in event["remedy"]
    assert tally.snapshot() == {"stall_gil_probe": {"gil_held": 1}}


async def test_blocking_stall_increments_the_counter_with_its_labels(
    otel_reader: InMemoryMetricReader,
) -> None:
    await _run_probe("stall_blocking_probe")
    matching = [
        count
        for count, attrs in _points(otel_reader, "taskq.worker.loop_stall_attributions")
        if attrs.get("actor") == "stall_blocking_probe" and attrs.get("kind") == "blocking_call"
    ]
    assert sum(matching) >= 1


async def test_gil_held_stall_increments_the_counter_with_its_labels(
    otel_reader: InMemoryMetricReader,
) -> None:
    await _run_probe("stall_gil_probe")
    matching = [
        count
        for count, attrs in _points(otel_reader, "taskq.worker.loop_stall_attributions")
        if attrs.get("actor") == "stall_gil_probe" and attrs.get("kind") == "gil_held"
    ]
    assert sum(matching) >= 1


def test_unattributed_stall_carries_the_overflow_label(
    otel_reader: InMemoryMetricReader,
) -> None:
    """A stall whose sampled stack names no registered actor still counts,
    under the same overflow label every actor-bounded counter uses."""
    obs_mod.record_loop_stall_attribution(None, kind="gil_held")
    assert _points(otel_reader, "taskq.worker.loop_stall_attributions") == [
        (1, {"actor": otel_mod._ACTOR_LABEL_OVERFLOW, "kind": "gil_held"})  # pyright: ignore[reportPrivateUsage]  # Why: the overflow label is the counter's own closed-set contract, asserted where it is consumed.
    ]


# ── The idle-fraction window: the same watchdog, sampled every poll ──


async def test_idle_window_fills_from_a_real_loop_and_drains() -> None:
    """The watchdog records one parked/not-parked sample per poll once
    armed, and the window drains to the aggregate exactly once: a mostly
    idle loop (this test stays parked awaiting polls) reads a majority-parked
    fraction with a full sample count, and the drain resets to empty."""
    idle_window = LoopIdleWindow()
    watchdog = _StartupSyncedWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(),
        budget=100.0,
        warn_budget=50.0,
        startup_grace=60.0,
        poll_interval=0.05,
        idle_window=idle_window,
    )
    watchdog.start()
    try:
        await watchdog.wait_for_polls(1)
        watchdog.arm_now()
        # Six armed polls at 50ms span at least 250ms while keeping the event
        # loop parked in select() between beats, immune to thread-startup lag.
        await watchdog.wait_for_polls(6, armed_only=True)
    finally:
        watchdog.stop()

    drained = idle_window.drain()
    assert drained is not None
    assert drained.samples >= 4
    assert 0.5 <= drained.idle_fraction <= 1.0
    assert drained.window_seconds >= 0.2
    # The drain starts a fresh window.
    assert idle_window.drain() is None


async def test_idle_window_is_absent_before_arming() -> None:
    """The sampling rides the beat gate: before the startup grace lapses
    (and before the first liveness tick arms the watchdog) no poll
    records a sample, so the drained window is None - the honest
    'nothing observed' for a worker still in import-heavy startup."""
    idle_window = LoopIdleWindow()
    watchdog = _StartupSyncedWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(),
        budget=100.0,
        warn_budget=50.0,
        startup_grace=60.0,
        poll_interval=0.02,
        idle_window=idle_window,
    )
    watchdog.start()
    try:
        await watchdog.wait_for_polls(2)
    finally:
        watchdog.stop()

    assert idle_window.drain() is None


@pytest.mark.parametrize(
    ("running_jobs", "expected_actor", "expected_job_id"),
    [
        ([("stall_blocking_probe", "job-parent-1")], "stall_blocking_probe", "job-parent-1"),
        (
            [("stall_blocking_probe_variant", "job-clone-1")],
            "stall_blocking_probe_variant",
            "job-clone-1",
        ),
        (
            [
                ("stall_blocking_probe", "job-parent-1"),
                ("stall_blocking_probe_variant", "job-clone-1"),
            ],
            None,
            None,
        ),
    ],
    ids=["parent-active", "clone-active", "both-active-ambiguous"],
)
async def test_shared_code_object_parent_and_clone_disambiguate_by_active_job(
    running_jobs: list[tuple[str, str]],
    expected_actor: str | None,
    expected_job_id: str | None,
) -> None:
    """When both a parent actor and a renamed ``with_options`` clone share
    ``fn.__code__`` in the worker registry, the real watchdog attributes a
    stall to the running variant and never misattributes to the idle sibling."""
    parent = _PROBES["stall_blocking_probe"]
    clone = parent.with_options(name="stall_blocking_probe_variant")
    code_map = build_actor_code_names({parent.name: parent, clone.name: clone})
    events, tally = await _run_probe(
        "stall_blocking_probe",
        actor_code_names=code_map,
        running_jobs=running_jobs,
    )

    assert events, "the warn tier must emit an attributed stall warning"
    event = events[0]
    assert event["actor"] == expected_actor
    assert event["job_id"] == expected_job_id
    assert event["frame"] is not None and ":_blocking_probe" in event["frame"]
    expected_tally_actor = (
        expected_actor if expected_actor is not None else STALL_TALLY_UNATTRIBUTED
    )
    assert tally.snapshot() == {expected_tally_actor: {"blocking_call": 1}}
