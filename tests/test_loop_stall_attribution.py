"""End-to-end attribution of event-loop stalls to the actor causing them.

Both classifier shapes run in-process against the REAL event loop on the
main thread, with the real ``LoopLagWatchdog`` thread sampling it:

- ``blocking_call``: an actor whose body calls ``time.sleep`` releases the
  GIL, so the watchdog thread keeps ticking (its own waits stay on time)
  while the loop cannot schedule.
- ``gil_held``: an actor whose body parses a large document with meteorjson
  holds the GIL for the whole parse, starving even the watchdog thread's
  wakeups (the second classifier signal).

The asserts are the operator-facing contract: the warn carries the actor
name, the kind, a file:line:function frame, the job id when exactly one
running job matches, and the counter increments with the right labels.
"""

import asyncio
import time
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


@actor(name="stall_blocking_probe", queue="default")
async def _blocking_probe(payload: _Payload) -> None:
    time.sleep(0.5)  # noqa: ASYNC251  # Why: blocking the loop is the scenario under test.


@actor(name="stall_gil_probe", queue="default")
async def _gil_probe(payload: _Payload) -> None:
    meteorjson.loads(_GIL_DOCUMENT)
    meteorjson.loads(_GIL_DOCUMENT)
    meteorjson.loads(_GIL_DOCUMENT)
    # Keep the loop blocked after the parses: the watchdog thread, starved
    # since the first parse began, only gets to poll once the GIL frees,
    # and this keeps the actor's own frame on the stack it samples there
    # instead of racing the beat that lands when the probe returns.
    time.sleep(0.2)  # noqa: ASYNC251  # Why: as above.


_PROBES = {ref.name: ref for ref in (_blocking_probe, _gil_probe)}


class _StartupSyncedWatchdog(LoopLagWatchdog):
    """A probe watchdog that signals when its first beat lands on the loop.

    ``_beat`` runs on the watched loop (via ``call_soon_threadsafe``), so
    the event doubles as proof the loop scheduled after the watchdog
    started: exactly the startup synchronization the probes need.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.first_beat_landed = asyncio.Event()

    def _beat(self) -> None:
        super()._beat()
        self.first_beat_landed.set()


async def _wait_for_first_beat(watchdog: _StartupSyncedWatchdog) -> None:
    """Hold the caller until the watchdog's first beat has landed.

    A startup poll measures lag from the watchdog's construction, so if
    the loop has not scheduled since then (a CPU scheduling hiccup before
    the probe's block begins), the poll can latch the warn before the
    probe runs and the probe's own stall is then never re-emitted. Once
    the first beat has been processed the watchdog's view is fresh, so
    the only stall it can attribute inside the capture is the probe's.
    """
    await asyncio.wait_for(watchdog.first_beat_landed.wait(), timeout=5.0)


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
    running_jobs: list[tuple[str, str]] | None = None,
) -> tuple[list[dict[str, Any]], StallAttributionTally]:
    """Run one probe actor on the real loop with the real watchdog thread.

    The warn budget sits above the poll interval so a single jittered
    poll can never warn, and the poll interval sits well above OS
    scheduler noise so the blocking shape cannot misclassify as GIL
    pressure (a 20ms wait would have to overshoot a further 20ms).
    """
    tally = StallAttributionTally()
    code_map = {id(ref.fn.__code__): ref.name for ref in _PROBES.values()}
    watchdog = _StartupSyncedWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(),
        budget=100.0,
        warn_budget=warn_budget,
        startup_grace=0.0,
        poll_interval=poll_interval,
        actor_code_names=code_map,
        stall_tally=tally,
        list_running_jobs=lambda: running_jobs or [],
    )
    try:
        with structlog.testing.capture_logs() as logs:
            # Capture opens before the watchdog thread can warn into the
            # void, and the probe waits out startup so no pre-probe
            # transient can latch the warn ahead of it.
            watchdog.start()
            await _wait_for_first_beat(watchdog)
            await _PROBES[probe_name](_Payload())
    finally:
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
    idle loop (this test only sleeps) reads a majority-parked fraction
    with a full sample count, and the drain resets to empty."""
    idle_window = LoopIdleWindow()
    watchdog = LoopLagWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(),
        budget=100.0,
        warn_budget=50.0,
        startup_grace=0.0,
        poll_interval=0.05,
        idle_window=idle_window,
    )
    watchdog.start()
    try:
        await asyncio.sleep(0.35)  # ~7 polls, the loop parked between beats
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
    watchdog = LoopLagWatchdog(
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
        await asyncio.sleep(0.08)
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
    tally = StallAttributionTally()
    watchdog = _StartupSyncedWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(),
        budget=100.0,
        warn_budget=0.05,
        startup_grace=0.0,
        poll_interval=0.02,
        actor_code_names=code_map,
        stall_tally=tally,
        list_running_jobs=lambda: running_jobs,
    )
    try:
        with structlog.testing.capture_logs() as logs:
            # Same startup synchronization as _run_probe: capture first,
            # then start, then hold behind the first beat.
            watchdog.start()
            await _wait_for_first_beat(watchdog)
            await parent(_Payload())
    finally:
        watchdog.stop()

    events = [dict(e) for e in logs if e["event"] == "event-loop-stall-attributed"]
    assert events, "the warn tier must emit an attributed stall warning"
    event = events[0]
    assert event["actor"] == expected_actor
    assert event["job_id"] == expected_job_id
    assert event["frame"] is not None and ":_blocking_probe" in event["frame"]
    expected_tally_actor = (
        expected_actor if expected_actor is not None else STALL_TALLY_UNATTRIBUTED
    )
    assert tally.snapshot() == {expected_tally_actor: {"blocking_call": 1}}
