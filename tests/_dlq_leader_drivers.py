"""Drivers for the leader's dead-letter surfaces, shared by their test modules.

Not a test module: these run the production leader loops — ``_sweep_loop``
(whose tick table owns ``dlq_prune``) and ``_queue_depth_loop`` (which samples
the two dead-letter gauges) — against a module's real ``JobsApp``, and they
observe the result through the production observation callbacks rather than
the module globals. ``test_dlq_leader_observability.py`` pins each loop's
behaviour in detail; ``test_dlq_end_to_end_pg.py`` needs the same drivers to
carry one assembled operator lifecycle through them.

A driver waits on the loop's own observable telemetry (the metric samples and
cache writes the loop makes), never a blind wall-clock sleep. Teardown signals
the loop's shutdown event, then cancels and awaits the task on every exit.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import Any

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.backend.clock import SystemClock
from taskq.obs import update_dead_letter_cache, update_queue_depth_cache
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import JobsApp
from taskq.testing.otel import collect_metrics
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import WorkerDeps

__all__ = [
    "DEAD_LETTER_GAUGES",
    "PASS_MARKER",
    "bind_counter",
    "bind_gauges",
    "has_event",
    "leading_deps",
    "metric_points",
    "record_sweep_events",
    "run_queue_depth_tick",
    "run_sweep_loop_until",
]

#: The cadence the drivers give the sweep loop. Its first iteration runs every
#: arm (the period gates are row-age windows, not cadences for these arms), so
#: the value only bounds how long a stop can wait for an in-flight tick.
_SWEEP_INTERVAL = 0.05

#: The row marker the sweep runner emits once every row has had its turn:
#: the ring-prune arm is ungated and steals zero rows on a clean schema, so its
#: duration sample is the pass marker for a "nothing else should run" tick.
PASS_MARKER = ("duration", "wf_progress_ring_prune")

#: The two gauges the dead-letter sampler feeds, by their exported names.
DEAD_LETTER_GAUGES = (
    "taskq.jobs.dead_letter_depth",
    "taskq.jobs.dead_letter_oldest_age_seconds",
)

#: Gauge name → (module attribute, unit, observation callback). Each entry
#: rebinds the shipped gauge object to one created on the test's own meter, so
#: the values asserted are the ones the production callbacks observe.
_GAUGES: dict[str, tuple[str, str, str]] = {
    "taskq.jobs.dead_letter_depth": (
        "_dead_letter_depth_gauge",
        "1",
        "_observe_dead_letter_depth",
    ),
    "taskq.jobs.dead_letter_oldest_age_seconds": (
        "_dead_letter_oldest_age_gauge",
        "s",
        "_observe_dead_letter_oldest_age",
    ),
    "taskq.jobs.dead_letter_prune_backlog": (
        "_dead_letter_prune_backlog_gauge",
        "1",
        "_observe_dead_letter_prune_backlog",
    ),
    "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds": (
        "_dead_letter_oldest_prune_eligible_age_gauge",
        "s",
        "_observe_dead_letter_oldest_prune_eligible_age",
    ),
    "taskq.queue.depth": ("_queue_depth_gauge", "1", "_observe_queue_depth"),
}

#: The production cache writers, captured before any test monkeypatches them.
#: ``monkeypatch`` reverts only at test end, so a second sampler tick in the
#: same test would otherwise wrap the previous tick's recording probe; the
#: probes below always terminate at these real writers instead of compounding.
_REAL_UPDATE_DEAD_LETTER_CACHE = update_dead_letter_cache
_REAL_UPDATE_QUEUE_DEPTH_CACHE = update_queue_depth_cache


# ── Gauges ────────────────────────────────────────────────────────────────


def bind_gauges(monkeypatch: pytest.MonkeyPatch, *names: str) -> InMemoryMetricReader:
    """Serve the named gauges on a private reader, over the shipped callbacks."""
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: mirrors the gauge registration's instrumentation identity.
    )
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    otel_mod.set_otel_enabled(True)
    for name in names:
        attribute, unit, callback = _GAUGES[name]
        monkeypatch.setattr(
            otel_mod,
            attribute,
            meter.create_observable_gauge(
                name=name, unit=unit, callbacks=[getattr(otel_mod, callback)]
            ),
        )
    return reader


def bind_counter(
    monkeypatch: pytest.MonkeyPatch, attribute: str, name: str, *, unit: str = "1"
) -> InMemoryMetricReader:
    """Serve one module-level counter on a private reader, over the emit path.

    The counter singletons are created at import time from the global
    provider; rebinding the module attribute (the same seam ``bind_gauges``
    swaps gauge objects through) puts the emit site's adds on the test's
    own reader.
    """
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: mirrors the counter registration's instrumentation identity.
    )
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    otel_mod.set_otel_enabled(True)
    monkeypatch.setattr(otel_mod, attribute, meter.create_counter(name, unit=unit))
    return reader


def metric_points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    """The current data points of one metric on *reader*."""
    for metric in collect_metrics(reader):
        if metric.name == name:
            return [
                point for point in metric.data.data_points if isinstance(point, NumberDataPoint)
            ]
    return []


# ── The sweep loop ────────────────────────────────────────────────────────


def record_sweep_events(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    """Record the sweep runner's observable telemetry (metric samples and the
    success/timeout stamps), the tick-table tests' stream shape."""
    events: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_duration",
        lambda name, _start: events.append(("duration", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_rows",
        lambda name, count: events.append(("rows", name, count)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_success",
        lambda name, **_kwargs: events.append(("success", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_timeout",
        lambda name: events.append(("timeout", name)),
    )
    return events


def has_event(events: list[tuple[Any, ...]], event: tuple[Any, ...]) -> bool:
    """Whether the loop has emitted *event*."""
    return any(candidate == event for candidate in events)


def leading_deps(app: JobsApp) -> WorkerDeps:
    """The fixture's real deps, leading, with a fast sweep cadence."""
    deps: WorkerDeps = app.deps  # pyright: ignore[reportAssignmentType]  # Why: JobsApp is a NamedTuple of the runtime deps/backend; the testing module types its fields as object under TYPE_CHECKING.
    deps.is_leader.set()
    deps.settings.sweep_interval = _SWEEP_INTERVAL
    return deps


async def run_sweep_loop_until(
    app: JobsApp,
    *,
    until: Callable[[list[tuple[Any, ...]]], bool],
    events: list[tuple[Any, ...]],
    backend: Any | None = None,
    settings: dict[str, object] | None = None,
) -> None:
    """Run the production ``_sweep_loop`` until *until* observes *events*.

    The wait is on the loop's own observable telemetry, never a blind
    wall-clock sleep. Teardown signals shutdown, then cancels and awaits the
    task so no loop work outlives the assertion.
    """
    deps = leading_deps(app)
    for name, value in (settings or {}).items():
        setattr(deps.settings, name, value)
    ctx = SweepContext(
        deps=deps,
        backend=backend if backend is not None else app.backend,
        clock=SystemClock(),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: until(events),
            description="the leader sweep loop must reach the state under test",
            timeout=30.0,
        )
    finally:
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


# ── The queue-depth sampler ───────────────────────────────────────────────


def _recording_probe(writes: list[Any], target: Callable[..., None]) -> Callable[..., None]:
    """A cache writer that records this tick's arguments, then writes them."""

    def probe(*args: Any) -> None:
        writes.append(args)
        target(*args)

    return probe


async def run_queue_depth_tick(
    app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    *,
    pool: Any | None = None,
    wait_for_queue_write: bool = True,
) -> list[tuple[int | None, float | None]]:
    """Run one real queue-depth tick; return the dead-letter writes it made.

    ``pool`` replaces the deps' dispatcher pool when a test needs to observe or
    fault the sampler's read. ``wait_for_queue_write=False`` stops as soon as
    the dead-letter sample landed, for a test asserting the failure path where
    the queue gauges are not written.
    """
    writes: list[tuple[int | None, float | None]] = []
    queue_writes: list[dict[str, int]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "update_dead_letter_cache",
        _recording_probe(writes, _REAL_UPDATE_DEAD_LETTER_CACHE),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "update_queue_depth_cache",
        _recording_probe(queue_writes, _REAL_UPDATE_QUEUE_DEPTH_CACHE),
    )
    deps = leading_deps(app)
    if pool is not None:
        deps.dispatcher_pool = pool  # type: ignore[assignment]  # Why: the structural pool proxy is the only surface the loop touches (acquire(timeout=)).
    ctx = SweepContext(deps=deps, backend=app.backend, clock=SystemClock(), worker_id=new_uuid())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._queue_depth_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            # A successful tick writes the dead-letter sample inside the
            # connection scope and the queue gauges after it; waiting for the
            # last one makes "the tick completed" true. A failure-path test can
            # instead stop at the dead-letter clear it is asserting.
            lambda: len(writes) >= 1 and (len(queue_writes) >= 1 or not wait_for_queue_write),
            description="the queue-depth loop must finish a sampling tick",
            timeout=30.0,
        )
    finally:
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return writes
