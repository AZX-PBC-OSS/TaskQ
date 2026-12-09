"""OTel test utilities: span exporter, tracer/meter setup, and metric query helpers.

Provides a self-contained test OTel stack so individual tests don't
need to set up providers, exporters, or patching themselves.
"""

import contextlib
import logging
from collections.abc import Generator, Sequence
from typing import Any

import pytest
from opentelemetry import trace
from opentelemetry.sdk.metrics.export import (
    HistogramDataPoint,
    InMemoryMetricReader,
    Metric,
    NumberDataPoint,
)
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.util.types import AttributeValue

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq.obs._structlog import _reset_logging_state, _restore_logging_configured
from taskq.testing.logging import _unpin_cached_loggers

__all__ = [
    "ListSpanExporter",
    "attribute_str",
    "collect_metrics",
    "counter_data_points",
    "counter_value",
    "histogram_points",
    "logging_configured_guard",
    "reset_otel_gauge_caches",
    "restore_logging_configured",
    "restore_otel_enabled",
    "setup_meter",
    "setup_tracer",
]


class ListSpanExporter(SpanExporter):
    """Records finished spans and provides name-based query helpers.

    Tests should use ``span_named``, ``spans_named``, and ``events_on``
    instead of indexing into ``self.spans`` directly.
    """

    def __init__(self) -> None:
        self.spans: list[ReadableSpan] = []

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        self.spans.extend(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        pass

    def span_named(self, name: str) -> ReadableSpan | None:
        """Return the first finished span with *name*, or None."""
        for s in self.spans:
            if s.name == name:
                return s
        return None

    def spans_named(self, name: str) -> list[ReadableSpan]:
        """Return all finished spans with *name*."""
        return [s for s in self.spans if s.name == name]

    def events_on(self, span_name: str, event_name: str) -> list[Any]:
        """Return all events named *event_name* on the first span named *span_name*.

        Returns an empty list if the span doesn't exist.
        """
        span = self.span_named(span_name)
        if span is None:
            return []
        return [ev for ev in span.events if ev.name == event_name]

    def spans_with_kind(self, kind: trace.SpanKind) -> list[ReadableSpan]:
        """Return all finished spans with the given *kind*."""
        return [s for s in self.spans if s.kind == kind]


def setup_tracer(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[TracerProvider, ListSpanExporter]:
    """Create a test-scoped TracerProvider and patch ``obs.get_tracer``.

    OTel's global TracerProvider has a ``_Once`` guard that prevents
    ``trace.set_tracer_provider`` from being called more than once per
    process.  Patching ``obs_mod.get_tracer`` to return a tracer from
    our per-test provider avoids the guard entirely.

    Also sets ``otel_mod._otel_enabled = True`` so that
    ``safe_start_span`` delegates to the real tracer.
    """
    exporter = ListSpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    test_tracer = provider.get_tracer(obs_mod.INSTRUMENTATION_NAME, otel_mod._version())  # type: ignore[reportPrivateUsage]  # Why: testing utility reads private module state for test-scoped tracer setup.
    monkeypatch.setattr(otel_mod, "get_tracer", lambda: test_tracer)
    monkeypatch.setattr(obs_mod, "get_tracer", lambda: test_tracer)
    otel_mod.set_otel_enabled(True)
    return provider, exporter


def setup_meter(
    monkeypatch: pytest.MonkeyPatch,
    *,
    extra_instruments: dict[str, str] | None = None,
) -> InMemoryMetricReader:
    """Create a test-scoped MeterProvider and patch ``obs.get_meter``.

    By default patches the instruments used by the dispatch and consumer
    paths.  Pass *extra_instruments* as ``{module_attr: instrument_type}``
    (where type is ``"counter"`` or ``"histogram"``) to patch additional
    module-level instruments.

    Returns the ``InMemoryMetricReader`` for metric assertions.
    """
    from opentelemetry.sdk.metrics import MeterProvider

    reader = InMemoryMetricReader()
    new_provider = MeterProvider(metric_readers=[reader])
    new_meter = new_provider.get_meter(obs_mod.INSTRUMENTATION_NAME, otel_mod._version())  # type: ignore[reportPrivateUsage]  # Why: testing utility reads private module state for test-scoped meter setup.

    monkeypatch.setattr(
        otel_mod,
        "_dispatch_duration",
        new_meter.create_histogram("taskq.dispatch.duration", unit="s"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_dispatch_failures",
        new_meter.create_counter("taskq.dispatch.failures", unit="1"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_pool_acquire_duration",
        new_meter.create_histogram("taskq.dispatch.pool_acquire_duration", unit="s"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_worker_queue_claims",
        new_meter.create_counter("taskq.worker.queue_claims", unit="1"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_budgeted_round_duration",
        new_meter.create_histogram("taskq.dispatch.budgeted_round_duration", unit="s"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_budgeted_round_failures",
        new_meter.create_counter("taskq.dispatch.budgeted_round_failures", unit="1"),
    )
    new_meter.create_observable_gauge(
        name="taskq.worker.queue_reserved_slots",
        unit="1",
        callbacks=[otel_mod._observe_worker_queue_reserved_slots],  # type: ignore[reportPrivateUsage]
    )
    new_meter.create_observable_gauge(
        name="taskq.worker.queue_elastic_occupancy",
        unit="1",
        callbacks=[otel_mod._observe_worker_queue_elastic_occupancy],  # type: ignore[reportPrivateUsage]
    )
    monkeypatch.setattr(
        otel_mod,
        "_consumed_messages",
        new_meter.create_counter("messaging.client.consumed.messages", unit="1"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_process_duration",
        new_meter.create_histogram("messaging.process.duration", unit="s"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_published_messages",
        new_meter.create_counter("messaging.client.published.messages", unit="1"),
    )
    monkeypatch.setattr(otel_mod, "get_meter", lambda: new_meter)
    monkeypatch.setattr(obs_mod, "get_meter", lambda: new_meter)

    if extra_instruments:
        for attr, kind in extra_instruments.items():
            if kind == "counter":
                monkeypatch.setattr(otel_mod, attr, new_meter.create_counter(attr, unit="1"))
            elif kind == "histogram":
                monkeypatch.setattr(otel_mod, attr, new_meter.create_histogram(attr, unit="s"))

    return reader


def restore_otel_enabled(saved: bool) -> None:
    """Restore ``obs._otel._otel_enabled`` to a previously saved value."""
    otel_mod._otel_enabled = saved  # type: ignore[reportPrivateUsage]  # Why: testing utility restores private module flag from snapshot.


@pytest.fixture(autouse=True)
def _otel_enabled_guard() -> Generator[None, None, None]:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture; referenced by pytest runner via reflection.
    original = otel_mod._otel_enabled  # type: ignore[reportPrivateUsage]  # Why: testing utility reads private module flag for teardown guard.
    try:
        yield
    finally:
        otel_mod._otel_enabled = original  # type: ignore[reportPrivateUsage]  # Why: testing utility restores private module flag on teardown.


# ── Process-global gauge-cache isolation ─────────────────────────────────
#
# Every observable gauge in obs/_otel.py is fed by a process-global the
# event-loop thread writes and the gauge callbacks read.  Those globals
# are module state, not test state: a test that drives the production
# writers leaves its values behind for every later test in the same
# process, and under pytest-xdist "later in the same process" is whatever
# the load balancer schedules next on that worker.  The prune family is
# the proven polluter: it stamps the batch-size gauges on every batch,
# empty ones included, so one prune-driving test leaves "prune" /
# "archive_expiry" in ``_sweep_batch_size_cache`` forever, and the
# sweep-batch-size cardinality test, which merges its eight production
# names into that cache and asserts strict key-set equality, failed once
# in a full xdist suite exactly that way (reproduced deterministically;
# see tests/test_rt_otel_gauge_cache_test_isolation.py).  The reset below
# restores construction state around every test, the same doctrine the
# suite's other process-global resets follow (_reset_web_admin_caches,
# _otel_enabled_guard, _logging_configured_guard): both ends, so a test
# can neither inherit residue nor leave it.


def reset_otel_gauge_caches() -> None:
    """Reset every process-global in :mod:`taskq.obs._otel` that a gauge
    observer, or a test asserting on one, can read, to construction
    state.

    Rebind, never mutate in place: the gauge caches follow a copy-on-write
    rebind discipline in production precisely because the OTel reader
    thread iterates them, and an in-place ``dict.clear()`` landing while
    any reader's iterator is open is the ``dictionary changed size during
    iteration`` hazard that discipline exists to prevent.  Rebinding is
    also coherent for importers: every reader of these globals reads
    through the module namespace at call time (``worker/health.py`` reads
    ``_otel._sweep_success_monotonic_cache`` / ``_otel._sweep_batch_size_cache``
    that way, the ``_observe_*`` callbacks read the module globals, and
    the tests read ``otel_mod.<attr>``), so no holder of a stale object
    exists to desynchronize.

    Covers the gauge-fed caches (queue depth — including the derived
    per-status, utilization, and pause-state/age families — SSE connections and
    dedicated LISTEN occupancy, stranded jobs, reservation
    slots, keyed-reclaim pending, sweep success/batch-size stamps, the
    leader lease TTL, jobs-by-status, actor backlog and oldest-pending
    age, oldest-due age, scheduled count, running-lease-expired count,
    sweep cadence, heartbeat consecutive failures, disabled schedules, the slot-pool
    occupancy source, the cancel-pending count, the dead-letter depth and
    oldest-episode age, the dead-letter prune-backlog pair, and the wf-progress
    per-(workflow, state) counts) plus the two label-admission sets and
    the cron failure-level ledger, emitter-side process globals the
    cardinality tests were already forced to pin per test because a prior
    test's admissions widen a later test's boundary.  Deliberately not
    reset:
    ``_lazy_counters`` / ``_lazy_histograms`` (memoized per meter
    identity; a stale entry self-replaces on the first call after a meter
    swap, and clearing would undo the memoization under test),
    ``_library_tracer`` / ``_library_meter`` (resolve-once resolvers that
    are safe across provider transitions; tests patch the accessor
    functions, not these values), and ``_otel_enabled`` (restored by
    ``_otel_enabled_guard``).
    """
    otel_mod._queue_depth_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: test isolation seam, the suite's established pattern for module-global caches with no other reset surface.
    otel_mod._worker_queue_capacity_source = None  # pyright: ignore[reportPrivateUsage]  # Why: test isolation seam for per-queue worker capacity gauges.
    otel_mod._sse_connections_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._sse_listen_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._stranded_jobs_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._queue_live_workers_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._reservation_slots_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._run_reservations_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the leader's live-vs-reclaimable hold split is process state a reclaim-driving test must not leave behind.
    otel_mod._keyed_reclaim_pending = 0  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._sweep_success_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._sweep_success_monotonic_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: the monotonic twin ledger maintenance_health reads; cleared with the wall one so no stamp leaks between tests.
    otel_mod._sweep_cadence_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: the per-arm cadence ledger maintenance_health reads; a leak would bend a later test's stall bound.
    otel_mod._sweep_batch_size_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._sweep_batch_size_configured_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._leader_lease_expires_in_seconds_cache = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._jobs_by_status_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._actor_backlog_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._actor_oldest_pending_age_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._oldest_due_age_seconds = 0.0  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._scheduled_count = 0  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._running_lease_expired_count = 0  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._heartbeat_consecutive_failures_count = 0  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._disabled_schedules_count = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - construction state is None (absent until the leader samples).
    otel_mod._failure_disabled_schedules_count = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - construction state is None (absent until the leader samples).
    otel_mod._cron_slots_behind_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the slots-behind gauge's per-actor depth cache is process state a cron-driving test must not leave behind.
    otel_mod._slot_pool_occupancy_source = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._pool_occupancy_sources = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._worker_capacity_source = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._jobs_running_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._actor_oldest_running_age_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.
    otel_mod._queue_depth_by_status_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the queue-depth loop's derived per-status family.
    otel_mod._queue_utilization_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the queue-depth loop's utilization ratios.
    otel_mod._queue_paused_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the queue-depth loop's pause flags.
    otel_mod._queue_paused_age_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the queue-depth loop's pause ages.
    otel_mod._cancel_pending_count = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - construction state is None ("no data point"), not 0 ("an active claim that no cancel is pending").
    otel_mod._dead_letter_depth = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - construction state is None ("no data point"), not 0 ("an active claim that the dead-letter queue is empty").
    otel_mod._dead_letter_oldest_age_seconds = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - None means no open episode has an age, never a fabricated 0 seconds.
    otel_mod._dead_letter_prune_backlog_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the queue-depth loop's prune-backlog state split.
    otel_mod._dead_letter_oldest_prune_eligible_age_seconds = None  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - None means nothing is owed a prune, never a fabricated 0 seconds.
    otel_mod._wf_progress_cache = {}  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above - the wf-progress sampler's per-(workflow, state) counts.
    otel_mod._queue_label_values.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above, the set is iterated only on the emitter thread, so in-place clear is the copy-on-write exemption's exact case.
    otel_mod._cron_actor_label_values.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam and same exemption as above.
    otel_mod._cron_failure_levels.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same seam as above.


@pytest.fixture(autouse=True)
def _otel_gauge_cache_guard() -> Generator[None, None, None]:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture; referenced by pytest runner via reflection.
    """Reset the :mod:`taskq.obs._otel` process-global gauge caches around
    every test, before, so no test inherits a prior test's residue, and
    after, so none is left behind (see :func:`reset_otel_gauge_caches`'s
    section comment for the xdist flake this closes)."""
    reset_otel_gauge_caches()
    try:
        yield
    finally:
        reset_otel_gauge_caches()


def restore_logging_configured(saved: bool) -> None:
    """Restore TaskQ's configured-logging flag to a previously saved value."""
    _restore_logging_configured(saved)


@contextlib.contextmanager
def logging_configured_guard() -> Generator[None, None, None]:
    """Reset structlog/logging global state around the guarded block.

    The sweep runs at both ends: teardown so a test that configured logging
    cannot leak frozen proxies forward, and setup as a backstop so a pin
    created outside the guard's reach (a pytest plugin, a test that restores
    the configuration itself but cannot reach the proxies) can never poison
    the next test either. The suite's autouse ``_logging_configured_guard``
    fixture delegates here, so every test runs inside this guard.

    Delegates the pin sweep and TaskQ's state reset to
    :mod:`taskq.testing.logging` and :mod:`taskq.obs._structlog`; this guard
    additionally restores the root and ``"taskq"`` logger levels it captured.
    """
    original_level = logging.root.level
    taskq_logger = logging.getLogger("taskq")
    original_taskq_level = taskq_logger.level
    _unpin_cached_loggers()
    _reset_logging_state()
    try:
        yield
    finally:
        _unpin_cached_loggers()
        _reset_logging_state()
        logging.root.setLevel(original_level)
        taskq_logger.setLevel(original_taskq_level)


@pytest.fixture(autouse=True)
def _logging_configured_guard() -> Generator[None, None, None]:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture; referenced by pytest runner via reflection.
    """Reset structlog/logging global state around every test.

    Thin delegation to :func:`logging_configured_guard` so the reset/restore
    body is a plain context manager tests can drive directly.
    """
    with logging_configured_guard():
        yield


def collect_metrics(reader: InMemoryMetricReader) -> list[Metric]:
    """Flush the reader and return a flat list of all metrics."""
    md = reader.get_metrics_data()
    if md is None:
        return []
    results: list[Metric] = []
    for rm in md.resource_metrics:
        for sm in rm.scope_metrics:
            results.extend(sm.metrics)
    return results


def histogram_points(reader: InMemoryMetricReader, name: str) -> list[HistogramDataPoint]:
    """Return histogram data points for the metric named *name*."""
    for m in collect_metrics(reader):
        if m.name == name:
            return list(m.data.data_points)  # type: ignore[return-value]  # Why: histogram metric data_points are always HistogramDataPoint instances.
    return []


def counter_value(reader: InMemoryMetricReader, name: str) -> int:
    """Return the summed counter value for the metric named *name*.

    Returns 0 if the metric has not been recorded.
    """
    for m in collect_metrics(reader):
        if m.name == name:
            total = 0
            for p in m.data.data_points:
                if isinstance(p, NumberDataPoint):
                    total += int(p.value)
            return total
    return 0


def counter_data_points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    """Return NumberDataPoint list for the counter named *name*."""
    for m in collect_metrics(reader):
        if m.name == name:
            return [p for p in m.data.data_points if isinstance(p, NumberDataPoint)]
    return []


def attribute_str(value: AttributeValue) -> str:
    """Narrow an OTel attribute value to the ``str`` callers assert on.

    OTel 1.45.0 widened ``AttributeValue`` with ``Sequence[AnyValue]`` and
    ``Mapping[str, AnyValue]`` arms, which are unhashable, so pyright
    (correctly) refuses set-membership on a raw attribute lookup. Every
    value the metric suites mint is a ``str``; this says so at runtime
    too, rather than a comprehension silently dropping a non-string.
    """
    assert isinstance(value, str), value
    return value
