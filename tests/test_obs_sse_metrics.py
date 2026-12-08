"""Unit pins for the SSE connection, rejection, and LISTEN health instruments.

The blind spot audited: 55 open streams and 5 rejections were invisible
in metrics — the cap's only trace was a client-side refusal. Route-level
emissions through the shared slot helpers are pinned in
test_sse_connection_caps.py; this module pins the instruments' own contracts.
"""

from collections.abc import Iterator

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq.obs import (
    record_sse_connection_closed,
    record_sse_connection_opened,
    record_sse_listen_closed,
    record_sse_listen_degraded,
    record_sse_listen_opened,
    record_sse_rejection,
)
from taskq.testing.otel import collect_metrics

_TOPICS = (
    "queues",
    "jobs",
    "workers",
    "history",
    "holds",
    "progress-stream",
    "flow-progress-stream",
    "wf-run-stream",
)
_SURFACES = ("admin", "progress")


@pytest.fixture
def gauge_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(
        otel_mod,
        "_sse_connections_gauge",
        meter.create_observable_gauge(
            "taskq.admin.sse.connections",
            callbacks=[otel_mod._observe_sse_connections],  # pyright: ignore[reportPrivateUsage]  # Why: exercising the production callback is the point of the test.
        ),
    )
    monkeypatch.setattr(
        otel_mod,
        "_sse_listen_gauge",
        meter.create_observable_gauge(
            "taskq.admin.sse.listen_connections",
            callbacks=[otel_mod._observe_sse_listen_connections],  # pyright: ignore[reportPrivateUsage]  # Why: same as above.
        ),
    )
    # The rejections counter is a lazy instrument: resolved on the current
    # meter at call time, so the fixture must swap the module's meter
    # accessor (and clear the per-meter memo) for the isolated reader to
    # see the counts — the meter-swap contract test_obs.py pins.
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(otel_mod, "_lazy_counters", {})
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    # Isolate the process-global levels: tests that acquired slots under
    # foreign family keys (test_sse_connection_caps.py) hold real
    # reservations in this same module state.
    monkeypatch.setattr(otel_mod, "_sse_connections_cache", {})
    monkeypatch.setattr(otel_mod, "_sse_listen_cache", {})
    yield reader


def _points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == name:
            return list(metric.data.data_points)  # type: ignore[union-attr]  # Why: a gauge's data is always Gauge; the SDK types data as a union.
    return []


def test_connections_gauge_levels_by_topic_and_surface(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """One series per (topic, surface): the two surfaces never share a
    series even on a shared topic name."""
    record_sse_connection_opened("admin", "jobs")
    record_sse_connection_opened("admin", "jobs")
    record_sse_connection_opened("progress", "progress-stream")
    reported = {
        (str(dp.attributes["topic"]), str(dp.attributes["surface"])): int(dp.value)
        for dp in _points(gauge_reader, "taskq.admin.sse.connections")
        if dp.attributes
    }
    assert reported == {
        ("jobs", "admin"): 2,
        ("progress-stream", "progress"): 1,
    }


def test_connections_gauge_vanishes_at_zero(gauge_reader: InMemoryMetricReader) -> None:
    """A closed stream's series disappears rather than freezing at its
    last level — the gauge must read held slots, never a stale claim."""
    record_sse_connection_opened("admin", "jobs")
    assert _points(gauge_reader, "taskq.admin.sse.connections")
    record_sse_connection_closed("admin", "jobs")
    assert _points(gauge_reader, "taskq.admin.sse.connections") == []


def test_connections_gauge_clamps_double_close(gauge_reader: InMemoryMetricReader) -> None:
    """A double close is a caller bug and must never drive the level
    negative: the clamp keeps the gauge's floor at 0."""
    record_sse_connection_opened("admin", "jobs")
    record_sse_connection_closed("admin", "jobs")
    record_sse_connection_closed("admin", "jobs")
    assert _points(gauge_reader, "taskq.admin.sse.connections") == []


def test_connections_gauge_is_bounded_by_the_closed_vocabulary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cardinality pin: the cache's key space is the closed enum
    product — 2 surfaces x 8 topics — and a foreign topic string
    collapses onto ``_other_`` rather than minting a series, so any
    connect/close lifetime mints at most 18 series."""
    monkeypatch.setattr(otel_mod, "_sse_connections_cache", {})
    for surface in _SURFACES:
        for topic in _TOPICS:
            record_sse_connection_opened(surface, topic)
    for i in range(500):
        record_sse_connection_opened("admin", f"tenant-topic-{i}")
    from taskq.obs._otel import (
        _sse_connections_cache,  # pyright: ignore[reportPrivateUsage]  # Why: the pin is on the cache's bound.
    )

    assert len(_sse_connections_cache) == len(_TOPICS) * len(_SURFACES) + 1
    assert _sse_connections_cache[("admin", "_other_")] == 500


def test_rejections_counter_labels_topic_and_surface(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """Rejections carry the connection gauge's topic and surface labels."""
    record_sse_rejection("admin", "jobs")
    record_sse_rejection("progress", "progress-stream")
    names = {
        metric.name: list(metric.data.data_points)  # type: ignore[union-attr]
        for metric in collect_metrics(gauge_reader)
    }
    rejections = names.get("taskq.admin.sse.rejections")
    assert rejections is not None
    reported = {
        (str(dp.attributes["topic"]), str(dp.attributes["surface"])): int(dp.value)  # type: ignore[union-attr]  # Why: counter data points are always NumberDataPoint; the SDK types the union.
        for dp in rejections
        if dp.attributes
    }
    assert reported == {
        ("jobs", "admin"): 1,
        ("progress-stream", "progress"): 1,
    }


def test_connections_gauge_includes_holds_flow_and_workflow_run_topics(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """Admin stream topics 'holds', 'flow-progress-stream', and 'wf-run-stream'
    must belong to the closed SSE topic vocabulary rather than collapsing to
    '_other_'."""
    new_topics = ("holds", "flow-progress-stream", "wf-run-stream")
    try:
        for topic in new_topics:
            record_sse_connection_opened("admin", topic)
        reported = {
            (str(dp.attributes["topic"]), str(dp.attributes["surface"])): int(dp.value)
            for dp in _points(gauge_reader, "taskq.admin.sse.connections")
            if dp.attributes
        }
        assert reported == {
            ("holds", "admin"): 1,
            ("flow-progress-stream", "admin"): 1,
            ("wf-run-stream", "admin"): 1,
        }
    finally:
        for topic in new_topics:
            record_sse_connection_closed("admin", topic)


def test_rejections_counter_labels_closed_reason_dimension(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """record_sse_rejection must carry a closed reason dimension
    ('sse_cap', 'listen_cap', 'pool_saturated', defaulting to 'sse_cap') so
    operators can distinguish global SSE saturation from LISTEN/pool exhaustion."""
    record_sse_rejection("admin", "queues")
    record_sse_rejection("admin", "queues", reason="listen_cap")
    record_sse_rejection("admin", "queues", reason="pool_saturated")

    names = {
        metric.name: list(metric.data.data_points)  # type: ignore[union-attr]
        for metric in collect_metrics(gauge_reader)
    }
    rejections = names.get("taskq.admin.sse.rejections")
    assert rejections is not None
    reported = {
        (
            str(dp.attributes["topic"]),
            str(dp.attributes["surface"]),
            str(dp.attributes.get("reason")),
        ): int(dp.value)  # type: ignore[union-attr]
        for dp in rejections
        if dp.attributes
    }
    assert reported == {
        ("queues", "admin", "sse_cap"): 1,
        ("queues", "admin", "listen_cap"): 1,
        ("queues", "admin", "pool_saturated"): 1,
    }


# ── The LISTEN occupancy gauge and its degradation counter ────────────


def test_listen_gauge_levels_by_topic(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """One series per topic for dedicated LISTEN connections held, and the
    series vanishes at zero exactly as the connections gauge does — the
    gauge must read held connections, never a stale claim."""
    record_sse_listen_opened("jobs")
    record_sse_listen_opened("jobs")
    record_sse_listen_opened("flow-progress-stream")
    reported = {
        str(dp.attributes["topic"]): int(dp.value)
        for dp in _points(gauge_reader, "taskq.admin.sse.listen_connections")
        if dp.attributes
    }
    assert reported == {"jobs": 2, "flow-progress-stream": 1}
    record_sse_listen_closed("jobs")
    record_sse_listen_closed("jobs")
    record_sse_listen_closed("flow-progress-stream")
    assert _points(gauge_reader, "taskq.admin.sse.listen_connections") == []


def test_listen_gauge_clamps_double_close(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A double close is a caller bug and must never drive the level
    negative: the shared clamp keeps the gauge's floor at 0."""
    record_sse_listen_opened("jobs")
    record_sse_listen_closed("jobs")
    record_sse_listen_closed("jobs")
    assert _points(gauge_reader, "taskq.admin.sse.listen_connections") == []


def test_listen_gauge_is_bounded_by_the_closed_vocabulary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cardinality pin for the LISTEN gauge: the cache's key space is
    the closed topic vocabulary, and a foreign topic string collapses onto
    ``_other_`` rather than minting a series."""
    monkeypatch.setattr(otel_mod, "_sse_listen_cache", {})
    for topic in _TOPICS:
        record_sse_listen_opened(topic)
    for i in range(500):
        record_sse_listen_opened(f"tenant-topic-{i}")
    from taskq.obs._otel import (
        _sse_listen_cache,  # pyright: ignore[reportPrivateUsage]  # Why: the pin is on the cache's bound.
    )

    assert len(_sse_listen_cache) == len(_TOPICS) + 1
    assert _sse_listen_cache["_other_"] == 500


def test_listen_degradations_counter_labels_topic_and_reason(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """The degradation counter separates the degradation causes
    (listen_cap, pool_saturated, listener_stopped) per topic, and never counts
    a rejection: a degraded stream still serves, so this counter is its only
    trace."""
    record_sse_listen_degraded("jobs", reason="listen_cap")
    record_sse_listen_degraded("flow-progress-stream", reason="pool_saturated")
    record_sse_listen_degraded("flow-progress-stream", reason="listener_stopped")

    names = {
        metric.name: list(metric.data.data_points)  # type: ignore[union-attr]
        for metric in collect_metrics(gauge_reader)
    }
    degradations = names.get("taskq.admin.sse.listen_degradations")
    assert degradations is not None
    reported = {
        (str(dp.attributes["topic"]), str(dp.attributes.get("reason"))): int(dp.value)  # type: ignore[union-attr]
        for dp in degradations
        if dp.attributes
    }
    assert reported == {
        ("jobs", "listen_cap"): 1,
        ("flow-progress-stream", "pool_saturated"): 1,
        ("flow-progress-stream", "listener_stopped"): 1,
    }
    assert "taskq.admin.sse.rejections" not in names or not [
        dp
        for dp in names["taskq.admin.sse.rejections"]  # type: ignore[union-attr]
        if dp.attributes
    ]
