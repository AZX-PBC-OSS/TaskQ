"""Unit tests for the gauges that make an unserved queue visible:
``taskq.queue.live_workers`` (per-queue live workers, capped like the depth
gauge it is joined with) and the ``reason`` label on ``taskq.jobs.stranded``.
"""

from collections.abc import Iterator

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq.testing.otel import collect_metrics

_CAP = otel_mod._MAX_QUEUE_LABEL_VALUES  # pyright: ignore[reportPrivateUsage]  # Why: the test asserts behaviour at the cap; duplicating the constant would let it drift from the thing it guards.


@pytest.fixture
def gauge_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(
        otel_mod,
        "_queue_live_workers_gauge",
        meter.create_observable_gauge(
            "taskq.queue.live_workers",
            callbacks=[otel_mod._observe_queue_live_workers],  # pyright: ignore[reportPrivateUsage]  # Why: exercising the production callback is the point of the test.
        ),
    )
    monkeypatch.setattr(
        otel_mod,
        "_stranded_jobs_gauge",
        meter.create_observable_gauge(
            "taskq.jobs.stranded",
            callbacks=[otel_mod._observe_stranded_jobs],  # pyright: ignore[reportPrivateUsage]  # Why: as above.
        ),
    )
    yield reader
    obs_mod.update_queue_live_workers_cache({})
    obs_mod.update_stranded_jobs_cache({})


def _points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == name:
            return list(metric.data.data_points)  # type: ignore[union-attr]  # Why: a gauge's data is always Gauge; the SDK types data as a union.
    return []


def test_live_workers_gauge_reports_one_series_per_queue(
    gauge_reader: InMemoryMetricReader,
) -> None:
    obs_mod.update_queue_live_workers_cache({"default": 2, "reports": 1})
    reported = {
        str(dp.attributes["queue"]): int(dp.value)
        for dp in _points(gauge_reader, "taskq.queue.live_workers")
        if dp.attributes
    }
    assert reported == {"default": 2, "reports": 1}


def test_live_workers_gauge_clears_on_an_empty_sample(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A queue that lost its last live worker must vanish from the series -
    that absence is exactly what TaskQQueueUnserved joins against."""
    obs_mod.update_queue_live_workers_cache({"default": 2})
    assert _points(gauge_reader, "taskq.queue.live_workers")
    obs_mod.update_queue_live_workers_cache({})
    assert _points(gauge_reader, "taskq.queue.live_workers") == []


def test_live_workers_gauge_is_capped_like_the_depth_gauge(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """Same partition as taskq.queue.depth: the largest ``cap`` queues keep
    their series, the rest collapse onto one ``_other_`` series carrying
    their sum, so the two gauges share a label vocabulary and a bound."""
    counts = {f"q-{i}": 1 for i in range(_CAP + 30)}
    counts["busy"] = 9
    obs_mod.update_queue_live_workers_cache(counts)

    points = _points(gauge_reader, "taskq.queue.live_workers")
    reported = {str(dp.attributes["queue"]): int(dp.value) for dp in points if dp.attributes}
    assert len(points) == _CAP + 1
    assert reported["busy"] == 9
    assert reported["_other_"] == 31  # cap + 31 queues, cap admitted (busy among them)
    assert sum(reported.values()) == sum(counts.values())


def test_stranded_gauge_description_matches_the_rootless_claim_fence() -> None:
    """The instrument's own description reaches operators through their
    metrics backend; it must not prescribe the retired claim/snooze loop."""
    description = otel_mod._stranded_jobs_gauge._description  # pyright: ignore[reportAttributeAccessIssue]  # Why: the proxy stores the exact production creation argument before a provider is attached.
    assert "no claim fence admits" in description
    assert "may dispatch" not in description


def test_stranded_gauge_carries_the_reason_label(gauge_reader: InMemoryMetricReader) -> None:
    """One series per (actor, reason): the two conditions have different
    remediations, and a per-actor total made the detector look wrong to an
    operator who found the actor_config row present."""
    obs_mod.update_stranded_jobs_cache(
        {
            ("ghost", "no_actor_config"): 3,
            ("routed_nowhere", "unserved_queue"): 2,
        }
    )
    reported = {
        (str(dp.attributes["actor"]), str(dp.attributes["reason"])): int(dp.value)
        for dp in _points(gauge_reader, "taskq.jobs.stranded")
        if dp.attributes
    }
    assert reported == {
        ("ghost", "no_actor_config"): 3,
        ("routed_nowhere", "unserved_queue"): 2,
    }


# ── Queue pause: the hold an operator must be able to see ─────────────
#
# Pause stops claims, so a paused queue's depth only grows. On depth alone
# that is indistinguishable from starvation, and every starved/unserved rule
# fires on a healthy paused queue; these two gauges are the suppression
# term and the forgotten-pause alarm.


@pytest.fixture
def paused_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(
        otel_mod,
        "_queue_paused_gauge",
        meter.create_observable_gauge(
            "taskq.queue.paused",
            callbacks=[otel_mod._observe_queue_paused],  # pyright: ignore[reportPrivateUsage]  # Why: exercising the production callback is the point of the test.
        ),
    )
    monkeypatch.setattr(
        otel_mod,
        "_queue_paused_age_gauge",
        meter.create_observable_gauge(
            "taskq.queue.paused_age_seconds",
            callbacks=[otel_mod._observe_queue_paused_age],  # pyright: ignore[reportPrivateUsage]  # Why: as above.
        ),
    )
    yield reader
    obs_mod.update_queue_paused_cache({})
    obs_mod.update_queue_paused_age_cache({})


def test_paused_gauge_reports_one_series_per_configured_queue(
    paused_reader: InMemoryMetricReader,
) -> None:
    obs_mod.update_queue_paused_cache({"held": 1, "default": 0})
    reported = {
        str(dp.attributes["queue"]): int(dp.value)
        for dp in _points(paused_reader, "taskq.queue.paused")
        if dp.attributes
    }
    assert reported == {"held": 1, "default": 0}


def test_paused_age_is_reported_only_for_paused_queues(
    paused_reader: InMemoryMetricReader,
) -> None:
    """A running queue has no pause age: a 0 series there would read as
    "just paused", the opposite of the truth and useless as an alarm."""
    obs_mod.update_queue_paused_age_cache({"held": 4 * 3600.0})
    reported = {
        str(dp.attributes["queue"]): float(dp.value)
        for dp in _points(paused_reader, "taskq.queue.paused_age_seconds")
        if dp.attributes
    }
    assert reported == {"held": 4 * 3600.0}


def test_paused_gauges_are_capped_like_the_depth_gauge(
    paused_reader: InMemoryMetricReader,
) -> None:
    """Same partition as taskq.queue.depth: the largest ``cap`` queues keep
    their series and the rest collapse onto one summed ``_other_`` series,
    so every queue-keyed gauge shares one label vocabulary and one bound."""
    flags = {f"q-{i}": (1 if i % 2 else 0) for i in range(_CAP + 30)}
    obs_mod.update_queue_paused_cache(flags)
    # The age gauge gets its own over-cap population (every queue paused), since
    # only half of *flags* is paused and the cap assertion needs an overflow.
    ages = {f"q-{i}": float(60 + i) for i in range(_CAP + 30)}
    obs_mod.update_queue_paused_age_cache(ages)

    flag_points = _points(paused_reader, "taskq.queue.paused")
    assert len(flag_points) == _CAP + 1
    assert sum(int(dp.value) for dp in flag_points if dp.attributes) == sum(flags.values()), (
        "the capped partition must preserve the reported total"
    )

    age_points = _points(paused_reader, "taskq.queue.paused_age_seconds")
    assert len(age_points) == _CAP + 1, (
        "the age series must share the pause gauge's cap and one _other_ bucket"
    )
    assert sum(float(dp.value) for dp in age_points if dp.attributes) == pytest.approx(
        sum(ages.values())
    )
