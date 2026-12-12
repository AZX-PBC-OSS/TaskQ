"""Behavioural coverage for :func:`taskq.testing.otel.setup_meter`.

``setup_meter`` rebuilds TaskQ's import-time metric instruments on a test meter
from ``taskq.obs._otel._MODULE_INSTRUMENTS``.  These tests pin both halves of
that contract: the registry describes every module-level instrument exactly
once, and the instruments it binds emit under their canonical metric name with
the canonical unit, description, and bucket boundaries.
"""

import pytest

pytest.importorskip("opentelemetry.sdk")

# Imports follow the importorskip guard above deliberately: the SDK arrives with
# the [otel] extra, and a CI job without it must still collect this module.
from collections import Counter as KindCounter
from collections.abc import Mapping

from opentelemetry.metrics import (
    Counter,
    Histogram,
    ObservableGauge,
    UpDownCounter,
)
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import HistogramDataPoint, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_job_id
from taskq.queue_capacity import QueueCapacityPolicy
from taskq.testing.otel import (
    attribute_str,
    collect_metrics,
    counter_data_points,
    counter_value,
    histogram_points,
    setup_meter,
)
from taskq.worker.cancel import ActiveJobRegistry

pytestmark = [pytest.mark.otel]

_INSTRUMENT_TYPES: Mapping[str, type[object]] = {
    "counter": Counter,
    "histogram": Histogram,
    "up_down_counter": UpDownCounter,
    "observable_gauge": ObservableGauge,
}
_ANY_INSTRUMENT: tuple[type[object], ...] = (
    Counter,
    Histogram,
    UpDownCounter,
    ObservableGauge,
)

_REGISTRY = otel_mod._MODULE_INSTRUMENTS  # pyright: ignore[reportPrivateUsage]  # Why: the registry under test lives in the module it describes.
_InstrumentSpec = otel_mod._InstrumentSpec  # pyright: ignore[reportPrivateUsage]  # Why: the registry's spec type is what these assertions read.


def _synchronous_specs() -> list[tuple[str, _InstrumentSpec]]:
    """Every synchronous module instrument, with the attribute bound to it."""
    bound: list[tuple[str, _InstrumentSpec]] = []
    for spec in _REGISTRY.values():
        if spec.kind in ("counter", "histogram", "up_down_counter"):
            # A synchronous singleton is always bound to a module attribute.
            assert spec.attr is not None, spec.name
            bound.append((spec.attr, spec))
    return bound


def _labels(point: NumberDataPoint) -> dict[str, str]:
    """The point's attributes narrowed to the ``str`` values these gauges emit."""
    return {key: attribute_str(value) for key, value in (point.attributes or {}).items()}


def _record_value(instrument: Counter | Histogram | UpDownCounter, value: int) -> None:
    """Record *value* so the instrument's metric reaches the reader with a distinct reading."""
    if isinstance(instrument, Histogram):
        instrument.record(float(value))
    else:
        instrument.add(value)


def test_registry_covers_every_module_level_instrument() -> None:
    """The registry and the module's live instrument attributes describe each other."""
    assert KindCounter(spec.kind for spec in _REGISTRY.values()) == {
        "counter": 34,
        "histogram": 6,
        "up_down_counter": 1,
        "observable_gauge": 50,
    }
    assert sum(spec.attr is None for spec in _REGISTRY.values()) == 18

    live = {
        attr: value for attr, value in vars(otel_mod).items() if isinstance(value, _ANY_INSTRUMENT)
    }
    registered = {spec.attr: spec for spec in _REGISTRY.values() if spec.attr is not None}

    unregistered = sorted(set(live) - set(registered))
    assert not unregistered, (
        f"module-level instruments missing from _MODULE_INSTRUMENTS: {unregistered}; "
        "register them so setup_meter binds the emissions they receive"
    )
    stale = sorted(set(registered) - set(live))
    assert not stale, f"_MODULE_INSTRUMENTS binds attributes that no longer exist: {stale}"
    mismatched = sorted(
        attr
        for attr, spec in registered.items()
        if not isinstance(live[attr], _INSTRUMENT_TYPES[spec.kind])
    )
    assert not mismatched, f"registered kind does not match the bound instrument for {mismatched}"


def test_registered_gauges_keep_their_callbacks() -> None:
    """Every gauge needs its callback; anonymous ones have no live attribute to inspect."""
    anonymous = [spec for spec in _REGISTRY.values() if spec.attr is None]

    assert anonymous, "the module registers process gauges without a module attribute"
    for spec in anonymous:
        assert spec.kind == "observable_gauge", spec.name
    for spec in _REGISTRY.values():
        if spec.kind == "observable_gauge":
            assert spec.callbacks, spec.name


def test_every_registered_instrument_can_be_recreated_on_a_test_meter() -> None:
    """Each spec carries everything the SDK needs to build its instrument."""
    meter = MeterProvider().get_meter(otel_mod.INSTRUMENTATION_NAME, "0.0.0")

    for spec in _REGISTRY.values():
        instrument = spec.create(meter)
        assert isinstance(instrument, _INSTRUMENT_TYPES[spec.kind]), spec.name


def test_fresh_setup_meter_reports_no_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    """Synchronous instruments emit nothing until recorded; the default gauges idle."""
    assert collect_metrics(setup_meter(monkeypatch)) == []


def test_setup_meter_binds_every_synchronous_instrument_under_its_metric_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each bound module attribute must report under its own canonical metric name.

    Recording a distinct positive value per spec ensures swapping any two
    same-kind instruments fails on the mismatched reading rather than passing
    a set-equality check on metric names alone.
    """
    reader = setup_meter(monkeypatch)
    synchronous = _synchronous_specs()

    for idx, (attr, _spec) in enumerate(synchronous, start=1):
        _record_value(getattr(otel_mod, attr), idx)

    metrics = {metric.name: metric for metric in collect_metrics(reader)}
    assert set(metrics) == {spec.name for _attr, spec in synchronous}

    for idx, (attr, spec) in enumerate(synchronous, start=1):
        points = list(metrics[spec.name].data.data_points)
        assert len(points) == 1, (attr, spec.name)
        point = points[0]
        if spec.kind == "histogram":
            assert isinstance(point, HistogramDataPoint), (attr, spec.name)
            assert point.count == 1, (attr, spec.name)
            assert point.sum == float(idx), (attr, spec.name)
        else:
            assert isinstance(point, NumberDataPoint), (attr, spec.name)
            assert point.value == idx, (attr, spec.name)


def test_setup_meter_recreates_instruments_with_canonical_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = setup_meter(monkeypatch)
    synchronous = _synchronous_specs()
    for idx, (attr, _spec) in enumerate(synchronous, start=1):
        _record_value(getattr(otel_mod, attr), idx)

    metrics = {metric.name: metric for metric in collect_metrics(reader)}
    for _attr, spec in synchronous:
        metric = metrics[spec.name]
        assert (metric.unit, metric.description) == (spec.unit, spec.description), spec.name
        if spec.kind == "histogram":
            points = histogram_points(reader, spec.name)
            assert points[0].explicit_bounds == spec.boundaries, spec.name


def test_setup_meter_captures_reclaim_and_cron_failure_emissions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Counters outside the dispatch paths reach the reader too."""
    reader = setup_meter(monkeypatch)

    otel_mod.record_reclaimed_jobs("actor", "repended")
    otel_mod.record_cron_failure("actor", 2)

    assert counter_value(reader, "taskq.jobs.reclaimed") == 1
    assert counter_value(reader, "taskq.cron.consecutive_failures") == 2


def test_setup_meter_captures_instruments_resolved_at_call_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Call-time instruments resolve on the patched meter, not the import-time one."""
    reader = setup_meter(monkeypatch)

    otel_mod.record_ratelimit_denial("redis")

    assert counter_value(reader, "taskq.ratelimit.denials") == 1


def test_repeated_setup_moves_lazy_instruments_to_the_latest_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = setup_meter(monkeypatch)
    otel_mod.record_ratelimit_denial("redis")
    assert counter_value(first, "taskq.ratelimit.denials") == 1

    second = setup_meter(monkeypatch)
    otel_mod.record_ratelimit_denial("redis")

    assert counter_value(second, "taskq.ratelimit.denials") == 1
    assert counter_value(first, "taskq.ratelimit.denials") == 1


def test_setup_meter_binds_the_worker_capacity_gauges_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = setup_meter(monkeypatch)
    active_jobs = ActiveJobRegistry()
    active_jobs.mark_enqueued(new_job_id(), claim_epoch=1, routing_queue="critical")
    policy = QueueCapacityPolicy.from_values(
        queues=["critical", "default"],
        max_concurrency=6,
        reserved={"critical": 2},
        weights={"critical": 1, "default": 1},
    )
    assert policy is not None

    otel_mod.set_worker_queue_capacity_source(active_jobs, policy)

    reserved: dict[tuple[str, str], int] = {}
    for point in counter_data_points(reader, "taskq.worker.queue_reserved_slots"):
        labels = _labels(point)
        reserved[(labels["queue"], labels["state"])] = point.value
    elastic = {
        _labels(point)["queue"]: point.value
        for point in counter_data_points(reader, "taskq.worker.queue_elastic_occupancy")
    }
    assert reserved == {("critical", "used"): 1, ("critical", "free"): 1}
    assert elastic == {"critical": 0, "default": 0}


def test_setup_meter_leaves_opt_in_gauges_off_the_reader_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A gauge outside :data:`_DEFAULT_OBSERVABLE_GAUGES` needs a request to be bound."""
    reader = setup_meter(monkeypatch)
    otel_mod.update_queue_depth_cache({"default": 3})
    otel_mod.set_worker_capacity_source(ActiveJobRegistry(), 4)

    emitted = {metric.name for metric in collect_metrics(reader)}
    assert emitted.isdisjoint(
        {"taskq.queue.depth", "taskq.worker.active_jobs", "taskq.worker.max_concurrency"}
    )


def test_extra_instruments_binds_process_gauges_by_metric_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = setup_meter(
        monkeypatch,
        extra_instruments=["taskq.worker.active_jobs", "taskq.worker.max_concurrency"],
    )
    otel_mod.set_worker_capacity_source(ActiveJobRegistry(), 4)

    assert [
        point.value for point in counter_data_points(reader, "taskq.worker.max_concurrency")
    ] == [4]
    assert [point.value for point in counter_data_points(reader, "taskq.worker.active_jobs")] == [0]


def test_extra_instruments_binds_an_attribute_bound_gauge_by_metric_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = setup_meter(monkeypatch, extra_instruments={"taskq.queue.depth": "observable_gauge"})

    otel_mod.update_queue_depth_cache({"default": 3})

    points = counter_data_points(reader, "taskq.queue.depth")
    assert [(_labels(point)["queue"], point.value) for point in points] == [("default", 3)]
    metrics = {metric.name: metric for metric in collect_metrics(reader)}
    spec = _REGISTRY["taskq.queue.depth"]
    assert (metrics[spec.name].unit, metrics[spec.name].description) == (
        spec.unit,
        spec.description,
    )


@pytest.mark.parametrize(
    "rejected",
    [
        pytest.param("taskq.queue.depth", id="str"),
        pytest.param(b"taskq.queue.depth", id="bytes"),
    ],
)
def test_setup_meter_rejects_a_bare_metric_name(
    monkeypatch: pytest.MonkeyPatch, rejected: str | bytes
) -> None:
    with pytest.raises(TypeError, match="not a bare"):
        setup_meter(monkeypatch, extra_instruments=rejected)


def test_setup_meter_rejects_a_non_str_metric_name(monkeypatch: pytest.MonkeyPatch) -> None:
    requested = [b"taskq.queue.depth"]

    with pytest.raises(TypeError, match="must be str"):
        setup_meter(monkeypatch, extra_instruments=requested)  # pyright: ignore[reportArgumentType]  # Why: the guard under test rejects the element type the annotation excludes.


@pytest.mark.parametrize(
    ("requested", "message"),
    [
        pytest.param(["taskq.not_a_metric"], "unknown metric name", id="unknown-name"),
        pytest.param(
            ["_dispatch_failures"],
            "pass 'taskq.dispatch.failures' instead of '_dispatch_failures'",
            id="private-attr",
        ),
        pytest.param(
            {"taskq.dispatch.failures": "histogram"}, "registered as a counter", id="kind-mismatch"
        ),
        pytest.param(
            {"taskq.dispatch.failures": None}, "registered as a counter", id="missing-kind"
        ),
    ],
)
def test_setup_meter_rejects_unusable_metric_names(
    monkeypatch: pytest.MonkeyPatch,
    requested: list[str] | dict[str, str] | dict[str, None],
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message):
        setup_meter(monkeypatch, extra_instruments=requested)  # pyright: ignore[reportArgumentType]  # Why: the guard under test rejects the mapping's None kind.


def test_rejected_extra_instruments_leave_every_module_instrument_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bound_attrs = [spec.attr for spec in _REGISTRY.values() if spec.attr is not None]
    before = {attr: getattr(otel_mod, attr) for attr in bound_attrs}
    get_meter_before = otel_mod.get_meter
    public_get_meter_before = obs_mod.get_meter

    # The first name is valid, so nothing may be patched before the second is rejected.
    with pytest.raises(ValueError, match="unknown metric name"):
        setup_meter(monkeypatch, extra_instruments=["taskq.queue.depth", "taskq.not_a_metric"])

    for attr, instrument in before.items():
        assert getattr(otel_mod, attr) is instrument, f"{attr} was patched before validation ran"
    assert otel_mod.get_meter is get_meter_before
    assert obs_mod.get_meter is public_get_meter_before
