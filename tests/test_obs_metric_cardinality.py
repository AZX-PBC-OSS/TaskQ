"""Identity-like values must never be metric dimensions.

Azure Monitor caps custom metrics at 50,000 active time series per subscription
per region, allows 10 dimension keys per metric, and documents "fewer than 100
valid values" per dimension as the best practice (300 is a grey area; above
that, use custom logs instead). An active time series is any unique
combination of metric name, dimension key and dimension value seen in the past
12 hours.

``worker_id`` is a fresh UUID per worker *process*: on Kubernetes every deploy,
restart and autoscale event mints new values, so a ``worker_id`` dimension adds
time series without bound. The consequence is not a bad chart -- it is
throttled ingestion across every custom metric in the subscription, and Azure
does not backfill what was throttled, so it is not repairable after the fact.
``schedule_id`` is in the same identity class even though the cron counter is
not in the table below (it keeps a bounded ``actor`` dimension instead, pinned
in tests/test_rt_worker_metric_cardinality.py): cron_schedules rows are
runtime-creatable by any client (``create_schedule`` is public API, and every
row mints a fresh UUID), so the value set is not bounded by the code the user
ships.

The assertion is therefore the failure mode itself: recording from several
distinct identities must produce one time series, not one per identity. Worker
and schedule attribution is not lost -- it lives on spans and log lines, where
cardinality is free (``taskq.worker_id`` and ``taskq.cron_schedule_id`` on the
cron-fire span; ``worker_id`` bound via contextvars onto every log line;
``schedule_id`` on the cron fired / cron fire failed lines).
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from opentelemetry.metrics import CallbackOptions
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.constants import queue_partition_bucket_name

#: ``(module attribute, metric name, instrument kind, record one sample for
#: this identity)`` for every instrument whose only dimension was an identity
#: value.
_CASES: list[tuple[str, str, str, Callable[[str], None]]] = [
    (
        "_lock_expires_in_seconds",
        "taskq.lock.expires_in_seconds",
        "histogram",
        lambda ident: obs_mod.record_lock_expires_in_seconds(ident, 30.0),
    ),
    (
        "_heartbeat_misses",
        "taskq.heartbeat.misses",
        "counter",
        obs_mod.record_heartbeat_miss,
    ),
    (
        "_leader_election_attempts",
        "taskq.leader.election_attempts",
        "counter",
        lambda ident: obs_mod.record_election_attempt(ident, won=True),
    ),
    (
        "_leader_election_failures",
        "taskq.leader.election_failures",
        "counter",
        lambda ident: obs_mod.record_election_attempt(ident, won=False),
    ),
    (
        "_cron_lock_contention",
        "taskq.cron.lock_contention",
        "counter",
        obs_mod.record_cron_lock_contention,
    ),
]


def _data_points(reader: InMemoryMetricReader, name: str) -> list[object]:
    data = reader.get_metrics_data()
    assert data is not None
    return [
        point
        for resource_metrics in data.resource_metrics
        for scope_metrics in resource_metrics.scope_metrics
        for metric in scope_metrics.metrics
        if metric.name == name
        for point in metric.data.data_points  # type: ignore[attr-defined]  # Why: every instrument under test is a counter or histogram; both data types expose data_points.
    ]


@pytest.mark.parametrize(
    ("attr", "name", "kind", "record"), _CASES, ids=[case[1] for case in _CASES]
)
def test_distinct_identities_do_not_mint_new_time_series(
    attr: str,
    name: str,
    kind: str,
    record: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-cardinality-test")
    # Every instrument in the table, not just the one under test: some
    # recorders touch more than one (a lost election bumps attempts and
    # failures), and the module-level singletons carry whatever an earlier
    # test left on them.
    for case_attr, case_name, case_kind, _ in _CASES:
        monkeypatch.setattr(
            otel_mod,
            case_attr,
            meter.create_histogram(case_name)
            if case_kind == "histogram"
            else meter.create_counter(case_name),
        )
    otel_mod.set_otel_enabled(True)

    identities = [str(new_uuid()) for _ in range(3)]
    for identity in identities:
        record(identity)

    points = _data_points(reader, name)
    assert len(points) == 1, (
        f"{name} minted {len(points)} time series for {len(identities)} identities; "
        "each restart/deploy would add another"
    )
    attributes = dict(getattr(points[0], "attributes", None) or {})
    assert not set(attributes.values()) & set(identities), (
        f"{name} still carries an identity value as a dimension: {attributes}"
    )


def test_cron_overlap_suppression_counter_labels_only_a_bounded_actor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The per-actor overlap counter carries only the bounded actor label
    (schedule_id and blocking_job_id stay on logs/spans), collapsing past
    the actor cap onto the fixed overflow label."""
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-overlap-cardinality")
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(obs_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    monkeypatch.setattr(otel_mod, "_cron_actor_label_values", set())

    overflow_extra = 5
    actors = [
        f"overlap_actor_{index}"
        for index in range(otel_mod._MAX_ACTOR_LABEL_VALUES + overflow_extra)
    ]
    for actor in actors:
        obs_mod.record_cron_overlap_suppression(actor)

    points = _data_points(reader, "taskq.cron.overlap_suppressions")
    assert len(points) == otel_mod._MAX_ACTOR_LABEL_VALUES + 1, (
        f"the counter minted {len(points)} series for {len(actors)} actors"
    )
    attributes = [dict(getattr(point, "attributes", None) or {}) for point in points]
    assert all(set(attrs) == {"actor"} for attrs in attributes), (
        f"identity-like values leaked into the counter labels: {attributes[:3]}"
    )
    overflow = [
        int(getattr(point, "value", 0))
        for point, attrs in zip(points, attributes, strict=True)
        if attrs["actor"] == otel_mod._ACTOR_LABEL_OVERFLOW
    ]
    assert overflow == [overflow_extra]


def test_cron_overlap_suppression_counter_honors_otel_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-overlap-disabled")
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(obs_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)

    obs_mod.record_cron_overlap_suppression("overlap_actor")

    assert reader.get_metrics_data() is None, (
        "the overlap counter must not be emitted while OTel is disabled"
    )


def test_heartbeat_consecutive_failures_gauge_has_one_series_per_process(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The observable gauge kept a per-``worker_id`` cache and yielded one
    Observation per key - the same explosion, one scrape at a time."""
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    identities = [str(new_uuid()) for _ in range(3)]
    for identity in identities:
        otel_mod.update_heartbeat_consecutive_failures(identity, 3)

    observations = list(otel_mod._observe_heartbeat_consecutive_failures(CallbackOptions()))  # pyright: ignore[reportPrivateUsage]  # Why: the callback is the only way to observe a synchronous gauge without a full SDK scrape.

    assert len(observations) == 1
    attributes = dict(observations[0].attributes or {})
    assert not set(attributes.values()) & set(identities)
    assert observations[0].value == 3


# ── the queue-partition counters ────────────────────────────────────


def test_partition_counters_label_only_the_queue_and_a_fixed_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A partition's identity comes from a caller-controlled fairness key, so
    neither partition counter may carry it: the denial counter's dimensions are
    exactly the (bounded) queue and a fixed reason, and the reconciliation
    counter's are the (bounded) queue and a fixed outcome. The failure this pins
    is one label away: ``partition_digest`` or the bucket name as a dimension
    would mint a time series per tenant on every worker restart."""
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-partition-cardinality")
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)

    otel_mod.record_partition_denial("invoices", "concurrency")
    otel_mod.record_partition_denial("invoices", "key_capacity")
    otel_mod.record_partition_reconciliation("invoices", "shrunk")

    denials = _data_points(reader, "taskq.queue.partition_denials")
    assert {tuple(sorted(dict(p.attributes or {}).items())) for p in denials} == {  # type: ignore[attr-defined]  # Why: every instrument under test is a counter.
        (("queue", "invoices"), ("reason", "concurrency")),
        (("queue", "invoices"), ("reason", "key_capacity")),
    }
    reconciliations = _data_points(reader, "taskq.queue.partition_capacity_reconciliations")
    assert [dict(p.attributes or {}) for p in reconciliations] == [  # type: ignore[attr-defined]
        {"queue": "invoices", "outcome": "shrunk"}
    ]


def test_partition_refund_failures_collapse_the_partition_bucket_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed partition-slot release must not expose its bucket as a label."""
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-partition-refund")
    monkeypatch.setattr(
        otel_mod,
        "_ratelimit_refund_failures",
        meter.create_counter("taskq.ratelimit.refund_failures"),
    )
    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    bucket = queue_partition_bucket_name("invoices", "customer-42")

    otel_mod.record_ratelimit_refund_failure(bucket, "postgres", error_type="ConnectionError")

    points = _data_points(reader, "taskq.ratelimit.refund_failures")
    assert len(points) == 1
    attributes = dict(getattr(points[0], "attributes", None) or {})
    assert attributes == {
        "bucket": otel_mod._BUCKET_LABEL_OVERFLOW,  # pyright: ignore[reportPrivateUsage]  # Why: the fixed overflow value is the privacy boundary under test.
        "backend": "postgres",
        "error_type": "ConnectionError",
    }


# ── the queue-partition gauges ──────────────────────────────────────


def test_partition_gauges_label_queues_only_and_keep_the_true_total_past_the_cap() -> None:
    """The partition gauges are queue-keyed and queue-labelled, exactly like
    the depth gauge: a partition's identity is a caller-controlled fairness
    key, so it is never a dimension, and past the label cap the overflow is
    one summed ``_other_`` observation so the reported total stays exact.

    The failure this pins is one label away: a ``partition`` or ``bucket``
    dimension would mint a time series per tenant on every worker restart, and
    a per-queue ``_other_`` observation would report one queue's value as if
    it were the fleet's.
    """
    cache = {
        f"tenants_q_{index:03d}": obs_mod.QueuePartitionSample(
            active_partitions=index, saturated_partitions=index, held_slots=2 * index
        )
        for index in range(otel_mod._MAX_QUEUE_LABEL_VALUES + 20)  # pyright: ignore[reportPrivateUsage]  # Why: the module's own label cap is the bound under assertion.
    }
    obs_mod.update_queue_partition_cache(cache)
    try:
        observed = {
            "active": list(
                otel_mod._observe_queue_partition_active_count(CallbackOptions())  # pyright: ignore[reportPrivateUsage]  # Why: the gauge callback is the exported projection under test.
            ),
            "saturated": list(
                otel_mod._observe_queue_partition_saturated_count(CallbackOptions())  # pyright: ignore[reportPrivateUsage]
            ),
            "held": list(
                otel_mod._observe_queue_partition_held_slots(CallbackOptions())  # pyright: ignore[reportPrivateUsage]
            ),
        }
    finally:
        obs_mod.update_queue_partition_cache({})

    for name, observations in observed.items():
        labels = [dict(observation.attributes or {}) for observation in observations]
        assert all(set(label) == {"queue"} for label in labels), (
            f"{name} gained a dimension beyond the queue: {labels[:3]}"
        )
        assert len(observations) == otel_mod._MAX_QUEUE_LABEL_VALUES + 1, (  # pyright: ignore[reportPrivateUsage]
            f"{name} minted {len(observations)} series for {len(cache)} queues"
        )
        overflow = [
            observation.value
            for observation in observations
            if dict(observation.attributes or {})["queue"] == otel_mod._QUEUE_LABEL_OVERFLOW  # pyright: ignore[reportPrivateUsage]
        ]
        assert overflow == [sum(range(20)) * (2 if name == "held" else 1)], (
            f"{name}'s overflow series must carry the summed value of every collapsed "
            f"queue; got {overflow!r}"
        )
    assert sum(o.value for o in observed["held"]) == sum(
        sample.held_slots for sample in cache.values()
    ), "the reported partition slot total must equal the fleet's, cap or not"
