# ruff: noqa: S608  # Why: schema is a fixture-derived test identifier, not user input; every value is $-bound.
"""Adversarial review pins for the ``taskq.queue.depth`` gauge's label cardinality.

The job-side instruments bound their ``queue`` label through
``_bounded_queue()`` (``obs/_otel.py:361-371``): the first
``_MAX_QUEUE_LABEL_VALUES`` (100) distinct names keep their own series,
everything past the cap collapses onto the fixed ``_other_`` value - the
~100-values-per-dimension ceiling Azure Monitor's guidance sets, behind
which a subscription's 50k-series cap throttles ingestion of every custom
metric. The gauge is the one instrument that skips the seam:
``_observe_queue_depth`` (``obs/_otel.py:632-634``) yields one
``Observation`` per raw cache key, and the cache is filled by a
leader-side ``GROUP BY queue`` - so label cardinality is however many
distinct queue names exist in ``jobs``, unbounded.

The fix is not the counter-site five-liner: a gauge is observable, not
additive, so each overflow queue must not yield its own ``_other_``
observation. The signal-preserving shape is partition-then-aggregate:
queues inside the cap keep their series; everything past the cap
contributes to one ``_other_`` observation carrying the SUM of the
overflow depths.

These tests drive the real callback through the real SDK reader, with
``_queue_label_values`` reset per test (it is process-global admission
state).
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_job_id
from taskq.testing.otel import collect_metrics
from taskq.worker._leader_shared import (
    _QUERY_QUEUE_DEPTH_BY_STATUS_SQL_TEMPLATE,
    _QUERY_QUEUE_DEPTH_SQL_TEMPLATE,
    _QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE,
)
from taskq.worker._leader_sweeps import _QUERY_ACTOR_BACKLOG_SQL_TEMPLATE

_CAP = otel_mod._MAX_QUEUE_LABEL_VALUES  # pyright: ignore[reportPrivateUsage]  # Why: the test asserts behaviour at the cap; duplicating the constant would let it drift from the thing it guards.
_OVERFLOW = "_other_"


@pytest.fixture
def gauge_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    """Per-test reader for the queue-depth gauge, with fresh admission state."""
    monkeypatch.setattr(otel_mod, "_queue_label_values", set())
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME)
    monkeypatch.setattr(
        otel_mod,
        "_queue_depth_gauge",
        meter.create_observable_gauge(
            "taskq.queue.depth",
            callbacks=[otel_mod._observe_queue_depth],  # pyright: ignore[reportPrivateUsage]  # Why: exercising the production callback is the point of the test.
        ),
    )
    yield reader
    obs_mod.update_queue_depth_cache({})


def _queue_depth_points(reader: InMemoryMetricReader) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == "taskq.queue.depth":
            return list(metric.data.data_points)  # type: ignore[union-attr]  # Why: a gauge's data is always Gauge; the SDK types data as a union.
    return []


def _depths_by_label(points: list[NumberDataPoint]) -> dict[str, int]:
    return {str(dp.attributes["queue"]): int(dp.value) for dp in points if dp.attributes}


def test_queue_depth_gauge_bounds_queue_label_cardinality(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """More distinct queue names than the cap must not produce more than
    cap + 1 series: the first ``cap`` names keep their label, the rest
    collapse onto one ``_other_`` series."""
    depths = {f"tenant-queue-{i}": 1 for i in range(_CAP + 50)}
    obs_mod.update_queue_depth_cache(depths)

    points = _queue_depth_points(gauge_reader)
    labels = {str(dp.attributes["queue"]) for dp in points if dp.attributes}

    assert len(labels) <= _CAP + 1, (
        f"the queue.depth gauge emitted {len(labels)} distinct queue labels "
        f"for {_CAP + 50} queues - it reads the raw cache key and never "
        "passes through _bounded_queue (obs/_otel.py:632-634), unlike its "
        "four job-side siblings. Label cardinality here is the distinct "
        "queue-name count in jobs (a leader-side GROUP BY), i.e. unbounded, "
        "and past Azure Monitor's per-dimension guidance it is the whole "
        "subscription's custom-metric ingestion that gets throttled."
    )
    assert len(points) <= _CAP + 1, (
        f"the gauge callback yielded {len(points)} observations - the "
        "overflow must be ONE aggregated observation, not one per overflow "
        "queue sharing the '_other_' label."
    )


def test_queue_depth_gauge_overflow_series_aggregates_depth(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """The ``_other_`` series must carry the SUM of the overflow queues'
    depths - bounding the cardinality must not drop the signal: the total
    depth reported across all series must equal the true total."""
    in_cap = {f"queue-{i}": 2 for i in range(_CAP)}
    overflow = {f"extra-{i}": 3 for i in range(20)}
    depths = {**in_cap, **overflow}
    obs_mod.update_queue_depth_cache(depths)

    reported = _depths_by_label(_queue_depth_points(gauge_reader))

    assert sum(reported.values()) == sum(depths.values()), (
        f"gauge reported total depth {sum(reported.values())} across "
        f"{len(reported)} series, true total {sum(depths.values())}. "
        "Collapsing overflow queues onto '_other_' must aggregate their "
        "depths (partition-then-aggregate); mapping labels per item either "
        "drops depth or yields duplicate '_other_' observations whose "
        "semantics are SDK-dependent."
    )
    overflow_points = [v for k, v in reported.items() if k == _OVERFLOW]
    assert len(overflow_points) == 1, (
        f"expected exactly one '{_OVERFLOW}' series, found {len(overflow_points)}."
    )


def test_queue_depth_admission_ranks_by_depth_not_name(
    gauge_reader: InMemoryMetricReader,
) -> None:
    """The partition policy: admission must be depth-ranked.

    The fixture is anti-correlated - deep queues named late in the
    alphabet, shallow queues named early - so name-sorted, first-seen and
    depth-ranked partitions all disagree on it. A backing-up queue whose
    name sorts late must not become invisible on a fleet-wide,
    leader-only sample: no other process compensates for a partition
    that hides the deepest queues, and the deepest queues are the ones an
    operator pages on. Under a name-sorted partition the 20 deepest
    (``zz-deep-*``) series would be the ones collapsed into
    ``_other_`` - this test fails against exactly that variant.
    """
    deep = {f"zz-deep-{i:02d}": 10 for i in range(30)}
    shallow = {f"aa-shallow-{i:03d}": 1 for i in range(90)}
    depths = {**deep, **shallow}
    assert len(depths) == 120 > _CAP, "fixture must overflow the cap to partition at all"
    obs_mod.update_queue_depth_cache(depths)

    reported = _depths_by_label(_queue_depth_points(gauge_reader))

    missing_deep = sorted(set(deep) - set(reported))
    assert not missing_deep, (
        f"deepest queues lost their own series under the cap: {missing_deep}. "
        "Admission is not depth-ranked - a name-sorted or first-seen "
        "partition is hiding the queues an operator most needs to see, on "
        "the one sample (leader-only, fleet-wide) no other process "
        "compensates for."
    )
    assert reported[_OVERFLOW] == 20, (
        f"the '{_OVERFLOW}' series must carry the summed depth of the 20 "
        f"shallow overflow queues, got {reported.get(_OVERFLOW)!r}; "
        f"full report: {reported!r}"
    )
    shallow_admitted = sum(1 for k in reported if k.startswith("aa-shallow-"))
    assert shallow_admitted == _CAP - len(deep), (
        f"expected exactly {_CAP - len(deep)} shallow series admitted after "
        f"the deep ones, got {shallow_admitted}"
    )


@pytest.mark.integration
async def test_leader_queue_gauges_attribute_by_effective_queue(
    module_pg_schema: Any, clean_pg_conn: asyncpg.Connection
) -> None:
    """Queue-depth and per-actor backlog gauges use the effective target:
    overrides on their target and assignment-routed rows on the actor's
    current queue, never the recorded placement label."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    now = datetime.now(UTC)
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, max_pending, queue) '
        "VALUES ('route_actor', 1, NULL, 'home_q')"
    )

    async def _insert(
        *,
        actor: str,
        override: str | None,
        assignment_routed: bool,
        status: str,
        scheduled_at: datetime,
    ) -> None:
        await conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, queue_override, assignment_routed,
                    payload, max_attempts, retry_kind, status, scheduled_at
                ) VALUES (
                    $1, $2, 'placed_q', $3, $4, '{{"v": 1}}'::jsonb, 3, 'transient',
                    $5::"{schema}".job_status, $6
                )""",
            new_job_id(),
            actor,
            override,
            assignment_routed,
            status,
            scheduled_at,
        )

    await _insert(
        actor="other_actor",
        override="override_q",
        assignment_routed=False,
        status="pending",
        scheduled_at=now - timedelta(seconds=30),
    )
    await _insert(
        actor="route_actor",
        override=None,
        assignment_routed=True,
        status="pending",
        scheduled_at=now - timedelta(seconds=30),
    )
    await _insert(
        actor="other_actor",
        override="override_q",
        assignment_routed=False,
        status="scheduled",
        scheduled_at=now + timedelta(hours=1),
    )
    await _insert(
        actor="route_actor",
        override=None,
        assignment_routed=True,
        status="scheduled",
        scheduled_at=now + timedelta(hours=1),
    )

    depth = {
        str(row["queue"]): int(row["count"])
        for row in await conn.fetch(_QUERY_QUEUE_DEPTH_SQL_TEMPLATE.format(schema=schema))
    }
    assert depth == {"home_q": 2, "override_q": 2}

    due = {
        str(row["queue"]): int(row["count"])
        for row in await conn.fetch(_QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE.format(schema=schema))
    }
    assert due == {"home_q": 1, "override_q": 1}

    by_status = {
        (str(row["queue"]), str(row["status"])): int(row["count"])
        for row in await conn.fetch(_QUERY_QUEUE_DEPTH_BY_STATUS_SQL_TEMPLATE.format(schema=schema))
    }
    assert by_status == {
        ("home_q", "pending"): 1,
        ("home_q", "scheduled"): 1,
        ("override_q", "pending"): 1,
        ("override_q", "scheduled"): 1,
    }

    actor_backlog = await conn.fetch(_QUERY_ACTOR_BACKLOG_SQL_TEMPLATE.format(schema=schema))
    assert {(str(row["actor"]), str(row["queue"])): int(row["depth"]) for row in actor_backlog} == {
        ("other_actor", "override_q"): 1,
        ("route_actor", "home_q"): 1,
    }
