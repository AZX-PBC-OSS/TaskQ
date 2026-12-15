"""Exercise partition observability against real PostgreSQL state.

Production claim and admission writes feed the bounded leader sampler. These
tests cover complete cross-batch publication, failure clearing, loop wiring,
cardinality exclusion, shrink semantics, and the queries' index contracts.
Metric labels and demotion clearing have their owning test modules.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
from collections.abc import AsyncGenerator, Callable, Iterator
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest
import structlog.testing

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
import taskq.worker._leader_shared as leader_shared
from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.constants import normalize_fairness_key, queue_partition_bucket_name
from taskq.obs import QueuePartitionSample
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.testing.assertions import wait_for_condition
from taskq.testing.otel import counter_data_points, histogram_points, setup_meter
from taskq.worker._leader_shared import (  # pyright: ignore[reportPrivateUsage]  # Why: the sampler's statements and context are the behaviour under test.
    _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE,
    _QUERY_RESERVATION_SLOTS_SQL_TEMPLATE,
    SweepContext,
)
from taskq.worker._leader_sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: the sampler loop and its batching read are the behaviour under test.
    _queue_partition_gauges_loop,
    _queue_partition_load_sample,
)
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.deps import LeaderFlag
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.queue_caps import refresh_subscribed_queue_caps
from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode
from tests._dispatch_admission import QueueObservingHandler, dispatch_claimed_row
from tests._dispatch_explain import plan_nodes, plan_tree
from tests._fleet import Fleet, Pod, fleet_actor_config, open_fleet
from tests._leader_stub_deps import stub_deps

pytestmark = pytest.mark.integration

_QUEUE = "partition_observed_q"
_ACTOR = "partition_observed_actor"
_LEASE = timedelta(seconds=30)


def _partition_bucket(queue: str, key: str) -> str:
    """The bucket name the admission path mints for one partition."""
    return queue_partition_bucket_name(queue, normalize_fairness_key(key))


async def _configure_partitioned_queue(fleet: Fleet, queue: str, *, budget: int | None) -> None:
    """Store the queue row the operator's own commands write."""
    pod = fleet.pod("pod-1")
    async with pod.deps.worker_pool.acquire() as conn:
        await set_queue_mode(conn, queue, "round_robin", schema=fleet.schema)
        await set_queue_max_concurrent_per_key(conn, queue, budget, schema=fleet.schema)


async def _publish_admission_policy(fleet: Fleet, registry: RateLimitRegistry, queue: str) -> None:
    """The worker's real config refresh: stored row to registry policy.

    The same producer the worker's queue-control wake calls, so the admission
    term the dispatch derives below is the one production derives.
    """
    await refresh_subscribed_queue_caps(
        fleet.pod("pod-1").deps.worker_pool,
        registry,
        [queue],
        lease=_LEASE,
        schema=fleet.schema,
        acquire_timeout=10.0,
    )


def _sweep_context(fleet: Fleet) -> SweepContext:
    pod = fleet.pod("pod-1")
    return SweepContext(
        deps=pod.deps,
        backend=pod.backend,
        clock=SystemClock(),
        worker_id=pod.worker_id,
    )


async def _sample_partition_load(fleet: Fleet) -> dict[str, QueuePartitionSample]:
    """One sampler pass over the fleet's real schema."""
    ctx = _sweep_context(fleet)
    sql = _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE.format(schema=fleet.schema)
    samples = await _queue_partition_load_sample(ctx, sql)
    assert samples is not None, "a direct read has no shutdown or demotion to interrupt it"
    return samples


async def _execute_claimed(
    fleet: Fleet,
    pod: Pod,
    job: Any,
    handler: QueueObservingHandler,
    registry: RateLimitRegistry,
) -> Any:
    return await dispatch_claimed_row(
        backend=pod.backend,
        deps=pod.deps,
        job=job,
        worker_id=pod.worker_id,
        actor_name=_ACTOR,
        actor_queue=_QUEUE,
        handler=handler,
        registry=registry,
        clock=SystemClock(),
        actor_config=fleet_actor_config(),
    )


async def _seed_held_partition_slot(
    fleet: Fleet,
    bucket: str,
    *,
    slot_index: int,
    holder: Any,
    expired: bool = False,
) -> None:
    """One held partition slot row, the shape admission materialises.

    Written directly because these tests drive the READ of that population;
    the write half is proven end to end by the production admission path in
    the first test below.
    """
    lease = "- interval '1 second'" if expired else "+ interval '10 minutes'"
    await fleet.fetch(
        'INSERT INTO "{schema}".reservation_slots '  # noqa: S608  # Why: the schema is the fleet fixture's own generated identifier; every value is bound.
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
        "lease_expires_at, keyed) VALUES ($1, $2, gen_random_uuid(), $3, "
        f"clock_timestamp() - interval '1 minute', clock_timestamp() {lease}, true)",
        bucket,
        slot_index,
        holder,
    )


# ── the real producer of partition state, and the report of it ────────


async def test_the_sampler_reports_load_written_by_the_production_claim_and_admission(
    pg_dsn: str,
) -> None:
    """A held tenant partition - claimed by the real claim round, admitted by
    the real ``dispatch_one_job`` - is reported queue-only, and the released
    population is reported as empty rather than as a frozen count."""
    schema = f"part_observed_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn, schema=schema, pods=("pod-1",), actors=((_ACTOR, _QUEUE),)
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _configure_partitioned_queue(fleet, _QUEUE, budget=1)
        registry = RateLimitRegistry()
        await _publish_admission_policy(fleet, registry, _QUEUE)

        (noisy_id,) = await fleet.enqueue(
            1, actor=_ACTOR, queue=_QUEUE, fairness_key="tenant_noisy"
        )
        (healthy_id,) = await fleet.enqueue(
            1, actor=_ACTOR, queue=_QUEUE, fairness_key="tenant_healthy"
        )
        claimed = {job.id: job for job in await pod.claim([_QUEUE], 10)}
        assert set(claimed) == {noisy_id, healthy_id}, (
            "both partitions are under budget on their first claim, so both rows must be claimable"
        )

        handler = QueueObservingHandler(hold_job_id=noisy_id)
        holder = asyncio.create_task(
            _execute_claimed(fleet, pod, claimed[noisy_id], handler, registry)
        )
        try:
            await asyncio.wait_for(handler.holding.wait(), timeout=15.0)
            assert (
                await _execute_claimed(fleet, pod, claimed[healthy_id], handler, registry)
                == "succeeded"
            ), "the healthy tenant must complete while its neighbour holds"
            # A user-declared keyed bucket held in the same schema: the
            # slots_used statement must keep reporting it, so the exclusion
            # below is an exclusion and not an empty read.
            keyed = ConcurrencyReservation(
                name=f"{_QUEUE}_user_slots", slots=2, lease=_LEASE, schema=fleet.schema, keyed=True
            )
            registry.register(keyed)
            await keyed.ensure_slots(pod.deps.worker_pool)
            keyed_slot = await keyed.acquire(noisy_id, pod.worker_id, pod.deps.worker_pool)
            try:
                samples = await _sample_partition_load(fleet)
                assert samples == {
                    _QUEUE: QueuePartitionSample(
                        active_partitions=1, saturated_partitions=1, held_slots=1
                    )
                }, (
                    "the report must describe the partitions holding slots right now: "
                    "one busy tenant partition at the queue's one-slot budget, and the "
                    "healthy tenant's empty partition absent - got "
                    f"{samples!r}"
                )

                async with pod.deps.worker_pool.acquire() as conn:
                    rows = await conn.fetch(
                        _QUERY_RESERVATION_SLOTS_SQL_TEMPLATE.format(schema=fleet.schema)
                    )
                held_by_bucket = {str(row["bucket_name"]): int(row["count"]) for row in rows}
                assert held_by_bucket == {keyed.name: 1}, (
                    "taskq.reservation.slots_used must report the user's keyed bucket "
                    "and never a tenant-partition bucket (held partitions exist in "
                    f"this schema); it reported {held_by_bucket!r}"
                )
            finally:
                await keyed.release(keyed_slot, pod.worker_id, pod.deps.worker_pool)
        finally:
            handler.release.set()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(holder, timeout=15.0)

        assert await _sample_partition_load(fleet) == {}, (
            "an idle partition holds nothing, so the queue must drop out of the "
            "report instead of freezing at its last busy count"
        )


# ── bounded passes ───────────────────────────────────────────────────


async def test_a_pass_covers_every_queue_whole_across_keyset_batches(pg_dsn: str) -> None:
    """With one queue per batch, a pass still reports every queue with its
    partitions counted whole - including a queue whose partitions span the
    batch's own buckets."""
    schema = f"part_batches_{new_base62()}".lower()
    queue_a = f"{_QUEUE}_a"
    queue_b = f"{_QUEUE}_b"
    queue_c = f"{_QUEUE}_c"
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, queue_a),),
        settings_overrides={"TASKQ_EVENT_WRITER_BATCH_SIZE": "1"},
    ) as fleet:
        await _configure_partitioned_queue(fleet, queue_a, budget=2)
        await _configure_partitioned_queue(fleet, queue_b, budget=None)
        await _configure_partitioned_queue(fleet, queue_c, budget=5)
        holder = new_uuid()

        # queue_a: two partitions at the budget, plus one expired lease that
        # is acquirable capacity and must not count as load.
        for key in ("tenant_one", "tenant_two", "tenant_stale"):
            await _seed_held_partition_slot(
                fleet,
                _partition_bucket(queue_a, key),
                slot_index=0,
                holder=holder,
                expired=key == "tenant_stale",
            )
            await _seed_held_partition_slot(
                fleet,
                _partition_bucket(queue_a, key),
                slot_index=1,
                holder=holder,
                expired=key == "tenant_stale",
            )
        # queue_b carries no budget, so nothing it holds is saturated; the
        # leading underscore sorts it between _a and _c.
        await _seed_held_partition_slot(
            fleet, _partition_bucket(queue_b, "tenant_one"), slot_index=0, holder=holder
        )
        for slot_index in range(2):
            await _seed_held_partition_slot(
                fleet,
                _partition_bucket(queue_c, "tenant_one"),
                slot_index=slot_index,
                holder=holder,
            )

        samples = await _sample_partition_load(fleet)

        assert samples == {
            queue_a: QueuePartitionSample(
                active_partitions=2, saturated_partitions=2, held_slots=4
            ),
            queue_b: QueuePartitionSample(
                active_partitions=1, saturated_partitions=0, held_slots=1
            ),
            queue_c: QueuePartitionSample(
                active_partitions=1, saturated_partitions=0, held_slots=2
            ),
        }, "a batched pass reported a partial or missing queue"


async def test_bucket_keyset_batches_bound_the_partitions_read_per_statement(
    pg_dsn: str,
) -> None:
    """One queue with three partitions at one partition per batch takes three
    bounded reads plus the empty terminator, never one whole-queue aggregate."""
    schema = f"part_bucket_batches_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides={"TASKQ_EVENT_WRITER_BATCH_SIZE": "1"},
    ) as fleet:
        await _configure_partitioned_queue(fleet, _QUEUE, budget=3)
        holder = new_uuid()
        for key in ("tenant_one", "tenant_two", "tenant_three"):
            await _seed_held_partition_slot(
                fleet, _partition_bucket(_QUEUE, key), slot_index=0, holder=holder
            )

        pool = _CheckoutCountingPool(fleet.pod("pod-1").deps.worker_pool)
        ctx = _leading_loop_context(fleet, pool)
        sql = _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE.format(schema=fleet.schema)
        samples = await _queue_partition_load_sample(ctx, sql)

        assert samples == {
            _QUEUE: QueuePartitionSample(active_partitions=3, saturated_partitions=0, held_slots=3)
        }
        assert pool.checkouts == 4, (
            "three partitions at one per batch must cost three bounded reads plus "
            f"the empty terminator; the pass used {pool.checkouts} checkouts"
        )


async def test_each_batch_refreshes_liveness_during_a_long_pass(pg_dsn: str) -> None:
    """Progress between batches must prevent a long pass reading as a stall."""
    schema = f"part_liveness_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides={"TASKQ_EVENT_WRITER_BATCH_SIZE": "1"},
    ) as fleet:
        await _configure_partitioned_queue(fleet, _QUEUE, budget=1)
        for key in ("tenant_one", "tenant_two", "tenant_three"):
            await _seed_held_partition_slot(
                fleet, _partition_bucket(_QUEUE, key), slot_index=0, holder=new_uuid()
            )

        now = [0.0]

        def advance_clock() -> None:
            now[0] += 40.0

        liveness = LoopLiveness(clock=lambda: now[0])
        pool = _CheckoutCountingPool(fleet.pod("pod-1").deps.worker_pool, on_acquire=advance_clock)
        ctx = _leading_loop_context(fleet, pool, liveness=liveness)
        liveness.tick("leader.queue_partitions", period=15.0)
        sql = _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE.format(schema=fleet.schema)

        samples = await _queue_partition_load_sample(ctx, sql)

        assert samples is not None
        assert samples[_QUEUE].active_partitions == 3
        assert pool.checkouts == 4
        assert liveness.stale() == [], (
            "four batches spanning 160 seconds must tick as they progress, not "
            "age out the default 75-second liveness budget"
        )


async def test_shutdown_stops_a_multi_batch_pass_without_publishing(pg_dsn: str) -> None:
    """Shutdown after one batch stops the next read and publishes no partial queue."""
    schema = f"part_shutdown_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides={"TASKQ_EVENT_WRITER_BATCH_SIZE": "1"},
    ) as fleet:
        await _configure_partitioned_queue(fleet, _QUEUE, budget=1)
        for key in ("tenant_one", "tenant_two", "tenant_three"):
            await _seed_held_partition_slot(
                fleet, _partition_bucket(_QUEUE, key), slot_index=0, holder=new_uuid()
            )

        shutdown = asyncio.Event()
        pool = _CheckoutCountingPool(fleet.pod("pod-1").deps.worker_pool, on_acquire=shutdown.set)
        ctx = _leading_loop_context(fleet, pool)
        obs_mod.clear_queue_partition_cache()

        await asyncio.wait_for(_queue_partition_gauges_loop(ctx, shutdown), timeout=10.0)

        assert pool.checkouts == 1, "shutdown must stop the pass before its second batch"
        assert otel_mod._queue_partition_cache == {}  # pyright: ignore[reportPrivateUsage]  # Why: an interrupted pass must not publish its first row as a whole queue.


async def test_draining_surplus_does_not_mark_a_partition_saturated(pg_dsn: str) -> None:
    """After a shrink, only live rows below the new cap suppress claims.

    The total held count still includes the winding-down surplus, but that
    surplus must not make the partition look saturated to the claim damper.
    """
    schema = f"part_surplus_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn, schema=schema, pods=("pod-1",), actors=((_ACTOR, _QUEUE),)
    ) as fleet:
        await _configure_partitioned_queue(fleet, _QUEUE, budget=3)
        bucket = _partition_bucket(_QUEUE, "tenant_one")
        holder = new_uuid()
        for slot_index in range(3):
            await _seed_held_partition_slot(
                fleet,
                bucket,
                slot_index=slot_index,
                holder=holder,
                expired=slot_index == 0,
            )
        await _configure_partitioned_queue(fleet, _QUEUE, budget=1)
        await fleet.fetch(
            'UPDATE "{schema}".reservation_slots SET draining = true '
            "WHERE bucket_name = $1 AND slot_index >= 1",
            bucket,
        )

        samples = await _sample_partition_load(fleet)

        assert samples == {
            _QUEUE: QueuePartitionSample(active_partitions=1, saturated_partitions=0, held_slots=2)
        }, "live draining surplus is held work, not in-cap occupancy"


# ── the failure path ─────────────────────────────────────────────────


class _CheckoutCountingPool:
    """A pool that counts checkouts and can advance a test at each one."""

    def __init__(self, pool: asyncpg.Pool, *, on_acquire: Callable[[], None] | None = None) -> None:
        self._pool = pool
        self._on_acquire = on_acquire
        self.checkouts = 0

    @contextlib.asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's forwarded driver kwarg.
    ) -> AsyncGenerator[Any, None]:
        self.checkouts += 1
        if self._on_acquire is not None:
            self._on_acquire()
        async with self._pool.acquire(timeout=timeout) as conn:
            yield conn


class _BatchFailingPool:
    """A pool whose second checkout fails, standing in for a batch that dies.

    The pass is bounded in batches, so the failure this doubles is the real
    one: the first batch commits, the store then refuses the second.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.checkouts = 0

    @contextlib.asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's forwarded driver kwarg, the shape the sampler calls.
    ) -> AsyncGenerator[Any, None]:
        self.checkouts += 1
        if self.checkouts > 1:
            raise asyncpg.PostgresConnectionError("connection lost mid-pass")
        async with self._pool.acquire(timeout=timeout) as conn:
            yield conn


def _leading_loop_context(
    fleet: Fleet, pool: Any, *, liveness: LoopLiveness | None = None
) -> SweepContext:
    """The sampler loop's context for a process that holds the leader role."""
    flag = LeaderFlag()
    flag.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=liveness or LoopLiveness(),
            is_leader=flag,
            settings=fleet.settings,
            dispatcher_pool=pool,
        )
    )
    return SweepContext(
        deps=deps,
        backend=SimpleNamespace(),
        clock=SystemClock(),
        worker_id=new_uuid(),
    )


async def test_a_batch_failure_publishes_nothing_and_clears_the_stale_sample(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pass that dies after its first batch must leave the gauges ABSENT.

    The stale sample below is the state an operator would otherwise read as
    "this is what the queue holds": keeping it, or publishing the queues the
    failed pass did reach, would each report a population this process never
    finished reading.
    """
    reader = setup_meter(monkeypatch)
    monkeypatch.setattr(
        leader_shared,
        "_sweep_duration_hist",
        otel_mod.get_meter().create_histogram(
            "taskq.maintenance_leader.sweep_duration_ms", unit="ms"
        ),
    )
    schema = f"part_fail_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides={"TASKQ_EVENT_WRITER_BATCH_SIZE": "1"},
    ) as fleet:
        pod = fleet.pod("pod-1")
        holder = new_uuid()
        for queue in (f"{_QUEUE}_a", f"{_QUEUE}_b"):
            await _configure_partitioned_queue(fleet, queue, budget=2)
            await _seed_held_partition_slot(
                fleet, _partition_bucket(queue, "tenant_one"), slot_index=0, holder=holder
            )

        stale = {f"{_QUEUE}_a": QueuePartitionSample(1, 0, 1)}
        obs_mod.update_queue_partition_cache(stale)
        shutdown = asyncio.Event()
        ctx = _leading_loop_context(fleet, _BatchFailingPool(pod.deps.worker_pool))
        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(_queue_partition_gauges_loop(ctx, shutdown))
            try:
                await wait_for_condition(
                    lambda: any(
                        event.get("event") == "queue-partitions-sampling-failed"
                        for event in captured
                    ),
                    description="the sampler must report the batch that failed",
                )
            finally:
                shutdown.set()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(task, timeout=10.0)

    assert otel_mod._queue_partition_cache == {}  # pyright: ignore[reportPrivateUsage]  # Why: the cache is exactly what the observable gauges read; emptiness is the asserted contract.
    failure = next(e for e in captured if e.get("event") == "queue-partitions-sampling-failed")
    assert failure["kind"] == "queue_partitions_sampling_failed"
    assert failure["log_level"] == "warning"
    timeouts = {
        str(dict(point.attributes or {}).get("sweep_name")): point.value
        for point in counter_data_points(reader, "taskq.maintenance_leader.sweep_timeouts")
    }
    assert timeouts.get("queue_partitions") == 1, (
        "a sampler read that did not complete must be counted on the sweep-timeout "
        f"counter an operator alerts on; got {timeouts!r}"
    )
    durations = {
        str(dict(point.attributes or {}).get("sweep_name")): point
        for point in histogram_points(reader, "taskq.maintenance_leader.sweep_duration_ms")
    }
    assert durations["queue_partitions"].count == 1, (
        "the failed pass must emit its duration from the failure path too"
    )


# ── the loop that publishes a pass ──────────────────────────────────


async def test_the_leader_loop_publishes_the_pass_it_read(pg_dsn: str) -> None:
    """``MaintenanceLeader.run`` is the production owner of the partition gauge
    loop: starting the real leader against PostgreSQL elects it, runs the
    registered ``leader.queue_partitions`` task, and publishes the live load."""
    schema = f"part_loop_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides={"TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0"},
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _configure_partitioned_queue(fleet, _QUEUE, budget=3)
        await _seed_held_partition_slot(
            fleet, _partition_bucket(_QUEUE, "tenant_one"), slot_index=0, holder=new_uuid()
        )
        obs_mod.clear_queue_partition_cache()
        shutdown = asyncio.Event()
        leader = MaintenanceLeader(pod.deps, pod.worker_id, pod.backend, clock=SystemClock())
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await wait_for_condition(
                lambda: otel_mod._queue_partition_cache != {},  # pyright: ignore[reportPrivateUsage]  # Why: the cache is exactly what the observable gauges read; publication is the asserted contract.
                description="MaintenanceLeader.run must publish the pass it read",
            )
            assert otel_mod._queue_partition_cache == {  # pyright: ignore[reportPrivateUsage]
                _QUEUE: QueuePartitionSample(
                    active_partitions=1, saturated_partitions=0, held_slots=1
                )
            }, "the leader published something other than the queue's live partition load"
        finally:
            shutdown.set()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(task, timeout=10.0)
            obs_mod.clear_queue_partition_cache()


# ── the plan the bounded reads ride ─────────────────────────────────


_PLAN_QUEUES = 120
_PLAN_TENANTS_PER_QUEUE = 50
_PARTITION_HELD_INDEX = "reservation_slots_partition_held_idx"
_NON_PARTITION_INDEX = "reservation_slots_non_partition_idx"


async def _seed_plan_corpus(
    fleet: Fleet, *, queue_prefix: str = "plan_q", queue_count: int = _PLAN_QUEUES
) -> None:
    """A partition-heavy slot table: the population both reads must not scan.

    More partitions than one batch covers, so the batch's bucket walk has to
    stop after ``event_writer_batch_size`` of them, and enough tenants per
    queue that walking the index cannot be dearer than sorting the whole population.
    """
    queue_names = [f"{queue_prefix}{queue:03d}" for queue in range(queue_count)]
    await fleet.fetch(
        'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '
        "SELECT q, 'round_robin', 2 FROM unnest($1::text[]) AS q "
        "ON CONFLICT (name) DO NOTHING",
        queue_names,
    )
    partition_buckets = [
        queue_partition_bucket_name(queue_name, normalize_fairness_key(f"tenant_{tenant:03d}"))
        for queue_name in queue_names
        for tenant in range(_PLAN_TENANTS_PER_QUEUE)
    ]
    await fleet.fetch(
        'INSERT INTO "{schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
        "lease_expires_at, keyed) "
        "SELECT b, 0, gen_random_uuid(), gen_random_uuid(), clock_timestamp(), "
        "clock_timestamp() + interval '10 minutes', true "
        "FROM unnest($1::text[]) AS b",
        partition_buckets,
    )
    if queue_prefix == "plan_q":
        # The declared population the same table holds: queue-cap buckets (free
        # slots) and one held user keyed bucket, so the summary read below has both
        # rows to report and a reason not to walk the partition namespace.
        await fleet.fetch(
            'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            "lease_expires_at, keyed) "
            "SELECT 'taskq:global:queue:plan_q' || g::text, s, NULL, NULL, NULL, NULL, true "
            "FROM generate_series(0, $1::int - 1) AS g, generate_series(0, 3) AS s",
            queue_count,
        )
        await fleet.fetch(
            'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            "lease_expires_at, keyed) VALUES ('plan_user_budget', 0, "
            "gen_random_uuid(), gen_random_uuid(), clock_timestamp(), "
            "clock_timestamp() + interval '10 minutes', true)"
        )
    await fleet.fetch('ANALYZE "{schema}".queues')
    await fleet.fetch('ANALYZE "{schema}".reservation_slots')


async def _explain_plan(conn: asyncpg.Connection, sql: str, *args: object) -> dict[str, Any]:
    """The root plan node of ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` for *sql*."""
    rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *args)
    raw = rows[0]["QUERY PLAN"]
    document: Any = json.loads(raw) if isinstance(raw, str) else raw
    return dict(document[0]["Plan"])


def _index_names(plan: dict[str, Any]) -> Iterator[str]:
    for node in plan_tree(plan):
        name = node.get("Index Name")
        if isinstance(name, str):
            yield name


def _seq_scanned_relations(plan: dict[str, Any]) -> set[str]:
    return {
        str(node["Relation Name"])
        for node in plan_tree(plan)
        if node.get("Node Type") == "Seq Scan" and "Relation Name" in node
    }


def _relation_scan_stats(plan: dict[str, Any], relation: str) -> tuple[float, float, int]:
    """Return ``(examined_rows, rows_removed, buffers)`` across nodes scanning *relation*.

    Uses ``plan_nodes`` so PostgreSQL's fractional per-loop ``Actual Rows``
    averages are multiplied before rounding rather than truncated to integers,
    while retaining index-recheck removals and shared buffer counts locally.
    """
    examined = 0.0
    removed = 0.0
    buffers = 0
    for work, raw_node in zip(plan_nodes(plan), plan_tree(plan), strict=True):
        if work.relation != relation:
            continue
        actual_rows = work.rows * work.loops
        node_removed = (
            work.rows_removed + float(raw_node.get("Rows Removed by Index Recheck", 0) or 0)
        ) * work.loops
        examined += actual_rows + node_removed
        removed += node_removed
        buffers += int(raw_node.get("Shared Hit Blocks", 0) or 0) + int(
            raw_node.get("Shared Read Blocks", 0) or 0
        )
    return examined, removed, buffers


def test_relation_scan_stats_preserves_fractional_per_loop_averages() -> None:
    """Fractional per-loop Actual Rows averages must not truncate before
    multiplying by Actual Loops."""
    plan = {
        "Node Type": "Nested Loop",
        "Plans": [
            {
                "Node Type": "Index Scan",
                "Relation Name": "reservation_slots",
                "Actual Rows": 1.36,
                "Actual Loops": 100,
                "Rows Removed by Filter": 0.25,
                "Rows Removed by Index Recheck": 0.15,
                "Shared Hit Blocks": 120,
                "Shared Read Blocks": 4,
            },
            {
                "Node Type": "Index Scan",
                "Relation Name": "queues",
                "Actual Rows": 5.0,
                "Actual Loops": 1,
                "Shared Hit Blocks": 99,
            },
        ],
    }

    examined, removed, buffers = _relation_scan_stats(plan, "reservation_slots")

    assert math.isclose(examined, 176.0)
    assert math.isclose(removed, 40.0)
    assert buffers == 124

    exact_rows_plan = {
        "Node Type": "Index Scan",
        "Relation Name": "reservation_slots",
        "Actual Rows": 1.36,
        "Actual Loops": 100,
        "Shared Hit Blocks": 10,
    }
    rows_only, rows_removed, rows_buffers = _relation_scan_stats(
        exact_rows_plan, "reservation_slots"
    )
    assert math.isclose(rows_only, 136.0)
    assert rows_removed == 0.0
    assert rows_buffers == 10


async def test_the_batch_walk_is_index_served_and_the_slot_summary_is_index_eligible(
    pg_dsn: str,
) -> None:
    """Pin both queries to their partial-index contracts and bounded batch cost.

    A batch must walk ``reservation_slots_partition_held_idx`` via bounded
    index seeks (recursive loose-index cursor plus per-bucket equality
    aggregates, never a Seq Scan or full-range Bitmap/Sort). Seeking to a deep
    cursor (in both custom and generic plan modes, and after doubling the
    skipped prefix) must examine only the batch window's rows and buffers,
    independent of total namespace size. With sequential scans disabled, the
    summary must be eligible for ``reservation_slots_non_partition_idx``.
    """
    schema = f"part_plan_{new_base62()}".lower()
    batch_size = 100
    deep_queue = f"plan_q{_PLAN_QUEUES // 2:03d}"
    async with open_fleet(
        pg_dsn, schema=schema, pods=("pod-1",), actors=((_ACTOR, _QUEUE),)
    ) as fleet:
        await _seed_plan_corpus(fleet)
        pod = fleet.pod("pod-1")
        batch_sql = _QUERY_QUEUE_PARTITION_LOAD_SQL_TEMPLATE.format(schema=fleet.schema)
        async with pod.deps.worker_pool.acquire() as conn:
            head_plan = await _explain_plan(conn, batch_sql, "", "", batch_size)
            deep_plan = await _explain_plan(conn, batch_sql, deep_queue, "", batch_size)
            async with conn.transaction():
                await conn.execute("SET LOCAL plan_cache_mode = force_generic_plan")
                generic_deep_plan = await _explain_plan(conn, batch_sql, deep_queue, "", batch_size)
            # Eligibility, not cost: with sequential scans priced out of reach,
            # the only way to answer the summary is the partial index.
            async with conn.transaction():
                await conn.execute("SET LOCAL enable_seqscan = off")
                eligible_summary_plan = await _explain_plan(
                    conn, _QUERY_RESERVATION_SLOTS_SQL_TEMPLATE.format(schema=fleet.schema)
                )

        # Double the skipped prefix before ``deep_queue`` (plan_a* sorts before
        # plan_q*) to verify deep-cursor cost stays independent of namespace size.
        await _seed_plan_corpus(fleet, queue_prefix="plan_a", queue_count=_PLAN_QUEUES)
        async with pod.deps.worker_pool.acquire() as conn:
            grown_deep_plan = await _explain_plan(conn, batch_sql, deep_queue, "", batch_size)

    for label, plan in (
        ("head", head_plan),
        ("deep", deep_plan),
        ("generic_deep", generic_deep_plan),
        ("grown_deep", grown_deep_plan),
    ):
        batch_indexes = list(_index_names(plan))
        assert _PARTITION_HELD_INDEX in batch_indexes, (
            f"{label} batch must read {_PARTITION_HELD_INDEX}; got {batch_indexes!r}"
        )
        assert "reservation_slots" not in _seq_scanned_relations(plan), (
            f"{label} batch seq-scanned reservation_slots instead of using the partial index"
        )
        rs_nodes = [
            node for node in plan_tree(plan) if node.get("Relation Name") == "reservation_slots"
        ]
        assert rs_nodes, f"{label} batch plan missing reservation_slots scan nodes"
        for rs_node in rs_nodes:
            assert rs_node.get("Node Type") in {"Index Scan", "Index Only Scan"}, (
                f"{label} batch used {rs_node.get('Node Type')!r} on reservation_slots "
                "instead of a direct index seek"
            )
            assert rs_node.get("Index Name") == _PARTITION_HELD_INDEX, (
                f"{label} batch scanned reservation_slots via {rs_node.get('Index Name')!r} "
                f"instead of {_PARTITION_HELD_INDEX}"
            )
            index_cond = str(rs_node.get("Index Cond", ""))
            assert index_cond, (
                f"{label} batch scanned {_PARTITION_HELD_INDEX} with no Index Cond (full index scan)"
            )
        examined, removed, buffers = _relation_scan_stats(plan, "reservation_slots")
        # Each seeded partition has one held row: at most batch_size rows from
        # the recursive loose-index seeks plus batch_size rows from the
        # per-bucket equality seeks.
        assert examined <= 2 * batch_size + 2, (
            f"{label} batch examined {examined} reservation_slots rows for batch_size={batch_size} "
            "(keyset cursor failed to stay bounded by the batch)"
        )
        assert removed == 0, (
            f"{label} batch filtered {removed} reservation_slots rows after scan instead of "
            "seeking directly via Index Cond"
        )
        # Bounded by O(batch_size * tree_height) buffers (two seeks per
        # partition across ~3 B-tree levels plus visibility check), independent
        # of the 6k-12k total partition namespace.
        assert buffers <= 10 * batch_size, (
            f"{label} batch touched {buffers} reservation_slots buffers for batch_size={batch_size}"
        )

    deep_examined, _, deep_buffers = _relation_scan_stats(deep_plan, "reservation_slots")
    grown_examined, _, grown_buffers = _relation_scan_stats(grown_deep_plan, "reservation_slots")
    assert grown_examined == deep_examined, (
        "doubling the skipped prefix before the deep cursor changed examined rows "
        f"from {deep_examined} to {grown_examined}; batch work must stay independent of namespace size"
    )
    assert grown_buffers <= deep_buffers + 2 * batch_size, (
        "doubling the skipped prefix before the deep cursor grew reservation_slots "
        f"buffers from {deep_buffers} to {grown_buffers}; batch cost must stay "
        "independent of total namespace size"
    )
    assert _NON_PARTITION_INDEX in set(_index_names(eligible_summary_plan)), (
        "the slot summary's exclusion must imply the declared-rows index's "
        f"predicate; the plan used {sorted(set(_index_names(eligible_summary_plan)))} "
        "instead, so the two spellings have drifted apart"
    )
