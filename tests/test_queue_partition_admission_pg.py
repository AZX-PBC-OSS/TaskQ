"""Post-claim queue-partition admission on real PostgreSQL.

The claim-time damper only stops a row from being *taken*; the authority that
enforces ``queues.max_concurrent_per_key`` is the post-claim acquisition, one
leased slot per ``(queue, fairness key)`` partition in
``taskq:global:partition:<queue>:<sha256>``. This module pins that authority
against the real store:

* a held partition denies its next holder fleet-wide (two independent
  registries, as two workers), and releases cleanly;
* rows with no fairness key share the single ``'__null__'`` partition, and
  distinct keys (including non-ASCII and very long ones) never share one;
* the bucket is reconciled against the stored budget exactly when the worker's
  read disagrees with what is materialized, never in steady state;
* every cap lifecycle the operator can produce ends in the right row set:
  grow, shrink, clear, clear-then-strict-FIFO, and a deleted ``queues`` row -
  and a stale positive-budget reconcile is REFUSED by the authority fence,
  re-read, and reapplied rather than written from a stale snapshot;
* a bucket whose rows the fleet idle sweep deleted heals from the budget the
  queue carries *now*, under an unchanged, grown, shrunk, and cleared budget;
* evicted partition buckets are reclaimed by the same pending-reclaim drain as
  keyed ones.
"""

from __future__ import annotations

import asyncio
import importlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
import structlog.testing

import taskq.obs._otel as otel_mod
from taskq._ids import new_base62, new_uuid
from taskq.backend._sweeps import sweep_idle_keyed_rows  # pyright: ignore[reportPrivateUsage]  # Why: the fleet sweep is the production deleter under test.
from taskq.constants import (
    queue_partition_bucket_name,
)
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.refs import QueuePartitionPolicy
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.otel import counter_data_points, setup_meter

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)


# ── fixtures and helpers ──────────────────────────────────────────────


@asynccontextmanager
async def _pool(dsn: str) -> AsyncGenerator[asyncpg.Pool, None]:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    try:
        yield pool
    finally:
        await pool.close()


class _CountingPool:
    """A worker pool that counts checkouts, delegating everything else.

    Checkout count is the honest proxy for "did this path run a statement":
    no statement can be issued without one, so a steady-state admission that
    must not reconcile is a path whose checkout count does not move.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.checkouts = 0

    def acquire(
        self, *, timeout: float | None = None
    ) -> Any:  # Why: mirrors asyncpg.Pool.acquire's forwarded kwarg.
        self.checkouts += 1
        return self._pool.acquire(timeout=timeout)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._pool, name)


def _settings(dsn: str, schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict({"pg_dsn": dsn, "schema_name": schema})


def _unique_queue(prefix: str) -> str:
    return f"{prefix}_{new_base62()}".lower()


async def _create_queue(
    conn: asyncpg.Connection,
    schema: str,
    queue: str,
    *,
    mode: str = "round_robin",
    budget: int | None = None,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '  # noqa: S608  # Why: the schema is the fixture-owned identifier; every value is bound.
        "VALUES ($1, $2, $3) ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode, "
        "max_concurrent_per_key = EXCLUDED.max_concurrent_per_key",
        queue,
        mode,
        budget,
    )


async def _set_budget(
    conn: asyncpg.Connection, schema: str, queue: str, budget: int | None
) -> None:
    """The operator's own write shape: the cap column, nothing else."""
    await conn.execute(
        f'UPDATE "{schema}".queues SET max_concurrent_per_key = $2 WHERE name = $1',  # noqa: S608  # Why: fixture-owned schema; values are bound.
        queue,
        budget,
    )


def _publish(
    registry: RateLimitRegistry, queue: str, budget: int | None, *, mode: str = "round_robin"
) -> None:
    """What the worker's queue-config refresh publishes from its last read."""
    registry.set_queue_partition_policies(
        {queue: QueuePartitionPolicy(mode=mode, max_concurrent_per_key=budget)}
    )


async def _job_row(conn: asyncpg.Connection, schema: str, queue: str) -> tuple[Any, Any]:
    """One pending job row on *queue*; returns ``(job_id, worker_id)``.

    The acquire statement needs a job id (its lease holder) and a worker id
    (the release gate); neither is read from the row, so a plain insert is
    enough and no claim has to run.
    """
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema; values are bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind) "
        "VALUES ($1, 'partition', $2, '{}'::jsonb, 'pending', 1, 'transient')",
        job_id,
        queue,
    )
    return job_id, new_uuid()


async def _acquire(
    registry: RateLimitRegistry,
    *,
    pool: Any,
    settings: WorkerSettings,
    queue: str,
    fairness_key: str | None,
    job_id: Any,
    worker_id: Any,
) -> Any:
    ref = registry.partition_admission_ref(queue, fairness_key, lease=_LEASE)
    assert ref is not None, "the published policy must produce an admission term"
    return await registry.acquire_for_actor(
        rate_limits=[],
        reservations=[ref],
        job_id=job_id,
        worker_id=worker_id,
        pg_pool=pool,
        settings=settings,
    )


async def _bucket_rows(conn: asyncpg.Connection, schema: str, bucket: str) -> list[asyncpg.Record]:
    return list(
        await conn.fetch(
            f'SELECT slot_index, draining, job_id, keyed FROM "{schema}".reservation_slots '  # noqa: S608  # Why: fixture-owned schema; the bucket is bound.
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    )


async def _release(handles: list[Any]) -> None:
    for handle in reversed(handles):
        await handle.release()


# ── fleet-wide enforcement ────────────────────────────────────────────


async def test_a_held_partition_denies_across_workers_and_releases_cleanly(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Two independent registries stand in for two workers sharing one schema:
    the partition's single slot is fleet-wide, so the second worker's acquire is
    denied, and the first worker's release hands it back."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_hold")
    await _create_queue(clean_pg_conn, schema, queue, budget=1)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "tenant-a")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        worker_a, worker_b = RateLimitRegistry(), RateLimitRegistry()
        _publish(worker_a, queue, 1)
        _publish(worker_b, queue, 1)

        job_a, wid_a = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            worker_a,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="tenant-a",
            job_id=job_a,
            worker_id=wid_a,
        )
        assert len(handles) == 1

        job_b, wid_b = await _job_row(clean_pg_conn, schema, queue)
        with pytest.raises(ReservationUnavailable) as denial:
            await _acquire(
                worker_b,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="tenant-a",
                job_id=job_b,
                worker_id=wid_b,
            )
        assert denial.value.bucket_name == bucket
        assert denial.value.reason == "concurrency", (
            "a saturated partition is a capacity denial; only the registry's own "
            "entry guardrail is a key_capacity denial"
        )

        await _release(handles)
        await _acquire(
            worker_b,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="tenant-a",
            job_id=job_b,
            worker_id=wid_b,
        )

        rows = await _bucket_rows(clean_pg_conn, schema, bucket)
        assert [int(r["slot_index"]) for r in rows] == [0]
        assert rows[0]["keyed"] is True, "a partition bucket must be fleet-reclaimable"


@pytest.mark.parametrize(
    "shared_registry", [True, False], ids=["one-worker", "independent-workers"]
)
async def test_concurrent_first_admissions_never_exceed_the_partition_budget(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    shared_registry: bool,
) -> None:
    """Concurrent first claims contend for one stored budget whether they share
    a worker's registry or arrive through independent workers. Materialization
    races must not manufacture capacity or turn an ordinary denial into an
    error."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_concurrent")
    budget = 2
    await _create_queue(clean_pg_conn, schema, queue, budget=budget)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "tenant-a")
    claimants = [await _job_row(clean_pg_conn, schema, queue) for _ in range(8)]

    async with _pool(module_pg_schema.pg_dsn) as pool:
        shared = RateLimitRegistry()
        if shared_registry:
            _publish(shared, queue, budget)

        async def acquire_one(job_id: Any, worker_id: Any) -> list[Any]:
            registry = shared if shared_registry else RateLimitRegistry()
            if not shared_registry:
                _publish(registry, queue, budget)
            return await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="tenant-a",
                job_id=job_id,
                worker_id=worker_id,
            )

        outcomes = await asyncio.gather(
            *(acquire_one(job_id, worker_id) for job_id, worker_id in claimants),
            return_exceptions=True,
        )
        acquired: list[Any] = []
        denials: list[ReservationUnavailable] = []
        for outcome in outcomes:
            if isinstance(outcome, ReservationUnavailable):
                assert outcome.reason == "concurrency"
                denials.append(outcome)
                continue
            if isinstance(outcome, BaseException):
                raise outcome
            acquired.extend(outcome)

        assert len(acquired) == budget
        assert len(denials) == len(claimants) - budget
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".reservation_slots '  # noqa: S608  # Why: fixture-owned schema; the bucket is bound.
                "WHERE bucket_name = $1 AND job_id IS NOT NULL",
                bucket,
            )
            == budget
        )
        await _release(acquired)


def _distinct_stripe_keys(registry: RateLimitRegistry, queue: str) -> tuple[str, str]:
    """Return two distinct fairness keys that hash to different reconcile stripes."""
    first_key = "tenant-a"
    first_lock = registry._partition_reconcile_lock(  # pyright: ignore[reportPrivateUsage]  # Why: deterministic distinct-stripe selection without depending on PYTHONHASHSEED.
        queue_partition_bucket_name(queue, first_key)
    )
    for idx in range(1, 256):
        candidate = f"tenant-b-{idx}"
        if (
            registry._partition_reconcile_lock(  # pyright: ignore[reportPrivateUsage]
                queue_partition_bucket_name(queue, candidate)
            )
            is not first_lock
        ):
            return first_key, candidate
    raise AssertionError("failed to find two keys on distinct reconcile lock stripes")


async def test_concurrent_new_partitions_cannot_exceed_the_cardinality_budget(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tracked-entry ceiling must include in-flight materializations: two
    different new tenants cannot both pass the check and install past the cap."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_cardinality_race")
    await _create_queue(clean_pg_conn, schema, queue, budget=1)
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": module_pg_schema.pg_dsn,
            "schema_name": schema,
            "max_partition_reservations": "1",
        }
    )

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 1)
        # Ensure the two tenants do not share a reconcile lock stripe; a
        # same-stripe collision serializes the second task behind the paused
        # first reconcile rather than exercising concurrent admission.
        distinct_keys = _distinct_stripe_keys(registry, queue)
        first_reconcile = asyncio.Event()
        second_reconcile_or_denial = asyncio.Event()
        release_reconcile = asyncio.Event()
        reconcile_calls = 0
        real_reconcile = registry._reconcile_partition_bucket  # pyright: ignore[reportPrivateUsage]  # Why: stage the production materialization boundary without replacing its database work.

        async def staged_reconcile(
            conn: Any,
            *,
            name: str,
            queue: str,
            slots: int,
            lease: timedelta,
            schema: str,
        ) -> Any:
            nonlocal reconcile_calls
            reconcile_calls += 1
            if reconcile_calls == 1:
                first_reconcile.set()
            if reconcile_calls == 2:
                second_reconcile_or_denial.set()
            await release_reconcile.wait()
            return await real_reconcile(
                conn, name=name, queue=queue, slots=slots, lease=lease, schema=schema
            )

        monkeypatch.setattr(registry, "_reconcile_partition_bucket", staged_reconcile)
        jobs = [await _job_row(clean_pg_conn, schema, queue) for _ in range(2)]
        tasks = [
            asyncio.create_task(
                _acquire(
                    registry,
                    pool=pool,
                    settings=settings,
                    queue=queue,
                    fairness_key=key,
                    job_id=job_id,
                    worker_id=worker_id,
                )
            )
            for key, (job_id, worker_id) in zip(distinct_keys, jobs, strict=True)
        ]
        acquired: list[Any] = []
        try:
            await asyncio.wait_for(first_reconcile.wait(), timeout=5)
            for task in tasks:
                task.add_done_callback(lambda _task: second_reconcile_or_denial.set())
            await asyncio.wait_for(second_reconcile_or_denial.wait(), timeout=5)
            release_reconcile.set()
            outcomes = await asyncio.gather(*tasks, return_exceptions=True)

            for outcome in outcomes:
                if isinstance(outcome, ReservationUnavailable):
                    assert outcome.reason == "key_capacity"
                elif isinstance(outcome, BaseException):
                    raise outcome
                else:
                    acquired.extend(outcome)
            assert len(acquired) == 1, (
                "one in-flight partition must reserve the only cardinality slot; "
                "the other new partition must receive a guardrail denial"
            )
            assert sum(isinstance(outcome, ReservationUnavailable) for outcome in outcomes) == 1
        finally:
            release_reconcile.set()
            await asyncio.gather(*tasks, return_exceptions=True)
            await _release(acquired)


async def test_a_saturated_partition_does_not_suppress_another_tenants(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The budget is per partition, not per queue: one tenant at its limit must
    not deny a second tenant its own slot."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_iso")
    await _create_queue(clean_pg_conn, schema, queue, budget=1)
    settings = _settings(module_pg_schema.pg_dsn, schema)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 1)

        noisy_job, wid = await _job_row(clean_pg_conn, schema, queue)
        await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="noisy",
            job_id=noisy_job,
            worker_id=wid,
        )
        healthy_job, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="healthy",
            job_id=healthy_job,
            worker_id=wid,
        )

        assert handles, "a healthy tenant must be admitted while another is saturated"


@pytest.mark.parametrize(
    ("left_key", "right_key", "same_partition"),
    [
        pytest.param(None, "__null__", True, id="absent-and-literal-null-share-one-partition"),
        pytest.param("テナント-Ω", "テナント-ω", False, id="non-ascii-keys-are-distinct"),
        pytest.param("k" * 300, "k" * 299 + "j", False, id="long-keys-are-distinct"),
        pytest.param("tenant", "tenant", True, id="the-same-key-twice"),
    ],
)
async def test_keys_share_a_partition_exactly_when_their_identity_matches(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    left_key: str | None,
    right_key: str | None,
    same_partition: bool,
) -> None:
    """``NULL`` and ``'__null__'`` are one partition (the canonical coalesce);
    every other distinct key string - non-ASCII, very long - is its own, so one
    tenant's key can never be denied by another's holdings."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_keys")
    await _create_queue(clean_pg_conn, schema, queue, budget=1)
    settings = _settings(module_pg_schema.pg_dsn, schema)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 1)

        first_job, wid = await _job_row(clean_pg_conn, schema, queue)
        await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key=left_key,
            job_id=first_job,
            worker_id=wid,
        )
        second_job, wid = await _job_row(clean_pg_conn, schema, queue)
        if same_partition:
            with pytest.raises(ReservationUnavailable):
                await _acquire(
                    registry,
                    pool=pool,
                    settings=settings,
                    queue=queue,
                    fairness_key=right_key,
                    job_id=second_job,
                    worker_id=wid,
                )
            return
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key=right_key,
            job_id=second_job,
            worker_id=wid,
        )
        assert handles


async def test_steady_state_admission_runs_no_statement(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The second admission on an unchanged budget must not reconcile: the
    budget this worker already materialized is the budget it enforces, so the
    path pays no checkout and no ``FOR SHARE``: the hot-tenant guarantee the
    lazy-reconcile design exists for."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_steady")
    await _create_queue(clean_pg_conn, schema, queue, budget=2)
    settings = _settings(module_pg_schema.pg_dsn, schema)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 2)
        counting = _CountingPool(pool)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)

        first = await _acquire(
            registry,
            pool=counting,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        after_first = counting.checkouts
        second = await _acquire(
            registry,
            pool=counting,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        after_second = counting.checkouts

        # First admission: one checkout for the materialization + sync, one for
        # the acquire itself (and none for a release). Second: the acquire only.
        assert after_first == 2, "the first admission must materialize and reconcile the bucket"
        assert after_second - after_first == 1, (
            "an unchanged budget must not reconcile: the steady-state admission "
            "issues the acquire statement and nothing else"
        )
        await _release([*first, *second])


# ── cap lifecycle ─────────────────────────────────────────────────────


async def test_growing_the_budget_adds_rows_and_admits_up_to_the_new_budget(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_grow")
    await _create_queue(clean_pg_conn, schema, queue, budget=1)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 1)
        held = []
        for _ in range(1):
            job_id, wid = await _job_row(clean_pg_conn, schema, queue)
            held += await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=job_id,
                worker_id=wid,
            )
        assert len(await _bucket_rows(clean_pg_conn, schema, bucket)) == 1

        await _set_budget(clean_pg_conn, schema, queue, 3)
        _publish(registry, queue, 3)
        for _ in range(2):
            job_id, wid = await _job_row(clean_pg_conn, schema, queue)
            held += await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=job_id,
                worker_id=wid,
            )

        rows = await _bucket_rows(clean_pg_conn, schema, bucket)
        assert [int(r["slot_index"]) for r in rows] == [0, 1, 2]
        assert not any(r["draining"] for r in rows)

        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        with pytest.raises(ReservationUnavailable):
            await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=job_id,
                worker_id=wid,
            )
        await _release(held)


async def test_shrinking_the_budget_marks_live_holders_and_denies_the_surplus(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """A shrink never preempts a running holder: it marks the surplus
    ``draining`` (so its release deletes it) and admits nothing past the new
    budget."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_shrink")
    await _create_queue(clean_pg_conn, schema, queue, budget=3)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 3)
        held = []
        for _ in range(3):
            job_id, wid = await _job_row(clean_pg_conn, schema, queue)
            held += await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=job_id,
                worker_id=wid,
            )

        await _set_budget(clean_pg_conn, schema, queue, 1)
        _publish(registry, queue, 1)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        with pytest.raises(ReservationUnavailable):
            await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=job_id,
                worker_id=wid,
            )

        rows = await _bucket_rows(clean_pg_conn, schema, bucket)
        assert [int(r["slot_index"]) for r in rows] == [0, 1, 2]
        assert [r["draining"] for r in rows] == [False, True, True], (
            "the holder inside the new budget keeps its row; the surplus is marked "
            "draining rather than preempted"
        )

        await _release(held[1:])
        assert [
            int(r["slot_index"]) for r in await _bucket_rows(clean_pg_conn, schema, bucket)
        ] == [0]


@pytest.mark.parametrize("retire", ["clear", "strict_fifo", "queue_row_deleted"])
async def test_a_retired_budget_drains_its_bucket_under_a_stale_shrink(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    retire: str,
) -> None:
    """The budget can vanish three ways (cleared, flipped to strict-FIFO, or its
    ``queues`` row deleted) while a worker still holds the old read. The next
    reconcile asks for the shrunk budget, the authority fence refuses (the
    stored budget is gone), the re-read finds nothing, and the ZERO-slot drain
    is still authorized: the bucket retires instead of admitting against a
    budget nobody configured. The job proceeds with no partition term."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_retire")
    await _create_queue(clean_pg_conn, schema, queue, budget=3)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 3)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        held = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        assert len(await _bucket_rows(clean_pg_conn, schema, bucket)) == 3

        # The worker has already read a shrink to 2 and has not reconciled yet,
        # when the budget disappears entirely.
        _publish(registry, queue, 2)
        if retire == "clear":
            await _set_budget(clean_pg_conn, schema, queue, None)
        elif retire == "strict_fifo":
            await clean_pg_conn.execute(
                f'UPDATE "{schema}".queues SET max_concurrent_per_key = NULL, mode = $2 '  # noqa: S608  # Why: fixture-owned schema; values are bound.
                "WHERE name = $1",
                queue,
                "strict_fifo",
            )
        else:
            await clean_pg_conn.execute(
                f'DELETE FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: fixture-owned schema; the queue is bound.
                queue,
            )

        retry_job, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=retry_job,
            worker_id=wid,
        )

        assert handles == [], (
            "the retired budget must not admit through a partition slot; the job "
            "proceeds with no partition term, so no handle is acquired"
        )
        assert not registry.has_reservation(bucket), "the retired bucket must leave the registry"
        rows = await _bucket_rows(clean_pg_conn, schema, bucket)
        assert [(int(r["slot_index"]), r["draining"]) for r in rows] == [(0, True)], (
            "the zero-slot drain must still be authorized after the budget vanished: "
            "the free rows leave and the live holder's row is marked non-reacquirable"
        )
        await _release(held)
        assert await _bucket_rows(clean_pg_conn, schema, bucket) == [], (
            "a draining row's release deletes it rather than freeing capacity"
        )


async def test_a_stale_positive_budget_is_refused_reread_and_reapplied(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker whose read is behind the operator's write must never materialize
    capacity the store refuses: the fenced reconcile reports the bucket stale,
    the budget is re-read, the bucket is reconciled at the value the database
    now holds, and the acquire proceeds against that."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_stale")
    await _create_queue(clean_pg_conn, schema, queue, budget=4)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 4)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )

        # The worker read a shrink to 1; the operator then settled at 3. The
        # successful retry is still a shrink from the registered budget of 4,
        # not growth from the refused attempt of 1.
        _publish(registry, queue, 1)
        await _set_budget(clean_pg_conn, schema, queue, 3)
        reader = setup_meter(monkeypatch)
        otel_mod.set_otel_enabled(True)
        next_job, wid = await _job_row(clean_pg_conn, schema, queue)
        with structlog.testing.capture_logs() as captured:
            await _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=next_job,
                worker_id=wid,
            )

        changed = [e for e in captured if e.get("event") == "queue-partition-budget-changed"]
        assert changed, (
            "the refused reconcile must report the stale budget it asked for and "
            "the budget the queue now carries"
        )
        assert changed[0]["stale_slots"] == 1
        assert changed[0]["slots"] == 3
        assert changed[0]["queue"] == queue
        rows = await _bucket_rows(clean_pg_conn, schema, bucket)
        assert [int(r["slot_index"]) for r in rows] == [0, 1, 2], (
            "the bucket must end at the budget the database now holds, not the "
            "snapshot the worker read"
        )
        reconciliations = counter_data_points(
            reader, "taskq.queue.partition_capacity_reconciliations"
        )
        assert {
            dict(point.attributes or {})["outcome"]: point.value for point in reconciliations
        } == {"rejected": 1, "shrunk": 1}


async def test_a_stale_retirement_cannot_unregister_a_replacement_budget(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clear followed immediately by a new budget must not let an older
    retirement remove the replacement's registration and admit a job uncapped."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_recap_race")
    await _create_queue(clean_pg_conn, schema, queue, budget=3)
    settings = _settings(module_pg_schema.pg_dsn, schema)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 3)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        initial = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        await _release(initial)

        retirement_draining = asyncio.Event()
        replacement_started = asyncio.Event()
        allow_retirement_drain = asyncio.Event()
        registry_module = importlib.import_module("taskq.ratelimit.registry")
        real_sync = registry_module.sync_slots_with_conn

        async def staged_sync(conn: Any, targets: list[Any], *, schema: str) -> Any:
            target = next(iter(targets))
            if target.slots == 0:
                retirement_draining.set()
                await allow_retirement_drain.wait()
            return await real_sync(conn, [target], schema=schema)

        real_materialize = registry._materialize_partition_reservation  # pyright: ignore[reportPrivateUsage]  # Why: stage the production materialization boundary without replacing its database work.

        async def staged_materialize(
            ref: Any,
            *,
            settings: WorkerSettings,
            pg_pool: Any,
            acquire_timeout: float | None = None,
        ) -> Any:
            if ref.slots == 1:
                replacement_started.set()
            return await real_materialize(
                ref, settings=settings, pg_pool=pg_pool, acquire_timeout=acquire_timeout
            )

        monkeypatch.setattr(registry_module, "sync_slots_with_conn", staged_sync)
        monkeypatch.setattr(registry, "_materialize_partition_reservation", staged_materialize)
        await _set_budget(clean_pg_conn, schema, queue, None)
        _publish(registry, queue, 2)
        stale_job, wid = await _job_row(clean_pg_conn, schema, queue)
        stale_task = asyncio.create_task(
            _acquire(
                registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=stale_job,
                worker_id=wid,
            )
        )
        replacement_task: asyncio.Task[list[Any]] | None = None
        replacement_handles: list[Any] = []
        stale_handles: list[Any] = []
        try:
            await asyncio.wait_for(retirement_draining.wait(), timeout=5)

            await _set_budget(clean_pg_conn, schema, queue, 1)
            _publish(registry, queue, 1)
            replacement_job, wid = await _job_row(clean_pg_conn, schema, queue)
            replacement_task = asyncio.create_task(
                _acquire(
                    registry,
                    pool=pool,
                    settings=settings,
                    queue=queue,
                    fairness_key="t",
                    job_id=replacement_job,
                    worker_id=wid,
                )
            )
            await asyncio.wait_for(replacement_started.wait(), timeout=5)

            allow_retirement_drain.set()
            with suppress(ReservationUnavailable):
                stale_handles = await asyncio.wait_for(stale_task, timeout=5)
            with suppress(ReservationUnavailable):
                replacement_handles = await asyncio.wait_for(replacement_task, timeout=5)

            assert len(stale_handles) + len(replacement_handles) == 1, (
                "the replacement budget was reconciled, so exactly one competing "
                "admission must acquire its slot rather than finding the registration "
                "removed or its rows drained"
            )
            assert registry.has_reservation(queue_partition_bucket_name(queue, "t"))
        finally:
            allow_retirement_drain.set()
            for task in (stale_task, replacement_task):
                if task is not None and not task.done():
                    task.cancel()
            await asyncio.gather(
                *(task for task in (stale_task, replacement_task) if task is not None),
                return_exceptions=True,
            )
            await _release([*stale_handles, *replacement_handles])


async def test_a_stale_retirement_cannot_drain_a_replacement_workers_budget(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale worker must not drain rows a peer created for a replacement cap.

    The clear and re-cap are separate operator writes. The replacement worker
    materializes and holds one of its two new slots before the stale worker's
    retirement drain runs; the other slot must remain available.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_recap_fleet")
    await _create_queue(clean_pg_conn, schema, queue, budget=3)
    settings = _settings(module_pg_schema.pg_dsn, schema)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        stale_registry = RateLimitRegistry()
        _publish(stale_registry, queue, 3)
        initial_job, wid = await _job_row(clean_pg_conn, schema, queue)
        initial = await _acquire(
            stale_registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=initial_job,
            worker_id=wid,
        )
        await _release(initial)

        retirement_draining = asyncio.Event()
        allow_retirement_drain = asyncio.Event()
        registry_module = importlib.import_module("taskq.ratelimit.registry")
        real_sync = registry_module.sync_slots_with_conn

        async def staged_sync(conn: Any, targets: list[Any], *, schema: str) -> Any:
            target = next(iter(targets))
            if target.slots == 0:
                retirement_draining.set()
                await allow_retirement_drain.wait()
            return await real_sync(conn, [target], schema=schema)

        monkeypatch.setattr(registry_module, "sync_slots_with_conn", staged_sync)
        await _set_budget(clean_pg_conn, schema, queue, None)
        _publish(stale_registry, queue, 2)
        stale_job, wid = await _job_row(clean_pg_conn, schema, queue)
        stale_task = asyncio.create_task(
            _acquire(
                stale_registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=stale_job,
                worker_id=wid,
            )
        )
        replacement_handles: list[Any] = []
        stale_handles: list[Any] = []
        try:
            await asyncio.wait_for(retirement_draining.wait(), timeout=5)

            await _set_budget(clean_pg_conn, schema, queue, 2)
            replacement_registry = RateLimitRegistry()
            _publish(replacement_registry, queue, 2)
            replacement_job, wid = await _job_row(clean_pg_conn, schema, queue)
            replacement_handles = await _acquire(
                replacement_registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=replacement_job,
                worker_id=wid,
            )
            assert len(replacement_handles) == 1

            allow_retirement_drain.set()
            stale_handles = await asyncio.wait_for(stale_task, timeout=5)
            bucket = queue_partition_bucket_name(queue, "t")
            rows = await _bucket_rows(clean_pg_conn, schema, bucket)
            assert len(rows) == 2
            assert not any(row["draining"] for row in rows), (
                "the stale retirement must leave the replacement budget's rows "
                "acquirable rather than deleting or draining them"
            )
            await _release(stale_handles)
            stale_handles = []

            second_job, wid = await _job_row(clean_pg_conn, schema, queue)
            replacement_handles += await _acquire(
                replacement_registry,
                pool=pool,
                settings=settings,
                queue=queue,
                fairness_key="t",
                job_id=second_job,
                worker_id=wid,
            )
            assert len(replacement_handles) == 2, (
                "the replacement budget's second slot must survive the stale "
                "worker's retirement drain"
            )
        finally:
            allow_retirement_drain.set()
            if not stale_task.done():
                stale_task.cancel()
            await asyncio.gather(stale_task, return_exceptions=True)
            await _release([*stale_handles, *replacement_handles])


# ── reclamation and heal ──────────────────────────────────────────────


@pytest.mark.parametrize(
    ("swept_budget", "expected_slots"),
    [
        pytest.param(None, 2, id="unchanged"),
        pytest.param(4, 4, id="grown"),
        pytest.param(1, 1, id="shrunk"),
    ],
)
async def test_a_swept_bucket_heals_from_the_budget_the_queue_carries_now(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    swept_budget: int | None,
    expected_slots: int,
) -> None:
    """The maintenance leader's idle sweep can delete a registered bucket's rows
    out from under a live worker. The denial-path heal restores it from the
    budget the queue carries NOW (through the same fenced reconcile), never from
    the stale snapshot the worker was holding, and the acquire then succeeds."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_heal")
    await _create_queue(clean_pg_conn, schema, queue, budget=2)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 2)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        await _release(handles)

        # The production fleet idle sweep, over rows aged past its horizon: a
        # partition bucket is keyed, so the sweep reclaims it whole exactly as
        # it reclaims a keyed reservation whose worker died.
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".reservation_slots '  # noqa: S608  # Why: fixture-owned schema; the bucket is bound.
            "SET last_used_at = statement_timestamp() - interval '2 hours' "
            "WHERE bucket_name = $1",
            bucket,
        )
        swept = await sweep_idle_keyed_rows(
            clean_pg_conn, schema=schema, horizon=timedelta(minutes=1)
        )
        assert swept == 2, "the fleet idle sweep must reclaim the idle partition bucket's rows"
        assert await _bucket_rows(clean_pg_conn, schema, bucket) == []

        if swept_budget is not None:
            await _set_budget(clean_pg_conn, schema, queue, swept_budget)

        next_job, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=next_job,
            worker_id=wid,
        )

        assert handles, "the healed bucket must admit the waiting job"
        rows = await _bucket_rows(clean_pg_conn, schema, bucket)
        assert [int(r["slot_index"]) for r in rows] == list(range(expected_slots))


async def test_a_swept_bucket_heals_into_retirement_when_the_budget_is_gone(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Cleared while the bucket's rows were absent: the heal re-reads, finds no
    budget, retires the bucket, and the job proceeds with no partition term
    instead of resurrecting capacity nobody configured."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_heal_gone")
    await _create_queue(clean_pg_conn, schema, queue, budget=2)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 2)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        await _release(handles)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".reservation_slots '  # noqa: S608  # Why: fixture-owned schema; the bucket is bound.
            "SET last_used_at = statement_timestamp() - interval '2 hours' "
            "WHERE bucket_name = $1",
            bucket,
        )
        await sweep_idle_keyed_rows(clean_pg_conn, schema=schema, horizon=timedelta(minutes=1))
        assert await _bucket_rows(clean_pg_conn, schema, bucket) == []
        await _set_budget(clean_pg_conn, schema, queue, None)

        next_job, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=next_job,
            worker_id=wid,
        )

        assert handles == []
        assert not registry.has_reservation(bucket)
        assert await _bucket_rows(clean_pg_conn, schema, bucket) == []


async def test_an_evicted_partition_is_reclaimed_by_the_pending_drain(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """A partition bucket that goes idle loses its registry entry, and its
    ``reservation_slots`` rows are deleted by the same bounded pending-reclaim
    drain keyed buckets use - otherwise the namespace would grow with every
    tenant this worker ever admitted."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("part_evict")
    await _create_queue(clean_pg_conn, schema, queue, budget=2)
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = queue_partition_bucket_name(queue, "t")

    async with _pool(module_pg_schema.pg_dsn) as pool:
        registry = RateLimitRegistry()
        _publish(registry, queue, 2)
        job_id, wid = await _job_row(clean_pg_conn, schema, queue)
        handles = await _acquire(
            registry,
            pool=pool,
            settings=settings,
            queue=queue,
            fairness_key="t",
            job_id=job_id,
            worker_id=wid,
        )
        await _release(handles)
        assert len(await _bucket_rows(clean_pg_conn, schema, bucket)) == 2

        assert (
            registry.evict_idle_partition_reservations(
                idle_for=timedelta(0), max_pending_reclaims=10
            )
            == 1
        )
        assert registry.has_pending_reservation_reclaims
        assert not registry.has_reservation(bucket)

        deleted = await registry.drain_pending_reservation_reclaims(pool)
        assert deleted == 2, "the drain must delete the bucket's rows"

        async def _gone() -> bool:
            return await _bucket_rows(clean_pg_conn, schema, bucket) == []

        await wait_for_condition(_gone, description="the evicted partition's rows are gone")
        assert not registry.has_pending_reservation_reclaims
