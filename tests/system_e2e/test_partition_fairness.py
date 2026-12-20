"""Multi-process proofs for round-robin tenant fairness and slot reclamation.

Two real workers and three tenants share a round-robin queue whose
``max_concurrent_per_key`` cap starts at one and is raised to two while the
tenants' jobs are held in flight. ``fetch_queue_partitions`` is reconciled
against the raw ``reservation_slots`` rows the workers hold, before and after
the live cap increase.

A second scenario SIGKILLs the worker holding a gated tenant job: the surviving
leader reclaims the lapsed lock and partition slot, the job re-runs at attempt
two, and the actor's unique-keyed effect row proves the side effect is
idempotent across the retry.

Partition index and statement-shape pins stay in
``tests/test_queue_partition_assembled_acceptance.py``; this module covers only
the assembled multi-process composition.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import hashlib
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq import TaskQ
from taskq.insights import QueuePartitionOccupancy, fetch_queue_partitions
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode
from tests.system_e2e._harness import (
    BOOT_READY_BOUND_S,
    WorkerProc,
    reap,
    reap_workers,
    wait_until,
)
from tests.system_e2e._invariants import assert_balanced, assert_effects_balance
from tests.system_e2e._partition_ops_app import (
    PARTITION_QUEUE,
    PartitionJobPayload,
    partition_fair_job,
)
from tests.system_e2e._partition_ops_support import (
    reset_scenario_schema,
    spawn_ready_worker,
    wait_for_running_actor_starts,
)

pytestmark = [pytest.mark.system, pytest.mark.integration]

_FAIR_TAG = "partition-fairness"
_SLOT_TAG = "partition-slot-reclaim"
_TENANTS = ("tenant-alpha", "tenant-beta", "tenant-gamma")


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    """Give every scenario a freshly truncated schema and support tables."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_scenario_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


def _digest(tenant: str) -> str:
    return hashlib.sha256(tenant.encode("utf-8")).hexdigest()


async def _running_tenants(
    conn: asyncpg.Connection, schema: str, queue: str, tag: str
) -> list[str]:
    """Fairness keys of tagged jobs whose body has passed admission and started."""
    rows = await conn.fetch(
        f'SELECT j.fairness_key FROM "{schema}".jobs j '
        "WHERE j.queue = $1 AND j.tags @> ARRAY[$2::text] AND j.status = 'running' "
        f'AND EXISTS (SELECT 1 FROM "{schema}".sys_effects e '
        "WHERE e.job_id = j.id AND e.attempt = j.attempt AND e.kind = 'start')",
        queue,
        tag,
    )
    return sorted(str(row["fairness_key"]) for row in rows)


async def _running_started_job_ids(
    conn: asyncpg.Connection, schema: str, job_ids: list[Any]
) -> set[Any]:
    """IDs from *job_ids* that are currently running inside their actor body."""
    rows = await conn.fetch(
        f'SELECT j.id FROM "{schema}".jobs j '
        "WHERE j.id = ANY($1::uuid[]) AND j.status = 'running' "
        f'AND EXISTS (SELECT 1 FROM "{schema}".sys_effects e '
        "WHERE e.job_id = j.id AND e.attempt = j.attempt AND e.kind = 'start')",
        job_ids,
    )
    return {row["id"] for row in rows}


async def _assert_partition_agreement(
    conn: asyncpg.Connection,
    schema: str,
    queue: str,
    *,
    expected_held: dict[str, int],
    expected_cap: int,
) -> None:
    """Compare ``fetch_queue_partitions`` with the raw database state."""
    cap = await conn.fetchval(
        f'SELECT max_concurrent_per_key FROM "{schema}".queues WHERE name = $1', queue
    )
    assert cap == expected_cap, f"stored per-key cap drifted: {cap!r}"

    slot_rows = await conn.fetch(
        f'SELECT bucket_name FROM "{schema}".reservation_slots '
        "WHERE keyed AND job_id IS NOT NULL AND held_by_worker_id IS NOT NULL "
        "AND split_part(bucket_name, ':', 4) = $1 "
        "AND (lease_expires_at IS NULL OR lease_expires_at >= statement_timestamp())",
        queue,
    )
    db_held: dict[str, int] = {}
    for row in slot_rows:
        digest = str(row["bucket_name"]).rsplit(":", 1)[-1]
        db_held[digest] = db_held.get(digest, 0) + 1
    expected = {_digest(tenant): held for tenant, held in expected_held.items() if held > 0}
    assert db_held == expected, (
        f"the reservation_slots population disagrees with the scenario: "
        f"db={db_held} expected={expected}"
    )

    page = await fetch_queue_partitions(conn, schema=schema, queue=queue, limit=50)
    observed = {
        partition.partition_digest: QueuePartitionOccupancy(
            partition_digest=partition.partition_digest,
            held_slots=partition.held_slots,
            occupied_in_cap=partition.occupied_in_cap,
            max_concurrent_per_key=partition.max_concurrent_per_key,
        )
        for partition in page.partitions
    }
    expected_partitions = {
        digest: QueuePartitionOccupancy(
            partition_digest=digest,
            held_slots=held,
            occupied_in_cap=min(held, expected_cap),
            max_concurrent_per_key=expected_cap,
        )
        for digest, held in expected.items()
    }
    assert observed == expected_partitions, (
        f"fetch_queue_partitions disagrees with the database: "
        f"observed={observed} expected={expected_partitions}"
    )
    assert page.next_after is None


@pytest.mark.timeout(300)
async def test_round_robin_three_tenants_live_cap_raise_and_partition_agreement(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    workers: list[WorkerProc] = []
    try:
        await set_queue_mode(conn, PARTITION_QUEUE, "round_robin", schema=schema)
        await set_queue_max_concurrent_per_key(conn, PARTITION_QUEUE, 1, schema=schema)
        await conn.execute(f'INSERT INTO "{schema}".ops_gates (gate_id) VALUES ($1)', "fair")

        extra_env = {
            "TASKQ_QUEUES": PARTITION_QUEUE,
            "TASKQ_MAX_CONCURRENCY": "2",
        }
        for index in range(2):
            worker, _worker_id = await spawn_ready_worker(
                conn, pg_dsn, schema, f"fair-{index}", extra_env
            )
            workers.append(worker)

        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            alpha_job_ids: list[Any] = []
            for tenant in _TENANTS:
                handle = await client.enqueue(
                    partition_fair_job,
                    PartitionJobPayload(gate="fair"),
                    fairness_key=tenant,
                    tags=[_FAIR_TAG],
                )
                if tenant == "tenant-alpha":
                    alpha_job_ids.append(handle.job_id)
            second_alpha = await client.enqueue(
                partition_fair_job,
                PartitionJobPayload(gate="fair"),
                fairness_key="tenant-alpha",
                tags=[_FAIR_TAG],
            )
            alpha_job_ids.append(second_alpha.job_id)

            await wait_for_running_actor_starts(
                conn,
                schema,
                _FAIR_TAG,
                want=3,
                description="three distinct tenant jobs must be held in flight",
                workers=workers,
            )
            assert await _running_tenants(conn, schema, PARTITION_QUEUE, _FAIR_TAG) == sorted(
                _TENANTS
            ), "the first claim round must hold one job per tenant under cap 1"
            running_workers = await conn.fetchval(
                f'SELECT count(DISTINCT locked_by_worker)::int FROM "{schema}".jobs '
                "WHERE queue = $1 AND tags @> ARRAY[$2::text] AND status = 'running'",
                PARTITION_QUEUE,
                _FAIR_TAG,
            )
            assert running_workers == 2, (
                "three jobs cannot fit on one two-slot worker; both real workers "
                "must participate in partition admission"
            )
            # Concurrent workers polling with SKIP LOCKED can claim both alpha
            # jobs before admission; either one may win the single cap-1 slot,
            # while the other must remain unstarted until the cap increases.
            started_alpha_rows = await conn.fetch(
                f'SELECT DISTINCT job_id FROM "{schema}".sys_effects '
                "WHERE job_id = ANY($1::uuid[]) AND kind = 'start'",
                alpha_job_ids,
            )
            started_alpha_ids = {row["job_id"] for row in started_alpha_rows}
            assert len(started_alpha_ids) == 1, (
                "exactly one tenant-alpha job must enter its body while cap is one; "
                f"started={started_alpha_ids!r}"
            )
            running_alpha_ids = await _running_started_job_ids(conn, schema, alpha_job_ids)
            assert running_alpha_ids == started_alpha_ids, (
                "only the single admitted tenant-alpha job may be running under cap one; "
                f"running={running_alpha_ids!r} started={started_alpha_ids!r}"
            )

            await _assert_partition_agreement(
                conn,
                schema,
                PARTITION_QUEUE,
                expected_held=dict.fromkeys(_TENANTS, 1),
                expected_cap=1,
            )

            raised = await set_queue_max_concurrent_per_key(conn, PARTITION_QUEUE, 2, schema=schema)
            assert raised.max_concurrent_per_key == 2

            await wait_for_running_actor_starts(
                conn,
                schema,
                _FAIR_TAG,
                want=4,
                description=(
                    "the live cap raise to two must admit the waiting tenant-alpha job "
                    "while the first three tenants stay held"
                ),
                cap_secs=120.0,
                workers=workers,
            )
            running = await _running_tenants(conn, schema, PARTITION_QUEUE, _FAIR_TAG)
            assert running.count("tenant-alpha") == 2 and len(running) == 4, running
            running_alpha_after = await _running_started_job_ids(conn, schema, alpha_job_ids)
            assert running_alpha_after == set(alpha_job_ids), (
                "both tenant-alpha jobs must be running after the cap raise; "
                f"running={running_alpha_after!r} expected={set(alpha_job_ids)!r}"
            )

            await _assert_partition_agreement(
                conn,
                schema,
                PARTITION_QUEUE,
                expected_held={"tenant-alpha": 2, "tenant-beta": 1, "tenant-gamma": 1},
                expected_cap=2,
            )

            await conn.execute(
                f'UPDATE "{schema}".ops_gates SET released = TRUE WHERE gate_id = $1', "fair"
            )
            counts = await assert_balanced(conn, schema, _FAIR_TAG)
            assert counts == {"succeeded": 4}, counts
            await assert_effects_balance(conn, schema, _FAIR_TAG)

            await _assert_partition_agreement(
                conn, schema, PARTITION_QUEUE, expected_held={}, expected_cap=2
            )
    finally:
        reap_workers(workers)


@pytest.mark.timeout(300)
async def test_sigkill_slot_reclaim_reruns_with_idempotent_effects(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    worker_a: WorkerProc | None = None
    worker_b: WorkerProc | None = None
    try:
        await set_queue_mode(conn, PARTITION_QUEUE, "round_robin", schema=schema)
        await set_queue_max_concurrent_per_key(conn, PARTITION_QUEUE, 1, schema=schema)
        await conn.execute(
            f'INSERT INTO "{schema}".ops_gates (gate_id) VALUES ($1), ($2)',
            "filler",
            "target",
        )

        worker_a, worker_a_id = await spawn_ready_worker(
            conn,
            pg_dsn,
            schema,
            "slot-a",
            {
                "TASKQ_QUEUES": PARTITION_QUEUE,
                "TASKQ_MAX_CONCURRENCY": "1",
                "TASKQ_LEADER_LEASE": "20.0",
            },
        )

        async def _slot_a_is_leader() -> bool:
            leader_id = await conn.fetchval(
                f'SELECT worker_id::text FROM "{schema}".maintenance_leader'
            )
            return leader_id == worker_a_id

        await wait_until(
            "worker slot-a never became the maintenance leader",
            _slot_a_is_leader,
            cap_secs=BOOT_READY_BOUND_S,
            interval_secs=0.1,
            workers=[worker_a],
        )

        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            filler = await client.enqueue(
                partition_fair_job,
                PartitionJobPayload(gate="filler"),
                fairness_key="tenant-filler",
                tags=[_SLOT_TAG],
            )
            await wait_for_running_actor_starts(
                conn,
                schema,
                _SLOT_TAG,
                want=1,
                description="the filler job must occupy worker slot-a",
                workers=[worker_a],
            )
            filler_row = await conn.fetchrow(
                f'SELECT locked_by_worker::text AS wid FROM "{schema}".jobs WHERE id = $1',
                filler.job_id,
            )
            assert filler_row is not None and filler_row["wid"] == worker_a_id

            worker_b, worker_b_id = await spawn_ready_worker(
                conn,
                pg_dsn,
                schema,
                "slot-b",
                {
                    "TASKQ_QUEUES": PARTITION_QUEUE,
                    "TASKQ_MAX_CONCURRENCY": "4",
                    "TASKQ_LEADER_LEASE": "20.0",
                },
            )

            target = await client.enqueue(
                partition_fair_job,
                PartitionJobPayload(gate="target", effect_key="target-effect"),
                fairness_key="tenant-target",
                tags=[_SLOT_TAG],
            )
            await wait_for_running_actor_starts(
                conn,
                schema,
                _SLOT_TAG,
                want=2,
                description="the target job must be claimed by worker slot-b",
                workers=[worker_a, worker_b],
            )
            holder = await conn.fetchval(
                f'SELECT locked_by_worker::text FROM "{schema}".jobs WHERE id = $1',
                target.job_id,
            )
            assert holder == worker_b_id, "worker slot-b must hold the target job"

            target_bucket = f"taskq:global:partition:{PARTITION_QUEUE}:{_digest('tenant-target')}"
            held = await conn.fetchrow(
                f'SELECT held_by_worker_id::text AS holder FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 AND job_id = $2",
                target_bucket,
                target.job_id,
            )
            assert held is not None and held["holder"] == worker_b_id, (
                "slot-b must hold the target partition slot before the kill"
            )

            async def _first_attempt_effect_committed() -> bool:
                return bool(
                    await conn.fetchval(
                        f'SELECT EXISTS (SELECT 1 FROM "{schema}".ops_idempotent_effects '
                        "WHERE effect_key = $1 AND job_id = $2)",
                        "target-effect",
                        target.job_id,
                    )
                )

            await wait_until(
                "the killed attempt never committed its idempotent effect",
                _first_attempt_effect_committed,
                cap_secs=30.0,
                workers=[worker_a, worker_b],
            )

            worker_b.proc.kill()
            rc = worker_b.proc.wait(timeout=10)
            assert rc == -9, f"slot-b exited {rc}, not via SIGKILL"
            reap(worker_b)
            worker_b = None

            await conn.execute(
                f'UPDATE "{schema}".ops_gates SET released = TRUE WHERE gate_id = $1', "filler"
            )

            async def _retry_started() -> bool:
                return bool(
                    await conn.fetchval(
                        f'SELECT count(*)::int FROM "{schema}".sys_effects '
                        "WHERE job_id = $1 AND kind = 'start' AND attempt >= 2",
                        target.job_id,
                    )
                )

            await wait_until(
                "the surviving leader never reclaimed the killed worker's job/slot "
                "and re-ran the target at attempt two",
                _retry_started,
                cap_secs=90.0,
                interval_secs=0.2,
                workers=[worker_a],
            )

            assert (
                await conn.fetchval(
                    f'SELECT locked_by_worker::text FROM "{schema}".jobs WHERE id = $1',
                    target.job_id,
                )
                == worker_a_id
            ), "the surviving worker must own the reclaimed retry"
            reclaimed_slot_holder = await conn.fetchval(
                f'SELECT held_by_worker_id::text FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 AND job_id = $2 "
                "AND (lease_expires_at IS NULL OR lease_expires_at >= statement_timestamp())",
                target_bucket,
                target.job_id,
            )
            assert reclaimed_slot_holder == worker_a_id, (
                "the partition slot must be reclaimed and held by the surviving worker"
            )

            await conn.execute(
                f'UPDATE "{schema}".ops_gates SET released = TRUE WHERE gate_id = $1', "target"
            )
            counts = await assert_balanced(conn, schema, _SLOT_TAG)
            assert counts == {"succeeded": 2}, counts
            await assert_effects_balance(conn, schema, _SLOT_TAG)

            target_row = await conn.fetchrow(
                f'SELECT attempt, status::text AS status FROM "{schema}".jobs WHERE id = $1',
                target.job_id,
            )
            assert target_row is not None
            assert int(target_row["attempt"]) == 2, (
                f"the reclaimed job must run its second attempt, got {dict(target_row)}"
            )
            assert target_row["status"] == "succeeded"

            effect_count = await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".ops_idempotent_effects '
                "WHERE effect_key = $1 AND job_id = $2",
                "target-effect",
                target.job_id,
            )
            assert effect_count == 1, (
                "both attempts inserted the same keyed effect; the idempotent row must exist once"
            )
            reclaim_events = await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".job_events '
                "WHERE job_id = $1 AND kind = 'state_change' "
                "AND detail->>'reason' = 'lock_expired'",
                target.job_id,
            )
            assert reclaim_events >= 1, "the reclaim must be recorded as a lock_expired event"

            await _assert_partition_agreement(
                conn, schema, PARTITION_QUEUE, expected_held={}, expected_cap=1
            )
    finally:
        reap_workers([w for w in (worker_b, worker_a) if w is not None])
