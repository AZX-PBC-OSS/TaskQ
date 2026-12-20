"""Multi-process proofs for actor operational lifecycle across real workers.

Three assembled scenarios run against real worker subprocesses:

1. Worker boot sync writes the declared actor defaults into ``actor_config``;
   after the stored row is changed, a ``TASKQ_ACTOR_DEFAULTS=stored`` producer,
   a live cron fire, and a ``SubJobEnqueuer`` inside a real worker body all
   read the stored values, with sub-job tags merged stored-actor then inherited
   parent then per-call order.
2. A worker's terminal failure is captured into the dead-letter queue; the
   redriven clone executes on the real worker, while retrying the dead-lettered
   source is refused and leaves it failed.
3. Concurrent worker churn with a SIGKILL and replacement: a resumable
   ``watch_events`` consumer survives a deliberate unpersisted cursor restart
   (at-least-once duplicate deduplicated by ``event_id``), catches every
   committed event with no gaps, and then a retention sweep behind its stale
   cursor triggers ``EventRetentionGapError``.

Dead-letter CLI/UI/audit/prune parity stays in ``tests/test_dlq_end_to_end_pg.py``
and retention-gap permutations stay in ``tests/test_events_watch_pg.py``.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import contextlib
from collections import Counter
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq import EventRetentionGapError, TaskQ
from taskq.backend.postgres import PostgresBackend
from taskq.dlq import DeadLetterFilter
from taskq.settings import TaskQSettings
from taskq.testing.fixtures import ModulePgSchema
from tests.system_e2e._harness import (
    BOOT_READY_BOUND_S,
    WorkerProc,
    reap,
    reap_workers,
    wait_until,
)
from tests.system_e2e._invariants import assert_balanced
from tests.system_e2e._partition_ops_app import (
    CRON_QUEUE,
    DEFAULTS_QUEUE,
    DLQ_QUEUE,
    EVENT_QUEUE,
    ActorDefaultsParentPayload,
    ActorDefaultsProducerPayload,
    DlqOperationPayload,
    EventChurnPayload,
    actor_defaults_parent,
    actor_defaults_producer,
    dlq_operation_job,
    event_churn_job,
)
from tests.system_e2e._partition_ops_support import (
    reset_scenario_schema,
    spawn_ready_worker,
    wait_for_running_actor_starts,
)

pytestmark = [pytest.mark.system, pytest.mark.integration]

_DLQ_TAG = "dlq-operations"
_EVENT_TAG = "event-churn"


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_scenario_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


async def _wait_job_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    *,
    cap_secs: float = 90.0,
    workers: Sequence[WorkerProc] | None = None,
) -> str:
    async def _probe() -> str | None:
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', job_id
        )
        if status in ("succeeded", "failed", "cancelled", "crashed", "abandoned"):
            return str(status)
        return None

    return str(
        await wait_until(
            f"job {job_id} never terminalised",
            _probe,
            cap_secs=cap_secs,
            interval_secs=0.1,
            workers=workers,
        )
    )


@pytest.mark.timeout(300)
async def test_boot_sync_stored_defaults_producer_cron_and_subjob_tag_merge(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    worker: WorkerProc | None = None
    try:
        worker, worker_id = await spawn_ready_worker(
            conn,
            pg_dsn,
            schema,
            "defaults",
            {
                "TASKQ_QUEUES": f"{DEFAULTS_QUEUE},{CRON_QUEUE}",
                "TASKQ_ACTOR_DEFAULTS": "stored",
                "TASKQ_MAX_CONCURRENCY": "4",
            },
        )

        await wait_until(
            "the single worker never became maintenance leader",
            lambda: _leader_is(conn, schema, worker_id),
            cap_secs=BOOT_READY_BOUND_S,
            interval_secs=0.1,
            workers=[worker],
        )

        async def _config_rows() -> dict[str, asyncpg.Record] | None:
            rows = await conn.fetch(
                f'SELECT actor, default_priority, actor_tags FROM "{schema}".actor_config '
                "WHERE actor = ANY($1::text[])",
                [
                    "actor_defaults_producer",
                    "actor_defaults_parent",
                    "actor_defaults_child",
                    "actor_defaults_cron",
                ],
            )
            if len(rows) != 4:
                return None
            return {str(row["actor"]): row for row in rows}

        rows = await wait_until(
            "actor boot sync never wrote rows",
            _config_rows,
            cap_secs=60.0,
            interval_secs=0.1,
            workers=[worker],
        )
        assert rows["actor_defaults_producer"]["default_priority"] == 2
        assert tuple(rows["actor_defaults_producer"]["actor_tags"]) == ("declared-producer",)
        assert rows["actor_defaults_parent"]["default_priority"] == 1
        assert tuple(rows["actor_defaults_parent"]["actor_tags"]) == ("declared-parent",)
        assert rows["actor_defaults_child"]["default_priority"] == 3
        assert tuple(rows["actor_defaults_child"]["actor_tags"]) == ("declared-child",)
        assert rows["actor_defaults_cron"]["default_priority"] == 2
        assert tuple(rows["actor_defaults_cron"]["actor_tags"]) == ("declared-cron",)

        stored_defaults = [
            ("actor_defaults_producer", 7, ["stored-producer", "shared"]),
            ("actor_defaults_parent", 5, ["stored-parent", "shared"]),
            ("actor_defaults_child", 4, ["stored-child", "shared"]),
            ("actor_defaults_cron", 6, ["stored-cron", "shared"]),
        ]
        for actor_name, priority, tags in stored_defaults:
            await conn.execute(
                f'UPDATE "{schema}".actor_config '
                "SET default_priority = $2, actor_tags = $3::text[] WHERE actor = $1",
                actor_name,
                priority,
                tags,
            )

        settings = TaskQSettings.load_from_dict({"TASKQ_ACTOR_DEFAULTS": "stored"})
        async with TaskQ(
            dsn=pg_dsn, schema=schema, settings=settings, enable_redis=False
        ) as client:
            producer = await client.enqueue(
                actor_defaults_producer,
                ActorDefaultsProducerPayload(),
                tags=["call-producer", "shared"],
            )
            producer_row = await conn.fetchrow(
                f'SELECT priority, tags, status::text AS status FROM "{schema}".jobs WHERE id = $1',
                producer.job_id,
            )
            assert producer_row is not None
            assert producer_row["priority"] == 7, (
                "the stored producer default must beat the declaration's priority 2"
            )
            assert tuple(producer_row["tags"]) == (
                "stored-producer",
                "shared",
                "call-producer",
            ), tuple(producer_row["tags"])
            assert (
                await _wait_job_terminal(conn, schema, producer.job_id, workers=[worker])
                == "succeeded"
            )

            schedule_row = await conn.fetchrow(
                f'SELECT id FROM "{schema}".cron_schedules WHERE actor = $1',
                "actor_defaults_cron",
            )
            assert schedule_row is not None, "worker boot must register the declared cron schedule"
            await conn.execute(
                f'UPDATE "{schema}".cron_schedules '
                "SET next_fire_at = clock_timestamp() - interval '1 second', enabled = TRUE "
                "WHERE id = $1",
                schedule_row["id"],
            )

            async def _cron_job() -> asyncpg.Record | None:
                return await conn.fetchrow(
                    f'SELECT id, priority, tags, status::text AS status FROM "{schema}".jobs '
                    "WHERE actor = $1 ORDER BY created_at LIMIT 1",
                    "actor_defaults_cron",
                )

            cron_job = await wait_until(
                "the leader cron tick never fired the due schedule",
                _cron_job,
                cap_secs=30.0,
                interval_secs=0.1,
                workers=[worker],
            )
            assert cron_job["priority"] == 6, (
                "the cron fire must read the stored default priority 6"
            )
            assert tuple(cron_job["tags"]) == ("stored-cron", "shared"), tuple(cron_job["tags"])
            assert (
                await _wait_job_terminal(conn, schema, cron_job["id"], workers=[worker])
                == "succeeded"
            )

            parent = await client.enqueue(
                actor_defaults_parent,
                ActorDefaultsParentPayload(child_tags=["call-child", "shared", "stored-child"]),
                tags=["call-parent"],
            )
            parent_row = await conn.fetchrow(
                f'SELECT priority, tags FROM "{schema}".jobs WHERE id = $1', parent.job_id
            )
            assert parent_row is not None
            assert parent_row["priority"] == 5
            assert tuple(parent_row["tags"]) == (
                "stored-parent",
                "shared",
                "call-parent",
            )

            async def _child_job() -> asyncpg.Record | None:
                return await conn.fetchrow(
                    f'SELECT id, priority, tags FROM "{schema}".jobs '
                    "WHERE parent_id = $1 AND actor = $2",
                    parent.job_id,
                    "actor_defaults_child",
                )

            child_row = await wait_until(
                "the parent body never enqueued its child sub-job",
                _child_job,
                cap_secs=30.0,
                interval_secs=0.1,
                workers=[worker],
            )
            assert child_row["priority"] == 4, (
                "the sub-job must apply the stored child priority 4 over declaration 3"
            )
            assert tuple(child_row["tags"]) == (
                "stored-child",
                "shared",
                "stored-parent",
                "call-parent",
                "call-child",
            ), tuple(child_row["tags"])
            assert (
                await _wait_job_terminal(conn, schema, parent.job_id, workers=[worker])
                == "succeeded"
            )
            assert (
                await _wait_job_terminal(conn, schema, child_row["id"], workers=[worker])
                == "succeeded"
            )

        assert (
            await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".sys_effects WHERE actor = $1 AND kind = $2',
                "actor_defaults_child",
                "done",
            )
            == 1
        )
    finally:
        if worker is not None:
            reap(worker)


async def _leader_is(conn: asyncpg.Connection, schema: str, worker_id: str) -> bool:
    leader_id = await conn.fetchval(f'SELECT worker_id::text FROM "{schema}".maintenance_leader')
    return leader_id == worker_id


@pytest.mark.timeout(300)
async def test_dead_letter_capture_redrive_clone_executes_and_source_retry_is_refused(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    worker: WorkerProc | None = None
    try:
        worker, _worker_id = await spawn_ready_worker(
            conn,
            pg_dsn,
            schema,
            "dlq",
            {
                "TASKQ_QUEUES": DLQ_QUEUE,
                "TASKQ_MAX_CONCURRENCY": "2",
            },
        )
        await conn.execute(
            f'INSERT INTO "{schema}".ops_decisions (decision_key, should_fail) VALUES ($1, TRUE)',
            "redrive-case",
        )

        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            source = await client.enqueue(
                dlq_operation_job,
                DlqOperationPayload(decision_key="redrive-case"),
                tags=[_DLQ_TAG],
            )
            status = await _wait_job_terminal(conn, schema, source.job_id, workers=[worker])
            assert status == "failed", status

            async def _open_entry() -> Any:
                page = await client.list_dead_letters(
                    DeadLetterFilter(actor="dlq_operation_job"), limit=10
                )
                for entry in page.entries:
                    if entry.source_job_id == source.job_id:
                        return entry
                return None

            entry = await wait_until(
                "the failed job was never captured into the dead-letter queue",
                _open_entry,
                cap_secs=30.0,
                interval_secs=0.1,
                workers=[worker],
            )
            assert entry.state == "open"
            assert entry.dlq_reason == "retries_exhausted"
            assert entry.owner_kind == "vanilla"
            run_count = await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".sys_effects '
                "WHERE job_id = $1 AND kind = 'run' AND attempt = 1",
                source.job_id,
            )
            assert run_count == 1

            await conn.execute(
                f'UPDATE "{schema}".ops_decisions SET should_fail = FALSE WHERE decision_key = $1',
                "redrive-case",
            )
            outcome = await client.redrive_dead_letter(entry.dead_letter_id)
            assert outcome.status == "redriven", outcome
            clone_id = outcome.redriven_job_id
            assert clone_id is not None

            clone_status = await _wait_job_terminal(conn, schema, clone_id, workers=[worker])
            assert clone_status == "succeeded", clone_status
            clone_done = await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".sys_effects '
                "WHERE job_id = $1 AND kind = 'done' AND attempt = 1",
                clone_id,
            )
            assert clone_done == 1, "the redriven clone must execute on a real worker"

            closed = await client.get_dead_letter(entry.dead_letter_id)
            assert closed is not None
            assert closed.state == "redriven"
            assert closed.redriven_job_id == clone_id

            assert await client.retry_job(source.job_id) is False, (
                "a redriven source must not be retryable: the clone owns the re-run"
            )
            source_row = await conn.fetchrow(
                f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',
                source.job_id,
            )
            assert source_row is not None and source_row["status"] == "failed"
            pending_source = await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".jobs '
                "WHERE id = $1 AND status IN ('pending', 'scheduled', 'running')",
                source.job_id,
            )
            assert pending_source == 0

            counts = await assert_balanced(conn, schema, _DLQ_TAG)
            assert counts == {"failed": 1, "succeeded": 1}, counts
    finally:
        if worker is not None:
            reap(worker)


@pytest.mark.timeout(360)
async def test_watch_events_resumes_across_worker_churn_and_reports_retention_gap(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    worker_a: WorkerProc | None = None
    worker_b: WorkerProc | None = None
    replacement: WorkerProc | None = None
    consumer_task: asyncio.Task[None] | None = None
    try:
        worker_a, worker_a_id = await spawn_ready_worker(
            conn,
            pg_dsn,
            schema,
            "events-a",
            {
                "TASKQ_QUEUES": EVENT_QUEUE,
                "TASKQ_MAX_CONCURRENCY": "1",
                "TASKQ_LEADER_LEASE": "20.0",
            },
        )
        await wait_until(
            "worker events-a never became maintenance leader",
            lambda: _leader_is(conn, schema, worker_a_id),
            cap_secs=BOOT_READY_BOUND_S,
            interval_secs=0.1,
            workers=[worker_a],
        )
        await conn.execute(
            f'INSERT INTO "{schema}".ops_gates (gate_id) VALUES ($1), ($2)',
            "event-anchor",
            "event-wave",
        )

        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            job_ids: list[Any] = []
            anchor = await client.enqueue(
                event_churn_job,
                EventChurnPayload(gate="event-anchor"),
                tags=[_EVENT_TAG],
            )
            job_ids.append(anchor.job_id)
            await wait_for_running_actor_starts(
                conn,
                schema,
                _EVENT_TAG,
                want=1,
                description="the anchor job must occupy worker events-a",
                workers=[worker_a],
            )

            worker_b, _worker_b_id = await spawn_ready_worker(
                conn,
                pg_dsn,
                schema,
                "events-b",
                {
                    "TASKQ_QUEUES": EVENT_QUEUE,
                    "TASKQ_MAX_CONCURRENCY": "2",
                    "TASKQ_LEADER_LEASE": "20.0",
                },
            )

            for _ in range(4):
                handle = await client.enqueue(
                    event_churn_job,
                    EventChurnPayload(),
                    tags=[_EVENT_TAG],
                )
                job_ids.append(handle.job_id)

            processed: set[int] = set()
            first_seen: list[int] = []
            raw_deliveries: list[int] = []
            duplicate_deliveries: list[int] = []
            persisted_cursor = 0

            async with contextlib.aclosing(
                client.watch_events(after_id=0, poll_interval=0.05, batch_size=4)
            ) as stream:
                async for first_event in stream:
                    raw_deliveries.append(first_event.event_id)
                    processed.add(first_event.event_id)
                    first_seen.append(first_event.event_id)
                    break

            async def _consume() -> None:
                nonlocal persisted_cursor
                async with contextlib.aclosing(
                    client.watch_events(after_id=persisted_cursor, poll_interval=0.05, batch_size=5)
                ) as stream:
                    async for event in stream:
                        raw_deliveries.append(event.event_id)
                        if event.event_id in processed:
                            duplicate_deliveries.append(event.event_id)
                        else:
                            processed.add(event.event_id)
                            first_seen.append(event.event_id)
                        persisted_cursor = max(persisted_cursor, event.event_id)

            consumer_task = asyncio.create_task(_consume())

            for _ in range(8):
                handle = await client.enqueue(
                    event_churn_job,
                    EventChurnPayload(gate="event-wave"),
                    tags=[_EVENT_TAG],
                )
                job_ids.append(handle.job_id)

            await wait_for_running_actor_starts(
                conn,
                schema,
                _EVENT_TAG,
                want=3,
                description="the second wave must keep worker events-b busy before the kill",
                workers=[worker_a, worker_b],
            )
            assert worker_b.proc.poll() is None
            worker_b.proc.kill()
            rc = worker_b.proc.wait(timeout=10)
            assert rc == -9, f"worker events-b exited {rc}, not via SIGKILL"
            reap(worker_b)
            worker_b = None

            replacement, _replacement_id = await spawn_ready_worker(
                conn,
                pg_dsn,
                schema,
                "events-c",
                {
                    "TASKQ_QUEUES": EVENT_QUEUE,
                    "TASKQ_MAX_CONCURRENCY": "2",
                    "TASKQ_LEADER_LEASE": "20.0",
                },
            )

            await conn.execute(
                f'UPDATE "{schema}".ops_gates SET released = TRUE WHERE gate_id = ANY($1::text[])',
                ["event-anchor", "event-wave"],
            )
            counts = await assert_balanced(conn, schema, _EVENT_TAG)
            assert counts == {"succeeded": len(job_ids)}, (
                f"the churned fleet did not complete every job: {counts}"
            )
            killed_attempts = await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".jobs '
                "WHERE tags @> ARRAY[$1::text] AND attempt >= 2",
                _EVENT_TAG,
            )
            assert killed_attempts >= 2, (
                "the SIGKILL must interrupt both jobs occupying worker events-b; "
                f"only {killed_attempts} jobs reached a replacement attempt"
            )

            async def _expected_event_ids() -> list[int]:
                rows = await conn.fetch(
                    f'SELECT e.id::bigint AS id FROM "{schema}".job_events e '
                    f'JOIN "{schema}".jobs j ON j.id = e.job_id '
                    "WHERE j.tags @> ARRAY[$1::text] ORDER BY e.id",
                    _EVENT_TAG,
                )
                return [int(row["id"]) for row in rows]

            expected_ids = await _expected_event_ids()
            assert expected_ids, "the churned fleet must have written job events"

            async def _caught_up() -> bool:
                current = await _expected_event_ids()
                return bool(current) and set(current) <= processed

            await wait_until(
                "the consumer never caught up to every committed event",
                _caught_up,
                cap_secs=120.0,
                interval_secs=0.1,
                workers=[worker_a, replacement],
            )
            expected_ids = await _expected_event_ids()

            assert set(processed) == set(expected_ids), (
                "the resumable feed lost or invented committed events: "
                f"missing={sorted(set(expected_ids) - processed)} "
                f"extra={sorted(processed - set(expected_ids))}"
            )
            assert first_seen == expected_ids, (
                "delivery must be ordered by monotonic event_id with no gaps: "
                f"first_seen={first_seen[:20]} expected={expected_ids[:20]}"
            )
            assert duplicate_deliveries, (
                "the restarted cursor must redeliver at least the unpersisted event"
            )
            assert duplicate_deliveries[0] == expected_ids[0], duplicate_deliveries
            counts_by_id = Counter(raw_deliveries)
            assert max(counts_by_id.values()) >= 2, counts_by_id
            assert set(counts_by_id) == set(expected_ids)

            assert consumer_task is not None
            consumer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await consumer_task
            consumer_task = None

            stale_cursor = first_seen[0]
            await conn.execute(
                f'UPDATE "{schema}".job_events '
                "SET occurred_at = clock_timestamp() - interval '365 days' "
                "WHERE job_id = ANY($1::uuid[])",
                job_ids,
            )
            deleted = await PostgresBackend.sweep_expired_events(
                conn,
                schema=schema,
                retention=timedelta(days=1),
                batch_size=5000,
            )
            assert deleted == len(expected_ids), (
                f"retention sweep deleted {deleted} of {len(expected_ids)} events"
            )

            async with contextlib.aclosing(
                client.watch_events(after_id=stale_cursor, poll_interval=0.05)
            ) as stream:
                with pytest.raises(EventRetentionGapError) as exc_info:
                    await anext(stream)
            error = exc_info.value
            assert error.cursor == stale_cursor
            assert error.pruned_through_id == expected_ids[-1]
    finally:
        if consumer_task is not None:
            consumer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await consumer_task
        reap_workers([w for w in (replacement, worker_b, worker_a) if w is not None])
