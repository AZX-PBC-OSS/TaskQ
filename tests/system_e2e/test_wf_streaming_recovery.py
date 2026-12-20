"""Multi-process proofs for streaming chain durability and crash recovery on
real PostgreSQL.

Four assembled scenarios run against real worker subprocesses:

1. Caller-owned ``conn=`` staging: application writes, emitted chain children,
   edges, and the cursor checkpoint commit together on a real worker, while an
   aborted caller transaction rolls back all of them with zero leaked rows and
   no cursor advancement.
2. ``max_in_flight`` backpressure: the saturated chain source parks with the
   durable backpressure marker without spending a retry or a generic snooze,
   wakes when a committed child terminal frees capacity, and resumes from its
   persisted cursor to emit the remaining page exactly once.
3. ``chain_barrier`` conservation under worker SIGKILL: killing the worker mid
   chain lets a survivor reclaim the interrupted node, finish every emitted
   record, settle the barrier exactly once, and deliver the conserved summary
   downstream.
4. A separate fail-closed branch-failure case: a permanently failed chain branch
   fences the barrier as ``failed_parent`` without firing it, and the downstream
   commit node never runs.

Detailed caller-transaction, parking, and barrier edge-case matrices stay in
``tests/test_wf_emit_caller_transaction.py``,
``tests/test_wf_emit_parking_controls.py``, and
``tests/test_wf_chain_barrier_runtime.py``. Streaming proofs here never fork a
graph; static-DAG fork and review proofs live in their own system module.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

from pathlib import Path
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing.fixtures import ModulePgSchema
from tests.system_e2e._harness import WorkerProc, reap_workers, wait_until
from tests.system_e2e._wf_recovery_app import (
    BARRIER_KILL_RECORDS,
    COMPILED,
    PARKING_BOUND,
    STAGE_RECORD_COUNT,
    STREAM_BARRIER_FAILURE_WORKFLOW,
    STREAM_BARRIER_KILL_WORKFLOW,
    STREAM_COMMIT_WORKFLOW,
    STREAM_PARKING_WORKFLOW,
    STREAM_ROLLBACK_WORKFLOW,
    StreamStagePayload,
)
from tests.system_e2e._wf_recovery_support import create_flow as _create_flow
from tests.system_e2e._wf_recovery_support import (
    edge_count,
    events,
    flow_nodes_by_key,
    flow_root_row,
    json_object,
    kill_worker,
    release_gate,
    reset_scenario_schema,
    spawn_recovery_worker,
    wait_events,
    wait_root_status,
)
from tests.system_e2e._wf_recovery_support import open_conn as _open_conn
from tests.system_e2e._wf_recovery_support import wait_leader as _wait_leader

pytestmark = [pytest.mark.system, pytest.mark.integration]


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_scenario_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


async def _stage_rows(conn: asyncpg.Connection, schema: str, flow_id: Any) -> list[str]:
    rows = await conn.fetch(
        f'SELECT item FROM "{schema}".wf_recovery_staging WHERE flow_id = $1 ORDER BY item',
        flow_id,
    )
    return [str(row["item"]) for row in rows]


async def _join_fire_count(conn: asyncpg.Connection, schema: str, barrier_id: Any) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".wf_join_fire WHERE join_job_id = $1',
            barrier_id,
        )
    )


async def _source_ledger(
    conn: asyncpg.Connection, schema: str, flow_id: Any, step_key: str
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f'SELECT status::text AS status, attempt, claim_epoch FROM "{schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = $2 ORDER BY attempt, claim_epoch, created_at, id",
        flow_id,
        step_key,
    )
    return [dict(row) for row in rows]


@pytest.mark.timeout(300)
async def test_caller_owned_transaction_commits_and_rolls_back_atomically(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker, _wid = await spawn_recovery_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "stream-stage",
                gates_dir=gates_dir,
                log_sink=tmp_path / "stream-stage.log",
            )
            workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        committed = await _create_flow(
            module_pg_pool,
            schema,
            COMPILED[STREAM_COMMIT_WORKFLOW],
            input=StreamStagePayload(mode="commit"),
        )
        await wait_root_status(conn, schema, committed.flow_id, "succeeded", workers=workers)
        assert await _stage_rows(conn, schema, committed.flow_id) == ["staged-commit"]
        committed_records = await flow_nodes_by_key(conn, schema, committed.flow_id, "record")
        assert [int(row["map_index"]) for row in committed_records] == list(
            range(STAGE_RECORD_COUNT)
        )
        assert all(row["status"] == "succeeded" for row in committed_records)
        assert await edge_count(conn, schema, committed.flow_id) == STAGE_RECORD_COUNT
        committed_source = await flow_nodes_by_key(conn, schema, committed.flow_id, "source")
        assert len(committed_source) == 1
        assert json_object(committed_source[0]["metadata"])["emit_cursor"] == {"page": 0}
        committed_events = await events(conn, schema, flow_id=committed.flow_id)
        record_events = [row for row in committed_events if row["event"] == "stage_record"]
        assert sorted(row["map_index"] for row in record_events) == list(range(STAGE_RECORD_COUNT))

        rolled_back = await _create_flow(
            module_pg_pool,
            schema,
            COMPILED[STREAM_ROLLBACK_WORKFLOW],
            input=StreamStagePayload(mode="rollback"),
        )
        await wait_root_status(conn, schema, rolled_back.flow_id, "failed", workers=workers)
        rollback_source = await flow_nodes_by_key(conn, schema, rolled_back.flow_id, "source")
        assert len(rollback_source) == 1
        assert rollback_source[0]["status"] == "failed"
        assert rollback_source[0]["error_class"] == "StagingAbortError"
        assert json_object(rollback_source[0]["metadata"]).get("emit_cursor") is None
        assert await _stage_rows(conn, schema, rolled_back.flow_id) == []
        assert await flow_nodes_by_key(conn, schema, rolled_back.flow_id, "record") == []
        assert await edge_count(conn, schema, rolled_back.flow_id) == 0
        assert not await events(conn, schema, flow_id=rolled_back.flow_id, event="stage_record")
        assert (await flow_root_row(conn, schema, rolled_back.flow_id))["status"] == "failed"
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


@pytest.mark.timeout(300)
async def test_backpressure_parks_without_retry_spend_and_resumes_from_cursor(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker, _wid = await spawn_recovery_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "stream-parking",
                gates_dir=gates_dir,
                log_sink=tmp_path / "stream-parking.log",
            )
            workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        run = await _create_flow(module_pg_pool, schema, COMPILED[STREAM_PARKING_WORKFLOW])
        parked = await wait_until(
            "the saturated chain source parked on max_in_flight",
            lambda: _parked_source(conn, schema, run.flow_id),
            cap_secs=60.0,
            workers=workers,
        )
        source = parked
        await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="parking_child_start",
            predicate=lambda rows: {row["map_index"] for row in rows} >= {0, 1},
            description="both page-zero children were running under the bound",
            workers=workers,
        )
        metadata = json_object(source["metadata"])
        assert source["status"] == "scheduled"
        assert source["scheduled_at"] is not None
        assert (source["attempt"], source["snooze_count"]) == (0, 0)
        assert source["locked_by_worker"] is None
        assert source["lock_expires_at"] is None
        assert source["last_heartbeat_at"] is None
        assert metadata.get("blocking_reason") == "backpressure"
        assert metadata["wf_emit_backpressure"]["deferrals"] == 1
        assert metadata["wf_source_logical_attempt"] == 1

        ledger_at_park = await _source_ledger(conn, schema, run.flow_id, "source")
        assert [(row["status"], row["attempt"]) for row in ledger_at_park] == [("awaited", 1)]
        observed_at_park = await events(conn, schema, flow_id=run.flow_id)
        enter_pages = [
            (row["detail"]["page"], row["attempt"])
            for row in observed_at_park
            if row["event"] == "parking_source_enter"
        ]
        assert enter_pages == [(0, 1), (1, 1)], observed_at_park
        emitted_pages = [
            row["detail"]["page"]
            for row in observed_at_park
            if row["event"] == "parking_source_emitted"
        ]
        assert emitted_pages == [0]
        assert sorted(
            int(row["map_index"])
            for row in observed_at_park
            if row["event"] == "parking_child_start"
        ) == [0, 1]

        release_gate(gates_dir, "parking-child", run.flow_id)
        final_source = await wait_until(
            "the resumed source succeeded while its page-one child held the run live",
            lambda: _succeeded_source(conn, schema, run.flow_id),
            workers=workers,
        )
        await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="parking_child_start",
            predicate=lambda rows: any(row["map_index"] == PARKING_BOUND for row in rows),
            description="the resumed page-one child entered its live-root gate",
            workers=workers,
        )
        assert (await flow_root_row(conn, schema, run.flow_id))["status"] == "running"
        final_metadata = json_object(final_source["metadata"])
        assert final_source["status"] == "succeeded"
        assert final_source["attempt"] == 1
        assert final_source["snooze_count"] == 0
        assert final_metadata.get("blocking_reason") is None
        assert final_metadata["wf_emit_backpressure"]["deferrals"] == 1
        assert final_metadata["wf_source_logical_attempt"] == 1
        assert final_metadata["emit_cursor"] == {"page": 1}

        ledger = await _source_ledger(conn, schema, run.flow_id, "source")
        assert [row for row in ledger if row["status"] == "failed"] == []
        assert [(row["status"], row["attempt"]) for row in ledger] == [
            ("awaited", 1),
            ("succeeded", 1),
        ]

        observed = await events(conn, schema, flow_id=run.flow_id)
        assert [
            (row["detail"]["page"], row["attempt"])
            for row in observed
            if row["event"] == "parking_source_enter"
        ] == [(0, 1), (1, 1), (1, 1)]
        assert [
            row["detail"]["page"] for row in observed if row["event"] == "parking_source_emitted"
        ] == [0, 1]
        children = await flow_nodes_by_key(conn, schema, run.flow_id, "record")
        assert [int(row["map_index"]) for row in children] == [0, 1, 2, 3]
        resumed_child = next(row for row in children if int(row["map_index"]) == PARKING_BOUND)
        assert resumed_child["status"] == "running"

        release_gate(gates_dir, "parking-resumed", run.flow_id)
        await wait_root_status(conn, schema, run.flow_id, "succeeded", workers=workers)
        children = await flow_nodes_by_key(conn, schema, run.flow_id, "record")
        assert all(row["status"] == "succeeded" for row in children)
        observed = await events(conn, schema, flow_id=run.flow_id)
        assert sorted(
            int(row["map_index"]) for row in observed if row["event"] == "parking_child_done"
        ) == [0, 1, 2, 3]
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


async def _parked_source(
    conn: asyncpg.Connection, schema: str, flow_id: Any
) -> asyncpg.Record | None:
    rows = await flow_nodes_by_key(conn, schema, flow_id, "source")
    if not rows:
        return None
    row = rows[0]
    metadata = json_object(row["metadata"])
    if (
        row["status"] == "scheduled"
        and row["scheduled_at"] is not None
        and metadata.get("blocking_reason") == "backpressure"
    ):
        return row
    return None


async def _succeeded_source(
    conn: asyncpg.Connection, schema: str, flow_id: Any
) -> asyncpg.Record | None:
    rows = await flow_nodes_by_key(conn, schema, flow_id, "source")
    if rows and rows[0]["status"] == "succeeded":
        return rows[0]
    return None


async def _ungated_records_settled(conn: asyncpg.Connection, schema: str, flow_id: Any) -> bool:
    rows = await flow_nodes_by_key(conn, schema, flow_id, "record")
    settled = {int(row["map_index"]) for row in rows if row["status"] == "succeeded"}
    return settled >= {0, 2}


@pytest.mark.timeout(360)
async def test_chain_barrier_conserves_records_across_worker_sigkill(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            for index in range(2):
                worker, _wid = await spawn_recovery_worker(
                    spawn_conn,
                    pg_dsn,
                    schema,
                    f"barrier-kill-{index}",
                    gates_dir=gates_dir,
                    log_sink=tmp_path / f"barrier-kill-{index}.log",
                )
                workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        run = await _create_flow(module_pg_pool, schema, COMPILED[STREAM_BARRIER_KILL_WORKFLOW])
        gated = await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="kill_chain_record_start",
            predicate=lambda rows: any(
                row["map_index"] == 1 and row["attempt"] == 1 for row in rows
            ),
            description="the gated chain record was claimed on a real worker",
            workers=workers,
        )
        gated_entry = next(row for row in gated if row["map_index"] == 1 and row["attempt"] == 1)
        await wait_until(
            "the ungated chain records settled before the worker kill",
            lambda: _ungated_records_settled(conn, schema, run.flow_id),
            workers=workers,
        )
        victim_pid = int(gated_entry["detail"]["pid"])
        victim = next(
            (worker for worker in workers if worker.proc.pid == victim_pid),
            None,
        )
        assert victim is not None, f"no spawned worker owns the gated record pid {victim_pid}"
        await kill_worker(victim)
        live_workers = [worker for worker in workers if worker is not victim]

        await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="kill_chain_record_start",
            predicate=lambda rows: any(
                row["map_index"] == 1 and row["attempt"] == 2 for row in rows
            ),
            description="a surviving worker reclaimed the interrupted chain record",
            workers=live_workers,
            cap_secs=90.0,
        )
        interrupted = await flow_nodes_by_key(conn, schema, run.flow_id, "record")
        killed_row = next(row for row in interrupted if int(row["map_index"]) == 1)
        assert killed_row["status"] == "running"
        assert killed_row["lock_expires_at"] is not None
        barrier_rows = await flow_nodes_by_key(conn, schema, run.flow_id, "source.barrier")
        assert len(barrier_rows) == 1
        assert json_object(barrier_rows[0]["metadata"]).get("blocking_reason") == "chain_barrier"
        assert not await events(conn, schema, flow_id=run.flow_id, event="barrier_commit")

        release_gate(gates_dir, "barrier-reclaimed", run.flow_id)
        commit_events = await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="barrier_commit",
            predicate=lambda rows: len(rows) == 1,
            description="the barrier settled and its downstream commit ran once",
            workers=live_workers,
        )
        await wait_root_status(conn, schema, run.flow_id, "succeeded", workers=live_workers)

        summary = commit_events[0]["detail"]
        assert summary["source_key"] == "source"
        assert summary["emitted_records"] == len(BARRIER_KILL_RECORDS)
        assert summary["succeeded_records"] == len(BARRIER_KILL_RECORDS)
        assert summary["failed_records"] == 0
        assert summary["cancelled_records"] == 0
        assert summary["cursor"] == {"page": 0}

        records = await flow_nodes_by_key(conn, schema, run.flow_id, "record")
        assert [int(row["map_index"]) for row in records] == list(BARRIER_KILL_RECORDS)
        assert all(row["status"] == "succeeded" for row in records)
        recovered = next(row for row in records if int(row["map_index"]) == 1)
        assert recovered["attempt"] == 2

        starts = await events(conn, schema, flow_id=run.flow_id, event="kill_chain_record_start")
        record_one_starts = [row for row in starts if row["map_index"] == 1]
        assert sorted(row["attempt"] for row in record_one_starts) == [1, 2]
        recovered_start = next(row for row in record_one_starts if row["attempt"] == 2)
        assert int(recovered_start["detail"]["pid"]) != victim_pid
        record_one_done = [
            row
            for row in await events(
                conn, schema, flow_id=run.flow_id, event="kill_chain_record_done"
            )
            if row["map_index"] == 1
        ]
        assert len(record_one_done) == 1
        assert int(record_one_done[0]["detail"]["pid"]) != victim_pid
        all_done = await events(conn, schema, flow_id=run.flow_id, event="kill_chain_record_done")
        assert sorted(row["map_index"] for row in all_done) == list(BARRIER_KILL_RECORDS)

        barrier = (await flow_nodes_by_key(conn, schema, run.flow_id, "source.barrier"))[0]
        assert barrier["status"] == "succeeded"
        assert await _join_fire_count(conn, schema, barrier["id"]) == 1
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


@pytest.mark.timeout(300)
async def test_chain_barrier_fails_closed_on_branch_failure(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker, _wid = await spawn_recovery_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "barrier-failure",
                gates_dir=gates_dir,
                log_sink=tmp_path / "barrier-failure.log",
            )
            workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        run = await _create_flow(module_pg_pool, schema, COMPILED[STREAM_BARRIER_FAILURE_WORKFLOW])
        await wait_root_status(conn, schema, run.flow_id, "failed", workers=workers)
        records = await flow_nodes_by_key(conn, schema, run.flow_id, "record")
        assert [int(row["map_index"]) for row in records] == [0, 1]
        by_index = {int(row["map_index"]): row for row in records}
        assert by_index[0]["status"] == "succeeded"
        failed = by_index[1]
        assert failed["status"] == "failed"
        assert failed["error_class"] == "BranchFailureError"

        barrier = (await flow_nodes_by_key(conn, schema, run.flow_id, "source.barrier"))[0]
        barrier_meta = json_object(barrier["metadata"])
        assert barrier["status"] != "succeeded"
        assert barrier_meta["blocking_reason"] == "failed_parent"
        assert barrier_meta["failed_step"] == "record"
        assert barrier_meta["failed_parent"] == str(failed["id"])
        assert await _join_fire_count(conn, schema, barrier["id"]) == 0

        commit = (await flow_nodes_by_key(conn, schema, run.flow_id, "commit"))[0]
        assert commit["status"] == "pending"
        assert not await events(conn, schema, flow_id=run.flow_id, event="barrier_commit")
        assert (await flow_root_row(conn, schema, run.flow_id))["status"] == "failed"
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()
