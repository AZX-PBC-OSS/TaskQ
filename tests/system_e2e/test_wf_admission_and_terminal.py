"""Multi-process proofs for workflow admission, terminal hooks, and run
reservations on real PostgreSQL.

Four assembled scenarios run against real worker subprocesses:

1. Windowed ``unique_for`` racing ``max_active_runs`` under concurrent
   producers: same-identity creates deduplicate against the active run without
   consuming capacity; distinct fresh identities race the single active slot and
   both are refused; after the holder finishes, a second create for the
   same identity still deduplicates against the terminal run inside the window
   while fresh identities race the freed slot again.
2. ``on_terminal`` fires once for the failed first epoch and fires once more
   after ``retry_workflow_node`` reopens the run for a successful second epoch.
3. ``run_reservations`` stays held across a HITL ``wait_signal``, a durable
   timer, and a worker SIGKILL through lease expiry and reclaim, releasing only
   when the run terminalizes; a competing run is denied throughout.
4. A child flow whose runtime-resolved chain reservation collides with its live
   ancestor's bucket fails with ``RunReservationAncestorConflictError`` (the
   static spawn refusal is proven in the same parent run) and wakes the parent
   join with ``ChildFailed``.

Detailed validation, admission, terminal-hook, and run-reservation edge-case
matrices stay in the fast unit and integration suites
(``tests/test_wf_unique_for.py``, ``tests/test_wf_max_active_runs.py``,
``tests/test_wf_on_terminal_hook.py``, ``tests/test_wf_run_reservations_*.py``);
this module covers only the assembled multi-process composition.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq.exceptions import MaxActiveRunsExceededError
from taskq.testing.fixtures import ModulePgSchema
from taskq.workflows import HitlClient, RunClaim, retry_workflow_node
from tests.system_e2e._harness import WorkerProc, reap_workers, wait_until
from tests.system_e2e._wf_recovery_app import (
    ADMISSION_WORKFLOW,
    CHILD_SHARED_RESERVATION_BASE,
    CHILD_STATIC_BUCKET_NAME,
    COMPILED,
    RESERVATION_BUCKET_NAME,
    RESERVATION_CHILD_DYNAMIC_WORKFLOW,
    RESERVATION_CHILD_STATIC_WORKFLOW,
    RESERVATION_COMPETITOR_WORKFLOW,
    RESERVATION_PARENT_WORKFLOW,
    RESERVATION_WORKFLOW,
    TERMINAL_EFFECT_ACTOR,
    TERMINAL_HOOK_WORKFLOW,
    AdmissionPayload,
    ChildReservationPayload,
)
from tests.system_e2e._wf_recovery_support import create_flow as _create_flow
from tests.system_e2e._wf_recovery_support import (
    events,
    flow_nodes_by_key,
    flow_root_ids,
    flow_root_row,
    json_object,
    kill_worker,
    release_gate,
    reset_scenario_schema,
    seats,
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


async def _attempt_create(
    pool: asyncpg.Pool,
    schema: str,
    compiled: Any,
    identity_key: str,
) -> RunClaim:
    return await _create_flow(
        pool,
        schema,
        compiled,
        input=AdmissionPayload(gate="hold"),
        identity_key=identity_key,
    )


@pytest.mark.timeout(300)
async def test_windowed_unique_for_races_max_active_runs(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    compiled = COMPILED[ADMISSION_WORKFLOW]
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker, _wid = await spawn_recovery_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "admission-0",
                gates_dir=gates_dir,
                log_sink=tmp_path / "admission-0.log",
            )
            workers.append(worker)

        initial = await _attempt_create(module_pg_pool, schema, compiled, "tenant-alpha")
        assert initial.created and initial.dedup_reason is None
        await wait_events(
            conn,
            schema,
            flow_id=initial.flow_id,
            event="admission_work_start",
            predicate=lambda rows: len(rows) == 1,
            description="the initial active run entered its body",
            workers=workers,
        )

        duplicate_results = await asyncio.gather(
            *(_attempt_create(module_pg_pool, schema, compiled, "tenant-alpha") for _ in range(3)),
            return_exceptions=True,
        )
        assert all(isinstance(result, RunClaim) for result in duplicate_results), (
            f"same-identity racers surfaced a non-claim result: {duplicate_results!r}"
        )
        for result in duplicate_results:
            assert isinstance(result, RunClaim)
            assert result.created is False
            assert result.dedup_reason == "unique_for"
            assert result.flow_id == initial.flow_id
        assert await flow_root_ids(conn, schema, ADMISSION_WORKFLOW) == [initial.flow_id]

        blocked_at_cap = await asyncio.gather(
            _attempt_create(module_pg_pool, schema, compiled, "tenant-beta"),
            _attempt_create(module_pg_pool, schema, compiled, "tenant-gamma"),
            return_exceptions=True,
        )
        refused_at_cap = [
            result for result in blocked_at_cap if isinstance(result, MaxActiveRunsExceededError)
        ]
        assert len(refused_at_cap) == 2, (
            f"fresh identities were not both refused while the slot was full: {blocked_at_cap!r}"
        )
        assert all(
            error.workflow == ADMISSION_WORKFLOW
            and (error.active_runs, error.max_active_runs) == (1, 1)
            for error in refused_at_cap
        )
        assert len(await flow_root_ids(conn, schema, ADMISSION_WORKFLOW)) == 1

        release_gate(gates_dir, "admission", initial.flow_id)
        await wait_root_status(conn, schema, initial.flow_id, "succeeded", workers=workers)

        terminal_duplicate = await _attempt_create(module_pg_pool, schema, compiled, "tenant-alpha")
        assert terminal_duplicate.created is False
        assert terminal_duplicate.dedup_reason == "unique_for"
        assert terminal_duplicate.flow_id == initial.flow_id
        assert terminal_duplicate.status == "succeeded"
        assert len(await flow_root_ids(conn, schema, ADMISSION_WORKFLOW)) == 1

        freed = await asyncio.gather(
            _attempt_create(module_pg_pool, schema, compiled, "tenant-delta"),
            _attempt_create(module_pg_pool, schema, compiled, "tenant-epsilon"),
            return_exceptions=True,
        )
        accepted_again = [result for result in freed if isinstance(result, RunClaim)]
        refused_again = [
            result for result in freed if isinstance(result, MaxActiveRunsExceededError)
        ]
        assert len(accepted_again) == 1 and len(refused_again) == 1, (
            f"the freed cap did not admit exactly one fresh identity: {freed!r}"
        )
        second_winner = accepted_again[0]
        assert second_winner.created is True
        release_gate(gates_dir, "admission", second_winner.flow_id)
        await wait_root_status(conn, schema, second_winner.flow_id, "succeeded", workers=workers)

        roots = await flow_root_ids(conn, schema, ADMISSION_WORKFLOW)
        assert len(roots) == 2
        for flow_id in roots:
            observed = await events(conn, schema, flow_id=flow_id)
            starts = [row for row in observed if row["event"] == "admission_work_start"]
            done = [row for row in observed if row["event"] == "admission_work_done"]
            assert len(starts) == 1 and len(done) == 1, (
                f"run {flow_id} executed its body outside the admitted run: {observed!r}"
            )
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


@pytest.mark.timeout(300)
async def test_on_terminal_fires_once_per_epoch_and_again_after_retry(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    compiled = COMPILED[TERMINAL_HOOK_WORKFLOW]
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker, _wid = await spawn_recovery_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "terminal-hook",
                gates_dir=gates_dir,
                log_sink=tmp_path / "terminal-hook.log",
            )
            workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        claim = await _create_flow(module_pg_pool, schema, compiled)
        await wait_root_status(conn, schema, claim.flow_id, "failed", workers=workers)
        first_hooks = await wait_events(
            conn,
            schema,
            flow_id=claim.flow_id,
            event="terminal_hook",
            predicate=lambda rows: len(rows) == 1,
            description="the failed first epoch delivered its terminal hook once",
            workers=workers,
            cap_secs=60.0,
        )
        assert first_hooks[0]["detail"]["run_epoch"] == 1
        assert first_hooks[0]["detail"]["outcome"] == "failed"
        assert first_hooks[0]["detail"]["failed_node_key"] == "leaf"
        assert first_hooks[0]["detail"]["terminal_node_key"] == "leaf"

        effect_jobs_first = await wait_until(
            "the first epoch terminal hook job reached succeeded",
            lambda: _succeeded_effect_jobs(conn, schema, claim.flow_id, 1),
            workers=workers,
        )
        assert len(effect_jobs_first) == 1
        outbox_first = await conn.fetch(
            f'SELECT id, delivered, bindings FROM "{schema}".wf_outbox WHERE flow_id = $1',
            claim.flow_id,
        )
        assert len(outbox_first) == 1 and outbox_first[0]["delivered"] is True

        reopened = await retry_workflow_node(
            module_pg_pool,
            schema=schema,
            flow_id=claim.flow_id,
            node_key="leaf",
            reason="open the next terminal epoch",
            principal="system-e2e",
        )
        assert reopened == 1
        root = await flow_root_row(conn, schema, claim.flow_id)
        assert root["run_epoch"] == 2
        assert root["status"] in ("running", "succeeded")

        await wait_root_status(conn, schema, claim.flow_id, "succeeded", workers=workers)
        hooks = await wait_events(
            conn,
            schema,
            flow_id=claim.flow_id,
            event="terminal_hook",
            predicate=lambda rows: len(rows) == 2,
            description="the reopened second epoch delivered its own terminal hook",
            workers=workers,
        )
        assert [row["detail"]["run_epoch"] for row in hooks] == [1, 2]
        assert [row["detail"]["outcome"] for row in hooks] == ["failed", "succeeded"]
        assert hooks[1]["detail"]["failed_node_key"] is None
        assert hooks[1]["detail"]["terminal_node_key"] == "leaf"

        leaf_starts = await events(conn, schema, flow_id=claim.flow_id, event="terminal_leaf_start")
        assert [row["attempt"] for row in leaf_starts] == [1, 2]
        leaf_done = await events(conn, schema, flow_id=claim.flow_id, event="terminal_leaf_done")
        assert [row["attempt"] for row in leaf_done] == [2]

        effect_jobs = await wait_until(
            "both epoch terminal hook jobs reached succeeded",
            lambda: _succeeded_effect_jobs(conn, schema, claim.flow_id, 2),
            workers=workers,
        )
        assert len(effect_jobs) == 2
        outbox = await conn.fetch(
            f'SELECT delivered, bindings FROM "{schema}".wf_outbox WHERE flow_id = $1 '
            "ORDER BY created_at",
            claim.flow_id,
        )
        assert len(outbox) == 2
        assert all(row["delivered"] is True for row in outbox)
        epochs = sorted(int(json_object(row["bindings"])["payload"]["run_epoch"]) for row in outbox)
        assert epochs == [1, 2]
        keys = {str(json_object(row["bindings"])["wf_effect_key"]) for row in outbox}
        assert len(keys) == 2
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


@pytest.mark.timeout(420)
async def test_run_reservation_held_across_human_timer_and_worker_sigkill(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    lifecycle = COMPILED[RESERVATION_WORKFLOW]
    competitor_flow = COMPILED[RESERVATION_COMPETITOR_WORKFLOW]
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            for index in range(2):
                worker, _wid = await spawn_recovery_worker(
                    spawn_conn,
                    pg_dsn,
                    schema,
                    f"reservation-{index}",
                    gates_dir=gates_dir,
                    log_sink=tmp_path / f"reservation-{index}.log",
                )
                workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        run = await _create_flow(module_pg_pool, schema, lifecycle)
        await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="human_holding",
            predicate=lambda rows: bool(rows),
            description="the run entered its HITL hold",
            workers=workers,
        )
        hitl = HitlClient(module_pg_pool, schema)
        holds = await wait_until(
            "the HITL hold is a durable row",
            lambda: _run_holds(hitl, run.flow_id),
            workers=workers,
        )
        assert {hold.node_key for hold in holds} == {"wait_human"}
        assert await seats(conn, schema, run.flow_id) == [(RESERVATION_BUCKET_NAME, 0)]

        competitor = await _create_flow(module_pg_pool, schema, competitor_flow)
        await wait_until(
            "the competing run was denied the held reservation bucket",
            lambda: _blocked(conn, schema, competitor.flow_id, "compete"),
            cap_secs=45.0,
            workers=workers,
        )
        assert await seats(conn, schema, run.flow_id) == [(RESERVATION_BUCKET_NAME, 0)]
        assert await seats(conn, schema, competitor.flow_id) == []
        assert not await events(
            conn, schema, flow_id=competitor.flow_id, event="competitor_started"
        )

        resolved = await hitl.resolve(holds[0].hold_id, {"verdict": "approved"})
        assert resolved.status == "delivered", resolved
        delivered = await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="human_delivered",
            predicate=lambda rows: len(rows) == 1,
            description="the resumed node consumed the approved decision",
            workers=workers,
        )
        assert delivered[0]["detail"]["verdict"] == "approved"
        assert delivered[0]["detail"]["expired"] is False
        assert delivered[0]["attempt"] >= 2

        await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="timer_holding",
            predicate=lambda rows: bool(rows),
            description="the run's timer node entered its durable timer hold",
            workers=workers,
        )
        await wait_until(
            "the durable timer hold row is standing",
            lambda: _standing_timer(conn, schema, run.flow_id),
            workers=workers,
        )
        assert await seats(conn, schema, run.flow_id) == [(RESERVATION_BUCKET_NAME, 0)]
        assert await seats(conn, schema, competitor.flow_id) == []

        woken = await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="timer_woken",
            predicate=lambda rows: len(rows) == 1,
            description="the durable timer woke the node",
            workers=workers,
            cap_secs=60.0,
        )
        assert woken[0]["detail"]["fired_by"] == "timer"

        entered = await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="crash_target_entered",
            predicate=lambda rows: any(row["attempt"] == 1 for row in rows),
            description="the run's crash target was claimed",
            workers=workers,
        )
        first_entry = next(row for row in entered if row["attempt"] == 1)
        victim_pid = int(first_entry["detail"]["pid"])
        victim = next(
            (worker for worker in workers if worker.proc.pid == victim_pid),
            None,
        )
        assert victim is not None, f"no spawned worker owns the crash target pid {victim_pid}"
        assert await seats(conn, schema, run.flow_id) == [(RESERVATION_BUCKET_NAME, 0)]
        assert not await events(
            conn, schema, flow_id=competitor.flow_id, event="competitor_started"
        )

        await kill_worker(victim)
        live_workers = [worker for worker in workers if worker is not victim]
        assert await seats(conn, schema, run.flow_id) == [(RESERVATION_BUCKET_NAME, 0)]
        assert await seats(conn, schema, competitor.flow_id) == []

        await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="crash_target_entered",
            predicate=lambda rows: any(row["attempt"] == 2 for row in rows),
            description="a surviving worker reclaimed and re-entered the interrupted node",
            workers=live_workers,
            cap_secs=90.0,
        )
        reclaimed = await events(conn, schema, flow_id=run.flow_id, event="crash_target_entered")
        second_entry = next(row for row in reclaimed if row["attempt"] == 2)
        assert int(second_entry["detail"]["pid"]) != victim_pid
        interrupted = await flow_nodes_by_key(conn, schema, run.flow_id, "crash_target")
        assert len(interrupted) == 1
        assert interrupted[0]["status"] == "running"
        assert interrupted[0]["lock_expires_at"] is not None
        assert await seats(conn, schema, run.flow_id) == [(RESERVATION_BUCKET_NAME, 0)]
        assert not await events(
            conn, schema, flow_id=competitor.flow_id, event="competitor_started"
        )

        release_gate(gates_dir, "reservation-reclaimed", run.flow_id)
        done = await wait_events(
            conn,
            schema,
            flow_id=run.flow_id,
            event="crash_target_done",
            predicate=lambda rows: len(rows) == 1,
            description="the reclaimed node finished after the SIGKILL",
            workers=live_workers,
        )
        assert done[0]["attempt"] == 2
        assert int(done[0]["detail"]["pid"]) != victim_pid
        await wait_root_status(conn, schema, run.flow_id, "succeeded", workers=live_workers)
        await wait_until(
            "the finished run released its reservation seat",
            lambda: _seats_released(conn, schema, run.flow_id),
            cap_secs=30.0,
            workers=live_workers,
        )

        await wait_events(
            conn,
            schema,
            flow_id=competitor.flow_id,
            event="competitor_started",
            predicate=lambda rows: len(rows) == 1,
            description="the competing run started after the holder terminalized",
            workers=live_workers,
        )
        await wait_root_status(conn, schema, competitor.flow_id, "succeeded", workers=live_workers)
        await wait_until(
            "the competitor released its reservation seat",
            lambda: _seats_released(conn, schema, competitor.flow_id),
            cap_secs=30.0,
            workers=live_workers,
        )

        finished = await events(conn, schema, flow_id=run.flow_id, event="reservation_finished")
        competitor_started = await events(
            conn, schema, flow_id=competitor.flow_id, event="competitor_started"
        )
        assert len(finished) == 1 and len(competitor_started) == 1
        assert finished[0]["id"] < competitor_started[0]["id"]
        competitor_row = await flow_nodes_by_key(conn, schema, competitor.flow_id, "compete")
        assert int(competitor_row[0]["rate_limit_blocked_count"]) >= 1
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


@pytest.mark.timeout(300)
async def test_child_run_reservation_ancestor_conflict_refuses_and_fails_closed(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    parent_flow = COMPILED[RESERVATION_PARENT_WORKFLOW]
    workers: list[WorkerProc] = []
    conn = await _open_conn(pg_dsn)
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker, _wid = await spawn_recovery_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "child-conflict",
                gates_dir=gates_dir,
                log_sink=tmp_path / "child-conflict.log",
            )
            workers.append(worker)
        await _wait_leader(conn, schema, workers=workers)

        parent = await _create_flow(
            module_pg_pool,
            schema,
            parent_flow,
            input=ChildReservationPayload(tenant="acme"),
        )
        parent_root = await flow_root_row(conn, schema, parent.flow_id)
        expected_buckets = sorted(
            [CHILD_STATIC_BUCKET_NAME, f"{CHILD_SHARED_RESERVATION_BASE}:acme"]
        )
        assert (
            sorted(str(value) for value in json_object(parent_root["metadata"])["run_reservations"])
            == expected_buckets
        )

        observed = await wait_events(
            conn,
            schema,
            flow_id=parent.flow_id,
            event="dynamic_child_joined",
            predicate=lambda rows: len(rows) == 1,
            description="the parent join resolved the dynamic child outcome",
            workers=workers,
            cap_secs=90.0,
        )
        joined = observed[0]["detail"]
        assert joined["outcome"] == "ChildFailed"
        child_id = str(joined["child_flow_id"])

        await wait_root_status(conn, schema, parent.flow_id, "succeeded", workers=workers)
        await wait_until(
            "the parent released its reservation seats",
            lambda: _seats_released(conn, schema, parent.flow_id),
            workers=workers,
        )

        refusal = await wait_events(
            conn,
            schema,
            flow_id=parent.flow_id,
            event="static_spawn_refused",
            predicate=lambda rows: bool(rows),
            description="the static child spawn was refused before any child row existed",
            workers=workers,
        )
        assert refusal[0]["detail"]["child_workflow"] == RESERVATION_CHILD_STATIC_WORKFLOW
        assert CHILD_STATIC_BUCKET_NAME in refusal[0]["detail"]["buckets"]

        static_roots = await flow_root_ids(conn, schema, RESERVATION_CHILD_STATIC_WORKFLOW)
        dynamic_roots = await flow_root_ids(conn, schema, RESERVATION_CHILD_DYNAMIC_WORKFLOW)
        assert static_roots == []
        assert [str(root) for root in dynamic_roots] == [child_id]

        child_root = await flow_root_row(conn, schema, child_id)
        assert child_root["status"] == "failed"
        child_metadata = json_object(child_root["metadata"])
        assert child_metadata["parent_flow_id"] == str(parent.flow_id)

        child_record = await flow_nodes_by_key(conn, schema, child_id, "record")
        assert len(child_record) == 1
        failed_node = child_record[0]
        assert failed_node["status"] == "failed"
        assert failed_node["error_class"] == "RunReservationAncestorConflictError"
        assert int(failed_node["snooze_count"]) == 0
        assert not await events(
            conn, schema, flow_id=child_id, event="dynamic_child_record_entered"
        )
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


async def _succeeded_effect_jobs(
    conn: asyncpg.Connection, schema: str, flow_id: Any, expected: int
) -> list[asyncpg.Record] | None:
    rows = await conn.fetch(
        f'SELECT id, status::text AS status FROM "{schema}".jobs '
        "WHERE actor = $1 AND metadata->>'flow_id' = $2 ORDER BY created_at",
        TERMINAL_EFFECT_ACTOR,
        str(flow_id),
    )
    if len(rows) == expected and all(row["status"] == "succeeded" for row in rows):
        return list(rows)
    return None


async def _run_holds(hitl: HitlClient, flow_id: Any) -> list[Any]:
    holds = await hitl.list(run=flow_id)
    return list(holds)


async def _blocked(conn: asyncpg.Connection, schema: str, flow_id: Any, step_key: str) -> bool:
    nodes = await flow_nodes_by_key(conn, schema, flow_id, step_key)
    return bool(nodes) and int(nodes[0]["rate_limit_blocked_count"]) >= 1


async def _standing_timer(conn: asyncpg.Connection, schema: str, flow_id: Any) -> bool:
    count = await conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".wf_signals '
        "WHERE workflow_id = $1 AND signal_name LIKE '__timer__%' AND status = 'held'",
        flow_id,
    )
    return int(count) >= 1


async def _seats_released(conn: asyncpg.Connection, schema: str, flow_id: Any) -> bool:
    return not await seats(conn, schema, flow_id)
