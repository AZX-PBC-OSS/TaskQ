"""Multi-process proofs for keyed cost admission and process isolation.

The admission scenario runs a real worker with a PostgreSQL-backed keyed rate
limit whose ``cost_fn`` charges payload-derived tokens. It proves a job whose
cost exceeds the bucket capacity fails terminally as
``RateLimitCostExceededError`` with no actor side effects, leaves the tenant's
bucket untouched for a subsequent exact-fit job, and does not affect another
tenant's bucket.

The isolation scenario runs two real workers and an ``@actor(isolate=True)``
actor that writes its child PID, parks on a filesystem gate, and exits through
``os._exit``. While the crashing child holds the primary worker's only
concurrency slot, the sibling worker executes an isolated compute job in a
distinct child PID. After the gate opens, the crash is contained as
``IsolatedProcessCrashedError`` on the job row, the worker process survives,
and it completes a follow-up isolated job in a replacement child.

Detailed rate-limit and isolation unit matrices stay in their owning unit test
files; this module covers only the assembled multi-process composition.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq import TaskQ
from taskq.ratelimit import TokenBucket
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from tests.system_e2e._credential_isolation_app import (
    ADMISSION_QUEUE,
    ADMISSION_RATE_BASE,
    KeyedCostPayload,
    credential_cost_job,
)
from tests.system_e2e._credential_isolation_isolate_app import (
    ISO_PRIMARY_QUEUE,
    ISO_SIBLING_QUEUE,
    IsolateComputePayload,
    IsolateCrashPayload,
    credential_isolate_compute_job,
    credential_isolate_crash_job,
)
from tests.system_e2e._credential_isolation_support import (
    ADMISSION_WORKER_ENTRY,
    ISOLATE_WORKER_ENTRY,
    parse_job_result,
    pid_is_gone,
    read_log_events,
    reset_scenario_schema,
    spawn_scenario_worker,
    wait_for_job_terminal,
)
from tests.system_e2e._harness import WorkerProc, graceful_stop, reap, wait_until
from tests.system_e2e._invariants import assert_balanced, assert_effects_balance

pytestmark = [pytest.mark.system, pytest.mark.integration]

_ADMISSION_TAG = "credential-admission"
_ISOLATION_TAG = "credential-isolation"


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_scenario_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


async def _effect_kinds(conn: asyncpg.Connection, schema: str, job_id: Any) -> list[str]:
    rows = await conn.fetch(
        f'SELECT kind FROM "{schema}".sys_effects WHERE job_id = $1 ORDER BY at',
        job_id,
    )
    return [str(row["kind"]) for row in rows]


async def _locked_by(conn: asyncpg.Connection, schema: str, job_id: Any) -> str:
    worker_id = await conn.fetchval(
        f'SELECT locked_by_worker::text FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert worker_id is not None, f"job {job_id} is not locked by a worker"
    return str(worker_id)


async def _attempt_worker(conn: asyncpg.Connection, schema: str, job_id: Any) -> str:
    worker_id = await conn.fetchval(
        f'SELECT worker_id::text FROM "{schema}".job_attempts WHERE job_id = $1 '
        "ORDER BY attempt DESC LIMIT 1",
        job_id,
    )
    assert worker_id is not None, f"job {job_id} has no attempt worker record"
    return str(worker_id)


@pytest.mark.timeout(300)
async def test_keyed_cost_admission_enforces_cost_without_side_effects_or_crosstalk(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    sys_ledger: asyncpg.Connection,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    worker: WorkerProc | None = None
    try:
        worker, _worker_id = await spawn_scenario_worker(
            conn,
            pg_dsn,
            schema,
            "credential-cost-admission",
            {
                "TASKQ_QUEUES": ADMISSION_QUEUE,
                "TASKQ_MAX_CONCURRENCY": "1",
                "TASKQ_LEADER_LEASE": "20.0",
            },
            entry=ADMISSION_WORKER_ENTRY,
            log_sink=str(tmp_path / "cost-admission.log"),
        )
        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            first_tenant_a = await client.enqueue(
                credential_cost_job,
                KeyedCostPayload(tenant_id="tenant-a", tokens=4.0),
                tags=[_ADMISSION_TAG],
            )
            first_row = await wait_for_job_terminal(
                conn, schema, first_tenant_a.job_id, workers=[worker]
            )
            assert first_row["status"] == "succeeded", f"first job failed: {dict(first_row)}"
            assert await _effect_kinds(conn, schema, first_tenant_a.job_id) == ["start", "done"]

            over_capacity = await client.enqueue(
                credential_cost_job,
                KeyedCostPayload(tenant_id="tenant-a", tokens=11.0),
                tags=[_ADMISSION_TAG],
            )
            over_row = await wait_for_job_terminal(
                conn, schema, over_capacity.job_id, workers=[worker]
            )
            assert over_row["status"] == "failed", (
                f"over-capacity job did not fail: {dict(over_row)}"
            )
            assert over_row["error_class"] == "RateLimitCostExceededError"
            assert int(over_row["attempt"]) == 1
            assert "exceeds capacity" in str(over_row["error_message"])
            assert over_row["result"] is None
            assert await _effect_kinds(conn, schema, over_capacity.job_id) == [], (
                "the actor body must never run for an over-capacity admission"
            )

            # Follow-up admissions alone cannot detect a small erroneous debit or credit.
            peek_settings = WorkerSettings.load_from_dict(
                {"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": schema}
            )
            for tenant_id, expected_tokens in (("tenant-a", 6.0), ("tenant-b", 10.0)):
                bucket = TokenBucket(
                    name=f"{ADMISSION_RATE_BASE}:{tenant_id}",
                    capacity=10.0,
                    refill_per_second=0.0,
                    backend="postgres",
                )
                state = await bucket.peek(pg_pool=module_pg_pool, settings=peek_settings)
                assert state.tokens_remaining == expected_tokens, (
                    f"the refused admission changed {tenant_id}'s bucket: {state!r}"
                )

            exact_remainder = await client.enqueue(
                credential_cost_job,
                KeyedCostPayload(tenant_id="tenant-a", tokens=6.0),
                tags=[_ADMISSION_TAG],
            )
            remainder_row = await wait_for_job_terminal(
                conn, schema, exact_remainder.job_id, workers=[worker]
            )
            assert remainder_row["status"] == "succeeded", (
                "the refused admission must leave the bucket untouched so the exact "
                f"remainder is admitted: {dict(remainder_row)}"
            )
            assert await _effect_kinds(conn, schema, exact_remainder.job_id) == [
                "start",
                "done",
            ]

            other_tenant = await client.enqueue(
                credential_cost_job,
                KeyedCostPayload(tenant_id="tenant-b", tokens=8.0),
                tags=[_ADMISSION_TAG],
            )
            other_row = await wait_for_job_terminal(
                conn, schema, other_tenant.job_id, workers=[worker]
            )
            assert other_row["status"] == "succeeded", (
                f"another tenant's independent bucket must stay unaffected: {dict(other_row)}"
            )
            assert await _effect_kinds(conn, schema, other_tenant.job_id) == [
                "start",
                "done",
            ]

        counts = await assert_balanced(conn, schema, _ADMISSION_TAG)
        assert counts == {"failed": 1, "succeeded": 3}, counts
        await assert_effects_balance(conn, schema, _ADMISSION_TAG)
        admission_socket = worker.sock_path
        rc = await asyncio.to_thread(graceful_stop, worker, timeout=45.0)
        assert rc == 0, f"admission worker did not stop cleanly: rc={rc}"
        worker = None
        assert not await asyncio.to_thread(os.path.exists, admission_socket)
    finally:
        if worker is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(graceful_stop, worker, timeout=30.0)
            reap(worker)


def _read_pid_marker(path: Path) -> int | None:
    if not path.exists():
        return None
    text = path.read_text(encoding="utf-8").strip()
    return int(text) if text.isdigit() else None


async def _stop_isolate_worker(
    worker: WorkerProc | None,
    child_pids: list[int],
) -> None:
    if worker is not None:
        with contextlib.suppress(Exception):
            await asyncio.to_thread(graceful_stop, worker, timeout=45.0)
        reap(worker)
    for pid in child_pids:
        if not pid_is_gone(pid):
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)


@pytest.mark.timeout(360)
async def test_isolated_actor_crash_is_contained_and_survivors_complete_sibling_work(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    log_dir = tmp_path / "worker-logs"
    log_dir.mkdir()
    worker_log_a = log_dir / "primary.log"
    worker_log_b = log_dir / "sibling.log"
    worker_a: WorkerProc | None = None
    worker_b: WorkerProc | None = None
    child_pids: list[int] = []
    try:
        base_env = {
            "TASKQ_MAX_CONCURRENCY": "1",
            "TASKQ_ISOLATE_POOL_SIZE": "1",
            "TASKQ_ISOLATE_STARTUP_TIMEOUT": "20.0",
            "TASKQ_LEADER_LEASE": "20.0",
        }
        worker_a, worker_a_id = await spawn_scenario_worker(
            conn,
            pg_dsn,
            schema,
            "isolate-primary",
            {**base_env, "TASKQ_QUEUES": ISO_PRIMARY_QUEUE},
            entry=ISOLATE_WORKER_ENTRY,
            log_sink=str(worker_log_a),
        )
        worker_b, worker_b_id = await spawn_scenario_worker(
            conn,
            pg_dsn,
            schema,
            "isolate-sibling",
            {**base_env, "TASKQ_QUEUES": ISO_SIBLING_QUEUE},
            entry=ISOLATE_WORKER_ENTRY,
            log_sink=str(worker_log_b),
        )
        assert worker_a_id != worker_b_id
        assert worker_a.proc.pid != worker_b.proc.pid

        crash_marker = tmp_path / "crash.pid"
        crash_gate = tmp_path / "crash.gate"
        sibling_marker = tmp_path / "sibling.pid"
        follow_marker = tmp_path / "follow.pid"
        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            crash_handle = await client.enqueue(
                credential_isolate_crash_job,
                IsolateCrashPayload(
                    marker_path=str(crash_marker),
                    gate_path=str(crash_gate),
                    exit_code=23,
                ),
                queue=ISO_PRIMARY_QUEUE,
                tags=[_ISOLATION_TAG],
            )
            crash_child_pid = int(
                await wait_until(
                    "the isolated crash actor never wrote its child PID",
                    lambda: _read_pid_marker(crash_marker),
                    cap_secs=60.0,
                    workers=[worker_a, worker_b],
                )
            )
            child_pids.append(crash_child_pid)
            worker_pids = {os.getpid(), worker_a.proc.pid, worker_b.proc.pid}
            assert crash_child_pid not in worker_pids, (
                "the isolate=True actor must execute in a distinct child process"
            )
            assert await _locked_by(conn, schema, crash_handle.job_id) == worker_a_id

            sibling_handle = await client.enqueue(
                credential_isolate_compute_job,
                IsolateComputePayload(value=21, marker_path=str(sibling_marker)),
                queue=ISO_SIBLING_QUEUE,
                tags=[_ISOLATION_TAG],
            )
            sibling_row = await wait_for_job_terminal(
                conn, schema, sibling_handle.job_id, workers=[worker_a, worker_b]
            )
            assert sibling_row["status"] == "succeeded", f"sibling job failed: {dict(sibling_row)}"
            sibling_result = parse_job_result(sibling_row)
            assert sibling_result["result"] == 42
            sibling_child_pid = int(sibling_result["pid"])  # type: ignore[arg-type]  # Why: the actor returns an int pid and parse_job_result preserves JSON scalars.
            child_pids.append(sibling_child_pid)
            assert sibling_child_pid not in worker_pids
            assert sibling_child_pid != crash_child_pid
            assert await _attempt_worker(conn, schema, sibling_handle.job_id) == worker_b_id
            assert worker_a.proc.poll() is None and worker_b.proc.poll() is None

            crash_gate.write_text("release", encoding="utf-8")
            crash_row = await wait_for_job_terminal(
                conn, schema, crash_handle.job_id, workers=[worker_a, worker_b]
            )
            assert crash_row["status"] == "failed", f"crash job did not fail: {dict(crash_row)}"
            assert crash_row["error_class"] == "IsolatedProcessCrashedError"
            assert int(crash_row["attempt"]) == 1
            assert "returncode=23" in str(crash_row["error_message"])
            await wait_until(
                "the crashed isolated child must be reaped",
                lambda: pid_is_gone(crash_child_pid),
                cap_secs=30.0,
                workers=[worker_a, worker_b],
            )
            assert worker_a.proc.poll() is None, (
                "an isolated child crash must not kill the parent worker"
            )

            follow_handle = await client.enqueue(
                credential_isolate_compute_job,
                IsolateComputePayload(value=11, marker_path=str(follow_marker)),
                queue=ISO_PRIMARY_QUEUE,
                tags=[_ISOLATION_TAG],
            )
            follow_row = await wait_for_job_terminal(
                conn, schema, follow_handle.job_id, workers=[worker_a, worker_b]
            )
            assert follow_row["status"] == "succeeded", (
                f"the surviving worker did not complete follow-up work: {dict(follow_row)}"
            )
            follow_result = parse_job_result(follow_row)
            assert follow_result["result"] == 22
            follow_child_pid = int(follow_result["pid"])  # type: ignore[arg-type]  # Why: same JSON scalar pid contract as the sibling result.
            child_pids.append(follow_child_pid)
            assert follow_child_pid not in worker_pids
            assert follow_child_pid != crash_child_pid
            assert await _attempt_worker(conn, schema, follow_handle.job_id) == worker_a_id

        counts = await assert_balanced(conn, schema, _ISOLATION_TAG)
        assert counts == {"failed": 1, "succeeded": 2}, counts
        await assert_effects_balance(conn, schema, _ISOLATION_TAG)

        primary_events = read_log_events(worker_log_a)
        crash_events = [
            event for event in primary_events if event.get("event") == "isolated-worker-crashed"
        ]
        assert len(crash_events) == 1, f"expected one isolated crash log: {crash_events!r}"
        assert crash_events[0].get("returncode") == 23
        assert crash_events[0].get("signal") == "exit_nonzero"
        sibling_events = read_log_events(worker_log_b)
        assert not [
            event for event in sibling_events if event.get("event") == "isolated-worker-crashed"
        ]

        socket_a = worker_a.sock_path
        socket_b = worker_b.sock_path
        rc_a = await asyncio.to_thread(graceful_stop, worker_a, timeout=45.0)
        rc_b = await asyncio.to_thread(graceful_stop, worker_b, timeout=45.0)
        assert rc_a == 0 and rc_b == 0, f"workers did not stop cleanly: rc_a={rc_a}, rc_b={rc_b}"
        worker_a = None
        worker_b = None
        await wait_for_condition(
            lambda: all(pid_is_gone(pid) for pid in child_pids),
            description="all isolated child processes must be reaped on shutdown",
            timeout=15.0,
            poll_interval=0.05,
        )
        assert not await asyncio.to_thread(os.path.exists, socket_a)
        assert not await asyncio.to_thread(os.path.exists, socket_b)
    finally:
        await _stop_isolate_worker(worker_b, child_pids)
        await _stop_isolate_worker(worker_a, child_pids)
