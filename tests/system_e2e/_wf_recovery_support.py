"""Shared setup, observation, and lifecycle helpers for the workflow recovery
system scenarios.

The two workflow recovery modules spawn the same production-bootstrap worker
entry, synchronize on durable rows and the scenario event log, reset the same
scenario-owned support tables, and reap every spawned subprocess on every exit
path. Keeping those mechanics here leaves each module focused on the behaviour
it proves.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
from pathlib import Path
from typing import Any

import asyncpg

from taskq.backend._protocol import JobId
from taskq.testing.pg import reset_schema
from taskq.workflows import CompiledWorkflow, FlowRunner, RunClaim
from tests.system_e2e._harness import WorkerProc, reap, spawn_joined_worker
from tests.system_e2e._wf_recovery_app import WORKER_QUEUES, reset_support_tables

WORKER_ENTRY = "tests.system_e2e._wf_recovery_entry"

#: Worker timings: the leader lease and lock lease are shortened so a SIGKILL
#: reclaim and a killed-leader failover complete inside the scenario bound,
#: while still clearing the settings' heartbeat cascade floor (4.5 s).
WORKER_ENV: dict[str, str] = {
    "TASKQ_QUEUES": WORKER_QUEUES,
    "TASKQ_LEADER_LEASE": "5.0",
    "TASKQ_LOCK_LEASE": "5.0",
    "TASKQ_HEARTBEAT_INTERVAL": "0.5",
    "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
    "TASKQ_SWEEP_INTERVAL": "1.0",
}


async def reset_scenario_schema(conn: asyncpg.Connection, schema: str) -> None:
    """Truncate the migrated schema and recreate the scenario support tables."""
    await reset_schema(conn, schema)
    await reset_support_tables(conn, schema)


async def open_conn(pg_dsn: str) -> asyncpg.Connection:
    return await asyncpg.connect(pg_dsn, server_settings={"statement_timeout": "30000"})


async def create_flow(
    pool: asyncpg.Pool,
    schema: str,
    compiled: CompiledWorkflow,
    **kwargs: Any,
) -> RunClaim:
    async with FlowRunner(compiled, pool, schema) as runner:
        return await runner.create_flow(**kwargs)


async def wait_leader(conn: asyncpg.Connection, schema: str) -> str:
    leader = await wait_until(
        "the worker fleet elected a maintenance leader",
        lambda: leader_id(conn, schema),
    )
    return str(leader)


async def leader_id(conn: asyncpg.Connection, schema: str) -> str | None:
    value = await conn.fetchval(f'SELECT worker_id::text FROM "{schema}".maintenance_leader')
    return None if value is None else str(value)


async def spawn_recovery_worker(
    conn: asyncpg.Connection,
    pg_dsn: str,
    schema: str,
    tag: str,
    *,
    gates_dir: Path,
    log_sink: Path | None = None,
    extra_env: dict[str, str] | None = None,
) -> tuple[WorkerProc, str]:
    """Spawn one real joined worker and return it with its workers row id."""
    env = {**WORKER_ENV, "TASKQ_WF_RECOVERY_GATES": os.fspath(gates_dir)}
    if extra_env:
        env.update(extra_env)
    worker: WorkerProc | None = None
    try:
        worker = await spawn_joined_worker(
            conn,
            pg_dsn,
            schema,
            tag,
            extra_env=env,
            entry=WORKER_ENTRY,
            log_sink=os.fspath(log_sink) if log_sink is not None else None,
        )
        worker_id = await conn.fetchval(
            f'SELECT id::text FROM "{schema}".workers WHERE pid = $1', worker.proc.pid
        )
        if worker_id is None:
            raise AssertionError(f"worker {tag} (pid {worker.proc.pid}) has no workers row")
        return worker, str(worker_id)
    except BaseException:
        if worker is not None:
            reap(worker)
        raise


def reap_workers(workers: list[WorkerProc]) -> None:
    """Reap every spawned worker and remove its unique health socket file."""
    for worker in workers:
        reap(worker)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(worker.sock_path)


async def kill_worker(worker: WorkerProc) -> int:
    """SIGKILL one worker and wait for the process handle to finish."""
    worker.proc.kill()
    rc = await asyncio.to_thread(worker.proc.wait, 30.0)
    assert rc == -9, f"worker exited rc={rc} instead of the injected SIGKILL"
    return rc


def decode_json(raw: object) -> Any:
    if isinstance(raw, str):
        return json.loads(raw)
    return raw


def json_object(raw: object) -> dict[str, Any]:
    decoded = decode_json(raw)
    assert isinstance(decoded, dict), f"expected a JSON object, got {decoded!r}"
    return {str(key): value for key, value in decoded.items()}


async def wait_until(
    description: str,
    probe: Any,
    *,
    cap_secs: float = 90.0,
) -> Any:
    """Poll a durable condition until it is truthy or the bound expires."""
    deadline = time.monotonic() + cap_secs
    last: Any = None
    while time.monotonic() < deadline:
        last = probe()
        if hasattr(last, "__await__"):
            last = await last
        if last:
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(f"{description} within {cap_secs}s (last={last!r})")


async def flow_root_ids(conn: asyncpg.Connection, schema: str, workflow_name: str) -> list[JobId]:
    rows = await conn.fetch(
        f"SELECT id FROM \"{schema}\".jobs WHERE step_key = '__flow__' "
        "AND idempotency_scope = $1 ORDER BY created_at, id",
        f"workflow-run:{workflow_name}",
    )
    return [JobId(row["id"]) for row in rows]


async def job_row(conn: asyncpg.Connection, schema: str, job_id: JobId | str) -> asyncpg.Record:
    row = await conn.fetchrow(
        f"SELECT id, status::text AS status, attempt, claim_epoch, snooze_count, "
        "rate_limit_blocked_count, error_class, error_message, result, metadata, "
        "scheduled_at, lock_expires_at, locked_by_worker, run_epoch, "
        f'deps_pending, step_key, map_index, idempotency_key FROM "{schema}".jobs '
        "WHERE id = $1",
        job_id,
    )
    assert row is not None, f"job {job_id} vanished"
    return row


async def flow_root_row(
    conn: asyncpg.Connection, schema: str, flow_id: JobId | str
) -> asyncpg.Record:
    return await job_row(conn, schema, flow_id)


async def flow_nodes_by_key(
    conn: asyncpg.Connection, schema: str, flow_id: JobId | str, step_key: str
) -> list[asyncpg.Record]:
    rows = await conn.fetch(
        "SELECT id, status::text AS status, attempt, claim_epoch, snooze_count, "
        "rate_limit_blocked_count, error_class, error_message, result, metadata, "
        "scheduled_at, lock_expires_at, locked_by_worker, last_heartbeat_at, "
        f'deps_pending, step_key, map_index, parent_id, actor, queue FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = $2 "
        "ORDER BY map_index NULLS FIRST, created_at, id",
        flow_id,
        step_key,
    )
    return list(rows)


async def wait_root_status(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId | str,
    expected: str,
    *,
    cap_secs: float = 90.0,
    workers: list[WorkerProc] | None = None,
) -> asyncpg.Record:
    """Wait for the run root's status, failing fast if a worker died."""
    worker_list = workers or []

    async def _reached() -> bool:
        for worker in worker_list:
            if worker.poll() is not None:
                raise AssertionError(
                    f"worker pid {worker.proc.pid} exited rc={worker.returncode} "
                    f"while waiting for run {flow_id} to reach {expected!r}"
                )
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', flow_id
        )
        return status == expected

    await wait_until(
        f"run {flow_id} reached {expected!r}",
        _reached,
        cap_secs=cap_secs,
    )
    return await flow_root_row(conn, schema, flow_id)


async def edge_count(conn: asyncpg.Connection, schema: str, flow_id: JobId | str) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".wf_edge WHERE flow_id = $1::uuid', flow_id
        )
    )


async def seats(
    conn: asyncpg.Connection, schema: str, flow_id: JobId | str
) -> list[tuple[str, int]]:
    """The run-coupled seats this run currently holds."""
    rows = await conn.fetch(
        f'SELECT bucket_name, slot_index FROM "{schema}".reservation_slots '
        "WHERE job_id = $1 AND held_by_worker_id IS NULL "
        "ORDER BY bucket_name, slot_index",
        flow_id,
    )
    return [(str(row["bucket_name"]), int(row["slot_index"])) for row in rows]


async def events(
    conn: asyncpg.Connection,
    schema: str,
    *,
    flow_id: JobId | str | None = None,
    event: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    values: list[object] = []
    if flow_id is not None:
        values.append(flow_id)
        clauses.append(f"flow_id = ${len(values)}::uuid")
    if event is not None:
        values.append(event)
        clauses.append(f"event = ${len(values)}")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = await conn.fetch(
        f"SELECT id, flow_id, node_key, map_index, attempt, event, detail "
        f'FROM "{schema}".wf_recovery_events {where} ORDER BY id',
        *values,
    )
    return [
        {
            "id": int(row["id"]),
            "flow_id": str(row["flow_id"]),
            "node_key": str(row["node_key"]),
            "map_index": None if row["map_index"] is None else int(row["map_index"]),
            "attempt": int(row["attempt"]),
            "event": str(row["event"]),
            "detail": json_object(row["detail"]),
        }
        for row in rows
    ]


async def wait_events(
    conn: asyncpg.Connection,
    schema: str,
    *,
    flow_id: JobId | str | None = None,
    event: str | None = None,
    predicate: Any,
    description: str,
    workers: list[WorkerProc] | None = None,
    cap_secs: float = 90.0,
) -> list[dict[str, Any]]:
    """Wait until the matching event rows satisfy *predicate*."""
    observed: list[dict[str, Any]] = []
    worker_list = workers or []

    async def _found() -> bool:
        nonlocal observed
        for worker in worker_list:
            if worker.poll() is not None:
                raise AssertionError(
                    f"worker pid {worker.proc.pid} exited rc={worker.returncode} "
                    f"while waiting for: {description}"
                )
        observed = await events(conn, schema, flow_id=flow_id, event=event)
        return bool(predicate(observed))

    await wait_until(description, _found, cap_secs=cap_secs)
    return observed


def release_gate(gates_dir: Path, label: str, flow_id: JobId | str) -> None:
    (gates_dir / f"{label}-{flow_id}.release").touch()
