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
import json
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import asyncpg

from taskq.backend._protocol import JobId
from taskq.testing.pg import reset_schema
from taskq.workflows import CompiledWorkflow, FlowRunner, RunClaim
from tests.system_e2e._harness import (
    HEARTBEAT_INTERVAL_S,
    LOCK_LEASE_S,
    SWEEP_INTERVAL_S,
    WorkerProc,
    spawn_joined_worker_with_id,
    wait_until,
)
from tests.system_e2e._wf_recovery_app import WORKER_QUEUES, reset_support_tables

WORKER_ENTRY = "tests.system_e2e._wf_recovery_entry"

#: Worker timings: use the shared 8.0 s lock lease and a 12.0 s leader lease so
#: gated step bodies keep comfortable heartbeat margin above the 4.5 s settings
#: cascade floor while SIGKILL reclaim and leader failover still finish well
#: inside the 90 s scenario wait caps.
WORKER_ENV: dict[str, str] = {
    "TASKQ_QUEUES": WORKER_QUEUES,
    "TASKQ_LEADER_LEASE": "12.0",
    "TASKQ_LOCK_LEASE": str(LOCK_LEASE_S),
    "TASKQ_HEARTBEAT_INTERVAL": str(HEARTBEAT_INTERVAL_S),
    "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
    "TASKQ_SWEEP_INTERVAL": str(SWEEP_INTERVAL_S),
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


async def wait_leader(
    conn: asyncpg.Connection,
    schema: str,
    *,
    workers: Sequence[WorkerProc] | None = None,
) -> str:
    leader = await wait_until(
        "the worker fleet elected a maintenance leader",
        lambda: leader_id(conn, schema),
        workers=workers,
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
    return await spawn_joined_worker_with_id(
        conn,
        pg_dsn,
        schema,
        tag,
        extra_env=env,
        entry=WORKER_ENTRY,
        log_sink=log_sink,
    )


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
    workers: Sequence[WorkerProc] | None = None,
) -> asyncpg.Record:
    """Wait for the run root's status, failing fast if a watched worker died."""

    async def _reached() -> bool:
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', flow_id
        )
        return status == expected

    await wait_until(
        f"run {flow_id} reached {expected!r}",
        _reached,
        cap_secs=cap_secs,
        workers=workers,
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
    workers: Sequence[WorkerProc] | None = None,
    cap_secs: float = 90.0,
) -> list[dict[str, Any]]:
    """Wait until the matching event rows satisfy *predicate*."""
    observed: list[dict[str, Any]] = []

    async def _found() -> bool:
        nonlocal observed
        observed = await events(conn, schema, flow_id=flow_id, event=event)
        return bool(predicate(observed))

    await wait_until(description, _found, cap_secs=cap_secs, workers=workers)
    return observed


def release_gate(gates_dir: Path, label: str, flow_id: JobId | str) -> None:
    (gates_dir / f"{label}-{flow_id}.release").touch()
