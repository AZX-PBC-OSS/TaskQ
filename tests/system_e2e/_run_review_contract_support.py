"""Shared worker spawning and durable-state waits for the contract scenarios.

Both the run review and enqueue contract modules spawn the same production
bootstrap against their dedicated worker entry, synchronize on committed job
or effect rows rather than timers, and deterministically reap subprocesses and
health sockets on every exit path.
"""

# ruff: noqa: S608  # Why: the schema identifier comes from the fixture-validated schema name and every value is $-bound.

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from pathlib import Path
from typing import Any

import asyncpg

from taskq.testing.pg import reset_schema
from tests.system_e2e._harness import WorkerProc, reap, spawn_joined_worker

RUN_REVIEW_WORKER_ENTRY = "tests.system_e2e._run_review_contract_entry"
ENQUEUE_WORKER_ENTRY = "tests.system_e2e._run_review_contract_enqueue_entry"

_TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "crashed", "abandoned"})


async def reset_contract_schema(conn: asyncpg.Connection, schema: str) -> None:
    """Reset the migrated schema and clear any seeded actor rows."""
    await reset_schema(conn, schema, actors=[])


async def spawn_contract_worker(
    conn: asyncpg.Connection,
    pg_dsn: str,
    schema: str,
    tag: str,
    *,
    entry: str,
    queues: str,
    log_sink: Path | None = None,
) -> WorkerProc:
    """Spawn one real joined worker on the requested queues."""
    return await spawn_joined_worker(
        conn,
        pg_dsn,
        schema,
        tag,
        extra_env={"TASKQ_QUEUES": queues},
        entry=entry,
        log_sink=os.fspath(log_sink) if log_sink is not None else None,
    )


def _remove_health_socket(worker: WorkerProc) -> None:
    with contextlib.suppress(FileNotFoundError):
        os.unlink(worker.sock_path)


def reap_workers(workers: list[WorkerProc]) -> None:
    """Reap every spawned worker and remove its unique health socket file."""
    for worker in workers:
        reap(worker)
        _remove_health_socket(worker)


async def wait_until(
    description: str,
    condition: Any,
    *,
    cap_secs: float = 90.0,
    workers: list[WorkerProc] | None = None,
) -> Any:
    """Poll a durable condition until truthy, failing fast when a worker died."""
    deadline = time.monotonic() + cap_secs
    last: Any = None
    while time.monotonic() < deadline:
        for worker in workers or []:
            if worker.poll() is not None:
                raise AssertionError(
                    f"worker pid {worker.proc.pid} exited rc={worker.returncode} while waiting for: "
                    f"{description}"
                )
        last = condition()
        if hasattr(last, "__await__"):
            last = await last
        if last:
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(f"{description} within {cap_secs}s (last={last!r})")


async def wait_job_status(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    expected: str,
    *,
    workers: list[WorkerProc] | None = None,
    cap_secs: float = 90.0,
) -> None:
    """Wait for one job row to reach *expected*."""

    async def _reached() -> bool:
        row = await conn.fetchrow(
            f'SELECT id, status::text AS status FROM "{schema}".jobs WHERE id = $1', job_id
        )
        return row is not None and row["status"] == expected

    await wait_until(
        f"job {job_id} reached {expected!r}", _reached, cap_secs=cap_secs, workers=workers
    )


async def wait_jobs_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_ids: list[Any],
    *,
    workers: list[WorkerProc] | None = None,
    cap_secs: float = 90.0,
) -> None:
    """Wait until every listed job row has reached a terminal status."""

    async def _all_terminal() -> bool:
        rows = await conn.fetch(
            f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
            job_ids,
        )
        return len(rows) == len(job_ids) and all(
            str(row["status"]) in _TERMINAL_STATUSES for row in rows
        )

    await wait_until(
        f"jobs {job_ids} reached terminal status",
        _all_terminal,
        cap_secs=cap_secs,
        workers=workers,
    )
