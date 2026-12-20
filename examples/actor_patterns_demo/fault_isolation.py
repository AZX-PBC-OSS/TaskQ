"""Cooperative ``for_each`` aborts and isolated process crash containment.

The batch actor runs ``ctx.for_each(..., abort_on=ItemAbortError)`` over
four items: one succeeds, one ordinary failure is collected, and an abort
error ends the pass so the fourth item never starts. The isolation actors
run in the worker's child process pool: a crashing child parks on a gate
file while a sibling compute job completes in a different child process,
then exits abruptly. The parent worker contains the death as
``IsolatedProcessCrashedError`` and keeps serving follow-up work.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    decode_json_object,
    say,
    wait_until,
)
from examples.actor_patterns_demo.runtime import running_worker
from taskq import ActorRef, JobContext, RetryPolicy, TaskQ, actor

FOR_EACH_QUEUE = "actor_isolation_batch"
PRIMARY_QUEUE = "actor_isolation_primary"
SIBLING_QUEUE = "actor_isolation_sibling"

FOR_EACH_ACTOR = "demo_for_each_batch"
CRASH_ACTOR = "demo_isolated_crash"
COMPUTE_ACTOR = "demo_isolated_compute"

_NO_RETRY = RetryPolicy(kind="transient", max_attempts=1)


class ItemAbortError(Exception):
    """A run-level failure that ends the whole ``for_each`` pass."""


class BatchPayload(BaseModel):
    items: list[str]
    progress_path: str


class BatchResult(BaseModel):
    succeeded: int
    failed: int


class CrashPayload(BaseModel):
    marker_path: str
    gate_path: str
    exit_code: int = 23


class ComputePayload(BaseModel):
    value: int
    marker_path: str | None = None


class ComputeResult(BaseModel):
    pid: int
    value: int


def _record_item(progress_path: Path, item: str) -> None:
    with progress_path.open("a", encoding="utf-8") as handle:
        handle.write(f"{item}\n")


@actor(name=FOR_EACH_ACTOR, queue=FOR_EACH_QUEUE, retry=_NO_RETRY)
async def for_each_batch(payload: BatchPayload, ctx: JobContext[BatchPayload]) -> BatchResult:
    progress = Path(payload.progress_path)

    async def handle(item: str) -> None:
        await asyncio.to_thread(_record_item, progress, item)
        if item == "ordinary-failure":
            raise ValueError("item failure is collected")
        if item == "abort":
            raise ItemAbortError("run-level abort ends the pass")

    outcomes = await ctx.for_each(
        payload.items,
        handle,
        abort_on=ItemAbortError,
    )
    return BatchResult(succeeded=outcomes.succeeded, failed=outcomes.failed_count)


def _write_marker(path: str, value: str) -> None:
    target = Path(path)
    pending = target.with_name(f"{target.name}.tmp.{os.getpid()}")
    pending.write_text(value, encoding="utf-8")
    os.replace(pending, target)


@actor(name=CRASH_ACTOR, queue=PRIMARY_QUEUE, isolate=True, retry=_NO_RETRY)
def isolated_crash(payload: CrashPayload) -> ComputeResult:
    _write_marker(payload.marker_path, str(os.getpid()))
    gate = Path(payload.gate_path)
    deadline = time.monotonic() + 120.0
    while not gate.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    os._exit(payload.exit_code)


@actor(name=COMPUTE_ACTOR, queue=SIBLING_QUEUE, isolate=True)
def isolated_compute(payload: ComputePayload) -> ComputeResult:
    if payload.marker_path is not None:
        _write_marker(payload.marker_path, str(os.getpid()))
    return ComputeResult(pid=os.getpid(), value=payload.value * 2)


ACTORS: dict[str, ActorRef[Any, Any]] = {
    FOR_EACH_ACTOR: for_each_batch,
    CRASH_ACTOR: isolated_crash,
    COMPUTE_ACTOR: isolated_compute,
}


@dataclass(frozen=True, slots=True)
class IsolationEvidence:
    """Observed cooperative abort, crash containment, and sibling results."""

    worker_pid: int
    for_each_job_id: str
    for_each_status: str
    for_each_error_class: str | None
    for_each_items_started: tuple[str, ...]
    crash_job_id: str
    crash_status: str
    crash_error_class: str | None
    crash_child_pid: int
    crash_child_alive_after: bool
    sibling_job_id: str
    sibling_status: str
    sibling_result_pid: int
    sibling_result_value: int
    followup_job_id: str
    followup_status: str
    followup_result_pid: int
    followup_result_value: int
    worker_survived_crash: bool


def _read_int(path: Path) -> int | None:
    try:
        text = path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    return int(text) if text.isdigit() else None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


async def _job_row(conn: asyncpg.Connection, schema: str, job_id: Any) -> asyncpg.Record | None:
    return await conn.fetchrow(
        f"SELECT id, status::text AS status, error_class, result "  # noqa: S608  # Why: only the validated schema name is interpolated; the id is bound.
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )


async def _wait_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    worker: WorkerProcess,
    *,
    label: str,
) -> asyncpg.Record:
    async def _probe() -> asyncpg.Record | None:
        row = await _job_row(conn, schema, job_id)
        if row is None:
            return None
        return row if str(row["status"]) in ("succeeded", "failed") else None

    return await wait_until(
        f"{label} job {job_id} to reach a terminal state",
        _probe,
        worker=worker,
    )


def _result_field(row: asyncpg.Record, field: str) -> int:
    raw = row["result"]
    if raw is None:
        raise RuntimeError("the compute job finished without a result")
    value = decode_json_object(raw).get(field)
    if not isinstance(value, int):
        raise RuntimeError(f"compute result field {field!r} is not an integer: {value!r}")
    return value


async def run_isolation(environment: DemoEnvironment) -> IsolationEvidence:
    """Run the isolation scenario against *environment*."""
    with tempfile.TemporaryDirectory(prefix="actor-patterns-isolation-") as tmp:
        workdir = Path(tmp)
        async with running_worker(
            environment,
            scenario="isolation",
            queues=[FOR_EACH_QUEUE, PRIMARY_QUEUE, SIBLING_QUEUE],
            log_path=workdir / "worker.log",
            extra_env={
                "TASKQ_MAX_CONCURRENCY": "2",
                "TASKQ_ISOLATE_POOL_SIZE": "2",
                "TASKQ_ISOLATE_STARTUP_TIMEOUT": "20.0",
            },
        ) as worker:
            return await _run_isolation(environment, worker, workdir)


async def _run_isolation(
    environment: DemoEnvironment, worker: WorkerProcess, workdir: Path
) -> IsolationEvidence:
    schema = environment.schema
    worker_pid = worker.pid
    progress_path = workdir / "for-each-progress.txt"
    crash_marker = workdir / "crash-child.pid"
    gate_path = workdir / "release-crash.gate"
    sibling_marker = workdir / "sibling-child.pid"
    followup_marker = workdir / "followup-child.pid"
    crash_child_pid = 0

    conn = await asyncpg.connect(environment.dsn)
    try:
        async with TaskQ(dsn=environment.dsn, schema=schema, enable_redis=False) as client:
            batch_handle = await client.enqueue(
                for_each_batch,
                BatchPayload(
                    items=["ok", "ordinary-failure", "abort", "never-started"],
                    progress_path=str(progress_path),
                ),
            )
            batch_row = await _wait_terminal(
                conn, schema, batch_handle.job_id, worker, label="for_each"
            )
            items_started = tuple(
                line.strip()
                for line in progress_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            )
            say(
                "for_each collected the ordinary failure, propagated the abort item, "
                f"and started: {', '.join(items_started)}."
            )

            crash_handle = await client.enqueue(
                isolated_crash,
                CrashPayload(
                    marker_path=str(crash_marker),
                    gate_path=str(gate_path),
                ),
            )

            async def _crash_child_started() -> int | None:
                pid = _read_int(crash_marker)
                return pid if pid is not None else None

            crash_child_pid = await wait_until(
                "the isolated crash child to write its pid",
                _crash_child_started,
                worker=worker,
            )
            if crash_child_pid == worker_pid:
                raise RuntimeError("the isolated actor ran inside the worker process")

            sibling_handle = await client.enqueue(
                isolated_compute,
                ComputePayload(value=21, marker_path=str(sibling_marker)),
            )
            sibling_row = await _wait_terminal(
                conn, schema, sibling_handle.job_id, worker, label="sibling compute"
            )
            sibling_marker_pid = _read_int(sibling_marker)
            if sibling_marker_pid is None:
                raise RuntimeError("the sibling compute child did not write its pid")
            say(
                "A sibling isolated job completed in a separate child while the "
                "crashing child was parked."
            )

            gate_path.write_text("release", encoding="utf-8")
            crash_row = await _wait_terminal(
                conn, schema, crash_handle.job_id, worker, label="crash"
            )
            worker_survived = worker.is_running()
            if not worker_survived:
                raise RuntimeError("the worker process exited when its isolated child crashed")
            say(
                "The child exited abruptly and the worker contained it as "
                "IsolatedProcessCrashedError."
            )

            followup_handle = await client.enqueue(
                isolated_compute,
                ComputePayload(value=5, marker_path=str(followup_marker)),
            )
            followup_row = await _wait_terminal(
                conn, schema, followup_handle.job_id, worker, label="follow-up compute"
            )
            followup_marker_pid = _read_int(followup_marker)
            if followup_marker_pid is None:
                raise RuntimeError("the follow-up compute child did not write its pid")
            say("A follow-up isolated job succeeded in a replacement child process.")

            crash_child_alive_after = _pid_alive(crash_child_pid)
            evidence = IsolationEvidence(
                worker_pid=worker_pid,
                for_each_job_id=str(batch_handle.job_id),
                for_each_status=str(batch_row["status"]),
                for_each_error_class=None
                if batch_row["error_class"] is None
                else str(batch_row["error_class"]),
                for_each_items_started=items_started,
                crash_job_id=str(crash_handle.job_id),
                crash_status=str(crash_row["status"]),
                crash_error_class=None
                if crash_row["error_class"] is None
                else str(crash_row["error_class"]),
                crash_child_pid=crash_child_pid,
                crash_child_alive_after=crash_child_alive_after,
                sibling_job_id=str(sibling_handle.job_id),
                sibling_status=str(sibling_row["status"]),
                sibling_result_pid=_result_field(sibling_row, "pid"),
                sibling_result_value=_result_field(sibling_row, "value"),
                followup_job_id=str(followup_handle.job_id),
                followup_status=str(followup_row["status"]),
                followup_result_pid=_result_field(followup_row, "pid"),
                followup_result_value=_result_field(followup_row, "value"),
                worker_survived_crash=worker_survived,
            )
            return evidence
    finally:
        if not gate_path.exists():
            gate_path.write_text("release", encoding="utf-8")
        await conn.close()
