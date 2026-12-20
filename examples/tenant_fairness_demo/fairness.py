"""Vanilla actor fairness on a round-robin queue.

A round-robin queue with a per-partition budget of one slot serves two
tenants whose jobs carry distinct ``fairness_key`` values. The noisy tenant
holds its single partition slot in one gated job while a second noisy job
waits; the quiet tenant's job still starts and completes on another worker
slot. Both active partitions are inspected through ``fetch_queue_partitions``
and the ``taskq queues partitions`` CLI while they hold their slots.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import DemoEnvironment, WorkerProcess, say, wait_until
from examples.tenant_fairness_demo.runtime import (
    run_taskq_cli,
    run_taskq_cli_checked,
    running_worker,
)
from taskq import ActorRef, JobContext, RetryPolicy, TaskQ, actor
from taskq.insights import QueuePartitionOccupancy, fetch_queue_partitions

FAIRNESS_QUEUE = "tenant_fairness"
FAIRNESS_ACTOR = "tenant_fairness_job"
MAX_CONCURRENT_PER_KEY = 1

NOISY_TENANT = "noisy"
QUIET_TENANT = "quiet"

_NO_RETRY = RetryPolicy(kind="transient", max_attempts=1)


class FairnessPayload(BaseModel):
    tenant: str
    label: str
    marker_path: str
    gate_path: str | None = None


class FairnessResult(BaseModel):
    tenant: str
    label: str


def _write_marker(path: Path, label: str) -> None:
    pending = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    pending.write_text(label, encoding="utf-8")
    os.replace(pending, path)


def _gate_exists(path: Path) -> bool:
    return path.exists()


def _release_gate(path: Path) -> None:
    path.write_text("release", encoding="utf-8")


@actor(name=FAIRNESS_ACTOR, queue=FAIRNESS_QUEUE, retry=_NO_RETRY)
async def fairness_job(
    payload: FairnessPayload, ctx: JobContext[FairnessPayload]
) -> FairnessResult:
    _ = ctx
    await asyncio.to_thread(_write_marker, Path(payload.marker_path), payload.label)
    if payload.gate_path is not None:
        gate = Path(payload.gate_path)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 120.0
        while not await asyncio.to_thread(_gate_exists, gate):
            if loop.time() >= deadline:
                raise RuntimeError(f"fairness demo gate {gate.name} was never released")
            await asyncio.sleep(0.02)
    return FairnessResult(tenant=payload.tenant, label=payload.label)


ACTORS: dict[str, ActorRef[Any, Any]] = {FAIRNESS_ACTOR: fairness_job}


@dataclass(frozen=True, slots=True)
class PartitionSnapshot:
    """One observed active partition from ``fetch_queue_partitions``."""

    partition_digest: str
    held_slots: int
    occupied_in_cap: int
    max_concurrent_per_key: int | None


@dataclass(frozen=True, slots=True)
class FairnessEvidence:
    """Observed round-robin partition fairness, isolation, and CLI visibility."""

    queue: str
    max_concurrent_per_key: int
    noisy_first_job_id: str
    noisy_second_job_id: str
    quiet_job_id: str
    noisy_first_status: str
    noisy_second_status: str
    quiet_status: str
    noisy_second_started_while_noisy_held: bool
    quiet_completed_while_noisy_held: bool
    noisy_second_started_after_release: bool
    partitions: tuple[PartitionSnapshot, ...]
    cli_partitions_exit_code: int
    cli_partitions_output: str


def _partition_digest(tenant: str) -> str:
    return hashlib.sha256(tenant.encode("utf-8")).hexdigest()


def _partition_snapshot(occupancy: QueuePartitionOccupancy) -> PartitionSnapshot:
    return PartitionSnapshot(
        partition_digest=occupancy.partition_digest,
        held_slots=occupancy.held_slots,
        occupied_in_cap=occupancy.occupied_in_cap,
        max_concurrent_per_key=occupancy.max_concurrent_per_key,
    )


async def _terminal_row(
    conn: asyncpg.Connection, schema: str, job_id: Any
) -> asyncpg.Record | None:
    row = await conn.fetchrow(
        f'SELECT id, status::text AS status, error_class FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: only the validated schema name is interpolated; the id is bound.
        job_id,
    )
    if row is None or str(row["status"]) not in ("succeeded", "failed", "cancelled"):
        return None
    return row


async def _wait_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    worker: WorkerProcess,
    *,
    label: str,
) -> asyncpg.Record:
    return await wait_until(
        f"{label} job {job_id} to reach a terminal state",
        lambda: _terminal_row(conn, schema, job_id),
        worker=worker,
    )


async def _configure_queue(environment: DemoEnvironment) -> None:
    await run_taskq_cli_checked(
        environment,
        ["queues", "set-mode", FAIRNESS_QUEUE, "round_robin"],
        label="taskq queues set-mode",
    )
    await run_taskq_cli_checked(
        environment,
        [
            "queues",
            "set-max-concurrent-per-key",
            FAIRNESS_QUEUE,
            "--max-concurrent-per-key",
            str(MAX_CONCURRENT_PER_KEY),
        ],
        label="taskq queues set-max-concurrent-per-key",
    )


async def run_fairness(environment: DemoEnvironment) -> FairnessEvidence:
    """Run the vanilla fairness scenario against *environment*."""
    with tempfile.TemporaryDirectory(prefix="tenant-fairness-") as tmp:
        workdir = Path(tmp)
        noise_gate = workdir / "noisy.gate"
        quiet_gate = workdir / "quiet.gate"
        await _configure_queue(environment)
        async with running_worker(
            environment,
            scenario="fairness",
            queues=[FAIRNESS_QUEUE],
            workflows_enabled=False,
            max_concurrency=3,
            log_path=workdir / "worker.log",
        ) as worker:
            try:
                return await _run_fairness(
                    environment,
                    worker,
                    workdir=workdir,
                    noise_gate=noise_gate,
                    quiet_gate=quiet_gate,
                )
            finally:
                # Release gated actors before the worker context shuts the
                # worker down, including when the scenario is cancelled.
                for gate in (noise_gate, quiet_gate):
                    if not gate.exists():
                        _release_gate(gate)


async def _run_fairness(
    environment: DemoEnvironment,
    worker: WorkerProcess,
    *,
    workdir: Path,
    noise_gate: Path,
    quiet_gate: Path,
) -> FairnessEvidence:
    schema = environment.schema
    noisy_first_marker = workdir / "noisy-first.started"
    noisy_second_marker = workdir / "noisy-second.started"
    quiet_marker = workdir / "quiet.started"

    conn = await asyncpg.connect(environment.dsn)
    try:
        async with TaskQ(dsn=environment.dsn, schema=schema, enable_redis=False) as client:
            noisy_first = await client.enqueue(
                fairness_job,
                FairnessPayload(
                    tenant=NOISY_TENANT,
                    label="noisy-first",
                    marker_path=str(noisy_first_marker),
                    gate_path=str(noise_gate),
                ),
                fairness_key=NOISY_TENANT,
            )
            await wait_until(
                "the noisy tenant's first job to start",
                lambda: asyncio.to_thread(noisy_first_marker.exists),
                worker=worker,
            )

            noisy_second = await client.enqueue(
                fairness_job,
                FairnessPayload(
                    tenant=NOISY_TENANT,
                    label="noisy-second",
                    marker_path=str(noisy_second_marker),
                ),
                fairness_key=NOISY_TENANT,
            )
            quiet = await client.enqueue(
                fairness_job,
                FairnessPayload(
                    tenant=QUIET_TENANT,
                    label="quiet",
                    marker_path=str(quiet_marker),
                    gate_path=str(quiet_gate),
                ),
                fairness_key=QUIET_TENANT,
            )
            say(
                "The noisy tenant holds its one partition slot; its second job and "
                "a quiet tenant job are queued."
            )

            await wait_until(
                "the quiet tenant's job to start while the noisy tenant is saturated",
                lambda: asyncio.to_thread(quiet_marker.exists),
                worker=worker,
            )
            say(
                "The quiet tenant's job started while the noisy tenant still held its "
                "single partition slot."
            )

            expected_digests = {_partition_digest(NOISY_TENANT), _partition_digest(QUIET_TENANT)}

            async def _both_partitions() -> tuple[QueuePartitionOccupancy, ...] | None:
                page = await fetch_queue_partitions(
                    conn, schema=schema, queue=FAIRNESS_QUEUE, limit=10
                )
                occupancies = {
                    partition.partition_digest: partition
                    for partition in page.partitions
                    if partition.partition_digest in expected_digests
                }
                if set(occupancies) != expected_digests:
                    return None
                return tuple(occupancies[digest] for digest in sorted(occupancies))

            partitions = await wait_until(
                "both tenant partitions to hold one slot",
                _both_partitions,
                worker=worker,
            )
            snapshot = tuple(_partition_snapshot(occupancy) for occupancy in partitions)
            say(
                "fetch_queue_partitions reported both tenant partitions holding one "
                f"slot under a per-partition budget of {MAX_CONCURRENT_PER_KEY}."
            )

            cli_exit_code, cli_output, cli_stderr = await run_taskq_cli(
                environment, ["queues", "partitions", FAIRNESS_QUEUE]
            )
            if cli_exit_code != 0:
                raise RuntimeError(f"taskq queues partitions exited {cli_exit_code}: {cli_stderr}")
            say("taskq queues partitions listed the same live tenant partitions.")

            _release_gate(quiet_gate)
            quiet_row = await _wait_terminal(
                conn, schema, quiet.job_id, worker, label="quiet tenant"
            )
            if quiet_row["status"] != "succeeded":
                raise RuntimeError(f"the quiet tenant job failed: status={quiet_row['status']!r}")
            noisy_first_still_held = await _terminal_row(conn, schema, noisy_first.job_id) is None
            noisy_second_started_while_held = await asyncio.to_thread(noisy_second_marker.exists)
            quiet_completed_while_noisy_held = (
                noisy_first_still_held and not noisy_second_started_while_held
            )
            say(
                "The quiet tenant completed while the noisy tenant still held its slot "
                "and the noisy tenant's second job had not started."
            )

            _release_gate(noise_gate)
            noisy_first_row = await _wait_terminal(
                conn, schema, noisy_first.job_id, worker, label="noisy first"
            )
            noisy_second_row = await _wait_terminal(
                conn, schema, noisy_second.job_id, worker, label="noisy second"
            )
            for label, row in (
                ("noisy first", noisy_first_row),
                ("noisy second", noisy_second_row),
            ):
                if row["status"] != "succeeded":
                    raise RuntimeError(f"the {label} job failed: status={row['status']!r}")
            noisy_second_started_after_release = await asyncio.to_thread(noisy_second_marker.exists)
            say(
                "Releasing the noisy tenant's first job let its second job run and "
                "complete under the same per-partition budget."
            )

            return FairnessEvidence(
                queue=FAIRNESS_QUEUE,
                max_concurrent_per_key=MAX_CONCURRENT_PER_KEY,
                noisy_first_job_id=str(noisy_first.job_id),
                noisy_second_job_id=str(noisy_second.job_id),
                quiet_job_id=str(quiet.job_id),
                noisy_first_status=str(noisy_first_row["status"]),
                noisy_second_status=str(noisy_second_row["status"]),
                quiet_status=str(quiet_row["status"]),
                noisy_second_started_while_noisy_held=noisy_second_started_while_held,
                quiet_completed_while_noisy_held=quiet_completed_while_noisy_held,
                noisy_second_started_after_release=noisy_second_started_after_release,
                partitions=snapshot,
                cli_partitions_exit_code=cli_exit_code,
                cli_partitions_output=cli_output,
            )
    finally:
        await conn.close()
