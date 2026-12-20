"""Worker-loop memory soak: measure resident-set growth while draining a backlog.

A real worker (``worker_main_async``: real dispatch loop, real LISTEN/NOTIFY,
real terminal writes) drains a backlog of trivial jobs while the process
samples its RSS every ``SAMPLE_EVERY`` completed jobs. The worker runs on
this process's event loop, so the sampled process is the worker process.

The recorded quantity is the least-squares RSS slope in bytes per processed
job plus the peak. The threshold is ``SLOPE_BOUND_BYTES_PER_JOB`` (2 KiB
per job, at most 100 MB over 50k jobs), the envelope a bounded loop may
warm up inside; a slope above that indicates retention proportional to
jobs processed.

Correctness is asserted before the slope is trusted: every seeded job must
be claimed exactly once and reach succeeded (attempts capped at 1).

Read-only with respect to src/; writes a JSON artifact under
benchmarks/results/. Use ``--dsn`` to reuse a PostgreSQL instance instead
of starting a container, ``--smoke`` for a quick end-to-end run, ``--keep``
to leave the container and schema behind, and ``--out`` to choose the
artifact path.

Run: .venv/bin/python benchmarks/backlog_rss_soak.py [--jobs 50000]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
from pydantic import BaseModel

from taskq.actor import actor  # pyright: ignore[reportPrivateUsage]

sys.path.insert(0, str(Path(__file__).parent))

from backlog_support import (  # pyright: ignore[reportMissingImports]  # Why: the sys.path bootstrap above is the benchmarks/ convention.
    ProvisionedPostgres,
    artifact_path,
    drop_schema,
    environment_metadata,
    start_postgres_container,
    stop_postgres_container,
    unique_schema,
    wait_ready,
)

from taskq._ids import new_job_id  # pyright: ignore[reportPrivateUsage]
from taskq.backend._enqueue import (  # pyright: ignore[reportPrivateUsage]
    _enqueue_batch_fast,  # Why: the private function is the COPY enqueue path; the seed must ride the production hot path.
)
from taskq.backend._protocol import EnqueueArgs  # pyright: ignore[reportPrivateUsage]
from taskq.backend._sql_templates import render  # pyright: ignore[reportPrivateUsage]
from taskq.migrate import apply_pending  # pyright: ignore[reportPrivateUsage]
from taskq.settings import WorkerSettings  # pyright: ignore[reportPrivateUsage]
from taskq.worker import worker_main_async  # pyright: ignore[reportPrivateUsage]

IMAGE = "postgres:18.6"

SERVER_FLAGS = ["-c", "max_connections=100", "-c", "shared_buffers=256MB"]

SOAK_JOBS = 50_000
SMOKE_JOBS = 200
ENQUEUE_CHUNK = 5_000
SAMPLE_EVERY = 500
SLOPE_BOUND_BYTES_PER_JOB = 2 * 1024  # 2 KiB/job: <=100 MB over the 50k soak

SOAK_ACTOR = "soak_actor"
SOAK_QUEUE = "soak_q"

RESULTS_DIR = Path(__file__).parent / "results"
RESULTS_NAME = "backlog-rss-soak.json"

# The soak's samples and counter live at module level: the actor body (a
# module-level def; get_type_hints cannot resolve function-local classes,
# so the handler and its payload model must be module-scope) writes them
# and the driver reads them, one event loop, no lock.
SAMPLES: list[tuple[int, int]] = []  # (jobs succeeded, VmRSS KiB)
_COUNT: dict[str, int] = {"done": 0}


class SoakPayload(BaseModel):
    """The soak job's payload shape (the actor contract: pydantic)."""

    i: int


@actor
async def soak_actor(payload: SoakPayload) -> dict[str, Any]:
    """The soaked body: count, sample the RSS on the cadence, return."""
    _COUNT["done"] += 1
    if _COUNT["done"] % SAMPLE_EVERY == 0:
        SAMPLES.append((_COUNT["done"], read_rss_kib()))
    return {"ok": True}


def read_rss_kib() -> int:
    """Return current RSS in KiB from /proc on Linux or ps on macOS."""
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        with status_path.open(encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
        raise RuntimeError("VmRSS not found in /proc/self/status")
    out = subprocess.run(  # noqa: S603  # Why: fixed ps arguments for this process only.
        ["ps", "-o", "rss=", "-p", str(os.getpid())],  # noqa: S607  # Why: ps is resolved from PATH.
        check=True,
        capture_output=True,
        text=True,
    )
    return int(out.stdout.strip())


def slope_per_job(samples: list[tuple[int, int]]) -> float:
    """Least-squares slope of RSS (KiB) against jobs completed, in bytes per job."""
    if not samples:
        raise RuntimeError("no RSS samples were collected")
    xs = [x for x, _ in samples]
    ys = [y for _, y in samples]
    mx = statistics.fmean(xs)
    my = statistics.fmean(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    if sxx == 0:
        raise RuntimeError("RSS slope requires at least two distinct job-count samples")
    return (sxy / sxx) * 1024  # KiB/job to bytes/job


async def run_soak(
    args: argparse.Namespace,
    *,
    dsn: str,
    schema: str,
    jobs: int,
    sample_every: int,
    provisioned: ProvisionedPostgres | None,
) -> None:
    t_start = time.perf_counter()
    if provisioned is not None:
        await wait_ready(dsn, label="postgres")

    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    schema_created = False
    try:
        conn = await asyncpg.connect(dsn)
        schema_created = True
        try:
            await apply_pending(conn, schema=schema)
            await conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
                "ON CONFLICT DO NOTHING",
                SOAK_ACTOR,
                SOAK_QUEUE,
            )
        finally:
            await conn.close()
        templates = render(schema)
        print(f"seeding {jobs:,} jobs into schema {schema}", flush=True)
        done = 0
        while done < jobs:
            n = min(ENQUEUE_CHUNK, jobs - done)
            args_list = [
                EnqueueArgs(
                    id=new_job_id(),
                    actor=SOAK_ACTOR,
                    queue=SOAK_QUEUE,
                    payload={"i": done + k},
                    max_attempts=1,
                    retry_kind="transient",
                    scheduled_at=None,
                )
                for k in range(n)
            ]
            wrote = await _enqueue_batch_fast(pool, templates, schema, args_list)
            assert wrote == n
            done += n

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_QUEUES": SOAK_QUEUE,
                "TASKQ_MAX_CONCURRENCY": "4",
                "TASKQ_HEALTH_ENABLED": "false",
            }
        )

        SAMPLES.clear()
        _COUNT["done"] = 0
        baseline = read_rss_kib()
        print(f"worker draining (baseline RSS {baseline:,} KiB)", flush=True)
        t0 = time.perf_counter()
        worker_task = asyncio.create_task(
            worker_main_async(settings, actor_registry={SOAK_ACTOR: soak_actor}, until_idle=True),
            name="rss-soak-worker",
        )
        try:
            await worker_task
        except BaseException:
            worker_task.cancel()
            with contextlib.suppress(BaseException):
                await worker_task
            raise
        wall = time.perf_counter() - t0
        print(f"drained in {wall:.1f}s", flush=True)

        succeeded = await pool.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE status = 'succeeded'"  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
        )
        assert succeeded == jobs, (succeeded, jobs)

        samples = list(SAMPLES)
        slope = slope_per_job(samples)
        peak_kib = max(y for _, y in samples)
        growth_mb = (peak_kib - baseline) / 1024
        verdict = (
            "flat-or-sublinear"
            if slope <= SLOPE_BOUND_BYTES_PER_JOB
            else "leak-shaped (over bound)"
        )
        print(
            f"RSS: baseline {baseline:,} KiB -> peak {peak_kib:,} KiB (+{growth_mb:,.1f} MB); "
            f"slope {slope:,.0f} bytes/job over {len(samples)} samples: {verdict}",
            flush=True,
        )

        env = await environment_metadata(
            dsn,
            mode="smoke" if args.smoke else "full",
            flags={
                "jobs": jobs,
                "sample_every": sample_every,
                "keep": args.keep,
                "dsn_provided": args.dsn is not None,
                "out": args.out,
            },
        )
        results = {
            "schema": 1,
            "recorded_at": datetime.now(UTC).isoformat(),
            "meta": {
                "image": provisioned.image if provisioned is not None else None,
                "container": (
                    f"{provisioned.container}:{provisioned.port}"
                    if provisioned is not None
                    else None
                ),
                "schema_name": schema,
                "jobs": jobs,
                "concurrency": 4,
                "sample_every": sample_every,
                "samples": len(samples),
                "worker": "worker_main_async(until_idle=True): the real dispatch loop",
                "rss_source": "/proc/self/status VmRSS on Linux, ps RSS on macOS (the worker process)",
                "slope_bound_bytes_per_job": SLOPE_BOUND_BYTES_PER_JOB,
                "bound_arithmetic": (
                    f"2 KiB/job x {jobs:,} jobs = {2 * jobs / 1024:,.1f} MB growth "
                    "envelope: pool/cache warm-up for a bounded loop; a slope beyond it is "
                    "retention proportional to jobs processed"
                ),
                "wall_s": time.perf_counter() - t_start,
            },
            "environment": env,
            "drain_wall_s": wall,
            "rss_baseline_kib": baseline,
            "rss_peak_kib": peak_kib,
            "rss_growth_mb": growth_mb,
            "slope_bytes_per_job": slope,
            "verdict": verdict,
            "samples": samples,
            "all_jobs_succeeded": True,
        }
        path = artifact_path(RESULTS_DIR, RESULTS_NAME, smoke=args.smoke, out=args.out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(results, indent=2, default=str) + "\n")
        print(f"\nresults -> {path}")
    finally:
        try:
            await pool.close()
        finally:
            if not args.keep and schema_created:
                await drop_schema(dsn, schema)
            elif args.keep:
                print(f"kept schema {schema}", flush=True)


def main() -> None:
    global SAMPLE_EVERY
    ap = argparse.ArgumentParser(description="Worker-loop RSS soak")
    ap.add_argument(
        "--dsn", default=None, help="reuse this PostgreSQL DSN instead of starting a container"
    )
    ap.add_argument("--jobs", type=int, default=None)
    ap.add_argument(
        "--out", default=None, help="artifact path (defaults to results/backlog-rss-soak.json)"
    )
    ap.add_argument(
        "--smoke",
        action="store_true",
        help="run a small end-to-end check without overwriting canonical artifacts",
    )
    ap.add_argument(
        "--keep", action="store_true", help="keep the container and schema after the run"
    )
    args = ap.parse_args()

    jobs = args.jobs if args.jobs is not None else (SMOKE_JOBS if args.smoke else SOAK_JOBS)
    sample_every = max(1, min(25, jobs // 4)) if args.smoke else SAMPLE_EVERY
    SAMPLE_EVERY = sample_every
    schema = unique_schema("tq_rss_soak")

    provisioned = None
    if args.dsn is None:
        provisioned = start_postgres_container(
            name_prefix="taskq-rss-soak",
            image=IMAGE,
            server_flags=SERVER_FLAGS,
        )
        dsn = provisioned.dsn
    else:
        dsn = args.dsn

    try:
        asyncio.run(
            run_soak(
                args,
                dsn=dsn,
                schema=schema,
                jobs=jobs,
                sample_every=sample_every,
                provisioned=provisioned,
            )
        )
    finally:
        if provisioned is not None and not args.keep:
            stop_postgres_container(provisioned.container)


if __name__ == "__main__":
    main()
