"""The backlog campaign: queue hot paths measured at real backlog depth.

The latency ladder (``latency_ladder.py``) and the ops docs' wakeup promises
were measured against empty or toy backlogs. This campaign re-measures the
same quantities with 100k and 1,000,000 pending rows in the jobs table, the
queue depths an actual deployment accumulates, and records the curve:

1. **Claim latency vs depth**: the dispatch round (``dispatch_batch``, the
   real claim machinery from ``taskq.backend``) at depth checkpoints 1k,
   10k, 100k, and 1M, p50/p95/p99 per checkpoint at claim widths 1 (the
   latency shape) and 50 (the throughput shape). Depth labels are the
   checkpoint's initial pending count; each checkpoint's rounds consume the
   queue head and reset claimed rows back to pending so the depth the claim
   sees is exactly the checkpoint's.
2. **Wakeup latency at depth**: enqueue to actor-body-entry on a real worker
   (``worker_main_async``: real LISTEN/NOTIFY wake, real dispatch loop) with
   the depth backlog parked on a queue the probe workers do not serve. Arms:
   notify (the default) and poll (``TASKQ_NOTIFY_ENABLED=false``, the documented
   ``TASKQ_POLL_INTERVAL=1s`` fallback), interleaved sample by sample so
   machine drift cancels, at the 100k and 1M checkpoints. The claim stamp
   rides the actor body's ``time.perf_counter()``, and the worker runs in
   this process so the stamps share one clock.
3. **Dequeue throughput ceiling with N workers**: concurrent dispatch loops
   (1, 4, 16) draining a fresh 200k backlog with claim plus terminal write
   (``mark_succeeded``), jobs/s per rung.

Read-only with respect to src/. Writes a JSON artifact under
benchmarks/results/. By default it starts and tears down its own PostgreSQL
container with a unique name, dynamic host port, and ``creator_labels()``
ownership labels. Use ``--dsn`` to reuse a PostgreSQL instance without
starting Docker, ``--smoke`` for a quick end-to-end run that does not
overwrite the canonical artifact, ``--keep`` to leave the container and
schema behind, and ``--out`` to choose the artifact path. SERIAL: a
load-sensitive campaign; never run it concurrently with anything.

Run: .venv/bin/python benchmarks/backlog_throughput.py [--keep]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import (
    uuid4,  # noqa: TID251  # Why: the bench's synthetic worker ids are not TaskQ job ids; locality is irrelevant off the jobs table.
)

import asyncpg
from pydantic import BaseModel

from taskq.actor import actor  # pyright: ignore[reportPrivateUsage]
from taskq.context import JobContext  # pyright: ignore[reportPrivateUsage]

sys.path.insert(0, str(Path(__file__).parent))

from bench_support import (  # pyright: ignore[reportMissingImports]  # Why: the sys.path bootstrap above is the benchmarks/ convention.
    ProvisionedPostgres,
    artifact_path,
    drop_schema,
    environment_metadata,
    start_postgres_container,
    stop_postgres_container,
    unique_schema,
    wait_ready,
)
from tors_harness import (
    ms_distribution,  # pyright: ignore[reportMissingImports]  # Why: the sys.path bootstrap above is the benchmarks/ convention; pyright's include is src/tests/examples.
)

from taskq._ids import new_job_id  # pyright: ignore[reportPrivateUsage]
from taskq.backend._enqueue import (  # pyright: ignore[reportPrivateUsage]
    _enqueue_batch_fast,  # Why: the private function is the COPY enqueue path; the seed must ride the production hot path.
)
from taskq.backend._protocol import EnqueueArgs  # pyright: ignore[reportPrivateUsage]
from taskq.backend._sql_templates import render  # pyright: ignore[reportPrivateUsage]
from taskq.backend.clock import SystemClock  # pyright: ignore[reportPrivateUsage]
from taskq.backend.postgres import PostgresBackend  # pyright: ignore[reportPrivateUsage]
from taskq.backend.statemachine import TERMINAL_STATUSES  # pyright: ignore[reportPrivateUsage]
from taskq.migrate import apply_pending  # pyright: ignore[reportPrivateUsage]
from taskq.settings import WorkerSettings  # pyright: ignore[reportPrivateUsage]
from taskq.worker import worker_main_async  # pyright: ignore[reportPrivateUsage]

# ── Configuration ────────────────────────────────────────────────────────

IMAGE = "postgres:18.6"
SCHEMA = "tq_backlog"

SERVER_FLAGS = ["-c", "max_connections=200", "-c", "shared_buffers=512MB", "-c", "max_wal_size=8GB"]

#: Depth checkpoints: the ladder the campaign pins. 100k is the biggest
#: backlog the repo's prior evidence covered; 1M is the deployment shape
#: the docs never claimed.
DEPTH_CHECKPOINTS = [1_000, 10_000, 100_000, 1_000_000]
SMOKE_DEPTH_CHECKPOINTS = [50, 100]
SMOKE_CLAIM_ROUNDS = 2
SMOKE_WAKE_SAMPLES = 1
SMOKE_THROUGHPUT_SEED = 100
SEED_CHUNK = 5_000  # rows per _enqueue_batch_fast call

CLAIM_ROUNDS = 200  # claim rounds per checkpoint, per width
CLAIM_WIDTHS = [1, 50]  # dispatch_batch limit per shape
LOCK_LEASE = timedelta(seconds=30)

#: Wake samples per arm per checkpoint, enqueue → body entry on a real
#: worker. The depth backlog parks on a queue with no registered actor
#: (dispatch never claims it); probe jobs ride their own queue, so each
#: sample's claim is uncontended by the backlog while the backlog's plan
#: pressure (the thing being measured) is fully present.
WAKE_CHECKPOINTS = [100_000, 1_000_000]
WAKE_SAMPLES = 30
WAKE_SETTLE_S = 0.05

THROUGHPUT_SEED = 200_000
WORKER_LADDER = [1, 4, 16]

DEPTH_ACTOR = "depth_actor"
DEPTH_QUEUE = "depth_q"

RESULTS_DIR = Path(__file__).parent / "results"
RESULTS_NAME = "backlog-throughput.json"


# ── Seed: the COPY hot path, chunked ─────────────────────────────────────


async def seed_jobs(pool: asyncpg.Pool, schema: str, count: int, start_index: int) -> float:
    """Bulk-pend *count* rows via ``_enqueue_batch_fast`` (the production
    COPY enqueue path), on the actor/queue the probe worker never serves."""
    templates = render(schema)
    t0 = time.perf_counter()
    done = 0
    while done < count:
        n = min(SEED_CHUNK, count - done)
        args_list = [
            EnqueueArgs(
                id=new_job_id(),
                actor=DEPTH_ACTOR,
                queue=DEPTH_QUEUE,
                payload={"i": start_index + done + k},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=None,
            )
            for k in range(n)
        ]
        # The 1M seed's later chunks ride long-lived pooled connections;
        # this shared box's docker bridges drop them mid-run (measured:
        # InterfaceError, the underlying connection is closed, at the 1M
        # checkpoint's seed). A failed chunk is atomic (one COPY
        # transaction: either it wrote or it rolled back), so retry the
        # chunk on a fresh connection.
        for attempt in range(3):
            try:
                wrote = await _enqueue_batch_fast(pool, templates, schema, args_list)
                break
            except (asyncpg.exceptions.InterfaceError, ConnectionError, OSError) as exc:
                if attempt == 2:
                    raise
                print(f"      seed chunk retry {attempt + 1} after {exc!r}", flush=True)
                await asyncio.sleep(2)
        assert wrote == n, (wrote, n)
        done += n
    return time.perf_counter() - t0


# ── The shim backend (the tests' duck-typed deps shape) ──────────────────


class _DepsShim:
    def __init__(self, settings: WorkerSettings, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.heartbeat_pool = pool
        self.dispatcher_pool = pool


def make_backend(pg_dsn: str, pool: asyncpg.Pool, *, schema: str = SCHEMA) -> PostgresBackend:
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": schema}, validate=False
    )
    return PostgresBackend(
        _DepsShim(settings, pool),  # type: ignore[arg-type]  # Why: the same duck-typed deps shape the differential harness uses.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )


async def ensure_worker_row(pool: asyncpg.Pool, worker_id: Any, *, schema: str = SCHEMA) -> None:
    """Register the synthetic bench worker (the workers-table row the
    dispatch/terminal paths assume exists for the driving worker id)."""
    await pool.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) '  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
        "VALUES ($1, 'backlog-bench', $2, $3) ON CONFLICT (id) DO NOTHING",
        worker_id,
        0,
        [DEPTH_QUEUE],
    )


# ── Stage 1: claim latency vs depth ─────────────────────────────────────


async def claim_ladder(
    pg_dsn: str,
    checkpoints: list[int],
    *,
    schema: str = SCHEMA,
    claim_rounds: int = CLAIM_ROUNDS,
) -> list[dict[str, Any]]:
    pool = await asyncpg.create_pool(pg_dsn, min_size=2, max_size=4)
    backend = make_backend(pg_dsn, pool, schema=schema)
    worker_id = uuid4()
    await ensure_worker_row(pool, worker_id, schema=schema)
    queues = [DEPTH_QUEUE]
    results: list[dict[str, Any]] = []
    try:
        seeded = 0
        for depth in checkpoints:
            t_seed = await seed_jobs(pool, schema, depth - seeded, seeded)
            seeded = depth
            await pool.execute(f'ANALYZE "{schema}".jobs')

            checkpoint: dict[str, Any] = {"depth": depth, "seed_s": round(t_seed, 3), "claim": {}}
            for width in CLAIM_WIDTHS:
                samples: list[float] = []
                for round_no in range(claim_rounds):
                    t0 = time.perf_counter()
                    rows = await backend.dispatch_batch(worker_id, queues, width, LOCK_LEASE)
                    dt = (time.perf_counter() - t0) * 1000
                    if not rows:
                        raise AssertionError(
                            f"claim returned 0 rows at depth {depth} round {round_no}"
                        )
                    assert len(rows) <= width
                    samples.append(dt)
                    # Bookkeeping, not measurement: put the claimed rows
                    # back on the queue (pending, attempt reset), so the
                    # depth the next round sees is exactly the
                    # checkpoint's; at depth 1k the 200 x 50 rounds
                    # would otherwise drain their own backlog (measured:
                    # claim returned 0 rows at round 16). The claim above
                    # is the measured quantity; the per-job terminal
                    # write is stage 3's business, not this stage's.
                    await pool.execute(  # Why: schema is a benchmark-controlled identifier.
                        f"UPDATE \"{schema}\".jobs SET status = 'pending',"  # noqa: S608
                        " started_at = NULL, finished_at = NULL, attempt = 0,"
                        " locked_by_worker = NULL, lock_expires_at = NULL"
                        " WHERE id = ANY($1)",
                        [r.id for r in rows],
                    )
                checkpoint["claim"][f"limit_{width}"] = ms_distribution(samples)
                d = checkpoint["claim"][f"limit_{width}"]
                print(
                    f"    depth {depth:>9,} limit {width:>2}: "
                    f"p50 {d['p50_ms']:8.2f} ms  p95 {d['p95_ms']:8.2f} ms  "
                    f"p99 {d['p99_ms']:8.2f} ms",
                    flush=True,
                )
            checkpoint["note"] = (
                f"depth is the checkpoint's initial pending count; the {claim_rounds} "
                f"rounds per width claim at exactly this depth; each round "
                "resets its claimed rows to pending before the next"
            )
            results.append(checkpoint)
    finally:
        await pool.close()
    return results


# ── Stage 2: poll-vs-NOTIFY wakeup latency at depth ─────────────────────


class WakePayload(BaseModel):
    """The wake probe's payload shape (the actor contract: pydantic)."""

    probe: bool


#: body-entry stamps keyed by job id, written by the module-level probe
#: actor and popped by the driver on the same event loop (the worker runs
#: in this process, the latency ladder's shared-clock doctrine). Samples
#: are sequential, one probe job in flight per arm.
_STARTS: dict[Any, float] = {}


@actor
async def wake_probe_notify(payload: WakePayload, ctx: JobContext[WakePayload]) -> dict[str, Any]:
    """The notify arm's probe: the registry key must equal the ActorRef's
    own name, so each arm is its own named actor over the shared body."""
    return await _wake_body(payload, ctx)


@actor
async def wake_probe_poll(payload: WakePayload, ctx: JobContext[WakePayload]) -> dict[str, Any]:
    """The poll arm's probe (``TASKQ_NOTIFY_ENABLED=false`` on its worker)."""
    return await _wake_body(payload, ctx)


async def _wake_body(payload: WakePayload, ctx: JobContext[WakePayload]) -> dict[str, Any]:
    _STARTS[ctx.job_id] = time.perf_counter()
    return {"ok": True}


class _WakeProbe:
    """One real worker (``worker_main_async``), notify or poll arm.

    Each arm gets its own (actor, queue) pair (``wake_probe_notify`` /
    ``wake_probe_poll`` on separate queues) and registers only that actor:
    the arms run interleaved sample by sample, and disjoint queues are what
    keeps one arm's worker from claiming the other's probe jobs. The depth
    backlog (actor ``depth_actor``) has no registered actor on either
    worker, so its dispatch never claims it. The probe's claim is
    uncontended while the backlog's plan pressure is fully present.
    """

    def __init__(self, pg_dsn: str, *, notify: bool, schema: str = SCHEMA) -> None:
        self.arm = "notify" if notify else "poll"
        self.schema = schema
        self.actor_name = f"wake_probe_{self.arm}"
        self.queue = f"wake_q_{self.arm}"
        data: dict[str, str] = {
            "TASKQ_PG_DSN": pg_dsn,
            "TASKQ_SCHEMA_NAME": schema,
            # The worker's dispatch claims only its own queue set; without
            # this the worker registers queues=['default'] and never
            # claims the wake probes (measured: the soak's worker sat
            # pending on exactly this).
            "TASKQ_QUEUES": self.queue,
            "TASKQ_MAX_CONCURRENCY": "4",
            "TASKQ_HEALTH_ENABLED": "false",
            "TASKQ_LOG_LEVEL": "error",
        }
        if not notify:
            data["TASKQ_NOTIFY_ENABLED"] = "false"
        self.settings = WorkerSettings.load_from_dict(data)
        self.task: asyncio.Task[int] | None = None
        self.pool: asyncpg.Pool | None = None

    def _check_worker_alive(self) -> None:
        """Raise immediately if the background worker task has already exited."""
        if self.task is None or not self.task.done():
            return
        if self.task.cancelled():
            raise RuntimeError(f"wake worker ({self.arm}) was cancelled before finishing")
        exc = self.task.exception()
        if exc is not None:
            raise RuntimeError(f"wake worker ({self.arm}) exited with error: {exc}") from exc
        rc = self.task.result()
        raise RuntimeError(f"wake worker ({self.arm}) exited unexpectedly with code {rc}")

    async def start(self) -> None:
        actor = wake_probe_notify if self.arm == "notify" else wake_probe_poll
        self.pool = await asyncpg.create_pool(self.settings.pg_dsn, min_size=1, max_size=2)
        self.task = asyncio.create_task(
            worker_main_async(self.settings, actor_registry={self.actor_name: actor}),
            name=f"backlog-wake-worker-{self.arm}",
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            self._check_worker_alive()
            # Match by the arm's queue: the synthetic bench worker's row
            # (seeded by ensure_worker_row) would make a bare count useless.
            n = await self.pool.fetchval(
                f'SELECT count(*) FROM "{self.schema}"."workers" WHERE $1 = ANY(queues)',  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
                self.queue,
            )
            if n:
                await asyncio.sleep(0.5)
                self._check_worker_alive()
                return
            await asyncio.sleep(0.1)
        self._check_worker_alive()
        raise TimeoutError(f"wake worker ({self.arm}) never registered")

    async def sample(self, pool: asyncpg.Pool, templates: Any) -> tuple[float, Any]:
        """One enqueue -> body-entry sample; returns (ms, job_id)."""
        self._check_worker_alive()
        job_id = new_job_id()
        args = EnqueueArgs(
            id=job_id,
            actor=self.actor_name,
            queue=self.queue,
            payload={"probe": True},
            max_attempts=1,
            retry_kind="transient",
            scheduled_at=None,
        )
        t0 = time.perf_counter()
        _STARTS.pop(job_id, None)
        wrote = await _enqueue_batch_fast(pool, templates, self.schema, [args])
        assert wrote == 1
        status: str | None = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status = await pool.fetchval(
                f'SELECT status::text FROM "{self.schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
                job_id,
            )
            if status == "succeeded":
                break
            if status in TERMINAL_STATUSES:
                raise RuntimeError(
                    f"probe job {job_id} ({self.arm}) reached terminal status {status!r}"
                )
            self._check_worker_alive()
            await asyncio.sleep(0.002)
        else:
            self._check_worker_alive()
            raise TimeoutError(
                f"probe job {job_id} ({self.arm}) never succeeded (last status={status!r})"
            )
        start = _STARTS.pop(job_id, 0.0)
        assert start > 0, "actor body never stamped its start"
        return (start - t0) * 1000, job_id

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()
            with contextlib.suppress(BaseException):
                await self.task  # Why: teardown, the documented cancel path.
        if self.pool:
            await self.pool.close()


async def wake_arms(
    pg_dsn: str,
    checkpoints: list[int],
    *,
    schema: str = SCHEMA,
    wake_samples: int = WAKE_SAMPLES,
) -> list[dict[str, Any]]:
    """Poll-vs-NOTIFY at each wake checkpoint (the depth backlog in place)."""
    templates = render(schema)
    seed_pool = await asyncpg.create_pool(pg_dsn, min_size=2, max_size=4)
    results: list[dict[str, Any]] = []
    try:
        if checkpoints:
            # The claim stage leaves its deepest backlog in place; restart this
            # stage so each recorded depth is the actual pending population.
            await seed_pool.execute(  # Why: schema is a benchmark-controlled identifier.
                f'DELETE FROM "{schema}".jobs WHERE queue = $1',  # noqa: S608
                DEPTH_QUEUE,
            )
        seeded = 0
        for depth in checkpoints:
            t_seed = 0.0
            if seeded < depth:
                t_seed = await seed_jobs(seed_pool, schema, depth - seeded, seeded)
                seeded = depth
                await seed_pool.execute(f'ANALYZE "{schema}".jobs')

            # Both arms booted together, samples interleaved arm by arm so
            # machine drift cancels, the A/B harness's own doctrine.
            arms: dict[str, list[float]] = {"notify": [], "poll": []}
            workers = {
                arm: _WakeProbe(pg_dsn, notify=(arm == "notify"), schema=schema)
                for arm in ("notify", "poll")
            }
            probe_ids: dict[str, list[Any]] = {"notify": [], "poll": []}
            probe_pool: asyncpg.Pool | None = None
            try:
                for arm in ("notify", "poll"):
                    await workers[arm].start()
                probe_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
                for _ in range(wake_samples):
                    for arm in ("notify", "poll"):
                        dt, job_id = await workers[arm].sample(probe_pool, templates)
                        probe_ids[arm].append(job_id)
                        arms[arm].append(dt)
                        await asyncio.sleep(WAKE_SETTLE_S)
            finally:
                try:
                    if probe_pool is not None:
                        await probe_pool.close()
                finally:
                    for arm in ("notify", "poll"):
                        await workers[arm].stop()

            # Correctness before the timings are trusted: every probe job
            # this checkpoint enqueued must have run exactly once (attempts
            # capped at 1, so no silent double-run).
            conn = await asyncpg.connect(pg_dsn)
            try:
                this_checkpoint = [j for ids in probe_ids.values() for j in ids]
                assert len(this_checkpoint) == 2 * wake_samples
                ran = await conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
                    "WHERE id = ANY($1) AND status = 'succeeded'",
                    this_checkpoint,
                )
                assert ran == len(this_checkpoint), (ran, len(this_checkpoint))
            finally:
                await conn.close()

            row = {
                "depth": depth,
                "seed_s_for_depth": round(t_seed, 3),
                "samples": wake_samples,
                "notify": ms_distribution(arms["notify"]),
                "poll": ms_distribution(arms["poll"]),
                "poll_minus_notify_p50_ms": ms_distribution(arms["poll"])["p50_ms"]
                - ms_distribution(arms["notify"])["p50_ms"],
            }
            results.append(row)
            print(
                f"    depth {depth:>9,}: notify p50 {row['notify']['p50_ms']:7.2f} ms  "
                f"poll p50 {row['poll']['p50_ms']:7.2f} ms  "
                f"(poll - notify = {row['poll_minus_notify_p50_ms']:,.0f} ms)",
                flush=True,
            )
    finally:
        await seed_pool.close()
    return results


# ── Stage 3: dequeue throughput ceiling with N workers ──────────────────


async def throughput_ladder(
    pg_dsn: str,
    backlog: int,
    *,
    schema: str = SCHEMA,
) -> list[dict[str, Any]]:
    pool = await asyncpg.create_pool(pg_dsn, min_size=2, max_size=8)
    results: list[dict[str, Any]] = []
    try:
        for n_workers in WORKER_LADDER:
            # Clean slate per rung: drop the queue's prior rows (terminal
            # and pending) so no rung inherits another's backlog, then
            # seed fresh.
            await pool.execute(  # Why: schema is a benchmark-controlled identifier.
                f'DELETE FROM "{schema}".jobs WHERE queue = $1',  # noqa: S608
                DEPTH_QUEUE,
            )
            t_seed = await seed_jobs(pool, schema, backlog, 10_000_000)
            await pool.execute(f'ANALYZE "{schema}".jobs')

            async def drain_one() -> int:
                backend = make_backend(pg_dsn, pool, schema=schema)
                worker_id = uuid4()
                await ensure_worker_row(pool, worker_id, schema=schema)
                drained = 0
                while True:
                    rows = await backend.dispatch_batch(worker_id, [DEPTH_QUEUE], 50, LOCK_LEASE)
                    if not rows:
                        return drained
                    for r in rows:
                        ok = await backend.mark_succeeded(
                            r.id, worker_id, attempt=r.attempt, claim_epoch=r.claim_epoch
                        )
                        assert ok, r.id
                    drained += len(rows)

            t0 = time.perf_counter()
            got = await asyncio.gather(*[drain_one() for _ in range(n_workers)])
            wall = time.perf_counter() - t0
            total = sum(got)
            assert total == backlog, (total, backlog)
            row = {
                "workers": n_workers,
                "backlog": backlog,
                "wall_s": round(wall, 3),
                "jobs_per_s": total / wall,
                "jobs_per_s_per_worker": total / wall / n_workers,
                "claimed": got,
                "seed_s": round(t_seed, 3),
            }
            results.append(row)
            print(
                f"    workers {n_workers:>2}: {row['jobs_per_s']:10,.0f} jobs/s "
                f"({row['jobs_per_s_per_worker']:,.0f} per worker), wall {wall:.1f}s",
                flush=True,
            )
    finally:
        await pool.close()
    return results


# ── Main ─────────────────────────────────────────────────────────────────


async def run_campaign(
    args: argparse.Namespace,
    *,
    dsn: str,
    schema: str,
    depths: list[int],
    wake_checkpoints: list[int],
    claim_rounds: int,
    wake_samples: int,
    throughput_seed: int,
    provisioned: ProvisionedPostgres | None,
) -> None:
    t_start = time.perf_counter()
    if provisioned is not None:
        await wait_ready(dsn, label="postgres")
    print(f"backlog campaign: depths {depths}; schema {schema}", flush=True)

    schema_created = False
    try:
        print("[1/5] schema", flush=True)
        conn = await asyncpg.connect(dsn)
        schema_created = True
        try:
            await apply_pending(conn, schema=schema)
            # Each wake arm's (actor, queue) pair: the arms run interleaved on
            # disjoint queues, so neither worker can claim the other's probes.
            await conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608  # Why: schema is a benchmark-controlled identifier.
                "ON CONFLICT DO NOTHING",
                "wake_probe_notify",
                "wake_q_notify",
            )
            await conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608
                "ON CONFLICT DO NOTHING",
                "wake_probe_poll",
                "wake_q_poll",
            )
            # The depth backlog's actor needs a registered (actor, queue) row:
            # dispatch's capacity chain enumerates registered actors only, so
            # without it the claim admits nothing. The wake worker never
            # touches this queue because its dispatch rides its own
            # registry's queues, and 'depth_actor' is not in it.
            await conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608
                "ON CONFLICT DO NOTHING",
                DEPTH_ACTOR,
                DEPTH_QUEUE,
            )
        finally:
            await conn.close()

        print("[2/5] claim latency vs depth", flush=True)
        claim = await claim_ladder(dsn, depths, schema=schema, claim_rounds=claim_rounds)

        print("[3/5] wake arms (notify vs poll) at depth", flush=True)
        wake = await wake_arms(dsn, wake_checkpoints, schema=schema, wake_samples=wake_samples)

        print("[4/5] dequeue throughput ladder", flush=True)
        throughput = await throughput_ladder(dsn, throughput_seed, schema=schema)

        print("[5/5] results", flush=True)
        env = await environment_metadata(
            dsn,
            mode="smoke" if args.smoke else "full",
            flags={
                "depths": depths,
                "claim_rounds": claim_rounds,
                "wake_samples": wake_samples,
                "throughput_seed": throughput_seed,
                "wake_checkpoints": wake_checkpoints,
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
                "server_flags": SERVER_FLAGS if provisioned is not None else None,
                "depth_checkpoints": depths,
                "claim_rounds_per_checkpoint": claim_rounds,
                "claim_widths": CLAIM_WIDTHS,
                "wake_checkpoints": wake_checkpoints,
                "wake_samples_per_arm": wake_samples,
                "throughput_backlog": throughput_seed,
                "worker_ladder": WORKER_LADDER,
                "seed_path": "_enqueue_batch_fast (the production COPY enqueue path)",
                "wall_s": time.perf_counter() - t_start,
            },
            "environment": env,
            "claim_latency_vs_depth": claim,
            "wake_latency_vs_depth": wake,
            "throughput_ladder": throughput,
        }
        path = artifact_path(RESULTS_DIR, RESULTS_NAME, smoke=args.smoke, out=args.out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(results, indent=2, default=str) + "\n")
        print(f"\nresults -> {path}")
        print(f"(wall {time.perf_counter() - t_start:.0f}s)")
    finally:
        if not args.keep and schema_created:
            await drop_schema(dsn, schema)
        elif args.keep:
            print(f"kept schema {schema}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Backlog-depth campaign benchmark")
    ap.add_argument(
        "--dsn", default=None, help="reuse this PostgreSQL DSN instead of starting a container"
    )
    ap.add_argument(
        "--out", default=None, help="artifact path (defaults to results/backlog-throughput.json)"
    )
    ap.add_argument("--depths", type=str, default=None)
    ap.add_argument("--claim-rounds", type=int, default=None)
    ap.add_argument("--wake-samples", type=int, default=None)
    ap.add_argument("--throughput-seed", type=int, default=None)
    ap.add_argument(
        "--smoke",
        action="store_true",
        help="run a small end-to-end check without overwriting canonical artifacts",
    )
    ap.add_argument(
        "--keep", action="store_true", help="keep the container and schema after the run"
    )
    args = ap.parse_args()

    if args.smoke:
        depths = (
            [int(d) for d in args.depths.split(",")] if args.depths else SMOKE_DEPTH_CHECKPOINTS
        )
        claim_rounds = args.claim_rounds if args.claim_rounds is not None else SMOKE_CLAIM_ROUNDS
        wake_samples = args.wake_samples if args.wake_samples is not None else SMOKE_WAKE_SAMPLES
        throughput_seed = (
            args.throughput_seed if args.throughput_seed is not None else SMOKE_THROUGHPUT_SEED
        )
        wake_checkpoints = [depths[-1]]
    else:
        depths = [int(d) for d in args.depths.split(",")] if args.depths else DEPTH_CHECKPOINTS
        claim_rounds = args.claim_rounds if args.claim_rounds is not None else CLAIM_ROUNDS
        wake_samples = args.wake_samples if args.wake_samples is not None else WAKE_SAMPLES
        throughput_seed = (
            args.throughput_seed if args.throughput_seed is not None else THROUGHPUT_SEED
        )
        wake_checkpoints = [d for d in WAKE_CHECKPOINTS if d in depths]

    schema = unique_schema("tq_backlog")

    provisioned = None
    if args.dsn is None:
        provisioned = start_postgres_container(
            name_prefix="taskq-backlog-throughput",
            image=IMAGE,
            server_flags=SERVER_FLAGS,
        )
        dsn = provisioned.dsn
    else:
        dsn = args.dsn

    try:
        asyncio.run(
            run_campaign(
                args,
                dsn=dsn,
                schema=schema,
                depths=depths,
                wake_checkpoints=wake_checkpoints,
                claim_rounds=claim_rounds,
                wake_samples=wake_samples,
                throughput_seed=throughput_seed,
                provisioned=provisioned,
            )
        )
    finally:
        if provisioned is not None and not args.keep:
            stop_postgres_container(provisioned.container)


if __name__ == "__main__":
    main()
