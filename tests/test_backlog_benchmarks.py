"""Behavioural coverage for backlog benchmark command-line entry points."""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

import pytest
from benchmarks import backlog_rss_soak, backlog_throughput, bench_support

from taskq.settings import WorkerSettings


def test_smoke_artifacts_are_separate_unless_an_output_is_explicit(
    tmp_path: Path,
) -> None:
    """Default smoke output cannot overwrite the tracked full-run artifact."""
    canonical = bench_support.artifact_path(tmp_path, "backlog-rss-soak.json", smoke=False)
    smoke = bench_support.artifact_path(tmp_path, "backlog-rss-soak.json", smoke=True)
    explicit = tmp_path / "chosen.json"

    assert canonical == tmp_path / "backlog-rss-soak.json"
    assert smoke == tmp_path / "backlog-rss-soak.smoke.json"
    assert (
        bench_support.artifact_path(
            tmp_path, "backlog-rss-soak.json", smoke=True, out=str(explicit)
        )
        == explicit
    )


async def test_schema_cleanup_surfaces_connection_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed schema drop is a cleanup error, not a successful warning-only exit."""

    async def fail_connect(dsn: str, **kwargs: object) -> None:
        raise ConnectionError("schema cleanup connection failed")

    monkeypatch.setattr(bench_support.asyncpg, "connect", fail_connect)

    with pytest.raises(ConnectionError, match="schema cleanup connection failed"):
        await bench_support.drop_schema("postgresql://caller-provided/taskq", "tq_cleanup")


def test_smoke_explicit_job_count_uses_a_cadence_that_collects_samples(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit small smoke workload must still produce several RSS samples."""
    captured: dict[str, int] = {}

    async def fake_run_soak(
        args: argparse.Namespace,
        *,
        dsn: str,
        schema: str,
        jobs: int,
        sample_every: int,
        provisioned: bench_support.ProvisionedPostgres | None,
    ) -> None:
        captured.update(jobs=jobs, sample_every=sample_every)

    monkeypatch.setattr(backlog_rss_soak, "run_soak", fake_run_soak)
    monkeypatch.setattr(backlog_rss_soak, "SAMPLE_EVERY", 500)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "backlog_rss_soak.py",
            "--smoke",
            "--jobs",
            "100",
            "--dsn",
            "postgresql://taskq:taskq@localhost/taskq",
        ],
    )

    backlog_rss_soak.main()

    assert captured == {"jobs": 100, "sample_every": 25}
    assert captured["jobs"] // captured["sample_every"] == 4


@pytest.mark.parametrize(
    ("failure_stage", "expect_cleanup"),
    [("run", False), ("port", True)],
    ids=["creation-failure", "port-discovery-failure"],
)
def test_container_cleanup_only_targets_a_container_created_by_the_run(
    monkeypatch: pytest.MonkeyPatch, failure_stage: str, expect_cleanup: bool
) -> None:
    """A failed Docker run must not remove a same-named container owned by another run."""
    removed: list[str] = []

    def fake_subprocess_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if cmd[1] == failure_stage:
            raise subprocess.CalledProcessError(1, cmd, stderr="docker operation failed")
        if cmd[1] == "rm":
            removed.append(cmd[-1])
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        stdout = "container-id" if cmd[1] == "run" else "127.0.0.1:54321"
        return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")

    monkeypatch.setattr(bench_support.subprocess, "run", fake_subprocess_run)

    with pytest.raises(subprocess.CalledProcessError):
        bench_support.start_postgres_container(
            name_prefix="taskq-backlog-test", image="postgres:18.6", server_flags=[]
        )

    assert bool(removed) is expect_cleanup


async def test_wake_stage_starts_at_recorded_depth_and_stops_workers_on_startup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wake depth excludes the claim stage's rows and partial startup tears down both arms."""

    class SeedPool:
        def __init__(self) -> None:
            self.closed = False
            self.queries: list[str] = []

        async def execute(self, query: str, *args: object) -> None:
            self.queries.append(query)

        async def close(self) -> None:
            self.closed = True

    class WakeWorker:
        instances: ClassVar[list[WakeWorker]] = []

        def __init__(self, dsn: str, *, notify: bool, schema: str) -> None:
            self.arm = "notify" if notify else "poll"
            self.schema = schema
            self.stopped = False
            self.instances.append(self)

        async def start(self) -> None:
            if self.arm == "poll":
                raise RuntimeError("worker startup failed")

        async def stop(self) -> None:
            self.stopped = True

    seed_pool = SeedPool()

    async def fake_create_pool(dsn: str, *, min_size: int, max_size: int) -> SeedPool:
        return seed_pool

    async def fake_seed_jobs(pool: SeedPool, schema: str, count: int, start_index: int) -> float:
        return 0.0

    WakeWorker.instances.clear()
    monkeypatch.setattr(backlog_throughput.asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr(backlog_throughput, "seed_jobs", fake_seed_jobs)
    monkeypatch.setattr(backlog_throughput, "_WakeProbe", WakeWorker)

    with pytest.raises(RuntimeError, match="worker startup failed"):
        await backlog_throughput.wake_arms("postgresql://localhost/taskq", [100])

    assert [worker.stopped for worker in WakeWorker.instances] == [True, True]
    assert seed_pool.closed
    assert seed_pool.queries[0].startswith('DELETE FROM "tq_backlog".jobs')
    assert seed_pool.queries[1] == 'ANALYZE "tq_backlog".jobs'


async def test_external_dsn_results_do_not_claim_self_provisioned_server_flags(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A caller-provided server must not inherit the container's recorded configuration."""

    class Connection:
        async def execute(self, query: str, *args: object) -> None:
            pass

        async def close(self) -> None:
            pass

    async def fake_connect(dsn: str) -> Connection:
        return Connection()

    async def fake_apply_pending(conn: Connection, *, schema: str) -> None:
        pass

    async def empty_stage(
        dsn: str, values: list[int] | int, **kwargs: object
    ) -> list[dict[str, object]]:
        return []

    async def fake_environment_metadata(
        dsn: str, *, mode: str, flags: dict[str, object]
    ) -> dict[str, object]:
        return {"mode": mode, "flags": dict(flags)}

    async def fake_drop_schema(dsn: str, schema: str) -> None:
        pass

    monkeypatch.setattr(backlog_throughput.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(backlog_throughput, "apply_pending", fake_apply_pending)
    monkeypatch.setattr(backlog_throughput, "claim_ladder", empty_stage)
    monkeypatch.setattr(backlog_throughput, "wake_arms", empty_stage)
    monkeypatch.setattr(backlog_throughput, "throughput_ladder", empty_stage)
    monkeypatch.setattr(backlog_throughput, "environment_metadata", fake_environment_metadata)
    monkeypatch.setattr(backlog_throughput, "drop_schema", fake_drop_schema)
    output = tmp_path / "external.json"
    args = argparse.Namespace(
        smoke=False,
        keep=False,
        dsn="postgresql://caller-provided/taskq",
        out=str(output),
    )

    await backlog_throughput.run_campaign(
        args,
        dsn=args.dsn,
        schema="tq_external",
        depths=[100],
        wake_checkpoints=[],
        claim_rounds=1,
        wake_samples=1,
        throughput_seed=100,
        provisioned=None,
    )

    metadata = json.loads(output.read_text())["meta"]
    assert metadata["server_flags"] is None


def test_rss_slope_rejects_a_single_sample() -> None:
    """One observation cannot support a flat-memory verdict."""
    with pytest.raises(RuntimeError, match="distinct job-count samples"):
        backlog_rss_soak.slope_per_job([(1, 1024)])


def test_rss_slope_reports_least_squares_bytes_per_job() -> None:
    assert bench_support.slope_per_job([(0, 10), (2, 20), (4, 30)]) == 5 * 1024


async def test_soak_drops_schema_when_pool_close_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pool teardown failure must not skip the separate schema teardown."""

    class Pool:
        async def close(self) -> None:
            raise RuntimeError("pool close failed")

    class Connection:
        async def close(self) -> None:
            pass

    async def fake_create_pool(dsn: str, *, min_size: int, max_size: int) -> Pool:
        return Pool()

    async def fake_connect(dsn: str) -> Connection:
        return Connection()

    async def fail_migration(conn: Connection, *, schema: str) -> None:
        raise RuntimeError("migration failed")

    dropped: list[str] = []

    async def fake_drop_schema(dsn: str, schema: str) -> None:
        dropped.append(schema)

    monkeypatch.setattr(backlog_rss_soak.asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr(backlog_rss_soak.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(backlog_rss_soak, "apply_pending", fail_migration)
    monkeypatch.setattr(backlog_rss_soak, "drop_schema", fake_drop_schema)

    with pytest.raises(RuntimeError, match="pool close failed"):
        await backlog_rss_soak.run_soak(
            argparse.Namespace(
                smoke=True,
                keep=False,
                dsn="postgresql://caller-provided/taskq",
                out=None,
            ),
            dsn="postgresql://caller-provided/taskq",
            schema="tq_external",
            jobs=1,
            sample_every=1,
            provisioned=None,
        )

    assert dropped == ["tq_external"]


@pytest.mark.parametrize(
    ("jobs", "expected_sample_every"),
    [(200, 50), (750, 187), (1200, 300), (50_000, 500)],
)
def test_non_smoke_job_counts_adapt_cadence_without_mutating_default(
    monkeypatch: pytest.MonkeyPatch,
    jobs: int,
    expected_sample_every: int,
) -> None:
    """Small non-smoke RSS soaks adapt their cadence so slope calculation succeeds."""
    captured: dict[str, int] = {}

    async def fake_run_soak(
        args: argparse.Namespace,
        *,
        dsn: str,
        schema: str,
        jobs: int,
        sample_every: int,
        provisioned: bench_support.ProvisionedPostgres | None,
    ) -> None:
        captured.update(jobs=jobs, sample_every=sample_every)

    default_sample_every = backlog_rss_soak.SAMPLE_EVERY
    monkeypatch.setattr(backlog_rss_soak, "run_soak", fake_run_soak)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "backlog_rss_soak.py",
            "--jobs",
            str(jobs),
            "--dsn",
            "postgresql://taskq:taskq@localhost/taskq",
        ],
    )

    backlog_rss_soak.main()

    assert captured == {"jobs": jobs, "sample_every": expected_sample_every}
    assert captured["jobs"] // captured["sample_every"] >= 2
    assert default_sample_every == backlog_rss_soak.SAMPLE_EVERY


@pytest.mark.parametrize("raw_jobs", ["0", "1"])
def test_rss_soak_cli_rejects_fewer_than_two_jobs(
    monkeypatch: pytest.MonkeyPatch,
    raw_jobs: str,
) -> None:
    """The CLI rejects workloads too small to compute an RSS slope before provisioning."""
    called = False

    async def fail_if_called(*args: object, **kwargs: object) -> None:
        nonlocal called
        called = True

    monkeypatch.setattr(backlog_rss_soak, "run_soak", fail_if_called)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "backlog_rss_soak.py",
            "--jobs",
            raw_jobs,
            "--dsn",
            "postgresql://taskq:taskq@localhost/taskq",
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        backlog_rss_soak.main()

    assert exc_info.value.code == 2
    assert not called


def _install_soak_doubles(
    monkeypatch: pytest.MonkeyPatch,
    *,
    captured_settings: list[WorkerSettings],
    rss_start: int = 10_000,
    rss_step: int = 10,
) -> None:
    """Install lightweight boundary doubles for in-process run_soak tests."""
    jobs_seeded = {"count": 0}
    rss_calls = {"count": 0}

    class FakePool:
        async def fetchval(self, query: str, *args: object) -> int:
            return jobs_seeded["count"]

        async def close(self) -> None:
            pass

    class FakeConnection:
        async def execute(self, query: str, *args: object) -> None:
            pass

        async def close(self) -> None:
            pass

    async def fake_create_pool(dsn: str, *, min_size: int, max_size: int) -> FakePool:
        return FakePool()

    async def fake_connect(dsn: str) -> FakeConnection:
        return FakeConnection()

    async def fake_apply_pending(conn: FakeConnection, *, schema: str) -> None:
        pass

    async def fake_enqueue_batch_fast(
        pool: FakePool, templates: object, schema: str, args_list: Sequence[object]
    ) -> int:
        jobs_seeded["count"] += len(args_list)
        return len(args_list)

    async def fake_worker_main_async(
        settings: WorkerSettings,
        *,
        actor_registry: dict[str, Any],
        until_idle: bool = False,
    ) -> int:
        captured_settings.append(settings)
        actor_ref = actor_registry[backlog_rss_soak.SOAK_ACTOR]
        for index in range(jobs_seeded["count"]):
            await actor_ref(backlog_rss_soak.SoakPayload(i=index))
        return 0

    def fake_read_rss_kib() -> int:
        reading = rss_start + rss_calls["count"] * rss_step
        rss_calls["count"] += 1
        return reading

    async def fake_environment_metadata(
        dsn: str, *, mode: str, flags: dict[str, object]
    ) -> dict[str, object]:
        return {"mode": mode, "flags": dict(flags)}

    async def fake_drop_schema(dsn: str, schema: str) -> None:
        pass

    monkeypatch.setattr(backlog_rss_soak.asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr(backlog_rss_soak.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(backlog_rss_soak, "apply_pending", fake_apply_pending)
    monkeypatch.setattr(backlog_rss_soak, "_enqueue_batch_fast", fake_enqueue_batch_fast)
    monkeypatch.setattr(backlog_rss_soak, "worker_main_async", fake_worker_main_async)
    monkeypatch.setattr(backlog_rss_soak, "read_rss_kib", fake_read_rss_kib)
    monkeypatch.setattr(backlog_rss_soak, "environment_metadata", fake_environment_metadata)
    monkeypatch.setattr(backlog_rss_soak, "drop_schema", fake_drop_schema)


@pytest.mark.parametrize(
    ("jobs", "sample_every", "expected_counts"),
    [
        (200, 50, [50, 100, 150, 200]),
        (750, 187, [187, 374, 561, 748, 750]),
        (1200, 500, [500, 1000, 1200]),
    ],
    ids=["small-exact-200", "small-non-multiple-750", "non-multiple-1200"],
)
async def test_run_soak_records_final_sample_computes_slope_and_sets_error_log_level(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    jobs: int,
    sample_every: int,
    expected_counts: list[int],
) -> None:
    """Non-smoke small and non-multiple runs append a final sample, write an artifact, and quiet logs."""
    captured_settings: list[WorkerSettings] = []
    _install_soak_doubles(monkeypatch, captured_settings=captured_settings)
    output = tmp_path / f"soak-{jobs}.json"
    args = argparse.Namespace(
        smoke=False,
        keep=False,
        dsn="postgresql://caller-provided/taskq",
        out=str(output),
    )

    await backlog_rss_soak.run_soak(
        args,
        dsn=args.dsn,
        schema="tq_soak_unit",
        jobs=jobs,
        sample_every=sample_every,
        provisioned=None,
    )

    artifact = json.loads(output.read_text())
    samples = [tuple(point) for point in artifact["samples"]]
    assert [count for count, _ in samples] == expected_counts
    assert artifact["meta"]["jobs"] == jobs
    assert artifact["meta"]["sample_every"] == sample_every
    assert artifact["meta"]["samples"] == len(expected_counts)
    assert artifact["environment"]["flags"]["sample_every"] == sample_every
    assert artifact["slope_bytes_per_job"] == pytest.approx(bench_support.slope_per_job(samples))
    assert artifact["all_jobs_succeeded"] is True
    assert len(captured_settings) == 1
    assert captured_settings[0].log_level == "ERROR"


async def test_run_soak_direct_calls_reset_state_and_apply_explicit_cadence(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Consecutive direct run_soak calls honor each call's cadence with clean state reset."""
    captured_settings: list[WorkerSettings] = []
    first_out = tmp_path / "first.json"
    second_out = tmp_path / "second.json"

    for out, sample_every, expected in [
        (first_out, 3, [3, 6, 9, 10]),
        (second_out, 4, [4, 8, 10]),
    ]:
        _install_soak_doubles(monkeypatch, captured_settings=captured_settings)
        args = argparse.Namespace(
            smoke=False,
            keep=False,
            dsn="postgresql://caller-provided/taskq",
            out=str(out),
        )
        await backlog_rss_soak.run_soak(
            args,
            dsn=args.dsn,
            schema="tq_soak_direct",
            jobs=10,
            sample_every=sample_every,
            provisioned=None,
        )
        artifact = json.loads(out.read_text())
        assert artifact["meta"]["sample_every"] == sample_every
        assert [count for count, _ in artifact["samples"]] == expected


@pytest.mark.parametrize("notify", [True, False], ids=["notify-arm", "poll-arm"])
def test_wake_probe_settings_configure_error_log_level_and_explicit_schema(
    notify: bool,
) -> None:
    """Wake probe workers suppress INFO logging and bind to the requested schema."""
    probe = backlog_throughput._WakeProbe(  # pyright: ignore[reportPrivateUsage]  # Why: _WakeProbe constructs the measured worker settings.
        "postgresql://caller-provided/taskq",
        notify=notify,
        schema="tq_custom_wake",
    )

    assert probe.settings.log_level == "ERROR"
    assert probe.settings.schema_name == "tq_custom_wake"
    assert probe.settings.notify_enabled is notify


async def test_run_campaign_direct_call_executes_and_records_non_default_parameters(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Direct run_campaign calls propagate schema, rounds, samples, and backlog to all stages."""
    custom_schema = "tq_direct_custom"
    executed_queries: list[str] = []
    probe_schemas: list[str] = []
    original_globals = (
        backlog_throughput.SCHEMA,
        backlog_throughput.CLAIM_ROUNDS,
        backlog_throughput.WAKE_SAMPLES,
        backlog_throughput.THROUGHPUT_SEED,
    )

    @dataclass(frozen=True)
    class FakeRow:
        id: int
        attempt: int = 1
        claim_epoch: int = 1

    class FakePool:
        def __init__(self) -> None:
            self.drain_mode = False
            self.pending_throughput = 0

        async def execute(self, query: str, *args: object) -> None:
            executed_queries.append(query)

        async def close(self) -> None:
            pass

    class FakeConnection:
        async def execute(self, query: str, *args: object) -> None:
            executed_queries.append(query)

        async def fetchval(self, query: str, *args: object) -> int:
            executed_queries.append(query)
            if args and isinstance(args[0], list):
                return len(args[0])
            return 0

        async def close(self) -> None:
            pass

    class FakeBackend:
        def __init__(self, pool: FakePool, schema: str) -> None:
            self.pool = pool
            self.schema = schema

        async def dispatch_batch(
            self, worker_id: object, queues: list[str], limit: int, lease: object
        ) -> list[FakeRow]:
            if self.pool.drain_mode:
                if self.pool.pending_throughput <= 0:
                    return []
                take = min(limit, self.pool.pending_throughput)
                self.pool.pending_throughput -= take
                return [FakeRow(id=i) for i in range(take)]
            return [FakeRow(id=1)]

        async def mark_succeeded(
            self, job_id: object, worker_id: object, *, attempt: int, claim_epoch: int
        ) -> bool:
            return True

    class FakeWakeProbe:
        def __init__(self, pg_dsn: str, *, notify: bool, schema: str) -> None:
            self.arm = "notify" if notify else "poll"
            self.schema = schema
            probe_schemas.append(schema)
            self._seq = 0

        async def start(self) -> None:
            pass

        async def sample(self, pool: object, templates: object) -> tuple[float, str]:
            self._seq += 1
            latency = 2.0 if self.arm == "notify" else 10.0
            return latency, f"{self.arm}-{self._seq}"

        async def stop(self) -> None:
            pass

    async def fake_create_pool(dsn: str, *, min_size: int, max_size: int) -> FakePool:
        return FakePool()

    async def fake_connect(dsn: str) -> FakeConnection:
        return FakeConnection()

    async def fake_apply_pending(conn: FakeConnection, *, schema: str) -> None:
        assert schema == custom_schema

    async def fake_seed_jobs(pool: FakePool, schema: str, count: int, start_index: int) -> float:
        assert schema == custom_schema
        if start_index == 10_000_000:
            pool.drain_mode = True
            pool.pending_throughput = count
        return 0.01

    def fake_make_backend(pg_dsn: str, pool: FakePool, *, schema: str) -> FakeBackend:
        assert schema == custom_schema
        return FakeBackend(pool, schema)

    async def fake_environment_metadata(
        dsn: str, *, mode: str, flags: dict[str, object]
    ) -> dict[str, object]:
        return {"mode": mode, "flags": dict(flags)}

    async def fake_drop_schema(dsn: str, schema: str) -> None:
        assert schema == custom_schema

    async def no_sleep(seconds: float) -> None:
        pass

    monkeypatch.setattr(backlog_throughput.asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr(backlog_throughput.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(backlog_throughput, "apply_pending", fake_apply_pending)
    monkeypatch.setattr(backlog_throughput, "seed_jobs", fake_seed_jobs)
    monkeypatch.setattr(backlog_throughput, "make_backend", fake_make_backend)
    monkeypatch.setattr(backlog_throughput, "_WakeProbe", FakeWakeProbe)
    monkeypatch.setattr(backlog_throughput, "environment_metadata", fake_environment_metadata)
    monkeypatch.setattr(backlog_throughput, "drop_schema", fake_drop_schema)
    monkeypatch.setattr(backlog_throughput.asyncio, "sleep", no_sleep)

    output = tmp_path / "direct-campaign.json"
    args = argparse.Namespace(
        smoke=False,
        keep=False,
        dsn="postgresql://caller-provided/taskq",
        out=str(output),
    )

    await backlog_throughput.run_campaign(
        args,
        dsn=args.dsn,
        schema=custom_schema,
        depths=[10],
        wake_checkpoints=[10],
        claim_rounds=3,
        wake_samples=2,
        throughput_seed=12,
        provisioned=None,
    )

    artifact = json.loads(output.read_text())
    meta = artifact["meta"]
    assert meta["schema_name"] == custom_schema
    assert meta["claim_rounds_per_checkpoint"] == 3
    assert meta["wake_samples_per_arm"] == 2
    assert meta["throughput_backlog"] == 12

    claim_entry = artifact["claim_latency_vs_depth"][0]
    assert claim_entry["claim"]["limit_1"]["n"] == 3
    assert claim_entry["claim"]["limit_50"]["n"] == 3
    assert "the 3 rounds" in claim_entry["note"]

    wake_entry = artifact["wake_latency_vs_depth"][0]
    assert wake_entry["samples"] == 2
    assert wake_entry["notify"]["n"] == 2
    assert wake_entry["poll"]["n"] == 2
    assert probe_schemas == [custom_schema, custom_schema]

    throughput_entries = artifact["throughput_ladder"]
    assert len(throughput_entries) == len(backlog_throughput.WORKER_LADDER)
    for rung in throughput_entries:
        assert rung["backlog"] == 12
        assert sum(rung["claimed"]) == 12

    assert executed_queries
    assert all(f'"{custom_schema}"' in query for query in executed_queries)
    assert original_globals == (
        backlog_throughput.SCHEMA,
        backlog_throughput.CLAIM_ROUNDS,
        backlog_throughput.WAKE_SAMPLES,
        backlog_throughput.THROUGHPUT_SEED,
    )


@pytest.mark.parametrize(
    ("worker_outcome", "expected_message"),
    [
        (RuntimeError("database unreachable"), "exited with error: database unreachable"),
        (3, "exited unexpectedly with code 3"),
    ],
    ids=["worker-raised", "worker-returned-nonzero"],
)
async def test_wake_probe_start_surfaces_dead_worker_immediately(
    monkeypatch: pytest.MonkeyPatch,
    worker_outcome: RuntimeError | int,
    expected_message: str,
) -> None:
    """A worker that dies during wake-probe startup raises immediately instead of timing out."""

    class FakePool:
        def __init__(self) -> None:
            self.closed = False

        async def fetchval(self, query: str, *args: object) -> int:
            return 0

        async def close(self) -> None:
            self.closed = True

    pool = FakePool()

    async def fake_create_pool(dsn: str, *, min_size: int, max_size: int) -> FakePool:
        return pool

    async def failing_worker(*args: object, **kwargs: object) -> int:
        if isinstance(worker_outcome, RuntimeError):
            raise worker_outcome
        return worker_outcome

    real_sleep = asyncio.sleep

    async def yield_once(seconds: float) -> None:
        await real_sleep(0)

    monkeypatch.setattr(backlog_throughput.asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr(backlog_throughput, "worker_main_async", failing_worker)
    monkeypatch.setattr(backlog_throughput.asyncio, "sleep", yield_once)

    probe = backlog_throughput._WakeProbe(  # pyright: ignore[reportPrivateUsage]  # Why: _WakeProbe.start is the unit under test.
        "postgresql://caller-provided/taskq",
        notify=True,
        schema="tq_probe_start",
    )
    try:
        with pytest.raises(RuntimeError, match=expected_message):
            await probe.start()
    finally:
        await probe.stop()

    assert pool.closed


@pytest.mark.parametrize("terminal_status", ["failed", "crashed", "cancelled", "abandoned"])
async def test_wake_probe_sample_surfaces_terminal_job_failure(
    monkeypatch: pytest.MonkeyPatch,
    terminal_status: str,
) -> None:
    """A probe job that reaches a non-succeeded terminal state fails fast with that status."""

    class FakePool:
        async def fetchval(self, query: str, *args: object) -> str:
            return terminal_status

    async def fake_enqueue_batch_fast(
        pool: object, templates: object, schema: str, args_list: Sequence[object]
    ) -> int:
        return len(args_list)

    monkeypatch.setattr(backlog_throughput, "_enqueue_batch_fast", fake_enqueue_batch_fast)

    probe = backlog_throughput._WakeProbe(  # pyright: ignore[reportPrivateUsage]  # Why: _WakeProbe.sample is the unit under test.
        "postgresql://caller-provided/taskq",
        notify=True,
        schema="tq_probe_sample",
    )
    with pytest.raises(RuntimeError, match=f"reached terminal status '{terminal_status}'"):
        await probe.sample(
            FakePool(),  # type: ignore[arg-type]  # Why: minimal asyncpg pool double for status polling.
            templates=object(),
        )


async def test_wake_probe_sample_surfaces_dead_worker_while_job_remains_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker exiting while a probe job is still pending raises immediately instead of timing out."""
    worker_release = asyncio.Event()
    real_sleep = asyncio.sleep

    class FakePool:
        async def fetchval(self, query: str, *args: object) -> str:
            worker_release.set()
            await real_sleep(0)
            return "pending"

    async def fake_enqueue_batch_fast(
        pool: object, templates: object, schema: str, args_list: Sequence[object]
    ) -> int:
        return len(args_list)

    async def dying_worker() -> int:
        await worker_release.wait()
        raise RuntimeError("worker loop aborted")

    monkeypatch.setattr(backlog_throughput, "_enqueue_batch_fast", fake_enqueue_batch_fast)

    probe = backlog_throughput._WakeProbe(  # pyright: ignore[reportPrivateUsage]  # Why: _WakeProbe.sample is the unit under test.
        "postgresql://caller-provided/taskq",
        notify=False,
        schema="tq_probe_dead",
    )
    probe.task = asyncio.create_task(dying_worker())
    try:
        with pytest.raises(RuntimeError, match="exited with error: worker loop aborted"):
            await probe.sample(
                FakePool(),  # type: ignore[arg-type]  # Why: minimal asyncpg pool double for status polling.
                templates=object(),
            )
    finally:
        await probe.stop()
