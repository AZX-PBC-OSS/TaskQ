"""Behavioural coverage for backlog benchmark command-line entry points."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import ClassVar

import pytest
from benchmarks import backlog_rss_soak, backlog_throughput, bench_support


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

        def __init__(self, dsn: str, *, notify: bool) -> None:
            self.arm = "notify" if notify else "poll"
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

    async def empty_stage(dsn: str, values: list[int] | int) -> list[dict[str, object]]:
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
    monkeypatch.setattr(backlog_throughput, "SCHEMA", backlog_throughput.SCHEMA)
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
