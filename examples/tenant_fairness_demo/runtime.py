"""Tenant defaults, bucket reset, and worker selection for the shared demo runtime."""

from __future__ import annotations

import contextlib
import sys
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    build_tool_env,
    open_pool,
    run_command,
)
from examples._demo_runtime import resolve_environment as _resolve_environment
from examples._demo_runtime import running_worker as _running_worker
from taskq.ratelimit import KeyedRateLimitRef, TokenBucket
from taskq.settings import WorkerSettings

DEFAULT_SCHEMA = "tenant_demo"
WORKER_MODULE = "examples.tenant_fairness_demo.worker"


def resolve_environment(*, dsn: str | None, schema: str | None) -> DemoEnvironment:
    """Resolve the tenant demo target from explicit flags, the environment, or defaults."""
    return _resolve_environment(dsn=dsn, schema=schema, default_schema=DEFAULT_SCHEMA)


async def reset_keyed_postgres_buckets(
    environment: DemoEnvironment,
    ref: KeyedRateLimitRef,
    keys: Sequence[str],
) -> None:
    """Reset the named demo buckets so a fixed-quota scenario can run again."""
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": environment.dsn, "schema_name": environment.schema}
    )
    async with open_pool(environment.dsn, min_size=10, max_size=10) as pool:
        for key in keys:
            bucket = TokenBucket(
                name=f"{ref.base_name}:{key}",
                capacity=ref.capacity,
                refill_per_second=ref.refill_per_second,
                backend="postgres",
                keyed=True,
            )
            await bucket.reset(pg_pool=pool, settings=settings)


async def run_taskq_cli(
    environment: DemoEnvironment,
    args: Sequence[str],
    *,
    budget_seconds: float = 60.0,
) -> tuple[int, str, str]:
    """Run the ``taskq`` CLI and return ``(returncode, stdout, stderr)``."""
    return await run_command(
        [sys.executable, "-m", "taskq", *args],
        env=build_tool_env(environment),
        budget_seconds=budget_seconds,
    )


async def run_taskq_cli_checked(
    environment: DemoEnvironment,
    args: Sequence[str],
    *,
    label: str,
) -> str:
    """Run one ``taskq`` CLI command and return stdout, raising on failure."""
    returncode, stdout, stderr = await run_taskq_cli(environment, args)
    if returncode != 0:
        raise RuntimeError(f"{label} exited {returncode}\nstdout:\n{stdout}\nstderr:\n{stderr}")
    return stdout


@contextlib.asynccontextmanager
async def running_worker(
    environment: DemoEnvironment,
    *,
    scenario: str,
    queues: Sequence[str],
    workflows_enabled: bool,
    max_concurrency: int,
    log_path: Path,
) -> AsyncGenerator[WorkerProcess, None]:
    """Run one tenant worker through the shared process lifecycle."""
    async with _running_worker(
        environment,
        worker_module=WORKER_MODULE,
        worker_label_prefix="tenant",
        scenario=scenario,
        queues=queues,
        log_path=log_path,
        workflows_enabled=workflows_enabled,
        max_concurrency=max_concurrency,
    ) as worker:
        yield worker
