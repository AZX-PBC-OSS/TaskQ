"""Actor-pattern defaults and worker-module selection for the shared demo runtime."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Mapping, Sequence
from pathlib import Path

from examples._demo_runtime import DemoEnvironment, WorkerProcess
from examples._demo_runtime import resolve_environment as _resolve_environment
from examples._demo_runtime import running_worker as _running_worker

DEFAULT_SCHEMA = "actor_patterns_demo"
WORKER_MODULE = "examples.actor_patterns_demo.worker"


def resolve_environment(*, dsn: str | None, schema: str | None) -> DemoEnvironment:
    """Resolve the actor demo target from explicit flags, the environment, or defaults."""
    return _resolve_environment(dsn=dsn, schema=schema, default_schema=DEFAULT_SCHEMA)


@contextlib.asynccontextmanager
async def running_worker(
    environment: DemoEnvironment,
    *,
    scenario: str,
    queues: Sequence[str],
    log_path: Path,
    extra_env: Mapping[str, str] | None = None,
) -> AsyncGenerator[WorkerProcess, None]:
    """Run one actor-pattern worker through the shared process lifecycle."""
    async with _running_worker(
        environment,
        worker_module=WORKER_MODULE,
        worker_label_prefix="actor-patterns",
        scenario=scenario,
        queues=queues,
        log_path=log_path,
        extra_env=extra_env,
    ) as worker:
        yield worker
