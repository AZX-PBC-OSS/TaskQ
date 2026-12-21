"""Environment resolution, worker lifetime, and command helpers for the fleet demo.

The demo uses its own Docker Compose stack by default. Setting both
``TASKQ_PG_DSN`` and ``TASKQ_REDIS_URL`` switches it to externally managed
PostgreSQL and Redis services and skips every Compose command.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import sys
from collections.abc import AsyncGenerator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    build_tool_env,
    run_command,
    wait_until,
)
from examples._demo_runtime import running_worker as _running_worker

COMPOSE_FILE = Path(__file__).resolve().parent / "docker-compose.yml"
COMPOSE_PROJECT = "taskq-fleet-demo"
DEFAULT_PG_DSN = "postgresql://taskq:taskq@localhost:5433/taskq"
DEFAULT_REDIS_URL = "redis://localhost:6380/0"
DEFAULT_SCHEMA_NAME = "taskq"
WORKER_MODULE = "examples.fleet_demo.worker"
WORKER_SCENARIO = "fleet"
WORKER_QUEUES = ("fleet", "fleetwf")
_SCHEMA_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


@dataclass(frozen=True, slots=True)
class FleetEnvironment:
    """The PostgreSQL, Redis, and schema endpoints one demo run operates on."""

    pg_dsn: str
    redis_url: str
    schema: str
    uses_compose: bool

    @property
    def demo_environment(self) -> DemoEnvironment:
        return DemoEnvironment(dsn=self.pg_dsn, schema=self.schema)


def resolve_environment(source: Mapping[str, str] | None = None) -> FleetEnvironment:
    """Resolve the demo target from the environment or the Compose defaults."""
    environ = os.environ if source is None else source
    pg_override = environ.get("TASKQ_PG_DSN")
    redis_override = environ.get("TASKQ_REDIS_URL")
    if pg_override and redis_override:
        pg_dsn, redis_url, uses_compose = pg_override, redis_override, False
    elif pg_override or redis_override:
        raise ValueError(
            "Set both TASKQ_PG_DSN and TASKQ_REDIS_URL to run against external "
            "services, or set neither to use the demo's Docker Compose stack."
        )
    else:
        pg_dsn, redis_url, uses_compose = DEFAULT_PG_DSN, DEFAULT_REDIS_URL, True
    schema = environ.get("TASKQ_SCHEMA_NAME") or DEFAULT_SCHEMA_NAME
    if not _SCHEMA_NAME.fullmatch(schema):
        raise ValueError(f"TASKQ_SCHEMA_NAME is not a valid schema identifier: {schema!r}")
    return FleetEnvironment(
        pg_dsn=pg_dsn,
        redis_url=redis_url,
        schema=schema,
        uses_compose=uses_compose,
    )


def build_fleet_tool_env(
    environment: FleetEnvironment,
    *,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a hermetic environment for the demo's CLI subprocesses."""
    merged = {"TASKQ_REDIS_URL": environment.redis_url}
    if extra_env is not None:
        merged.update(extra_env)
    return build_tool_env(environment.demo_environment, extra_env=merged)


async def run_taskq_cli(
    environment: FleetEnvironment,
    args: Sequence[str],
    *,
    extra_env: Mapping[str, str] | None = None,
    budget_seconds: float = 120.0,
) -> str:
    """Run the ``taskq`` CLI with this interpreter and return its stdout."""
    returncode, stdout, stderr = await run_command(
        [sys.executable, "-m", "taskq", *args],
        env=build_fleet_tool_env(environment, extra_env=extra_env),
        budget_seconds=budget_seconds,
    )
    if returncode != 0:
        raise RuntimeError(
            f"taskq {' '.join(args)} exited {returncode}\nstdout:\n{stdout}\nstderr:\n{stderr}"
        )
    return stdout


async def run_compose(args: Sequence[str], *, budget_seconds: float = 300.0) -> str:
    """Run one ``docker compose`` command for the demo's own stack."""
    command = (
        "docker",
        "compose",
        "-p",
        COMPOSE_PROJECT,
        "-f",
        str(COMPOSE_FILE),
        *args,
    )
    returncode, stdout, stderr = await run_command(
        command,
        env=dict(os.environ),
        budget_seconds=budget_seconds,
    )
    if returncode != 0:
        raise RuntimeError(
            f"docker compose {' '.join(args)} exited {returncode}\n"
            f"stdout:\n{stdout}\nstderr:\n{stderr}"
        )
    return stdout


@contextlib.asynccontextmanager
async def running_fleet_worker(
    environment: FleetEnvironment,
    *,
    log_path: Path,
) -> AsyncGenerator[WorkerProcess, None]:
    """Run the fleet worker through the shared subprocess lifecycle."""
    async with _running_worker(
        environment.demo_environment,
        worker_module=WORKER_MODULE,
        worker_label_prefix="fleet",
        scenario=WORKER_SCENARIO,
        queues=WORKER_QUEUES,
        workflows_enabled=True,
        max_concurrency=8,
        log_path=log_path,
        extra_env={"TASKQ_REDIS_URL": environment.redis_url},
    ) as worker:
        yield worker


def log_contains_event(log_path: Path, event: str) -> bool:
    """Whether the worker's JSON log contains an event with the given name."""
    needle = f'"event":"{event}"'
    try:
        text = log_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    return any(needle in line for line in text.splitlines())


async def wait_for_worker_ready(worker: WorkerProcess, log_path: Path) -> None:
    """Wait until the worker has finished bootstrap and entered its live loop."""
    await wait_until(
        "the fleet worker to enter its live loop",
        lambda: asyncio.to_thread(log_contains_event, log_path, "producer-loop-start") or None,
        budget_seconds=60.0,
        worker=worker,
    )
