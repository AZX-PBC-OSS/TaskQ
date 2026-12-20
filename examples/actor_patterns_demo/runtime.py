"""Shared runtime helpers for the actor patterns demo.

Every scenario runs against a real PostgreSQL schema, drives one or more
real worker subprocesses through the public worker bootstrap, and prints
a machine-readable ``EVIDENCE`` line beside its plain story lines. The
helpers here own the worker process lifecycle, the bounded waits, and the
subprocess environment so each scenario module stays focused on the
behaviour it demonstrates.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from pathlib import Path

import asyncpg

from taskq.migrate import apply_pending

REPO_ROOT = Path(__file__).resolve().parents[2]

#: The default schema the demo migrates and drives when none is given.
DEFAULT_SCHEMA = "actor_patterns_demo"

#: The default DSN matches the repository's local Postgres compose stack.
DEFAULT_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"

#: Module path of the demo's worker process entry point.
WORKER_MODULE = "examples.actor_patterns_demo.worker"

#: Bounded wait used by the demo's readiness and job-completion probes.
DEFAULT_WAIT_SECONDS = 60.0

#: Poll cadence for the demo's bounded waits.
WAIT_INTERVAL_SECONDS = 0.05


@dataclass(frozen=True, slots=True)
class DemoEnvironment:
    """The PostgreSQL endpoint and schema one demo run operates on."""

    dsn: str
    schema: str


def resolve_environment(*, dsn: str | None, schema: str | None) -> DemoEnvironment:
    """Resolve the demo target from explicit flags, the environment, or defaults."""
    resolved_dsn = dsn or os.environ.get("TASKQ_PG_DSN") or DEFAULT_DSN
    resolved_schema = schema or os.environ.get("TASKQ_SCHEMA_NAME") or DEFAULT_SCHEMA
    return DemoEnvironment(dsn=resolved_dsn, schema=resolved_schema)


async def apply_migrations(environment: DemoEnvironment) -> None:
    """Apply any pending TaskQ migrations to the demo schema."""
    conn = await asyncpg.connect(environment.dsn)
    try:
        await apply_pending(conn, schema=environment.schema)
    finally:
        await conn.close()


def say(line: str) -> None:
    """Print one plain-language line of the demo story."""
    print(line, flush=True)


def decode_json_object(value: object) -> dict[str, object]:
    """Decode a JSONB column value into a string-keyed mapping."""
    if isinstance(value, str):
        decoded: object = json.loads(value)
    elif isinstance(value, Mapping):
        decoded = value
    else:
        raise RuntimeError(f"expected a JSON object, got {type(value).__name__}")
    if not isinstance(decoded, Mapping):
        raise RuntimeError(f"expected a JSON object, got {type(decoded).__name__}")
    return {str(key): item for key, item in decoded.items()}


def emit_evidence(scenario: str, evidence: object) -> None:
    """Print one machine-readable evidence line for *scenario*."""
    payload: dict[str, object]
    if is_dataclass(evidence) and not isinstance(evidence, type):
        payload = {str(key): value for key, value in asdict(evidence).items()}
    elif isinstance(evidence, Mapping):
        payload = {str(key): value for key, value in evidence.items()}
    else:
        raise TypeError(f"unsupported evidence value: {type(evidence).__name__}")
    record: dict[str, object] = {"scenario": scenario, **payload}
    print(f"EVIDENCE {json.dumps(record, default=str, sort_keys=True)}", flush=True)


def _hermetic_env() -> dict[str, str]:
    """Return the ambient environment without any ``TASKQ_*`` settings."""
    return {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}


def build_worker_env(
    environment: DemoEnvironment,
    *,
    queues: Sequence[str],
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a hermetic worker subprocess environment.

    Ambient ``TASKQ_*`` settings are stripped so a developer's shell or
    dotfile cannot change what the demo exercises. The scenario's own
    knobs are set explicitly.
    """
    env = _hermetic_env()
    env.update(
        {
            "TASKQ_PG_DSN": environment.dsn,
            "TASKQ_SCHEMA_NAME": environment.schema,
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_QUEUES": ",".join(queues),
            "TASKQ_MAX_CONCURRENCY": "4",
            "TASKQ_POLL_INTERVAL": "0.05",
            "TASKQ_HEARTBEAT_INTERVAL": "0.5",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
            "TASKQ_LOCK_LEASE": "8.0",
            "TASKQ_LEADER_LEASE": "20.0",
            "TASKQ_SWEEP_INTERVAL": "1.0",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "1.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "1.0",
            "TASKQ_TERMINATION_GRACE_PERIOD": "15.0",
            "TASKQ_WATCHDOG_ENABLED": "false",
            "TASKQ_HEALTH_ENABLED": "false",
            "TASKQ_MIGRATE_ON_START": "false",
            "TASKQ_WORKFLOWS_ENABLED": "false",
        }
    )
    if extra_env is not None:
        env.update(extra_env)
    return env


def build_tool_env(
    environment: DemoEnvironment,
    *,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a hermetic environment for the ``taskq`` CLI subprocess."""
    env = _hermetic_env()
    env.update(
        {
            "TASKQ_PG_DSN": environment.dsn,
            "TASKQ_SCHEMA_NAME": environment.schema,
            "TASKQ_ENVIRONMENT": "dev",
        }
    )
    if extra_env is not None:
        env.update(extra_env)
    return env


@dataclass(slots=True)
class WorkerProcess:
    """One demo worker subprocess and the log file collecting its output."""

    proc: asyncio.subprocess.Process
    log_path: Path
    stopped: bool = False

    @property
    def pid(self) -> int:
        return int(self.proc.pid)

    def is_running(self) -> bool:
        return self.proc.returncode is None

    def log_tail(self, limit: int = 6000) -> str:
        try:
            data = self.log_path.read_bytes()
        except OSError:
            return ""
        return data[-limit:].decode(errors="replace")

    async def stop(self) -> int:
        """Stop the worker gracefully, then force-kill its process group."""
        if self.stopped:
            return int(self.proc.returncode or 0)
        returncode = self.proc.returncode
        if returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self.proc.terminate()
            try:
                returncode = await asyncio.wait_for(self.proc.wait(), timeout=20.0)
            except TimeoutError:
                self._kill_process_group()
                try:
                    returncode = await asyncio.wait_for(self.proc.wait(), timeout=5.0)
                except TimeoutError as exc:
                    raise RuntimeError(
                        f"worker pid {self.pid} did not exit after SIGKILL; "
                        f"log tail:\n{self.log_tail()}"
                    ) from exc
        # The worker starts its own session. Killing the group after the
        # worker exits reaps any same-group descendants left behind by a
        # failed shutdown without touching anything outside this run.
        self._kill_process_group()
        self.stopped = True
        return int(returncode)

    def _kill_process_group(self) -> None:
        if not hasattr(os, "killpg"):
            with contextlib.suppress(ProcessLookupError):
                self.proc.kill()
            return
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self.proc.pid, signal.SIGKILL)


async def start_worker(
    environment: DemoEnvironment,
    *,
    scenario: str,
    queues: Sequence[str],
    log_path: Path,
    extra_env: Mapping[str, str] | None = None,
) -> WorkerProcess:
    """Start one real worker subprocess for *scenario*.

    ``log_path`` receives both stdout and stderr so a failed boot can be
    reported with its own diagnostic tail and no pipe can block the child.
    """
    env = build_worker_env(environment, queues=queues, extra_env=extra_env)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_handle = log_path.open("ab")
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            WORKER_MODULE,
            scenario,
            cwd=str(REPO_ROOT),
            env=env,
            stdout=log_handle,
            stderr=log_handle,
            start_new_session=True,
        )
    finally:
        log_handle.close()
    return WorkerProcess(proc=proc, log_path=log_path)


async def _remove_worker_registration(environment: DemoEnvironment, pid: int) -> None:
    """Remove a stopped worker's row if startup cancellation skipped its own cleanup."""
    conn = await asyncpg.connect(environment.dsn)
    try:
        await conn.execute(
            f'DELETE FROM "{environment.schema}".workers WHERE pid = $1',  # noqa: S608  # Why: migrations validate the schema before a worker starts; the pid is bound.
            pid,
        )
    finally:
        await conn.close()


@contextlib.asynccontextmanager
async def running_worker(
    environment: DemoEnvironment,
    *,
    scenario: str,
    queues: Sequence[str],
    log_path: Path,
    extra_env: Mapping[str, str] | None = None,
) -> AsyncGenerator[WorkerProcess, None]:
    """Run one worker subprocess for the duration of the block."""
    worker = await start_worker(
        environment,
        scenario=scenario,
        queues=queues,
        log_path=log_path,
        extra_env=extra_env,
    )
    try:
        yield worker
    except BaseException:
        await worker.stop()
        raise
    else:
        returncode = await worker.stop()
        if returncode != 0:
            raise RuntimeError(
                f"worker pid {worker.pid} exited {returncode} during shutdown; log tail:\n"
                f"{worker.log_tail()}"
            )
    finally:
        if not worker.is_running():
            await _remove_worker_registration(environment, worker.pid)


def _worker_failure(worker: WorkerProcess, description: str) -> RuntimeError:
    return RuntimeError(
        f"worker pid {worker.pid} exited rc={worker.proc.returncode} while waiting for "
        f"{description}; log tail:\n{worker.log_tail()}"
    )


async def wait_until[T](
    description: str,
    probe: Callable[[], Awaitable[T | None]],
    *,
    budget_seconds: float = DEFAULT_WAIT_SECONDS,
    interval: float = WAIT_INTERVAL_SECONDS,
    worker: WorkerProcess | None = None,
) -> T:
    """Poll *probe* until it returns a truthy value or the bound expires."""
    loops = asyncio.get_running_loop()
    deadline = loops.time() + budget_seconds
    while True:
        result = await probe()
        if result:
            return result
        if worker is not None and not worker.is_running():
            raise _worker_failure(worker, description)
        if loops.time() >= deadline:
            detail = f"; log tail:\n{worker.log_tail()}" if worker is not None else ""
            raise TimeoutError(f"timed out waiting for {description}{detail}")
        await asyncio.sleep(interval)


async def run_command(
    argv: Sequence[str],
    *,
    env: Mapping[str, str],
    budget_seconds: float = 60.0,
) -> tuple[int, str, str]:
    """Run a subprocess command to completion and return ``(rc, stdout, stderr)``."""
    proc = await asyncio.create_subprocess_exec(
        *argv,
        cwd=str(REPO_ROOT),
        env=dict(env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            proc.communicate(), timeout=budget_seconds
        )
    except BaseException:
        # Cancellation must not leave the CLI subprocess running.
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        raise
    return (
        int(proc.returncode or 0),
        stdout_bytes.decode(errors="replace"),
        stderr_bytes.decode(errors="replace"),
    )
