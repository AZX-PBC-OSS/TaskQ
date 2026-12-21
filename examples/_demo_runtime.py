"""Shared runtime machinery for the executable example packages.

The helpers own hermetic subprocess environments, migration application,
worker process lifetime, bounded waits, command execution, and evidence
emission. Package adapters supply their default schema and worker module.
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

from taskq import new_uuid
from taskq.migrate import apply_pending

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"
DEFAULT_WAIT_SECONDS = 60.0
WAIT_INTERVAL_SECONDS = 0.05


@dataclass(frozen=True, slots=True)
class DemoEnvironment:
    """The PostgreSQL endpoint and schema one demo run operates on."""

    dsn: str
    schema: str


def resolve_environment(
    *, dsn: str | None, schema: str | None, default_schema: str
) -> DemoEnvironment:
    """Resolve the demo target from explicit flags, the environment, or defaults."""
    resolved_dsn = dsn or os.environ.get("TASKQ_PG_DSN") or DEFAULT_DSN
    resolved_schema = schema or os.environ.get("TASKQ_SCHEMA_NAME") or default_schema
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
    """Return an environment whose TaskQ settings come only from this demo."""
    env = {
        key: value for key, value in os.environ.items() if not key.startswith(("TASKQ_", "DOTENV_"))
    }
    env.update({"DOTENV_READ_DOTFILES": "false", "DOTENV_READ_ENVIRON": "true"})
    return env


def build_worker_env(
    environment: DemoEnvironment,
    *,
    queues: Sequence[str],
    workflows_enabled: bool = False,
    max_concurrency: int = 4,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a worker environment whose knobs come only from the scenario."""
    env = _hermetic_env()
    env.update(
        {
            "TASKQ_PG_DSN": environment.dsn,
            "TASKQ_SCHEMA_NAME": environment.schema,
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_QUEUES": ",".join(queues),
            "TASKQ_MAX_CONCURRENCY": str(max_concurrency),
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
            "TASKQ_WORKFLOWS_ENABLED": "true" if workflows_enabled else "false",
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
    """Build a hermetic environment for a TaskQ CLI subprocess."""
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
    except BaseException as exc:
        # Cancellation must not leave the CLI subprocess running.
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        if isinstance(exc, TimeoutError):
            raise TimeoutError(
                f"command timed out after {budget_seconds:g}s: {' '.join(argv)}"
            ) from exc
        raise
    return (
        int(proc.returncode or 0),
        stdout_bytes.decode(errors="replace"),
        stderr_bytes.decode(errors="replace"),
    )


async def close_pool(pool: asyncpg.Pool, *, timeout_seconds: float = 5.0) -> None:
    """Close a pool with a bound, forcing termination on timeout or cancellation."""
    try:
        async with asyncio.timeout(timeout_seconds):
            await pool.close()
    except (TimeoutError, asyncio.CancelledError):
        pool.terminate()
        raise


@contextlib.asynccontextmanager
async def open_pool(
    dsn: str, *, min_size: int, max_size: int
) -> AsyncGenerator[asyncpg.Pool, None]:
    """Open an observation pool and close it on every exit path."""
    pool = await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size)
    assert pool is not None  # asyncpg.create_pool returns Pool | None only on type overloading
    try:
        yield pool
    finally:
        await close_pool(pool)


async def run_with_termination(run: Callable[[], Awaitable[int]]) -> int:
    """Turn SIGTERM into cancellation so demo cleanup finishes before exit.

    Repeated signals do not re-cancel a caller that is already tearing down.
    """
    task = asyncio.current_task()
    if task is None:
        return await run()
    loop = asyncio.get_running_loop()
    terminated = False

    def _request_termination() -> None:
        nonlocal terminated
        if not terminated:
            terminated = True
            task.cancel()

    try:
        loop.add_signal_handler(signal.SIGTERM, _request_termination)
    except (NotImplementedError, RuntimeError):
        return await run()
    try:
        return await run()
    except asyncio.CancelledError:
        if terminated:
            return 128 + signal.SIGTERM
        raise
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


@dataclass(slots=True)
class WorkerProcess:
    """One demo worker subprocess and the log file collecting its output."""

    proc: asyncio.subprocess.Process
    log_path: Path
    worker_label: str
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


async def wait_for_worker_exit(worker: WorkerProcess, *, timeout_seconds: float = 60.0) -> int:
    """Wait for a signalled worker to exit and return its status."""
    try:
        returncode = await asyncio.wait_for(worker.proc.wait(), timeout=timeout_seconds)
    except TimeoutError as exc:
        raise RuntimeError(
            f"worker pid {worker.pid} did not exit within {timeout_seconds:g}s; "
            f"log tail:\n{worker.log_tail()}"
        ) from exc
    return int(returncode or 0)


async def _start_worker(
    environment: DemoEnvironment,
    *,
    worker_module: str | None,
    worker_label_prefix: str,
    scenario: str,
    queues: Sequence[str],
    log_path: Path,
    workflows_enabled: bool,
    max_concurrency: int,
    extra_env: Mapping[str, str] | None,
    worker_argv: Sequence[str] | None,
) -> WorkerProcess:
    env = build_worker_env(
        environment,
        queues=queues,
        workflows_enabled=workflows_enabled,
        max_concurrency=max_concurrency,
        extra_env=extra_env,
    )
    worker_label = f"{worker_label_prefix}-{scenario}-{new_uuid()}"
    env["TASKQ_WORKER_LABEL"] = worker_label
    log_path.parent.mkdir(parents=True, exist_ok=True)
    if worker_argv is not None:
        if worker_module is not None or not worker_argv:
            raise ValueError("worker_argv must be non-empty and exclusive with worker_module")
        command = tuple(worker_argv)
    elif worker_module is not None:
        command = (sys.executable, "-m", worker_module, scenario)
    else:
        raise ValueError("either worker_module or worker_argv is required")
    log_handle = log_path.open("ab")
    try:
        proc = await asyncio.create_subprocess_exec(
            *command,
            cwd=str(REPO_ROOT),
            env=env,
            stdout=log_handle,
            stderr=log_handle,
            start_new_session=True,
        )
    finally:
        log_handle.close()
    return WorkerProcess(proc=proc, log_path=log_path, worker_label=worker_label)


async def _remove_worker_registration(environment: DemoEnvironment, worker_label: str) -> None:
    """Remove only this run's row if startup cancellation skipped worker cleanup."""
    conn = await asyncpg.connect(environment.dsn)
    try:
        await conn.execute(
            f'DELETE FROM "{environment.schema}".workers WHERE worker_label = $1',  # noqa: S608  # Why: migrations validate the schema before a worker starts; the label is bound.
            worker_label,
        )
    finally:
        await conn.close()


async def finish_cleanup[T](cleanup: Awaitable[T]) -> T:
    """Finish mandatory teardown before propagating caller cancellation."""
    cleanup_task = asyncio.ensure_future(cleanup)
    try:
        return await asyncio.shield(cleanup_task)
    except asyncio.CancelledError:
        await cleanup_task
        raise


@contextlib.asynccontextmanager
async def running_worker(
    environment: DemoEnvironment,
    *,
    worker_label_prefix: str,
    scenario: str,
    queues: Sequence[str],
    log_path: Path,
    worker_module: str | None = None,
    worker_argv: Sequence[str] | None = None,
    workflows_enabled: bool = False,
    max_concurrency: int = 4,
    extra_env: Mapping[str, str] | None = None,
    allow_nonzero_exit: bool = False,
    deregister: bool = True,
) -> AsyncGenerator[WorkerProcess, None]:
    """Run one real worker subprocess for the duration of the block.

    Supply either a module and scenario or an explicit argv for a production
    CLI. ``allow_nonzero_exit`` permits a deliberate crash drill. Disable
    ``deregister`` only for a child that is not a TaskQ worker.
    """
    worker = await _start_worker(
        environment,
        worker_module=worker_module,
        worker_label_prefix=worker_label_prefix,
        scenario=scenario,
        queues=queues,
        log_path=log_path,
        workflows_enabled=workflows_enabled,
        max_concurrency=max_concurrency,
        extra_env=extra_env,
        worker_argv=worker_argv,
    )
    try:
        yield worker
    except BaseException:
        await finish_cleanup(worker.stop())
        raise
    else:
        returncode = await finish_cleanup(worker.stop())
        if returncode != 0 and not allow_nonzero_exit:
            raise RuntimeError(
                f"worker pid {worker.pid} exited {returncode} during shutdown; log tail:\n"
                f"{worker.log_tail()}"
            )
    finally:
        if deregister and not worker.is_running():
            await finish_cleanup(_remove_worker_registration(environment, worker.worker_label))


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

    def _timeout() -> TimeoutError:
        detail = f"; log tail:\n{worker.log_tail()}" if worker is not None else ""
        return TimeoutError(f"timed out waiting for {description}{detail}")

    while True:
        remaining = deadline - loops.time()
        if remaining <= 0:
            raise _timeout()
        try:
            result = await asyncio.wait_for(probe(), timeout=remaining)
        except TimeoutError as exc:
            raise _timeout() from exc
        if result:
            return result
        if worker is not None and not worker.is_running():
            raise _worker_failure(worker, description)
        if loops.time() >= deadline:
            raise _timeout()
        await asyncio.sleep(interval)
