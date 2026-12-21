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
from typing import Final
from uuid import UUID

import asyncpg

from taskq import new_uuid
from taskq.constants import require_schema
from taskq.migrate import apply_pending

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"
DEFAULT_WAIT_SECONDS = 60.0
WAIT_INTERVAL_SECONDS = 0.05
CLOSE_TIMEOUT_SECONDS: Final[float] = 5.0
DEREGISTER_CONNECT_TIMEOUT_SECONDS: Final[float] = 5.0
DEREGISTER_COMMAND_TIMEOUT_SECONDS: Final[float] = 10.0
COMMAND_TERMINATE_GRACE_SECONDS: Final[float] = 5.0
COMMAND_KILL_WAIT_SECONDS: Final[float] = 5.0
COMMAND_OUTPUT_TAIL_CHARS: Final[int] = 4000

TERMINAL_JOB_STATUSES: Final[tuple[str, ...]] = ("succeeded", "failed", "cancelled")

_JOB_ROW_COLUMNS: Final[str] = (
    "id, actor, parent_id, priority, tags, status::text AS status, "
    "error_class, error_message, attempt, result"
)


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
        await close_connection(conn)


def write_text_atomic(path: str | Path, text: str) -> None:
    """Write *text* to *path* through a sibling temp file and atomic replace."""
    target = Path(path)
    pending = target.with_name(f"{target.name}.tmp.{os.getpid()}.{new_uuid()}")
    try:
        pending.write_text(text, encoding="utf-8")
        os.replace(pending, target)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            pending.unlink()
        raise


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


def _signal_command_group(
    proc: asyncio.subprocess.Process,
    sig: signal.Signals,
    *,
    signal_exited_group: bool = False,
) -> None:
    """Deliver *sig* to *proc*'s session process group, falling back to *proc*."""
    if proc.returncode is not None and not signal_exited_group:
        return
    if hasattr(os, "killpg"):
        try:
            os.killpg(proc.pid, sig)
            return
        except ProcessLookupError:
            return
        except OSError:
            pass
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            if sig == signal.SIGKILL:
                proc.kill()
            else:
                proc.terminate()


def _format_timeout_output(stdout_text: str, stderr_text: str) -> str:
    """Format a bounded tail of captured command output for timeout diagnostics."""
    parts: list[str] = []
    stdout_tail = stdout_text[-COMMAND_OUTPUT_TAIL_CHARS:].strip()
    stderr_tail = stderr_text[-COMMAND_OUTPUT_TAIL_CHARS:].strip()
    if stdout_tail:
        parts.append(f"stdout tail:\n{stdout_tail}")
    if stderr_tail:
        parts.append(f"stderr tail:\n{stderr_tail}")
    if not parts:
        return ""
    return "\n" + "\n".join(parts)


async def _teardown_command(
    proc: asyncio.subprocess.Process,
    communicate_task: asyncio.Task[tuple[bytes, bytes]],
    *,
    terminate_grace_seconds: float = COMMAND_TERMINATE_GRACE_SECONDS,
    kill_wait_seconds: float = COMMAND_KILL_WAIT_SECONDS,
) -> tuple[str, str]:
    """Stop a timed-out or cancelled subprocess cleanly, then force-kill if needed."""
    if proc.returncode is None:
        _signal_command_group(proc, signal.SIGTERM)
        try:
            stdout_bytes, stderr_bytes = await asyncio.wait_for(
                asyncio.shield(communicate_task), timeout=terminate_grace_seconds
            )
            return (
                stdout_bytes.decode(errors="replace"),
                stderr_bytes.decode(errors="replace"),
            )
        except TimeoutError:
            pass
        except Exception:
            if proc.returncode is None:
                _signal_command_group(proc, signal.SIGKILL, signal_exited_group=True)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(proc.wait(), timeout=kill_wait_seconds)
            return ("", "")

    _signal_command_group(proc, signal.SIGKILL, signal_exited_group=True)
    if proc.returncode is None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), timeout=kill_wait_seconds)
    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            asyncio.shield(communicate_task), timeout=kill_wait_seconds
        )
    except TimeoutError:
        communicate_task.cancel()
        with contextlib.suppress(BaseException):
            await asyncio.wait_for(communicate_task, timeout=1.0)
        return ("", "")
    except Exception:
        return ("", "")
    return (
        stdout_bytes.decode(errors="replace"),
        stderr_bytes.decode(errors="replace"),
    )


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
        start_new_session=(os.name == "posix"),
    )
    communicate_task = asyncio.create_task(proc.communicate())
    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            asyncio.shield(communicate_task), timeout=budget_seconds
        )
    except TimeoutError as exc:
        stdout_text, stderr_text = await finish_cleanup(_teardown_command(proc, communicate_task))
        output_detail = _format_timeout_output(stdout_text, stderr_text)
        raise TimeoutError(
            f"command timed out after {budget_seconds:g}s: {' '.join(argv)}{output_detail}"
        ) from exc
    except BaseException:
        await finish_cleanup(_teardown_command(proc, communicate_task))
        raise
    return (
        int(proc.returncode or 0),
        stdout_bytes.decode(errors="replace"),
        stderr_bytes.decode(errors="replace"),
    )


async def close_connection(
    conn: asyncpg.Connection, *, timeout_seconds: float = CLOSE_TIMEOUT_SECONDS
) -> None:
    """Close a connection with a bound, forcing termination on timeout or cancellation."""
    try:
        async with asyncio.timeout(timeout_seconds):
            await conn.close()
    except TimeoutError:
        with contextlib.suppress(Exception):
            conn.terminate()
    except asyncio.CancelledError:
        with contextlib.suppress(Exception):
            conn.terminate()
        raise


async def close_pool(pool: asyncpg.Pool, *, timeout_seconds: float = CLOSE_TIMEOUT_SECONDS) -> None:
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


async def _remove_worker_registration(
    environment: DemoEnvironment,
    worker_label: str,
    *,
    connect_timeout: float = DEREGISTER_CONNECT_TIMEOUT_SECONDS,
    command_timeout: float = DEREGISTER_COMMAND_TIMEOUT_SECONDS,
    close_timeout: float = CLOSE_TIMEOUT_SECONDS,
) -> None:
    """Remove only this run's row if startup cancellation skipped worker cleanup."""
    require_schema(environment.schema)
    async with asyncio.timeout(connect_timeout):
        conn = await asyncpg.connect(
            environment.dsn,
            timeout=connect_timeout,
            command_timeout=command_timeout,
        )
    try:
        async with asyncio.timeout(command_timeout):
            await conn.execute(
                f'DELETE FROM "{environment.schema}".workers WHERE worker_label = $1',  # noqa: S608  # Why: require_schema validated the identifier; the label is bound.
                worker_label,
            )
    finally:
        await close_connection(conn, timeout_seconds=close_timeout)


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


async def fetch_job_row(
    conn: asyncpg.Connection,
    schema: str,
    job_id: UUID | str,
) -> asyncpg.Record | None:
    """Fetch one job row using the shared demo projection."""
    require_schema(schema)
    return await conn.fetchrow(
        f'SELECT {_JOB_ROW_COLUMNS} FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: require_schema validated the identifier; the column list is a module constant and job_id is bound.
        job_id,
    )


async def wait_for_job_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: UUID | str,
    *,
    label: str,
    worker: WorkerProcess | None = None,
    budget_seconds: float = DEFAULT_WAIT_SECONDS,
) -> asyncpg.Record:
    """Poll until *job_id* reaches any status in :data:`TERMINAL_JOB_STATUSES`."""
    require_schema(schema)

    async def _probe() -> asyncpg.Record | None:
        row = await fetch_job_row(conn, schema, job_id)
        if row is None or str(row["status"]) not in TERMINAL_JOB_STATUSES:
            return None
        return row

    return await wait_until(
        f"{label} job {job_id} to reach a terminal state",
        _probe,
        budget_seconds=budget_seconds,
        worker=worker,
    )
