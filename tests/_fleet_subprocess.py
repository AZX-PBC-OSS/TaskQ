"""A fleet of real ``taskq worker`` processes, driven the way an operator runs them.

The assembled-system suites — the producer-edge acceptance proof, run-scoped
strict exclusion, and cancellation-origin parity — each need the same thing:
independent worker processes on one migrated schema, their output kept so a
failed scenario reports what the worker said, an environment inherited clean of
the developer's ``TASKQ_*`` shell, and bounded waits that fail on a dead worker
rather than on a timeout. This module owns that machinery once; the
workflow-specific wiring (the probe app, the bodies' ledger, the row assertions)
lives in the suites.

Every pod here is the production CLI entry point, so a scenario drives the real
dispatch claim, the real queue-is-the-runtime execution door, the real
heartbeats and the real exit paths. Nothing in this module knows what a
workflow is.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any, cast

from taskq.testing.assertions import wait_for_condition
from taskq.testing.health import unique_health_sock_path

#: This checkout's source tree, put ahead of whatever the interpreter would
#: otherwise import: a shared virtualenv may bind ``taskq`` to a different
#: checkout, and a fleet proof that spawns that tree's worker proves nothing
#: about this one (the suite's own ``pythonpath`` setting does the same for the
#: parent process; a subprocess does not inherit it).
_REPO_SRC = Path(__file__).resolve().parents[1] / "src"

#: A node's terminal, a root's terminal, a claim's recovery, a leader tick: a
#: durable observable's arrival is sized well past the shipped intervals, so a
#: loaded host fails the assertion it names rather than the wait that precedes it.
WAIT_BUDGET_S = 90.0

#: How long teardown gives a pod's SIGTERM before killing it. Nothing reads the
#: exit code once a scenario's own assertions are done.
_TEARDOWN_S = 1.5

#: The dispatch tick every fleet polls at.
_POLL_INTERVAL_S = 0.05

#: The knobs a fleet runs at when its scenarios wait on a reclaim, a leader
#: takeover or a sweep tick: each value is a WAIT the scenario must outlive, so
#: each is the smallest the settings' own invariants allow, and no smaller. The
#: coherent failed-beat cascade floor is ``max(heartbeat, command timeout) +
#: (failures + 1) * (heartbeat + command timeout) = 2.5s``, and both
#: cancellation graces sum below the lock lease.
FAST_FLEET_ENV = {
    "TASKQ_HEARTBEAT_INTERVAL": "0.5",
    "TASKQ_MAX_HEARTBEAT_FAILURES": "1",
    "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
    "TASKQ_LOCK_LEASE": "4.0",
    "TASKQ_LEADER_LEASE": "4.0",
    "TASKQ_SWEEP_INTERVAL": "1.0",
    "TASKQ_CANCELLATION_GRACE_PERIOD": "2.5",
    "TASKQ_CLEANUP_GRACE_PERIOD": "0.5",
}


class Worker:
    """One real worker process from the production CLI.

    Its two output streams are kept so a failed scenario reports what the worker
    said instead of only what the test expected.
    """

    def __init__(self, proc: subprocess.Popen[bytes], stdout: Path, stderr: Path) -> None:
        self.proc = proc
        self.stdout = stdout
        self.stderr = stderr
        #: Set when the scenario itself ends this pod, so a deliberate stop is
        #: not read as an unexpected death by the watch helpers.
        self.expected_exit = False

    @property
    def returncode(self) -> int | None:
        return self.proc.poll()

    @property
    def output(self) -> str:
        """Both captured streams, tail-truncated for a failure message."""
        parts = []
        for label, path in (("stdout", self.stdout), ("stderr", self.stderr)):
            with suppress(FileNotFoundError):
                text = path.read_text(encoding="utf-8", errors="replace")
                parts.append(f"--- {label} ---\n{text[-6000:]}")
        return "\n".join(parts)

    async def wait(self, *, budget_s: float = WAIT_BUDGET_S) -> int:
        """Await the exit within *budget_s*, failing with the worker's output."""
        if self.proc.poll() is None:
            try:
                return await asyncio.to_thread(self.proc.wait, budget_s)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                await asyncio.to_thread(self.proc.wait, 10)
                raise AssertionError(
                    f"the worker did not exit within {budget_s}s:\n{self.output}"
                ) from None
        code = self.proc.returncode
        assert code is not None
        return code

    async def terminate(self, *, budget_s: float = WAIT_BUDGET_S) -> int:
        """The supervisor's SIGTERM, awaited: a drain, bounded, killed as a last resort."""
        self.signal_terminate()
        return await self.wait(budget_s=budget_s)

    def signal_terminate(self) -> None:
        """The supervisor's SIGTERM; a scenario watching the drain awaits the exit itself."""
        self.expected_exit = True
        with suppress(ProcessLookupError):
            self.proc.terminate()

    async def kill(self) -> int:
        """A real SIGKILL: no hand-back, nothing but an expiring lease."""
        self.expected_exit = True
        with suppress(ProcessLookupError):
            self.proc.kill()
        return await self.wait(budget_s=30.0)


def _worker_command(
    *,
    actors: str,
    queues: str,
    tag: str,
    max_concurrency: int,
    health_socket_path: str,
    extra_args: Sequence[str] = (),
) -> list[str]:
    """The argv an operator runs, for this repository's own module entry point."""
    return [
        sys.executable,
        "-m",
        "taskq",
        "worker",
        "--actors",
        actors,
        "--queues",
        queues,
        "--poll-interval",
        str(_POLL_INTERVAL_S),
        "--max-concurrency",
        str(max_concurrency),
        "--worker-label",
        tag,
        "--health-socket-path",
        health_socket_path,
        *extra_args,
    ]


def _worker_environment(
    *,
    dsn: str,
    schema: str,
    queues: str,
    tag: str,
    max_concurrency: int,
    health_socket_path: str,
    overrides: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """The child's environment: the test's DSN/schema and nothing inherited.

    Every inherited ``TASKQ_*`` is dropped so a developer's shell can never
    change what a fleet proof means. Health is off, and the socket path it would
    have used is the CLI's own; the watchdog and loop-lag machinery are off too,
    because their samples and warnings belong to their own suites, not to a
    body's timing.
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
    env.update(
        {
            "TASKQ_PG_DSN": dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_QUEUES": queues,
            "TASKQ_MAX_CONCURRENCY": str(max_concurrency),
            "TASKQ_POLL_INTERVAL": str(_POLL_INTERVAL_S),
            "TASKQ_HEALTH_ENABLED": "false",
            "TASKQ_HEALTH_SOCKET_PATH": health_socket_path,
            "TASKQ_WATCHDOG_ENABLED": "false",
            "TASKQ_LOOP_LAG_WARN_BUDGET": "9999",
            "TASKQ_LOOP_LAG_BUDGET": "9999",
        }
    )
    env.update(overrides or {})
    # After the overrides: a scenario pointing PYTHONPATH at its own probe app
    # still gets this checkout's taskq ahead of any installed copy.
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (os.fspath(_REPO_SRC), env.get("PYTHONPATH")) if part
    )
    return env


def start_worker(
    *,
    actors: str,
    dsn: str,
    schema: str,
    queues: str,
    tag: str,
    output_dir: Path,
    max_concurrency: int = 4,
    command_args: Sequence[str] = (),
    overrides: Mapping[str, str] | None = None,
) -> Worker:
    """One real worker from the ``taskq worker`` CLI entry an operator runs."""
    health_socket_path = unique_health_sock_path(tag)
    command = _worker_command(
        actors=actors,
        queues=queues,
        tag=tag,
        max_concurrency=max_concurrency,
        health_socket_path=health_socket_path,
        extra_args=command_args,
    )
    env = _worker_environment(
        dsn=dsn,
        schema=schema,
        queues=queues,
        tag=tag,
        max_concurrency=max_concurrency,
        health_socket_path=health_socket_path,
        overrides=overrides,
    )
    stdout = output_dir / f"{tag}.stdout"
    stderr = output_dir / f"{tag}.stderr"
    with stdout.open("wb") as out_fh, stderr.open("wb") as err_fh:
        proc = subprocess.Popen(  # noqa: S603  # Why: fixed argv, this repository's own module entry point.
            command, env=env, stdout=out_fh, stderr=err_fh
        )
    return Worker(proc, stdout, stderr)


class Fleet:
    """The worker processes a scenario runs against one schema."""

    def __init__(
        self,
        *,
        dsn: str,
        schema: str,
        actors: str,
        queues: str,
        output_dir: Path,
    ) -> None:
        self.dsn = dsn
        self.schema = schema
        self.actors = actors
        self.queues = queues
        self.output_dir = output_dir
        self.workers: list[Worker] = []
        #: The environment every pod of this fleet inherits, beyond the harness
        #: defaults: the scenario's timing knobs and its probe app's channels.
        self.env: dict[str, str] = {}

    def start(self, tag: str, *, max_concurrency: int = 4) -> Worker:
        """Bring up one real worker with this fleet's environment."""
        worker = start_worker(
            actors=self.actors,
            dsn=self.dsn,
            schema=self.schema,
            queues=self.queues,
            tag=tag,
            output_dir=self.output_dir,
            max_concurrency=max_concurrency,
            overrides=self.env,
        )
        self.workers.append(worker)
        return worker

    @property
    def pids(self) -> set[int]:
        return {worker.proc.pid for worker in self.workers}

    async def stop_all(self) -> None:
        """Take the fleet down, leaving no process behind.

        Scenarios that assert an exit code stop their own pod; teardown only has
        to clean up. A worker whose SIGTERM is still unwinding its pool closes is
        killed: the test's evidence is already read, and waiting out a teardown
        tail nothing asserts is pure cost.
        """
        for worker in list(self.workers):
            if worker.returncode is not None:
                continue
            worker.signal_terminate()
            with suppress(AssertionError):
                await worker.wait(budget_s=_TEARDOWN_S)
        self.workers.clear()


@asynccontextmanager
async def open_fleet(
    *,
    dsn: str,
    schema: str,
    actors: str,
    queues: str,
    output_dir: Path,
    **overrides: str,
) -> AsyncGenerator[Fleet]:
    """A fleet that is gone — every pod killed if need be — when the block exits."""
    running = Fleet(dsn=dsn, schema=schema, actors=actors, queues=queues, output_dir=output_dir)
    running.env.update(overrides)
    try:
        yield running
    finally:
        await running.stop_all()


def read_ledger(path: Path) -> list[dict[str, Any]]:
    """The bodies' ledger, decoded. A torn line fails the scenario, never skips it."""
    if not path.exists():
        return []
    entries: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            entries.append(cast("dict[str, Any]", json.loads(line)))
        except json.JSONDecodeError as exc:
            raise AssertionError(f"corrupt ledger line ({len(line)}B): {line!r}") from exc
    return entries


def entries_matching(
    entries: Sequence[dict[str, Any]], event: str, **fields: object
) -> list[dict[str, Any]]:
    """The entries of one event whose named fields hold the given values.

    A ``None`` value matches every entry, so a caller's optional filter passes
    straight through. Values compare as text: a ledger records the run's id as
    the string it wrote, while a caller holds the ``JobId``.
    """
    return [
        entry
        for entry in entries
        if entry["event"] == event
        and all(
            value is None or str(entry.get(name)) == str(value) for name, value in fields.items()
        )
    ]


async def wait_for(
    condition: Callable[[], Any],
    *,
    description: str,
    workers: Sequence[Worker] = (),
    budget_s: float = WAIT_BUDGET_S,
) -> None:
    """Bounded poll of a durable observable, failing on a dead worker first."""

    async def _ready() -> bool:
        for worker in workers:
            if worker.returncode is not None and not worker.expected_exit:
                raise AssertionError(
                    f"the worker exited rc={worker.returncode} before {description}:\n"
                    f"{worker.output}"
                )
        value = condition()
        return bool(await value) if asyncio.iscoroutine(value) else bool(value)

    try:
        await wait_for_condition(
            _ready, description=description, timeout=budget_s, poll_interval=_POLL_INTERVAL_S
        )
    except AssertionError as exc:
        outputs = "\n".join(worker.output for worker in workers)
        raise AssertionError(f"{exc}\n{outputs}") from None


async def wait_for_ledger(
    path: Path,
    predicate: Callable[[list[dict[str, Any]]], bool],
    *,
    description: str,
    workers: Sequence[Worker] = (),
    budget_s: float = WAIT_BUDGET_S,
) -> list[dict[str, Any]]:
    """Wait for the bodies' ledger to satisfy *predicate*, then return it."""
    await wait_for(
        lambda: bool(predicate(read_ledger(path))),
        description=description,
        workers=workers,
        budget_s=budget_s,
    )
    return read_ledger(path)
