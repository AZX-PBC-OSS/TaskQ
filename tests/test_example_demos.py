"""Behavioral integration proofs for the flagship example demos.

The ``examples.actor_patterns_demo`` and ``examples.tenant_fairness_demo``
scenarios and selected ``examples.fleet_demo`` acts run through their real CLIs
against a shared, migrated PostgreSQL schema. Scenario tests read the
machine-readable evidence line and independently check the durable rows. The
shared ``demo_database`` fixture resets the migrated schema before every
scenario test so later example demo cases can run on the same schema without
leaking state. The fleet demo case is marked ``redis`` because its actor
module registers Redis-backed rate limiters at import time.
"""

# ruff: noqa: S608  # Why: every query interpolates only the fixture-validated schema name; all values are bound parameters.

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import signal
import sys
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qsl, urlsplit
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    _remove_worker_registration,
    build_worker_env,
    finish_cleanup,
    run_command,
    wait_for_job_terminal,
    wait_until,
    write_text_atomic,
)
from examples.actor_patterns_demo import credential_reload, watch_events
from examples.actor_patterns_demo.runtime import running_worker as running_actor_worker
from examples.tenant_fairness_demo.runtime import running_worker as running_tenant_worker

from taskq import TaskQ, new_uuid
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import drop_schema_bounded, reset_schema

pytestmark = [pytest.mark.examples, pytest.mark.integration]

REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True, slots=True)
class DemoDatabase:
    """The shared migrated schema and an open observation connection."""

    dsn: str
    schema: str
    connection: asyncpg.Connection


async def _clean_up_interrupted_scenario(conn: asyncpg.Connection, schema: str) -> None:
    """Reap demo processes and roles left behind by an interrupted test."""
    worker_rows = await conn.fetch(f'SELECT pid FROM "{schema}".workers')
    for row in worker_rows:
        pid = int(row["pid"])
        with contextlib.suppress(ProcessLookupError, PermissionError):
            if hasattr(os, "killpg"):
                os.killpg(pid, signal.SIGKILL)
            else:
                os.kill(pid, signal.SIGKILL)

    role_rows = await conn.fetch("SELECT rolname FROM pg_roles WHERE rolname LIKE 'actor_demo_%'")
    roles = [str(row["rolname"]) for row in role_rows]
    if not roles:
        return
    await conn.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE usename = ANY($1::text[]) AND pid <> pg_backend_pid()",
        roles,
    )

    async def _sessions_gone() -> bool:
        remaining = await conn.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity WHERE usename = ANY($1::text[])",
            roles,
        )
        return not remaining

    await wait_for_condition(
        _sessions_gone,
        description="interrupted demo role sessions to terminate",
        timeout=10.0,
    )
    for role in roles:
        for template in (
            "REASSIGN OWNED BY %I TO CURRENT_USER",
            "DROP OWNED BY %I",
            "DROP ROLE IF EXISTS %I",
        ):
            statement = await conn.fetchval(f"SELECT format('{template}', $1::text)", role)
            assert isinstance(statement, str)
            await conn.execute(statement)


@pytest_asyncio.fixture
async def demo_database(module_pg_schema: ModulePgSchema) -> AsyncIterator[DemoDatabase]:
    """Reset the module's migrated schema and yield it for one demo test."""
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await reset_schema(conn, module_pg_schema.schema_name, actors=[])
        try:
            yield DemoDatabase(
                dsn=module_pg_schema.pg_dsn,
                schema=module_pg_schema.schema_name,
                connection=conn,
            )
        finally:
            await _clean_up_interrupted_scenario(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()


def _cli_env(
    database: DemoDatabase,
    *,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
    env.update(
        {
            "TASKQ_PG_DSN": database.dsn,
            "TASKQ_SCHEMA_NAME": database.schema,
            "TASKQ_ENVIRONMENT": "dev",
        }
    )
    if extra_env is not None:
        env.update(extra_env)
    return env


def _example_cli_argv(scenario: str) -> list[str]:
    return [
        sys.executable,
        "-m",
        "examples.actor_patterns_demo",
        "--scenario",
        scenario,
    ]


async def _invoke_demo_cli(
    database: DemoDatabase,
    argv: list[str],
    *,
    extra_env: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    returncode, stdout, stderr = await run_command(
        argv,
        env=_cli_env(database, extra_env=extra_env),
        budget_seconds=240.0,
    )
    assert returncode == 0, f"demo {argv} exited {returncode}\nstdout:\n{stdout}\nstderr:\n{stderr}"
    records: list[dict[str, Any]] = []
    for line in stdout.splitlines():
        if not line.startswith("EVIDENCE "):
            continue
        payload = json.loads(line[len("EVIDENCE ") :])
        assert isinstance(payload, dict), payload
        records.append(payload)
    return records


async def _invoke_example_cli(database: DemoDatabase, scenario: str) -> list[dict[str, Any]]:
    return await _invoke_demo_cli(database, _example_cli_argv(scenario))


def _tenant_demo_cli_argv(scenario: str) -> list[str]:
    return [
        sys.executable,
        "-m",
        "examples.tenant_fairness_demo.run_demo",
        "--scenario",
        scenario,
    ]


async def _invoke_tenant_cli(database: DemoDatabase, scenario: str) -> list[dict[str, Any]]:
    return await _invoke_demo_cli(database, _tenant_demo_cli_argv(scenario))


async def _run_scenario(database: DemoDatabase, scenario: str) -> dict[str, Any]:
    records = await _invoke_example_cli(database, scenario)
    matches = [record for record in records if record.get("scenario") == scenario]
    assert len(matches) == 1, f"expected one evidence line for {scenario}, got {records}"
    return matches[0]


async def _run_all_scenarios(database: DemoDatabase) -> list[dict[str, Any]]:
    return await _invoke_example_cli(database, "all")


async def _run_tenant_scenario(database: DemoDatabase, scenario: str) -> dict[str, Any]:
    records = await _invoke_tenant_cli(database, scenario)
    matches = [record for record in records if record.get("scenario") == scenario]
    assert len(matches) == 1, f"expected one evidence line for {scenario}, got {records}"
    return matches[0]


async def _run_all_tenant_scenarios(database: DemoDatabase) -> list[dict[str, Any]]:
    return await _invoke_tenant_cli(database, "all")


async def _assert_no_registered_workers(database: DemoDatabase) -> None:
    remaining = await database.connection.fetchval(
        f'SELECT count(*)::int FROM "{database.schema}".workers'
    )
    assert remaining == 0, f"{remaining} worker rows remained after the scenario stopped"


def _json_object(value: object) -> dict[str, object]:
    decoded: object = json.loads(value) if isinstance(value, str) else value
    assert isinstance(decoded, dict), f"expected a JSON object, got {decoded!r}"
    return {str(key): item for key, item in decoded.items()}


@pytest.mark.parametrize(
    ("dsn", "expected_sslmode"),
    [
        ("postgresql://taskq:taskq@localhost:5432/taskq", "disable"),
        ("postgresql:///taskq", "disable"),
        ("postgresql://taskq:taskq@db.example.com:5432/taskq", None),
        ("postgresql:///taskq?host=db.example.com", None),
        (
            "postgresql://taskq:taskq@db.example.com:5432/taskq?sslmode=verify-full",
            "verify-full",
        ),
    ],
    ids=["loopback", "unix-socket", "remote-host", "remote-query-host", "explicit-remote-tls"],
)
def test_reload_dsn_disables_tls_only_for_local_endpoints(
    dsn: str, expected_sslmode: str | None
) -> None:
    scoped = credential_reload._scoped_dsn(dsn, application_name="actor-patterns-test")

    query = dict(parse_qsl(urlsplit(scoped).query, keep_blank_values=True))
    assert query.get("sslmode") == expected_sslmode
    assert query["application_name"] == "actor-patterns-test"


def test_reload_dsn_preserves_multiple_query_hosts() -> None:
    scoped = credential_reload._scoped_dsn(
        "postgresql:///taskq?host=db-a.example.com&host=db-b.example.com",
        application_name="actor-patterns-test",
    )

    query = parse_qsl(urlsplit(scoped).query, keep_blank_values=True)
    assert [value for key, value in query if key == "host"] == [
        "db-a.example.com",
        "db-b.example.com",
    ]
    assert ("application_name", "actor-patterns-test") in query
    assert not any(key == "sslmode" for key, _value in query)


async def test_command_cancellation_kills_and_reaps_subprocess(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    processes: list[asyncio.subprocess.Process] = []
    real_create = asyncio.create_subprocess_exec

    async def _capture_process(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await real_create(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_process)
    pid_path = tmp_path / "command.pid"
    child_program = (
        "import os, pathlib, threading; "
        f"pathlib.Path({str(pid_path)!r}).write_text(str(os.getpid()), encoding='utf-8'); "
        "threading.Event().wait()"
    )
    task = asyncio.create_task(
        run_command([sys.executable, "-c", child_program], env=dict(os.environ))
    )
    try:
        await wait_for_condition(
            lambda: pid_path.exists(),
            description="command subprocess to start",
            timeout=5.0,
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert len(processes) == 1
        assert processes[0].returncode is not None
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for proc in processes:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            await proc.communicate()


async def test_command_timeout_kills_process_and_names_the_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    processes: list[asyncio.subprocess.Process] = []
    real_create = asyncio.create_subprocess_exec
    ready_path = tmp_path / "ready.marker"

    async def _capture_process(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await real_create(*args, **kwargs)
        processes.append(proc)
        await wait_for_condition(
            lambda: ready_path.exists(),
            description="command subprocess to flush stdout and stderr",
            timeout=5.0,
        )
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_process)
    child_program = (
        "import os, pathlib, sys, threading; "
        "print('stdout diagnostic line', flush=True); "
        "print('stderr diagnostic line', file=sys.stderr, flush=True); "
        f"target = pathlib.Path({str(ready_path)!r}); "
        "tmp = target.with_suffix('.tmp'); "
        "tmp.write_text('ready', encoding='utf-8'); "
        "os.replace(tmp, target); "
        "threading.Event().wait()"
    )
    try:
        with pytest.raises(TimeoutError) as exc_info:
            await run_command(
                [sys.executable, "-c", child_program],
                env=dict(os.environ),
                budget_seconds=0.05,
            )

        message = str(exc_info.value)
        assert "command timed out after 0.05s" in message
        assert "stdout diagnostic line" in message
        assert "stderr diagnostic line" in message
        assert len(processes) == 1
        assert processes[0].returncode is not None
    finally:
        for proc in processes:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            await proc.communicate()


@pytest.mark.parametrize("trigger", ["timeout", "cancel"], ids=["timeout", "cancel"])
async def test_run_command_terminates_detached_grandchild_on_timeout_and_cancellation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    trigger: str,
) -> None:
    """Timeout or cancellation lets a termination-aware CLI stop its detached worker."""
    processes: list[asyncio.subprocess.Process] = []
    real_create = asyncio.create_subprocess_exec
    grandchild_pid_path = tmp_path / "grandchild.pid"

    async def _capture_process(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await real_create(*args, **kwargs)
        processes.append(proc)
        if trigger == "timeout":
            await wait_for_condition(
                lambda: grandchild_pid_path.exists(),
                description="parent to spawn detached grandchild",
                timeout=10.0,
            )
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_process)
    parent_program = (
        "import asyncio, contextlib, os, signal, sys\n"
        "from examples._demo_runtime import run_with_termination, write_text_atomic\n"
        "async def run() -> int:\n"
        "    child = await asyncio.create_subprocess_exec(\n"
        "        sys.executable, '-c', 'import threading; threading.Event().wait()',\n"
        "        start_new_session=True,\n"
        "    )\n"
        "    try:\n"
        f"        write_text_atomic({str(grandchild_pid_path)!r}, str(child.pid))\n"
        "        await asyncio.Event().wait()\n"
        "        return 0\n"
        "    finally:\n"
        "        if child.returncode is None:\n"
        "            with contextlib.suppress(ProcessLookupError, PermissionError):\n"
        "                os.killpg(child.pid, signal.SIGTERM)\n"
        "            await child.wait()\n"
        "raise SystemExit(asyncio.run(run_with_termination(run)))\n"
    )
    grandchild_pid: int | None = None
    task: asyncio.Task[tuple[int, str, str]] | None = None
    try:
        if trigger == "timeout":
            with pytest.raises(TimeoutError, match=r"command timed out after 0\.05s"):
                await run_command(
                    [sys.executable, "-c", parent_program],
                    env=dict(os.environ),
                    budget_seconds=0.05,
                )
            grandchild_pid = int(grandchild_pid_path.read_text(encoding="utf-8").strip())
        else:
            task = asyncio.create_task(
                run_command(
                    [sys.executable, "-c", parent_program],
                    env=dict(os.environ),
                    budget_seconds=30.0,
                )
            )
            await wait_for_condition(
                lambda: grandchild_pid_path.exists(),
                description="parent to spawn detached grandchild",
                timeout=10.0,
            )
            grandchild_pid = int(grandchild_pid_path.read_text(encoding="utf-8").strip())
            assert _process_exists(grandchild_pid)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert len(processes) == 1
        assert processes[0].returncode is not None
        assert grandchild_pid is not None
        assert not _process_exists(grandchild_pid)
    finally:
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if grandchild_pid is not None and _process_exists(grandchild_pid):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                if hasattr(os, "killpg"):
                    os.killpg(grandchild_pid, signal.SIGKILL)
                else:
                    os.kill(grandchild_pid, signal.SIGKILL)
        for proc in processes:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            await proc.communicate()


class _FakeRoleAdminConn:
    """In-memory stand-in for the admin connection used by rotating_roles."""

    def __init__(
        self,
        *,
        on_execute: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        self._on_execute = on_execute
        self.existing_roles: set[str] = set()
        self.executed: list[str] = []
        self.dropped_roles: list[str] = []
        self.closed = False
        self.terminated = False

    async def fetchval(self, query: str, *args: object) -> object:
        if query.startswith("SELECT format('"):
            template = query.split("'", 2)[1]
            rendered = template
            for value in args:
                if "%I" in rendered:
                    rendered = rendered.replace("%I", f'"{value}"', 1)
                elif "%L" in rendered:
                    rendered = rendered.replace("%L", f"'{value}'", 1)
            return rendered
        return 0

    async def execute(self, query: str, *args: object) -> str:
        _ = args
        if self._on_execute is not None:
            await self._on_execute(query)
        self.executed.append(query)
        if query.startswith("CREATE ROLE "):
            role = query.split('"')[1]
            self.existing_roles.add(role)
        elif query.startswith(("REASSIGN OWNED BY ", "DROP OWNED BY ")):
            role = query.split('"')[1]
            if role not in self.existing_roles:
                raise asyncpg.UndefinedObjectError(f'role "{role}" does not exist')
        elif query.startswith("DROP ROLE IF EXISTS "):
            role = query.split('"')[1]
            self.existing_roles.discard(role)
            self.dropped_roles.append(role)
        return "OK"

    async def close(self) -> None:
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True


async def test_rotating_roles_drops_role_cancelled_after_create_before_grants(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation right after CREATE ROLE still drops the partially provisioned role."""
    grant_reached = asyncio.Event()
    gate = asyncio.Event()

    async def _pause_on_grant(sql: str) -> None:
        if sql.startswith("GRANT USAGE ON SCHEMA"):
            grant_reached.set()
            await gate.wait()

    admin = _FakeRoleAdminConn(on_execute=_pause_on_grant)

    async def _fake_connect(dsn: str, **kwargs: object) -> _FakeRoleAdminConn:
        _ = (dsn, kwargs)
        return admin

    monkeypatch.setattr(asyncpg, "connect", _fake_connect)

    async def _enter_roles() -> None:
        async with credential_reload.rotating_roles(
            "postgresql://example.invalid/taskq", "demo_schema", tmp_path
        ):
            pass

    task = asyncio.create_task(_enter_roles())
    try:
        await wait_for_condition(
            grant_reached.is_set,
            description="role provisioning to reach GRANT USAGE",
            timeout=5.0,
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert len(admin.dropped_roles) == 1
        assert admin.existing_roles == set()
        assert admin.closed is True
    finally:
        gate.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_drop_roles_continues_after_non_timeout_session_termination_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Any session-termination error still falls through to dropping every recorded role."""
    admin = _FakeRoleAdminConn()
    admin.existing_roles.add("actor_demo_existing")

    async def _fail_termination(conn: object, roles: list[str]) -> None:
        _ = (conn, roles)
        raise RuntimeError("session termination failed")

    monkeypatch.setattr(credential_reload, "_terminate_role_sessions", _fail_termination)

    # Include one existing role and one uncommitted role so UndefinedObjectError
    # reconciliation is exercised in the same pass.
    await credential_reload._drop_roles(
        admin,  # type: ignore[arg-type]  # Why: behavioral stand-in implementing the admin connection subset.
        ["actor_demo_existing", "actor_demo_uncommitted"],
    )

    assert admin.dropped_roles == ["actor_demo_existing", "actor_demo_uncommitted"]
    assert admin.existing_roles == set()


async def test_rotating_roles_finishes_dropping_roles_when_cancelled_during_teardown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation arriving during role teardown completes every drop before propagating."""
    drop_started = asyncio.Event()
    release_drop = asyncio.Event()

    async def _pause_first_drop(sql: str) -> None:
        if sql.startswith("DROP ROLE IF EXISTS ") and not drop_started.is_set():
            drop_started.set()
            await release_drop.wait()

    admin = _FakeRoleAdminConn(on_execute=_pause_first_drop)

    async def _fake_connect(dsn: str, **kwargs: object) -> _FakeRoleAdminConn:
        _ = (dsn, kwargs)
        return admin

    monkeypatch.setattr(asyncpg, "connect", _fake_connect)

    async def _use_roles() -> None:
        async with credential_reload.rotating_roles(
            "postgresql://example.invalid/taskq", "demo_schema", tmp_path
        ):
            pass

    task = asyncio.create_task(_use_roles())
    try:
        await wait_for_condition(
            drop_started.is_set,
            description="role teardown to begin dropping roles",
            timeout=5.0,
        )
        task.cancel()
        release_drop.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert len(admin.dropped_roles) == 2
        assert admin.existing_roles == set()
        assert admin.closed is True
    finally:
        release_drop.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


@pytest.mark.parametrize("hang_phase", ["connect", "execute", "close"])
async def test_remove_worker_registration_bounds_hung_connect_query_and_close(
    monkeypatch: pytest.MonkeyPatch,
    hang_phase: str,
) -> None:
    """A hung deregistration connect, query, or close finishes promptly inside finish_cleanup."""
    never = asyncio.Event()
    terminated = False
    closed = False

    class _HungConn:
        async def execute(self, sql: str, *args: object) -> str:
            _ = (sql, args)
            if hang_phase == "execute":
                await never.wait()
            return "DELETE 1"

        async def close(self) -> None:
            nonlocal closed
            if hang_phase == "close":
                await never.wait()
            closed = True

        def terminate(self) -> None:
            nonlocal terminated
            terminated = True

    async def _fake_connect(dsn: str, **kwargs: object) -> _HungConn:
        _ = (dsn, kwargs)
        if hang_phase == "connect":
            await never.wait()
        return _HungConn()

    monkeypatch.setattr(asyncpg, "connect", _fake_connect)
    environment = DemoEnvironment(dsn="postgresql://example.invalid/taskq", schema="demo_schema")

    async with asyncio.timeout(1.0):
        if hang_phase in ("connect", "execute"):
            with pytest.raises(TimeoutError):
                await finish_cleanup(
                    _remove_worker_registration(
                        environment,
                        "worker-label",
                        connect_timeout=0.05,
                        command_timeout=0.05,
                        close_timeout=0.05,
                    )
                )
            if hang_phase == "execute":
                assert closed is True
        else:
            await finish_cleanup(
                _remove_worker_registration(
                    environment,
                    "worker-label",
                    connect_timeout=0.05,
                    command_timeout=0.05,
                    close_timeout=0.05,
                )
            )
            assert terminated is True


async def test_wait_for_job_terminal_returns_immediately_for_cancelled_job() -> None:
    """A cancelled job is terminal on the first poll and invalid schemas fail closed."""
    job_id = new_uuid()
    calls = 0

    class _CancelledJobConn:
        async def fetchrow(self, query: str, *args: object) -> dict[str, object]:
            nonlocal calls
            calls += 1
            assert args == (job_id,)
            assert '"demo_schema".jobs' in query
            return {
                "id": job_id,
                "actor": "demo_actor",
                "parent_id": None,
                "priority": 0,
                "tags": [],
                "status": "cancelled",
                "error_class": None,
                "error_message": None,
                "attempt": 1,
                "result": None,
            }

    row = await wait_for_job_terminal(
        _CancelledJobConn(),  # type: ignore[arg-type]  # Why: minimal stand-in for fetchrow.
        "demo_schema",
        job_id,
        label="cancelled demo",
        budget_seconds=1.0,
    )

    assert row["status"] == "cancelled"
    assert calls == 1

    with pytest.raises(ValueError, match="schema"):
        await wait_for_job_terminal(
            _CancelledJobConn(),  # type: ignore[arg-type]
            "bad-schema; DROP TABLE jobs",
            job_id,
            label="invalid schema",
            budget_seconds=1.0,
        )


def test_write_text_atomic_accepts_str_and_path_and_removes_temp_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """write_text_atomic works for str and Path inputs and leaves no stale temp files."""
    path_target = tmp_path / "marker-path.txt"
    str_target = tmp_path / "marker-str.txt"

    write_text_atomic(path_target, "first")
    write_text_atomic(str(str_target), "second")

    assert path_target.read_text(encoding="utf-8") == "first"
    assert str_target.read_text(encoding="utf-8") == "second"
    assert sorted(entry.name for entry in tmp_path.iterdir()) == [
        "marker-path.txt",
        "marker-str.txt",
    ]

    def _fail_replace(src: object, dst: object) -> None:
        _ = (src, dst)
        raise OSError("replace failed")

    monkeypatch.setattr(os, "replace", _fail_replace)
    failed_target = tmp_path / "marker-fail.txt"
    with pytest.raises(OSError, match="replace failed"):
        write_text_atomic(failed_target, "never-committed")

    assert not failed_target.exists()
    assert sorted(entry.name for entry in tmp_path.iterdir()) == [
        "marker-path.txt",
        "marker-str.txt",
    ]


async def test_wait_until_cancels_a_hung_probe_at_its_budget() -> None:
    probe_cancelled = asyncio.Event()

    async def hung_probe() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            probe_cancelled.set()

    with pytest.raises(TimeoutError, match="timed out waiting for a hung probe"):
        async with asyncio.timeout(1.0):
            await wait_until("a hung probe", hung_probe, budget_seconds=0.01)

    assert probe_cancelled.is_set()


async def test_demo_worker_completes_shutdown_when_caller_is_cancelled(
    demo_database: DemoDatabase,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation during shutdown cannot abandon a live demo worker."""
    stop_started = asyncio.Event()
    finish_stop = asyncio.Event()
    stop_finished = asyncio.Event()
    real_stop = WorkerProcess.stop

    async def stop_after_release(worker: WorkerProcess) -> int:
        stop_started.set()
        await finish_stop.wait()
        returncode = await real_stop(worker)
        stop_finished.set()
        return returncode

    monkeypatch.setattr(WorkerProcess, "stop", stop_after_release)
    environment = DemoEnvironment(dsn=demo_database.dsn, schema=demo_database.schema)
    workers: list[WorkerProcess] = []

    async def run_worker() -> None:
        async with running_actor_worker(
            environment,
            scenario="dlq",
            queues=["actor_dlq_demo"],
            log_path=tmp_path / "shutdown-cancellation.log",
        ) as worker:
            workers.append(worker)

            async def registered() -> bool:
                count = await demo_database.connection.fetchval(
                    f'SELECT count(*)::int FROM "{demo_database.schema}".workers '
                    "WHERE worker_label = $1",
                    worker.worker_label,
                )
                return count == 1

            await wait_for_condition(
                registered,
                description="demo worker to register before shutdown",
                timeout=10.0,
            )

    task = asyncio.create_task(run_worker())
    try:
        await wait_for_condition(
            stop_started.is_set,
            description="demo worker shutdown to start",
            timeout=10.0,
        )
        task.cancel()
        finish_stop.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert stop_finished.is_set()
        assert workers[0].proc.returncode is not None
        remaining = await demo_database.connection.fetchval(
            f'SELECT count(*)::int FROM "{demo_database.schema}".workers WHERE worker_label = $1',
            workers[0].worker_label,
        )
        assert remaining == 0
    finally:
        finish_stop.set()
        if workers:
            proc = workers[0].proc
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_events_worker_disables_background_retention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_env: dict[str, str] = {}

    async def _capture_worker_env(*args: Any, **kwargs: Any) -> None:
        captured_env.update(kwargs["env"])
        raise RuntimeError("stop after capturing worker configuration")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_worker_env)

    with pytest.raises(RuntimeError, match="stop after capturing worker configuration"):
        await watch_events.run_events(
            DemoEnvironment(dsn="postgresql://localhost/taskq", schema="actor_patterns_demo")
        )

    assert captured_env["TASKQ_EVENT_RETENTION_PERIOD"] == "0"


async def test_defaults_scenario_syncs_stored_defaults_and_merges_subjob_tags(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "defaults")

    assert evidence["producer_priority"] == 7
    assert evidence["producer_tags"] == ["stored-producer", "shared", "call-producer"]
    assert evidence["parent_priority"] == 5
    assert evidence["parent_tags"] == ["stored-parent", "shared", "call-parent"]
    assert evidence["child_priority"] == 4
    assert evidence["child_tags"] == [
        "stored-child",
        "shared",
        "stored-parent",
        "call-parent",
        "call-child",
    ]
    assert evidence["actor_config_diff_exit_code"] == 0
    assert evidence["actor_config_get_exit_code"] == 0
    assert evidence["actor_config_list_exit_code"] == 0
    assert "stored-producer" in str(evidence["actor_config_diff_output"])
    assert "default_priority=7" in str(evidence["actor_config_get_output"])
    for actor in (
        "demo_defaults_producer",
        "demo_defaults_parent",
        "demo_defaults_child",
    ):
        assert actor in str(evidence["actor_config_list_output"])

    conn = demo_database.connection
    schema = demo_database.schema
    config_rows = await conn.fetch(
        f'SELECT actor, default_priority, actor_tags FROM "{schema}".actor_config '
        "WHERE actor = ANY($1::text[])",
        [
            "demo_defaults_producer",
            "demo_defaults_parent",
            "demo_defaults_child",
        ],
    )
    stored = {str(row["actor"]): row for row in config_rows}
    assert int(stored["demo_defaults_producer"]["default_priority"]) == 7
    assert tuple(stored["demo_defaults_producer"]["actor_tags"]) == (
        "stored-producer",
        "shared",
    )
    assert int(stored["demo_defaults_parent"]["default_priority"]) == 5
    assert tuple(stored["demo_defaults_parent"]["actor_tags"]) == (
        "stored-parent",
        "shared",
    )
    assert int(stored["demo_defaults_child"]["default_priority"]) == 4
    assert tuple(stored["demo_defaults_child"]["actor_tags"]) == (
        "stored-child",
        "shared",
    )

    producer_id = UUID(str(evidence["producer_job_id"]))
    parent_id = UUID(str(evidence["parent_job_id"]))
    child_id = UUID(str(evidence["child_job_id"]))
    job_rows = await conn.fetch(
        f"SELECT id, parent_id, priority, tags, status::text AS status "
        f'FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        [producer_id, parent_id, child_id],
    )
    jobs = {row["id"]: row for row in job_rows}
    assert set(jobs) == {producer_id, parent_id, child_id}
    assert all(row["status"] == "succeeded" for row in jobs.values())
    assert jobs[producer_id]["priority"] == 7
    assert tuple(jobs[producer_id]["tags"]) == (
        "stored-producer",
        "shared",
        "call-producer",
    )
    assert jobs[parent_id]["priority"] == 5
    assert tuple(jobs[parent_id]["tags"]) == (
        "stored-parent",
        "shared",
        "call-parent",
    )
    assert jobs[child_id]["parent_id"] == parent_id
    assert jobs[child_id]["priority"] == 4
    assert tuple(jobs[child_id]["tags"]) == (
        "stored-child",
        "shared",
        "stored-parent",
        "call-parent",
        "call-child",
    )
    await _assert_no_registered_workers(demo_database)


async def test_defaults_scenario_runs_after_other_demo_actor_configs(
    demo_database: DemoDatabase,
) -> None:
    await _run_scenario(demo_database, "dlq")

    evidence = await _run_scenario(demo_database, "defaults")

    assert evidence["actor_config_diff_exit_code"] == 0
    assert evidence["producer_priority"] == 7
    assert evidence["child_tags"] == [
        "stored-child",
        "shared",
        "stored-parent",
        "call-parent",
        "call-child",
    ]


async def test_dlq_scenario_redrives_a_clone_and_discards_another_entry(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "dlq")

    source_id = UUID(str(evidence["redrive_source_job_id"]))
    clone_id = UUID(str(evidence["redrive_clone_job_id"]))
    discard_source_id = UUID(str(evidence["discard_source_job_id"]))
    assert source_id != clone_id
    assert evidence["redrive_status"] == "redriven"
    assert evidence["redriven_entry_state"] == "redriven"
    assert evidence["clone_status"] == "succeeded"
    assert evidence["source_status_after_redrive"] == "failed"
    assert evidence["source_attempts_after_redrive"] == 1
    assert evidence["source_retry_accepted"] is False
    assert sorted(str(value) for value in evidence["listed_open_source_job_ids"]) == sorted(
        [str(source_id), str(discard_source_id)]
    )
    assert evidence["discarded_count"] == 1
    assert evidence["discarded_entry_state"] == "discarded"
    assert evidence["discarded_entry_reason"] == "demonstration discard"
    assert evidence["open_entries_remaining"] == 0

    conn = demo_database.connection
    schema = demo_database.schema
    job_rows = await conn.fetch(
        f'SELECT id, status::text AS status, attempt FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        [source_id, clone_id, discard_source_id],
    )
    jobs = {row["id"]: row for row in job_rows}
    assert jobs[source_id]["status"] == "failed"
    assert int(jobs[source_id]["attempt"]) == 1
    assert jobs[clone_id]["status"] == "succeeded"
    assert jobs[discard_source_id]["status"] == "failed"

    entries = await conn.fetch(
        f"SELECT source_job_id, state, redriven_job_id, closed_by, close_reason "
        f'FROM "{schema}".dead_letter_entries '
        "WHERE source_job_id = ANY($1::uuid[])",
        [source_id, discard_source_id],
    )
    by_source = {row["source_job_id"]: row for row in entries}
    assert by_source[source_id]["state"] == "redriven"
    assert by_source[source_id]["redriven_job_id"] == clone_id
    assert by_source[source_id]["closed_by"] == "actor-patterns-demo"
    assert by_source[discard_source_id]["state"] == "discarded"
    assert by_source[discard_source_id]["close_reason"] == "demonstration discard"
    assert by_source[discard_source_id]["redriven_job_id"] is None
    await _assert_no_registered_workers(demo_database)


async def test_events_scenario_resumes_with_dedupe_and_reports_retention_gap(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "events")

    expected_ids = [int(value) for value in evidence["expected_event_ids"]]
    first_seen_ids = [int(value) for value in evidence["first_seen_event_ids"]]
    duplicate_ids = [int(value) for value in evidence["duplicate_event_ids"]]
    assert len(expected_ids) > 1
    assert expected_ids == sorted(set(expected_ids))
    assert first_seen_ids == expected_ids
    assert duplicate_ids == [expected_ids[0]]
    assert evidence["resume_cursor"] == 0
    assert evidence["persisted_cursor"] == expected_ids[-1]
    assert evidence["cursor_file_value"] == expected_ids[-1]
    assert evidence["swept_event_count"] == len(expected_ids)
    assert evidence["gap_error_cursor"] == expected_ids[0]
    assert evidence["gap_error_pruned_through_id"] == expected_ids[-1]
    assert int(evidence["raw_delivery_count"]) >= len(expected_ids) + 1

    conn = demo_database.connection
    schema = demo_database.schema
    job_ids = [UUID(str(value)) for value in evidence["job_ids"]]
    assert len(job_ids) == 7
    statuses = await conn.fetch(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        job_ids,
    )
    assert [str(row["status"]) for row in statuses] == ["succeeded"] * len(job_ids)

    remaining_events = await conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".job_events WHERE job_id = ANY($1::uuid[])',
        job_ids,
    )
    assert remaining_events == 0
    watermark = await conn.fetchval(
        f'SELECT pruned_through_id FROM "{schema}".job_events_prune_state WHERE singleton = true'
    )
    assert watermark is not None
    assert int(watermark) >= expected_ids[-1]
    await _assert_no_registered_workers(demo_database)


async def test_events_scenario_restarts_after_its_retention_sweep(
    demo_database: DemoDatabase,
) -> None:
    await _run_scenario(demo_database, "events")

    second = await _run_scenario(demo_database, "events")

    assert second["resume_cursor"] == 0
    assert second["first_seen_event_ids"] == second["expected_event_ids"]
    assert second["duplicate_event_ids"] == [second["expected_event_ids"][0]]
    assert second["swept_event_count"] == len(second["expected_event_ids"])


async def test_events_live_consumer_delivers_out_of_order_committed_events(
    demo_database: DemoDatabase,
    tmp_path: Path,
) -> None:
    """The demo's live consumer must not skip a lower-id event committed out of order.

    Under concurrent worker execution, one transaction can allocate a lower
    ``job_events.id`` and commit slightly after a sibling holding a higher id.
    Keeping the default visibility-delay margin intact holds the higher-id row
    back long enough for this lower-id writer to commit within the visibility-delay
    bound, so both events arrive in ascending order.
    """
    schema = demo_database.schema
    cursor_path = tmp_path / "consumer-cursor.txt"
    watch_events._write_cursor(cursor_path, 0)
    consumer = watch_events._new_consumer(cursor_path)

    async with TaskQ(dsn=demo_database.dsn, schema=schema, enable_redis=False) as client:
        anchor = await client.enqueue(
            watch_events.event_job, watch_events.EventJobPayload(seq=0), tags=[watch_events.JOB_TAG]
        )
        job_a = await client.enqueue(
            watch_events.event_job, watch_events.EventJobPayload(seq=1), tags=[watch_events.JOB_TAG]
        )
        job_b = await client.enqueue(
            watch_events.event_job, watch_events.EventJobPayload(seq=2), tags=[watch_events.JOB_TAG]
        )

        anchor_event_id = int(
            await demo_database.connection.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp() - interval '10 seconds', 'state_change', "
                "'{}'::jsonb) RETURNING id",
                anchor.job_id,
            )
        )

        async with contextlib.AsyncExitStack() as stack:
            conn_a = await asyncpg.connect(demo_database.dsn)
            stack.push_async_callback(conn_a.close)
            conn_b = await asyncpg.connect(demo_database.dsn)
            stack.push_async_callback(conn_b.close)

            consumer_task = asyncio.create_task(watch_events._consume_live(client, consumer))
            try:
                await wait_for_condition(
                    lambda: anchor_event_id in consumer.processed_event_ids,
                    description="live consumer to process the aged anchor event",
                    timeout=5.0,
                )

                async with conn_a.transaction():
                    event_id_a = int(
                        await conn_a.fetchval(
                            f'INSERT INTO "{schema}".job_events '
                            "(job_id, occurred_at, kind, detail) "
                            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb) "
                            "RETURNING id",
                            job_a.job_id,
                        )
                    )
                    event_id_b = int(
                        await conn_b.fetchval(
                            f'INSERT INTO "{schema}".job_events '
                            "(job_id, occurred_at, kind, detail) "
                            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb) "
                            "RETURNING id",
                            job_b.job_id,
                        )
                    )
                    assert event_id_a < event_id_b

                    with contextlib.suppress(AssertionError):
                        await wait_for_condition(
                            lambda: event_id_b in consumer.processed_event_ids,
                            description="premature delivery of higher-id event",
                            timeout=0.25,
                            poll_interval=0.01,
                        )

                await wait_for_condition(
                    lambda: event_id_b in consumer.processed_event_ids,
                    description="live consumer to deliver the higher-id event",
                    timeout=10.0,
                )

                assert consumer.first_seen_event_ids == [anchor_event_id, event_id_a, event_id_b]
                assert consumer.persisted_cursor == event_id_b
            finally:
                consumer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await consumer_task


@pytest.mark.parametrize(
    "failure_factory",
    [
        lambda: RuntimeError("database connection lost"),
        lambda: TimeoutError("database command timeout"),
    ],
    ids=["runtime-error", "timeout-error"],
)
async def test_events_scenario_propagates_live_consumer_failure_and_closes_connection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_factory: Callable[[], Exception],
) -> None:
    """A dead live consumer fails fast with its original cause and still closes the connection."""
    failure = failure_factory()
    fail_consumer = asyncio.Event()
    client_closed = False

    class _FakeObservationConn:
        def __init__(self) -> None:
            self.closed = False
            self.terminated = False

        async def fetchrow(self, query: str, *args: object) -> dict[str, object]:
            _ = (query, args)
            return {"status": "succeeded"}

        async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
            _ = (query, args)
            fail_consumer.set()
            return []

        async def close(self) -> None:
            self.closed = True

        def terminate(self) -> None:
            self.terminated = True

    class _FakeClient:
        def __init__(self, *, dsn: str, schema: str, enable_redis: bool) -> None:
            _ = (dsn, schema, enable_redis)
            self._watch_calls = 0

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *exc_info: object) -> None:
            nonlocal client_closed
            _ = exc_info
            client_closed = True

        async def enqueue(
            self, actor_ref: object, payload: object, *, tags: list[str]
        ) -> SimpleNamespace:
            _ = (actor_ref, payload, tags)
            return SimpleNamespace(job_id=new_uuid())

        async def watch_events(
            self, *, after_id: int, poll_interval: float, batch_size: int
        ) -> AsyncIterator[SimpleNamespace]:
            _ = (after_id, poll_interval, batch_size)
            self._watch_calls += 1
            if self._watch_calls == 1:
                yield SimpleNamespace(event_id=1)
                return
            await fail_consumer.wait()
            raise failure

    class _FakeWorker:
        def is_running(self) -> bool:
            return True

        def log_tail(self) -> str:
            return "worker-log-tail"

    conn = _FakeObservationConn()

    async def _fake_connect(dsn: str, **kwargs: object) -> _FakeObservationConn:
        _ = (dsn, kwargs)
        return conn

    monkeypatch.setattr(asyncpg, "connect", _fake_connect)
    monkeypatch.setattr(watch_events, "TaskQ", _FakeClient)

    environment = DemoEnvironment(dsn="postgresql://example.invalid/taskq", schema="demo_schema")
    with pytest.raises(watch_events.EventConsumerError) as exc_info:
        async with asyncio.timeout(2.0):
            await watch_events._run_events(
                environment,
                _FakeWorker(),  # type: ignore[arg-type]  # Why: minimal stand-in for WorkerProcess polling hooks.
                tmp_path / "consumer-cursor.txt",
            )

    err = exc_info.value
    assert not isinstance(err, TimeoutError)
    assert "live event consumer failed" in str(err)
    assert str(failure) in str(err)
    assert "timed out waiting" not in str(err)
    assert err.__cause__ is failure
    cause_frames = [frame.name for frame in traceback.extract_tb(failure.__traceback__)]
    assert "_consume_live" in cause_frames
    assert conn.closed is True
    assert client_closed is True


async def test_isolation_scenario_aborts_for_each_and_contains_isolated_crash(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "isolation")

    worker_pid = int(evidence["worker_pid"])
    crash_child_pid = int(evidence["crash_child_pid"])
    sibling_pid = int(evidence["sibling_result_pid"])
    followup_pid = int(evidence["followup_result_pid"])
    assert evidence["for_each_status"] == "failed"
    assert evidence["for_each_error_class"] == "ItemAbortError"
    assert evidence["for_each_items_started"] == ["ok", "ordinary-failure", "abort"]
    assert evidence["crash_status"] == "failed"
    assert evidence["crash_error_class"] == "IsolatedProcessCrashedError"
    assert evidence["sibling_status"] == "succeeded"
    assert evidence["sibling_result_value"] == 42
    assert evidence["followup_status"] == "succeeded"
    assert evidence["followup_result_value"] == 10
    assert crash_child_pid != worker_pid
    assert sibling_pid != worker_pid
    assert sibling_pid != crash_child_pid
    assert followup_pid != worker_pid
    assert evidence["worker_survived_crash"] is True
    assert evidence["crash_child_alive_after"] is False

    conn = demo_database.connection
    schema = demo_database.schema
    for_each_id = UUID(str(evidence["for_each_job_id"]))
    crash_id = UUID(str(evidence["crash_job_id"]))
    sibling_id = UUID(str(evidence["sibling_job_id"]))
    followup_id = UUID(str(evidence["followup_job_id"]))
    rows = await conn.fetch(
        f'SELECT id, status::text AS status, error_class, result FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        [for_each_id, crash_id, sibling_id, followup_id],
    )
    jobs = {row["id"]: row for row in rows}
    assert jobs[for_each_id]["status"] == "failed"
    assert jobs[for_each_id]["error_class"] == "ItemAbortError"
    assert jobs[crash_id]["status"] == "failed"
    assert jobs[crash_id]["error_class"] == "IsolatedProcessCrashedError"
    assert jobs[sibling_id]["status"] == "succeeded"
    assert jobs[followup_id]["status"] == "succeeded"
    sibling_result = _json_object(jobs[sibling_id]["result"])
    followup_result = _json_object(jobs[followup_id]["result"])
    assert sibling_result["pid"] == sibling_pid
    assert sibling_result["value"] == 42
    assert followup_result["pid"] == followup_pid
    assert followup_result["value"] == 10
    await _assert_no_registered_workers(demo_database)


async def test_reload_scenario_rotates_worker_and_client_connections_in_place(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "reload")

    first_role = str(evidence["first_role"])
    second_role = str(evidence["second_role"])
    assert first_role != second_role
    assert first_role.startswith("actor_demo_")
    assert second_role.startswith("actor_demo_")
    assert float(evidence["configured_reload_interval"]) == 3600.0
    assert float(evidence["lease_duration_seconds"]) == 600.0
    assert float(evidence["schedule_interval"]) == 300.0
    assert evidence["schedule_derived"] is True

    worker_baseline = int(evidence["worker_baseline_connections"])
    worker_rotated = int(evidence["worker_rotated_connections"])
    # Three role pools, the notify and leader connections, and the leader's
    # monitor and cron connections must all be open before the reload.
    assert worker_baseline >= 7
    assert worker_rotated == worker_baseline
    assert evidence["worker_roles_before"] == [first_role]
    assert evidence["worker_roles_after"] == [second_role]

    client_baseline = int(evidence["client_baseline_connections"])
    client_rotated = int(evidence["client_rotated_connections"])
    assert client_baseline >= 1
    assert client_rotated == client_baseline
    assert evidence["client_roles_before"] == [first_role]
    assert evidence["client_roles_after"] == [second_role]

    assert evidence["leader_worker_id_before"] == evidence["leader_worker_id_after"]
    assert evidence["leader_elected_at_before"] == evidence["leader_elected_at_after"]
    assert evidence["post_reload_status"] == "succeeded"
    post_job_id = UUID(str(evidence["post_reload_job_id"]))

    conn = demo_database.connection
    schema = demo_database.schema
    post_status = await conn.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
        post_job_id,
    )
    assert post_status == "succeeded"
    remaining_roles = await conn.fetchval(
        "SELECT count(*)::int FROM pg_roles WHERE rolname = ANY($1::text[])",
        [first_role, second_role],
    )
    assert remaining_roles == 0
    remaining_sessions = await conn.fetchval(
        "SELECT count(*)::int FROM pg_stat_activity WHERE usename = ANY($1::text[])",
        [first_role, second_role],
    )
    assert remaining_sessions == 0
    await _assert_no_registered_workers(demo_database)


async def test_reload_scenario_supports_a_maximum_length_schema(
    demo_database: DemoDatabase,
) -> None:
    schema = "actor_patterns_demo_" + "s" * (63 - len("actor_patterns_demo_"))
    long_schema_database = DemoDatabase(
        dsn=demo_database.dsn,
        schema=schema,
        connection=demo_database.connection,
    )
    try:
        evidence = await _run_scenario(long_schema_database, "reload")

        assert evidence["post_reload_status"] == "succeeded"
        assert evidence["worker_roles_after"] == [evidence["second_role"]]
        assert evidence["client_roles_after"] == [evidence["second_role"]]
        await _assert_no_registered_workers(long_schema_database)
    finally:
        try:
            await _clean_up_interrupted_scenario(demo_database.connection, schema)
        finally:
            await drop_schema_bounded(demo_database.dsn, schema)


@pytest.mark.parametrize("wait_for_leader", [False, True], ids=["during-startup", "leader-ready"])
async def test_reload_scenario_cleans_up_roles_and_worker_on_sigterm(
    demo_database: DemoDatabase,
    wait_for_leader: bool,
) -> None:
    proc = await asyncio.create_subprocess_exec(
        *_example_cli_argv("reload"),
        cwd=str(REPO_ROOT),
        env=_cli_env(demo_database),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    try:

        async def _reload_is_active() -> bool:
            role_count = await demo_database.connection.fetchval(
                "SELECT count(*)::int FROM pg_roles WHERE rolname LIKE 'actor_demo_%'"
            )
            worker_count = await demo_database.connection.fetchval(
                f'SELECT count(*)::int FROM "{demo_database.schema}".workers'
            )
            leader_count = await demo_database.connection.fetchval(
                f'SELECT count(*)::int FROM "{demo_database.schema}".maintenance_leader'
            )
            role_sessions = await demo_database.connection.fetchval(
                "SELECT count(*)::int FROM pg_stat_activity WHERE usename LIKE 'actor_demo_%'"
            )
            registered = role_count == 2 and worker_count == 1
            if not wait_for_leader:
                return registered
            return registered and leader_count == 1 and role_sessions >= 8

        await wait_for_condition(
            _reload_is_active,
            description="reload roles and worker to become active",
            timeout=30.0,
        )
        proc.send_signal(signal.SIGTERM)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=40.0)

        remaining_workers = await demo_database.connection.fetchval(
            f'SELECT count(*)::int FROM "{demo_database.schema}".workers'
        )
        remaining_roles = await demo_database.connection.fetchval(
            "SELECT count(*)::int FROM pg_roles WHERE rolname LIKE 'actor_demo_%'"
        )
        remaining_sessions = await demo_database.connection.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity WHERE usename LIKE 'actor_demo_%'"
        )
        observed = {
            "exit_code": proc.returncode,
            "workers": remaining_workers,
            "roles": remaining_roles,
            "role_sessions": remaining_sessions,
        }
        assert observed == {
            "exit_code": 143,
            "workers": 0,
            "roles": 0,
            "role_sessions": 0,
        }, f"stdout:\n{stdout.decode()}\nstderr:\n{stderr.decode()}"
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.communicate()


async def test_cli_all_runs_every_scenario_in_order(
    demo_database: DemoDatabase,
) -> None:
    records = await _run_all_scenarios(demo_database)
    assert [record.get("scenario") for record in records] == [
        "defaults",
        "dlq",
        "events",
        "isolation",
        "reload",
    ]
    await _assert_no_registered_workers(demo_database)


def test_demo_worker_environment_ignores_developer_dotfiles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text(
        "TASKQ_SCHEMA_NAME=dotenv_schema\nTASKQ_MAX_CONCURRENCY=1\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    environment = DemoEnvironment(dsn="postgresql://localhost/taskq", schema="tenant_test")

    env = build_worker_env(
        environment,
        queues=["tenant_fairness"],
        workflows_enabled=False,
        max_concurrency=3,
    )
    for name in list(os.environ):
        if name.startswith(("TASKQ_", "DOTENV_")):
            monkeypatch.delenv(name)
    for name, value in env.items():
        if name.startswith(("TASKQ_", "DOTENV_")):
            monkeypatch.setenv(name, value)

    settings = WorkerSettings.load()

    assert settings.schema_name == "tenant_test"
    assert settings.max_concurrency == 3


def _string_mapping(value: object) -> dict[str, object]:
    assert isinstance(value, dict), f"expected a JSON object, got {value!r}"
    return {str(key): item for key, item in value.items()}


def _partition_digest(tenant: str) -> str:
    return hashlib.sha256(tenant.encode("utf-8")).hexdigest()


async def _assert_tenant_fairness_evidence(
    database: DemoDatabase, evidence: dict[str, Any]
) -> None:
    assert evidence["queue"] == "tenant_fairness"
    assert evidence["max_concurrent_per_key"] == 1
    assert evidence["noisy_first_status"] == "succeeded"
    assert evidence["noisy_second_status"] == "succeeded"
    assert evidence["quiet_status"] == "succeeded"
    assert evidence["noisy_second_started_while_noisy_held"] is False
    assert evidence["quiet_completed_while_noisy_held"] is True
    assert evidence["noisy_second_started_after_release"] is True
    assert evidence["cli_partitions_exit_code"] == 0

    conn = database.connection
    schema = database.schema
    queue_row = await conn.fetchrow(
        f'SELECT mode, max_concurrent_per_key FROM "{schema}".queues WHERE name = $1',
        "tenant_fairness",
    )
    assert queue_row is not None
    assert queue_row["mode"] == "round_robin"
    assert int(queue_row["max_concurrent_per_key"]) == 1

    job_ids = {
        "noisy": [
            UUID(str(evidence["noisy_first_job_id"])),
            UUID(str(evidence["noisy_second_job_id"])),
        ],
        "quiet": [UUID(str(evidence["quiet_job_id"]))],
    }
    all_ids = [job_id for ids in job_ids.values() for job_id in ids]
    rows = await conn.fetch(
        f'SELECT id, status::text AS status, fairness_key FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        all_ids,
    )
    by_id = {row["id"]: row for row in rows}
    assert set(by_id) == set(all_ids)
    assert all(row["status"] == "succeeded" for row in by_id.values())
    for tenant, ids in job_ids.items():
        assert all(by_id[job_id]["fairness_key"] == tenant for job_id in ids)

    partitions = evidence["partitions"]
    assert isinstance(partitions, list)
    observed_partitions = {
        str(partition["partition_digest"]): (
            int(partition["held_slots"]),
            int(partition["occupied_in_cap"]),
            int(partition["max_concurrent_per_key"]),
        )
        for partition in partitions
    }
    assert observed_partitions == {
        _partition_digest("noisy"): (1, 1, 1),
        _partition_digest("quiet"): (1, 1, 1),
    }

    cli_output = str(evidence["cli_partitions_output"])
    assert "no partition of queue" not in cli_output
    for tenant in ("noisy", "quiet"):
        digest_prefix = _partition_digest(tenant)[:12]
        assert cli_output.count(digest_prefix) == 1, cli_output


async def _assert_tenant_cost_evidence(database: DemoDatabase, evidence: dict[str, Any]) -> None:
    assert evidence["rate_base"] == "tenant-api-cost"
    assert evidence["rate_backend"] == "postgres"
    assert float(evidence["capacity"]) == 10.0
    assert evidence["fit_status"] == "succeeded"
    assert evidence["over_capacity_status"] == "failed"
    assert evidence["over_capacity_error_class"] == "RateLimitCostExceededError"
    assert int(evidence["over_capacity_attempt"]) == 1
    assert evidence["remainder_status"] == "succeeded"
    assert evidence["other_tenant_status"] == "succeeded"
    assert sorted(evidence["actor_started_labels"]) == ["fit", "other-tenant", "remainder"]
    error_message = str(evidence["over_capacity_error_message"])
    assert "exceeds capacity" in error_message
    assert "tenant-api-cost:acme" in error_message

    conn = database.connection
    schema = database.schema
    job_ids = {
        "fit": UUID(str(evidence["fit_job_id"])),
        "over-capacity": UUID(str(evidence["over_capacity_job_id"])),
        "remainder": UUID(str(evidence["remainder_job_id"])),
        "other-tenant": UUID(str(evidence["other_tenant_job_id"])),
    }
    rows = await conn.fetch(
        "SELECT id, status::text AS status, error_class, error_message, attempt, result "
        f'FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        list(job_ids.values()),
    )
    by_id = {row["id"]: row for row in rows}
    assert set(by_id) == set(job_ids.values())
    for label in ("fit", "remainder", "other-tenant"):
        row = by_id[job_ids[label]]
        assert row["status"] == "succeeded", f"{label} did not succeed"
        assert int(row["attempt"]) == 1
    over_row = by_id[job_ids["over-capacity"]]
    assert over_row["status"] == "failed"
    assert over_row["error_class"] == "RateLimitCostExceededError"
    assert int(over_row["attempt"]) == 1
    assert over_row["result"] is None
    assert "exceeds capacity" in str(over_row["error_message"])

    bucket_rows = await conn.fetch(
        f'SELECT bucket_name, state FROM "{schema}".rate_limit_buckets '
        "WHERE bucket_name = ANY($1::text[])",
        ["tenant-api-cost:acme", "tenant-api-cost:globex"],
    )
    bucket_states = {str(row["bucket_name"]): _json_object(row["state"]) for row in bucket_rows}
    assert set(bucket_states) == {"tenant-api-cost:acme", "tenant-api-cost:globex"}
    assert float(bucket_states["tenant-api-cost:acme"]["tokens"]) == 0.0
    assert float(bucket_states["tenant-api-cost:globex"]["tokens"]) == 2.0


async def _assert_tenant_workflow_evidence(
    database: DemoDatabase, evidence: dict[str, Any]
) -> None:
    assert evidence["queue"] == "tenants"
    assert evidence["rate_base"] == "tenant-api"
    assert evidence["rate_backend"] == "postgres"
    assert int(evidence["items_per_tenant"]) == 3
    flow_ids = _string_mapping(evidence["flow_ids"])
    assert set(flow_ids) == {"acme", "globex"}
    statuses = _string_mapping(evidence["statuses"])
    assert statuses == {"acme": "succeeded", "globex": "succeeded"}
    results = _string_mapping(evidence["results"])
    for tenant in ("acme", "globex"):
        result = _string_mapping(results[tenant])
        assert result == {"tag": f"{tenant}:2", "seq": 2}

    child_buckets = _string_mapping(evidence["child_bucket_names"])
    for tenant in ("acme", "globex"):
        assert child_buckets[tenant] == [[f"tenant-api:{tenant}"]] * 3
    assert evidence["child_statuses"] == ["succeeded"] * 6

    conn = database.connection
    schema = database.schema
    flow_uuid_by_tenant = {tenant: UUID(str(flow_id)) for tenant, flow_id in flow_ids.items()}
    rows = await conn.fetch(
        "SELECT (metadata->>'flow_id')::uuid AS flow_id, map_index, "
        f"status::text AS status, metadata->'rate_limits' AS rate_limits "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = ANY($1::uuid[]) AND step_key = 'source.item' "
        "ORDER BY map_index",
        list(flow_uuid_by_tenant.values()),
    )
    assert len(rows) == 6
    rows_by_flow: dict[UUID, list[Any]] = {flow_id: [] for flow_id in flow_uuid_by_tenant.values()}
    for row in rows:
        rows_by_flow[row["flow_id"]].append(row)
    for tenant, flow_id in flow_uuid_by_tenant.items():
        tenant_rows = rows_by_flow[flow_id]
        assert [int(row["map_index"]) for row in tenant_rows] == [0, 1, 2]
        assert all(row["status"] == "succeeded" for row in tenant_rows)
        for row in tenant_rows:
            raw_buckets = row["rate_limits"]
            decoded_buckets = (
                json.loads(raw_buckets) if isinstance(raw_buckets, str) else raw_buckets
            )
            assert decoded_buckets == [f"tenant-api:{tenant}"]

    root_rows = await conn.fetch(
        f'SELECT id, status::text AS status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        list(flow_uuid_by_tenant.values()),
    )
    assert {row["id"] for row in root_rows} == set(flow_uuid_by_tenant.values())
    assert all(row["status"] == "succeeded" for row in root_rows)

    bucket_rows = await conn.fetch(
        f'SELECT bucket_name, state FROM "{schema}".rate_limit_buckets '
        "WHERE bucket_name = ANY($1::text[])",
        ["tenant-api:acme", "tenant-api:globex"],
    )
    bucket_states = {str(row["bucket_name"]): _json_object(row["state"]) for row in bucket_rows}
    assert set(bucket_states) == {"tenant-api:acme", "tenant-api:globex"}
    for bucket_state in bucket_states.values():
        assert float(bucket_state["tokens"]) == 0.0


_TENANT_EVIDENCE_CHECKERS: dict[str, Callable[[DemoDatabase, dict[str, Any]], Awaitable[None]]] = {
    "fairness": _assert_tenant_fairness_evidence,
    "cost": _assert_tenant_cost_evidence,
    "workflow": _assert_tenant_workflow_evidence,
}


@pytest.mark.parametrize(
    "scenario",
    ["fairness", "cost", "workflow"],
    ids=["fairness", "cost", "workflow"],
)
async def test_tenant_fairness_demo_scenario_delivers_its_documented_behavior(
    demo_database: DemoDatabase, scenario: str
) -> None:
    evidence = await _run_tenant_scenario(demo_database, scenario)

    await _TENANT_EVIDENCE_CHECKERS[scenario](demo_database, evidence)
    await _assert_no_registered_workers(demo_database)


async def test_tenant_fairness_cli_all_runs_every_scenario_in_order(
    demo_database: DemoDatabase,
) -> None:
    records = await _run_all_tenant_scenarios(demo_database)

    assert [record.get("scenario") for record in records] == [
        "fairness",
        "cost",
        "workflow",
    ]
    await _assert_no_registered_workers(demo_database)


@pytest.mark.parametrize("scenario", ["cost", "workflow"], ids=["cost", "workflow"])
async def test_tenant_fixed_quota_scenario_reruns_in_the_same_schema(
    demo_database: DemoDatabase, scenario: str
) -> None:
    first = await _run_tenant_scenario(demo_database, scenario)
    await _TENANT_EVIDENCE_CHECKERS[scenario](demo_database, first)

    second = await _run_tenant_scenario(demo_database, scenario)

    await _TENANT_EVIDENCE_CHECKERS[scenario](demo_database, second)
    assert second != first
    await _assert_no_registered_workers(demo_database)


@pytest.mark.parametrize("demo", ["actor", "tenant"], ids=["actor", "tenant"])
async def test_demo_worker_cleanup_preserves_other_host_worker_with_same_pid(
    demo_database: DemoDatabase, tmp_path: Path, demo: str
) -> None:
    environment = DemoEnvironment(dsn=demo_database.dsn, schema=demo_database.schema)
    remote_worker_id = UUID(int=0x7E7A47)
    conn = demo_database.connection
    if demo == "actor":
        worker_context = running_actor_worker(
            environment,
            scenario="dlq",
            queues=["actor_dlq_demo"],
            log_path=tmp_path / "worker.log",
        )
    else:
        worker_context = running_tenant_worker(
            environment,
            scenario="cost",
            queues=["tenant_cost"],
            workflows_enabled=False,
            max_concurrency=1,
            log_path=tmp_path / "worker.log",
        )
    try:
        async with worker_context as worker:

            async def _worker_is_registered() -> bool:
                count = await conn.fetchval(
                    f'SELECT count(*)::int FROM "{demo_database.schema}".workers WHERE pid = $1',
                    worker.pid,
                )
                return count == 1

            await wait_for_condition(
                _worker_is_registered,
                description=f"{demo} demo worker to register",
                timeout=10.0,
            )
            registered_at = await conn.fetchval(
                f'SELECT last_seen_at FROM "{demo_database.schema}".workers WHERE pid = $1',
                worker.pid,
            )

            async def _heartbeat_advanced() -> bool:
                last_seen_at = await conn.fetchval(
                    f'SELECT last_seen_at FROM "{demo_database.schema}".workers WHERE pid = $1',
                    worker.pid,
                )
                return last_seen_at > registered_at

            await wait_for_condition(
                _heartbeat_advanced,
                description=f"{demo} demo worker to enter its live loop",
                timeout=10.0,
            )
            await conn.execute(
                f'INSERT INTO "{demo_database.schema}".workers '
                "(id, hostname, pid, queues, worker_label) "
                "VALUES ($1, $2, $3, $4, $5)",
                remote_worker_id,
                "other-host",
                worker.pid,
                [],
                "other-demo",
            )

        remaining = await conn.fetchval(
            f'SELECT count(*)::int FROM "{demo_database.schema}".workers WHERE id = $1',
            remote_worker_id,
        )
        assert remaining == 1
    finally:
        await conn.execute(
            f'DELETE FROM "{demo_database.schema}".workers WHERE id = $1',
            remote_worker_id,
        )


def _process_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def test_fleet_demo_compose_cleanup_runs_when_an_act_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed act still tears down the Compose stack owned by the run."""
    from examples.fleet_demo import run_demo
    from examples.fleet_demo.runtime import FleetEnvironment

    environment = FleetEnvironment(
        pg_dsn="postgresql://example.invalid/taskq",
        redis_url="redis://example.invalid/0",
        schema="taskq",
        uses_compose=True,
    )
    compose_calls: list[list[str]] = []

    async def fail_infrastructure(environment: FleetEnvironment) -> None:
        raise RuntimeError("migration failed")

    async def record_compose(args: list[str], *, budget_seconds: float = 300.0) -> str:
        compose_calls.append(args)
        return ""

    monkeypatch.setattr(run_demo, "act0_infrastructure", fail_infrastructure)
    monkeypatch.setattr(run_demo, "run_compose", record_compose)

    with pytest.raises(RuntimeError, match="migration failed"):
        await run_demo._run_acts(environment, (1,), tmp_path)

    assert compose_calls == [["down", "-v"]]


async def test_fleet_demo_compose_cleanup_finishes_when_caller_is_cancelled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation arriving during Compose teardown finishes down -v before propagating."""
    from examples.fleet_demo import run_demo
    from examples.fleet_demo.runtime import FleetEnvironment

    environment = FleetEnvironment(
        pg_dsn="postgresql://example.invalid/taskq",
        redis_url="redis://example.invalid/0",
        schema="taskq",
        uses_compose=True,
    )
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    cleanup_finished = asyncio.Event()
    compose_calls: list[list[str]] = []

    async def noop_infrastructure(environment: FleetEnvironment) -> None:
        _ = environment

    async def gated_compose(args: list[str], *, budget_seconds: float = 300.0) -> str:
        _ = budget_seconds
        cleanup_started.set()
        await release_cleanup.wait()
        compose_calls.append(args)
        cleanup_finished.set()
        return ""

    monkeypatch.setattr(run_demo, "act0_infrastructure", noop_infrastructure)
    monkeypatch.setattr(run_demo, "run_compose", gated_compose)

    task = asyncio.create_task(run_demo._run_acts(environment, (), tmp_path))
    try:
        await wait_for_condition(
            cleanup_started.is_set,
            description="fleet Compose teardown to start",
            timeout=5.0,
        )
        task.cancel()
        release_cleanup.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert cleanup_finished.is_set()
        assert compose_calls == [["down", "-v"]]
    finally:
        release_cleanup.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


@pytest.mark.redis
async def test_fleet_demo_act_one_enqueues_and_completes_ship_orders(
    demo_database: DemoDatabase,
    clean_redis_url: str,
) -> None:
    from examples.fleet_demo import run_demo

    parsed = run_demo.build_parser().parse_args(["--acts", "1"])
    assert parsed.acts == (1,)

    await _invoke_demo_cli(
        demo_database,
        [sys.executable, "-m", "examples.fleet_demo.run_demo", "--acts", "1"],
        extra_env={"TASKQ_REDIS_URL": clean_redis_url},
    )

    conn = demo_database.connection
    schema = demo_database.schema
    rows = await conn.fetch(
        f'SELECT actor, status::text AS status, result FROM "{schema}".jobs WHERE actor = $1',
        "ship_order",
    )
    assert len(rows) == 3
    assert all(row["status"] == "succeeded" for row in rows)
    results = [_json_object(row["result"]) for row in rows]
    assert {str(result["order_id"]) for result in results} == {
        "ORD-1000",
        "ORD-1001",
        "ORD-1002",
    }
    assert {result["lanes"] for result in results} == {3}
    unrelated_actors = await conn.fetch(
        f'SELECT DISTINCT actor FROM "{schema}".jobs WHERE actor = ANY($1::text[])',
        ["token_metered", "window_metered", "long_haul"],
    )
    assert unrelated_actors == []
    await _assert_no_registered_workers(demo_database)


@pytest.mark.redis
async def test_fleet_demo_workflow_act_resolves_every_review_hold(
    demo_database: DemoDatabase,
    clean_redis_url: str,
) -> None:
    """Act 8 runs on its own worker and resolves both readable documents."""
    await _invoke_demo_cli(
        demo_database,
        [sys.executable, "-m", "examples.fleet_demo.run_demo", "--acts", "8"],
        extra_env={"TASKQ_REDIS_URL": clean_redis_url},
    )

    conn = demo_database.connection
    schema = demo_database.schema
    root = await conn.fetchrow(
        f'SELECT id, status::text AS status FROM "{schema}".jobs '
        "WHERE metadata->>'workflow' = $1 AND step_key = '__flow__'",
        "fleet_doc_ingest",
    )
    assert root is not None
    assert root["status"] == "succeeded"

    signal_rows = await conn.fetch(
        f'SELECT status::text AS status FROM "{schema}".wf_signals '
        "WHERE workflow_id = $1 AND signal_name = $2",
        root["id"],
        "ReviewDecision",
    )
    assert len(signal_rows) == 2
    assert {row["status"] for row in signal_rows} == {"delivered"}

    step_rows = await conn.fetch(
        f'SELECT step_key, status::text AS status FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = ANY($2::text[])",
        root["id"],
        ["screen", "enrich"],
    )
    assert len([row for row in step_rows if row["step_key"] == "screen"]) == 3
    assert len([row for row in step_rows if row["step_key"] == "enrich"]) == 2
    assert all(row["status"] == "succeeded" for row in step_rows)
    await _assert_no_registered_workers(demo_database)


async def test_tenant_fairness_scenario_cleans_up_its_worker_on_sigterm(
    demo_database: DemoDatabase,
) -> None:
    proc = await asyncio.create_subprocess_exec(
        *_tenant_demo_cli_argv("fairness"),
        cwd=str(REPO_ROOT),
        env=_cli_env(demo_database),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    worker_pid: int | None = None
    try:

        async def _gated_job_is_running() -> bool:
            nonlocal worker_pid
            row = await demo_database.connection.fetchrow(
                f'SELECT w.pid FROM "{demo_database.schema}".workers w '
                f'JOIN "{demo_database.schema}".jobs j ON j.locked_by_worker = w.id '
                "WHERE j.actor = $1 AND j.status = 'running'",
                "tenant_fairness_job",
            )
            if row is None:
                return False
            worker_pid = int(row["pid"])
            return True

        await wait_for_condition(
            _gated_job_is_running,
            description="tenant fairness worker to start its gated job",
            timeout=30.0,
        )
        assert worker_pid is not None

        proc.send_signal(signal.SIGTERM)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=40.0)

        remaining_workers = await demo_database.connection.fetchval(
            f'SELECT count(*)::int FROM "{demo_database.schema}".workers'
        )
        observed = {
            "exit_code": proc.returncode,
            "workers": remaining_workers,
            "worker_process_exists": _process_exists(worker_pid),
        }
        assert observed == {
            "exit_code": 143,
            "workers": 0,
            "worker_process_exists": False,
        }, f"stdout:\n{stdout.decode()}\nstderr:\n{stderr.decode()}"
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.communicate()
        if worker_pid is not None and _process_exists(worker_pid):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                if hasattr(os, "killpg"):
                    os.killpg(worker_pid, signal.SIGKILL)
                else:
                    os.kill(worker_pid, signal.SIGKILL)
