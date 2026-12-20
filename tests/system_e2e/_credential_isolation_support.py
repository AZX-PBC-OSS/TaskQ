"""Shared helpers for the credential reload and admission/isolation scenarios.

Owns the per-test PostgreSQL role lifecycle, the credential file the test
publishes for the provider-backed workers, the scenario schema reset, the
worker spawn wrapper, and small observation readers used by both test
modules. Everything here is scenario infrastructure; production code paths
are reached through the real worker bootstrap and providers.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name, generated role names are validated identifiers, and every value is $-bound or PostgreSQL-quoted.

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import secrets
import time
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg

from taskq._ids import new_base62
from taskq.testing.pg import reset_schema
from tests.system_e2e._credential_isolation_app import reset_support_tables
from tests.system_e2e._credential_isolation_provider import (
    CREDENTIAL_FILE_ENV as CREDENTIAL_FILE_ENV,
)
from tests.system_e2e._credential_isolation_provider import (
    PROVIDER_REF,
)
from tests.system_e2e._harness import WorkerProc, reap, scoped_dsn, spawn_joined_worker

WORKER_ENTRY = "tests.system_e2e._credential_isolation_entry"
ADMISSION_WORKER_ENTRY = "tests.system_e2e._credential_isolation_admission_entry"
ISOLATE_WORKER_ENTRY = "tests.system_e2e._credential_isolation_isolate_entry"
CREDENTIAL_PROVIDER_REF = PROVIDER_REF

_TERMINAL_STATUSES = ("succeeded", "failed", "cancelled", "crashed", "abandoned")


def worker_scoped_dsn(pg_dsn: str, schema: str) -> str:
    """The worker DSN scoped to *schema*, with explicit non-TLS for the test server.

    Provider-backed production factories require TLS when no sslmode is
    supplied; the local test PostgreSQL container does not enable SSL, so the
    test worker declares ``sslmode=disable`` explicitly.
    """
    scoped = scoped_dsn(pg_dsn, schema)
    parts = urlsplit(scoped)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.setdefault("sslmode", "disable")
    return urlunsplit(parts._replace(query=urlencode(query, doseq=True)))


async def reset_scenario_schema(conn: asyncpg.Connection, schema: str) -> None:
    """Truncate the migrated schema and recreate the scenario support tables."""
    await reset_schema(conn, schema)
    await reset_support_tables(conn, schema)


async def spawn_scenario_worker(
    conn: asyncpg.Connection,
    pg_dsn: str,
    schema: str,
    tag: str,
    extra_env: dict[str, str],
    *,
    entry: str = WORKER_ENTRY,
    log_sink: str | None = None,
) -> tuple[WorkerProc, str]:
    """Spawn one real joined worker and return it with its workers row id."""
    worker: WorkerProc | None = None
    try:
        worker = await spawn_joined_worker(
            conn,
            pg_dsn,
            schema,
            tag,
            extra_env=extra_env,
            entry=entry,
            log_sink=log_sink,
        )
        worker_id = await conn.fetchval(
            f'SELECT id::text FROM "{schema}".workers WHERE pid = $1', worker.proc.pid
        )
        if worker_id is None:
            raise AssertionError(f"worker {tag} (pid {worker.proc.pid}) has no workers row")
        return worker, str(worker_id)
    except BaseException:
        if worker is not None:
            reap(worker)
        raise


async def wait_until(
    description: str,
    condition: Any,
    *,
    cap_secs: float = 60.0,
) -> Any:
    """Poll *condition* until it returns a truthy value or fail naming the gap."""
    deadline = time.monotonic() + cap_secs
    last: Any = None
    while time.monotonic() < deadline:
        last = condition()
        if hasattr(last, "__await__"):
            last = await last
        if last:
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(f"{description} within {cap_secs}s (last={last!r})")


async def wait_for_job_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    *,
    cap_secs: float = 120.0,
) -> asyncpg.Record:
    """Return the job row once it reaches a terminal status."""
    deadline = time.monotonic() + cap_secs
    row: asyncpg.Record | None = None
    while time.monotonic() < deadline:
        row = await conn.fetchrow(
            f"SELECT id, status::text AS status, attempt, error_class, error_message, result "
            f'FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        if row is not None and str(row["status"]) in _TERMINAL_STATUSES:
            return row
        await asyncio.sleep(0.05)
    current = None if row is None else str(row["status"])
    raise AssertionError(
        f"job {job_id} never reached a terminal status within {cap_secs}s (last status={current!r})"
    )


def parse_job_result(row: asyncpg.Record) -> dict[str, Any]:
    """Decode a job row's JSONB result into a mapping."""
    raw = row["result"]
    if raw is None:
        raise AssertionError(f"job {row['id']} finished without a result")
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(decoded, dict):
        raise AssertionError(f"job {row['id']} result is not an object: {decoded!r}")
    return {str(key): value for key, value in decoded.items()}


def read_log_events(log_path: Path) -> list[dict[str, Any]]:
    """Parse the worker's JSON log stream, tolerating non-JSON process noise."""
    if not log_path.exists():
        return []
    events: list[dict[str, Any]] = []
    with open(log_path, errors="replace") as log_file:
        for line in log_file:
            stripped = line.strip()
            if not stripped.startswith("{"):
                continue
            try:
                document = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if isinstance(document, dict):
                events.append({str(key): value for key, value in document.items()})
    return events


def pid_is_gone(pid: int) -> bool:
    """Whether OS process *pid* no longer exists."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _write_credential_file(path: Path, username: str, password: str) -> None:
    document = json.dumps({"username": username, "password": password})
    pending = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(document)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            pending.unlink()
        raise
    os.chmod(pending, 0o600)
    os.replace(pending, path)


async def _alter_role_password(admin: asyncpg.Connection, role: str, password: str) -> None:
    statement = await admin.fetchval(
        "SELECT format('ALTER ROLE %I PASSWORD %L', $1::text, $2::text)",
        role,
        password,
    )
    await admin.execute(str(statement))


async def _create_role(
    admin: asyncpg.Connection,
    schema: str,
    role: str,
    password: str,
    created: list[str],
) -> None:
    statement = await admin.fetchval(
        "SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER PASSWORD %L', $1::text, $2::text)",
        role,
        password,
    )
    await admin.execute(str(statement))
    created.append(role)
    await admin.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"')
    await admin.execute(
        f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"'
    )
    await admin.execute(f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA "{schema}" TO "{role}"')


async def _terminate_role_sessions(admin: asyncpg.Connection, roles: list[str]) -> None:
    await admin.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE usename = ANY($1::text[]) AND pid <> pg_backend_pid()",
        roles,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        remaining = await admin.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity "
            "WHERE usename = ANY($1::text[]) AND pid <> pg_backend_pid()",
            roles,
        )
        if not remaining:
            return
        await asyncio.sleep(0.05)


async def _drop_roles(admin: asyncpg.Connection, roles: list[str]) -> None:
    await _terminate_role_sessions(admin, roles)
    for role in roles:
        await admin.execute(f'REASSIGN OWNED BY "{role}" TO CURRENT_USER')
        await admin.execute(f'DROP OWNED BY "{role}"')
        await admin.execute(f'DROP ROLE IF EXISTS "{role}"')


@dataclass(slots=True)
class RotatingRoles:
    """Two real per-test PostgreSQL roles and the active credential file."""

    first_role: str
    second_role: str
    first_password: str = field(repr=False)
    second_password: str = field(repr=False)
    credential_file: Path = field(repr=False)
    _admin: asyncpg.Connection = field(repr=False)

    async def rotate_to_second(self) -> None:
        """Publish the second role pair and retire the first role's password."""
        _write_credential_file(self.credential_file, self.second_role, self.second_password)
        await _alter_role_password(self._admin, self.first_role, secrets.token_urlsafe(24))


@contextlib.asynccontextmanager
async def rotating_roles(
    pg_dsn: str, schema: str, tmp_path: Path
) -> AsyncGenerator[RotatingRoles, None]:
    """Provision two unique roles, publish the first credential, and drop both on exit."""
    suffix = new_base62(10).lower()
    first_role = f"tqcred_{suffix}_a"
    second_role = f"tqcred_{suffix}_b"
    first_password = secrets.token_urlsafe(24)
    second_password = secrets.token_urlsafe(24)
    credential_file = tmp_path / f"pg-credential-{suffix}.json"
    admin = await asyncpg.connect(pg_dsn)
    created: list[str] = []
    try:
        await _create_role(admin, schema, first_role, first_password, created)
        await _create_role(admin, schema, second_role, second_password, created)
        _write_credential_file(credential_file, first_role, first_password)
        yield RotatingRoles(
            first_role=first_role,
            second_role=second_role,
            first_password=first_password,
            second_password=second_password,
            credential_file=credential_file,
            _admin=admin,
        )
    finally:
        try:
            await _drop_roles(admin, created)
        finally:
            await admin.close()
