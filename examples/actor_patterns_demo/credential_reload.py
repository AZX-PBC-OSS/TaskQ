"""Live credential rotation with ephemeral PostgreSQL roles and SIGHUP.

The scenario provisions two temporary local PostgreSQL roles with
runtime-generated passwords and publishes their username/password pair in
a private credential file. No credential is committed to the repository.
A real worker is built through ``build_worker_connections`` with a shared
``ReloadSchedule(cap_by_lease=True)`` and the file-backed provider, and a
``TaskQ`` client uses the same provider and schedule.

After the worker is the maintenance leader, the credential file is
rotated to the second role and the first role's password is retired. A
SIGHUP rotates the active worker's pools and its leader, monitor, and cron
connections in place, and ``TaskQ.reload_credentials()`` rotates the
client pool. The scenario proves the new role carries the same connection
counts, leadership is preserved, and queued work still succeeds. Both
roles and every connection are removed on all exit paths.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import secrets
import signal
import tempfile
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import (
    DemoEnvironment,
    close_connection,
    finish_cleanup,
    say,
    wait_for_job_terminal,
    wait_until,
)
from examples.actor_patterns_demo.runtime import running_worker
from taskq import ActorRef, JobContext, TaskQ, actor
from taskq.auth import PgCredential, ReloadSchedule

RELOAD_QUEUE = "actor_reload_demo"
ACTOR_NAME = "demo_reload_job"

#: The schedule ceiling: long enough that no scheduled tick fires during the
#: demonstration, while the granted lease still caps the effective interval.
RELOAD_CEILING_SECONDS = 3600.0

#: The lease duration the provider reports for each issued credential.
LEASE_DURATION_SECONDS = 600.0

#: The environment variable pointing the worker subprocess at the rotating
#: credential file. It is not a ``TASKQ_`` setting, so WorkerSettings ignores it.
CREDENTIAL_FILE_ENV = "ACTOR_PATTERNS_DEMO_CREDENTIAL_FILE"

#: The worker's steady connection count with the demo's settings: dispatcher,
#: heartbeat, and worker pools, the notify and leader connections, and the
#: leader's monitor and cron connections. Every one rotates on SIGHUP.
EXPECTED_WORKER_CONNECTIONS = 7

#: Per-step timeout for session termination and role drops during teardown.
ROLE_CLEANUP_STATEMENT_TIMEOUT_SECONDS = 10.0


class ReloadJobPayload(BaseModel):
    marker: str


class ReloadJobResult(BaseModel):
    marker: str


@actor(name=ACTOR_NAME, queue=RELOAD_QUEUE)
async def reload_job(
    payload: ReloadJobPayload, ctx: JobContext[ReloadJobPayload]
) -> ReloadJobResult:
    _ = ctx
    return ReloadJobResult(marker=payload.marker)


ACTORS: dict[str, ActorRef[Any, Any]] = {ACTOR_NAME: reload_job}


class FileCredentialProvider:
    """Reads the currently published PostgreSQL username and password pair.

    The provider reads a private JSON file on each request, modelling a
    mounted secret whose contents rotate. The path comes from the
    constructor or ``ACTOR_PATTERNS_DEMO_CREDENTIAL_FILE`` in the worker
    process. Errors never include the file contents.
    """

    def __init__(self, path: str | Path | None = None) -> None:
        raw_path = path if path is not None else os.environ.get(CREDENTIAL_FILE_ENV)
        if raw_path is None:
            raise RuntimeError(f"FileCredentialProvider requires a path or {CREDENTIAL_FILE_ENV}")
        self._path = Path(raw_path)

    def _read_document(self) -> dict[str, object]:
        try:
            text = self._path.read_text(encoding="utf-8")
        except OSError as exc:
            raise RuntimeError(
                f"the rotating credential file could not be read ({type(exc).__name__})"
            ) from exc
        try:
            document = json.loads(text)
        except json.JSONDecodeError as exc:
            raise RuntimeError("the rotating credential file is not valid JSON") from exc
        if not isinstance(document, dict):
            raise RuntimeError("the rotating credential file must hold a JSON object")
        return document

    async def get_pg_credential(self) -> PgCredential:
        document = await asyncio.to_thread(self._read_document)
        username = document.get("username")
        password = document.get("password")
        if not isinstance(username, str) or not username:
            raise RuntimeError("the rotating credential file has no username string")
        if not isinstance(password, str) or not password:
            raise RuntimeError("the rotating credential file has no password string")
        return PgCredential(
            username=username,
            password=password,
            lease_duration=LEASE_DURATION_SECONDS,
        )


def build_reload_schedule() -> ReloadSchedule:
    """The lease-capped rebuild schedule shared by every factory in the demo."""
    return ReloadSchedule(configured=RELOAD_CEILING_SECONDS, cap_by_lease=True)


@dataclass(slots=True)
class RotatingRoles:
    """Two temporary roles and the credential file the provider reads."""

    first_role: str
    second_role: str
    second_password: str = field(repr=False)
    credential_file: Path = field(repr=False)
    _admin: asyncpg.Connection = field(repr=False)

    async def rotate_to_second(self) -> None:
        """Publish the second pair and retire the first role's password."""
        _write_credential_file(self.credential_file, self.second_role, self.second_password)
        await _alter_role_password(self._admin, self.first_role, secrets.token_urlsafe(24))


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


async def _format_statement(admin: asyncpg.Connection, template: str, *values: str) -> str:
    placeholders = ", ".join(f"${index}::text" for index in range(1, len(values) + 1))
    statement = await admin.fetchval(f"SELECT format('{template}', {placeholders})", *values)
    if not isinstance(statement, str):
        raise RuntimeError("PostgreSQL format() did not return a statement string")
    return statement


async def _create_role(
    admin: asyncpg.Connection,
    schema: str,
    role: str,
    password: str,
    created: list[str],
) -> None:
    # Record ownership before CREATE ROLE so cancellation right after commit
    # still reconciles the role in teardown.
    created.append(role)
    await admin.execute(
        await _format_statement(
            admin, "CREATE ROLE %I LOGIN NOSUPERUSER PASSWORD %L", role, password
        )
    )
    await admin.execute(
        await _format_statement(admin, "GRANT USAGE ON SCHEMA %I TO %I", schema, role)
    )
    await admin.execute(
        await _format_statement(
            admin,
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA %I TO %I",
            schema,
            role,
        )
    )
    await admin.execute(
        await _format_statement(
            admin,
            "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA %I TO %I",
            schema,
            role,
        )
    )


async def _alter_role_password(admin: asyncpg.Connection, role: str, password: str) -> None:
    await admin.execute(await _format_statement(admin, "ALTER ROLE %I PASSWORD %L", role, password))


async def _terminate_role_sessions(admin: asyncpg.Connection, roles: list[str]) -> None:
    await admin.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE usename = ANY($1::text[]) AND pid <> pg_backend_pid()",
        roles,
    )

    async def _sessions_gone() -> bool:
        remaining = await admin.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity "
            "WHERE usename = ANY($1::text[]) AND pid <> pg_backend_pid()",
            roles,
        )
        return not remaining

    await wait_until(
        "temporary role sessions to terminate",
        _sessions_gone,
        budget_seconds=10.0,
    )


async def _drop_roles(
    admin: asyncpg.Connection,
    roles: list[str],
    *,
    statement_timeout_seconds: float = ROLE_CLEANUP_STATEMENT_TIMEOUT_SECONDS,
) -> None:
    if not roles:
        return
    with contextlib.suppress(Exception):
        # Session termination is best effort; the drops below still run so a
        # lingering backend or session-query failure cannot strand temporary roles.
        async with asyncio.timeout(statement_timeout_seconds):
            await _terminate_role_sessions(admin, roles)
    first_error: Exception | None = None
    for role in roles:
        try:
            async with asyncio.timeout(statement_timeout_seconds):
                with contextlib.suppress(asyncpg.UndefinedObjectError):
                    await admin.execute(
                        await _format_statement(admin, "REASSIGN OWNED BY %I TO CURRENT_USER", role)
                    )
                with contextlib.suppress(asyncpg.UndefinedObjectError):
                    await admin.execute(await _format_statement(admin, "DROP OWNED BY %I", role))
                await admin.execute(await _format_statement(admin, "DROP ROLE IF EXISTS %I", role))
        except Exception as exc:
            if first_error is None:
                first_error = exc
    if first_error is not None:
        raise first_error


@contextlib.asynccontextmanager
async def rotating_roles(
    dsn: str, schema: str, workdir: Path
) -> AsyncGenerator[RotatingRoles, None]:
    """Provision two ephemeral roles and drop them on every exit path."""
    suffix = secrets.token_hex(6)
    first_role = f"actor_demo_{suffix}_a"
    second_role = f"actor_demo_{suffix}_b"
    first_password = secrets.token_urlsafe(24)
    second_password = secrets.token_urlsafe(24)
    credential_file = workdir / f"pg-credential-{suffix}.json"
    admin = await asyncpg.connect(dsn)
    created: list[str] = []
    try:
        await _create_role(admin, schema, first_role, first_password, created)
        await _create_role(admin, schema, second_role, second_password, created)
        _write_credential_file(credential_file, first_role, first_password)
        yield RotatingRoles(
            first_role=first_role,
            second_role=second_role,
            second_password=second_password,
            credential_file=credential_file,
            _admin=admin,
        )
    finally:
        try:
            if created:
                await finish_cleanup(_drop_roles(admin, created))
        finally:
            await close_connection(admin)


def _application_name(schema: str, component: Literal["worker", "client"]) -> str:
    """Return a distinct application name within PostgreSQL's 63-byte display cap."""
    digest = hashlib.sha256(schema.encode("utf-8")).hexdigest()[:16]
    return f"{schema[:32]}_{digest}_{component}"


def _scoped_dsn(dsn: str, *, application_name: str) -> str:
    """Pin a DSN's application name and opt only local endpoints out of TLS.

    Local demo containers commonly have no TLS listener. Remote DSNs keep
    their explicit sslmode or the provider factories add ``sslmode=require``.
    """
    parts = urlsplit(dsn)
    query = parse_qsl(parts.query, keep_blank_values=True)
    if parts.hostname:
        hosts = parts.hostname.split(",")
    else:
        hosts = [host for key, value in query if key == "host" for host in value.split(",")] or [""]
    if all(
        host in {"", "localhost", "127.0.0.1", "::1"} or host.startswith("/") for host in hosts
    ) and not any(key == "sslmode" for key, _value in query):
        query.append(("sslmode", "disable"))
    query = [(key, value) for key, value in query if key != "application_name"]
    query.append(("application_name", application_name))
    return urlunsplit(parts._replace(query=urlencode(query, doseq=True)))


async def _connection_census(conn: asyncpg.Connection, application_name: str) -> dict[str, int]:
    rows = await conn.fetch(
        "SELECT usename::text AS usename, count(*)::int AS n "
        "FROM pg_stat_activity "
        "WHERE datname = current_database() AND application_name = $1 "
        "GROUP BY usename",
        application_name,
    )
    return {str(row["usename"]): int(row["n"]) for row in rows}


@dataclass(frozen=True, slots=True)
class _LeaderState:
    worker_id: str
    elected_at: str
    baseline_connections: int


async def _leader_row(conn: asyncpg.Connection, schema: str) -> asyncpg.Record | None:
    return await conn.fetchrow(
        f'SELECT worker_id::text AS worker_id, elected_at FROM "{schema}".maintenance_leader '  # noqa: S608  # Why: only the validated schema name is interpolated.
        "WHERE singleton = true"
    )


@dataclass(frozen=True, slots=True)
class ReloadEvidence:
    """Observed role rotation, connection counts, leadership, and job outcome."""

    first_role: str
    second_role: str
    configured_reload_interval: float
    lease_duration_seconds: float
    schedule_interval: float
    schedule_derived: bool
    worker_baseline_connections: int
    worker_rotated_connections: int
    worker_roles_before: tuple[str, ...]
    worker_roles_after: tuple[str, ...]
    client_baseline_connections: int
    client_rotated_connections: int
    client_roles_before: tuple[str, ...]
    client_roles_after: tuple[str, ...]
    leader_worker_id_before: str
    leader_worker_id_after: str
    leader_elected_at_before: str
    leader_elected_at_after: str
    post_reload_job_id: str
    post_reload_status: str


async def run_reload(environment: DemoEnvironment) -> ReloadEvidence:
    """Run the credential rotation scenario against *environment*."""
    with tempfile.TemporaryDirectory(prefix="actor-patterns-reload-") as tmp:
        workdir = Path(tmp)
        async with rotating_roles(environment.dsn, environment.schema, workdir) as roles:
            return await _run_reload(environment, roles, workdir)


async def _run_reload(
    environment: DemoEnvironment,
    roles: RotatingRoles,
    workdir: Path,
) -> ReloadEvidence:
    schema = environment.schema
    worker_application = _application_name(schema, "worker")
    client_application = _application_name(schema, "client")
    worker_dsn = _scoped_dsn(environment.dsn, application_name=worker_application)
    client_dsn = _scoped_dsn(environment.dsn, application_name=client_application)
    first_role = roles.first_role
    second_role = roles.second_role

    schedule_probe = build_reload_schedule()
    probe_credential = await FileCredentialProvider(roles.credential_file).get_pg_credential()
    schedule_probe.record(probe_credential)
    schedule_interval = schedule_probe.interval
    if schedule_interval is None:
        raise RuntimeError("the lease-capped reload schedule produced no interval")
    say(
        "A ReloadSchedule(configured=3600, cap_by_lease=True) recorded a "
        f"{LEASE_DURATION_SECONDS:g}s lease and derived a {schedule_interval:g}s cadence."
    )

    conn = await asyncpg.connect(environment.dsn)
    try:
        async with running_worker(
            environment,
            scenario="reload",
            queues=[RELOAD_QUEUE],
            log_path=workdir / "worker.log",
            extra_env={
                "TASKQ_PG_DSN": worker_dsn,
                "TASKQ_MAX_CONCURRENCY": "2",
                "TASKQ_DISPATCHER_POOL_SIZE": "1",
                "TASKQ_HEARTBEAT_POOL_SIZE": "1",
                CREDENTIAL_FILE_ENV: str(roles.credential_file),
            },
        ) as worker:
            worker_pid = worker.pid

            async def _registered_worker_id() -> str | None:
                value = await conn.fetchval(
                    f'SELECT id::text FROM "{schema}".workers WHERE pid = $1',  # noqa: S608  # Why: only the validated schema name is interpolated; the pid is bound.
                    worker_pid,
                )
                return None if value is None else str(value)

            worker_id = await wait_until(
                "the credential worker to register its workers row",
                _registered_worker_id,
                worker=worker,
            )

            async def _worker_leader_ready() -> _LeaderState | None:
                row = await _leader_row(conn, schema)
                if row is None or str(row["worker_id"]) != worker_id:
                    return None
                census = await _connection_census(conn, worker_application)
                if census != {first_role: EXPECTED_WORKER_CONNECTIONS}:
                    return None
                return _LeaderState(
                    worker_id=str(row["worker_id"]),
                    elected_at=str(row["elected_at"]),
                    baseline_connections=census[first_role],
                )

            leader_before = await wait_until(
                "the credential worker to lead with all provider-backed connections open",
                _worker_leader_ready,
                worker=worker,
            )
            say(
                "The worker became maintenance leader with "
                f"{leader_before.baseline_connections} connections under the first role."
            )

            async with TaskQ(
                dsn=client_dsn,
                schema=schema,
                pg_provider=FileCredentialProvider(roles.credential_file),
                enable_redis=False,
                reload_schedule=build_reload_schedule(),
            ) as client:

                async def _client_ready() -> dict[str, int] | None:
                    census = await _connection_census(conn, client_application)
                    return census if census == {first_role: 1} else None

                client_before = await wait_until(
                    "the TaskQ client to open its provider-backed pool",
                    _client_ready,
                )

                await roles.rotate_to_second()
                os.kill(worker_pid, signal.SIGHUP)
                await client.reload_credentials()
                say(
                    "Published the second role, retired the first role's password, sent "
                    "SIGHUP to the worker, and called TaskQ.reload_credentials()."
                )

                async def _worker_rotated() -> dict[str, int] | None:
                    census = await _connection_census(conn, worker_application)
                    if census != {second_role: EXPECTED_WORKER_CONNECTIONS}:
                        return None
                    return census

                worker_after = await wait_until(
                    "the worker to move every connection to the second role",
                    _worker_rotated,
                    worker=worker,
                )
                say(
                    "The worker's pools and leader, monitor, and cron connections rotated "
                    "in place under the second role."
                )

                async def _client_rotated() -> dict[str, int] | None:
                    census = await _connection_census(conn, client_application)
                    return census if census == {second_role: 1} else None

                client_after = await wait_until(
                    "the TaskQ client pool to move to the second role",
                    _client_rotated,
                )
                say("The client's provider-backed pool rotated to the second role.")

                leader_after_row = await _leader_row(conn, schema)
                if leader_after_row is None:
                    raise RuntimeError("the maintenance leader row disappeared across the reload")
                leader_worker_id_after = str(leader_after_row["worker_id"])
                leader_elected_at_after = str(leader_after_row["elected_at"])
                if leader_worker_id_after != leader_before.worker_id:
                    raise RuntimeError("credential rotation changed the maintenance leader")
                if leader_elected_at_after != leader_before.elected_at:
                    raise RuntimeError("credential rotation re-elected the maintenance leader")

                post_handle = await client.enqueue(
                    reload_job, ReloadJobPayload(marker="after-reload")
                )
                post_row = await wait_for_job_terminal(
                    conn,
                    schema,
                    post_handle.job_id,
                    label="post-reload",
                    worker=worker,
                )
                if str(post_row["status"]) != "succeeded":
                    raise RuntimeError(f"the post-reload job finished {post_row['status']!r}")
                say("A job submitted after the rotation succeeded through the new pools.")

                return ReloadEvidence(
                    first_role=first_role,
                    second_role=second_role,
                    configured_reload_interval=RELOAD_CEILING_SECONDS,
                    lease_duration_seconds=LEASE_DURATION_SECONDS,
                    schedule_interval=float(schedule_interval),
                    schedule_derived=schedule_probe.derived,
                    worker_baseline_connections=leader_before.baseline_connections,
                    worker_rotated_connections=worker_after[second_role],
                    worker_roles_before=(first_role,),
                    worker_roles_after=tuple(sorted(worker_after)),
                    client_baseline_connections=client_before[first_role],
                    client_rotated_connections=client_after[second_role],
                    client_roles_before=tuple(sorted(client_before)),
                    client_roles_after=tuple(sorted(client_after)),
                    leader_worker_id_before=leader_before.worker_id,
                    leader_worker_id_after=leader_worker_id_after,
                    leader_elected_at_before=leader_before.elected_at,
                    leader_elected_at_after=leader_elected_at_after,
                    post_reload_job_id=str(post_handle.job_id),
                    post_reload_status=str(post_row["status"]),
                )
    finally:
        await close_connection(conn)
