# ruff: noqa: S608  # Why: every f-string SQL fragment interpolates only fixture-generated identifiers quoted by _q with values $N-bound.
"""End-to-end real-PostgreSQL proofs for the least-privilege TaskQ role baseline.

The module assembles the production role journey on the shared disposable
role container that honours ``TASKQ_TEST_PG_IMAGE`` (PostgreSQL 18 and 19):
multiple non-superuser migration identities sharing a NOLOGIN owner, a real
runtime role using every object class TaskQ ships, live LISTEN/NOTIFY
delivery, worker leadership and sweeps, narrowed exclusion modes, existing
schema adoption from a legacy GRANT ALL role, the full forbidden privilege
matrix, and direct execution of every published operational example under
``examples/database_roles/``.

Every test creates uniquely named roles and schemas and drops them on every
exit path.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import shutil
import subprocess
import sys
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import asyncpg
import pytest
import structlog.testing
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._ids import new_base62, new_uuid
from taskq.actor import actor
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app
from taskq.client import TaskQ
from taskq.constants import queue_control_channel, wake_channel
from taskq.exceptions import QueueRetiringError
from taskq.migrate import Phase, apply_pending, schema_status
from taskq.obs import update_queue_depth_cache, update_reservation_slots_cache
from taskq.roles import RoleBaselineConfig, apply_role_baseline
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.pg import create_worker
from taskq.worker import _leader_sweeps as sweeps_mod
from taskq.worker.deps import open_worker_deps
from taskq.worker.leader import MaintenanceLeader

pytestmark = pytest.mark.integration

_CLI_RUNNER = CliRunner()
_ROLE_PASSWORD = "tplrole"
_E2E_QUEUE = "roles_e2e_queue"
_EXAMPLES_DIR = Path(__file__).resolve().parents[1] / "examples" / "database_roles"
_TABLE_PRIVILEGES = (
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
    "MAINTAIN",
)
_SEQUENCE_PRIVILEGES = ("USAGE", "SELECT", "UPDATE")
_FORBIDDEN_TABLE_PRIVILEGES = ("TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN")
_NON_SELECT_PRIVILEGES = (
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
    "MAINTAIN",
)
_LEADER_FUNCTIONS = (
    "notify_job_insert",
    "notify_queue_control",
    "guard_jobs_queue_not_retiring",
    "fence_not_draining_parked",
)
_POST_FUNCTIONS = (
    *_LEADER_FUNCTIONS,
    "sync_queue_assignment_fence",
    "sync_queue_assignment_fence_insert",
    "sync_queue_assignment_fence_delete",
)


class _Payload(BaseModel):
    value: int = 0


@actor(name="roles_e2e_actor", queue=_E2E_QUEUE)
async def _roles_e2e_actor(payload: _Payload) -> None:
    _ = payload


@pytest.fixture(autouse=True)
def _clean_role_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate each test from ambient TaskQ settings and dotenv files."""
    for name in list(os.environ):
        if name.startswith("TASKQ_") or name == "DOTENV_DIR":
            monkeypatch.delenv(name, raising=False)


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _dsn_for_role(base_dsn: str, role: str, password: str) -> str:
    parts = urlsplit(base_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    userinfo = f"{quote(role, safe='')}:{quote(password, safe='')}"
    return urlunsplit(
        (parts.scheme, f"{userinfo}@{host_and_port}", parts.path, parts.query, parts.fragment)
    )


def _taskq_bin() -> Path:
    candidate = Path(sys.executable).parent / "taskq"
    if candidate.is_file():
        return candidate
    found = shutil.which("taskq")
    if found is not None:
        return Path(found)
    raise AssertionError("taskq console script not found next to the active Python interpreter")


def _base_child_env(workdir: Path) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
    env.pop("DOTENV_DIR", None)
    env["DOTENV_DIR"] = str(workdir)
    venv_bin = str(Path(sys.executable).parent)
    existing_path = env.get("PATH") or ""
    env["PATH"] = f"{venv_bin}{os.pathsep}{existing_path}" if existing_path else venv_bin
    return env


async def _run_process(
    argv: Sequence[str],
    *,
    env: dict[str, str],
    input_text: str | None = None,
    budget: float = 120.0,
) -> subprocess.CompletedProcess[str]:
    return await asyncio.to_thread(
        subprocess.run,
        list(argv),
        env=env,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=budget,
        check=False,
    )


@dataclass
class _RoleEnvironment:
    admin: asyncpg.Connection
    admin_dsn: str
    container: Any
    workdir: Path
    schema: str
    owner_role: str
    migration_role: str
    second_migration_role: str | None
    runtime_role: str
    schemas: list[str] = field(default_factory=list)
    roles: list[str] = field(default_factory=list)
    password: str = _ROLE_PASSWORD

    def dsn_for(self, role: str) -> str:
        return _dsn_for_role(self.admin_dsn, role, self.password)

    def child_env(
        self,
        *,
        path_prefix: Path | None = None,
        **overrides: str,
    ) -> dict[str, str]:
        env = _base_child_env(self.workdir)
        if path_prefix is not None:
            env["PATH"] = f"{path_prefix}{os.pathsep}{env['PATH']}"
        env.update(overrides)
        return env

    def config(
        self,
        *,
        exclude_workflows: bool = False,
        exclude_leader: bool = False,
    ) -> RoleBaselineConfig:
        migrations: tuple[str, ...] = (
            (self.migration_role,)
            if self.second_migration_role is None
            else (self.migration_role, self.second_migration_role)
        )
        return RoleBaselineConfig(
            schema=self.schema,
            owner_role=self.owner_role,
            migration_roles=migrations,
            runtime_roles=(self.runtime_role,),
            exclude_workflows=exclude_workflows,
            exclude_leader=exclude_leader,
        )


async def _drop_schemas_and_roles(
    admin: asyncpg.Connection,
    schemas: Sequence[str],
    roles: Sequence[str],
) -> None:
    errors: list[Exception] = []
    for schema in schemas:
        try:
            statement = await admin.fetchval(
                "SELECT pg_catalog.format('DROP SCHEMA IF EXISTS %I CASCADE', $1::text)",
                schema,
            )
            await admin.execute(str(statement))
        except Exception as exc:
            errors.append(exc)
    for role in reversed(roles):
        try:
            exists = await admin.fetchval(
                "SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1",
                role,
            )
            if exists is None:
                continue
            drop_owned = await admin.fetchval(
                "SELECT pg_catalog.format('DROP OWNED BY %I', $1::text)",
                role,
            )
            await admin.execute(str(drop_owned))
            drop_role = await admin.fetchval(
                "SELECT pg_catalog.format('DROP ROLE %I', $1::text)",
                role,
            )
            await admin.execute(str(drop_role))
        except Exception as exc:
            errors.append(exc)
    if len(errors) == 1:
        raise errors[0]
    if errors:
        raise ExceptionGroup("role test cleanup failed", errors)


@asynccontextmanager
async def _role_environment(
    admin_dsn: str,
    container: Any,
    workdir: Path,
    *,
    with_second_migration: bool = False,
    create_roles: bool = True,
    grant_create_database: bool = True,
    preinstall_btree_gist: bool = True,
) -> AsyncGenerator[_RoleEnvironment, None]:
    admin = await asyncpg.connect(admin_dsn)
    suffix = new_base62(10).lower()
    schema = f"tq_e2e_{suffix}"
    owner = f"tq-e2e-owner-{suffix}"
    migration = f"Svc.E2E-Migrate@corp-{suffix}"
    second_migration = f"Svc.E2E-Second@corp-{suffix}" if with_second_migration else None
    runtime = f"Runtime.E2E@corp-{suffix}"
    migrations = [migration]
    if second_migration is not None:
        migrations.append(second_migration)
    roles = [owner, *migrations, runtime]
    env = _RoleEnvironment(
        admin=admin,
        admin_dsn=admin_dsn,
        container=container,
        workdir=workdir,
        schema=schema,
        owner_role=owner,
        migration_role=migration,
        second_migration_role=second_migration,
        runtime_role=runtime,
        schemas=[schema],
        roles=roles,
    )
    try:
        if create_roles:
            owner_stmt = await admin.fetchval(
                "SELECT pg_catalog.format('CREATE ROLE %I NOLOGIN', $1::text)",
                owner,
            )
            await admin.execute(str(owner_stmt))
            for role in (*migrations, runtime):
                role_stmt = await admin.fetchval(
                    "SELECT pg_catalog.format("
                    "'CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                    role,
                    _ROLE_PASSWORD,
                )
                await admin.execute(str(role_stmt))
        if grant_create_database:
            for role in migrations:
                create_stmt = await admin.fetchval(
                    "SELECT pg_catalog.format("
                    "'GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
                    role,
                )
                await admin.execute(str(create_stmt))
        if preinstall_btree_gist:
            # Keep the trusted extension owned by the administrator so test
            # role teardown never owns or drops database-wide extension objects.
            await admin.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
        yield env
    finally:
        try:
            await _drop_schemas_and_roles(admin, env.schemas, env.roles)
        finally:
            await admin.close()


def _baseline_cli_args(
    command: str,
    config: RoleBaselineConfig,
    *,
    extra: Sequence[str] = (),
) -> list[str]:
    args = [
        command,
        "--schema",
        config.schema,
        "--owner-role",
        config.owner_role,
    ]
    for role in config.migration_roles:
        args.extend(("--migration-role", role))
    for role in config.runtime_roles:
        args.extend(("--runtime-role", role))
    if config.exclude_workflows:
        args.append("--exclude-workflows")
    if config.exclude_leader:
        args.append("--exclude-leader")
    args.extend(extra)
    return args


async def _run_taskq(
    env: _RoleEnvironment,
    args: Sequence[str],
    *,
    env_overrides: dict[str, str] | None = None,
    budget: float = 120.0,
) -> subprocess.CompletedProcess[str]:
    return await _run_process(
        [str(_taskq_bin()), *args],
        env=env.child_env(**(env_overrides or {})),
        budget=budget,
    )


@dataclass(frozen=True, slots=True)
class _CliResult:
    returncode: int
    stdout: str
    stderr: str


async def _run_roles(
    env: _RoleEnvironment,
    config: RoleBaselineConfig,
    command: str,
    *,
    extra: Sequence[str] = (),
) -> _CliResult:
    args = ["roles", *_baseline_cli_args(command, config, extra=extra)]
    cli_env = {
        "TASKQ_PG_DSN_DIRECT": env.admin_dsn,
        "DOTENV_DIR": str(env.workdir),
    }

    def _invoke() -> _CliResult:
        result = _CLI_RUNNER.invoke(app, args, env=cli_env)
        return _CliResult(
            returncode=result.exit_code,
            stdout=result.stdout,
            stderr=result.stderr,
        )

    return await asyncio.to_thread(_invoke)


async def _run_bash_example(
    env: _RoleEnvironment,
    script_name: str,
    *,
    env_overrides: dict[str, str],
    path_prefix: Path | None = None,
    budget: float = 180.0,
) -> subprocess.CompletedProcess[str]:
    script = _EXAMPLES_DIR / script_name
    return await _run_process(
        ["/bin/bash", str(script)],
        env=env.child_env(path_prefix=path_prefix, **env_overrides),
        budget=budget,
    )


async def _run_container_psql(
    env: _RoleEnvironment,
    sql_text: str,
    *,
    variables: dict[str, str] | None = None,
    budget: float = 120.0,
) -> subprocess.CompletedProcess[str]:
    docker = shutil.which("docker")
    assert docker is not None
    container_id = env.container.get_container_id()
    args = [docker, "exec", "-i"]
    for key, value in (variables or {}).items():
        args.extend(("-e", f"{key}={value}"))
    args.extend(
        (
            container_id,
            "psql",
            "-U",
            "taskq",
            "-d",
            "taskq",
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
        )
    )
    return await _run_process(
        args,
        env=env.child_env(),
        input_text=sql_text,
        budget=budget,
    )


async def _apply_pending_as(
    env: _RoleEnvironment,
    role: str,
    *,
    phase: Phase | None = None,
    schema: str | None = None,
) -> None:
    conn = await asyncpg.connect(env.dsn_for(role))
    try:
        await apply_pending(conn, schema=env.schema if schema is None else schema, phase=phase)
    finally:
        await conn.close()


async def _table_privileges(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
    relation: str,
) -> dict[str, bool]:
    object_name = f"{_q(schema)}.{_q(relation)}"
    rows = await conn.fetch(
        "SELECT p AS privilege, pg_catalog.has_table_privilege($1::text, $2::text, p) AS allowed "
        "FROM unnest($3::text[]) AS privileges(p)",
        role,
        object_name,
        list(_TABLE_PRIVILEGES),
    )
    return {str(row["privilege"]): bool(row["allowed"]) for row in rows}


async def _sequence_privileges(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
    sequence: str,
) -> dict[str, bool]:
    object_name = f"{_q(schema)}.{_q(sequence)}"
    rows = await conn.fetch(
        "SELECT p AS privilege, pg_catalog.has_sequence_privilege($1::text, $2::text, p) "
        "AS allowed FROM unnest($3::text[]) AS privileges(p)",
        role,
        object_name,
        list(_SEQUENCE_PRIVILEGES),
    )
    return {str(row["privilege"]): bool(row["allowed"]) for row in rows}


async def _schema_privileges(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
) -> dict[str, bool]:
    rows = await conn.fetch(
        "SELECT p AS privilege, pg_catalog.has_schema_privilege($1::text, $2::text, p) AS allowed "
        "FROM unnest($3::text[]) AS privileges(p)",
        role,
        schema,
        ["USAGE", "CREATE"],
    )
    return {str(row["privilege"]): bool(row["allowed"]) for row in rows}


async def _function_execute_privileges(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
) -> dict[str, bool]:
    rows = await conn.fetch(
        """
        SELECT p.proname AS name,
               pg_catalog.bool_and(
                   pg_catalog.has_function_privilege($1::text, p.oid, 'EXECUTE')
               ) AS allowed
          FROM pg_catalog.pg_proc AS p
          JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
         WHERE n.nspname = $2
         GROUP BY p.proname
        """,
        role,
        schema,
    )
    return {str(row["name"]): bool(row["allowed"]) for row in rows}


async def _type_usage_privilege(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
    type_name: str,
) -> bool:
    return bool(
        await conn.fetchval(
            """
            SELECT pg_catalog.has_type_privilege($1::text, t.oid, 'USAGE')
              FROM pg_catalog.pg_type AS t
              JOIN pg_catalog.pg_namespace AS n ON n.oid = t.typnamespace
             WHERE n.nspname = $2 AND t.typname = $3
            """,
            role,
            schema,
            type_name,
        )
    )


async def _relation_owner(conn: asyncpg.Connection, schema: str, relation: str) -> str:
    return str(
        await conn.fetchval(
            """
            SELECT pg_catalog.pg_get_userbyid(c.relowner)
              FROM pg_catalog.pg_class AS c
              JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = $2
            """,
            schema,
            relation,
        )
    )


async def _schema_owner(conn: asyncpg.Connection, schema: str) -> str:
    return str(
        await conn.fetchval(
            "SELECT pg_catalog.pg_get_userbyid(nspowner) "
            "FROM pg_catalog.pg_namespace WHERE nspname = $1",
            schema,
        )
    )


async def _revoke_public_function_and_type_privileges(
    admin: asyncpg.Connection,
    schema: str,
) -> None:
    q = _q(schema)
    await admin.execute(f"REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA {q} FROM PUBLIC")
    rows = await admin.fetch(
        """
        SELECT t.typname AS name
          FROM pg_catalog.pg_type AS t
          JOIN pg_catalog.pg_namespace AS n ON n.oid = t.typnamespace
         WHERE n.nspname = $1
           AND (
               t.typtype IN ('e', 'r', 'd')
               OR (
                   t.typtype = 'c'
                   AND EXISTS (
                       SELECT 1
                         FROM pg_catalog.pg_class AS c
                        WHERE c.oid = t.typrelid
                          AND c.relkind = 'c'
                   )
               )
           )
        """,
        schema,
    )
    for row in rows:
        await admin.execute(f"REVOKE USAGE ON TYPE {q}.{_q(str(row['name']))} FROM PUBLIC")


async def _wait_for_notification(
    event: asyncio.Event, *, channel: str, budget: float = 5.0
) -> None:
    try:
        await asyncio.wait_for(event.wait(), timeout=budget)
    except TimeoutError as exc:
        raise AssertionError(
            f"runtime role received no {channel} notification within {budget}s"
        ) from exc


@dataclass(slots=True)
class _NotificationProbe:
    wake_event: asyncio.Event = field(default_factory=asyncio.Event)
    wake_payloads: list[str] = field(default_factory=list)
    queue_event: asyncio.Event = field(default_factory=asyncio.Event)
    queue_payloads: list[str] = field(default_factory=list)

    async def attach(self, conn: asyncpg.Connection, schema: str) -> None:
        def _on_wake(_conn: asyncpg.Connection, _pid: int, _channel: str, payload: str) -> None:
            self.wake_payloads.append(payload)
            self.wake_event.set()

        def _on_queue_control(
            _conn: asyncpg.Connection, _pid: int, _channel: str, payload: str
        ) -> None:
            self.queue_payloads.append(payload)
            self.queue_event.set()

        await conn.add_listener(wake_channel(schema), _on_wake)
        await conn.add_listener(queue_control_channel(schema), _on_queue_control)

    def reset_wake(self) -> None:
        self.wake_event.clear()
        self.wake_payloads.clear()

    def reset_queue(self) -> None:
        self.queue_event.clear()
        self.queue_payloads.clear()


async def _exercise_runtime_role_object_classes(
    env: _RoleEnvironment,
    *,
    queue: str,
    actor_name: str,
) -> None:
    """Prove the least-privilege runtime role uses every TaskQ object class."""
    q = _q(env.schema)
    runtime_dsn = env.dsn_for(env.runtime_role)
    runtime_conn = await asyncpg.connect(runtime_dsn)
    try:
        assert await _schema_privileges(runtime_conn, env.runtime_role, env.schema) == {
            "USAGE": True,
            "CREATE": False,
        }
        jobs_privileges = await _table_privileges(
            runtime_conn, env.runtime_role, env.schema, "jobs"
        )
        for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE"):
            assert jobs_privileges[privilege] is True, privilege
        for privilege in _FORBIDDEN_TABLE_PRIVILEGES:
            assert jobs_privileges[privilege] is False, privilege
        migrations_privileges = await _table_privileges(
            runtime_conn, env.runtime_role, env.schema, "schema_migrations"
        )
        assert migrations_privileges["SELECT"] is True
        for privilege in _NON_SELECT_PRIVILEGES:
            assert migrations_privileges[privilege] is False, privilege
        sequence_privileges = await _sequence_privileges(
            runtime_conn, env.runtime_role, env.schema, "job_events_id_seq"
        )
        assert sequence_privileges == {"USAGE": True, "SELECT": True, "UPDATE": False}
        function_privileges = await _function_execute_privileges(
            runtime_conn, env.runtime_role, env.schema
        )
        for name in _LEADER_FUNCTIONS:
            assert function_privileges.get(name) is True, name
        assert (
            await _type_usage_privilege(runtime_conn, env.runtime_role, env.schema, "job_status")
            is True
        )

        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await runtime_conn.execute(f"CREATE TABLE {q}.runtime_cannot_create (id int)")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await runtime_conn.execute(f"TRUNCATE TABLE {q}.jobs")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await runtime_conn.execute(
                f"INSERT INTO {q}.schema_migrations (version, checksum) VALUES ($1, $2)",
                "runtime-forbidden",
                "runtime-forbidden",
            )

        status = await schema_status(runtime_conn, schema=env.schema)
        assert status.is_ready is True
        assert status.applied
        assert status.pending_pre == ()

        listener_conn = await asyncpg.connect(runtime_dsn)
        try:
            probe = _NotificationProbe()
            await probe.attach(listener_conn, env.schema)

            probe.reset_queue()
            await runtime_conn.execute(
                f"INSERT INTO {q}.queues (name, mode) VALUES ($1, $2) "
                "ON CONFLICT (name) DO UPDATE SET updated_at = now()",
                queue,
                "strict_fifo",
            )
            await _wait_for_notification(
                probe.queue_event,
                channel=queue_control_channel(env.schema),
            )
            assert queue in probe.queue_payloads

            await runtime_conn.execute(
                f"INSERT INTO {q}.actor_config (actor, queue) VALUES ($1, $2) "
                "ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue, updated_at = now()",
                actor_name,
                queue,
            )

            probe.reset_wake()
            async with TaskQ(dsn=runtime_dsn, schema=env.schema, enable_redis=False) as tq:
                handle = await tq.enqueue(
                    _roles_e2e_actor,
                    _Payload(value=7),
                    allow_unregistered=True,
                )
                job_id = handle.job_id
            await _wait_for_notification(
                probe.wake_event,
                channel=wake_channel(env.schema),
            )
            assert queue in probe.wake_payloads
        finally:
            await listener_conn.close()

        settings = _worker_settings(
            runtime_dsn,
            env.schema,
            workflows_enabled=True,
            leader_enabled=False,
        )
        async with open_worker_deps(settings) as deps:
            backend = PostgresBackend(
                deps,
                SystemClock(),
                timedelta(0),
                timedelta(0),
            )
            worker_id = new_uuid()
            await create_worker(runtime_conn, env.schema, worker_id, queues=[queue])
            claimed = await backend.dispatch_batch(
                worker_id,
                [queue],
                1,
                timedelta(seconds=60),
            )
            assert len(claimed) == 1
            assert claimed[0].id == job_id
            completed = await backend.mark_succeeded(
                claimed[0].id,
                worker_id,
                {"ok": True},
                attempt=claimed[0].attempt,
                claim_epoch=claimed[0].claim_epoch,
            )
            assert completed is not None
            assert completed.status == "succeeded"

            await runtime_conn.execute(
                f"UPDATE {q}.queues SET retiring_at = now(), updated_at = now() WHERE name = $1",
                queue,
            )
            with pytest.raises(QueueRetiringError):
                await backend.enqueue(make_enqueue_args(actor=actor_name, queue=queue))
            await runtime_conn.execute(
                f"UPDATE {q}.queues SET retiring_at = NULL, updated_at = now() WHERE name = $1",
                queue,
            )

        event_id = await runtime_conn.fetchval(
            f"INSERT INTO {q}.job_events (job_id, kind) VALUES ($1, $2) RETURNING id",
            job_id,
            "state_change",
        )
        assert isinstance(event_id, int) and event_id > 0
        audit_id = await runtime_conn.fetchval(
            f"INSERT INTO {q}.admin_audit "
            "(principal_subject, action, target_type, target_id) "
            "VALUES ($1, $2, $3, $4) RETURNING id",
            "runtime-e2e",
            "roles.e2e",
            "job",
            str(job_id),
        )
        assert isinstance(audit_id, int) and audit_id > 0
        stream_seq = await runtime_conn.fetchval(
            f"INSERT INTO {q}.wf_node_stream (node_id, flow_id, class, kind) "
            "VALUES ($1, $2, $3, $4) RETURNING seq",
            new_uuid(),
            new_uuid(),
            "user",
            "progress",
        )
        assert isinstance(stream_seq, int) and stream_seq > 0
        fenced = await runtime_conn.fetchval(
            f"SELECT {q}.fence_not_draining_parked($1, $2)",
            new_uuid(),
            new_uuid(),
        )
        assert fenced == 0
        status_text = await runtime_conn.fetchval(f"SELECT 'pending'::{q}.job_status::text")
        assert status_text == "pending"
    finally:
        await runtime_conn.close()


async def _exercise_post_migration_runtime_role(
    env: _RoleEnvironment,
    *,
    queue: str,
    actor_name: str,
) -> None:
    """Exercise the post-phase objects before normalization: default ACLs cover them."""
    q = _q(env.schema)
    runtime_dsn = env.dsn_for(env.runtime_role)
    runtime_conn = await asyncpg.connect(runtime_dsn)
    try:
        view_privileges = await _table_privileges(
            runtime_conn, env.runtime_role, env.schema, "runtime_jobs_view"
        )
        assert view_privileges["SELECT"] is True
        # The class-wide ON TABLES default ACL temporarily grants writes too;
        # verify fails closed until apply normalizes the view to SELECT-only.
        for privilege in ("INSERT", "UPDATE", "DELETE"):
            assert view_privileges[privilege] is True, privilege
        row_count = await runtime_conn.fetchval(f"SELECT count(*) FROM {q}.runtime_jobs_view")
        assert isinstance(row_count, int)

        mover = "roles_e2e_mover"
        moved_queue = f"{queue}_moved"
        await runtime_conn.execute(
            f"INSERT INTO {q}.actor_config (actor, queue) VALUES ($1, $2) "
            "ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue, updated_at = now()",
            mover,
            queue,
        )
        assert (
            await runtime_conn.fetchval(
                f"SELECT count(*) FROM {q}.actor_assignment_fences WHERE actor = $1 AND queue = $2",
                mover,
                queue,
            )
            == 1
        )
        assert (
            await runtime_conn.fetchval(
                f"SELECT count(*) FROM {q}.queue_assignment_fences WHERE queue = $1",
                queue,
            )
            >= 1
        )
        await runtime_conn.execute(
            f"UPDATE {q}.actor_config SET queue = $1, updated_at = now() WHERE actor = $2",
            moved_queue,
            mover,
        )
        assert (
            await runtime_conn.fetchval(
                f"SELECT count(*) FROM {q}.actor_assignment_fences WHERE actor = $1 AND queue = $2",
                mover,
                moved_queue,
            )
            == 1
        )
        assert (
            await runtime_conn.fetchval(
                f"SELECT count(*) FROM {q}.actor_assignment_fences WHERE actor = $1 AND queue = $2",
                mover,
                queue,
            )
            == 0
        )
        assert (
            await runtime_conn.fetchval(
                f"SELECT count(*) FROM {q}.queue_assignment_fences WHERE queue = $1",
                moved_queue,
            )
            == 1
        )

        function_privileges = await _function_execute_privileges(
            runtime_conn, env.runtime_role, env.schema
        )
        for name in _POST_FUNCTIONS:
            assert function_privileges.get(name) is True, name

        listener_conn = await asyncpg.connect(runtime_dsn)
        try:
            probe = _NotificationProbe()
            await probe.attach(listener_conn, env.schema)
            probe.reset_queue()
            await runtime_conn.execute(
                f"UPDATE {q}.queues SET paused_at = now(), updated_at = now() WHERE name = $1",
                queue,
            )
            await _wait_for_notification(
                probe.queue_event,
                channel=queue_control_channel(env.schema),
            )
            assert queue in probe.queue_payloads
            await runtime_conn.execute(
                f"UPDATE {q}.queues SET paused_at = NULL, updated_at = now() WHERE name = $1",
                queue,
            )

            probe.reset_wake()
            async with TaskQ(dsn=runtime_dsn, schema=env.schema, enable_redis=False) as tq:
                handle = await tq.enqueue(
                    _roles_e2e_actor,
                    _Payload(value=9),
                    allow_unregistered=True,
                )
                assert handle.job_id is not None
            await _wait_for_notification(
                probe.wake_event,
                channel=wake_channel(env.schema),
            )
            assert queue in probe.wake_payloads
        finally:
            await listener_conn.close()
    finally:
        await runtime_conn.close()


def _worker_settings(
    runtime_dsn: str,
    schema: str,
    *,
    workflows_enabled: bool,
    leader_enabled: bool,
) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": runtime_dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_WORKFLOWS_ENABLED": "true" if workflows_enabled else "false",
            "TASKQ_LEADER_ENABLED": "true" if leader_enabled else "false",
            "TASKQ_HEARTBEAT_INTERVAL": "0.5",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.2",
            "TASKQ_LOCK_LEASE": "60.0",
            "TASKQ_LEADER_LEASE": "10.0",
            "TASKQ_SWEEP_INTERVAL": "1.0",
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
            "TASKQ_STRANDED_JOBS_INTERVAL": "60.0",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "2.0",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "1.0",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",
            "TASKQ_MAX_HEARTBEAT_FAILURES": "3",
        }
    )


async def _prepare_migrated_baseline(
    env: _RoleEnvironment,
    config: RoleBaselineConfig,
) -> None:
    await _apply_pending_as(env, env.migration_role)
    applied = await _run_roles(env, config, "apply")
    assert applied.returncode == 0, applied.stdout + applied.stderr
    verified = await _run_roles(env, config, "verify")
    assert verified.returncode == 0, verified.stdout + verified.stderr


async def _assert_leader_elects_sweeps_and_resigns(
    env: _RoleEnvironment,
    *,
    workflows_enabled: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue_depth_passes = 0
    reservation_slot_passes = 0

    def _track_queue_depth(data: dict[str, int]) -> None:
        nonlocal queue_depth_passes
        queue_depth_passes += 1
        update_queue_depth_cache(data)

    def _track_reservation_slots(data: dict[str, int]) -> None:
        nonlocal reservation_slot_passes
        reservation_slot_passes += 1
        update_reservation_slots_cache(data)

    monkeypatch.setattr(sweeps_mod, "update_queue_depth_cache", _track_queue_depth)
    monkeypatch.setattr(sweeps_mod, "update_reservation_slots_cache", _track_reservation_slots)

    runtime_dsn = env.dsn_for(env.runtime_role)
    settings = _worker_settings(
        runtime_dsn,
        env.schema,
        workflows_enabled=workflows_enabled,
        leader_enabled=True,
    )
    worker_id = new_uuid()
    await create_worker(env.admin, env.schema, worker_id)

    with structlog.testing.capture_logs() as captured:
        async with open_worker_deps(settings) as deps:
            backend = PostgresBackend(
                deps,
                SystemClock(),
                timedelta(0),
                timedelta(0),
            )
            leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
            shutdown = asyncio.Event()
            task = asyncio.create_task(leader.run(shutdown))
            try:
                await wait_for_condition(
                    lambda: deps.is_leader.is_set(),
                    description="least-privilege worker must acquire leadership",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: (
                        any(
                            entry.get("event") == "cleanup_stale_workers_tick" for entry in captured
                        )
                        and queue_depth_passes >= 1
                        and reservation_slot_passes >= 1
                        and "leader.backlog_detection" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]  # Why: the shared liveness tick table is the observable the leader loops publish.
                    ),
                    description="core sweeps and samplers must complete while leading",
                    timeout=10.0,
                )
            finally:
                shutdown.set()
                await asyncio.wait_for(task, timeout=10.0)

    privilege_errors = [
        entry
        for entry in captured
        if "InsufficientPrivilegeError" in str(entry.get("error", ""))
        or "permission denied" in str(entry.get("error", "")).lower()
    ]
    assert privilege_errors == [], f"unexpected privilege errors: {privilege_errors!r}"
    failed_samplers = [
        entry
        for entry in captured
        if str(entry.get("event", "")).endswith("-sampling-failed")
        or (
            str(entry.get("event", "")).startswith("sweep-")
            and str(entry.get("event", "")).endswith("-failed")
        )
    ]
    assert failed_samplers == [], f"unexpected sweep/sampler failures: {failed_samplers!r}"
    remaining_row = await env.admin.fetchrow(
        f"SELECT worker_id FROM {_q(env.schema)}.maintenance_leader WHERE worker_id = $1",
        worker_id,
    )
    assert remaining_row is None, "leader must resign cleanly on shutdown"


# ── Multi-identity fresh and post-phase lifecycle ────────────────────────


async def test_multi_identity_pre_and_post_migration_keeps_runtime_role_least_privilege(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
) -> None:
    async with _role_environment(
        role_admin_dsn,
        role_container,
        tmp_path,
        with_second_migration=True,
    ) as env:
        config = env.config()
        assert config.migration_roles == (
            env.migration_role,
            env.second_migration_role,
        )

        await _apply_pending_as(env, env.migration_role, phase="pre")
        applied = await _run_roles(env, config, "apply")
        assert applied.returncode == 0, applied.stdout + applied.stderr
        verified = await _run_roles(env, config, "verify")
        assert verified.returncode == 0, verified.stdout + verified.stderr

        await _revoke_public_function_and_type_privileges(env.admin, env.schema)
        await _exercise_runtime_role_object_classes(
            env,
            queue=_E2E_QUEUE,
            actor_name="roles_e2e_actor",
        )

        await _apply_pending_as(env, env.second_migration_role, phase="post")
        migration_conn = await asyncpg.connect(env.dsn_for(env.second_migration_role))
        try:
            await migration_conn.execute(
                f"CREATE VIEW {_q(env.schema)}.runtime_jobs_view AS "
                f"SELECT id, actor, queue, status FROM {_q(env.schema)}.jobs"
            )
        finally:
            await migration_conn.close()
        await _revoke_public_function_and_type_privileges(env.admin, env.schema)

        await _exercise_post_migration_runtime_role(
            env,
            queue=_E2E_QUEUE,
            actor_name="roles_e2e_actor",
        )

        view_object = f"{env.schema}.runtime_jobs_view"
        failed = await _run_roles(env, config, "verify", extra=("--json",))
        assert failed.returncode == 1, failed.stdout + failed.stderr
        findings = json.loads(failed.stdout)["findings"]
        assert any(
            finding["code"] == "ownership_drift" and finding["object_name"] == view_object
            for finding in findings
        ), findings
        for privilege in ("INSERT", "UPDATE", "DELETE"):
            assert any(
                finding["code"] == "forbidden_privilege"
                and finding["object_name"] == view_object
                and finding["privilege"] == privilege
                for finding in findings
            ), (privilege, findings)

        normalized = await _run_roles(env, config, "apply")
        assert normalized.returncode == 0, normalized.stdout + normalized.stderr
        verified_after = await _run_roles(env, config, "verify")
        assert verified_after.returncode == 0, verified_after.stdout + verified_after.stderr

        assert await _table_privileges(
            env.admin, env.runtime_role, env.schema, "runtime_jobs_view"
        ) == {
            "SELECT": True,
            "INSERT": False,
            "UPDATE": False,
            "DELETE": False,
            "TRUNCATE": False,
            "REFERENCES": False,
            "TRIGGER": False,
            "MAINTAIN": False,
        }
        assert await _relation_owner(env.admin, env.schema, "runtime_jobs_view") == env.owner_role


# ── Worker leadership under baseline-provisioned roles ───────────────────


async def test_worker_leader_elects_sweeps_and_resigns_with_full_runtime_role(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _role_environment(role_admin_dsn, role_container, tmp_path) as env:
        config = env.config()
        await _prepare_migrated_baseline(env, config)

        assert (
            await _table_privileges(env.admin, env.runtime_role, env.schema, "maintenance_leader")
        )["SELECT"] is True
        assert (await _table_privileges(env.admin, env.runtime_role, env.schema, "wf_edge"))[
            "SELECT"
        ] is True

        await _assert_leader_elects_sweeps_and_resigns(
            env,
            workflows_enabled=True,
            monkeypatch=monkeypatch,
        )


async def test_worker_leader_runs_core_sweeps_with_workflows_excluded_role(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _role_environment(role_admin_dsn, role_container, tmp_path) as env:
        config = env.config(exclude_workflows=True)
        await _prepare_migrated_baseline(env, config)

        wf_privileges = await _table_privileges(env.admin, env.runtime_role, env.schema, "wf_edge")
        for privilege in _TABLE_PRIVILEGES:
            assert wf_privileges[privilege] is False, privilege
        assert await _sequence_privileges(
            env.admin, env.runtime_role, env.schema, "wf_node_stream_seq_seq"
        ) == {"USAGE": False, "SELECT": False, "UPDATE": False}
        assert (await _table_privileges(env.admin, env.runtime_role, env.schema, "jobs"))[
            "SELECT"
        ] is True
        assert (
            await _table_privileges(env.admin, env.runtime_role, env.schema, "maintenance_leader")
        )["SELECT"] is True

        await _assert_leader_elects_sweeps_and_resigns(
            env,
            workflows_enabled=False,
            monkeypatch=monkeypatch,
        )


async def test_worker_stays_local_without_leader_privileges_when_leader_disabled(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
) -> None:
    async with _role_environment(role_admin_dsn, role_container, tmp_path) as env:
        config = env.config(exclude_leader=True)
        await _prepare_migrated_baseline(env, config)

        assert await _table_privileges(
            env.admin, env.runtime_role, env.schema, "maintenance_leader"
        ) == dict.fromkeys(_TABLE_PRIVILEGES, False)
        assert (await _table_privileges(env.admin, env.runtime_role, env.schema, "wf_edge"))[
            "SELECT"
        ] is True

        runtime_dsn = env.dsn_for(env.runtime_role)
        runtime_conn = await asyncpg.connect(runtime_dsn)
        try:
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.fetchval(
                    f"SELECT count(*) FROM {_q(env.schema)}.maintenance_leader"
                )
        finally:
            await runtime_conn.close()

        settings = _worker_settings(
            runtime_dsn,
            env.schema,
            workflows_enabled=True,
            leader_enabled=False,
        )
        worker_id = new_uuid()
        await create_worker(env.admin, env.schema, worker_id)

        with structlog.testing.capture_logs() as captured:
            async with open_worker_deps(settings) as deps:
                assert deps.leader_conn is None
                assert deps.leader_conn_factory is None
                assert deps.owns_leader_conn is False

                backend = PostgresBackend(
                    deps,
                    SystemClock(),
                    timedelta(0),
                    timedelta(0),
                )
                leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
                shutdown = asyncio.Event()
                task = asyncio.create_task(leader.run(shutdown))
                try:
                    await wait_for_condition(
                        lambda: (
                            "leader.sweep" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]  # Why: the shared liveness tick table is the observable the leader loops publish.
                            and "leader.backlog_detection" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]  # Why: the shared liveness tick table is the observable the leader loops publish.
                        ),
                        description="worker-local loops must tick cleanly without leader privileges",
                        timeout=10.0,
                    )
                    assert deps.is_leader.is_set() is False
                finally:
                    shutdown.set()
                    await asyncio.wait_for(task, timeout=10.0)

        assert any(entry.get("event") == "leader-election-disabled" for entry in captured)
        privilege_errors = [
            entry
            for entry in captured
            if "InsufficientPrivilegeError" in str(entry.get("error", ""))
            or "permission denied" in str(entry.get("error", "")).lower()
        ]
        assert privilege_errors == [], f"unexpected privilege errors: {privilege_errors!r}"
        leader_row = await env.admin.fetchrow(
            f"SELECT worker_id FROM {_q(env.schema)}.maintenance_leader WHERE worker_id = $1",
            worker_id,
        )
        assert leader_row is None


# ── Narrowed role future object lifecycle ────────────────────────────────


async def test_excluded_role_sees_no_future_workflow_privilege_window(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
) -> None:
    async with _role_environment(role_admin_dsn, role_container, tmp_path) as env:
        config = env.config(exclude_workflows=True)
        await _prepare_migrated_baseline(env, config)

        migration_conn = await asyncpg.connect(env.dsn_for(env.migration_role))
        try:
            await migration_conn.execute(f"CREATE TABLE {_q(env.schema)}.wf_future_table (id int)")
            await migration_conn.execute(f"CREATE SEQUENCE {_q(env.schema)}.wf_future_seq")
            await migration_conn.execute(
                f"CREATE TABLE {_q(env.schema)}.core_future_table (id int)"
            )
        finally:
            await migration_conn.close()

        runtime_dsn = env.dsn_for(env.runtime_role)
        runtime_conn = await asyncpg.connect(runtime_dsn)
        try:
            assert await _table_privileges(
                runtime_conn, env.runtime_role, env.schema, "wf_future_table"
            ) == dict.fromkeys(_TABLE_PRIVILEGES, False)
            assert await _sequence_privileges(
                runtime_conn, env.runtime_role, env.schema, "wf_future_seq"
            ) == {"USAGE": False, "SELECT": False, "UPDATE": False}
            assert await _table_privileges(
                runtime_conn, env.runtime_role, env.schema, "core_future_table"
            ) == dict.fromkeys(_TABLE_PRIVILEGES, False)

            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.fetchval(
                    f"SELECT count(*) FROM {_q(env.schema)}.wf_future_table"
                )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.fetchval(
                    f"SELECT nextval('{_q(env.schema)}.{_q('wf_future_seq')}')"
                )

            failed = await _run_roles(env, config, "verify", extra=("--json",))
            assert failed.returncode == 1, failed.stdout + failed.stderr
            findings = json.loads(failed.stdout)["findings"]
            core_object = f"{env.schema}.core_future_table"
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                assert any(
                    finding["code"] == "missing_privilege"
                    and finding["object_name"] == core_object
                    and finding["privilege"] == privilege
                    for finding in findings
                ), (privilege, findings)

            reapplied = await _run_roles(env, config, "apply")
            assert reapplied.returncode == 0, reapplied.stdout + reapplied.stderr
            verified = await _run_roles(env, config, "verify")
            assert verified.returncode == 0, verified.stdout + verified.stderr

            core_privileges = await _table_privileges(
                runtime_conn, env.runtime_role, env.schema, "core_future_table"
            )
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                assert core_privileges[privilege] is True, privilege
            for privilege in _FORBIDDEN_TABLE_PRIVILEGES:
                assert core_privileges[privilege] is False, privilege
            assert await _table_privileges(
                runtime_conn, env.runtime_role, env.schema, "wf_future_table"
            ) == dict.fromkeys(_TABLE_PRIVILEGES, False)
            assert await _sequence_privileges(
                runtime_conn, env.runtime_role, env.schema, "wf_future_seq"
            ) == {"USAGE": False, "SELECT": False, "UPDATE": False}

            await runtime_conn.execute(
                f"INSERT INTO {_q(env.schema)}.core_future_table (id) VALUES (1)"
            )
            assert (
                await runtime_conn.fetchval(
                    f"SELECT count(*) FROM {_q(env.schema)}.core_future_table"
                )
                == 1
            )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.fetchval(
                    f"SELECT count(*) FROM {_q(env.schema)}.wf_future_table"
                )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.fetchval(
                    f"SELECT nextval('{_q(env.schema)}.{_q('wf_future_seq')}')"
                )
        finally:
            await runtime_conn.close()


# ── Fresh schema_migrations under active default ACLs ────────────────────


async def test_fresh_schema_migrations_under_active_default_acls_is_normalized(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
) -> None:
    async with _role_environment(role_admin_dsn, role_container, tmp_path) as env:
        config = env.config()
        applied = await _run_roles(env, config, "apply")
        assert applied.returncode == 0, applied.stdout + applied.stderr
        initial_verify = await _run_roles(env, config, "verify")
        assert initial_verify.returncode == 0, initial_verify.stdout + initial_verify.stderr

        await _apply_pending_as(env, env.migration_role, phase="pre")

        failed = await _run_roles(env, config, "verify", extra=("--json",))
        assert failed.returncode == 1, failed.stdout + failed.stderr
        findings = json.loads(failed.stdout)["findings"]
        migrations_object = f"{env.schema}.schema_migrations"
        assert any(
            finding["code"] == "ownership_drift" and finding["object_name"] == migrations_object
            for finding in findings
        ), findings
        for privilege in ("INSERT", "UPDATE", "DELETE"):
            assert any(
                finding["code"] == "forbidden_privilege"
                and finding["object_name"] == migrations_object
                and finding["privilege"] == privilege
                for finding in findings
            ), (privilege, findings)

        normalized = await _run_roles(env, config, "apply")
        assert normalized.returncode == 0, normalized.stdout + normalized.stderr
        verified = await _run_roles(env, config, "verify")
        assert verified.returncode == 0, verified.stdout + verified.stderr

        assert await _relation_owner(env.admin, env.schema, "schema_migrations") == env.owner_role
        assert await _table_privileges(
            env.admin, env.runtime_role, env.schema, "schema_migrations"
        ) == {
            "SELECT": True,
            "INSERT": False,
            "UPDATE": False,
            "DELETE": False,
            "TRUNCATE": False,
            "REFERENCES": False,
            "TRIGGER": False,
            "MAINTAIN": False,
        }

        runtime_dsn = env.dsn_for(env.runtime_role)
        runtime_conn = await asyncpg.connect(runtime_dsn)
        try:
            assert (
                await runtime_conn.fetchval(
                    f"SELECT count(*) FROM {_q(env.schema)}.schema_migrations"
                )
                > 0
            )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.execute(
                    f"INSERT INTO {_q(env.schema)}.schema_migrations (version, checksum) "
                    "VALUES ($1, $2)",
                    "runtime-forbidden",
                    "runtime-forbidden",
                )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.execute(
                    f"UPDATE {_q(env.schema)}.schema_migrations SET checksum = checksum"
                )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await runtime_conn.execute(f"DELETE FROM {_q(env.schema)}.schema_migrations")
        finally:
            await runtime_conn.close()


# ── Legacy GRANT ALL adoption and fail-closed verification matrix ────────


@dataclass(frozen=True, slots=True)
class _MutationCase:
    identifier: str
    mutation: str
    expected: str


def _missing_privilege_cases() -> list[_MutationCase]:
    return [
        _MutationCase(
            "missing-schema-usage",
            "REVOKE USAGE ON SCHEMA {schema_q} FROM {runtime_q};",
            "is missing USAGE on schema {schema}",
        ),
        _MutationCase(
            "missing-table-select",
            "REVOKE SELECT ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing SELECT on table {schema}.jobs",
        ),
        _MutationCase(
            "missing-table-insert",
            "REVOKE INSERT ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing INSERT on table {schema}.jobs",
        ),
        _MutationCase(
            "missing-table-update",
            "REVOKE UPDATE ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing UPDATE on table {schema}.jobs",
        ),
        _MutationCase(
            "missing-table-delete",
            "REVOKE DELETE ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing DELETE on table {schema}.jobs",
        ),
        _MutationCase(
            "missing-schema-migrations-select",
            "REVOKE SELECT ON TABLE {schema_q}.schema_migrations FROM {runtime_q};",
            "is missing SELECT on table {schema}.schema_migrations",
        ),
        _MutationCase(
            "missing-view-select",
            "REVOKE SELECT ON TABLE {schema_q}.legacy_jobs_view FROM {runtime_q};",
            "is missing SELECT on view {schema}.legacy_jobs_view",
        ),
        _MutationCase(
            "missing-sequence-usage",
            "REVOKE USAGE ON SEQUENCE {schema_q}.job_events_id_seq FROM {runtime_q};",
            "is missing USAGE on sequence {schema}.job_events_id_seq",
        ),
        _MutationCase(
            "missing-sequence-select",
            "REVOKE SELECT ON SEQUENCE {schema_q}.job_events_id_seq FROM {runtime_q};",
            "is missing SELECT on sequence {schema}.job_events_id_seq",
        ),
        _MutationCase(
            "missing-function-execute",
            "REVOKE EXECUTE ON FUNCTION {schema_q}.notify_job_insert() FROM {runtime_q};"
            " REVOKE EXECUTE ON FUNCTION {schema_q}.notify_job_insert() FROM PUBLIC;",
            "is missing EXECUTE on function {schema}.notify_job_insert()",
        ),
        _MutationCase(
            "missing-type-usage",
            "REVOKE USAGE ON TYPE {schema_q}.job_status FROM {runtime_q};"
            " REVOKE USAGE ON TYPE {schema_q}.job_status FROM PUBLIC;",
            "is missing USAGE on type {schema}.job_status",
        ),
        _MutationCase(
            "missing-default-table-select-owner",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE SELECT ON TABLES FROM {runtime_q};",
            "is missing default SELECT on TABLES in schema {schema} for grantor role {owner}",
        ),
        _MutationCase(
            "missing-default-table-insert-migration",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
            "REVOKE INSERT ON TABLES FROM {runtime_q};",
            "is missing default INSERT on TABLES in schema {schema} for grantor role {migration}",
        ),
        _MutationCase(
            "missing-default-table-update-owner",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE UPDATE ON TABLES FROM {runtime_q};",
            "is missing default UPDATE on TABLES in schema {schema} for grantor role {owner}",
        ),
        _MutationCase(
            "missing-default-table-delete-migration",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
            "REVOKE DELETE ON TABLES FROM {runtime_q};",
            "is missing default DELETE on TABLES in schema {schema} for grantor role {migration}",
        ),
        _MutationCase(
            "missing-default-sequence-usage-owner",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE USAGE ON SEQUENCES FROM {runtime_q};",
            "is missing default USAGE on SEQUENCES in schema {schema} for grantor role {owner}",
        ),
        _MutationCase(
            "missing-default-sequence-select-second-migration",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {second_migration_q} IN SCHEMA {schema_q} "
            "REVOKE SELECT ON SEQUENCES FROM {runtime_q};",
            "is missing default SELECT on SEQUENCES in schema {schema} for grantor role "
            "{second_migration}",
        ),
        _MutationCase(
            "missing-default-function-execute-migration",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
            "REVOKE EXECUTE ON FUNCTIONS FROM {runtime_q};",
            "is missing default EXECUTE on FUNCTIONS in schema {schema} for grantor role "
            "{migration}",
        ),
        _MutationCase(
            "missing-default-type-usage-owner",
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE USAGE ON TYPES FROM {runtime_q};",
            "is missing default USAGE on TYPES in schema {schema} for grantor role {owner}",
        ),
    ]


def _forbidden_privilege_cases() -> list[_MutationCase]:
    cases = [
        _MutationCase(
            "forbidden-schema-create",
            "GRANT CREATE ON SCHEMA {schema_q} TO {runtime_q};",
            "must not have CREATE on schema {schema}",
        ),
    ]
    for privilege in _FORBIDDEN_TABLE_PRIVILEGES:
        cases.append(
            _MutationCase(
                f"forbidden-table-{privilege.lower()}",
                f"GRANT {privilege} ON TABLE {{schema_q}}.jobs TO {{runtime_q}};",
                f"must not have {privilege} on table {{schema}}.jobs",
            )
        )
    for privilege in _NON_SELECT_PRIVILEGES:
        cases.append(
            _MutationCase(
                f"forbidden-schema-migrations-{privilege.lower()}",
                f"GRANT {privilege} ON TABLE {{schema_q}}.schema_migrations TO {{runtime_q}};",
                f"must not have {privilege} on table {{schema}}.schema_migrations",
            )
        )
    for privilege in _NON_SELECT_PRIVILEGES:
        cases.append(
            _MutationCase(
                f"forbidden-view-{privilege.lower()}",
                f"GRANT {privilege} ON TABLE {{schema_q}}.legacy_jobs_view TO {{runtime_q}};",
                f"must not have {privilege} on view {{schema}}.legacy_jobs_view",
            )
        )
    cases.extend(
        [
            _MutationCase(
                "forbidden-sequence-update",
                "GRANT UPDATE ON SEQUENCE {schema_q}.job_events_id_seq TO {runtime_q};",
                "must not have UPDATE on sequence {schema}.job_events_id_seq",
            ),
            _MutationCase(
                "forbidden-runtime-relation-ownership",
                "GRANT CREATE ON SCHEMA {schema_q} TO {runtime_q};"
                " ALTER TABLE {schema_q}.jobs OWNER TO {runtime_q};",
                "runtime role {runtime} must not own relation {schema}.jobs",
            ),
            _MutationCase(
                "forbidden-runtime-schema-ownership",
                "ALTER SCHEMA {schema_q} OWNER TO {runtime_q};",
                "runtime role {runtime} must not own schema {schema}",
            ),
            _MutationCase(
                "forbidden-runtime-function-ownership",
                "ALTER FUNCTION {schema_q}.notify_job_insert() OWNER TO {runtime_q};",
                "runtime role {runtime} must not own function {schema}.notify_job_insert()",
            ),
            _MutationCase(
                "forbidden-runtime-type-ownership",
                "ALTER TYPE {schema_q}.job_status OWNER TO {runtime_q};",
                "runtime role {runtime} must not own type {schema}.job_status",
            ),
            _MutationCase(
                "ownership-drift",
                "ALTER TABLE {schema_q}.jobs OWNER TO {second_migration_q};",
                "relation {schema}.jobs is owned by role {second_migration}, "
                "expected owner role {owner}",
            ),
            _MutationCase(
                "forbidden-owner-membership",
                "GRANT {owner_q} TO {runtime_q};",
                "must not be a member of owner role {owner}",
            ),
            _MutationCase(
                "forbidden-default-table-truncate-owner",
                "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
                "GRANT TRUNCATE ON TABLES TO {runtime_q};",
                "must not have default TRUNCATE on TABLES in schema {schema} "
                "for grantor role {owner}",
            ),
            _MutationCase(
                "forbidden-default-table-references-migration",
                "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
                "GRANT REFERENCES ON TABLES TO {runtime_q};",
                "must not have default REFERENCES on TABLES in schema {schema} "
                "for grantor role {migration}",
            ),
            _MutationCase(
                "forbidden-default-table-trigger-owner",
                "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
                "GRANT TRIGGER ON TABLES TO {runtime_q};",
                "must not have default TRIGGER on TABLES in schema {schema} "
                "for grantor role {owner}",
            ),
            _MutationCase(
                "forbidden-default-table-maintain-migration",
                "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
                "GRANT MAINTAIN ON TABLES TO {runtime_q};",
                "must not have default MAINTAIN on TABLES in schema {schema} "
                "for grantor role {migration}",
            ),
            _MutationCase(
                "forbidden-default-sequence-update-migration",
                "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
                "GRANT UPDATE ON SEQUENCES TO {runtime_q};",
                "must not have default UPDATE on SEQUENCES in schema {schema} "
                "for grantor role {migration}",
            ),
            _MutationCase(
                "forbidden-superuser",
                "ALTER ROLE {runtime_q} SUPERUSER;",
                "must not be a superuser",
            ),
        ]
    )
    return cases


async def _grant_legacy_privileges(env: _RoleEnvironment) -> None:
    q = _q(env.schema)
    runtime_q = _q(env.runtime_role)
    migration_q = _q(env.migration_role)
    owner_q = _q(env.owner_role)
    statements = [
        f"GRANT USAGE, CREATE ON SCHEMA {q} TO {runtime_q}",
        f"GRANT ALL ON ALL TABLES IN SCHEMA {q} TO {runtime_q}",
        f"GRANT ALL ON ALL SEQUENCES IN SCHEMA {q} TO {runtime_q}",
        f"GRANT ALL ON ALL FUNCTIONS IN SCHEMA {q} TO {runtime_q}",
        f"GRANT USAGE ON TYPE {q}.job_status TO {runtime_q}",
        f"GRANT {owner_q} TO {runtime_q}",
        f"GRANT {migration_q} TO {runtime_q}",
        f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
        f"GRANT ALL ON TABLES TO {runtime_q}",
        f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
        f"GRANT ALL ON SEQUENCES TO {runtime_q}",
        f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
        f"GRANT ALL ON FUNCTIONS TO {runtime_q}",
        f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
        f"GRANT ALL ON TYPES TO {runtime_q}",
    ]
    for statement in statements:
        await env.admin.execute(statement)


async def _default_acl_sets(
    conn: asyncpg.Connection,
    schema: str,
    grantor: str,
    grantee: str,
) -> dict[str, set[str]]:
    rows = await conn.fetch(
        """
        SELECT d.defaclobjtype::text AS objtype,
               a.privilege_type AS privilege
          FROM pg_catalog.pg_default_acl AS d
          JOIN pg_catalog.pg_namespace AS n ON n.oid = d.defaclnamespace
          JOIN pg_catalog.pg_roles AS grantor_role ON grantor_role.oid = d.defaclrole
         CROSS JOIN LATERAL pg_catalog.aclexplode(d.defaclacl) AS a
          JOIN pg_catalog.pg_roles AS grantee_role ON grantee_role.oid = a.grantee
         WHERE n.nspname = $1
           AND grantor_role.rolname = $2
           AND grantee_role.rolname = $3
        """,
        schema,
        grantor,
        grantee,
    )
    grouped: dict[str, set[str]] = {}
    for row in rows:
        grouped.setdefault(str(row["objtype"]), set()).add(str(row["privilege"]))
    return grouped


def _substitutions(env: _RoleEnvironment) -> dict[str, str]:
    assert env.second_migration_role is not None
    return {
        "schema_q": _q(env.schema),
        "owner_q": _q(env.owner_role),
        "migration_q": _q(env.migration_role),
        "second_migration_q": _q(env.second_migration_role),
        "runtime_q": _q(env.runtime_role),
        "schema": env.schema,
        "owner": env.owner_role,
        "migration": env.migration_role,
        "second_migration": env.second_migration_role,
        "runtime": env.runtime_role,
    }


async def test_legacy_grant_all_adoption_and_verify_failure_matrix(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
) -> None:
    async with _role_environment(
        role_admin_dsn,
        role_container,
        tmp_path,
        with_second_migration=True,
    ) as env:
        config = env.config()
        assert env.second_migration_role is not None

        await _apply_pending_as(env, env.migration_role)
        migration_conn = await asyncpg.connect(env.dsn_for(env.migration_role))
        try:
            await migration_conn.execute(
                f"CREATE VIEW {_q(env.schema)}.legacy_jobs_view AS "
                f"SELECT id, actor, queue, status FROM {_q(env.schema)}.jobs"
            )
        finally:
            await migration_conn.close()
        await _grant_legacy_privileges(env)

        # The legacy state really carries the forbidden privileges and defaults
        # that adoption must strip.
        legacy_jobs = await _table_privileges(env.admin, env.runtime_role, env.schema, "jobs")
        for privilege in _FORBIDDEN_TABLE_PRIVILEGES:
            assert legacy_jobs[privilege] is True, privilege
        assert (await _schema_privileges(env.admin, env.runtime_role, env.schema))["CREATE"] is True
        assert (
            await _sequence_privileges(env.admin, env.runtime_role, env.schema, "job_events_id_seq")
        )["UPDATE"] is True
        assert (
            await _table_privileges(env.admin, env.runtime_role, env.schema, "schema_migrations")
        )["INSERT"] is True

        adopted = await _run_roles(env, config, "apply")
        assert adopted.returncode == 0, adopted.stdout + adopted.stderr
        verified = await _run_roles(env, config, "verify")
        assert verified.returncode == 0, verified.stdout + verified.stderr

        assert await _schema_owner(env.admin, env.schema) == env.owner_role
        assert await _schema_privileges(env.admin, env.runtime_role, env.schema) == {
            "USAGE": True,
            "CREATE": False,
        }
        jobs_privileges = await _table_privileges(env.admin, env.runtime_role, env.schema, "jobs")
        for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE"):
            assert jobs_privileges[privilege] is True, privilege
        for privilege in _FORBIDDEN_TABLE_PRIVILEGES:
            assert jobs_privileges[privilege] is False, privilege
        assert await _table_privileges(
            env.admin, env.runtime_role, env.schema, "schema_migrations"
        ) == {
            "SELECT": True,
            "INSERT": False,
            "UPDATE": False,
            "DELETE": False,
            "TRUNCATE": False,
            "REFERENCES": False,
            "TRIGGER": False,
            "MAINTAIN": False,
        }
        assert await _table_privileges(
            env.admin, env.runtime_role, env.schema, "legacy_jobs_view"
        ) == {
            "SELECT": True,
            "INSERT": False,
            "UPDATE": False,
            "DELETE": False,
            "TRUNCATE": False,
            "REFERENCES": False,
            "TRIGGER": False,
            "MAINTAIN": False,
        }
        assert await _sequence_privileges(
            env.admin, env.runtime_role, env.schema, "job_events_id_seq"
        ) == {"USAGE": True, "SELECT": True, "UPDATE": False}
        assert not await env.admin.fetchval(
            "SELECT pg_catalog.pg_has_role($1::text, $2::text, 'MEMBER')",
            env.runtime_role,
            env.owner_role,
        )
        assert not await env.admin.fetchval(
            "SELECT pg_catalog.pg_has_role($1::text, $2::text, 'MEMBER')",
            env.runtime_role,
            env.migration_role,
        )
        assert await _relation_owner(env.admin, env.schema, "jobs") == env.owner_role
        assert await _relation_owner(env.admin, env.schema, "legacy_jobs_view") == env.owner_role

        for grantor in (env.owner_role, env.migration_role, env.second_migration_role):
            assert await _default_acl_sets(env.admin, env.schema, grantor, env.runtime_role) == {
                "r": {"SELECT", "INSERT", "UPDATE", "DELETE"},
                "S": {"USAGE", "SELECT"},
                "f": {"EXECUTE"},
                "T": {"USAGE"},
            }, grantor

        # The second migration identity can now run DDL on objects the legacy
        # role created.
        second_conn = await asyncpg.connect(env.dsn_for(env.second_migration_role))
        try:
            await second_conn.execute(
                f"ALTER TABLE {_q(env.schema)}.jobs ADD COLUMN legacy_ddl_probe integer"
            )
        finally:
            await second_conn.close()
        observed_column = await env.admin.fetchval(
            """
            SELECT 1
              FROM information_schema.columns
             WHERE table_schema = $1
               AND table_name = 'jobs'
               AND column_name = 'legacy_ddl_probe'
            """,
            env.schema,
        )
        assert observed_column == 1
        assert (await _run_roles(env, config, "verify")).returncode == 0

        substitutions = _substitutions(env)
        for case in (*_missing_privilege_cases(), *_forbidden_privilege_cases()):
            await env.admin.execute(case.mutation.format(**substitutions))
            expected = case.expected.format(**substitutions)
            result = await _run_roles(env, config, "verify")
            assert result.returncode == 1, (
                f"{case.identifier}: expected exit 1, got "
                f"{result.returncode}\n{result.stdout}\n{result.stderr}"
            )
            combined = result.stdout + result.stderr
            assert expected in combined, (
                f"{case.identifier}: expected finding {expected!r} in:\n{combined}"
            )
            if case.identifier == "forbidden-superuser":
                restore_role = await env.admin.fetchval(
                    "SELECT pg_catalog.format('ALTER ROLE %I NOSUPERUSER', $1::text)",
                    env.runtime_role,
                )
                await env.admin.execute(str(restore_role))
            else:
                await apply_role_baseline(env.admin, config)

        final_verify = await _run_roles(env, config, "verify")
        assert final_verify.returncode == 0, final_verify.stdout + final_verify.stderr


# ── Published operational examples ───────────────────────────────────────


def _install_psql_wrapper(env: _RoleEnvironment) -> Path:
    """Provide a host ``psql`` that forwards to the disposable container."""
    docker = shutil.which("docker")
    assert docker is not None
    container_id = env.container.get_container_id()
    wrapper_dir = env.workdir / "bin"
    wrapper_dir.mkdir(parents=True, exist_ok=True)
    wrapper = wrapper_dir / "psql"
    wrapper.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "args=()\n"
        "while [[ $# -gt 0 ]]; do\n"
        '  case "$1" in\n'
        "    -d) shift; if [[ $# -gt 0 ]]; then shift; fi ;;\n"
        "    -d*) shift ;;\n"
        '    *) args+=("$1"); shift ;;\n'
        "  esac\n"
        "done\n"
        f"exec {shlex.quote(docker)} exec -i {shlex.quote(str(container_id))} "
        'psql -U taskq -d taskq "${args[@]}"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    return wrapper_dir


def _example_environment(
    env: _RoleEnvironment,
    *,
    schema: str,
    dsn: str,
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    values = {
        "TASKQ_SCHEMA_NAME": schema,
        "TASKQ_OWNER_ROLE": env.owner_role,
        "TASKQ_MIGRATION_ROLES": env.migration_role,
        "TASKQ_RUNTIME_ROLES": env.runtime_role,
        "TASKQ_PG_DSN_DIRECT": dsn,
    }
    if extra:
        values.update(extra)
    return values


async def _role_search_paths(env: _RoleEnvironment, role: str) -> list[str]:
    rows = await env.admin.fetch(
        """
        SELECT s.setconfig
          FROM pg_catalog.pg_db_role_setting AS s
          JOIN pg_catalog.pg_roles AS r ON r.oid = s.setrole
         WHERE r.rolname = $1
           AND s.setdatabase = 0
        """,
        role,
    )
    return [str(entry) for row in rows for entry in (row["setconfig"] or [])]


async def test_published_database_roles_examples_execute_against_live_postgres(
    role_admin_dsn: str,
    role_container: Any,
    tmp_path: Path,
) -> None:
    executed_examples: set[str] = set()
    async with _role_environment(
        role_admin_dsn,
        role_container,
        tmp_path,
        create_roles=False,
        grant_create_database=False,
        preinstall_btree_gist=False,
    ) as env:
        bootstrap_variables = {
            "TASKQ_SCHEMA_NAME": env.schema,
            "TASKQ_OWNER_ROLE": env.owner_role,
            "TASKQ_MIGRATION_ROLES": env.migration_role,
            "TASKQ_RUNTIME_ROLES": env.runtime_role,
        }
        bootstrap_sql = (_EXAMPLES_DIR / "bootstrap_roles_and_search_path.sql").read_text(
            encoding="utf-8"
        )
        for _ in range(2):
            bootstrap = await _run_container_psql(
                env,
                bootstrap_sql,
                variables=bootstrap_variables,
            )
            assert bootstrap.returncode == 0, bootstrap.stdout + bootstrap.stderr
        executed_examples.add("bootstrap_roles_and_search_path.sql")
        for role in (env.migration_role, env.runtime_role):
            password_stmt = await env.admin.fetchval(
                "SELECT pg_catalog.format('ALTER ROLE %I PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await env.admin.execute(str(password_stmt))
        for role in (env.owner_role, env.migration_role, env.runtime_role):
            settings = await _role_search_paths(env, role)
            search_paths = [
                [part.strip().strip('"') for part in entry.split("=", 1)[1].split(",")]
                for entry in settings
                if entry.startswith("search_path=")
            ]
            assert search_paths == [[env.schema, "public"]], (role, settings)
        assert await env.admin.fetchval(
            "SELECT pg_catalog.has_database_privilege($1::text, current_database(), 'CREATE')",
            env.migration_role,
        )

        preinstall_sql = (_EXAMPLES_DIR / "preinstall_btree_gist.sql").read_text(encoding="utf-8")
        preinstall = await _run_container_psql(env, preinstall_sql)
        assert preinstall.returncode == 0, preinstall.stdout + preinstall.stderr
        assert await env.admin.fetchval(
            "SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'btree_gist'"
        )
        executed_examples.add("preinstall_btree_gist.sql")

        admin_env = _example_environment(env, schema=env.schema, dsn=env.admin_dsn)
        apply_before = await _run_bash_example(
            env, "apply_roles_baseline.sh", env_overrides=admin_env
        )
        assert apply_before.returncode == 0, apply_before.stdout + apply_before.stderr
        executed_examples.add("apply_roles_baseline.sh")

        migrated = await _run_taskq(
            env,
            ["migrate", "up"],
            env_overrides=_example_environment(
                env,
                schema=env.schema,
                dsn=env.dsn_for(env.migration_role),
            ),
        )
        assert migrated.returncode == 0, migrated.stdout + migrated.stderr

        apply_after = await _run_bash_example(
            env, "apply_roles_baseline.sh", env_overrides=admin_env
        )
        assert apply_after.returncode == 0, apply_after.stdout + apply_after.stderr

        verify_baseline = await _run_bash_example(
            env, "verify_roles_baseline.sh", env_overrides=admin_env
        )
        assert verify_baseline.returncode == 0, verify_baseline.stdout + verify_baseline.stderr
        executed_examples.add("verify_roles_baseline.sh")

        psql_wrapper_dir = _install_psql_wrapper(env)
        apply_psql = await _run_bash_example(
            env,
            "apply_roles_sql_with_psql.sh",
            env_overrides=admin_env,
            path_prefix=psql_wrapper_dir,
        )
        assert apply_psql.returncode == 0, apply_psql.stdout + apply_psql.stderr
        executed_examples.add("apply_roles_sql_with_psql.sh")

        verify_psql = await _run_bash_example(
            env,
            "verify_roles_sql_with_psql.sh",
            env_overrides=admin_env,
            path_prefix=psql_wrapper_dir,
        )
        assert verify_psql.returncode == 0, verify_psql.stdout + verify_psql.stderr
        executed_examples.add("verify_roles_sql_with_psql.sh")

        # Both verification entry points fail closed on a real missing grant,
        # and the psql pipeline restores the baseline when apply is re-run.
        revoke = await env.admin.fetchval(
            "SELECT pg_catalog.format("
            "'REVOKE SELECT ON TABLE %I.%I FROM %I', $1::text, 'jobs', $2::text)",
            env.schema,
            env.runtime_role,
        )
        await env.admin.execute(str(revoke))
        failed_baseline = await _run_bash_example(
            env, "verify_roles_baseline.sh", env_overrides=admin_env
        )
        assert failed_baseline.returncode != 0
        assert f"is missing SELECT on table {env.schema}.jobs" in (
            failed_baseline.stdout + failed_baseline.stderr
        )
        failed_psql = await _run_bash_example(
            env,
            "verify_roles_sql_with_psql.sh",
            env_overrides=admin_env,
            path_prefix=psql_wrapper_dir,
        )
        assert failed_psql.returncode != 0
        assert f"is missing SELECT on table {env.schema}.jobs" in (
            failed_psql.stdout + failed_psql.stderr
        )
        restore = await _run_bash_example(
            env,
            "apply_roles_sql_with_psql.sh",
            env_overrides=admin_env,
            path_prefix=psql_wrapper_dir,
        )
        assert restore.returncode == 0, restore.stdout + restore.stderr
        restored_verify = await _run_bash_example(
            env,
            "verify_roles_sql_with_psql.sh",
            env_overrides=admin_env,
            path_prefix=psql_wrapper_dir,
        )
        assert restored_verify.returncode == 0, restored_verify.stdout + restored_verify.stderr

        narrow_schema = f"{env.schema}_narrow"
        env.schemas.append(narrow_schema)
        narrowed_env = _example_environment(
            env,
            schema=narrow_schema,
            dsn=env.dsn_for(env.migration_role),
            extra={
                "TASKQ_ROLES_EXCLUDE_WORKFLOWS": "true",
                "TASKQ_ROLES_EXCLUDE_LEADER": "false",
                "TASKQ_ROLES_PG_DSN_DIRECT": env.admin_dsn,
            },
        )
        narrowed = await _run_bash_example(
            env, "deploy_narrowed_roles.sh", env_overrides=narrowed_env
        )
        assert narrowed.returncode == 0, narrowed.stdout + narrowed.stderr
        executed_examples.add("deploy_narrowed_roles.sh")
        assert await env.admin.fetchval(
            "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1",
            narrow_schema,
        )
        assert await _table_privileges(
            env.admin, env.runtime_role, narrow_schema, "wf_edge"
        ) == dict.fromkeys(_TABLE_PRIVILEGES, False)
        narrowed_config = RoleBaselineConfig(
            schema=narrow_schema,
            owner_role=env.owner_role,
            migration_roles=(env.migration_role,),
            runtime_roles=(env.runtime_role,),
            exclude_workflows=True,
        )
        narrowed_verify = await _run_roles(env, narrowed_config, "verify")
        assert narrowed_verify.returncode == 0, narrowed_verify.stdout + narrowed_verify.stderr

        published = {
            path.name
            for path in _EXAMPLES_DIR.iterdir()
            if path.is_file() and path.suffix in {".sql", ".sh"}
        }
        assert published == executed_examples, (
            f"unexecuted published examples: {sorted(published - executed_examples)}"
        )
