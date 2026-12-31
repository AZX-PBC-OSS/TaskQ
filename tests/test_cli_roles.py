"""Behavioural tests for ``taskq roles`` CLI commands (sql, apply, verify).

Unit cases drive the real Typer app without a database to pin the rendered SQL
surface, environment-backed schema default, identifier validation, and
credential-safe failure paths. Integration cases run the same entry point
against the shared disposable PostgreSQL role container, then drop every role
and schema they create in ``finally`` cleanup.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
from collections.abc import AsyncGenerator, Iterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit, urlunsplit

import asyncpg
import pytest
from typer.testing import CliRunner, Result

from taskq._cli_roles import _safe_error
from taskq._ids import new_base62
from taskq.auth import PgCredential
from taskq.cli import app
from taskq.testing.assertions import plain_cli_output
from tests._role_test_helpers import (
    _ROLE_PASSWORD,
    _create_minimal_schema,
    _create_role,
    _drop_schemas_and_roles,
    _dsn_for_role,
    _q,
)

runner = CliRunner()

_TESTS_DIR = Path(__file__).resolve().parent
_DATABASE_ROLE_EXAMPLES = _TESTS_DIR.parent / "examples" / "database_roles"
_PROVIDER_REF = f"{__name__}:make_provider"


class _ClosingProvider:
    """Test PgCredentialProvider that records fetches and bounded closes."""

    def __init__(self, password: str, username: str | None = None) -> None:
        self._password = password
        self._username = username
        self.calls = 0
        self.close_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(
            password=self._password,
            username=self._username,
            static_username=self._username is not None,
        )

    async def aclose(self) -> None:
        self.close_calls += 1


_PROVIDER: list[_ClosingProvider] = []


def make_provider() -> _ClosingProvider:
    """Zero-arg factory resolved by ``--pg-credential-provider``."""
    return _PROVIDER[0]


def make_migration_environment_provider() -> _ClosingProvider:
    return _ClosingProvider(_ROLE_PASSWORD, os.environ["TASKQ_TEST_MIGRATION_USERNAME"])


def make_role_admin_environment_provider() -> _ClosingProvider:
    return _ClosingProvider(_ROLE_PASSWORD, os.environ["TASKQ_TEST_ROLE_ADMIN_USERNAME"])


def make_unavailable_provider() -> None:
    """Simulate an authentication backend failure containing connection secrets."""
    raise RuntimeError(
        "vault request failed for postgresql://svc:super-secret-password@db.internal/taskq"
    )


@pytest.fixture(autouse=True)
def _clean_role_cli_env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Isolate each test from ambient TaskQ settings and the shared provider slot."""
    for name in (
        "TASKQ_PG_DSN",
        "TASKQ_PG_DSN_DIRECT",
        "TASKQ_PG_DSN_POOLED",
        "TASKQ_PG_CREDENTIAL_PROVIDER",
        "TASKQ_PG_IS_POOLED",
        "TASKQ_SCHEMA_NAME",
    ):
        monkeypatch.delenv(name, raising=False)
    _PROVIDER.clear()
    try:
        yield
    finally:
        _PROVIDER.clear()


def _sql_args(
    *,
    schema: str | None = None,
    owner: str = "taskq_owner",
    migrations: Sequence[str] = ("taskq_migrate",),
    runtimes: Sequence[str] = ("taskq_runtime",),
    extra: Sequence[str] = (),
) -> list[str]:
    args = ["sql"]
    if schema is not None:
        args.extend(("--schema", schema))
    args.extend(("--owner-role", owner))
    for role in migrations:
        args.extend(("--migration-role", role))
    for role in runtimes:
        args.extend(("--runtime-role", role))
    args.extend(extra)
    return args


def _command_args(
    command: str,
    env: _RoleEnvironment,
    *,
    include_schema: bool = True,
    exclude_workflows: bool = False,
    exclude_leader: bool = False,
    extra: Sequence[str] = (),
) -> list[str]:
    args = [command]
    if include_schema:
        args.extend(("--schema", env.schema))
    args.extend(("--owner-role", env.owner_role))
    for role in env.migration_roles:
        args.extend(("--migration-role", role))
    args.extend(("--runtime-role", env.runtime_role))
    if exclude_workflows:
        args.append("--exclude-workflows")
    if exclude_leader:
        args.append("--exclude-leader")
    args.extend(extra)
    return args


def _invoke_roles(*args: str) -> Result:
    """Invoke the real ``taskq`` app with the ``roles`` subcommand."""
    return runner.invoke(app, ["roles", *args])


async def _run_roles(*args: str) -> Result:
    """Invoke the real ``taskq`` app off the test loop (commands call asyncio.run)."""
    return await asyncio.to_thread(_invoke_roles, *args)


# ── CLI surface without a database ──────────────────────────────────────


@pytest.mark.parametrize("subcommand", [None, "sql", "apply", "verify"])
def test_roles_help_is_reachable_from_the_taskq_app(subcommand: str | None) -> None:
    args = ("--help",) if subcommand is None else (subcommand, "--help")
    result = _invoke_roles(*args)

    assert result.exit_code == 0, result.output
    stdout = plain_cli_output(result.stdout)
    if subcommand is None:
        for command in ("sql", "apply", "verify"):
            assert command in stdout
        return
    for flag in (
        "--owner-role",
        "--migration-role",
        "--runtime-role",
        "--schema",
        "--exclude-workflows",
        "--exclude-leader",
    ):
        assert flag in stdout


def test_roles_sql_renders_apply_and_verify_scripts_without_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _refuse_connect(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("taskq roles sql must not open a database connection")

    monkeypatch.setattr(asyncpg, "connect", _refuse_connect)
    args = _sql_args(
        schema="taskq_app",
        owner="Owner-O'Role@corp.example",
        migrations=('Svc.Migrate@corp"example',),
        runtimes=("Mixed-Runtime@corp.example",),
    )

    apply_result = _invoke_roles(*args)

    assert apply_result.exit_code == 0, apply_result.output
    apply_sql = apply_result.stdout
    assert "SELECT pg_catalog.set_config('taskq_roles.schema', 'taskq_app', false);" in apply_sql
    assert "'Owner-O''Role@corp.example'" in apply_sql
    assert 'E\'["Svc.Migrate@corp\\\\"example"]\'' in apply_sql
    assert "DO $taskq_roles$" in apply_sql
    assert "ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I" in apply_sql

    verify_result = _invoke_roles(*args, "--mode", "verify")

    assert verify_result.exit_code == 0, verify_result.output
    verify_sql = verify_result.stdout
    assert "DO $taskq_roles_verify$" in verify_sql
    assert "RAISE EXCEPTION" in verify_sql
    assert "WITH verification_findings AS (" in verify_sql


def test_roles_sql_defaults_schema_from_environment_and_reflects_exclusions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "taskq_env")
    result = _invoke_roles(
        *_sql_args(
            extra=("--exclude-workflows", "--exclude-leader"),
        ),
    )

    assert result.exit_code == 0, result.output
    assert "SELECT pg_catalog.set_config('taskq_roles.schema', 'taskq_env', false);" in (
        result.stdout
    )
    assert "SELECT pg_catalog.set_config('taskq_roles.exclude_workflows', 'true', false);" in (
        result.stdout
    )
    assert "SELECT pg_catalog.set_config('taskq_roles.exclude_leader', 'true', false);" in (
        result.stdout
    )


@pytest.mark.parametrize(
    ("args", "fragment"),
    [
        (_sql_args(schema="task-q"), "schema"),
        (_sql_args(owner=""), "owner_role must not be empty"),
        (_sql_args(owner="o" * 64), "owner_role must be at most 63 UTF-8 bytes"),
        (
            _sql_args(owner="shared", migrations=("shared",)),
            "owner_role must differ from every migration role",
        ),
        (
            _sql_args(owner="shared", runtimes=("shared",)),
            "owner_role must not also be a runtime role",
        ),
        (
            _sql_args(migrations=("both",), runtimes=("both",)),
            "runtime roles must not also be migration roles",
        ),
        (_sql_args(runtimes=("",)), "runtime_roles must not be empty"),
    ],
    ids=[
        "invalid-schema",
        "empty-owner",
        "overlong-owner",
        "owner-in-migrations",
        "owner-in-runtimes",
        "runtime-in-migrations",
        "empty-runtime",
    ],
)
def test_roles_sql_rejects_invalid_identifiers_and_role_overlaps(
    monkeypatch: pytest.MonkeyPatch, args: list[str], fragment: str
) -> None:
    def _refuse_connect(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("invalid identifiers must fail before any connection")

    monkeypatch.setattr(asyncpg, "connect", _refuse_connect)

    result = _invoke_roles(*args)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit)
    assert fragment in plain_cli_output(result.stderr)


# ── Credential-safe failure paths ───────────────────────────────────────


@pytest.mark.parametrize("command", ["apply", "verify"])
def test_roles_commands_reject_invalid_provider_without_leaking_credentials(
    monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    secret = "super-secret-password"
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", f"postgresql://svc:{secret}@db.internal:5432/taskq")
    result = _invoke_roles(
        command,
        "--schema",
        "taskq",
        "--owner-role",
        "owner",
        "--migration-role",
        "migrate",
        "--runtime-role",
        "runtime",
        "--pg-credential-provider",
        "no.such.module:missing",
    )

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit)
    stderr = plain_cli_output(result.stderr)
    assert "--pg-credential-provider" in stderr
    assert "no.such.module" in stderr
    assert secret not in result.output


@pytest.mark.parametrize("command", ["apply", "verify"])
def test_roles_commands_scrub_provider_factory_failures(command: str) -> None:
    result = _invoke_roles(
        command,
        "--schema",
        "taskq",
        "--owner-role",
        "owner",
        "--migration-role",
        "migrate",
        "--runtime-role",
        "runtime",
        "--pg-credential-provider",
        f"{__name__}:make_unavailable_provider",
    )

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit)
    assert "vault request failed" in plain_cli_output(result.stderr)
    assert "super-secret-password" not in result.output
    assert "postgresql://svc:super-secret-password@db.internal/taskq" not in result.output


@pytest.mark.parametrize("command", ["apply", "verify"])
def test_roles_commands_fail_closed_on_unreachable_database_without_leaking_credentials(
    monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    secret = "super-secret-password"
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", f"postgresql://svc:{secret}@127.0.0.1:1/taskq")
    result = _invoke_roles(
        command,
        "--schema",
        "taskq",
        "--owner-role",
        "owner",
        "--migration-role",
        "migrate",
        "--runtime-role",
        "runtime",
    )

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit)
    assert f"taskq roles {command} failed:" in plain_cli_output(result.stderr)
    assert secret not in result.output


# ── Real-PostgreSQL role lifecycle ──────────────────────────────────────


@dataclass(frozen=True, slots=True)
class _RoleEnvironment:
    admin: asyncpg.Connection
    admin_dsn: str
    schema: str
    owner_role: str
    migration_roles: tuple[str, str]
    runtime_role: str


@asynccontextmanager
async def _role_environment(admin_dsn: str) -> AsyncGenerator[_RoleEnvironment, None]:
    admin = await asyncpg.connect(admin_dsn)
    suffix = new_base62(10).lower()
    schema = f"tq_cli_{suffix}"
    owner = f"tq-cli-owner-{suffix}"
    migrate_one = f"Svc.CliMigrate1@corp-{suffix}"
    migrate_two = f"Svc.CliMigrate2@corp-{suffix}"
    runtime = f"Runtime.Cli@corp-{suffix}"
    roles = [owner, migrate_one, migrate_two, runtime]
    env = _RoleEnvironment(
        admin=admin,
        admin_dsn=admin_dsn,
        schema=schema,
        owner_role=owner,
        migration_roles=(migrate_one, migrate_two),
        runtime_role=runtime,
    )
    try:
        await _create_role(admin, owner)
        for role in (migrate_one, migrate_two, runtime):
            await _create_role(admin, role, login=True)
        yield env
    finally:
        try:
            await _drop_schemas_and_roles(admin, [schema], roles)
        finally:
            await admin.close()


def _with_sslmode_disable(dsn: str) -> str:
    """The disposable container serves no TLS; provider connections enforce sslmode."""
    parts = urlsplit(dsn)
    query = f"{parts.query}&sslmode=disable" if parts.query else "sslmode=disable"
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


def _point_cli_at(monkeypatch: pytest.MonkeyPatch, env: _RoleEnvironment) -> None:
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", env.admin_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", env.schema)


def _mutation_values(env: _RoleEnvironment) -> dict[str, str]:
    return {
        "schema_q": _q(env.schema),
        "owner_q": _q(env.owner_role),
        "migration_q": _q(env.migration_roles[0]),
        "runtime_q": _q(env.runtime_role),
        "schema": env.schema,
        "owner": env.owner_role,
        "migration": env.migration_roles[0],
        "runtime": env.runtime_role,
    }


@pytest.mark.integration
async def test_apply_and_verify_round_trip_rerun_and_narrowings(
    role_admin_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        await _create_minimal_schema(env.admin, env.schema)
        _point_cli_at(monkeypatch, env)

        applied = await _run_roles(*_command_args("apply", env, include_schema=False))
        assert applied.exit_code == 0, applied.output
        summary = plain_cli_output(applied.stdout)
        assert f"schema {env.schema}" in summary
        assert env.owner_role in summary

        rerun = await _run_roles(*_command_args("apply", env, include_schema=False))
        assert rerun.exit_code == 0, rerun.output

        verified = await _run_roles(*_command_args("verify", env, include_schema=False))
        assert verified.exit_code == 0, verified.output
        assert "verification passed" in plain_cli_output(verified.stdout)

        json_result = await _run_roles(
            *_command_args("verify", env, include_schema=False, extra=("--json",))
        )
        assert json_result.exit_code == 0, json_result.output
        document = json.loads(json_result.stdout)
        assert document["ok"] is True
        assert document["findings"] == []

        for narrowed in (
            {"exclude_workflows": True},
            {"exclude_leader": True},
        ):
            narrowed_apply = await _run_roles(*_command_args("apply", env, **narrowed))
            assert narrowed_apply.exit_code == 0, narrowed_apply.output
            narrowed_verify = await _run_roles(
                *_command_args("verify", env, extra=("--json",), **narrowed)
            )
            assert narrowed_verify.exit_code == 0, narrowed_verify.output
            assert json.loads(narrowed_verify.stdout)["ok"] is True


@pytest.mark.parametrize(
    "variable",
    ["TASKQ_ROLES_EXCLUDE_WORKFLOWS", "TASKQ_ROLES_EXCLUDE_LEADER"],
)
def test_narrowed_deployment_script_rejects_invalid_exclusion_boolean(
    variable: str, tmp_path: Path
) -> None:
    taskq = tmp_path / "taskq"
    taskq.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    taskq.chmod(0o755)
    env = {
        "PATH": f"{tmp_path}{os.pathsep}/usr/bin{os.pathsep}/bin",
        variable: "1",
    }

    completed = subprocess.run(  # noqa: S603  # Why: fixed repository script and argv, no untrusted shell input.
        ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / "deploy_narrowed_roles.sh")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert completed.returncode == 1
    assert f"{variable} must be true or false" in completed.stderr


def test_narrowed_deployment_script_keeps_dsn_out_of_process_arguments(
    tmp_path: Path,
) -> None:
    argv_log = tmp_path / "process-argv"
    secret = "deployment-password"
    taskq = tmp_path / "taskq"
    taskq.write_text(
        '#!/bin/bash\nprintf \'%s\\n\' "$@" >> "$PROCESS_ARGV_LOG"\n',
        encoding="utf-8",
    )
    taskq.chmod(0o755)

    completed = subprocess.run(  # noqa: S603  # Why: fixed repository script and argv, no untrusted shell input.
        ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / "deploy_narrowed_roles.sh")],
        env={
            "PATH": f"{tmp_path}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "PROCESS_ARGV_LOG": str(argv_log),
            "TASKQ_PG_DSN_DIRECT": f"postgresql://svc:{secret}@db.internal/taskq",
            "TASKQ_ROLES_PG_DSN_DIRECT": f"postgresql://admin:{secret}@db.internal/taskq",
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
    assert argv_log.exists(), "the deployment script never invoked taskq"
    process_arguments_text = argv_log.read_text(encoding="utf-8")
    process_arguments = process_arguments_text.splitlines()
    # All four taskq steps ran (apply, migrate, apply, verify)...
    assert process_arguments.count("apply") == 2, process_arguments
    assert process_arguments.count("migrate") == 1, process_arguments
    assert process_arguments.count("verify") == 1, process_arguments
    # ...and no DSN reached any child process's argv, including inside an argument.
    assert secret not in process_arguments_text
    assert "postgresql://" not in process_arguments_text


def test_narrowed_deployment_script_allows_both_exclusions_disabled(tmp_path: Path) -> None:
    taskq = tmp_path / "taskq"
    taskq.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    taskq.chmod(0o755)
    env = {
        "PATH": f"{tmp_path}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "TASKQ_ROLES_EXCLUDE_WORKFLOWS": "false",
        "TASKQ_ROLES_EXCLUDE_LEADER": "false",
    }

    completed = subprocess.run(  # noqa: S603  # Why: fixed repository script and argv, no untrusted shell input.
        ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / "deploy_narrowed_roles.sh")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr


@pytest.mark.integration
async def test_narrowed_deployment_script_bootstraps_a_fresh_schema_with_separate_identities(
    role_admin_dsn: str,
    role_container: Any,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        migration_role = env.migration_roles[0]
        role_admin = env.migration_roles[1]
        examples = _DATABASE_ROLE_EXAMPLES
        child_env = os.environ.copy()
        child_env.update(
            {
                "TASKQ_SCHEMA_NAME": env.schema,
                "TASKQ_OWNER_ROLE": env.owner_role,
                "TASKQ_MIGRATION_ROLES": migration_role,
                "TASKQ_RUNTIME_ROLES": env.runtime_role,
            }
        )
        docker = shutil.which("docker")
        assert docker is not None
        container_id = role_container.get_container_id()
        bootstrap_sql = await asyncio.to_thread(
            (examples / "bootstrap_roles_and_search_path.sql").read_text, encoding="utf-8"
        )
        bootstrap = await asyncio.to_thread(
            subprocess.run,
            [
                docker,
                "exec",
                "-i",
                "-e",
                f"TASKQ_SCHEMA_NAME={env.schema}",
                "-e",
                f"TASKQ_OWNER_ROLE={env.owner_role}",
                "-e",
                f"TASKQ_MIGRATION_ROLES={migration_role}",
                "-e",
                f"TASKQ_RUNTIME_ROLES={env.runtime_role}",
                container_id,
                "psql",
                "-U",
                "taskq",
                "-d",
                "taskq",
                "-v",
                "ON_ERROR_STOP=1",
            ],
            input=bootstrap_sql,
            env=child_env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert bootstrap.returncode == 0, bootstrap.stdout + bootstrap.stderr
        await env.admin.execute(
            f"GRANT CREATE ON DATABASE {_q(urlsplit(env.admin_dsn).path.removeprefix('/'))} "
            f"TO {_q(role_admin)}"
        )
        await env.admin.execute(
            f"GRANT {_q(env.owner_role)} TO {_q(role_admin)} "
            "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
        )
        await env.admin.execute(
            f"GRANT {_q(migration_role)} TO {_q(role_admin)} WITH INHERIT TRUE, SET TRUE"
        )
        await env.admin.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
        child_env.update(
            {
                "TASKQ_PG_DSN_DIRECT": _with_sslmode_disable(
                    _dsn_for_role(env.admin_dsn, migration_role)
                ),
                "TASKQ_ROLES_PG_DSN_DIRECT": _with_sslmode_disable(
                    _dsn_for_role(env.admin_dsn, role_admin)
                ),
                "TASKQ_PG_CREDENTIAL_PROVIDER": (
                    "test_cli_roles:make_migration_environment_provider"
                ),
                "TASKQ_ROLES_PG_CREDENTIAL_PROVIDER": (
                    "test_cli_roles:make_role_admin_environment_provider"
                ),
                "TASKQ_TEST_MIGRATION_USERNAME": migration_role,
                "TASKQ_TEST_ROLE_ADMIN_USERNAME": role_admin,
                "TASKQ_ROLES_EXCLUDE_WORKFLOWS": "true",
            }
        )
        child_env["PYTHONPATH"] = str(_TESTS_DIR) + (
            os.pathsep + child_env["PYTHONPATH"] if child_env.get("PYTHONPATH") else ""
        )
        script = examples / "deploy_narrowed_roles.sh"

        completed = await asyncio.to_thread(
            subprocess.run,
            ["/bin/bash", str(script)],
            env=child_env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )

        assert completed.returncode == 0, completed.stdout + completed.stderr
        assert await env.admin.fetchval(
            "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1", env.schema
        )


@pytest.mark.integration
async def test_apply_and_verify_use_and_release_credential_provider(
    role_admin_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        await _create_minimal_schema(env.admin, env.schema)
        _point_cli_at(monkeypatch, env)
        monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", _with_sslmode_disable(env.admin_dsn))
        parts = urlsplit(env.admin_dsn)
        provider = _ClosingProvider(unquote(parts.password or ""))
        _PROVIDER.append(provider)
        try:
            monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", _PROVIDER_REF)
            applied = await _run_roles(*_command_args("apply", env))
            assert applied.exit_code == 0, applied.output
            assert provider.calls > 0
            assert provider.close_calls == 1

            verified = await _run_roles(
                *_command_args(
                    "verify",
                    env,
                    extra=("--pg-credential-provider", _PROVIDER_REF),
                )
            )
            assert verified.exit_code == 0, verified.output
            assert provider.close_calls == 2

            await env.admin.execute(
                f"REVOKE SELECT ON TABLE {_q(env.schema)}.jobs FROM {_q(env.runtime_role)}"  # noqa: S608  # Why: schema and role are fixture-generated identifiers quoted by _q.
            )
            failed = await _run_roles(
                *_command_args(
                    "verify",
                    env,
                    extra=("--pg-credential-provider", _PROVIDER_REF),
                )
            )
            assert failed.exit_code == 1, failed.output
            assert provider.close_calls == 3
        finally:
            _PROVIDER.clear()


@dataclass(frozen=True, slots=True)
class _MutationCase:
    """One catalog sabotage and the finding fragment the CLI must report."""

    mutation: str
    expected: str


_MISSING_PRIVILEGE_CASES = (
    _MutationCase(
        "REVOKE USAGE ON SCHEMA {schema_q} FROM {runtime_q};",
        "is missing USAGE on schema {schema}",
    ),
    _MutationCase(
        "REVOKE SELECT ON TABLE {schema_q}.jobs FROM {runtime_q};",
        "is missing SELECT on table {schema}.jobs",
    ),
    _MutationCase(
        "REVOKE USAGE ON SEQUENCE {schema_q}.wf_seq FROM {runtime_q};",
        "is missing USAGE on sequence {schema}.wf_seq",
    ),
    _MutationCase(
        "REVOKE EXECUTE ON FUNCTION {schema_q}.runtime_constant() FROM {runtime_q};"
        " REVOKE EXECUTE ON FUNCTION {schema_q}.runtime_constant() FROM PUBLIC;",
        "is missing EXECUTE on function {schema}.runtime_constant()",
    ),
    _MutationCase(
        "REVOKE USAGE ON TYPE {schema_q}.job_status FROM {runtime_q};"
        " REVOKE USAGE ON TYPE {schema_q}.job_status FROM PUBLIC;",
        "is missing USAGE on type {schema}.job_status",
    ),
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
        "REVOKE SELECT ON TABLES FROM {runtime_q};",
        "is missing default SELECT on TABLES in schema {schema} for grantor role {owner}",
    ),
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
        "REVOKE EXECUTE ON FUNCTIONS FROM {runtime_q};",
        "is missing default EXECUTE on FUNCTIONS in schema {schema} for grantor role {migration}",
    ),
)


_FORBIDDEN_EXISTING_CASES = (
    _MutationCase(
        "GRANT CREATE ON SCHEMA {schema_q} TO {runtime_q};",
        "must not have CREATE on schema {schema}",
    ),
    _MutationCase(
        "GRANT TRUNCATE ON TABLE {schema_q}.jobs TO {runtime_q};",
        "must not have TRUNCATE on table {schema}.jobs",
    ),
    _MutationCase(
        "GRANT REFERENCES ON TABLE {schema_q}.jobs TO {runtime_q};",
        "must not have REFERENCES on table {schema}.jobs",
    ),
    _MutationCase(
        "GRANT TRIGGER ON TABLE {schema_q}.jobs TO {runtime_q};",
        "must not have TRIGGER on table {schema}.jobs",
    ),
    _MutationCase(
        "GRANT MAINTAIN ON TABLE {schema_q}.jobs TO {runtime_q};",
        "must not have MAINTAIN on table {schema}.jobs",
    ),
    _MutationCase(
        "GRANT INSERT ON TABLE {schema_q}.schema_migrations TO {runtime_q};",
        "must not have INSERT on table {schema}.schema_migrations",
    ),
    _MutationCase(
        "GRANT UPDATE ON TABLE {schema_q}.schema_migrations TO {runtime_q};",
        "must not have UPDATE on table {schema}.schema_migrations",
    ),
    _MutationCase(
        "GRANT DELETE ON TABLE {schema_q}.schema_migrations TO {runtime_q};",
        "must not have DELETE on table {schema}.schema_migrations",
    ),
    _MutationCase(
        "GRANT INSERT ON TABLE {schema_q}.jobs_view TO {runtime_q};",
        "must not have INSERT on view {schema}.jobs_view",
    ),
    _MutationCase(
        "GRANT UPDATE ON TABLE {schema_q}.jobs_mv TO {runtime_q};",
        "must not have UPDATE on view {schema}.jobs_mv",
    ),
    _MutationCase(
        "GRANT UPDATE ON SEQUENCE {schema_q}.wf_seq TO {runtime_q};",
        "must not have UPDATE on sequence {schema}.wf_seq",
    ),
    _MutationCase(
        "GRANT {owner_q} TO {runtime_q};",
        "must not be a member of owner role {owner}",
    ),
    _MutationCase(
        "GRANT CREATE ON SCHEMA {schema_q} TO {runtime_q};"
        " ALTER TABLE {schema_q}.jobs OWNER TO {runtime_q};",
        "runtime role {runtime} must not own relation {schema}.jobs",
    ),
    _MutationCase(
        "ALTER TABLE {schema_q}.jobs OWNER TO {migration_q};",
        "relation {schema}.jobs is owned by role {migration}, expected owner role {owner}",
    ),
)


_FORBIDDEN_DEFAULT_CASES = (
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
        "GRANT TRUNCATE ON TABLES TO {runtime_q};",
        "must not have default TRUNCATE on TABLES in schema {schema} for grantor role {owner}",
    ),
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
        "GRANT REFERENCES ON TABLES TO {runtime_q};",
        "must not have default REFERENCES on TABLES in schema {schema} for grantor role {owner}",
    ),
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
        "GRANT TRIGGER ON TABLES TO {runtime_q};",
        "must not have default TRIGGER on TABLES in schema {schema} for grantor role {migration}",
    ),
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
        "GRANT MAINTAIN ON TABLES TO {runtime_q};",
        "must not have default MAINTAIN on TABLES in schema {schema} for grantor role {owner}",
    ),
    _MutationCase(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
        "GRANT UPDATE ON SEQUENCES TO {runtime_q};",
        "must not have default UPDATE on SEQUENCES in schema {schema} for grantor role {migration}",
    ),
)


async def _verify_cli_reports_finding(
    env: _RoleEnvironment,
    *,
    mutation: _MutationCase,
    flags: Sequence[str] = (),
) -> None:
    substitutions = _mutation_values(env)
    await env.admin.execute(mutation.mutation.format(**substitutions))
    expected_message = mutation.expected.format(**substitutions)
    verify_args = [*_command_args("verify", env), *flags]

    human = await _run_roles(*verify_args)
    assert human.exit_code == 1, human.output
    assert isinstance(human.exception, SystemExit)
    assert expected_message in plain_cli_output(human.stderr)

    machine = await _run_roles(*verify_args, "--json")
    assert machine.exit_code == 1, machine.output
    assert isinstance(machine.exception, SystemExit)
    document = json.loads(machine.stdout)
    assert document["ok"] is False
    assert any(expected_message in finding["message"] for finding in document["findings"]), (
        document["findings"]
    )


async def _reset_baseline(env: _RoleEnvironment, *, flags: Sequence[str] = ()) -> None:
    reset = await _run_roles(*_command_args("apply", env), *flags)
    assert reset.exit_code == 0, reset.output


@pytest.mark.integration
async def test_verify_cli_fails_closed_on_missing_required_privileges(
    role_admin_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        await _create_minimal_schema(env.admin, env.schema)
        _point_cli_at(monkeypatch, env)
        await _reset_baseline(env)

        for case in _MISSING_PRIVILEGE_CASES:
            await _verify_cli_reports_finding(env, mutation=case)
            await _reset_baseline(env)


@pytest.mark.integration
async def test_verify_cli_fails_closed_on_forbidden_existing_object_privileges(
    role_admin_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        await _create_minimal_schema(env.admin, env.schema)
        _point_cli_at(monkeypatch, env)
        await _reset_baseline(env)

        for case in _FORBIDDEN_EXISTING_CASES:
            await _verify_cli_reports_finding(env, mutation=case)
            await _reset_baseline(env)


@pytest.mark.integration
async def test_verify_cli_fails_closed_on_forbidden_default_acl_privileges(
    role_admin_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        await _create_minimal_schema(env.admin, env.schema)
        _point_cli_at(monkeypatch, env)
        await _reset_baseline(env)

        for case in _FORBIDDEN_DEFAULT_CASES:
            await _verify_cli_reports_finding(env, mutation=case)
            await _reset_baseline(env)

        excluded_table = _MutationCase(
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT SELECT ON TABLES TO {runtime_q};",
            "must not have default SELECT on TABLES in schema {schema} for grantor role {owner}",
        )
        excluded_sequence = _MutationCase(
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT SELECT ON SEQUENCES TO {runtime_q};",
            "must not have default SELECT on SEQUENCES in schema {schema} for grantor role {owner}",
        )

        workflow_flags = ("--exclude-workflows",)
        await _reset_baseline(env, flags=workflow_flags)
        await _verify_cli_reports_finding(env, mutation=excluded_table, flags=workflow_flags)
        await _reset_baseline(env, flags=workflow_flags)
        await _verify_cli_reports_finding(env, mutation=excluded_sequence, flags=workflow_flags)
        await _reset_baseline(env, flags=workflow_flags)

        leader_flags = ("--exclude-leader",)
        await _reset_baseline(env, flags=leader_flags)
        await _verify_cli_reports_finding(env, mutation=excluded_table, flags=leader_flags)


@pytest.mark.integration
async def test_apply_cli_fails_closed_on_missing_role_without_leaking_credentials(
    role_admin_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        _point_cli_at(monkeypatch, env)
        missing_owner = f"{env.owner_role}-missing"
        result = await _run_roles(
            "apply",
            "--schema",
            env.schema,
            "--owner-role",
            missing_owner,
            "--migration-role",
            env.migration_roles[0],
            "--runtime-role",
            env.runtime_role,
        )

        assert result.exit_code == 1, result.output
        assert isinstance(result.exception, SystemExit)
        stderr = plain_cli_output(result.stderr)
        assert "taskq roles apply failed" in stderr
        assert missing_owner in stderr
        parts = urlsplit(env.admin_dsn)
        userinfo = f"{unquote(parts.username or '')}:{unquote(parts.password or '')}@"
        assert env.admin_dsn not in result.output
        assert userinfo not in result.output


def test_roles_cli_validates_schema_consistently_before_connection_settings() -> None:
    overlong_schema = "t" + "x" * 63
    sql_overlong = _invoke_roles(*_sql_args(schema=overlong_schema))
    assert sql_overlong.exit_code == 1
    assert "invalid role baseline configuration:" in plain_cli_output(sql_overlong.stderr)

    for command in ("apply", "verify"):
        bad_schema = _invoke_roles(
            command,
            "--schema",
            "1bad",
            "--owner-role",
            "taskq_owner",
            "--migration-role",
            "taskq_migrate",
            "--runtime-role",
            "taskq_runtime",
        )
        assert bad_schema.exit_code == 1
        assert "invalid role baseline configuration:" in plain_cli_output(bad_schema.stderr)


def test_example_scripts_preserve_dotenv_schema_and_direct_dsn(tmp_path: Path) -> None:
    log_path = tmp_path / "taskq-calls.jsonl"
    stub = tmp_path / "taskq"
    stub.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "with open(os.environ['TASKQ_CALL_LOG'], 'a', encoding='utf-8') as fh:\n"
        "    fh.write(json.dumps({\n"
        "        'argv': sys.argv[1:],\n"
        "        'has_schema': 'TASKQ_SCHEMA_NAME' in os.environ,\n"
        "        'has_direct_dsn': 'TASKQ_PG_DSN_DIRECT' in os.environ,\n"
        "    }) + '\\n')\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    psql_stub = tmp_path / "psql"
    psql_stub.write_text("#!/bin/sh\ncat > /dev/null\n", encoding="utf-8")
    psql_stub.chmod(0o755)
    base_env = {
        "PATH": f"{tmp_path}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "TASKQ_CALL_LOG": str(log_path),
    }

    scripts = (
        "apply_roles_baseline.sh",
        "verify_roles_baseline.sh",
        "apply_roles_sql_with_psql.sh",
        "verify_roles_sql_with_psql.sh",
        "deploy_narrowed_roles.sh",
    )
    for script_name in scripts:
        env = dict(base_env)
        if script_name in ("apply_roles_sql_with_psql.sh", "verify_roles_sql_with_psql.sh"):
            # The psql wrappers fail closed without an exported connection
            # target; an exported PGSERVICE satisfies that guard without a
            # DSN, so the stub pipeline still runs end to end.
            env["PGSERVICE"] = "taskq-examples"
        completed = subprocess.run(  # noqa: S603  # Why: fixed repository script and argv, no untrusted shell input.
            ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / script_name)],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr

    calls = [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    # apply + verify + sql-apply + sql-verify + deploy's apply/migrate/apply/verify.
    assert len(calls) == 8, calls
    for call in calls:
        assert "--schema" not in call["argv"], call
        assert not call["has_schema"], call
        assert not call["has_direct_dsn"], call


_PSQL_WRAPPER_SCRIPTS = (
    "apply_roles_sql_with_psql.sh",
    "verify_roles_sql_with_psql.sh",
)


@pytest.mark.parametrize("script_name", _PSQL_WRAPPER_SCRIPTS)
def test_psql_wrapper_resolves_connection_only_from_exported_shell_environment(
    script_name: str,
    tmp_path: Path,
) -> None:
    dotenv_dir = tmp_path / "dotenv"
    dotenv_dir.mkdir()
    secret = "dummy-secret-password"
    schema = "tq_psql_guard"
    (dotenv_dir / ".env").write_text(
        f"TASKQ_SCHEMA_NAME={schema}\n"
        f"TASKQ_PG_DSN_DIRECT=postgresql://taskq:{secret}@localhost:5432/taskq\n",
        encoding="utf-8",
    )
    psql_log = tmp_path / "psql-calls.jsonl"
    psql_stub = tmp_path / "psql"
    psql_stub.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "call = {'argv': sys.argv[1:], 'sql': sys.stdin.read()}\n"
        "with Path(sys.argv[0]).parent.joinpath('psql-calls.jsonl').open("
        "'a', encoding='utf-8') as fh:\n"
        "    fh.write(json.dumps(call) + '\\n')\n",
        encoding="utf-8",
    )
    psql_stub.chmod(0o755)
    venv_bin = str(Path(sys.executable).parent)
    child_env = {
        "PATH": f"{tmp_path}{os.pathsep}{venv_bin}",
        "DOTENV_DIR": str(dotenv_dir),
    }

    def run_wrapper(
        overrides: dict[str, str],
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603  # Why: fixed repository script and argv, no untrusted shell input.
            ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / script_name)],
            env={**child_env, **overrides},
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )

    def psql_calls() -> list[dict[str, Any]]:
        return [
            json.loads(line)
            for line in psql_log.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    # Fail-closed: .env holds the schema and a DSN, but the wrapper reads the
    # psql connection only from the exported shell environment, so with no
    # connection target it refuses before invoking taskq or psql and never
    # leaks the .env secret.
    fail_closed = run_wrapper({})
    assert fail_closed.returncode != 0, fail_closed.stdout
    assert "no connection target is exported" in fail_closed.stderr
    assert secret not in fail_closed.stdout + fail_closed.stderr
    assert not psql_log.exists()

    # Exported PGSERVICE: the pipeline runs, taskq still resolves the schema
    # from .env, and psql receives no -d, keeping .env credentials off argv.
    via_service = run_wrapper({"PGSERVICE": "taskq-guard"})
    assert via_service.returncode == 0, via_service.stdout + via_service.stderr
    service_calls = psql_calls()
    assert len(service_calls) == 1, service_calls
    assert service_calls[0]["argv"] == ["-X", "-v", "ON_ERROR_STOP=1"]
    assert schema in str(service_calls[0]["sql"])
    assert secret not in via_service.stdout + via_service.stderr

    # Exported password-free DSN: psql is pointed at it explicitly.
    psql_log.unlink()
    dsn = "postgresql://taskq@localhost:5432/taskq"
    via_dsn = run_wrapper({"TASKQ_PG_DSN_DIRECT": dsn})
    assert via_dsn.returncode == 0, via_dsn.stdout + via_dsn.stderr
    dsn_calls = psql_calls()
    assert len(dsn_calls) == 1, dsn_calls
    assert "-d" in dsn_calls[0]["argv"]
    assert dsn in dsn_calls[0]["argv"]
    assert schema in str(dsn_calls[0]["sql"])


@pytest.mark.parametrize("script_name", _PSQL_WRAPPER_SCRIPTS)
def test_psql_wrapper_pipeline_propagates_taskq_failure(
    script_name: str,
    tmp_path: Path,
) -> None:
    sentinel = "taskq-sentinel-render-failure"
    taskq_stub = tmp_path / "taskq"
    taskq_stub.write_text(
        f"#!/bin/sh\necho '{sentinel}' >&2\nexit 1\n",
        encoding="utf-8",
    )
    taskq_stub.chmod(0o755)
    psql_stub = tmp_path / "psql"
    psql_stub.write_text("#!/bin/sh\ncat > /dev/null\nexit 0\n", encoding="utf-8")
    psql_stub.chmod(0o755)

    completed = subprocess.run(  # noqa: S603  # Why: fixed repository script and argv, no untrusted shell input.
        ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / script_name)],
        env={
            "PATH": f"{tmp_path}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "PGSERVICE": "taskq-pipefail",
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    # The producer's failure and its message must surface: without pipefail
    # the pipeline would report psql's exit status and lose the taskq error.
    assert completed.returncode != 0, completed.stdout
    assert sentinel in completed.stderr


@pytest.mark.integration
async def test_example_scripts_honor_dotenv_schema_and_direct_dsn(
    role_admin_dsn: str,
    tmp_path: Path,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        dotenv_dir = tmp_path / "dotenv"
        dotenv_dir.mkdir()
        (dotenv_dir / ".env").write_text(
            f"TASKQ_SCHEMA_NAME={env.schema}\nTASKQ_PG_DSN_DIRECT={env.admin_dsn}\n",
            encoding="utf-8",
        )
        venv_bin = str(Path(sys.executable).parent)
        existing_path = os.environ.get("PATH", "")
        child_env = {
            "PATH": f"{venv_bin}{os.pathsep}{existing_path}" if existing_path else venv_bin,
            "DOTENV_DIR": str(dotenv_dir),
            "TASKQ_OWNER_ROLE": env.owner_role,
            "TASKQ_MIGRATION_ROLES": env.migration_roles[0],
            "TASKQ_RUNTIME_ROLES": env.runtime_role,
        }
        for script_name in ("apply_roles_baseline.sh", "verify_roles_baseline.sh"):
            completed = await asyncio.to_thread(
                subprocess.run,  # Why: fixed repository script and argv, no untrusted shell input.
                ["/bin/bash", str(_DATABASE_ROLE_EXAMPLES / script_name)],
                env=child_env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            assert completed.returncode == 0, completed.stdout + completed.stderr

        # The schema named in .env — not the taskq default — was applied and
        # verifies, proving the scripts left resolution to taskq.
        assert await env.admin.fetchval(
            "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1", env.schema
        )


def _roles_cli_error_with_context() -> asyncpg.LockNotAvailableError:
    return asyncpg.LockNotAvailableError.new(
        {
            "M": "canceling statement due to lock timeout",
            "W": 'SQL statement "ALTER TABLE tq.jobs OWNER TO tq_owner"\n'
            "DETAIL:  leaked token postgresql://svc:super-secret-password@db.internal/tq\n"
            "PL/pgSQL function inline_code_block line 204 at EXECUTE",
            "C": "55P03",
        }
    )


def test_roles_error_context_is_scrubbed_and_bounded() -> None:
    rendered = _safe_error(_roles_cli_error_with_context())

    assert "canceling statement due to lock timeout" in rendered
    assert "CONTEXT:" in rendered
    assert 'SQL statement "ALTER TABLE tq.jobs OWNER TO tq_owner"' in rendered
    # The URI password is masked and the DETAIL payload is dropped.
    assert "super-secret-password" not in rendered
    assert "DETAIL:" not in rendered

    overlong = _safe_error(
        asyncpg.LockNotAvailableError.new(
            {
                "M": "canceling statement due to lock timeout",
                "W": "W" * 5000,
                "C": "55P03",
            }
        )
    )
    assert "more characters)" in overlong
    assert len(overlong) < 2500

    # Non-asyncpg exceptions and asyncpg errors without a CONTEXT keep the
    # plain scrubbed message; no unrelated attribute is ever read.
    assert "CONTEXT:" not in _safe_error(RuntimeError("vault request failed"))
    assert "CONTEXT:" not in _safe_error(
        asyncpg.LockNotAvailableError.new({"M": "lock timeout", "C": "55P03"})
    )


@pytest.mark.integration
async def test_roles_apply_reports_blocked_ddl_from_asyncpg_context(
    role_admin_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        q = _q(env.schema)
        await env.admin.execute(f"CREATE SCHEMA {q} AUTHORIZATION {_q(env.owner_role)}")
        # The migration identity has not been granted owner membership yet
        # (the CLI apply does that), so it needs schema CREATE to create the
        # table whose ownership apply will normalize.
        await env.admin.execute(
            f"GRANT CREATE, USAGE ON SCHEMA {q} TO {_q(env.migration_roles[0])}"
        )
        migration_conn = await asyncpg.connect(_dsn_for_role(env.admin_dsn, env.migration_roles[0]))
        try:
            await migration_conn.execute(
                f"CREATE TABLE {q}.jobs (id bigint PRIMARY KEY, queue text)"
            )
        finally:
            await migration_conn.close()

        # A dedicated login role whose session default is a fast lock timeout
        # stands in for the CLI connection; it can run apply through its
        # memberships in the owner and migration roles.
        locky = f"lock-timeout-admin-{env.schema.removeprefix('tq_cli_')}"
        locky_dsn = _dsn_for_role(env.admin_dsn, locky)
        await _create_role(env.admin, locky, login=True)
        await env.admin.execute(
            f"GRANT {_q(env.owner_role)} TO {_q(locky)} WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
        )
        await env.admin.execute(
            f"GRANT {_q(env.migration_roles[0])} TO {_q(locky)} WITH INHERIT TRUE, SET TRUE"
        )
        await env.admin.execute(f"ALTER ROLE {_q(locky)} SET lock_timeout = '50ms'")
        try:
            holder = await asyncpg.connect(env.admin_dsn)
            try:
                async with holder.transaction():
                    await holder.execute(f"LOCK TABLE {q}.jobs IN ACCESS SHARE MODE")

                    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", locky_dsn)
                    monkeypatch.setenv("TASKQ_SCHEMA_NAME", env.schema)
                    result = await _run_roles(
                        "apply",
                        "--owner-role",
                        env.owner_role,
                        "--migration-role",
                        env.migration_roles[0],
                        "--runtime-role",
                        env.runtime_role,
                    )
            finally:
                await holder.close()

            assert result.exit_code == 1, result.output
            stderr = plain_cli_output(result.stderr)
            assert "taskq roles apply failed:" in stderr
            # The failing DDL statement and its object are named from the
            # asyncpg CONTEXT field, which str(exc) does not carry.
            assert "CONTEXT:" in stderr
            assert "ALTER TABLE" in stderr
            assert env.schema in stderr
            assert "jobs" in stderr
            assert locky_dsn not in result.output
        finally:
            await _drop_schemas_and_roles(env.admin, [], [locky])
