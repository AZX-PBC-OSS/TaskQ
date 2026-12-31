"""Real-PostgreSQL tests for the packaged role baseline and verifier.

Every test provisions a disposable schema and uniquely named non-superuser
roles on the module's disposable role container, then drops the schema and
roles in ``finally`` cleanup. The baseline is exercised against the real
bundled migrations for fresh, post-phase, multi-identity, and existing-schema
adoption scenarios; the fail-closed verifier matrix runs over a compact
schema carrying every object class the verifier inspects.
"""

from __future__ import annotations

import asyncio
import shutil
import subprocess
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import asyncpg
import pytest

from taskq._ids import new_base62
from taskq.migrate import Phase, apply_pending
from taskq.roles import (
    RoleBaselineConfig,
    apply_role_baseline,
    render_role_baseline_sql,
    render_verify_baseline_sql,
    verify_role_baseline,
)
from taskq.roles._render import packaged_sql, settings_pairs
from tests._role_test_helpers import (
    _ROLE_PASSWORD,
    _create_minimal_schema,
    _create_role,
    _drop_schemas_and_roles,
    _dsn_for_database,
    _dsn_for_role,
    _grant_create_on_database,
    _q,
)

pytestmark = pytest.mark.integration

_EXAMPLES_DIR = Path(__file__).resolve().parents[1] / "examples" / "database_roles"


@dataclass(frozen=True, slots=True)
class _RoleEnvironment:
    admin: asyncpg.Connection
    admin_dsn: str
    password: str
    schema: str
    owner_role: str
    migration_role: str
    second_migration_role: str
    runtime_role: str

    def config(
        self,
        *,
        schema: str | None = None,
        owner_role: str | None = None,
        migration_roles: Sequence[str] | None = None,
        runtime_roles: Sequence[str] | None = None,
        exclude_workflows: bool = False,
        exclude_leader: bool = False,
    ) -> RoleBaselineConfig:
        return RoleBaselineConfig(
            schema=self.schema if schema is None else schema,
            owner_role=self.owner_role if owner_role is None else owner_role,
            migration_roles=(
                (self.migration_role,) if migration_roles is None else migration_roles
            ),
            runtime_roles=((self.runtime_role,) if runtime_roles is None else runtime_roles),
            exclude_workflows=exclude_workflows,
            exclude_leader=exclude_leader,
        )


@asynccontextmanager
async def _role_environment(admin_dsn: str) -> AsyncGenerator[_RoleEnvironment]:
    admin = await asyncpg.connect(admin_dsn)
    suffix = new_base62(10).lower()
    schema = f"tq_roles_{suffix}"
    owner = f"tq-owner-{suffix}"
    migrate_one = f"Svc.Migrate1@corp-{suffix}"
    migrate_two = f"Svc.Migrate2@corp-{suffix}"
    runtime = f"Runtime.User@corp-{suffix}"
    roles = [owner, migrate_one, migrate_two, runtime]
    env = _RoleEnvironment(
        admin=admin,
        admin_dsn=admin_dsn,
        password=_ROLE_PASSWORD,
        schema=schema,
        owner_role=owner,
        migration_role=migrate_one,
        second_migration_role=migrate_two,
        runtime_role=runtime,
    )
    try:
        await _create_role(admin, owner)
        for role in (migrate_one, migrate_two, runtime):
            await _create_role(admin, role, login=True)
        for role in (migrate_one, migrate_two):
            await _grant_create_on_database(admin, role)
        # Keep the trusted extension owned by the administrator so test role
        # teardown never owns or drops database-wide extension objects.
        await admin.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
        yield env
    finally:
        try:
            await _drop_schemas_and_roles(admin, [schema], roles)
        finally:
            await admin.close()


async def _apply_migrations(
    admin_dsn: str,
    schema: str,
    role: str,
    password: str,
    *,
    phase: Phase | None = None,
) -> None:
    conn = await asyncpg.connect(_dsn_for_role(admin_dsn, role, password))
    try:
        await apply_pending(conn, schema=schema, phase=phase)
    finally:
        await conn.close()


async def _run_bootstrap(
    role_container: Any,
    *,
    user: str,
    database: str,
    schema: str,
    owner_role: str,
    migration_role: str,
    runtime_role: str,
) -> subprocess.CompletedProcess[str]:
    docker = shutil.which("docker")
    assert docker is not None
    bootstrap_sql = await asyncio.to_thread(
        (_EXAMPLES_DIR / "bootstrap_roles_and_search_path.sql").read_text,
        encoding="utf-8",
    )
    return await asyncio.to_thread(
        subprocess.run,
        [
            docker,
            "exec",
            "-i",
            "-e",
            f"TASKQ_SCHEMA_NAME={schema}",
            "-e",
            f"TASKQ_OWNER_ROLE={owner_role}",
            "-e",
            f"TASKQ_MIGRATION_ROLES={migration_role}",
            "-e",
            f"TASKQ_RUNTIME_ROLES={runtime_role}",
            role_container.get_container_id(),
            "psql",
            "-U",
            user,
            "-d",
            database,
            "-v",
            "ON_ERROR_STOP=1",
        ],
        input=bootstrap_sql,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


_SESSION_ROLE_SETTINGS = {
    "taskq_roles.schema": "session_schema",
    "taskq_roles.owner_role": "session_owner",
    "taskq_roles.migration_roles": '["session_migration"]',
    "taskq_roles.runtime_roles": '["session_runtime"]',
    "taskq_roles.exclude_workflows": "true",
    "taskq_roles.exclude_leader": "true",
}
_LOCAL_ROLE_SETTINGS = {
    "taskq_roles.schema": "local_schema",
    "taskq_roles.owner_role": "local_owner",
    "taskq_roles.migration_roles": '["local_migration"]',
    "taskq_roles.runtime_roles": '["local_runtime"]',
    "taskq_roles.exclude_workflows": "false",
    "taskq_roles.exclude_leader": "false",
}


async def _set_role_settings(
    conn: asyncpg.Connection,
    values: dict[str, str],
    *,
    local: bool,
) -> None:
    for name, value in values.items():
        await conn.fetchval(
            "SELECT pg_catalog.set_config($1, $2, $3)",
            name,
            value,
            local,
        )


async def _assert_role_settings(conn: asyncpg.Connection, expected: dict[str, str]) -> None:
    for name, value in expected.items():
        assert await conn.fetchval("SELECT pg_catalog.current_setting($1, true)", name) == value, (
            name
        )


class _FetchFailingConnection:
    """Delegating connection that fails its next query fetch."""

    def __init__(self, inner: asyncpg.Connection) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, *args: Any, **kwargs: Any) -> Any:
        raise asyncpg.PostgresError("simulated verify query failure")


async def _has_relation_privilege(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
    relation: str,
    privilege: str,
) -> bool:
    return bool(
        await conn.fetchval(
            "SELECT pg_catalog.has_table_privilege($1::text, $2::text, $3::text)",
            role,
            f"{_q(schema)}.{_q(relation)}",
            privilege,
        )
    )


async def _has_sequence_privilege(
    conn: asyncpg.Connection,
    role: str,
    schema: str,
    sequence: str,
    privilege: str,
) -> bool:
    return bool(
        await conn.fetchval(
            "SELECT pg_catalog.has_sequence_privilege($1::text, $2::text, $3::text)",
            role,
            f"{_q(schema)}.{_q(sequence)}",
            privilege,
        )
    )


async def test_fresh_schema_apply_and_rerun_are_idempotent(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _apply_migrations(env.admin_dsn, env.schema, env.migration_role, env.password)

        await apply_role_baseline(env.admin, config)

        report = await verify_role_baseline(env.admin, config)
        assert report.ok, str(report)

        membership = await env.admin.fetchrow(
            """
            SELECT am.inherit_option, am.set_option
              FROM pg_catalog.pg_auth_members AS am
              JOIN pg_catalog.pg_roles AS granted ON granted.oid = am.roleid
              JOIN pg_catalog.pg_roles AS member ON member.oid = am.member
             WHERE granted.rolname = $1 AND member.rolname = $2
            """,
            env.owner_role,
            env.migration_role,
        )
        assert membership is not None
        assert membership["inherit_option"] is True
        assert membership["set_option"] is True

        schema_owner = await env.admin.fetchval(
            "SELECT pg_catalog.pg_get_userbyid(nspowner) "
            "FROM pg_catalog.pg_namespace WHERE nspname = $1",
            env.schema,
        )
        assert schema_owner == env.owner_role

        stray_owners = await env.admin.fetchval(
            """
            SELECT count(*)
              FROM pg_catalog.pg_class AS c
              JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
             WHERE n.nspname = $1
               AND c.relkind IN ('r', 'p', 'f', 'v', 'm', 'S', 'i', 'I')
               AND pg_catalog.pg_get_userbyid(c.relowner) <> $2
            """,
            env.schema,
            env.owner_role,
        )
        assert stray_owners == 0

        # The rendered scripts are the same packaged SQL source, and a re-run
        # is clean and leaves the verified catalog unchanged.
        await env.admin.execute(render_role_baseline_sql(config))
        await env.admin.execute(render_verify_baseline_sql(config))

        report_after_rerun = await verify_role_baseline(env.admin, config)
        assert report_after_rerun.ok, str(report_after_rerun)


async def test_apply_revokes_public_usage_from_every_schema_type(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)

        await apply_role_baseline(env.admin, config)
        q = _q(env.schema)
        await env.admin.execute(f"GRANT USAGE ON TYPE {q}.jobs TO PUBLIC")
        drift = await verify_role_baseline(env.admin, config)
        assert any(
            finding.code == "forbidden_privilege"
            and finding.role == "PUBLIC"
            and finding.object_name == f"{env.schema}.jobs"
            and finding.privilege == "USAGE"
            for finding in drift.findings
        ), str(drift)

        await apply_role_baseline(env.admin, config)
        remaining = await env.admin.fetch(
            "SELECT t.typname::text AS name, t.typtype::text AS kind "
            "FROM pg_catalog.pg_type AS t "
            "JOIN pg_catalog.pg_namespace AS n ON n.oid = t.typnamespace "
            "WHERE n.nspname = $1 "
            "AND pg_catalog.has_type_privilege('public', t.oid, 'USAGE') "
            "AND NOT EXISTS ("
            "SELECT 1 FROM pg_catalog.pg_depend AS d "
            "WHERE d.classid = 'pg_catalog.pg_type'::regclass "
            "AND d.objid = t.oid AND d.deptype = 'e'"
            ")",
            env.schema,
        )
        assert not remaining, remaining
        assert (await verify_role_baseline(env.admin, config)).ok


async def test_apply_rerun_preserves_migration_role_admin_option(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await env.admin.execute(
            f"GRANT {_q(env.owner_role)} TO {_q(env.migration_role)} WITH ADMIN OPTION"
        )

        await apply_role_baseline(env.admin, config)
        await apply_role_baseline(env.admin, config)

        assert await env.admin.fetchval(
            "SELECT bool_and(am.admin_option) "
            "FROM pg_catalog.pg_auth_members AS am "
            "JOIN pg_catalog.pg_roles AS granted ON granted.oid = am.roleid "
            "JOIN pg_catalog.pg_roles AS member ON member.oid = am.member "
            "WHERE granted.rolname = $1 AND member.rolname = $2",
            env.owner_role,
            env.migration_role,
        )


@pytest.mark.parametrize("use_rendered_sql", [False, True], ids=["api", "rendered-sql"])
async def test_apply_bounds_ddl_lock_wait_and_preserves_session_override(
    role_admin_dsn: str,
    use_rendered_sql: bool,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        q = _q(env.schema)

        async def apply() -> None:
            if use_rendered_sql:
                await env.admin.execute(render_role_baseline_sql(config))
            else:
                await apply_role_baseline(env.admin, config)

        # A ddl_command_start event trigger records the lock_timeout active
        # while the DO block takes its DDL locks, so the 30s bound is proven
        # live during execution, not only after the fact.
        await env.admin.execute(f"CREATE TABLE {q}.lock_timeout_probe (recorded_setting text)")
        await env.admin.execute(
            f"CREATE FUNCTION {q}.record_lock_timeout() RETURNS event_trigger "  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
            "LANGUAGE plpgsql AS $$ BEGIN "
            f"INSERT INTO {q}.lock_timeout_probe (recorded_setting) "
            "VALUES (pg_catalog.current_setting('lock_timeout')); END $$"
        )
        await env.admin.execute(
            f"CREATE EVENT TRIGGER taskq_lock_timeout_probe_{env.schema.removeprefix('tq_roles_')} "
            "ON ddl_command_start WHEN TAG IN ('ALTER TABLE') "
            f"EXECUTE FUNCTION {q}.record_lock_timeout()"
        )
        try:
            transaction = env.admin.transaction()
            await transaction.start()
            try:
                await apply()
                # The DO block armed its own 30s bound while DDL ran...
                recorded = await env.admin.fetch(
                    f"SELECT DISTINCT recorded_setting FROM {q}.lock_timeout_probe"  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
                )
                assert {str(row["recorded_setting"]) for row in recorded} == {"30s"}, recorded
                # ...and restored the caller's unbounded default afterwards.
                assert (
                    await env.admin.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
                    == "0"
                )
            finally:
                await transaction.rollback()

            transaction = env.admin.transaction()
            await transaction.start()
            try:
                await env.admin.execute("SET LOCAL lock_timeout = '250ms'")
                await apply()
                recorded_override = await env.admin.fetch(
                    f"SELECT DISTINCT recorded_setting FROM {q}.lock_timeout_probe"  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
                )
                # A finite caller bound is both active during DDL and kept.
                assert {str(row["recorded_setting"]) for row in recorded_override} == {"250ms"}, (
                    recorded_override
                )
                assert (
                    await env.admin.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
                    == "250ms"
                )
            finally:
                await transaction.rollback()

            holder = await asyncpg.connect(env.admin_dsn)
            try:
                holder_transaction = holder.transaction()
                await holder_transaction.start()
                await holder.execute(f"LOCK TABLE {q}.jobs IN ACCESS SHARE MODE")
                transaction = env.admin.transaction()
                await transaction.start()
                try:
                    await env.admin.execute("SET LOCAL lock_timeout = '50ms'")
                    with pytest.raises(asyncpg.LockNotAvailableError):
                        await apply()
                finally:
                    await transaction.rollback()
                    await holder_transaction.rollback()
            finally:
                await holder.close()
        finally:
            await env.admin.execute(
                f"DROP EVENT TRIGGER IF EXISTS taskq_lock_timeout_probe_"
                f"{env.schema.removeprefix('tq_roles_')}"
            )
            await env.admin.execute(f"DROP TABLE IF EXISTS {q}.lock_timeout_probe")
            await env.admin.execute(f"DROP FUNCTION IF EXISTS {q}.record_lock_timeout()")


async def test_role_admin_applies_baseline_with_membership_only_on_migration_roles(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        owner_q = _q(env.owner_role)
        migration_q = _q(env.migration_role)
        admin_q = _q(env.second_migration_role)
        await _apply_migrations(env.admin_dsn, env.schema, env.migration_role, env.password)
        await env.admin.execute(
            f"GRANT {owner_q} TO {admin_q} WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
        )
        await env.admin.execute(f"GRANT {migration_q} TO {admin_q} WITH INHERIT TRUE, SET TRUE")

        role_admin = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.second_migration_role, env.password)
        )
        try:
            await apply_role_baseline(role_admin, config)
        finally:
            await role_admin.close()

        report = await verify_role_baseline(env.admin, config)
        assert report.ok, str(report)


async def test_schema_at_postgresql_identifier_limit_applies_and_verifies(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        schema = "t" + "x" * 62  # exactly NAMEDATALEN - 1
        config = env.config(schema=schema)
        try:
            await apply_role_baseline(env.admin, config)

            report = await verify_role_baseline(env.admin, config)
            assert report.ok, str(report)
        finally:
            await env.admin.execute(f"DROP SCHEMA IF EXISTS {_q(schema)} CASCADE")


async def test_packaged_apply_sql_fails_closed_on_over_long_schema(
    role_admin_dsn: str,
) -> None:
    # Direct SQL callers set taskq_roles.* themselves, bypassing the Python
    # config layer; an over-long schema must fail closed at the SQL boundary
    # instead of silently addressing a truncated catalog entry.
    async with _role_environment(role_admin_dsn) as env:
        transaction = env.admin.transaction()
        await transaction.start()
        try:
            await env.admin.execute(
                "SELECT pg_catalog.set_config('taskq_roles.schema', $1, true)",
                "t" + "x" * 63,
            )
            with pytest.raises(asyncpg.PostgresError, match="63"):
                await env.admin.execute(packaged_sql("apply_baseline.sql"))
        finally:
            await transaction.rollback()


async def test_second_migration_identity_post_phase_objects_use_default_privileges(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config(migration_roles=(env.migration_role, env.second_migration_role))
        await _apply_migrations(
            env.admin_dsn, env.schema, env.migration_role, env.password, phase="pre"
        )
        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok

        await _apply_migrations(
            env.admin_dsn,
            env.schema,
            env.second_migration_role,
            env.password,
            phase="post",
        )

        # Default privileges for the second migration identity already cover
        # the post-phase fence table before normalization runs.
        assert await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "actor_assignment_fences", "INSERT"
        )
        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "actor_assignment_fences", "TRUNCATE"
        )

        # The post migrations created objects owned by the second migration
        # identity, so verification fails closed until apply normalizes them.
        before_normalizing = await verify_role_baseline(env.admin, config)
        assert not before_normalizing.ok
        assert any(
            "actor_assignment_fences" in finding.message
            and env.second_migration_role in finding.message
            for finding in before_normalizing.findings
        ), str(before_normalizing)

        await apply_role_baseline(env.admin, config)

        normalized = await verify_role_baseline(env.admin, config)
        assert normalized.ok, str(normalized)


async def test_existing_schema_adoption_normalizes_legacy_owner_grants_and_defaults(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        q = _q(env.schema)
        owner_q = _q(env.owner_role)
        migration_q = _q(env.migration_role)
        runtime_q = _q(env.runtime_role)

        await _apply_migrations(env.admin_dsn, env.schema, env.migration_role, env.password)
        await env.admin.execute(f"GRANT USAGE, CREATE ON SCHEMA {q} TO {runtime_q}")
        await env.admin.execute(f"GRANT ALL ON ALL TABLES IN SCHEMA {q} TO {runtime_q}")
        await env.admin.execute(f"GRANT ALL ON ALL SEQUENCES IN SCHEMA {q} TO {runtime_q}")
        await env.admin.execute(f"GRANT ALL ON ALL FUNCTIONS IN SCHEMA {q} TO {runtime_q}")
        await env.admin.execute(f"GRANT USAGE ON TYPE {q}.job_status TO {runtime_q}")
        await env.admin.execute(f"GRANT {owner_q} TO {runtime_q}")
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
            f"GRANT ALL ON TABLES TO {runtime_q}"
        )
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
            f"GRANT ALL ON SEQUENCES TO {runtime_q}"
        )
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
            f"GRANT ALL ON FUNCTIONS TO {runtime_q}"
        )
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {q} "
            f"GRANT ALL ON TYPES TO {runtime_q}"
        )

        before = await verify_role_baseline(env.admin, config)
        assert not before.ok

        await apply_role_baseline(env.admin, config)

        after = await verify_role_baseline(env.admin, config)
        assert after.ok, str(after)

        assert not await env.admin.fetchval(
            "SELECT pg_catalog.has_schema_privilege($1::text, $2::text, 'CREATE')",
            env.runtime_role,
            env.schema,
        )
        assert await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "jobs", "SELECT"
        )
        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "jobs", "TRUNCATE"
        )
        assert await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "schema_migrations", "SELECT"
        )
        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "schema_migrations", "INSERT"
        )
        assert not await _has_sequence_privilege(
            env.admin, env.runtime_role, env.schema, "job_events_id_seq", "UPDATE"
        )
        assert not await env.admin.fetchval(
            "SELECT pg_catalog.pg_has_role($1::text, $2::text, 'MEMBER')",
            env.runtime_role,
            env.owner_role,
        )

        forbidden_defaults = await env.admin.fetchval(
            """
            SELECT count(*)
              FROM pg_catalog.pg_default_acl AS d
             CROSS JOIN LATERAL pg_catalog.aclexplode(d.defaclacl) AS a
             WHERE d.defaclnamespace = (
                       SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = $1
                   )
               AND d.defaclrole = (
                       SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $2
                   )
               AND (
                   (d.defaclobjtype = 'r'
                    AND a.privilege_type IN (
                        'TRUNCATE', 'REFERENCES', 'TRIGGER', 'MAINTAIN'
                    ))
                   OR (d.defaclobjtype = 'S' AND a.privilege_type = 'UPDATE')
               )
            """,
            env.schema,
            env.migration_role,
        )
        assert forbidden_defaults == 0


async def test_verify_rejects_forbidden_global_default_privileges(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.migration_role)} "
            f"GRANT TRUNCATE ON TABLES TO {_q(env.runtime_role)}"
        )

        await apply_role_baseline(env.admin, config)

        report = await verify_role_baseline(env.admin, config)
        assert not report.ok
        assert any(
            finding.code == "forbidden_default_privilege"
            and finding.role == env.runtime_role
            and finding.privilege == "TRUNCATE"
            and "must not have default TRUNCATE on TABLES" in finding.message
            and "global default privileges" in finding.message
            for finding in report.findings
        ), str(report)

        with pytest.raises(asyncpg.PostgresError) as exc_info:
            await env.admin.execute(render_verify_baseline_sql(config))
        assert "global default privileges" in str(exc_info.value)


async def test_column_level_schema_migrations_writes_are_revoked_and_rejected(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        q = _q(env.schema)
        runtime_q = _q(env.runtime_role)
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        await env.admin.execute(
            f"GRANT INSERT (version) ON TABLE {q}.schema_migrations TO {runtime_q}"
        )

        report = await verify_role_baseline(env.admin, config)
        assert not report.ok
        assert any(
            finding.code == "forbidden_privilege"
            and finding.role == env.runtime_role
            and finding.object_name == f"{env.schema}.schema_migrations"
            and finding.privilege == "INSERT"
            for finding in report.findings
        ), str(report)

        await apply_role_baseline(env.admin, config)

        assert not await env.admin.fetchval(
            "SELECT pg_catalog.has_any_column_privilege($1::text, $2::text, 'INSERT')",
            env.runtime_role,
            f"{q}.schema_migrations",
        )
        assert (await verify_role_baseline(env.admin, config)).ok


@pytest.mark.parametrize(
    ("mutation", "object_name", "privilege"),
    [
        (
            "GRANT USAGE ON SCHEMA {schema_q} TO {runtime_q} WITH GRANT OPTION;",
            "{schema}",
            "USAGE",
        ),
        (
            "GRANT SELECT ON TABLE {schema_q}.jobs TO {runtime_q} WITH GRANT OPTION;",
            "{schema}.jobs",
            "SELECT",
        ),
        (
            "GRANT SELECT (id) ON TABLE {schema_q}.jobs TO {runtime_q} WITH GRANT OPTION;",
            "{schema}.jobs",
            "SELECT",
        ),
        (
            "GRANT USAGE ON SEQUENCE {schema_q}.jobs_id_seq TO {runtime_q} WITH GRANT OPTION;",
            "{schema}.jobs_id_seq",
            "USAGE",
        ),
        (
            "GRANT EXECUTE ON FUNCTION {schema_q}.runtime_constant() "
            "TO {runtime_q} WITH GRANT OPTION;",
            "{schema}.runtime_constant()",
            "EXECUTE",
        ),
        (
            "GRANT USAGE ON TYPE {schema_q}.job_status TO {runtime_q} WITH GRANT OPTION;",
            "{schema}.job_status",
            "USAGE",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT SELECT ON TABLES TO {runtime_q} WITH GRANT OPTION;",
            "{owner} defaults (TABLES)",
            "SELECT",
        ),
    ],
    ids=["schema", "table", "column", "sequence", "function", "type", "default-table"],
)
async def test_verify_rejects_delegable_runtime_grants(
    role_admin_dsn: str,
    mutation: str,
    object_name: str,
    privilege: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok
        substitutions = {
            "schema_q": _q(env.schema),
            "owner_q": _q(env.owner_role),
            "runtime_q": _q(env.runtime_role),
            "schema": env.schema,
            "owner": env.owner_role,
        }
        await env.admin.execute(mutation.format(**substitutions))

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok, "a runtime role must not be able to delegate TaskQ access"
        assert any(
            finding.role == env.runtime_role
            and finding.object_name == object_name.format(**substitutions)
            and finding.privilege == privilege
            and "grant option" in finding.message.lower()
            for finding in report.findings
        ), str(report)
        with pytest.raises(asyncpg.PostgresError, match="GRANT OPTION"):
            await env.admin.execute(render_verify_baseline_sql(config))

        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok


async def test_verify_rejects_runtime_role_admin_option(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        group_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        await env.admin.execute(f"GRANT SELECT ON TABLE {_q(env.schema)}.jobs TO {group_q}")
        await env.admin.execute(
            f"GRANT {group_q} TO {runtime_q} WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
        )

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        assert any(
            finding.code == "forbidden_role_admin_option"
            and finding.role == env.runtime_role
            and finding.object_name == env.second_migration_role
            for finding in report.findings
        ), str(report)
        with pytest.raises(asyncpg.PostgresError, match="ADMIN OPTION"):
            await env.admin.execute(render_verify_baseline_sql(config))


async def test_verify_rejects_settable_role_with_forbidden_privileges(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        group_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        await env.admin.execute(f"GRANT USAGE ON SCHEMA {_q(env.schema)} TO {group_q}")
        await env.admin.execute(
            f"GRANT INSERT ON TABLE {_q(env.schema)}.schema_migrations TO {group_q}"
        )
        await env.admin.execute(f"GRANT {group_q} TO {runtime_q} WITH INHERIT FALSE, SET TRUE")
        runtime = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.runtime_role, env.password)
        )
        try:
            await runtime.execute(f"SET ROLE {group_q}")
            await runtime.execute(
                f"INSERT INTO {_q(env.schema)}.schema_migrations(version) VALUES ('set-role-write')"  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
            )
        finally:
            await runtime.close()

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        assert any(
            finding.code == "forbidden_privilege"
            and finding.role == env.runtime_role
            and finding.object_name == f"{env.schema}.schema_migrations"
            and finding.privilege == "INSERT"
            for finding in report.findings
        ), str(report)


async def test_apply_refuses_legacy_security_definer_functions(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        q = _q(env.schema)
        runtime_q = _q(env.runtime_role)
        await _create_minimal_schema(env.admin, env.schema)
        await env.admin.execute(f"GRANT USAGE, CREATE ON SCHEMA {q} TO {runtime_q}")
        runtime = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.runtime_role, env.password)
        )
        try:
            await runtime.execute(
                f"CREATE FUNCTION {q}.legacy_ledger_write() RETURNS void "  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
                "SECURITY DEFINER LANGUAGE sql AS "
                f"$$ INSERT INTO {q}.schema_migrations(version) VALUES ('escalated') $$"
            )
            try:
                await apply_role_baseline(env.admin, config)
            except asyncpg.PostgresError as exc:
                assert "SECURITY DEFINER" in str(exc)
            else:
                await runtime.execute(f"SELECT {q}.legacy_ledger_write()")
                raise AssertionError("apply made a runtime function shared-owner privileged")
        finally:
            await runtime.close()

        report = await verify_role_baseline(env.admin, config)
        assert any(
            finding.code == "forbidden_security_definer"
            and finding.object_name == f"{env.schema}.legacy_ledger_write()"
            for finding in report.findings
        ), str(report)


async def test_existing_schema_adoption_grants_execute_on_custom_aggregate(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        q = _q(env.schema)
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await env.admin.execute(
            f"CREATE AGGREGATE {q}.total_integer(integer) (SFUNC = int4pl, STYPE = integer)"
        )
        await env.admin.execute(f"REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA {q} FROM PUBLIC")
        assert not await env.admin.fetchval(
            "SELECT pg_catalog.has_function_privilege($1::text, $2::regprocedure, 'EXECUTE')",
            env.runtime_role,
            f"{q}.total_integer(integer)",
        )

        await apply_role_baseline(env.admin, config)

        assert (await verify_role_baseline(env.admin, config)).ok
        runtime_conn = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.runtime_role, env.password)
        )
        try:
            total = await runtime_conn.fetchval(
                f"SELECT {q}.total_integer(value) FROM (VALUES (1), (2)) AS inputs(value)"  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
            )
            assert total == 3
        finally:
            await runtime_conn.close()


async def test_hardened_database_runtime_role_still_passes_verify_and_uses_functions_and_types(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        q = _q(env.schema)
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await env.admin.execute(f"REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA {q} FROM PUBLIC")
        await env.admin.execute(f"REVOKE USAGE ON TYPE {q}.job_status FROM PUBLIC")

        await apply_role_baseline(env.admin, config)

        report = await verify_role_baseline(env.admin, config)
        assert report.ok, str(report)

        runtime_conn = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.runtime_role, env.password)
        )
        try:
            constant = await runtime_conn.fetchval(
                f"SELECT {q}.runtime_constant()"  # Why: schema is an internal generated identifier quoted by _q.
            )
            assert constant == 1
            status = await runtime_conn.fetchval(
                f"SELECT 'pending'::{q}.job_status::text"  # Why: schema is an internal generated identifier quoted by _q.
            )
            assert status == "pending"
        finally:
            await runtime_conn.close()


async def test_exclude_workflows_suppresses_workflow_grants_and_defers_core_tables(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        q = _q(env.schema)
        config = env.config(exclude_workflows=True)
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        report = await verify_role_baseline(env.admin, config)
        assert report.ok, str(report)

        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "wf_node", "SELECT"
        )
        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "wf_node", "INSERT"
        )
        assert not await _has_sequence_privilege(
            env.admin, env.runtime_role, env.schema, "wf_seq", "USAGE"
        )
        assert not await _has_sequence_privilege(
            env.admin, env.runtime_role, env.schema, "wf_seq", "UPDATE"
        )
        assert await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "jobs", "SELECT"
        )
        assert await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "maintenance_leader", "SELECT"
        )

        default_classes = await env.admin.fetch(
            """
            SELECT DISTINCT d.defaclobjtype::text AS objtype
              FROM pg_catalog.pg_default_acl AS d
              JOIN pg_catalog.pg_namespace AS n ON n.oid = d.defaclnamespace
             WHERE n.nspname = $1
               AND d.defaclrole IN (
                   SELECT oid FROM pg_catalog.pg_roles WHERE rolname = ANY($2::text[])
               )
               AND EXISTS (
                   SELECT 1
                     FROM pg_catalog.aclexplode(d.defaclacl) AS a
                     JOIN pg_catalog.pg_roles AS grantee ON grantee.oid = a.grantee
                    WHERE grantee.rolname = $3
               )
            """,
            env.schema,
            [env.owner_role, env.migration_role],
            env.runtime_role,
        )
        assert {str(row["objtype"]) for row in default_classes} == {"f", "T"}

        migration_conn = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.migration_role, env.password)
        )
        try:
            await migration_conn.execute(f"CREATE TABLE {q}.wf_future (id int)")
            await migration_conn.execute(f"CREATE SEQUENCE {q}.wf_future_seq")
        finally:
            await migration_conn.close()

        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "wf_future", "SELECT"
        )
        assert not await _has_sequence_privilege(
            env.admin, env.runtime_role, env.schema, "wf_future_seq", "USAGE"
        )
        normalized_future = await verify_role_baseline(env.admin, config)
        assert not normalized_future.ok
        assert any("wf_future" in finding.message for finding in normalized_future.findings)

        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok

        await env.admin.execute(f"GRANT SELECT ON TABLE {q}.wf_future TO {_q(env.runtime_role)}")
        excluded_table = await verify_role_baseline(env.admin, config)
        assert not excluded_table.ok
        assert any(
            "wf_future" in finding.message and "must not have SELECT on table" in finding.message
            for finding in excluded_table.findings
        ), str(excluded_table)
        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok

        await env.admin.execute(
            f"GRANT USAGE ON SEQUENCE {q}.wf_future_seq TO {_q(env.runtime_role)}"
        )
        excluded_sequence = await verify_role_baseline(env.admin, config)
        assert not excluded_sequence.ok
        assert any(
            "wf_future_seq" in finding.message
            and "must not have USAGE on sequence" in finding.message
            for finding in excluded_sequence.findings
        ), str(excluded_sequence)
        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok

        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} IN SCHEMA {q} "
            f"GRANT SELECT ON TABLES TO {_q(env.runtime_role)}"
        )
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.migration_role)} IN SCHEMA {q} "
            f"GRANT USAGE ON SEQUENCES TO {_q(env.runtime_role)}"
        )
        broad = await verify_role_baseline(env.admin, config)
        assert not broad.ok
        broad_messages = str(broad)
        assert "must not have default SELECT on TABLES" in broad_messages
        assert "must not have default USAGE on SEQUENCES" in broad_messages
        assert env.owner_role in broad_messages
        assert env.migration_role in broad_messages
        assert env.runtime_role in broad_messages


async def test_exclude_leader_suppresses_leader_grants_and_table_defaults(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        q = _q(env.schema)
        config = env.config(exclude_leader=True)
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        report = await verify_role_baseline(env.admin, config)
        assert report.ok, str(report)

        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "maintenance_leader", "SELECT"
        )
        assert not await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "maintenance_leader", "INSERT"
        )
        assert await _has_relation_privilege(
            env.admin, env.runtime_role, env.schema, "wf_node", "SELECT"
        )

        default_classes = await env.admin.fetch(
            """
            SELECT DISTINCT d.defaclobjtype::text AS objtype
              FROM pg_catalog.pg_default_acl AS d
              JOIN pg_catalog.pg_namespace AS n ON n.oid = d.defaclnamespace
             WHERE n.nspname = $1
               AND d.defaclrole IN (
                   SELECT oid FROM pg_catalog.pg_roles WHERE rolname = ANY($2::text[])
               )
               AND EXISTS (
                   SELECT 1
                     FROM pg_catalog.aclexplode(d.defaclacl) AS a
                     JOIN pg_catalog.pg_roles AS grantee ON grantee.oid = a.grantee
                    WHERE grantee.rolname = $3
               )
            """,
            env.schema,
            [env.owner_role, env.migration_role],
            env.runtime_role,
        )
        assert {str(row["objtype"]) for row in default_classes} == {"S", "f", "T"}

        await env.admin.execute(
            f"GRANT SELECT ON TABLE {q}.maintenance_leader TO {_q(env.runtime_role)}"
        )
        excluded_grant = await verify_role_baseline(env.admin, config)
        assert not excluded_grant.ok
        assert any(
            "maintenance_leader" in finding.message
            and "must not have SELECT on table" in finding.message
            for finding in excluded_grant.findings
        ), str(excluded_grant)

        await apply_role_baseline(env.admin, config)
        assert (await verify_role_baseline(env.admin, config)).ok

        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} IN SCHEMA {q} "
            f"GRANT INSERT ON TABLES TO {_q(env.runtime_role)}"
        )
        broad = await verify_role_baseline(env.admin, config)
        assert not broad.ok
        assert "must not have default INSERT on TABLES" in str(broad)


async def test_verify_reports_missing_schema_and_missing_roles_fail_closed(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        await _create_minimal_schema(env.admin, env.schema)

        missing_schema = env.config(schema=f"{env.schema}_absent")
        report = await verify_role_baseline(env.admin, missing_schema)
        assert not report.ok
        assert any(
            finding.code == "missing_schema" and finding.object_name == missing_schema.schema
            for finding in report.findings
        ), str(report)

        missing_owner = f"{env.owner_role}-missing"
        missing_migration = f"{env.migration_role}-missing"
        missing_runtime = f"{env.runtime_role}-missing"
        missing_roles = RoleBaselineConfig(
            schema=env.schema,
            owner_role=missing_owner,
            migration_roles=(missing_migration,),
            runtime_roles=(missing_runtime,),
        )
        report = await verify_role_baseline(env.admin, missing_roles)
        assert not report.ok
        missing_role_names = {
            finding.role for finding in report.findings if finding.code == "missing_role"
        }
        assert missing_role_names == {missing_owner, missing_migration, missing_runtime}, str(
            report
        )

        with pytest.raises(asyncpg.PostgresError) as exc_info:
            await apply_role_baseline(env.admin, missing_roles)
        assert missing_owner in str(exc_info.value)


@pytest.mark.parametrize(
    ("mutation", "expected"),
    [
        (
            "REVOKE USAGE ON SCHEMA {schema_q} FROM {runtime_q};",
            "is missing USAGE on schema {schema}",
        ),
        (
            "REVOKE SELECT ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing SELECT on table {schema}.jobs",
        ),
        (
            "REVOKE INSERT ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing INSERT on table {schema}.jobs",
        ),
        (
            "REVOKE UPDATE ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing UPDATE on table {schema}.jobs",
        ),
        (
            "REVOKE DELETE ON TABLE {schema_q}.jobs FROM {runtime_q};",
            "is missing DELETE on table {schema}.jobs",
        ),
        (
            "REVOKE SELECT ON TABLE {schema_q}.schema_migrations FROM {runtime_q};",
            "is missing SELECT on table {schema}.schema_migrations",
        ),
        (
            "REVOKE SELECT ON TABLE {schema_q}.jobs_view FROM {runtime_q};",
            "is missing SELECT on view {schema}.jobs_view",
        ),
        (
            "REVOKE SELECT ON TABLE {schema_q}.jobs_mv FROM {runtime_q};",
            "is missing SELECT on view {schema}.jobs_mv",
        ),
        (
            "REVOKE USAGE ON SEQUENCE {schema_q}.jobs_id_seq FROM {runtime_q};",
            "is missing USAGE on sequence {schema}.jobs_id_seq",
        ),
        (
            "REVOKE SELECT ON SEQUENCE {schema_q}.jobs_id_seq FROM {runtime_q};",
            "is missing SELECT on sequence {schema}.jobs_id_seq",
        ),
        (
            "REVOKE EXECUTE ON FUNCTION {schema_q}.runtime_constant() FROM {runtime_q};"
            " REVOKE EXECUTE ON FUNCTION {schema_q}.runtime_constant() FROM PUBLIC;",
            "is missing EXECUTE on function {schema}.runtime_constant()",
        ),
        (
            "REVOKE USAGE ON TYPE {schema_q}.job_status FROM {runtime_q};"
            " REVOKE USAGE ON TYPE {schema_q}.job_status FROM PUBLIC;",
            "is missing USAGE on type {schema}.job_status",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE SELECT ON TABLES FROM {runtime_q};",
            "is missing default SELECT on TABLES in schema {schema} for grantor role {owner}",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
            "REVOKE INSERT ON TABLES FROM {runtime_q};",
            "is missing default INSERT on TABLES in schema {schema} for grantor role {migration}",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE USAGE ON SEQUENCES FROM {runtime_q};",
            "is missing default USAGE on SEQUENCES in schema {schema} for grantor role {owner}",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
            "REVOKE EXECUTE ON FUNCTIONS FROM {runtime_q};",
            "is missing default EXECUTE on FUNCTIONS in schema {schema} for grantor role {migration}",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "REVOKE USAGE ON TYPES FROM {runtime_q};",
            "is missing default USAGE on TYPES in schema {schema} for grantor role {owner}",
        ),
        (
            "GRANT CREATE ON SCHEMA {schema_q} TO {runtime_q};",
            "must not have CREATE on schema {schema}",
        ),
        (
            "GRANT TRUNCATE ON TABLE {schema_q}.jobs TO {runtime_q};",
            "must not have TRUNCATE on table {schema}.jobs",
        ),
        (
            "GRANT REFERENCES ON TABLE {schema_q}.jobs TO {runtime_q};",
            "must not have REFERENCES on table {schema}.jobs",
        ),
        (
            "GRANT TRIGGER ON TABLE {schema_q}.jobs TO {runtime_q};",
            "must not have TRIGGER on table {schema}.jobs",
        ),
        (
            "GRANT MAINTAIN ON TABLE {schema_q}.jobs TO {runtime_q};",
            "must not have MAINTAIN on table {schema}.jobs",
        ),
        (
            "GRANT INSERT ON TABLE {schema_q}.schema_migrations TO {runtime_q};",
            "must not have INSERT on table {schema}.schema_migrations",
        ),
        (
            "GRANT TRUNCATE ON TABLE {schema_q}.schema_migrations TO {runtime_q};",
            "must not have TRUNCATE on table {schema}.schema_migrations",
        ),
        (
            "GRANT INSERT ON TABLE {schema_q}.jobs_view TO {runtime_q};",
            "must not have INSERT on view {schema}.jobs_view",
        ),
        (
            "GRANT TRUNCATE ON TABLE {schema_q}.jobs_view TO {runtime_q};",
            "must not have TRUNCATE on view {schema}.jobs_view",
        ),
        (
            "GRANT UPDATE ON SEQUENCE {schema_q}.jobs_id_seq TO {runtime_q};",
            "must not have UPDATE on sequence {schema}.jobs_id_seq",
        ),
        (
            "GRANT {owner_q} TO {runtime_q};",
            "must not be a member of owner role {owner}",
        ),
        (
            "GRANT CREATE ON SCHEMA {schema_q} TO {runtime_q};"
            " ALTER TABLE {schema_q}.jobs OWNER TO {runtime_q};",
            "runtime role {runtime} must not own relation {schema}.jobs",
        ),
        (
            "ALTER ROLE {runtime_q} SUPERUSER;",
            "must not be a superuser",
        ),
        (
            "ALTER TABLE {schema_q}.jobs OWNER TO {migration_q};",
            "relation {schema}.jobs is owned by role {migration}, expected owner role {owner}",
        ),
        (
            "REVOKE {owner_q} FROM {migration_q};",
            "is not a direct member of owner role {owner}",
        ),
        (
            "GRANT {owner_q} TO {migration_q} WITH INHERIT FALSE, SET TRUE;",
            "must be WITH INHERIT TRUE, SET TRUE",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT TRUNCATE ON TABLES TO {runtime_q};",
            "must not have default TRUNCATE on TABLES",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT REFERENCES ON TABLES TO {runtime_q};",
            "must not have default REFERENCES on TABLES",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT TRIGGER ON TABLES TO {runtime_q};",
            "must not have default TRIGGER on TABLES",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {schema_q} "
            "GRANT MAINTAIN ON TABLES TO {runtime_q};",
            "must not have default MAINTAIN on TABLES",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {migration_q} IN SCHEMA {schema_q} "
            "GRANT UPDATE ON SEQUENCES TO {runtime_q};",
            "must not have default UPDATE on SEQUENCES",
        ),
    ],
    ids=[
        "missing-schema-usage",
        "missing-table-select",
        "missing-table-insert",
        "missing-table-update",
        "missing-table-delete",
        "missing-schema-migrations-select",
        "missing-view-select",
        "missing-matview-select",
        "missing-sequence-usage",
        "missing-sequence-select",
        "missing-function-execute",
        "missing-type-usage",
        "missing-default-table-select-owner",
        "missing-default-table-insert-migration",
        "missing-default-sequence-usage",
        "missing-default-function-execute",
        "missing-default-type-usage",
        "forbidden-schema-create",
        "forbidden-table-truncate",
        "forbidden-table-references",
        "forbidden-table-trigger",
        "forbidden-table-maintain",
        "forbidden-migrations-insert",
        "forbidden-migrations-truncate",
        "forbidden-view-insert",
        "forbidden-view-truncate",
        "forbidden-sequence-update",
        "forbidden-owner-membership",
        "forbidden-runtime-ownership",
        "forbidden-superuser",
        "ownership-drift",
        "missing-owner-membership",
        "invalid-owner-membership",
        "forbidden-default-table-truncate",
        "forbidden-default-table-references",
        "forbidden-default-table-trigger",
        "forbidden-default-table-maintain",
        "forbidden-default-sequence-update",
    ],
)
async def test_verify_fails_closed_on_drift_and_rendered_check_names_the_offender(
    role_admin_dsn: str,
    mutation: str,
    expected: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        baseline = await verify_role_baseline(env.admin, config)
        assert baseline.ok, str(baseline)

        substitutions = {
            "schema_q": _q(env.schema),
            "owner_q": _q(env.owner_role),
            "migration_q": _q(env.migration_role),
            "runtime_q": _q(env.runtime_role),
            "schema": env.schema,
            "owner": env.owner_role,
            "migration": env.migration_role,
            "runtime": env.runtime_role,
        }
        await env.admin.execute(mutation.format(**substitutions))
        expected_message = expected.format(**substitutions)

        report = await verify_role_baseline(env.admin, config)
        assert not report.ok, "verification must fail closed after the mutation"
        assert expected_message in str(report), str(report)

        with pytest.raises(asyncpg.PostgresError) as exc_info:
            await env.admin.execute(render_verify_baseline_sql(config))
        assert expected_message in str(exc_info.value)


async def test_apply_normalizes_and_verify_enforces_extended_statistics_ownership(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        q = _q(env.schema)
        migrate_q = _q(env.migration_role)
        await env.admin.execute(f"CREATE SCHEMA {q} AUTHORIZATION {migrate_q}")
        await env.admin.execute(f"CREATE TABLE {q}.jobs (id int, queue text)")
        await env.admin.execute(f"ALTER TABLE {q}.jobs OWNER TO {migrate_q}")
        await env.admin.execute(f"SET ROLE {migrate_q}")
        try:
            await env.admin.execute(
                f"CREATE STATISTICS {q}.jobs_stats ON (COALESCE(queue, queue)) FROM {q}.jobs"
            )
        finally:
            await env.admin.execute("RESET ROLE")

        await apply_role_baseline(env.admin, config)

        stxowner = await env.admin.fetchval(
            "SELECT pg_catalog.pg_get_userbyid(s.stxowner) "
            "FROM pg_catalog.pg_statistic_ext AS s "
            "JOIN pg_catalog.pg_namespace AS n ON n.oid = s.stxnamespace "
            "WHERE n.nspname = $1 AND s.stxname = 'jobs_stats'",
            env.schema,
        )
        assert stxowner == env.owner_role
        assert (await verify_role_baseline(env.admin, config)).ok

        await env.admin.execute(f"ALTER STATISTICS {q}.jobs_stats OWNER TO {migrate_q}")
        drift_report = await verify_role_baseline(env.admin, config)
        assert not drift_report.ok
        assert any(
            finding.code == "ownership_drift" and finding.object_name == f"{env.schema}.jobs_stats"
            for finding in drift_report.findings
        ), str(drift_report)

        await env.admin.execute(f"ALTER STATISTICS {q}.jobs_stats OWNER TO {_q(env.runtime_role)}")
        forbidden_report = await verify_role_baseline(env.admin, config)
        assert not forbidden_report.ok
        assert any(
            finding.code == "forbidden_ownership"
            and finding.object_name == f"{env.schema}.jobs_stats"
            and "extended statistics" in finding.message
            for finding in forbidden_report.findings
        ), str(forbidden_report)


async def test_nested_apply_restores_enclosing_transaction_lock_timeout(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)

        transaction = env.admin.transaction()
        await transaction.start()
        try:
            assert (
                await env.admin.fetchval("SELECT pg_catalog.current_setting('lock_timeout')") == "0"
            )
            await apply_role_baseline(env.admin, config)
            assert (
                await env.admin.fetchval("SELECT pg_catalog.current_setting('lock_timeout')") == "0"
            )
        finally:
            await transaction.rollback()


async def test_nested_api_restores_preexisting_role_settings(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        assert (
            set(_SESSION_ROLE_SETTINGS)
            == set(_LOCAL_ROLE_SETTINGS)
            == {name for name, _ in settings_pairs(config)}
        )
        await _set_role_settings(env.admin, _SESSION_ROLE_SETTINGS, local=False)

        async with env.admin.transaction():
            await _set_role_settings(env.admin, _LOCAL_ROLE_SETTINGS, local=True)
            await _assert_role_settings(env.admin, _LOCAL_ROLE_SETTINGS)

            await apply_role_baseline(env.admin, config)
            await _assert_role_settings(env.admin, _LOCAL_ROLE_SETTINGS)

            await verify_role_baseline(env.admin, config)
            await _assert_role_settings(env.admin, _LOCAL_ROLE_SETTINGS)

        # Committing ended the local overrides; the original session values
        # must still be intact rather than the rendered config or local values.
        await _assert_role_settings(env.admin, _SESSION_ROLE_SETTINGS)


async def test_failed_nested_apply_restores_local_role_settings(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        q = _q(env.schema)
        await _create_minimal_schema(env.admin, env.schema)
        await env.admin.execute(
            f"CREATE FUNCTION {q}.legacy_secdef() RETURNS int "
            "LANGUAGE sql SECURITY DEFINER AS $$ SELECT 1 $$"
        )
        await _set_role_settings(env.admin, _SESSION_ROLE_SETTINGS, local=False)

        async with env.admin.transaction():
            await _set_role_settings(env.admin, _LOCAL_ROLE_SETTINGS, local=True)
            with pytest.raises(asyncpg.PostgresError, match="SECURITY DEFINER"):
                await apply_role_baseline(env.admin, config)

            await _assert_role_settings(env.admin, _LOCAL_ROLE_SETTINGS)
            assert await env.admin.fetchval("SELECT 1") == 1

        await _assert_role_settings(env.admin, _SESSION_ROLE_SETTINGS)


async def test_failed_nested_verify_restores_local_role_settings(role_admin_dsn: str) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        failing_conn = _FetchFailingConnection(env.admin)
        await _set_role_settings(env.admin, _SESSION_ROLE_SETTINGS, local=False)

        async with env.admin.transaction():
            await _set_role_settings(env.admin, _LOCAL_ROLE_SETTINGS, local=True)
            with pytest.raises(asyncpg.PostgresError, match="simulated verify query failure"):
                await verify_role_baseline(cast(asyncpg.Connection, failing_conn), config)

            await _assert_role_settings(env.admin, _LOCAL_ROLE_SETTINGS)
            assert await env.admin.fetchval("SELECT 1") == 1

        await _assert_role_settings(env.admin, _SESSION_ROLE_SETTINGS)


async def test_verify_rejects_forbidden_global_default_from_unlisted_grantor(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        unlisted_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {unlisted_q} "
            f"GRANT TRUNCATE ON TABLES TO {runtime_q}"
        )

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        assert any(
            finding.code == "forbidden_default_privilege"
            and finding.role == env.runtime_role
            and finding.privilege == "TRUNCATE"
            and env.second_migration_role in finding.message
            for finding in report.findings
        ), str(report)


async def test_apply_clean_run_emits_no_owner_revoke_warnings(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        warnings: list[str] = []

        def _capture_log(_conn: asyncpg.Connection, msg: asyncpg.PostgresLogMessage) -> None:
            if msg.severity == "WARNING":
                warnings.append(str(msg))

        env.admin.add_log_listener(_capture_log)
        try:
            await apply_role_baseline(env.admin, config)
        finally:
            env.admin.remove_log_listener(_capture_log)

        assert warnings == [], f"unexpected WARNING(s) on clean apply: {warnings!r}"


async def test_verify_rejects_public_grants_and_defaults_and_apply_clears_them(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        q = _q(env.schema)
        owner_q = _q(env.owner_role)
        await env.admin.execute(f"GRANT USAGE, CREATE ON SCHEMA {q} TO PUBLIC")
        await env.admin.execute(f"GRANT SELECT ON TABLE {q}.jobs TO PUBLIC")
        await env.admin.execute(f"GRANT USAGE ON SEQUENCE {q}.jobs_id_seq TO PUBLIC")
        await env.admin.execute(f"GRANT EXECUTE ON FUNCTION {q}.runtime_constant() TO PUBLIC")
        await env.admin.execute(f"GRANT USAGE ON TYPE {q}.job_status TO PUBLIC")
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {owner_q} IN SCHEMA {q} "
            "GRANT SELECT ON TABLES TO PUBLIC"
        )

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        public_findings = [finding for finding in report.findings if finding.role == "PUBLIC"]
        assert {(finding.object_name, finding.privilege) for finding in public_findings} >= {
            (env.schema, "USAGE"),
            (env.schema, "CREATE"),
            (f"{env.schema}.jobs", "SELECT"),
            (f"{env.schema}.jobs_id_seq", "USAGE"),
            (f"{env.schema}.runtime_constant()", "EXECUTE"),
            (f"{env.schema}.job_status", "USAGE"),
        }, str(report)
        assert all(
            finding.message.startswith("PUBLIC must not have") for finding in public_findings
        ), str(report)
        assert any(
            finding.code == "forbidden_default_privilege"
            and "default SELECT on TABLES" in finding.message
            for finding in public_findings
        ), str(report)

        await apply_role_baseline(env.admin, config)

        cleared = await verify_role_baseline(env.admin, config)
        assert cleared.ok, str(cleared)


async def test_verify_rejects_unlisted_grantor_schema_scoped_and_grant_option_defaults(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        q = _q(env.schema)
        unlisted_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {unlisted_q} IN SCHEMA {q} "
            f"GRANT TRUNCATE ON TABLES TO {runtime_q}"
        )
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {unlisted_q} "
            f"GRANT SELECT ON TABLES TO {runtime_q} WITH GRANT OPTION"
        )

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        assert any(
            finding.code == "forbidden_default_privilege"
            and finding.role == env.runtime_role
            and finding.privilege == "TRUNCATE"
            and env.second_migration_role in finding.message
            and "global default privileges" not in finding.message
            for finding in report.findings
        ), str(report)
        assert any(
            finding.code == "forbidden_default_grant_option"
            and finding.role == env.runtime_role
            and finding.privilege == "SELECT"
            and env.second_migration_role in finding.message
            and "global default privileges" in finding.message
            for finding in report.findings
        ), str(report)


async def test_verify_default_privileges_follow_usable_role_membership(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        group_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} IN SCHEMA {_q(env.schema)} "
            f"GRANT TRUNCATE ON TABLES TO {group_q}"
        )
        await env.admin.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} IN SCHEMA {_q(env.schema)} "
            f"GRANT SELECT ON TABLES TO {group_q} WITH GRANT OPTION"
        )
        await env.admin.execute(f"GRANT {group_q} TO {runtime_q} WITH INHERIT FALSE, SET FALSE")

        report = await verify_role_baseline(env.admin, config)

        assert report.ok, str(report)

        await env.admin.execute(f"GRANT {group_q} TO {runtime_q} WITH INHERIT TRUE, SET FALSE")
        usable_report = await verify_role_baseline(env.admin, config)
        assert any(
            finding.code == "forbidden_default_privilege"
            and finding.role == env.runtime_role
            and finding.privilege == "TRUNCATE"
            for finding in usable_report.findings
        ), str(usable_report)
        assert any(
            finding.code == "forbidden_default_grant_option"
            and finding.role == env.runtime_role
            and finding.privilege == "SELECT"
            for finding in usable_report.findings
        ), str(usable_report)


async def test_verify_rejects_inert_runtime_to_migration_membership(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        await env.admin.execute(
            f"GRANT {_q(env.migration_role)} TO {_q(env.runtime_role)} "
            "WITH INHERIT FALSE, SET FALSE"
        )

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        assert any(
            finding.code == "forbidden_migration_membership"
            and finding.role == env.runtime_role
            and finding.object_name == env.migration_role
            for finding in report.findings
        ), str(report)


async def test_verify_rejects_indirect_owner_membership_via_intermediate_role(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        intermediate_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        owner_q = _q(env.owner_role)
        await env.admin.execute(f"GRANT {owner_q} TO {intermediate_q}")
        await env.admin.execute(
            f"GRANT {intermediate_q} TO {runtime_q} WITH INHERIT TRUE, SET FALSE"
        )

        report = await verify_role_baseline(env.admin, config)

        assert not report.ok
        assert any(
            finding.code == "forbidden_owner_membership"
            and finding.role == env.runtime_role
            and finding.object_name == env.owner_role
            and "intermediate role" in finding.message
            for finding in report.findings
        ), str(report)

        # Apply revokes only direct memberships, so the intermediate chain is
        # left for a DBA and verification keeps reporting it.
        await apply_role_baseline(env.admin, config)
        still = await verify_role_baseline(env.admin, config)
        assert any(
            finding.code == "forbidden_owner_membership" and "intermediate role" in finding.message
            for finding in still.findings
        ), str(still)


async def test_verify_rejects_admin_and_grant_options_via_inherit_only_intermediate_role(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        q = _q(env.schema)
        intermediate_q = _q(env.second_migration_role)
        runtime_q = _q(env.runtime_role)
        group = f"tq-delegating-group-{new_base62(6).lower()}"
        group_q = _q(group)
        await env.admin.execute(f"CREATE ROLE {group_q} NOLOGIN")
        try:
            # The intermediate role is reachable from the runtime role only
            # through its INHERIT TRUE (USAGE) membership; it holds both an
            # ADMIN OPTION on a third role and a GRANT OPTION on a required
            # table privilege.
            await env.admin.execute(f"GRANT {group_q} TO {intermediate_q} WITH ADMIN OPTION")
            await env.admin.execute(
                f"GRANT SELECT ON TABLE {q}.jobs TO {intermediate_q} WITH GRANT OPTION"
            )
            await env.admin.execute(
                f"GRANT {intermediate_q} TO {runtime_q} WITH INHERIT TRUE, SET FALSE"
            )

            report = await verify_role_baseline(env.admin, config)

            assert not report.ok
            assert any(
                finding.code == "forbidden_role_admin_option"
                and finding.role == env.runtime_role
                and finding.object_name == group
                for finding in report.findings
            ), str(report)
            assert any(
                finding.code == "forbidden_grant_option"
                and finding.role == env.runtime_role
                and finding.object_name == f"{env.schema}.jobs"
                and finding.privilege == "SELECT"
                for finding in report.findings
            ), str(report)
        finally:
            await env.admin.execute(f"REVOKE {group_q} FROM {intermediate_q}")
            await env.admin.execute(f"DROP ROLE {group_q}")


async def test_verify_accepts_effective_owner_membership_with_multiple_grantors(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)
        owner_q = _q(env.owner_role)
        migration_q = _q(env.migration_role)
        alternate_grantor_q = _q(env.second_migration_role)
        await env.admin.execute(f"GRANT {owner_q} TO {alternate_grantor_q} WITH ADMIN OPTION")
        alternate_grantor = await asyncpg.connect(
            _dsn_for_role(env.admin_dsn, env.second_migration_role, env.password)
        )
        try:
            await alternate_grantor.execute(
                f"GRANT {owner_q} TO {migration_q} WITH INHERIT FALSE, SET FALSE"
            )
        finally:
            await alternate_grantor.close()

        effective = await env.admin.fetchrow(
            "SELECT pg_catalog.pg_has_role($1::text, $2::text, 'USAGE') AS has_usage, "
            "pg_catalog.pg_has_role($1::text, $2::text, 'SET') AS has_set",
            env.migration_role,
            env.owner_role,
        )
        assert effective is not None
        assert effective["has_usage"] is True
        assert effective["has_set"] is True

        report = await verify_role_baseline(env.admin, config)

        assert report.ok, str(report)


async def test_non_superuser_createrole_admin_bootstraps_and_applies_baseline(
    role_admin_dsn: str,
    role_container: Any,
) -> None:
    admin = await asyncpg.connect(role_admin_dsn)
    suffix = new_base62(10).lower()
    schema = f"tq_roles_boot_{suffix}"
    boot_admin = f"boot-admin-{suffix}"
    owner = f"tq-roles-owner-{suffix}"
    migration = f"Svc.OpsMigrate@corp-{suffix}"
    runtime = f"Runtime.Ops@corp-{suffix}"
    database = f"tq_roles_boot_db_{suffix}"
    config = RoleBaselineConfig(
        schema=schema,
        owner_role=owner,
        migration_roles=(migration,),
        runtime_roles=(runtime,),
    )
    try:
        boot_stmt = await admin.fetchval(
            "SELECT pg_catalog.format("
            "'CREATE ROLE %I LOGIN PASSWORD %L CREATEROLE', $1::text, $2::text)",
            boot_admin,
            _ROLE_PASSWORD,
        )
        await admin.execute(str(boot_stmt))
        # A database owned by the CREATEROLE admin is the realistic starting
        # point: ownership implies CREATE WITH GRANT OPTION, so it can grant
        # CREATE on it to the migration identity itself.
        await admin.execute(f'CREATE DATABASE "{database}" OWNER "{boot_admin}"')
        assert await admin.fetchval(
            "SELECT pg_catalog.has_database_privilege($1::text, $2::text, "
            "'CREATE WITH GRANT OPTION')",
            boot_admin,
            database,
        )
        boot_dsn = _dsn_for_role(_dsn_for_database(role_admin_dsn, database), boot_admin)
        migrate_dsn = _dsn_for_role(_dsn_for_database(role_admin_dsn, database), migration)

        bootstrap = await _run_bootstrap(
            role_container,
            user=boot_admin,
            database=database,
            schema=schema,
            owner_role=owner,
            migration_role=migration,
            runtime_role=runtime,
        )
        assert bootstrap.returncode == 0, bootstrap.stdout + bootstrap.stderr
        assert await admin.fetchval(
            "SELECT pg_catalog.has_database_privilege($1::text, $2::text, 'CREATE')",
            migration,
            database,
        )

        # The bootstrap creates login roles without passwords (credentials
        # come from the cluster's identity method); the test sets one so the
        # migration identity can authenticate over TCP.
        set_password = await admin.fetchval(
            "SELECT pg_catalog.format('ALTER ROLE %I PASSWORD %L', $1::text, $2::text)",
            migration,
            _ROLE_PASSWORD,
        )
        await admin.execute(str(set_password))

        # PostgreSQL 16+ gives a CREATEROLE creator only an inert membership
        # in the roles it created (recorded with the creating superuser as
        # grantor); the bootstrap must have made the owner role effectively
        # usable for the admin with INHERIT (USAGE) and SET, which is exactly
        # what ALTER DEFAULT PRIVILEGES FOR ROLE and ALTER ... OWNER TO need.
        effective_membership = await admin.fetchrow(
            """
            SELECT
                pg_catalog.pg_has_role($1::text, $2::text, 'USAGE') AS has_usage,
                pg_catalog.pg_has_role($1::text, $2::text, 'SET') AS has_set,
                EXISTS (
                    SELECT 1
                      FROM pg_catalog.pg_auth_members AS am
                      JOIN pg_catalog.pg_roles AS granted ON granted.oid = am.roleid
                      JOIN pg_catalog.pg_roles AS member ON member.oid = am.member
                     WHERE granted.rolname = $2 AND member.rolname = $1
                       AND am.admin_option
                ) AS has_admin
            """,
            boot_admin,
            owner,
        )
        assert effective_membership is not None
        assert effective_membership["has_usage"] is True
        assert effective_membership["has_set"] is True
        assert effective_membership["has_admin"] is True

        migration_conn = await asyncpg.connect(migrate_dsn)
        try:
            await migration_conn.execute(f"CREATE SCHEMA {_q(schema)}")
            await migration_conn.execute(
                f"CREATE TABLE {_q(schema)}.jobs (id bigint PRIMARY KEY, queue text)"
            )
        finally:
            await migration_conn.close()

        boot = await asyncpg.connect(boot_dsn)
        try:
            await apply_role_baseline(boot, config)
        finally:
            await boot.close()

        # Verification and the ownership check run inside the throwaway
        # database, where the schema and its objects live.
        check_conn = await asyncpg.connect(_dsn_for_database(role_admin_dsn, database))
        try:
            report = await verify_role_baseline(check_conn, config)
            assert report.ok, str(report)
            jobs_owner = await check_conn.fetchval(
                "SELECT pg_catalog.pg_get_userbyid(c.relowner) "
                "FROM pg_catalog.pg_class AS c "
                "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
                "WHERE n.nspname = $1 AND c.relname = 'jobs'",
                schema,
            )
            assert jobs_owner == owner
        finally:
            await check_conn.close()
    finally:
        if await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", database):
            # Clear each role's privileges and memberships inside the
            # throwaway database (memberships are cluster-wide but shared
            # catalogs are cleared through DROP OWNED), members first so the
            # admin's grants lose their dependents, then drop the database
            # and the cluster roles.
            check_conn = await asyncpg.connect(_dsn_for_database(role_admin_dsn, database))
            try:
                for role in (runtime, migration, boot_admin):
                    drop_owned = await check_conn.fetchval(
                        "SELECT pg_catalog.format('DROP OWNED BY %I', $1::text)", role
                    )
                    await check_conn.execute(str(drop_owned))
            finally:
                await check_conn.close()
            drop_database = await admin.fetchval(
                "SELECT pg_catalog.format('DROP DATABASE IF EXISTS %I', $1::text)", database
            )
            await admin.execute(str(drop_database))
        await _drop_schemas_and_roles(admin, [], [owner, boot_admin, migration, runtime])
        await admin.close()


async def test_verify_rejects_delegation_and_defaults_via_set_then_inherit_chain(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)

        suffix = new_base62(6).lower()
        mid = f"tq-mid-{suffix}"
        holder = f"tq-holder-{suffix}"
        target = f"tq-target-{suffix}"
        extra_roles = [mid, holder, target]
        try:
            await _create_role(env.admin, mid)
            await _create_role(env.admin, holder, login=True)
            await _create_role(env.admin, target)

            # runtime --SET--> mid --INHERIT--> holder --(ADMIN OPTION)--> target
            await env.admin.execute(
                f"GRANT {_q(mid)} TO {_q(env.runtime_role)} WITH INHERIT FALSE, SET TRUE"
            )
            await env.admin.execute(f"GRANT {_q(holder)} TO {_q(mid)} WITH INHERIT TRUE, SET FALSE")
            await env.admin.execute(
                f"GRANT {_q(target)} TO {_q(holder)} WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )

            # Confirm the escalation path works on live PostgreSQL, then clean
            # up the granted membership so verification inspects the chain itself.
            runtime_conn = await asyncpg.connect(
                _dsn_for_role(env.admin_dsn, env.runtime_role, env.password)
            )
            try:
                await runtime_conn.execute(f"SET ROLE {_q(mid)}")
                await runtime_conn.execute(f"GRANT {_q(target)} TO {_q(env.runtime_role)}")
            finally:
                await runtime_conn.close()
            assert await env.admin.fetchval(
                "SELECT 1 FROM pg_catalog.pg_auth_members AS am "
                "JOIN pg_catalog.pg_roles AS g ON g.oid = am.roleid "
                "JOIN pg_catalog.pg_roles AS m ON m.oid = am.member "
                "WHERE g.rolname = $1 AND m.rolname = $2",
                target,
                env.runtime_role,
            )
            await env.admin.execute(
                f"REVOKE {_q(target)} FROM {_q(env.runtime_role)} GRANTED BY {_q(holder)}"
            )

            await env.admin.execute(
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} "
                f"IN SCHEMA {_q(env.schema)} GRANT TRUNCATE ON TABLES TO {_q(holder)}"
            )
            await env.admin.execute(
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} "
                f"IN SCHEMA {_q(env.schema)} GRANT SELECT ON TABLES TO {_q(holder)} "
                "WITH GRANT OPTION"
            )

            report = await verify_role_baseline(env.admin, config)
            assert any(
                finding.code == "forbidden_role_admin_option"
                and finding.role == env.runtime_role
                and finding.object_name == target
                for finding in report.findings
            ), str(report)
            assert any(
                finding.code == "forbidden_default_privilege"
                and finding.role == env.runtime_role
                and finding.privilege == "TRUNCATE"
                for finding in report.findings
            ), str(report)
            assert any(
                finding.code == "forbidden_default_grant_option"
                and finding.role == env.runtime_role
                and finding.privilege == "SELECT"
                for finding in report.findings
            ), str(report)
        finally:
            with suppress(asyncpg.PostgresError):
                await env.admin.execute(
                    f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(env.owner_role)} "
                    f"IN SCHEMA {_q(env.schema)} REVOKE ALL ON TABLES FROM {_q(holder)}"
                )
            for statement in (
                f"REVOKE {_q(target)} FROM {_q(env.runtime_role)} GRANTED BY {_q(holder)}",
                f"REVOKE {_q(target)} FROM {_q(holder)}",
                f"REVOKE {_q(holder)} FROM {_q(mid)}",
                f"REVOKE {_q(mid)} FROM {_q(env.runtime_role)}",
            ):
                with suppress(asyncpg.PostgresError):
                    await env.admin.execute(statement)
            await _drop_schemas_and_roles(env.admin, [], extra_roles)


async def test_apply_revokes_direct_memberships_from_alternate_grantor_and_verify_names_grantor(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)

        grantor = env.second_migration_role
        try:
            await env.admin.execute(
                f"GRANT {_q(env.owner_role)} TO {_q(grantor)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            await env.admin.execute(
                f"GRANT {_q(env.migration_role)} TO {_q(grantor)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            grantor_conn = await asyncpg.connect(
                _dsn_for_role(env.admin_dsn, grantor, env.password)
            )
            try:
                await grantor_conn.execute(
                    f"GRANT {_q(env.owner_role)} TO {_q(env.runtime_role)} "
                    "WITH INHERIT TRUE, SET TRUE"
                )
                await grantor_conn.execute(
                    f"GRANT {_q(env.migration_role)} TO {_q(env.runtime_role)} "
                    "WITH INHERIT TRUE, SET TRUE"
                )
            finally:
                await grantor_conn.close()

            before = await verify_role_baseline(env.admin, config)
            assert any(
                finding.code == "forbidden_owner_membership"
                and finding.role == env.runtime_role
                and finding.object_name == env.owner_role
                and grantor in finding.message
                for finding in before.findings
            ), str(before)
            assert any(
                finding.code == "forbidden_migration_membership"
                and finding.role == env.runtime_role
                and finding.object_name == env.migration_role
                and grantor in finding.message
                for finding in before.findings
            ), str(before)

            await apply_role_baseline(env.admin, config)

            after = await verify_role_baseline(env.admin, config)
            assert after.ok, str(after)
        finally:
            for statement in (
                f"REVOKE {_q(env.owner_role)} FROM {_q(env.runtime_role)} GRANTED BY {_q(grantor)}",
                f"REVOKE {_q(env.migration_role)} FROM {_q(env.runtime_role)} "
                f"GRANTED BY {_q(grantor)}",
                f"REVOKE {_q(env.owner_role)} FROM {_q(grantor)}",
                f"REVOKE {_q(env.migration_role)} FROM {_q(grantor)}",
            ):
                with suppress(asyncpg.PostgresError):
                    await env.admin.execute(statement)


async def test_apply_refuses_unrevocable_foreign_grantor_membership(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)

        grantor = env.second_migration_role
        role_admin = f"tq-role-admin-{new_base62(6).lower()}"
        try:
            await _create_role(env.admin, role_admin, login=True)
            await env.admin.execute(
                f"GRANT {_q(env.owner_role)} TO {_q(role_admin)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            await env.admin.execute(
                f"GRANT {_q(env.migration_role)} TO {_q(role_admin)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            await env.admin.execute(
                f"GRANT {_q(env.owner_role)} TO {_q(grantor)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            await env.admin.execute(
                f"GRANT {_q(env.migration_role)} TO {_q(grantor)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            grantor_conn = await asyncpg.connect(
                _dsn_for_role(env.admin_dsn, grantor, env.password)
            )
            try:
                await grantor_conn.execute(
                    f"GRANT {_q(env.owner_role)} TO {_q(env.runtime_role)} "
                    "WITH INHERIT TRUE, SET TRUE"
                )
            finally:
                await grantor_conn.close()

            role_admin_conn = await asyncpg.connect(
                _dsn_for_role(env.admin_dsn, role_admin, env.password)
            )
            try:
                with pytest.raises(asyncpg.PostgresError) as owner_exc:
                    await apply_role_baseline(role_admin_conn, config)
                assert grantor in str(owner_exc.value), str(owner_exc.value)

                await env.admin.execute(
                    f"REVOKE {_q(env.owner_role)} FROM {_q(env.runtime_role)} "
                    f"GRANTED BY {_q(grantor)}"
                )
                grantor_conn = await asyncpg.connect(
                    _dsn_for_role(env.admin_dsn, grantor, env.password)
                )
                try:
                    await grantor_conn.execute(
                        f"GRANT {_q(env.migration_role)} TO {_q(env.runtime_role)} "
                        "WITH INHERIT TRUE, SET TRUE"
                    )
                finally:
                    await grantor_conn.close()

                with pytest.raises(asyncpg.PostgresError) as migration_exc:
                    await apply_role_baseline(role_admin_conn, config)
                assert grantor in str(migration_exc.value), str(migration_exc.value)
            finally:
                await role_admin_conn.close()
        finally:
            for statement in (
                f"REVOKE {_q(env.owner_role)} FROM {_q(env.runtime_role)} GRANTED BY {_q(grantor)}",
                f"REVOKE {_q(env.migration_role)} FROM {_q(env.runtime_role)} "
                f"GRANTED BY {_q(grantor)}",
                f"REVOKE {_q(env.owner_role)} FROM {_q(grantor)}",
                f"REVOKE {_q(env.migration_role)} FROM {_q(grantor)}",
                f"REVOKE {_q(env.owner_role)} FROM {_q(role_admin)}",
                f"REVOKE {_q(env.migration_role)} FROM {_q(role_admin)}",
            ):
                with suppress(asyncpg.PostgresError):
                    await env.admin.execute(statement)
            await _drop_schemas_and_roles(env.admin, [], [role_admin])


async def test_apply_converges_foreign_granted_membership_when_admin_inherits_grantor(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)

        grantor = env.second_migration_role
        role_admin = f"tq-role-admin-{new_base62(6).lower()}"
        try:
            await _create_role(env.admin, role_admin, login=True)
            # ADMIN OPTION on the target roles plus inheritable membership in
            # the foreign grantor: the exact rights PostgreSQL 16+ requires to
            # revoke a membership that grantor issued.
            await env.admin.execute(
                f"GRANT {_q(env.owner_role)} TO {_q(role_admin)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            await env.admin.execute(
                f"GRANT {_q(env.migration_role)} TO {_q(role_admin)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            await env.admin.execute(
                f"GRANT {_q(grantor)} TO {_q(role_admin)} WITH INHERIT TRUE, SET FALSE"
            )
            await env.admin.execute(
                f"GRANT {_q(env.owner_role)} TO {_q(grantor)} "
                "WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )
            grantor_conn = await asyncpg.connect(
                _dsn_for_role(env.admin_dsn, grantor, env.password)
            )
            try:
                await grantor_conn.execute(
                    f"GRANT {_q(env.owner_role)} TO {_q(env.runtime_role)} "
                    "WITH INHERIT TRUE, SET TRUE"
                )
            finally:
                await grantor_conn.close()

            before = await verify_role_baseline(env.admin, config)
            assert not before.ok, str(before)

            role_admin_conn = await asyncpg.connect(
                _dsn_for_role(env.admin_dsn, role_admin, env.password)
            )
            try:
                await apply_role_baseline(role_admin_conn, config)
            finally:
                await role_admin_conn.close()

            after = await verify_role_baseline(env.admin, config)
            assert after.ok, str(after)
        finally:
            for statement in (
                f"REVOKE {_q(env.owner_role)} FROM {_q(env.runtime_role)} GRANTED BY {_q(grantor)}",
                f"REVOKE {_q(env.owner_role)} FROM {_q(grantor)}",
                f"REVOKE {_q(grantor)} FROM {_q(role_admin)}",
                f"REVOKE {_q(env.owner_role)} FROM {_q(role_admin)}",
                f"REVOKE {_q(env.migration_role)} FROM {_q(role_admin)}",
            ):
                with suppress(asyncpg.PostgresError):
                    await env.admin.execute(statement)
            await _drop_schemas_and_roles(env.admin, [], [role_admin])


async def test_verify_allows_inherit_then_set_chain_as_unreachable(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)
        await apply_role_baseline(env.admin, config)

        suffix = new_base62(6).lower()
        mid = f"tq-mid-{suffix}"
        hold = f"tq-hold-{suffix}"
        target = f"tq-target-{suffix}"
        extra_roles = [mid, hold, target]
        try:
            await _create_role(env.admin, mid)
            await _create_role(env.admin, hold)
            await _create_role(env.admin, target)

            # runtime --(INHERIT only)--> mid --(SET only)--> hold. The
            # runtime role cannot even assume mid (no SET edge from it), and
            # SET ROLE evaluates from SESSION_USER anyway, so `hold` is
            # unreachable and its ADMIN OPTION on `target` must not be
            # reported.
            await env.admin.execute(
                f"GRANT {_q(mid)} TO {_q(env.runtime_role)} WITH INHERIT TRUE, SET FALSE"
            )
            await env.admin.execute(f"GRANT {_q(hold)} TO {_q(mid)} WITH INHERIT FALSE, SET TRUE")
            await env.admin.execute(
                f"GRANT {_q(target)} TO {_q(hold)} WITH ADMIN OPTION, INHERIT TRUE, SET TRUE"
            )

            report = await verify_role_baseline(env.admin, config)
            assert report.ok, str(report)
        finally:
            for statement in (
                f"REVOKE {_q(target)} FROM {_q(hold)}",
                f"REVOKE {_q(hold)} FROM {_q(mid)}",
                f"REVOKE {_q(mid)} FROM {_q(env.runtime_role)}",
            ):
                with suppress(asyncpg.PostgresError):
                    await env.admin.execute(statement)
            await _drop_schemas_and_roles(env.admin, [], extra_roles)


async def test_bootstrap_refuses_preexisting_role_without_admin_option(
    role_admin_dsn: str,
    role_container: Any,
) -> None:
    admin = await asyncpg.connect(role_admin_dsn)
    suffix = new_base62(10).lower()
    schema = f"tq_pf_{suffix}"
    boot_admin = f"boot-admin-{suffix}"
    owner = f"tq-pf-owner-{suffix}"
    migration = f"Svc.PFMigrate@corp-{suffix}"
    runtime = f"Runtime.PF@corp-{suffix}"
    try:
        boot_stmt = await admin.fetchval(
            "SELECT pg_catalog.format("
            "'CREATE ROLE %I LOGIN PASSWORD %L CREATEROLE', $1::text, $2::text)",
            boot_admin,
            _ROLE_PASSWORD,
        )
        await admin.execute(str(boot_stmt))
        # Give the boot admin the database grant authority it needs so the
        # only missing prerequisite is the ADMIN OPTION checked below.
        grant_stmt = await admin.fetchval(
            "SELECT pg_catalog.format("
            "'GRANT CREATE ON DATABASE %I TO %I WITH GRANT OPTION', "
            "current_database(), $1::text)",
            boot_admin,
        )
        await admin.execute(str(grant_stmt))
        # A pre-existing shared owner role the CREATEROLE boot admin holds no
        # ADMIN OPTION on: the managed-identity starting point the preflight
        # guards. The migration and runtime roles are left missing.
        owner_stmt = await admin.fetchval(
            "SELECT pg_catalog.format('CREATE ROLE %I NOLOGIN', $1::text)", owner
        )
        await admin.execute(str(owner_stmt))

        bootstrap = await _run_bootstrap(
            role_container,
            user=boot_admin,
            database="taskq",
            schema=schema,
            owner_role=owner,
            migration_role=migration,
            runtime_role=runtime,
        )

        assert bootstrap.returncode != 0, bootstrap.stdout
        assert owner in bootstrap.stderr, bootstrap.stderr
        # The refusal fired before any mutation: the missing migration and
        # runtime roles were not created (without the preflight the run
        # aborts only later, after creating them).
        for role in (migration, runtime):
            assert (
                await admin.fetchval("SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1", role)
                is None
            ), role
    finally:
        await _drop_schemas_and_roles(admin, [], [owner, boot_admin, migration, runtime])
        await admin.close()


async def test_bootstrap_refuses_database_without_create_grant_authority(
    role_admin_dsn: str,
    role_container: Any,
) -> None:
    admin = await asyncpg.connect(role_admin_dsn)
    suffix = new_base62(10).lower()
    schema = f"tq_dbpf_{suffix}"
    boot_admin = f"boot-admin-{suffix}"
    owner = f"tq-dbpf-owner-{suffix}"
    migration = f"Svc.DBPFMigrate@corp-{suffix}"
    runtime = f"Runtime.DBPF@corp-{suffix}"
    database = f"tq_dbpf_db_{suffix}"
    try:
        boot_stmt = await admin.fetchval(
            "SELECT pg_catalog.format("
            "'CREATE ROLE %I LOGIN PASSWORD %L CREATEROLE', $1::text, $2::text)",
            boot_admin,
            _ROLE_PASSWORD,
        )
        await admin.execute(str(boot_stmt))
        # The database belongs to the cluster administrator, so the CREATEROLE
        # boot admin has neither ownership nor CREATE WITH GRANT OPTION on it.
        await admin.execute(f'CREATE DATABASE "{database}"')

        bootstrap = await _run_bootstrap(
            role_container,
            user=boot_admin,
            database=database,
            schema=schema,
            owner_role=owner,
            migration_role=migration,
            runtime_role=runtime,
        )

        assert bootstrap.returncode != 0, bootstrap.stdout
        assert database in bootstrap.stderr, bootstrap.stderr
        assert "CREATE WITH GRANT OPTION" in bootstrap.stderr, bootstrap.stderr
        # The refusal fired before any role mutation: none of the roles were
        # created and the pre-existing migration grant authority was not
        # exercised with PostgreSQL's silent no-privileges warning.
        for role in (owner, migration, runtime):
            assert (
                await admin.fetchval("SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1", role)
                is None
            ), role

        # Once the database owner delegates CREATE WITH GRANT OPTION, the
        # non-owner CREATEROLE admin passes the preflight and the migration
        # role receives database CREATE.
        grant_stmt = await admin.fetchval(
            "SELECT pg_catalog.format("
            "'GRANT CREATE ON DATABASE %I TO %I WITH GRANT OPTION', $1::text, $2::text)",
            database,
            boot_admin,
        )
        await admin.execute(str(grant_stmt))
        bootstrap = await _run_bootstrap(
            role_container,
            user=boot_admin,
            database=database,
            schema=schema,
            owner_role=owner,
            migration_role=migration,
            runtime_role=runtime,
        )
        assert bootstrap.returncode == 0, bootstrap.stdout + bootstrap.stderr
        assert await admin.fetchval(
            "SELECT pg_catalog.has_database_privilege($1::text, $2::text, 'CREATE')",
            migration,
            database,
        )
    finally:
        if await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", database):
            drop_database = await admin.fetchval(
                "SELECT pg_catalog.format('DROP DATABASE IF EXISTS %I', $1::text)", database
            )
            await admin.execute(str(drop_database))
        await _drop_schemas_and_roles(admin, [], [owner, boot_admin, migration, runtime])
        await admin.close()
