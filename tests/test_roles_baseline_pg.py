"""Real-PostgreSQL tests for the packaged role baseline and verifier.

Every test provisions a disposable schema and uniquely named non-superuser
roles on the module's disposable role container, then drops the schema and
roles in ``finally`` cleanup. The baseline is exercised against the real
bundled migrations for fresh, post-phase, multi-identity, and existing-schema
adoption scenarios; the fail-closed verifier matrix runs over a compact
schema carrying every object class the verifier inspects.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from urllib.parse import quote, urlsplit, urlunsplit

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

pytestmark = pytest.mark.integration

_ROLE_PASSWORD = "tplrole"


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _dsn_for_role(base_dsn: str, role: str, password: str) -> str:
    parts = urlsplit(base_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    userinfo = f"{quote(role, safe='')}:{quote(password, safe='')}"
    return urlunsplit(
        (parts.scheme, f"{userinfo}@{host_and_port}", parts.path, parts.query, parts.fragment)
    )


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
        await admin.execute(
            str(
                await admin.fetchval(
                    "SELECT pg_catalog.format('CREATE ROLE %I NOLOGIN', $1::text)", owner
                )
            )
        )
        for role in (migrate_one, migrate_two, runtime):
            statement = await admin.fetchval(
                "SELECT pg_catalog.format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await admin.execute(str(statement))
        for role in (migrate_one, migrate_two):
            statement = await admin.fetchval(
                "SELECT pg_catalog.format("
                "'GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
                role,
            )
            await admin.execute(str(statement))
        # Keep the trusted extension owned by the administrator so test role
        # teardown never owns or drops database-wide extension objects.
        await admin.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
        yield env
    finally:
        errors: list[Exception] = []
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
                    "SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1", role
                )
                if exists is None:
                    continue
                drop_owned = await admin.fetchval(
                    "SELECT pg_catalog.format('DROP OWNED BY %I', $1::text)", role
                )
                await admin.execute(str(drop_owned))
                drop_role = await admin.fetchval(
                    "SELECT pg_catalog.format('DROP ROLE %I', $1::text)", role
                )
                await admin.execute(str(drop_role))
            except Exception as exc:
                errors.append(exc)
        await admin.close()
        if errors:
            raise ExceptionGroup("role test cleanup failed", errors)


async def _create_minimal_schema(conn: asyncpg.Connection, schema: str) -> None:
    q = _q(schema)
    statements = [
        f"CREATE SCHEMA {q}",
        f"CREATE TABLE {q}.schema_migrations (version text PRIMARY KEY)",
        f"CREATE TABLE {q}.jobs (id bigserial PRIMARY KEY, status text)",
        f"CREATE TABLE {q}.wf_node (id int)",
        f"CREATE TABLE {q}.maintenance_leader (id int)",
        f"CREATE SEQUENCE {q}.wf_seq",
        f"CREATE VIEW {q}.jobs_view AS SELECT id FROM {q}.jobs",  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
        f"CREATE MATERIALIZED VIEW {q}.jobs_mv AS SELECT id FROM {q}.jobs",  # noqa: S608  # Why: schema is an internal generated identifier quoted by _q.
        f"CREATE TYPE {q}.job_status AS ENUM ('pending', 'running')",
        f"CREATE DOMAIN {q}.nonempty_text AS text CHECK (VALUE <> '')",
        f"CREATE TYPE {q}.int_range AS RANGE (subtype = integer)",
        f"CREATE TYPE {q}.pair AS (left_value int, right_value int)",
        f"CREATE FUNCTION {q}.runtime_constant() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
        f"CREATE FUNCTION {q}.runtime_echo(value int) RETURNS int LANGUAGE sql AS $$ SELECT value $$",
    ]
    for statement in statements:
        await conn.execute(statement)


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


@pytest.mark.parametrize("use_rendered_sql", [False, True], ids=["api", "rendered-sql"])
async def test_apply_bounds_ddl_lock_wait_and_preserves_session_override(
    role_admin_dsn: str,
    use_rendered_sql: bool,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        config = env.config()
        await _create_minimal_schema(env.admin, env.schema)

        async def apply() -> None:
            if use_rendered_sql:
                await env.admin.execute(render_role_baseline_sql(config))
            else:
                await apply_role_baseline(env.admin, config)

        transaction = env.admin.transaction()
        await transaction.start()
        try:
            await apply()
            assert (
                await env.admin.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
                == "30s"
            )
        finally:
            await transaction.rollback()

        transaction = env.admin.transaction()
        await transaction.start()
        try:
            await env.admin.execute("SET LOCAL lock_timeout = '250ms'")
            await apply()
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
            await holder.execute(f"LOCK TABLE {_q(env.schema)}.jobs IN ACCESS SHARE MODE")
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


async def test_schema_beyond_postgresql_identifier_limit_is_normalized_and_verified(
    role_admin_dsn: str,
) -> None:
    async with _role_environment(role_admin_dsn) as env:
        schema = "t" + "x" * 63
        config = env.config(schema=schema)
        try:
            await apply_role_baseline(env.admin, config)

            report = await verify_role_baseline(env.admin, config)
            assert report.ok, str(report)
        finally:
            await env.admin.execute(f"DROP SCHEMA IF EXISTS {_q(schema)} CASCADE")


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
