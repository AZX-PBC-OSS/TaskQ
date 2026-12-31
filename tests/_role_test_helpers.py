"""Shared helpers for the role-baseline suites that provision cluster roles.

Not a test module. The three behaviour suites that exercise the role baseline
against the disposable role container -- ``test_roles_baseline_pg.py``,
``test_cli_roles.py``, and ``test_roles_e2e_pg.py`` -- each provision
non-superuser roles, build role-authenticated DSNs, and tear down schemas and
roles afterwards. The identifier quoting, DSN rewriting, provisioning
statements, teardown, and the compact schema the verifier is pointed at lived
triplicated with drift; they live here once. The password constant is imported
from :mod:`tests._template_db_fixtures` so one value backs every suite, and
each suite keeps its own environment dataclass and domain-specific wrappers
local.
"""

from __future__ import annotations

from collections.abc import Sequence
from urllib.parse import quote, urlsplit, urlunsplit

import asyncpg

from tests._template_db_fixtures import _ROLE_PASSWORD

__all__ = [
    "_ROLE_PASSWORD",
    "_create_minimal_schema",
    "_create_role",
    "_drop_schemas_and_roles",
    "_dsn_for_database",
    "_dsn_for_role",
    "_grant_create_on_database",
    "_q",
]


def _q(identifier: str) -> str:
    """Quote one identifier as a SQL identifier literal."""
    return '"' + identifier.replace('"', '""') + '"'


def _dsn_for_role(base_dsn: str, role: str, password: str = _ROLE_PASSWORD) -> str:
    """Rewrite *base_dsn* to authenticate as *role* with *password*."""
    parts = urlsplit(base_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    userinfo = f"{quote(role, safe='')}:{quote(password, safe='')}"
    return urlunsplit(
        (parts.scheme, f"{userinfo}@{host_and_port}", parts.path, parts.query, parts.fragment)
    )


def _dsn_for_database(base_dsn: str, database: str) -> str:
    """Rewrite *base_dsn* to target *database* with its credentials kept."""
    parts = urlsplit(base_dsn)
    return urlunsplit((parts.scheme, parts.netloc, f"/{database}", parts.query, parts.fragment))


async def _create_role(
    conn: asyncpg.Connection, role: str, *, login: bool = False, password: str = _ROLE_PASSWORD
) -> None:
    """Create one cluster role through ``format()`` identifier quoting."""
    if login:
        statement = await conn.fetchval(
            "SELECT pg_catalog.format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
            role,
            password,
        )
    else:
        statement = await conn.fetchval(
            "SELECT pg_catalog.format('CREATE ROLE %I NOLOGIN', $1::text)", role
        )
    await conn.execute(str(statement))


async def _grant_create_on_database(conn: asyncpg.Connection, role: str) -> None:
    """Let *role* run `CREATE SCHEMA IF NOT EXISTS` in the current database."""
    statement = await conn.fetchval(
        "SELECT pg_catalog.format("
        "'GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        role,
    )
    await conn.execute(str(statement))


async def _drop_schemas_and_roles(
    admin: asyncpg.Connection, schemas: Sequence[str], roles: Sequence[str]
) -> None:
    """Drop every schema and cluster role a test provisioned, or fail loudly.

    One failure never hides the rest: each drop is attempted and collected,
    a single error re-raises as-is so its message stays readable, and several
    raise as an ``ExceptionGroup`` so teardown diagnostics keep every cause.
    Roles are dropped in reverse list order, so a list built owner-first
    drops members before the roles they belong to.
    """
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
    if len(errors) == 1:
        raise errors[0]
    if errors:
        raise ExceptionGroup("role test cleanup failed", errors)


async def _create_minimal_schema(conn: asyncpg.Connection, schema: str) -> None:
    """Create the compact schema carrying every object class the verifier inspects."""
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
