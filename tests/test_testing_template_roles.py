"""Least-privilege role ownership for template builds and their clones.

Every test here runs against a dedicated disposable container, because a
cluster-level ``CREATE ROLE`` must never touch the shared session cluster the
parallel workers clone from. The module covers the three ownership seams: a
build that migrates as a non-superuser and applies cluster-side grants, a
clone whose database owner and database-level state are set per clone, and a
``CREATEDB``-only owner that builds, clones, and drops its own template.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote, urlsplit

import asyncpg
import pytest
import pytest_asyncio
import structlog

from taskq.testing.template import (
    clone_scratch_db,
    create_migrated_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
    template_db_name,
)
from tests._template_db_fixtures import (
    _ROLE_PASSWORD,
    _bundled_keys,
    _connection_identity,
    _create_database,
    _drop_quietly,
    _execute,
    _fetchval,
    _migration_keys,
    _template_state,
)

pytestmark = pytest.mark.integration

_MIGRATE_ROLE = "tq_app_migrate"
_READER_ROLE = "tq_template_reader"
_TEMPLATE_DATABASE_OWNER = "tq_db_owner"
_CHILD_DATABASE_OWNER = "tq_db_owner_child"


# ── Role identity and ownership readers ──────────────────────────────────


def _dsn_for_role(base_dsn: str, role: str, password: str) -> str:
    parts = urlsplit(base_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    return parts._replace(netloc=f"{role}:{password}@{host_and_port}").geturl()


async def _schema_owners(dsn: str, schema: str) -> tuple[set[str], set[str], str]:
    """Owner roles of every relation, every function, and ``schema`` itself."""
    conn = await asyncpg.connect(dsn)
    try:
        relations = await conn.fetch(
            """
            SELECT DISTINCT pg_catalog.pg_get_userbyid(c.relowner) AS owner
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
            """,
            schema,
        )
        functions = await conn.fetch(
            """
            SELECT DISTINCT pg_catalog.pg_get_userbyid(p.proowner) AS owner
            FROM pg_catalog.pg_proc AS p
            JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
            WHERE n.nspname = $1
            """,
            schema,
        )
        schema_owner = await conn.fetchval(
            "SELECT pg_catalog.pg_get_userbyid(nspowner) "
            "FROM pg_catalog.pg_namespace WHERE nspname = $1",
            schema,
        )
    finally:
        await conn.close()
    return (
        {str(row["owner"]) for row in relations},
        {str(row["owner"]) for row in functions},
        str(schema_owner),
    )


async def _database_owner(admin_dsn: str, db_name: str) -> str:
    return str(
        await _fetchval(
            admin_dsn,
            "SELECT pg_catalog.pg_get_userbyid(datdba) FROM pg_database WHERE datname = $1",
            db_name,
        )
    )


# ── Multi-role template builds ───────────────────────────────────────────


@pytest_asyncio.fixture(scope="module")
async def migrate_role_dsn(role_admin_dsn: str) -> AsyncIterator[str]:
    """A non-superuser migration role and the roles the builds name.

    None of these may administer the cluster: the database lifecycle belongs
    to ``role_admin_dsn``, which is what makes the ownership assertions
    meaningful.
    """
    conn = await asyncpg.connect(role_admin_dsn)
    try:
        for role in (
            _MIGRATE_ROLE,
            _READER_ROLE,
            _TEMPLATE_DATABASE_OWNER,
            _CHILD_DATABASE_OWNER,
        ):
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield _dsn_for_role(role_admin_dsn, _MIGRATE_ROLE, _ROLE_PASSWORD)


async def _grant_migrate_create(conn: asyncpg.Connection, _schema: str) -> None:
    """Admin-side grant the migration role needs in a fresh database."""
    statement = await conn.fetchval(
        "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        _MIGRATE_ROLE,
    )
    await conn.execute(str(statement))


async def test_multi_role_template_carries_configured_ownership_and_grants(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    """The administrator owns the lifecycle; the migration role owns the schema."""
    schema = "tq_multi_role"
    identities: dict[str, tuple[str, int]] = {}
    admin_sessions: list[asyncpg.Connection] = []

    async def _grant_and_record(conn: asyncpg.Connection, hook_schema: str) -> None:
        identities["pre_migrate_setup"] = await _connection_identity(conn)
        admin_sessions.append(conn)
        await _grant_migrate_create(conn, hook_schema)
        await conn.execute(
            f'ALTER DEFAULT PRIVILEGES FOR ROLE "{_MIGRATE_ROLE}" '
            f'GRANT SELECT ON TABLES TO "{_READER_ROLE}"'
        )

    async def _record_extra_setup(conn: asyncpg.Connection, _schema: str) -> None:
        identities["extra_setup"] = await _connection_identity(conn)
        assert admin_sessions[0].is_closed(), (
            "the admin pre-migrate session must close before migration work begins"
        )

    params: dict[str, Any] = {
        "schema": schema,
        "template_owner": _TEMPLATE_DATABASE_OWNER,
        "migrate_dsn": migrate_role_dsn,
        "migrate_role": _MIGRATE_ROLE,
        "pre_migrate_setup": _grant_and_record,
        "extra_setup": _record_extra_setup,
        "extra_fingerprint": "multi-role-ownership",
    }
    tpl_db = template_db_name(
        schema=schema,
        owner=_TEMPLATE_DATABASE_OWNER,
        migrate_role=_MIGRATE_ROLE,
        extra_fingerprint="multi-role-ownership",
    )
    scratch_name = "tq_multi_role_clone"
    try:
        scratch_dsn = await create_migrated_scratch_db(role_admin_dsn, scratch_name, **params)

        admin_role = str(await _fetchval(role_admin_dsn, "SELECT current_user"))
        assert identities["pre_migrate_setup"][0] == admin_role, (
            "pre_migrate_setup must run under the administrator's identity"
        )
        assert identities["extra_setup"][0] == _MIGRATE_ROLE, (
            "extra_setup must run under the migration role's identity"
        )
        assert identities["pre_migrate_setup"][1] != identities["extra_setup"][1], (
            "the admin and migration hooks must use separate sessions"
        )
        assert await _database_owner(role_admin_dsn, tpl_db) == _TEMPLATE_DATABASE_OWNER

        relation_owners, function_owners, schema_owner = await _schema_owners(scratch_dsn, schema)
        assert relation_owners, "the clone must contain the migrated relations"
        assert relation_owners == {_MIGRATE_ROLE}, (
            "tables and indexes must be owned by the migration role, not the superuser"
        )
        assert function_owners, "the clone must contain the migrated functions"
        assert function_owners == {_MIGRATE_ROLE}
        assert schema_owner == _MIGRATE_ROLE

        reader_sees_jobs = await _fetchval(
            scratch_dsn,
            "SELECT pg_catalog.has_table_privilege($1, $2, 'SELECT')",
            _READER_ROLE,
            f"{schema}.jobs",
        )
        assert reader_sees_jobs is True, (
            "the default privileges granted in pre_migrate_setup must reach the migrated tables"
        )
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


async def test_uri_migration_identities_derive_distinct_templates(
    role_admin_dsn: str,
    createdb_role_dsns: dict[str, str],
) -> None:
    """A URI-supplied migration role is part of the template's identity."""
    schema = "tq_uri_migration_identity"
    params: dict[str, Any] = {
        "schema": schema,
        "extra_fingerprint": "uri-migration-identity",
    }
    owner_role = urlsplit(createdb_role_dsns["owner"]).username
    peer_role = urlsplit(createdb_role_dsns["peer"]).username
    assert owner_role is not None and peer_role is not None
    owner_template = template_db_name(**params, migrate_role=owner_role)
    peer_template = template_db_name(**params, migrate_role=peer_role)

    async def _grant_migration_create(conn: asyncpg.Connection, _schema: str) -> None:
        for role in (owner_role, peer_role):
            statement = await conn.fetchval(
                "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
                role,
            )
            await conn.execute(str(statement))

    try:
        first = await ensure_migrated_template_db(
            role_admin_dsn,
            migrate_dsn=createdb_role_dsns["owner"],
            pre_migrate_setup=_grant_migration_create,
            **params,
        )
        second = await ensure_migrated_template_db(
            role_admin_dsn,
            migrate_dsn=createdb_role_dsns["peer"],
            pre_migrate_setup=_grant_migration_create,
            **params,
        )

        assert first == owner_template
        assert second == peer_template
        assert first != second, (
            "different URI usernames own different schema objects and must not reuse one template"
        )
    finally:
        for name in {owner_template, peer_template}:
            with contextlib.suppress(Exception):
                await drop_template_db(role_admin_dsn, name)


async def test_percent_encoded_uri_username_runs_migrations_as_the_decoded_role(
    role_admin_dsn: str,
) -> None:
    """A quoted non-ASCII role survives URI decoding and owns the migrated schema."""
    role = "rôle.migrate"
    schema = "tq_encoded_migrate_role"
    scratch_name = "tq_encoded_migrate_role_clone"
    parts = urlsplit(role_admin_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    migrate_dsn = parts._replace(
        netloc=f"{quote(role, safe='')}:{_ROLE_PASSWORD}@{host_and_port}"
    ).geturl()

    async def _grant_create(conn: asyncpg.Connection, _schema: str) -> None:
        statement = await conn.fetchval(
            "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
            role,
        )
        await conn.execute(str(statement))

    params: dict[str, Any] = {
        "schema": schema,
        "migrate_dsn": migrate_dsn,
        "pre_migrate_setup": _grant_create,
        "extra_fingerprint": "encoded-migrate-role",
    }
    tpl_db = template_db_name(
        schema=schema,
        migrate_role=role,
        extra_fingerprint="encoded-migrate-role",
    )
    admin = await asyncpg.connect(role_admin_dsn)
    try:
        statement = await admin.fetchval(
            "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
            role,
            _ROLE_PASSWORD,
        )
        await admin.execute(str(statement))
    finally:
        await admin.close()

    try:
        assert await ensure_migrated_template_db(role_admin_dsn, **params) == tpl_db
        scratch_dsn = await clone_scratch_db(role_admin_dsn, scratch_name, template_db=tpl_db)
        relation_owners, function_owners, schema_owner = await _schema_owners(scratch_dsn, schema)
        assert relation_owners == {role}
        assert function_owners == {role}
        assert schema_owner == role
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)
        admin = await asyncpg.connect(role_admin_dsn)
        try:
            statement = await admin.fetchval(
                "SELECT format('DROP ROLE IF EXISTS %I', $1::text)", role
            )
            await admin.execute(str(statement))
        finally:
            await admin.close()


async def test_mismatched_migrate_role_fails_closed_and_removes_the_partial_template(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_migrate_mismatch",
        "migrate_dsn": migrate_role_dsn,
        "migrate_role": "tq_not_the_connecting_role",
        "extra_fingerprint": "mismatch",
    }
    tpl_db = template_db_name(
        schema="tq_migrate_mismatch",
        migrate_role="tq_not_the_connecting_role",
        extra_fingerprint="mismatch",
    )
    try:
        with pytest.raises(ValueError, match="different effective role"):
            await ensure_migrated_template_db(role_admin_dsn, **params)
        assert await _template_state(role_admin_dsn, tpl_db) is None, (
            "a failed identity assertion must remove the partial template"
        )
    finally:
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


@pytest.mark.parametrize("cancel", [False, True], ids=["error", "cancelled"])
async def test_failing_pre_migrate_setup_aborts_the_build_and_removes_the_template(
    role_admin_dsn: str,
    migrate_role_dsn: str,
    cancel: bool,
) -> None:
    """The admin hook's failure must not leave a partial template behind."""
    failure = RuntimeError("pre-migrate grant failed")
    label = "cancelled" if cancel else "error"
    schema = f"tq_pre_migrate_abort_{label}"

    async def _pre_migrate_setup(conn: asyncpg.Connection, _schema: str) -> None:
        await conn.fetchval("SELECT current_database()")
        if cancel:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        raise failure

    params: dict[str, Any] = {
        "schema": schema,
        "migrate_dsn": migrate_role_dsn,
        "pre_migrate_setup": _pre_migrate_setup,
        "extra_fingerprint": "pre-migrate-abort",
    }
    tpl_db = template_db_name(
        schema=schema, migrate_role=_MIGRATE_ROLE, extra_fingerprint="pre-migrate-abort"
    )
    try:
        build = asyncio.create_task(ensure_migrated_template_db(role_admin_dsn, **params))
        with pytest.raises(asyncio.CancelledError if cancel else RuntimeError) as excinfo:
            await build
        if not cancel:
            assert excinfo.value is failure, "the hook's failure must not be masked"
        assert await _template_state(role_admin_dsn, tpl_db) is None, (
            "a failed pre_migrate_setup must remove the partial template"
        )
    finally:
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


async def test_migrate_dsn_without_schema_rights_fails_and_leaves_no_template(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_migrate_denied",
        "migrate_dsn": migrate_role_dsn,
        "extra_fingerprint": "no-grants",
    }
    tpl_db = template_db_name(
        schema="tq_migrate_denied", migrate_role=_MIGRATE_ROLE, extra_fingerprint="no-grants"
    )
    try:
        with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as excinfo:
            await ensure_migrated_template_db(role_admin_dsn, **params)
        password = urlsplit(migrate_role_dsn).password
        if password:
            assert password not in str(excinfo.value), "an error must never echo the DSN password"
        assert await _template_state(role_admin_dsn, tpl_db) is None, (
            "a failed migration must not leave an unsealed partial template behind"
        )
    finally:
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


async def test_chained_multi_role_template_keeps_ownership_and_clones_cleanly(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    schema = "tq_multi_role_chain"
    base_params: dict[str, Any] = {
        "schema": schema,
        "phase": "pre",
        "owner": _TEMPLATE_DATABASE_OWNER,
        "migrate_dsn": migrate_role_dsn,
        "pre_migrate_setup": _grant_migrate_create,
        "extra_fingerprint": "multi-role-base",
    }
    base_db = template_db_name(
        schema=schema,
        phase="pre",
        owner=_TEMPLATE_DATABASE_OWNER,
        migrate_role=_MIGRATE_ROLE,
        extra_fingerprint="multi-role-base",
    )
    child_params: dict[str, Any] = {
        **base_params,
        "phase": "post",
        "base_template": base_db,
        "owner": _CHILD_DATABASE_OWNER,
        "extra_fingerprint": "multi-role-child",
    }
    child_db = template_db_name(
        schema=schema,
        phase="post",
        base_template=base_db,
        owner=_CHILD_DATABASE_OWNER,
        migrate_role=_MIGRATE_ROLE,
        extra_fingerprint="multi-role-child",
    )
    scratch_name = "tq_multi_role_chain_clone"
    try:
        assert await ensure_migrated_template_db(role_admin_dsn, **base_params) == base_db
        assert await ensure_migrated_template_db(role_admin_dsn, **child_params) == child_db

        assert await _database_owner(role_admin_dsn, child_db) == _CHILD_DATABASE_OWNER, (
            "the child template must apply its own OWNER, not inherit the base's"
        )
        child_state = await _template_state(role_admin_dsn, child_db)
        assert child_state is not None
        assert bool(child_state["datistemplate"]) is True
        assert bool(child_state["datallowconn"]) is False

        scratch_dsn = await create_migrated_scratch_db(
            role_admin_dsn,
            scratch_name,
            schema=schema,
            phase="post",
            base_template=base_db,
            template_owner=_CHILD_DATABASE_OWNER,
            migrate_dsn=migrate_role_dsn,
            pre_migrate_setup=_grant_migrate_create,
            extra_fingerprint="multi-role-child",
        )
        relation_owners, function_owners, _schema_owner = await _schema_owners(scratch_dsn, schema)
        assert relation_owners == {_MIGRATE_ROLE}
        assert function_owners == {_MIGRATE_ROLE}
        recorded = await _migration_keys(scratch_dsn, schema)
        assert recorded == _bundled_keys(), (
            "the chained multi-role child must complete the migration set its base started"
        )
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        for name in (child_db, base_db):
            with contextlib.suppress(Exception):
                await drop_template_db(role_admin_dsn, name)


# ── Scratch database ownership and post-clone setup ────────────────────

_SCRATCH_DATABASE_OWNER = "tq_scratch_db_owner"
_SCRATCH_READER_ROLE = "tq_scratch_reader"
_SCRATCH_PEER_ROLE = "tq_scratch_peer"


@pytest_asyncio.fixture(scope="module")
async def scratch_role_admin_dsn(role_admin_dsn: str) -> AsyncIterator[str]:
    """The roles a cloned scratch database's owner, grants and peers name."""
    conn = await asyncpg.connect(role_admin_dsn)
    try:
        for role in (_SCRATCH_DATABASE_OWNER, _SCRATCH_READER_ROLE, _SCRATCH_PEER_ROLE):
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield role_admin_dsn


async def test_scratch_owner_and_post_clone_setup_apply_database_level_state(
    scratch_role_admin_dsn: str,
) -> None:
    """The clone's owner and database-only state are applied per clone.

    PostgreSQL copies a template's contents, never its database owner or its
    database-level grants/settings, so both entry points must offer a way to
    set them per clone and the effect must be visible to a later connection.
    """
    admin_dsn = scratch_role_admin_dsn
    schema = "tq_scratch_database_state"
    direct_scratch = "tq_scratch_direct_state"
    composed_scratch = "tq_scratch_composed_state"
    admin_database = str(await _fetchval(admin_dsn, "SELECT current_database()"))
    setup_databases: list[str] = []

    async def _apply_database_state(conn: asyncpg.Connection, db_name: str) -> None:
        assert await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", db_name
        ), "post_clone_setup must run after the clone exists"
        setup_databases.append(str(await conn.fetchval("SELECT current_database()")))
        revoke = await conn.fetchval(
            "SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', $1::text)", db_name
        )
        await conn.execute(str(revoke))
        grant = await conn.fetchval(
            "SELECT format('GRANT CONNECT ON DATABASE %I TO %I', $1::text, $2::text)",
            db_name,
            _SCRATCH_READER_ROLE,
        )
        await conn.execute(str(grant))
        setting = await conn.fetchval(
            "SELECT format('ALTER DATABASE %I SET search_path = %I, public', $1::text, $2::text)",
            db_name,
            schema,
        )
        await conn.execute(str(setting))

    tpl_db = await ensure_migrated_template_db(
        admin_dsn, schema=schema, extra_fingerprint="scratch-database-state"
    )
    try:
        direct_dsn = await clone_scratch_db(
            admin_dsn,
            direct_scratch,
            template_db=tpl_db,
            owner=_SCRATCH_DATABASE_OWNER,
            post_clone_setup=_apply_database_state,
        )
        composed_dsn = await create_migrated_scratch_db(
            admin_dsn,
            composed_scratch,
            schema=schema,
            extra_fingerprint="scratch-database-state",
            scratch_owner=_SCRATCH_DATABASE_OWNER,
            post_clone_setup=_apply_database_state,
        )

        for dsn, name in ((direct_dsn, direct_scratch), (composed_dsn, composed_scratch)):
            assert await _database_owner(admin_dsn, name) == _SCRATCH_DATABASE_OWNER, (
                "the scratch database must be owned by the configured owner"
            )

            reader_dsn = _dsn_for_role(dsn, _SCRATCH_READER_ROLE, _ROLE_PASSWORD)
            reader_conn = await asyncpg.connect(reader_dsn)
            try:
                assert await reader_conn.fetchval("SELECT current_database()") == name
                search_path = str(
                    await reader_conn.fetchval("SELECT current_setting('search_path')")
                )
            finally:
                await reader_conn.close()
            first_schema = search_path.split(",")[0].strip().strip('"')
            assert first_schema == schema, (
                "the ALTER DATABASE ... SET search_path applied by post_clone_setup "
                "must be visible to a subsequent connection"
            )

            with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError):
                await asyncpg.connect(_dsn_for_role(dsn, _SCRATCH_PEER_ROLE, _ROLE_PASSWORD))

        assert setup_databases == [admin_database, admin_database], (
            "post_clone_setup must run on the administrative connection"
        )
    finally:
        for name in (direct_scratch, composed_scratch):
            await _drop_quietly(admin_dsn, name)
        with contextlib.suppress(Exception):
            await drop_template_db(admin_dsn, tpl_db)


# ── Least-privilege CREATEDB roles ───────────────────────────────────────


@pytest_asyncio.fixture(scope="module")
async def createdb_role_dsns(role_admin_dsn: str) -> AsyncIterator[dict[str, str]]:
    roles = {"owner": "tq_template_owner", "peer": "tq_template_peer"}
    conn = await asyncpg.connect(role_admin_dsn)
    try:
        for role in roles.values():
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN CREATEDB PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield {key: _dsn_for_role(role_admin_dsn, role, _ROLE_PASSWORD) for key, role in roles.items()}


async def test_template_build_does_not_inherit_template1_contents(
    role_admin_dsn: str,
) -> None:
    template1_conn = await asyncpg.connect(role_admin_dsn, database="template1")
    try:
        await template1_conn.execute("CREATE TABLE public.site_mutable_marker (id integer)")
    finally:
        await template1_conn.close()

    params: dict[str, Any] = {"schema": "tq_pristine", "extra_fingerprint": "pristine-base"}
    tpl_db = template_db_name(**params)
    scratch_name = "tq_pristine_clone"
    try:
        await ensure_migrated_template_db(role_admin_dsn, **params)
        scratch_dsn = await create_migrated_scratch_db(role_admin_dsn, scratch_name, **params)
        conn = await asyncpg.connect(scratch_dsn)
        try:
            assert await conn.fetchval("SELECT to_regclass($1)", "tq_pristine.jobs") is not None
            assert (
                await conn.fetchval("SELECT to_regclass($1)", "public.site_mutable_marker") is None
            ), "a site-mutable template1 object must not leak into the pristine build"
        finally:
            await conn.close()
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        await drop_template_db(role_admin_dsn, tpl_db)


async def test_createdb_owner_builds_clones_and_drops_its_own_template(
    createdb_role_dsns: dict[str, str],
) -> None:
    owner_dsn = createdb_role_dsns["owner"]
    params: dict[str, Any] = {"schema": "tq_role_owner", "extra_fingerprint": "owner"}
    tpl_db = template_db_name(**params)
    scratch_name = "tq_role_owner_clone"

    name = await ensure_migrated_template_db(owner_dsn, **params)
    try:
        assert name == tpl_db
        state = await _template_state(owner_dsn, tpl_db)
        assert state is not None
        assert bool(state["datistemplate"]) is True
        assert bool(state["datallowconn"]) is False

        scratch_dsn = await create_migrated_scratch_db(owner_dsn, scratch_name, **params)
        try:
            conn = await asyncpg.connect(scratch_dsn)
            try:
                assert (
                    await conn.fetchval("SELECT to_regclass($1)", "tq_role_owner.jobs") is not None
                )
            finally:
                await conn.close()
        finally:
            await drop_scratch_db(owner_dsn, scratch_name)

        await drop_template_db(owner_dsn, tpl_db)
        assert await _template_state(owner_dsn, tpl_db) is None
    finally:
        await drop_template_db(owner_dsn, tpl_db)


async def test_second_createdb_role_clones_a_ready_template(
    createdb_role_dsns: dict[str, str], role_admin_dsn: str
) -> None:
    owner_dsn = createdb_role_dsns["owner"]
    peer_dsn = createdb_role_dsns["peer"]
    params: dict[str, Any] = {"schema": "tq_role_peer", "extra_fingerprint": "peer"}
    tpl_db = template_db_name(**params)
    scratch_name = "tq_role_peer_clone"

    await ensure_migrated_template_db(owner_dsn, **params)
    try:
        scratch_dsn = await create_migrated_scratch_db(peer_dsn, scratch_name, **params)
        try:
            # The peer owns the database it created and can connect. The
            # template's schema and its grants travel with the template as
            # contents, so the peer reads the migrated tables through the
            # tenant that owns them (the superuser here) until a template
            # grants the peer access.
            peer_conn = await asyncpg.connect(scratch_dsn)
            try:
                assert await peer_conn.fetchval("SELECT current_database()") == scratch_name
            finally:
                await peer_conn.close()
            owner_conn = await asyncpg.connect(role_admin_dsn, database=scratch_name)
            try:
                assert (
                    await owner_conn.fetchval("SELECT to_regclass($1)", "tq_role_peer.jobs")
                    is not None
                )
            finally:
                await owner_conn.close()
        finally:
            await drop_scratch_db(peer_dsn, scratch_name)
    finally:
        await drop_template_db(owner_dsn, tpl_db)


async def test_foreign_owned_incomplete_template_surfaces_a_permission_error(
    createdb_role_dsns: dict[str, str],
    role_admin_dsn: str,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    owner_dsn = createdb_role_dsns["owner"]
    peer_dsn = createdb_role_dsns["peer"]
    params: dict[str, Any] = {"schema": "tq_role_foreign", "extra_fingerprint": "foreign"}
    tpl_db = template_db_name(**params)

    await _create_database(owner_dsn, tpl_db)
    try:
        with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as excinfo:
            await ensure_migrated_template_db(peer_dsn, **params)
        message = str(excinfo.value)
        assert tpl_db in message
        assert "owner" in message, f"the permission failure must name its cause: {message}"

        state = await _template_state(peer_dsn, tpl_db)
        assert state is not None, "a permission failure must not delete the foreign database"
        assert bool(state["datistemplate"]) is False
        assert not any(
            event["event"] == "template-db-incomplete-replaced" for event in structlog_capture
        ), "a failed rebuild must not report that the incomplete template was replaced"
    finally:
        await _execute(role_admin_dsn, f'DROP DATABASE IF EXISTS "{tpl_db}" WITH (FORCE)')
