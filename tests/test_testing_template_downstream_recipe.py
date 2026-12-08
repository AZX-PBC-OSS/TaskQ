"""The published downstream recipes for a cloned, pre-migrated test database.

The Testing guide documents two ``conftest.py`` compositions for downstream
suites. The minimal recipe overrides ``taskq.testing.fixtures::module_pg_schema``
to clone a fingerprinted template with ``create_migrated_scratch_db`` and
keeps the published ``clean_pg_conn`` for per-test reset. The assembled recipe
builds a sealed template chain once per session (a ``phase="pre"`` base and a
``phase="post"`` child, migrations run as a least-privilege role), clones that
chain per module and per test with ``clone_scratch_db``, applies database-level
state with ``post_clone_setup``, and tears every database down.

This module proves both compositions from the outside: it writes each small
downstream pytest project into ``tmp_path`` and runs it in its own pytest
process with ``--confcutdir`` rooted there, so TaskQ's repo-private
``tests/conftest.py`` (whose shadowed ``module_pg_schema`` would mask a
missing override) cannot participate. Each downstream suite reports, from
real PostgreSQL, that it ran against the databases the recipe built:

* ``module_pg_schema`` names the template's own schema and the database
  contains no derived schema, so the published fixture (which would hash a
  schema name and replay ``apply_pending``) did not run;
* the clone carries template-only content - an extension or marker table
  installed by ``extra_setup`` - which a fresh migrate could not have produced;
* the assembled recipe's clone carries the complete migration ledger even
  though its base template stopped at the pre phase, and its relations are
  owned by the migration role configured in ``migrate_dsn``;
* two consecutive tests each start on an empty ``jobs`` table, so
  ``clean_pg_conn`` still isolates them, and a per-test clone sees none of the
  module clone's rows;
* after each session exits, no database whose name carries the run token
  remains on the cluster, so the recipe's teardown removed every template and
  every clone;
* the assembled project carries two test modules, so the nested ``-n 2`` run
  gives concurrent workers their own worker-qualified template prefixes.

The assembled recipe creates cluster-level roles for its least-privilege
build, so it runs against a dedicated disposable PostgreSQL container instead
of mutating roles on the shared session cluster.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from xml.etree import ElementTree

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.template import drop_scratch_db, drop_template_db, template_db_name

pytestmark = pytest.mark.integration

#: The downstream projects are separate pytest processes; bound each one below
#: the suite-wide ``--timeout=300`` so a wedged build fails here with this
#: harness's message and the child's captured output, not the plugin's.
_DOWNSTREAM_RUN_TIMEOUT_SECS = 240

#: JUnit report each downstream session writes, so the outer test can prove how
#: many tests actually ran instead of trusting an exit code alone.
_DOWNSTREAM_REPORT_NAME = "downstream-report.xml"

_POSTGRES_IMAGE = "postgres:18-alpine"

_DOWNSTREAM_PYTEST_INI = """\
[pytest]
asyncio_mode = auto
asyncio_default_fixture_loop_scope = module
asyncio_default_test_loop_scope = module
"""

#: The minimal documented downstream ``conftest.py`` composition: a
#: module-scoped clone of the pre-migrated template (valued as the published
#: ``ModulePgSchema``), a re-exported ``clean_pg_conn`` for the per-test reset,
#: and teardown through ``drop_scratch_db`` plus a session-scoped prune of the
#: template this worker built. Keep it in step with the guide's minimal
#: downstream-conftest recipe in ``docs/guides/testing.md``.
_MINIMAL_CONFTEST = """\
from __future__ import annotations

import hashlib
import os
from collections.abc import AsyncIterator

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing.fixtures import ModulePgSchema, clean_pg_conn  # noqa: F401  # re-exported for test modules
from taskq.testing.template import (
    create_migrated_scratch_db,
    drop_scratch_db,
    drop_template_db,
    template_db_name,
)

ADMIN_DSN = os.environ["TASKQ_TEST_PG_DSN"]
# Hash the arbitrary per-run token into a bounded identifier component. Each
# xdist worker owns a distinct template and scratch namespace, so its session
# teardown cannot drop databases another worker is still using.
RUN_TOKEN = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]
TEMPLATE_SCHEMA = "taskq"
EXTRA_FINGERPRINT = "downstream-recipe-pg-trgm-v1"


@pytest.fixture(scope="session")
def template_prefix(request: pytest.FixtureRequest) -> str:
    worker_input = getattr(request.config, "workerinput", {})
    worker_id = worker_input.get("workerid", "master")
    return f"tq_recipe_{RUN_TOKEN}_{worker_id}_"


def _scratch_db_name(module_name: str, template_prefix: str) -> str:
    module_digest = hashlib.sha256(f"{template_prefix}:{module_name}".encode()).hexdigest()[:12]
    return f"tq_sc_{RUN_TOKEN}_{module_digest}"


async def _install_pg_trgm(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest, template_prefix: str
) -> AsyncIterator[ModulePgSchema]:
    db_name = _scratch_db_name(request.module.__name__, template_prefix)
    dsn = await create_migrated_scratch_db(
        ADMIN_DSN,
        db_name,
        schema=TEMPLATE_SCHEMA,
        seed_default_actors=True,
        template_prefix=template_prefix,
        extra_setup=_install_pg_trgm,
        extra_fingerprint=EXTRA_FINGERPRINT,
    )
    try:
        yield ModulePgSchema(schema_name=TEMPLATE_SCHEMA, pg_dsn=dsn)
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))


@pytest_asyncio.fixture(scope="session", autouse=True, loop_scope="session")
async def prune_invocation_template(template_prefix: str) -> AsyncIterator[None]:
    yield
    await drop_template_db(
        ADMIN_DSN,
        template_db_name(
            schema=TEMPLATE_SCHEMA,
            seed_default_actors=True,
            prefix=template_prefix,
            extra_fingerprint=EXTRA_FINGERPRINT,
        ),
        expected_prefix=template_prefix,
    )
"""

#: The minimal suite's assertions. They read the database the recipe produced,
#: not the recipe's implementation.
_MINIMAL_TESTS = """\
from __future__ import annotations

import hashlib
import os

import asyncpg
import pytest

from taskq.migrate import discover
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import create_pending_job

RUN_TOKEN = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]
TEMPLATE_SCHEMA = "taskq"


async def test_clone_carries_the_pre_migrated_template(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    conn = clean_pg_conn
    # The published fixture would name a derived schema and migrate into it.
    assert module_pg_schema.schema_name == TEMPLATE_SCHEMA
    schemas = [
        str(row["nspname"])
        for row in await conn.fetch(
            "SELECT nspname FROM pg_namespace "
            "WHERE nspname NOT LIKE 'pg\\\\_%' AND nspname <> 'information_schema'"
        )
    ]
    assert TEMPLATE_SCHEMA in schemas
    assert [name for name in schemas if name.startswith("tq_")] == []
    # The clone's database is this run's scratch database.
    assert RUN_TOKEN in str(await conn.fetchval("SELECT current_database()"))
    # Template-only content: extra_setup installed the extension before sealing,
    # so only a clone of the template can carry it.
    assert await conn.fetchval("SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'") == 1
    # The schema is fully migrated, not partially rebuilt.
    assert await conn.fetchval(
        'SELECT count(*) FROM "taskq".schema_migrations'
    ) == len(discover())


@pytest.mark.parametrize("rows", [3, 1])
async def test_each_test_starts_with_an_empty_job_table(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema, rows: int
) -> None:
    conn = clean_pg_conn
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0
    for _ in range(rows):
        await create_pending_job(conn, module_pg_schema.schema_name)
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == rows
"""

#: The assembled documented downstream ``conftest.py``: a session-scoped sealed
#: template chain built with least-privilege migration roles, a module-scoped
#: clone of the chain, and a per-test clone, each with ``post_clone_setup``
#: re-applying the database-level state PostgreSQL does not copy from a
#: template. Keep it in step with the guide's assembled recipe in
#: ``docs/guides/testing.md``.
_ASSEMBLED_CONFTEST = """\
from __future__ import annotations

import contextlib
import hashlib
import os
from collections.abc import AsyncIterator

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing.fixtures import ModulePgSchema, clean_pg_conn  # noqa: F401  # re-exported for test modules
from taskq.testing.template import (
    clone_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
)

ADMIN_DSN = os.environ["TASKQ_TEST_PG_DSN"]
MIGRATE_DSN = os.environ["TASKQ_TEST_MIGRATE_DSN"]
MIGRATE_ROLE = os.environ["TASKQ_TEST_MIGRATE_ROLE"]
TEMPLATE_OWNER = os.environ["TASKQ_TEST_TEMPLATE_OWNER"]
CHILD_TEMPLATE_OWNER = os.environ["TASKQ_TEST_CHILD_TEMPLATE_OWNER"]
SCRATCH_OWNER = os.environ["TASKQ_TEST_SCRATCH_OWNER"]
READER_ROLE = os.environ["TASKQ_TEST_READER_ROLE"]

RUN_TOKEN = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]
TEMPLATE_SCHEMA = "taskq"
BASE_FINGERPRINT = "downstream-chain-base-v1"
POST_FINGERPRINT = "downstream-chain-post-v1"


@pytest.fixture(scope="session")
def template_prefix(request: pytest.FixtureRequest) -> str:
    # Each xdist worker owns a distinct template and scratch namespace, so its
    # session teardown cannot drop databases another worker is still using.
    worker_input = getattr(request.config, "workerinput", {})
    worker_id = worker_input.get("workerid", "master")
    return f"tq_recipe_{RUN_TOKEN}_{worker_id}_"


def _scratch_db_name(kind: str, label: str, template_prefix: str) -> str:
    digest = hashlib.sha256(f"{template_prefix}:{label}".encode()).hexdigest()[:12]
    return f"tq_sc_{RUN_TOKEN}_{kind}_{digest}"


async def _grant_migration_privileges(conn: asyncpg.Connection, _schema: str) -> None:
    # Database-level grants a fresh database does not inherit: the migration
    # role must be able to create the schema, and objects it creates must be
    # readable by the application role.
    grant_create = await conn.fetchval(
        "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        MIGRATE_ROLE,
    )
    await conn.execute(str(grant_create))
    default_select = await conn.fetchval(
        "SELECT format("
        "'ALTER DEFAULT PRIVILEGES FOR ROLE %I GRANT SELECT ON TABLES TO %I', "
        "$1::text, $2::text)",
        MIGRATE_ROLE,
        READER_ROLE,
    )
    await conn.execute(str(default_select))


async def _mark_post_phase_template(conn: asyncpg.Connection, schema: str) -> None:
    # Template-only content: it proves a clone came from the post-phase build.
    await conn.execute(f'CREATE TABLE "{schema}".chain_marker (label text NOT NULL)')
    await conn.execute(f'INSERT INTO "{schema}".chain_marker (label) VALUES ($1)', "post")


async def _apply_database_state(conn: asyncpg.Connection, db_name: str) -> None:
    # PostgreSQL copies a template's contents, never its database-level ACLs or
    # ALTER DATABASE settings, so every clone re-applies them.
    revoke = await conn.fetchval(
        "SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', $1::text)", db_name
    )
    await conn.execute(str(revoke))
    grant = await conn.fetchval(
        "SELECT format('GRANT CONNECT ON DATABASE %I TO %I', $1::text, $2::text)",
        db_name,
        READER_ROLE,
    )
    await conn.execute(str(grant))
    setting = await conn.fetchval(
        "SELECT format('ALTER DATABASE %I SET search_path = %I, public', $1::text, $2::text)",
        db_name,
        TEMPLATE_SCHEMA,
    )
    await conn.execute(str(setting))


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def sealed_template_chain(template_prefix: str) -> AsyncIterator[tuple[str, str]]:
    base_template = await ensure_migrated_template_db(
        ADMIN_DSN,
        schema=TEMPLATE_SCHEMA,
        prefix=template_prefix,
        phase="pre",
        owner=TEMPLATE_OWNER,
        migrate_dsn=MIGRATE_DSN,
        migrate_role=MIGRATE_ROLE,
        pre_migrate_setup=_grant_migration_privileges,
        extra_fingerprint=BASE_FINGERPRINT,
    )
    try:
        post_template = await ensure_migrated_template_db(
            ADMIN_DSN,
            schema=TEMPLATE_SCHEMA,
            prefix=template_prefix,
            seed_default_actors=True,
            phase="post",
            base_template=base_template,
            owner=CHILD_TEMPLATE_OWNER,
            migrate_dsn=MIGRATE_DSN,
            migrate_role=MIGRATE_ROLE,
            pre_migrate_setup=_grant_migration_privileges,
            extra_setup=_mark_post_phase_template,
            extra_fingerprint=POST_FINGERPRINT,
        )
    except BaseException:
        # A failed session must not strand the pre-phase base it already
        # built; the child's error is what the session must report.
        with contextlib.suppress(Exception):
            await drop_template_db(ADMIN_DSN, base_template, expected_prefix=template_prefix)
        raise
    try:
        yield base_template, post_template
    finally:
        try:
            await drop_template_db(ADMIN_DSN, post_template, expected_prefix=template_prefix)
        finally:
            await drop_template_db(ADMIN_DSN, base_template, expected_prefix=template_prefix)


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest,
    template_prefix: str,
    sealed_template_chain: tuple[str, str],
) -> AsyncIterator[ModulePgSchema]:
    _, post_template = sealed_template_chain
    db_name = _scratch_db_name("module", request.module.__name__, template_prefix)
    dsn = await clone_scratch_db(
        ADMIN_DSN,
        db_name,
        template_db=post_template,
        template_prefix=template_prefix,
        owner=SCRATCH_OWNER,
        post_clone_setup=_apply_database_state,
    )
    try:
        yield ModulePgSchema(schema_name=TEMPLATE_SCHEMA, pg_dsn=dsn)
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))


@pytest_asyncio.fixture
async def per_test_scratch_db(
    request: pytest.FixtureRequest,
    template_prefix: str,
    sealed_template_chain: tuple[str, str],
) -> AsyncIterator[str]:
    _, post_template = sealed_template_chain
    db_name = _scratch_db_name("test", request.node.nodeid, template_prefix)
    dsn = await clone_scratch_db(
        ADMIN_DSN,
        db_name,
        template_db=post_template,
        template_prefix=template_prefix,
        owner=SCRATCH_OWNER,
        post_clone_setup=_apply_database_state,
    )
    try:
        yield dsn
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))
"""

#: The assembled suite's content module. It reads what the chained template,
#: the database-level clone hook, and the per-test clone produced.
_ASSEMBLED_TESTS = """\
from __future__ import annotations

import os
import urllib.parse

import asyncpg
import pytest

from taskq.migrate import discover
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import create_pending_job

TEMPLATE_SCHEMA = "taskq"
SCRATCH_OWNER = os.environ["TASKQ_TEST_SCRATCH_OWNER"]


def _database_name(dsn: str) -> str:
    return urllib.parse.urlsplit(dsn).path.lstrip("/")


def _first_search_path_schema(setting: str) -> str:
    return setting.split(",")[0].strip().strip('"')


async def test_module_clone_carries_the_fully_chained_template(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    conn = clean_pg_conn
    assert module_pg_schema.schema_name == TEMPLATE_SCHEMA
    # The published fixture would name a derived schema and migrate into it.
    schemas = [
        str(row["nspname"])
        for row in await conn.fetch(
            "SELECT nspname FROM pg_namespace "
            "WHERE nspname NOT LIKE 'pg\\\\_%' AND nspname <> 'information_schema'"
        )
    ]
    assert [name for name in schemas if name.startswith("tq_")] == []
    # The post-phase child completed the migration set its pre-phase base
    # started, so the clone's ledger holds every bundled migration.
    recorded = {
        str(row["version"])
        for row in await conn.fetch(f'SELECT version FROM "{TEMPLATE_SCHEMA}".schema_migrations')
    }
    assert recorded == {migration.key for migration in discover()}
    # extra_setup ran inside the post-phase build, so only a clone of that
    # template carries the marker it created.
    assert await conn.fetchval(f'SELECT label FROM "{TEMPLATE_SCHEMA}".chain_marker') == "post"


async def test_module_clone_applies_post_clone_setup_state(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    conn = clean_pg_conn
    # The clone is this run's scratch database, owned by the scratch owner the
    # recipe passed rather than by the template's owner.
    assert str(await conn.fetchval("SELECT current_database()")) == _database_name(
        module_pg_schema.pg_dsn
    )
    assert await conn.fetchval(
        "SELECT pg_catalog.pg_get_userbyid(datdba) FROM pg_catalog.pg_database "
        "WHERE datname = current_database()"
    ) == SCRATCH_OWNER
    # post_clone_setup applied the database-level setting no clone inherits.
    assert _first_search_path_schema(
        str(await conn.fetchval("SELECT current_setting('search_path')"))
    ) == TEMPLATE_SCHEMA


@pytest.mark.parametrize("rows", [3, 1])
async def test_each_test_starts_with_an_empty_job_table(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema, rows: int
) -> None:
    conn = clean_pg_conn
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0
    for _ in range(rows):
        await create_pending_job(conn, module_pg_schema.schema_name)
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == rows


async def test_per_test_clone_is_a_separate_set_up_database(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    per_test_scratch_db: str,
) -> None:
    per_test_conn = await asyncpg.connect(per_test_scratch_db)
    try:
        assert _database_name(per_test_scratch_db) != _database_name(module_pg_schema.pg_dsn)
        assert await per_test_conn.fetchval(
            'SELECT count(*) FROM "taskq".schema_migrations'
        ) == len(discover())
        assert _first_search_path_schema(
            str(await per_test_conn.fetchval("SELECT current_setting('search_path')"))
        ) == TEMPLATE_SCHEMA
        # A per-test clone starts empty and its writes never reach the module
        # clone the other fixtures handed this test.
        assert await per_test_conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0
        for _ in range(2):
            await create_pending_job(per_test_conn, TEMPLATE_SCHEMA)
        assert await per_test_conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 2
        assert await clean_pg_conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0
    finally:
        await per_test_conn.close()
"""

#: The assembled suite's grants module. An xdist worker gets a module of its
#: own, so the ``-n 2`` run proves two migrating sessions can share one cluster
#: without sharing a template or a clone.
_ASSEMBLED_GRANT_TESTS = """\
from __future__ import annotations

import os

import asyncpg

from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.template import template_db_name

TEMPLATE_SCHEMA = "taskq"
MIGRATE_ROLE = os.environ["TASKQ_TEST_MIGRATE_ROLE"]
TEMPLATE_OWNER = os.environ["TASKQ_TEST_TEMPLATE_OWNER"]
CHILD_TEMPLATE_OWNER = os.environ["TASKQ_TEST_CHILD_TEMPLATE_OWNER"]
SCRATCH_OWNER = os.environ["TASKQ_TEST_SCRATCH_OWNER"]
READER_ROLE = os.environ["TASKQ_TEST_READER_ROLE"]


async def test_template_chain_names_include_phase_base_and_migration_role(
    sealed_template_chain: tuple[str, str], template_prefix: str
) -> None:
    base_template, post_template = sealed_template_chain

    assert base_template == template_db_name(
        schema=TEMPLATE_SCHEMA,
        prefix=template_prefix,
        phase="pre",
        owner=TEMPLATE_OWNER,
        migrate_role=MIGRATE_ROLE,
        extra_fingerprint="downstream-chain-base-v1",
    )
    assert post_template == template_db_name(
        schema=TEMPLATE_SCHEMA,
        prefix=template_prefix,
        seed_default_actors=True,
        phase="post",
        base_template=base_template,
        owner=CHILD_TEMPLATE_OWNER,
        migrate_role=MIGRATE_ROLE,
        extra_fingerprint="downstream-chain-post-v1",
    )


async def test_template_chain_uses_the_configured_database_owners(
    clean_pg_conn: asyncpg.Connection, sealed_template_chain: tuple[str, str]
) -> None:
    rows = await clean_pg_conn.fetch(
        "SELECT datname, pg_catalog.pg_get_userbyid(datdba) AS owner "
        "FROM pg_catalog.pg_database WHERE datname = ANY($1)",
        list(sealed_template_chain),
    )

    assert {str(row["datname"]): str(row["owner"]) for row in rows} == {
        sealed_template_chain[0]: TEMPLATE_OWNER,
        sealed_template_chain[1]: CHILD_TEMPLATE_OWNER,
    }


async def test_clone_ownership_comes_from_the_recipe(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    conn = clean_pg_conn
    assert await conn.fetchval(
        "SELECT pg_catalog.pg_get_userbyid(datdba) FROM pg_catalog.pg_database "
        "WHERE datname = current_database()"
    ) == SCRATCH_OWNER
    # The migration role, not the administrator, owns what the build created.
    owners = {
        str(row["owner"])
        for row in await conn.fetch(
            "SELECT DISTINCT pg_catalog.pg_get_userbyid(c.relowner) AS owner "
            "FROM pg_catalog.pg_class AS c "
            "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1",
            TEMPLATE_SCHEMA,
        )
    }
    assert owners == {MIGRATE_ROLE}


async def test_pre_migrate_grants_reach_the_reader_and_post_clone_setup_limits_connect(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    conn = clean_pg_conn
    database = str(await conn.fetchval("SELECT current_database()"))
    # pre_migrate_setup's default privileges reach the tables the migration
    # role created, and post_clone_setup's database ACL admits the reader
    # while excluding everyone PUBLIC used to admit.
    assert await conn.fetchval(
        "SELECT pg_catalog.has_table_privilege($1, $2, 'SELECT')",
        READER_ROLE,
        f"{TEMPLATE_SCHEMA}.jobs",
    ) is True
    assert await conn.fetchval(
        "SELECT pg_catalog.has_database_privilege($1, $2, 'CONNECT')", READER_ROLE, database
    ) is True
    assert await conn.fetchval(
        "SELECT pg_catalog.has_database_privilege($1, $2, 'CONNECT')", MIGRATE_ROLE, database
    ) is False
"""

_MINIMAL_PROJECT: Mapping[str, str] = {
    "pytest.ini": _DOWNSTREAM_PYTEST_INI,
    "conftest.py": _MINIMAL_CONFTEST,
    "test_template_clone.py": _MINIMAL_TESTS,
}

_ASSEMBLED_PROJECT: Mapping[str, str] = {
    "pytest.ini": _DOWNSTREAM_PYTEST_INI,
    "conftest.py": _ASSEMBLED_CONFTEST,
    "test_template_chain.py": _ASSEMBLED_TESTS,
    "test_template_chain_grants.py": _ASSEMBLED_GRANT_TESTS,
}

_MIGRATE_ROLE = "tq_recipe_migrate"
_TEMPLATE_OWNER = "tq_recipe_template_owner"
_CHILD_TEMPLATE_OWNER = "tq_recipe_child_owner"
_SCRATCH_OWNER = "tq_recipe_scratch_owner"
_READER_ROLE = "tq_recipe_reader"
_ROLE_PASSWORD = "tq-recipe-role"


def _write_downstream_project(root: Path, files: Mapping[str, str]) -> None:
    """Write a downstream pytest project exactly as the guide publishes it."""
    for name, content in files.items():
        (root / name).write_text(content, encoding="utf-8")


def _downstream_environment(pg_dsn: str, run_token: str) -> dict[str, str]:
    """Environment for the minimal downstream pytest process.

    Inherited ``PYTEST_*`` variables are dropped so this suite's own xdist,
    addopts, and current-test state cannot reach the nested run - the
    downstream project must stand on the composition it documents.
    """
    env = {name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")}
    env.update(
        {
            "TASKQ_TEST_PG_DSN": pg_dsn,
            "TASKQ_TEST_RUN_TOKEN": run_token,
        }
    )
    return env


def _assembled_environment(admin_dsn: str, migrate_dsn: str, run_token: str) -> dict[str, str]:
    env = _downstream_environment(admin_dsn, run_token)
    env.update(
        {
            "TASKQ_TEST_MIGRATE_DSN": migrate_dsn,
            "TASKQ_TEST_MIGRATE_ROLE": _MIGRATE_ROLE,
            "TASKQ_TEST_TEMPLATE_OWNER": _TEMPLATE_OWNER,
            "TASKQ_TEST_CHILD_TEMPLATE_OWNER": _CHILD_TEMPLATE_OWNER,
            "TASKQ_TEST_SCRATCH_OWNER": _SCRATCH_OWNER,
            "TASKQ_TEST_READER_ROLE": _READER_ROLE,
        }
    )
    return env


def _run_downstream_pytest(
    root: Path, env: dict[str, str], *extra_args: str
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603  # Why: fixed interpreter and pytest entry point, test-owned paths; no shell.
        [
            sys.executable,
            "-m",
            "pytest",
            str(root),
            "-c",
            str(root / "pytest.ini"),
            f"--confcutdir={root}",
            f"--junitxml={root / _DOWNSTREAM_REPORT_NAME}",
            "-p",
            "no:cacheprovider",
            "-q",
            *extra_args,
        ],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=_DOWNSTREAM_RUN_TIMEOUT_SECS,
        check=False,
    )


def _junit_totals(report: Path) -> dict[str, int]:
    """Test/failure/error/skip totals from the downstream pytest report."""
    attributes = ("tests", "failures", "errors", "skipped")
    root = ElementTree.parse(report).getroot()  # noqa: S314  # Why: the report is written by this test's own pytest subprocess into tmp_path, not untrusted input.
    suites = [root] if root.tag == "testsuite" else root.findall("testsuite")
    return {
        attribute: sum(int(suite.get(attribute, "0")) for suite in suites)
        for attribute in attributes
    }


def _assert_downstream_session(
    root: Path, env: dict[str, str], pytest_args: tuple[str, ...], *, expected_tests: int
) -> None:
    """Run one downstream project and prove its tests really executed."""
    try:
        result = _run_downstream_pytest(root, env, *pytest_args)
    except subprocess.TimeoutExpired as exc:
        captured = "\n".join(part for part in (exc.stdout, exc.stderr) if isinstance(part, str))
        pytest.fail(
            f"the downstream pytest session did not finish within "
            f"{_DOWNSTREAM_RUN_TIMEOUT_SECS}s:\n{captured}"
        )
    assert result.returncode == 0, (
        f"the downstream session failed (exit {result.returncode}):\n"
        f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
    )
    # An exit code alone would also accept a session that skipped every async
    # test (a missing pytest-asyncio leaves async defs unexecuted), and the
    # cleanup assertion would then pass on an unexercised recipe. The runner's
    # own report pins how many tests ran.
    report = root / _DOWNSTREAM_REPORT_NAME
    assert report.exists(), (
        f"the downstream session wrote no JUnit report at {report}; --- stdout ---\n{result.stdout}"
    )
    totals = _junit_totals(report)
    assert totals == {
        "tests": expected_tests,
        "failures": 0,
        "errors": 0,
        "skipped": 0,
    }, (
        f"the downstream session must run {expected_tests} real-PostgreSQL tests: {totals}; --- stdout ---\n{result.stdout}"
    )


async def _databases_carrying(admin_dsn: str, database_token: str) -> list[str]:
    """Names of every database on the cluster whose name carries the token."""
    conn = await asyncpg.connect(admin_dsn)
    try:
        rows = await conn.fetch(
            "SELECT datname FROM pg_database WHERE datname LIKE $1 ORDER BY datname",
            f"%{database_token}%",
        )
        return [str(row["datname"]) for row in rows]
    finally:
        await conn.close()


async def _drop_token_databases(admin_dsn: str, database_token: str) -> None:
    """Best-effort removal of everything this test's run token names."""
    names = await _databases_carrying(admin_dsn, database_token)
    for name in names:
        with contextlib.suppress(Exception):
            if name.startswith("tq_recipe_"):
                await drop_template_db(
                    admin_dsn, name, expected_prefix=f"tq_recipe_{database_token}_"
                )
            else:
                await drop_scratch_db(admin_dsn, name)


def _new_downstream_root(tmp_path: Path) -> Path:
    root = tmp_path / "downstream"
    root.mkdir()
    return root


def _database_token(run_token: str) -> str:
    return hashlib.sha256(run_token.encode()).hexdigest()[:12]


def _role_dsn(base_dsn: str, role: str) -> str:
    parts = urlsplit(base_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    return parts._replace(netloc=f"{role}:{_ROLE_PASSWORD}@{host_and_port}").geturl()


@pytest.fixture(scope="module")
def assembled_container() -> Iterator[Any]:
    """A disposable PostgreSQL container for the assembled recipe's roles.

    The recipe creates cluster-level roles for its least-privilege build, and
    roles are visible to every database on a cluster, so this test must not
    mutate the shared session cluster that parallel xdist workers use.
    """
    from testcontainers.community.postgres import PostgresContainer

    skip_test_without_docker()
    with with_ephemeral_data(
        PostgresContainer(
            image=_POSTGRES_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def assembled_admin_dsn(assembled_container: Any) -> str:
    return str(assembled_container.get_connection_url()).replace(
        "postgresql+psycopg2://", "postgresql://"
    )


@pytest_asyncio.fixture(scope="module")
async def assembled_migrate_dsn(assembled_admin_dsn: str) -> AsyncIterator[str]:
    """The least-privilege migration role's DSN for the assembled recipe.

    None of the roles created here may administer the cluster: the database
    lifecycle belongs to the container's administrative user, which is what
    makes the recipe's ownership assertions meaningful.
    """
    conn = await asyncpg.connect(assembled_admin_dsn)
    try:
        for role in (
            _MIGRATE_ROLE,
            _TEMPLATE_OWNER,
            _CHILD_TEMPLATE_OWNER,
            _SCRATCH_OWNER,
            _READER_ROLE,
        ):
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield _role_dsn(assembled_admin_dsn, _MIGRATE_ROLE)


@pytest.mark.parametrize(
    "pytest_args",
    [pytest.param((), id="serial"), pytest.param(("-n", "2"), id="xdist")],
)
async def test_downstream_conftest_recipe_clones_and_cleans_up(
    pg_dsn: str, tmp_path: Path, pytest_args: tuple[str, ...]
) -> None:
    # The established run-token contract permits arbitrary path-like strings;
    # the recipe must turn one into a bounded PostgreSQL identifier component.
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    _write_downstream_project(root, _MINIMAL_PROJECT)

    try:
        _assert_downstream_session(
            root,
            _downstream_environment(pg_dsn, run_token),
            pytest_args,
            expected_tests=3,
        )
        remaining = await _databases_carrying(pg_dsn, database_token)
        assert remaining == [], (
            "the recipe left databases behind on the cluster: "
            f"{remaining}; its teardown must drop the scratch database and the "
            "template it built"
        )
    finally:
        await _drop_token_databases(pg_dsn, database_token)


@pytest.mark.parametrize(
    "pytest_args",
    [pytest.param((), id="serial"), pytest.param(("-n", "2"), id="xdist")],
)
async def test_downstream_assembled_recipe_chains_roles_and_cleans_up(
    assembled_admin_dsn: str,
    assembled_migrate_dsn: str,
    tmp_path: Path,
    pytest_args: tuple[str, ...],
) -> None:
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    _write_downstream_project(root, _ASSEMBLED_PROJECT)

    try:
        _assert_downstream_session(
            root,
            _assembled_environment(assembled_admin_dsn, assembled_migrate_dsn, run_token),
            pytest_args,
            expected_tests=9,
        )
        remaining = await _databases_carrying(assembled_admin_dsn, database_token)
        assert remaining == [], (
            "the assembled recipe left databases behind on the cluster: "
            f"{remaining}; its teardown must drop every clone, the post-phase "
            "template, and the pre-phase base it was built on"
        )
    finally:
        await _drop_token_databases(assembled_admin_dsn, database_token)


async def test_downstream_assembled_recipe_attempts_base_when_child_teardown_fails(
    assembled_admin_dsn: str,
    assembled_migrate_dsn: str,
    tmp_path: Path,
) -> None:
    """A child teardown failure must not prevent the base teardown attempt."""
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    conftest = _ASSEMBLED_CONFTEST.replace(
        "        await drop_template_db(ADMIN_DSN, post_template, expected_prefix=template_prefix)\n",
        '        raise RuntimeError("post-phase template teardown failed")\n',
        1,
    )
    _write_downstream_project(
        root,
        {
            "pytest.ini": _DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_template_chain.py": _ASSEMBLED_TESTS,
        },
    )

    try:
        result = _run_downstream_pytest(
            root,
            _assembled_environment(assembled_admin_dsn, assembled_migrate_dsn, run_token),
        )

        assert result.returncode != 0, (
            "the deliberately failing child teardown must fail the session"
        )
        assert "post-phase template teardown failed" in result.stdout + result.stderr
        prefix = f"tq_recipe_{database_token}_master_"
        base_template = template_db_name(
            schema="taskq",
            prefix=prefix,
            phase="pre",
            owner=_TEMPLATE_OWNER,
            migrate_role=_MIGRATE_ROLE,
            extra_fingerprint="downstream-chain-base-v1",
        )
        post_template = template_db_name(
            schema="taskq",
            prefix=prefix,
            seed_default_actors=True,
            phase="post",
            base_template=base_template,
            owner=_CHILD_TEMPLATE_OWNER,
            migrate_role=_MIGRATE_ROLE,
            extra_fingerprint="downstream-chain-post-v1",
        )
        assert await _databases_carrying(assembled_admin_dsn, database_token) == [post_template], (
            "the failed child teardown may leave the child, but the base teardown must still run"
        )
    finally:
        await _drop_token_databases(assembled_admin_dsn, database_token)


async def test_downstream_assembled_recipe_removes_base_when_child_build_fails(
    assembled_admin_dsn: str,
    assembled_migrate_dsn: str,
    tmp_path: Path,
) -> None:
    """A failed post-phase build must not strand its completed base template."""
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    failing_hook = """\
async def _fail_post_phase_template(conn: asyncpg.Connection, schema: str) -> None:
    raise RuntimeError("post-phase application setup failed")


"""
    conftest = _ASSEMBLED_CONFTEST.replace(
        '@pytest_asyncio.fixture(scope="session", loop_scope="session")',
        f'{failing_hook}@pytest_asyncio.fixture(scope="session", loop_scope="session")',
        1,
    ).replace(
        "extra_setup=_mark_post_phase_template,",
        "extra_setup=_fail_post_phase_template,",
        1,
    )
    _write_downstream_project(
        root,
        {
            "pytest.ini": _DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_template_chain.py": _ASSEMBLED_TESTS,
        },
    )

    try:
        result = _run_downstream_pytest(
            root,
            _assembled_environment(assembled_admin_dsn, assembled_migrate_dsn, run_token),
        )

        assert result.returncode != 0, "the deliberately failing child build must fail the session"
        assert "post-phase application setup failed" in result.stdout + result.stderr
        assert await _databases_carrying(assembled_admin_dsn, database_token) == [], (
            "a child-build failure must drop the base template built earlier in the fixture"
        )
    finally:
        await _drop_token_databases(assembled_admin_dsn, database_token)
