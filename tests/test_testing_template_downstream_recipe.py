"""The published downstream recipes for a cloned, pre-migrated test database.

The Testing guide documents two ``conftest.py`` compositions for downstream
suites. The minimal recipe overrides ``taskq.testing.fixtures::module_pg_schema``
to clone a fingerprinted template with ``create_migrated_scratch_db`` and
keeps the published ``clean_pg_conn`` for per-test reset. The assembled recipe
builds a sealed template chain once per session (a ``phase="pre"`` base and a
``phase="post"`` child, migrations run as a least-privilege role), clones that
chain per module and per test with ``clone_scratch_db``, applies database-level
state with ``post_clone_setup``, and tears every database down.

Both ``conftest.py`` bodies are extracted verbatim from the guide's published
fences, so these tests execute exactly the recipes the documentation ships
rather than a private copy that can drift: a guide edit reaches the next
session, and a reworded fence header fails the extraction loudly instead of
silently selecting nothing.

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

The fast-integration composition is the full fast-integration stack: its own
Postgres and Redis containers, a session-sealed template, a clone per module,
the published per-test reset, and a per-test live-worker fixture that executes
a job end to end. Its containers are disposable and carry the run token as a label,
so the test also proves the session left no container (and therefore no
database) behind; the two cluster-backed recipes above own the
zero-database-leak assertion on a persistent cluster.

The assembled recipe creates cluster-level roles for its least-privilege
build, so it runs against a dedicated disposable PostgreSQL container instead
of mutating roles on the shared session cluster.
"""

from __future__ import annotations

import contextlib
import hashlib
from collections.abc import AsyncIterator, Iterator, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing._shared_containers import (
    creator_labels,
    remove_container_with_volumes,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.template import drop_scratch_db, drop_template_db, template_db_name
from tests._docs_examples import iter_examples
from tests._downstream_pytest import (
    DOWNSTREAM_PYTEST_INI,
    assert_downstream_session,
    inherited_environment,
    run_downstream_pytest,
    write_downstream_project,
)

pytestmark = pytest.mark.integration

_POSTGRES_IMAGE = "postgres:18-alpine"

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


#: The fast-integration project's second module. Two independent module scopes
#: give concurrent xdist workers (which each own session-scoped containers and
#: templates) real work without sharing a database. This module also pins two
#: contracts the guide's own compact round-trip module does not repeat:
#:
#: * both session containers actually carry ``taskq.test.run-token=<RUN_TOKEN>``
#:   (a positive control so the parent's empty-list leak gates cannot pass
#:   vacuously if the label contract drifts);
#: * repeated ``live_worker`` acquisitions across consecutive tests each finish
#:   teardown (task done, database connections closed) strictly before the next
#:   test's ``reset_schema`` runs.
_FAST_INTEGRATION_SECOND_MODULE = """\
from __future__ import annotations

import asyncio
import hashlib
import os
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

import asyncpg
import docker
import pytest
import pytest_asyncio
from pydantic import BaseModel

from taskq import ActorRef, TaskQ, actor
from taskq.migrate import discover
from taskq.testing import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema

RUN_TOKEN = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]


class EchoPayload(BaseModel):
    message: str


class EchoResult(BaseModel):
    echoed: str


@actor(name="echo")
async def echo(payload: EchoPayload) -> EchoResult:
    return EchoResult(echoed=payload.message)


@dataclass
class _WorkerLifecycleState:
    workers: list[asyncio.Task[int]] = field(default_factory=list)
    last_job_ids: list[UUID] = field(default_factory=list)


@pytest.fixture(scope="module")
def actor_registry() -> dict[str, ActorRef[Any, Any]]:
    return {echo.name: echo}


@pytest.fixture(scope="module")
def worker_lifecycle_state() -> Iterator[_WorkerLifecycleState]:
    state = _WorkerLifecycleState()
    yield state
    for worker in state.workers:
        assert worker.done(), "live_worker task outlived its test teardown"


@pytest_asyncio.fixture(autouse=True)
async def assert_prior_worker_stopped_before_reset(
    module_pg_schema: ModulePgSchema,
    worker_lifecycle_state: _WorkerLifecycleState,
) -> None:
    \"\"\"Verify any earlier test's live worker stopped before clean_pg_conn resets.\"\"\"
    if not worker_lifecycle_state.workers:
        return
    for prior in worker_lifecycle_state.workers:
        assert prior.done(), (
            "previous live_worker task is still running before the next test's reset_schema"
        )
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        if worker_lifecycle_state.last_job_ids:
            prior_job_id = worker_lifecycle_state.last_job_ids.pop()
            # Observing the previous test's row proves this check ran strictly
            # before clean_pg_conn's reset_schema truncated the table.
            assert (
                await conn.fetchval('SELECT count(*) FROM "taskq".jobs WHERE id = $1', prior_job_id)
                == 1
            ), "expected pre-reset check to run before clean_pg_conn truncated prior job rows"

        async def _no_other_backends() -> bool:
            other = await conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
            return int(other) == 0

        await wait_for_condition(
            _no_other_backends,
            description="previous live_worker closed all database connections before reset",
            timeout=2.0,
        )
    finally:
        await conn.close()


async def test_session_containers_carry_the_run_token_label(
    pg_container: Any,
    redis_container: Any,
) -> None:
    expected_ids: set[str] = set()
    for container in (pg_container, redis_container):
        wrapped = container.get_wrapped_container()
        wrapped.reload()
        assert wrapped.labels.get("taskq.test.run-token") == RUN_TOKEN, (
            f"expected container {wrapped.id} to carry label taskq.test.run-token={RUN_TOKEN!r}, "
            f"got {wrapped.labels!r}"
        )
        expected_ids.add(str(wrapped.id))

    client = docker.from_env()
    try:
        matched_ids = {
            str(c.id)
            for c in client.containers.list(
                all=True, filters={"label": f"taskq.test.run-token={RUN_TOKEN}"}
            )
        }
    finally:
        client.close()
    assert expected_ids <= matched_ids, (
        f"Docker label filter for taskq.test.run-token={RUN_TOKEN!r} missed session containers: "
        f"expected {expected_ids}, matched {matched_ids}"
    )


async def test_a_second_module_gets_its_own_migrated_clone(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    conn = clean_pg_conn
    database = str(await conn.fetchval("SELECT current_database()"))
    # This module's own scratch clone, not the sealed template.
    assert database.startswith("tq_sc_") and RUN_TOKEN in database
    # It carries the template's complete migration ledger and starts empty.
    assert await conn.fetchval(
        'SELECT count(*) FROM "taskq".schema_migrations'
    ) == len(discover())
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0


@pytest.mark.parametrize("message", ["first", "second"])
async def test_consecutive_live_workers_stop_before_the_next_reset(
    module_pg_schema: ModulePgSchema,
    live_worker: asyncio.Task[int],
    worker_lifecycle_state: _WorkerLifecycleState,
    message: str,
) -> None:
    assert not live_worker.done()
    assert live_worker not in worker_lifecycle_state.workers
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0
    finally:
        await conn.close()
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as client:
        handle = await client.enqueue(echo, EchoPayload(message=message))
        result = await handle.wait(timeout=60.0)
    assert result == EchoResult(echoed=message)
    worker_lifecycle_state.workers.append(live_worker)
    worker_lifecycle_state.last_job_ids.append(handle.job_id)
"""


def _minimal_project(conftest: str) -> Mapping[str, str]:
    """The minimal downstream project: the published conftest plus its tests."""
    return {
        "pytest.ini": DOWNSTREAM_PYTEST_INI,
        "conftest.py": conftest,
        "test_template_clone.py": _MINIMAL_TESTS,
    }


def _assembled_project(conftest: str) -> Mapping[str, str]:
    """The assembled downstream project: the published conftest plus its tests."""
    return {
        "pytest.ini": DOWNSTREAM_PYTEST_INI,
        "conftest.py": conftest,
        "test_template_chain.py": _ASSEMBLED_TESTS,
        "test_template_chain_grants.py": _ASSEMBLED_GRANT_TESTS,
    }


def _replace_first(source: str, old: str, new: str) -> str:
    """Replace *old* once, failing loudly when the published recipe moved on.

    A silent no-op replacement would turn a failure-injection test into a
    plain happy-path run, so every mutation of the extracted conftest asserts
    it actually matched.
    """
    replaced = source.replace(old, new, 1)
    assert replaced != source, f"the published conftest no longer contains {old!r}"
    return replaced


_MIGRATE_ROLE = "tq_recipe_migrate"
_TEMPLATE_OWNER = "tq_recipe_template_owner"
_CHILD_TEMPLATE_OWNER = "tq_recipe_child_owner"
_SCRATCH_OWNER = "tq_recipe_scratch_owner"
_READER_ROLE = "tq_recipe_reader"
_ROLE_PASSWORD = "tq-recipe-role"


def _downstream_environment(pg_dsn: str, run_token: str) -> dict[str, str]:
    """Environment for the minimal downstream pytest process."""
    env = inherited_environment()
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


def _fast_integration_environment(run_token: str) -> dict[str, str]:
    """Environment for the fast-integration project: it owns its containers."""
    env = inherited_environment()
    env["TASKQ_TEST_RUN_TOKEN"] = run_token
    return env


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


def _token_containers(label_value: str) -> list[str]:
    """IDs of containers the fast-integration recipe labelled with this run's token."""
    import docker

    client = docker.from_env()
    try:
        containers = client.containers.list(
            all=True, filters={"label": f"taskq.test.run-token={label_value}"}
        )
    finally:
        client.close()
    return sorted(str(container.id) for container in containers)


def _remove_token_containers(label_value: str) -> None:
    """Best-effort removal of containers (and anonymous volumes) a failed run left behind."""
    import docker

    client = docker.from_env()
    try:
        for container in client.containers.list(
            all=True, filters={"label": f"taskq.test.run-token={label_value}"}
        ):
            with contextlib.suppress(Exception):
                remove_container_with_volumes(container)
    finally:
        client.close()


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


@pytest.fixture(scope="session")
def published_conftests() -> tuple[str, str]:
    """The guide's two complete ``conftest.py`` recipes, verbatim.

    The downstream projects run exactly what the documentation publishes, so
    the bodies are extracted from its ``no-exec`` fences instead of copied
    into a private constant that can drift. The guards fail loudly when the
    fences are reordered, renamed, or expanded.
    """
    fences = [
        example
        for example in iter_examples()
        if example.path == "docs/guides/testing.md"
        and "a complete conftest.py file" in example.info
    ]
    assert len(fences) == 2, (
        "expected exactly the minimal and assembled conftest fences in "
        f"docs/guides/testing.md, found {len(fences)}"
    )
    minimal, assembled = fences
    assert "create_migrated_scratch_db" in minimal.code and "sealed_template_chain" not in (
        minimal.code
    ), "the first complete-conftest fence must be the minimal recipe"
    assert "sealed_template_chain" in assembled.code and "create_migrated_scratch_db" not in (
        assembled.code
    ), "the second complete-conftest fence must be the assembled recipe"
    return minimal.code + "\n", assembled.code + "\n"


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
    pg_dsn: str,
    tmp_path: Path,
    pytest_args: tuple[str, ...],
    published_conftests: tuple[str, str],
) -> None:
    # The established run-token contract permits arbitrary path-like strings;
    # the recipe must turn one into a bounded PostgreSQL identifier component.
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    minimal_conftest, _ = published_conftests
    write_downstream_project(root, _minimal_project(minimal_conftest))

    try:
        assert_downstream_session(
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
    published_conftests: tuple[str, str],
) -> None:
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    _, assembled_conftest = published_conftests
    write_downstream_project(root, _assembled_project(assembled_conftest))

    try:
        assert_downstream_session(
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
    published_conftests: tuple[str, str],
) -> None:
    """A child teardown failure must not prevent the base teardown attempt."""
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    _, assembled_conftest = published_conftests
    conftest = _replace_first(
        assembled_conftest,
        "        await drop_template_db(ADMIN_DSN, post_template, expected_prefix=template_prefix)\n",
        '        raise RuntimeError("post-phase template teardown failed")\n',
    )
    write_downstream_project(
        root,
        {
            "pytest.ini": DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_template_chain.py": _ASSEMBLED_TESTS,
        },
    )

    try:
        result = run_downstream_pytest(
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
    published_conftests: tuple[str, str],
) -> None:
    """A failed post-phase build must not strand its completed base template."""
    run_token = str(tmp_path)
    database_token = _database_token(run_token)
    root = _new_downstream_root(tmp_path)
    _, assembled_conftest = published_conftests
    failing_hook = """\
async def _fail_post_phase_template(conn: asyncpg.Connection, schema: str) -> None:
    raise RuntimeError("post-phase application setup failed")


"""
    conftest = _replace_first(
        assembled_conftest,
        '@pytest_asyncio.fixture(scope="session", loop_scope="session")',
        f'{failing_hook}@pytest_asyncio.fixture(scope="session", loop_scope="session")',
    )
    conftest = _replace_first(
        conftest,
        "extra_setup=_mark_post_phase_template,",
        "extra_setup=_fail_post_phase_template,",
    )
    write_downstream_project(
        root,
        {
            "pytest.ini": DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_template_chain.py": _ASSEMBLED_TESTS,
        },
    )

    try:
        result = run_downstream_pytest(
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


@pytest.fixture(scope="session")
def fast_integration_recipe() -> tuple[str, str]:
    """The guide's fast-integration conftest and companion test module, verbatim.

    Selected by the fence markers the guide publishes for them, so a reworded
    or reordered fence fails this extraction loudly instead of silently
    testing a private copy. The companion module is the only ``complete test
    module`` fence that consumes ``live_worker``; the ``actor_runner`` recipe
    shares the marker but has its own extraction in
    ``tests/test_actor_runner.py``.
    """
    examples = [example for example in iter_examples() if example.path == "docs/guides/testing.md"]
    conftests = [
        example
        for example in examples
        if "fast integration conftest using testcontainers" in example.info
    ]
    assert len(conftests) == 1, (
        "expected exactly one fast-integration conftest fence in docs/guides/testing.md, "
        f"found {len(conftests)}"
    )
    modules = [
        example
        for example in examples
        if "extracted and run as an isolated downstream project" in example.info
        and "live_worker" in example.code
    ]
    assert len(modules) == 1, (
        "expected exactly one fast-integration test-module fence in docs/guides/testing.md, "
        f"found {len(modules)}"
    )
    return conftests[0].code + "\n", modules[0].code + "\n"


@pytest.mark.parametrize(
    "pytest_args",
    [pytest.param((), id="serial"), pytest.param(("-n", "2"), id="xdist")],
)
async def test_downstream_fast_integration_composition_runs_a_live_worker(
    tmp_path: Path,
    pytest_args: tuple[str, ...],
    fast_integration_recipe: tuple[str, str],
) -> None:
    """The published stack boots, executes a job, resets per test, and cleans up.

    The recipe creates its own containers, so the leak assertion is about
    containers rather than databases on a shared cluster: every container it
    starts carries the run token as a label, and none may outlive the session.
    """
    skip_test_without_docker()
    run_token = str(tmp_path)
    container_token = _database_token(run_token)
    conftest, test_module = fast_integration_recipe
    root = _new_downstream_root(tmp_path)
    write_downstream_project(
        root,
        {
            "pytest.ini": DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_round_trip.py": test_module,
            "test_schema_clone.py": _FAST_INTEGRATION_SECOND_MODULE,
        },
    )

    try:
        assert_downstream_session(
            root,
            _fast_integration_environment(run_token),
            pytest_args,
            expected_tests=7,
        )
        remaining = _token_containers(container_token)
        assert remaining == [], (
            "the fast-integration composition left containers behind: "
            f"{remaining}; its container context managers must remove them"
        )
    finally:
        _remove_token_containers(container_token)


def test_fast_integration_recipe_collects_without_environment_configuration(
    tmp_path: Path,
    fast_integration_recipe: tuple[str, str],
) -> None:
    """The self-contained container recipe needs no ambient run token."""
    conftest, test_module = fast_integration_recipe
    root = _new_downstream_root(tmp_path)
    write_downstream_project(
        root,
        {
            "pytest.ini": DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_round_trip.py": test_module,
        },
    )
    env = inherited_environment()
    env.pop("TASKQ_TEST_RUN_TOKEN", None)

    result = run_downstream_pytest(root, env, "--collect-only")

    assert result.returncode == 0, (
        f"the standalone recipe failed to collect:\n{result.stdout}\n{result.stderr}"
    )
    assert "3 tests collected" in result.stdout, result.stdout


def test_downstream_fast_integration_composition_cleans_up_after_test_failure(
    tmp_path: Path,
    fast_integration_recipe: tuple[str, str],
) -> None:
    """A failed live-worker test still removes its Postgres and Redis containers."""
    skip_test_without_docker()
    run_token = str(tmp_path)
    container_token = _database_token(run_token)
    conftest, test_module = fast_integration_recipe
    failing_module = _replace_first(
        test_module,
        '    assert result == GreetResult(greeting="hello Ada")\n',
        (
            "    import docker, hashlib, os\n"
            '    _tok = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]\n'
            "    _client = docker.from_env()\n"
            "    try:\n"
            "        assert len(_client.containers.list(\n"
            '            all=True, filters={"label": f"taskq.test.run-token={_tok}"}\n'
            "        )) >= 2\n"
            "    finally:\n"
            "        _client.close()\n"
            '    raise RuntimeError("the test failed after the worker completed its job")\n'
        ),
    )
    root = _new_downstream_root(tmp_path)
    write_downstream_project(
        root,
        {
            "pytest.ini": DOWNSTREAM_PYTEST_INI,
            "conftest.py": conftest,
            "test_round_trip.py": failing_module,
        },
    )

    try:
        result = run_downstream_pytest(
            root,
            _fast_integration_environment(run_token),
            "-k",
            "test_the_live_worker_executes_a_job_end_to_end",
        )

        assert result.returncode != 0, "the injected test failure must fail the session"
        assert "the test failed after the worker completed its job" in result.stdout + result.stderr
        assert _token_containers(container_token) == [], (
            "a failed live-worker test must still remove its Postgres and Redis containers"
        )
    finally:
        _remove_token_containers(container_token)
