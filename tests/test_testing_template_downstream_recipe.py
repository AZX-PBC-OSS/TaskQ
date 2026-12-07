"""The published downstream recipe for a cloned, pre-migrated test database.

The Testing guide documents one ``conftest.py`` composition for downstream
suites: override ``taskq.testing.fixtures::module_pg_schema`` to clone a
fingerprinted template with ``create_migrated_scratch_db``, keep the
published ``clean_pg_conn`` for per-test reset, drop the scratch database
with ``drop_scratch_db`` at module teardown, and prune each worker's
invocation-scoped template with ``drop_template_db`` at session teardown.

This module proves that composition from the outside: it writes a small
downstream pytest project into ``tmp_path`` and runs it in its own pytest
process with ``--confcutdir`` rooted there, so TaskQ's repo-private
``tests/conftest.py`` (whose shadowed ``module_pg_schema`` would mask a
missing override) cannot participate. The downstream suite then reports, from
real PostgreSQL, that it ran against the cloned schema:

* ``module_pg_schema`` names the template's own schema and the database
  contains no derived schema, so the published fixture (which would hash a
  schema name and replay ``apply_pending``) did not run;
* the clone carries template-only content - an extension installed by
  ``extra_setup`` - which a fresh migrate could not have produced;
* the migration ledger is the template's, and two consecutive tests each
  start on an empty ``jobs`` table, so ``clean_pg_conn`` still isolates them;
* after the session exits, no database whose name carries the run token
  remains, so the recipe's teardown removed both its template and its clone.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree

import asyncpg
import pytest

from taskq.testing.template import drop_scratch_db, drop_template_db

pytestmark = pytest.mark.integration

#: The downstream project is a separate pytest process; bound it so a wedged
#: build fails here with the harness's own message instead of the suite-wide
#: pytest-timeout.
_DOWNSTREAM_RUN_TIMEOUT_SECS = 240

#: JUnit report the downstream session writes, so the outer test can prove how
#: many tests actually ran instead of trusting an exit code alone.
_DOWNSTREAM_REPORT_NAME = "downstream-report.xml"

_DOWNSTREAM_PYTEST_INI = """\
[pytest]
asyncio_mode = auto
asyncio_default_fixture_loop_scope = module
asyncio_default_test_loop_scope = module
"""

#: The documented downstream ``conftest.py`` composition: a module-scoped
#: clone of the pre-migrated template (valued as the published
#: ``ModulePgSchema``), a re-exported ``clean_pg_conn`` for the per-test reset,
#: and teardown through ``drop_scratch_db`` plus a session-scoped prune of the
#: template this worker built. Keep it in step with the guide's
#: downstream-conftest recipe in ``docs/guides/testing.md``.
_DOWNSTREAM_CONFTEST = """\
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

#: The downstream suite's assertions. They read the database the recipe
#: produced, not the recipe's implementation.
_DOWNSTREAM_TESTS = """\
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


def _write_downstream_project(root: Path) -> None:
    """Write the downstream pytest project exactly as the guide publishes it."""
    (root / "pytest.ini").write_text(_DOWNSTREAM_PYTEST_INI, encoding="utf-8")
    (root / "conftest.py").write_text(_DOWNSTREAM_CONFTEST, encoding="utf-8")
    (root / "test_template_clone.py").write_text(_DOWNSTREAM_TESTS, encoding="utf-8")


def _downstream_environment(pg_dsn: str, run_token: str) -> dict[str, str]:
    """Environment for the downstream pytest process.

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


async def _databases_carrying(admin_dsn: str, run_token: str) -> list[str]:
    """Names of every database on the cluster whose name carries the token."""
    conn = await asyncpg.connect(admin_dsn)
    try:
        rows = await conn.fetch(
            "SELECT datname FROM pg_database WHERE datname LIKE $1 ORDER BY datname",
            f"%{run_token}%",
        )
        return [str(row["datname"]) for row in rows]
    finally:
        await conn.close()


async def _drop_token_databases(admin_dsn: str, run_token: str) -> None:
    """Best-effort removal of everything this test's run token names."""
    names = await _databases_carrying(admin_dsn, run_token)
    for name in names:
        with contextlib.suppress(Exception):
            if name.startswith("tq_recipe_"):
                await drop_template_db(admin_dsn, name, expected_prefix=f"tq_recipe_{run_token}_")
            else:
                await drop_scratch_db(admin_dsn, name)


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
    database_token = hashlib.sha256(run_token.encode()).hexdigest()[:12]
    root = tmp_path / "downstream"
    root.mkdir()
    _write_downstream_project(root)

    try:
        try:
            result = _run_downstream_pytest(
                root, _downstream_environment(pg_dsn, run_token), *pytest_args
            )
        except subprocess.TimeoutExpired:
            pytest.fail(
                f"the downstream pytest session did not finish within "
                f"{_DOWNSTREAM_RUN_TIMEOUT_SECS}s"
            )
        assert result.returncode == 0, (
            f"the downstream session failed (exit {result.returncode}):\n"
            f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
        )
        # An exit code alone would also accept a session that skipped every
        # async test (a missing pytest-asyncio leaves async defs unexecuted),
        # and the cleanup assertion below would then pass on an unexercised
        # recipe. The runner's own report pins that all three tests ran.
        report = root / _DOWNSTREAM_REPORT_NAME
        assert report.exists(), (
            f"the downstream session wrote no JUnit report at {report}; "
            f"--- stdout ---\n{result.stdout}"
        )
        totals = _junit_totals(report)
        assert totals == {"tests": 3, "failures": 0, "errors": 0, "skipped": 0}, (
            f"the downstream session must run three real-PostgreSQL tests: {totals}; "
            f"--- stdout ---\n{result.stdout}"
        )
        remaining = await _databases_carrying(pg_dsn, database_token)
        assert remaining == [], (
            "the recipe left databases behind on the cluster: "
            f"{remaining}; its teardown must drop the scratch database and the "
            "template it built"
        )
    finally:
        await _drop_token_databases(pg_dsn, database_token)
