"""Harness and query helpers shared by the template-database behaviour suites.

Not a test module. These are the run-scoped naming helpers, the ``templates``
harness that builds and tears down this run's templates and scratch databases,
the catalog/ledger readers the assertions compare against, the delegating
connection doubles that inject one failure at one statement, and the
disposable container the suites that create cluster-level roles administer.
The four behaviour modules -- ``test_testing_template.py`` (derivation,
validation, lifecycle, phases, crash recovery),
``test_testing_template_scratch_clone.py``,
``test_testing_template_drop_diagnostics.py`` and
``test_testing_template_roles.py`` -- import the harness from here instead of
reaching into each other's fixtures, so it has one home to change.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq.migrate import Phase
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.fixtures import run_isolation_token
from taskq.testing.template import (
    clone_scratch_db,
    create_migrated_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
)

__all__ = [
    "_ROLE_PASSWORD",
    "_CancellingConnection",
    "_DropFailingConnection",
    "_TemplateHarness",
    "_assert_session_count",
    "_bundled_keys",
    "_clone_scratch",
    "_connection_identity",
    "_create_database",
    "_create_database_attempts",
    "_drop_quietly",
    "_drop_template",
    "_ensure_template",
    "_execute",
    "_fetchval",
    "_install_failing_clone_connection",
    "_migration_keys",
    "_quiescent_session_count",
    "_run_token",
    "_scratch_name",
    "_session_count",
    "_template_prefix",
    "_template_state",
    "role_admin_dsn",
    "role_container",
    "templates",
]

_POSTGRES_IMAGE = "postgres:18-alpine"
_ROLE_PASSWORD = "tplrole"

#: Hex chars of the run token qualifying every database name built here.
_RUN_TOKEN_CHARS = 8


# ── Run-scoped database names ────────────────────────────────────────────


def _run_token() -> str:
    """Short hex label of this invocation's and xdist worker's namespace.

    ``run_isolation_token`` is the suite's established seam: the invocation's
    basetemp path, which is distinct per concurrent invocation and per worker.
    """
    return hashlib.sha256(run_isolation_token().encode("utf-8")).hexdigest()[:_RUN_TOKEN_CHARS]


def _template_prefix() -> str:
    """Prefix of every template the suites build on a shared cluster."""
    return f"tq_tmpl_{_run_token()}_"


def _scratch_name(label: str) -> str:
    """Run-scoped scratch database name for *label*."""
    return f"tq_scratch_{_run_token()}_{label}"


async def _ensure_template(admin_dsn: str, **kwargs: Any) -> str:
    """Ensure this run's template for these inputs, never a persistent one."""
    return await ensure_migrated_template_db(admin_dsn, prefix=_template_prefix(), **kwargs)


async def _clone_scratch(admin_dsn: str, db_name: str, **kwargs: Any) -> str:
    """Clone this run's template into ``db_name`` and return its DSN."""
    return await create_migrated_scratch_db(
        admin_dsn, db_name, template_prefix=_template_prefix(), **kwargs
    )


async def _drop_template(admin_dsn: str, tpl_db: str) -> None:
    """Drop one of this run's templates, refusing any other prefix."""
    await drop_template_db(admin_dsn, tpl_db, expected_prefix=_template_prefix())


# ── Template/scratch harness ─────────────────────────────────────────────


@dataclass
class _TemplateHarness:
    """Creates template/scratch databases and guarantees their teardown."""

    admin_dsn: str
    templates: list[str] = field(default_factory=list)
    scratch: list[str] = field(default_factory=list)

    async def ensure(self, **kwargs: Any) -> str:
        name = await _ensure_template(self.admin_dsn, **kwargs)
        if name not in self.templates:
            self.templates.append(name)
        return name

    async def clone(self, db_name: str, **kwargs: Any) -> str:
        # Why: the harness owns this name, so a leftover from a crashed run on
        # an externally provisioned cluster is cleared before the create; the
        # helper's fail-closed duplicate refusal stays covered by the test that
        # creates a target twice through the public API.
        await drop_scratch_db(self.admin_dsn, db_name)
        dsn = await _clone_scratch(self.admin_dsn, db_name, **kwargs)
        self.scratch.append(db_name)
        return dsn

    async def clone_from_template(self, db_name: str, *, template_db: str, **kwargs: Any) -> str:
        """Clone an already-sealed template directly, registering its teardown."""
        await drop_scratch_db(self.admin_dsn, db_name)
        dsn = await clone_scratch_db(
            self.admin_dsn,
            db_name,
            template_db=template_db,
            template_prefix=_template_prefix(),
            **kwargs,
        )
        self.scratch.append(db_name)
        return dsn

    async def drop_scratch(self, db_name: str) -> None:
        await drop_scratch_db(self.admin_dsn, db_name)
        with contextlib.suppress(ValueError):
            self.scratch.remove(db_name)

    async def cleanup(self) -> None:
        # Why Exception per drop: every owned database must be attempted even
        # when an earlier drop fails, while external cancellation still
        # interrupts teardown immediately.
        errors: list[Exception] = []
        for db_name in reversed(self.scratch):
            try:
                await drop_scratch_db(self.admin_dsn, db_name)
            except Exception as exc:
                errors.append(exc)
        for tpl_db in reversed(self.templates):
            try:
                await _drop_template(self.admin_dsn, tpl_db)
            except Exception as exc:
                errors.append(exc)
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise ExceptionGroup("template harness cleanup failed", errors)


@pytest_asyncio.fixture(scope="module")
async def templates(pg_dsn: str) -> AsyncIterator[_TemplateHarness]:
    harness = _TemplateHarness(admin_dsn=pg_dsn)
    try:
        yield harness
    finally:
        await harness.cleanup()


# ── Catalog and ledger readers ───────────────────────────────────────────


async def _execute(admin_dsn: str, *statements: str) -> None:
    conn = await asyncpg.connect(admin_dsn)
    try:
        for statement in statements:
            await conn.execute(statement)
    finally:
        await conn.close()


async def _create_database(admin_dsn: str, db_name: str, *, template: str = "template0") -> None:
    statement = f'CREATE DATABASE "{db_name}" WITH TEMPLATE "{template}"'
    await _execute(admin_dsn, statement)


async def _fetchval(admin_dsn: str, query: str, *args: object) -> Any:
    conn = await asyncpg.connect(admin_dsn)
    try:
        return await conn.fetchval(query, *args)
    finally:
        await conn.close()


async def _session_count(dsn: str) -> int:
    """Client sessions attached to ``dsn``'s own database, including this query's."""
    conn = await asyncpg.connect(dsn)
    try:
        return int(
            await conn.fetchval(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity "
                "WHERE datname = current_database() "
                "AND backend_type = 'client backend'"
            )
        )
    finally:
        await conn.close()


async def _assert_session_count(
    dsn: str,
    expected: int,
    *,
    message: str = "",
    max_wait_s: float = 5.0,
) -> None:
    """Wait briefly for PostgreSQL to reap closed or terminated backends."""
    observed = await _session_count(dsn)
    if observed == expected:
        return
    try:
        async with asyncio.timeout(max_wait_s):
            while observed != expected:
                await asyncio.sleep(0.05)
                observed = await _session_count(dsn)
    except TimeoutError:
        pass
    assert observed == expected, message or f"expected {expected} sessions, observed {observed}"


async def _quiescent_session_count(
    dsn: str,
    *,
    expected: int = 1,
    max_wait_s: float = 5.0,
) -> int:
    """Wait for prior tests' terminated backends to exit before sampling a baseline."""
    await _assert_session_count(
        dsn,
        expected,
        message=f"expected quiescent baseline of {expected} session(s) on the module database",
        max_wait_s=max_wait_s,
    )
    return expected


async def _template_state(admin_dsn: str, db_name: str) -> asyncpg.Record | None:
    conn = await asyncpg.connect(admin_dsn)
    try:
        return await conn.fetchrow(
            "SELECT oid, datistemplate, datallowconn FROM pg_database WHERE datname = $1",
            db_name,
        )
    finally:
        await conn.close()


async def _migration_keys(dsn: str, schema: str) -> set[str]:
    """Ledger keys recorded in ``{schema}.schema_migrations`` of ``dsn``."""
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            f'SELECT version FROM "{schema}".schema_migrations'  # noqa: S608  # Why: schema is a fixture-owned validated identifier, no external input.
        )
        return {str(row["version"]) for row in rows}
    finally:
        await conn.close()


async def _connection_identity(conn: asyncpg.Connection) -> tuple[str, int]:
    """The authenticated role and backend PID of ``conn``."""
    return (
        str(await conn.fetchval("SELECT current_user")),
        int(await conn.fetchval("SELECT pg_backend_pid()")),
    )


async def _drop_quietly(admin_dsn: str, db_name: str) -> None:
    """Best-effort teardown for databases the harness does not own."""
    with contextlib.suppress(Exception):
        await drop_scratch_db(admin_dsn, db_name)


def _bundled_keys(*, phase: Phase | None = None) -> set[str]:
    """Ledger keys the bundled migration set contains for one phase."""
    from taskq import migrate

    return {m.key for m in migrate.discover() if phase is None or m.phase == phase}


# ── Connection doubles that inject one failure ───────────────────────────


class _CancellingConnection:
    """Delegating connection that cancels its caller at one database stage."""

    def __init__(self, inner: asyncpg.Connection, *, cancel_on: str) -> None:
        self._inner = inner
        self._cancel_on = cancel_on

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if (self._cancel_on == "unlock" and normalized.startswith("SELECT PG_ADVISORY_UNLOCK")) or (
            self._cancel_on == "drop" and normalized.startswith("DROP DATABASE")
        ):
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        return await self._inner.execute(query, *args, **kwargs)

    async def close(self) -> None:
        if self._cancel_on == "close":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        await self._inner.close()


class _CreateFailingConnection:
    """Delegating connection that rejects its first ``failures`` CREATE DATABASE
    statements with PostgreSQL's object-in-use (55006) error."""

    def __init__(self, inner: asyncpg.Connection, *, failures: int) -> None:
        self._inner = inner
        self._remaining = failures
        self.statements: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.statements.append(query)
        if query.lstrip().upper().startswith("CREATE DATABASE") and self._remaining > 0:
            self._remaining -= 1
            raise asyncpg.exceptions.ObjectInUseError(
                "source database is being accessed by other users"
            )
        return await self._inner.execute(query, *args, **kwargs)


class _DropFailingConnection:
    """Delegating connection that fails DROP and optionally seal restoration."""

    def __init__(
        self,
        inner: asyncpg.Connection,
        *,
        error: Exception,
        restore_error: Exception | None = None,
        on_drop_failure: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._error = error
        self._restore_error = restore_error
        self._on_drop_failure = on_drop_failure
        self._failed = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if not self._failed and normalized.startswith("DROP DATABASE"):
            self._failed = True
            if self._on_drop_failure is not None:
                self._on_drop_failure()
            raise self._error
        if (
            self._restore_error is not None
            and normalized.startswith("ALTER DATABASE")
            and "IS_TEMPLATE = TRUE" in normalized
        ):
            raise self._restore_error
        return await self._inner.execute(query, *args, **kwargs)


def _install_failing_clone_connection(
    monkeypatch: pytest.MonkeyPatch, *, failures: int
) -> list[_CreateFailingConnection]:
    created: list[_CreateFailingConnection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        wrapper = _CreateFailingConnection(inner, failures=failures)
        created.append(wrapper)
        return wrapper

    monkeypatch.setattr(asyncpg, "connect", _connect)
    return created


def _create_database_attempts(connections: list[_CreateFailingConnection]) -> int:
    return sum(
        1
        for connection in connections
        for statement in connection.statements
        if statement.lstrip().upper().startswith("CREATE DATABASE")
    )


# ── Disposable cluster for cluster-level role changes ────────────────────


@pytest.fixture(scope="module")
def role_container() -> Iterator[Any]:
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
def role_admin_dsn(role_container: Any) -> str:
    return str(role_container.get_connection_url()).replace(
        "postgresql+psycopg2://", "postgresql://"
    )
