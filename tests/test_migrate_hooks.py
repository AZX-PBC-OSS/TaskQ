"""Tests for migrate.apply_pending_locked connection hook points.

Verifies that ``conn``, ``conn_factory``, and ``dsn`` are mutually
exclusive and that caller-owned connections are not closed. Uses a fake
connection - no real Postgres required.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
from asyncpg.serverversion import split_server_version_string

from taskq.migrate import Migration, MigrationStartCallbackError, apply_pending_locked
from tests._advisory_fake import AdvisoryLockState


class _FakeConn:
    """Fake asyncpg.Connection tracking execute / close calls."""

    def __init__(self) -> None:
        self.closed = False
        self.executed: list[tuple[str, tuple[object, ...]]] = []
        self._advisory = AdvisoryLockState()

    def get_server_version(self) -> object:
        return split_server_version_string("18.6")

    def is_closed(self) -> bool:
        return self.closed

    def is_in_transaction(self) -> bool:
        return False

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append((sql, args))
        return "OK"

    async def fetch(self, sql: str, *args: object) -> list[object]:
        return []

    async def fetchval(self, sql: str, *args: object) -> bool:
        self.executed.append((sql, args))
        verdict = self._advisory.handle_fetchval(sql)
        if verdict is not None:
            return verdict
        if "information_schema.tables" in sql:
            return False
        raise AssertionError(f"unexpected SQL in fetchval: {sql!r}")

    def transaction(self) -> contextlib.AbstractAsyncContextManager[None]:
        @contextlib.asynccontextmanager
        async def _txn() -> AsyncGenerator[None]:
            yield None

        return _txn()

    async def close(self) -> None:
        self.closed = True


def _make_conn_factory(fake: _FakeConn) -> object:
    async def factory() -> asyncpg.Connection:
        return fake  # type: ignore[return-value]

    return factory


# ── Mutual exclusivity ─────────────────────────────────────────────────


async def test_conn_and_conn_factory_mutually_exclusive() -> None:
    """Providing both conn and conn_factory is a ValueError."""
    conn = _FakeConn()
    with pytest.raises(ValueError, match=r"conn.*conn_factory"):
        await apply_pending_locked(
            schema="taskq",
            conn=conn,  # type: ignore[arg-type]
            conn_factory=_make_conn_factory(conn),
        )


async def test_no_connection_source_raises() -> None:
    """Providing no connection source is a ValueError."""
    with pytest.raises(ValueError, match=r"dsn.*conn.*conn_factory"):
        await apply_pending_locked(schema="taskq")


async def test_dsn_and_conn_mutually_exclusive() -> None:
    """Providing both dsn and conn is a ValueError - the dsn must not be
    silently ignored in favour of the caller-owned conn."""
    conn = _FakeConn()
    with pytest.raises(ValueError, match=r"dsn.*conn"):
        await apply_pending_locked(
            dsn="postgresql://fake/fake",
            schema="taskq",
            conn=conn,  # type: ignore[arg-type]
        )


async def test_dsn_and_conn_factory_mutually_exclusive() -> None:
    """Providing both dsn and conn_factory is a ValueError."""
    conn = _FakeConn()
    with pytest.raises(ValueError, match=r"dsn.*conn"):
        await apply_pending_locked(
            dsn="postgresql://fake/fake",
            schema="taskq",
            conn_factory=_make_conn_factory(conn),
        )


# ── Caller-owned conn not closed ───────────────────────────────────────


async def test_caller_owned_conn_not_closed() -> None:
    """A pre-constructed conn is not closed by apply_pending_locked."""
    conn = _FakeConn()
    # Patch apply_pending to avoid real migration logic
    with patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])):
        await apply_pending_locked(schema="taskq", conn=conn)  # type: ignore[arg-type]

    # Advisory lock was acquired and released
    lock_sqls = [sql for sql, _ in conn.executed if "pg_try_advisory_lock" in sql]
    unlock_sqls = [sql for sql, _ in conn.executed if "pg_advisory_unlock" in sql]
    assert len(lock_sqls) == 1
    assert len(unlock_sqls) >= 1
    assert conn._advisory.holds == 0
    # not closed (caller-owned)
    assert not conn.closed


# ── Factory conn closed ────────────────────────────────────────────────


async def test_factory_conn_closed_on_completion() -> None:
    """A factory-produced conn IS closed by apply_pending_locked."""
    conn = _FakeConn()
    with patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])):
        await apply_pending_locked(
            schema="taskq",
            conn_factory=_make_conn_factory(conn),
        )

    assert conn.closed


# ── DSN conn closed ────────────────────────────────────────────────────


async def test_dsn_conn_closed_on_completion() -> None:
    """A DSN-built conn IS closed by apply_pending_locked."""
    conn = _FakeConn()
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        await apply_pending_locked(dsn="postgresql://fake/fake", schema="taskq")

    assert conn.closed


async def test_dsn_conn_forwards_direct_tls() -> None:
    """Migrate-on-start's own DSN connection uses the requested direct-TLS mode."""
    conn = _FakeConn()
    connect = AsyncMock(return_value=conn)
    with (
        patch("asyncpg.connect", new=connect),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        await apply_pending_locked(
            dsn="postgresql://fake/fake?sslmode=require", schema="taskq", direct_tls=True
        )

    assert connect.await_args is not None
    assert connect.await_args.kwargs["direct_tls"] is True
    assert conn.closed


# ── Advisory lock always released ──────────────────────────────────────


async def test_advisory_lock_released_on_failure() -> None:
    """The advisory lock is released even when apply_pending raises."""
    conn = _FakeConn()
    with (
        patch("taskq.migrate.apply_pending", new=AsyncMock(side_effect=RuntimeError("boom"))),
        pytest.raises(SystemExit, match="migration failed"),
    ):
        await apply_pending_locked(
            schema="taskq",
            conn_factory=_make_conn_factory(conn),
        )

    unlock_sqls = [sql for sql, _ in conn.executed if "pg_advisory_unlock" in sql]
    assert len(unlock_sqls) >= 1
    assert conn._advisory.holds == 0
    # Factory conn still closed despite failure
    assert conn.closed


# ── conn_factory failure → SystemExit ──────────────────────────────────


async def test_conn_factory_error_raises_system_exit() -> None:
    """A conn_factory that raises surfaces as SystemExit - the documented
    abort-startup path (migration failures must abort the process, not be
    swallowed). No advisory unlock is attempted: no conn was ever produced."""

    async def _boom_factory() -> asyncpg.Connection:
        raise RuntimeError("factory boom")

    with pytest.raises(SystemExit, match="migration failed"):
        await apply_pending_locked(schema="taskq", conn_factory=_boom_factory)


# ── on_migration_start forwarding and typed escape ─────────────────────


async def test_apply_pending_locked_forwards_on_migration_start_and_keeps_failure_typed() -> None:
    """The startup wrapper forwards ``on_migration_start`` to ``apply_pending``
    and lets a callback failure escape as ``MigrationStartCallbackError`` rather
    than the ``SystemExit`` "migration failed" report, which would claim the
    migration's SQL failed. The owned connection still closes and the advisory
    lock is still released."""
    migration = Migration(
        version="90.70.00_01",
        phase="pre",
        description="start_signal_forwarded",
        filename="90.70.00_01_pre_start_signal_forwarded.sql",
        sql_template="SELECT 'forwarded_marker';",
    )
    conn = _FakeConn()
    seen: list[Migration] = []
    sink_closed = RuntimeError("progress sink is closed")
    diagnose = AsyncMock()

    def _refuse(m: Migration) -> None:
        seen.append(m)
        raise sink_closed

    with (
        patch("taskq.migrate.discover", return_value=[migration]),
        patch("taskq.migrate.diagnose_apply_failure", new=diagnose),
        pytest.raises(MigrationStartCallbackError) as exc_info,
    ):
        await apply_pending_locked(
            schema="taskq",
            conn_factory=_make_conn_factory(conn),  # type: ignore[arg-type]
            on_migration_start=_refuse,
        )

    assert seen == [migration]
    assert exc_info.value.migration is migration
    assert exc_info.value.__cause__ is sink_closed
    diagnose.assert_not_awaited()
    assert not any("forwarded_marker" in sql for sql, _ in conn.executed), (
        "the callback ran before the migration's SQL, so it must not have executed"
    )
    assert conn._advisory.holds == 0, "the advisory lock is released on the callback failure path"
    assert conn.closed, "the owned connection is closed on the callback failure path"
