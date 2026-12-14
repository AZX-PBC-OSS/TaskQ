"""Tests for migrate.apply_pending_locked connection hook points.

Verifies connection-source exclusivity (``conn``, ``conn_factory``, and
``dsn`` with or without ``pg_provider``), that caller-owned connections and
providers are left open, and that owned teardown is bounded, LIFO and
cancellation-safe. Uses fake connections and a fake credential provider, so
no real Postgres is required.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
from asyncpg.serverversion import split_server_version_string

from taskq.auth import PgCredential
from taskq.exceptions import UnsupportedPostgresVersionError
from taskq.migrate import Migration, MigrationStartCallbackError, apply_pending_locked
from tests._advisory_fake import AdvisoryLockState


class _FakeConn:
    """Fake asyncpg.Connection tracking execute / close calls."""

    def __init__(self, events: list[str] | None = None) -> None:
        self.events = events if events is not None else []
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
        self.events.append("conn-close")


def _make_conn_factory(fake: _FakeConn) -> object:
    async def factory() -> asyncpg.Connection:
        return fake  # type: ignore[return-value]

    return factory


class _FakePgProvider:
    """Credential provider double recording the credential it issues and its close."""

    def __init__(
        self,
        events: list[str] | None = None,
        *,
        credential_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self.events = events if events is not None else []
        self.credential = PgCredential(username="taskq_app", password="s3cret")
        self.credential_fetches = 0
        self.closed = False
        self._credential_error = credential_error
        self._close_error = close_error

    async def get_pg_credential(self) -> PgCredential:
        self.credential_fetches += 1
        if self._credential_error is not None:
            raise self._credential_error
        return self.credential

    async def aclose(self) -> None:
        self.closed = True
        self.events.append("provider-close")
        if self._close_error is not None:
            raise self._close_error


class _HungCredentialProvider(_FakePgProvider):
    """Provider whose credential fetch never answers (a black-holed token endpoint)."""

    def __init__(self, events: list[str] | None = None) -> None:
        super().__init__(events)
        self.fetch_entered = asyncio.Event()

    async def get_pg_credential(self) -> PgCredential:
        self.credential_fetches += 1
        self.fetch_entered.set()
        await asyncio.Event().wait()
        return self.credential


class _UnsupportedServerConn(_FakeConn):
    """Connection reporting a server below TaskQ's PostgreSQL floor."""

    def get_server_version(self) -> object:
        return split_server_version_string("15.0")


class _ContendedConn(_FakeConn):
    """Connection that never wins the migration advisory lock."""

    async def fetchval(self, sql: str, *args: object) -> bool:
        if "pg_try_advisory_lock" in sql:
            return False
        return await super().fetchval(sql, *args)


class _HangCloseConn(_FakeConn):
    """Connection whose close() wedges until terminate(), like a dead server."""

    def __init__(self, events: list[str] | None = None) -> None:
        super().__init__(events)
        self.terminated = False
        self._release = asyncio.Event()

    async def close(self) -> None:
        await self._release.wait()
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self._release.set()


class _GatedCloseConn(_FakeConn):
    """Connection whose close() waits for the test, so a cancel can land mid-close."""

    def __init__(self, events: list[str] | None = None) -> None:
        super().__init__(events)
        self.close_entered = asyncio.Event()
        self.allow_close = asyncio.Event()

    async def close(self) -> None:
        self.close_entered.set()
        await self.allow_close.wait()
        await super().close()


class _GatedCloseProvider(_FakePgProvider):
    """Provider whose release waits for the test, like a stalled lease revocation."""

    def __init__(self, events: list[str] | None = None) -> None:
        super().__init__(events)
        self.close_entered = asyncio.Event()
        self.allow_close = asyncio.Event()

    async def aclose(self) -> None:
        self.close_entered.set()
        await self.allow_close.wait()
        await super().aclose()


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


# ── pg_provider: validation before ownership transfers ─────────────────


@pytest.mark.parametrize(
    "flag",
    [
        pytest.param(1, id="int"),
        pytest.param("yes", id="str"),
        pytest.param(None, id="none"),
    ],
)
async def test_close_pg_provider_must_be_a_bool(flag: object) -> None:
    """A truthy non-bool must never silently transfer a provider's teardown."""
    provider = _FakePgProvider()
    with pytest.raises(TypeError, match="close_pg_provider"):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=flag,  # type: ignore[arg-type]  # Why: refused non-bool inputs under test.
        )
    assert not provider.closed, "a rejected call leaves the caller's provider open"


async def test_close_pg_provider_requires_a_pg_provider() -> None:
    """An opt-in with nothing behind it is a misconfiguration, not a no-op."""
    with pytest.raises(ValueError, match=r"close_pg_provider=True' requires 'pg_provider"):
        await apply_pending_locked("postgresql://fake/fake", schema="taskq", close_pg_provider=True)


async def test_pg_provider_requires_a_dsn() -> None:
    """The provider authenticates a DSN connection; it is not a connection source itself."""
    provider = _FakePgProvider()
    with pytest.raises(ValueError, match=r"pg_provider' requires 'dsn"):
        await apply_pending_locked(schema="taskq", pg_provider=provider, close_pg_provider=True)
    assert not provider.closed


async def test_pg_provider_is_mutually_exclusive_with_conn() -> None:
    provider = _FakePgProvider()
    conn = _FakeConn()
    with pytest.raises(ValueError, match=r"pg_provider' is mutually exclusive"):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
            conn=conn,  # type: ignore[arg-type]  # Why: duck-typed fake connection.
        )
    assert not provider.closed


async def test_pg_provider_is_mutually_exclusive_with_conn_factory() -> None:
    provider = _FakePgProvider()
    conn = _FakeConn()
    with pytest.raises(ValueError, match=r"pg_provider' is mutually exclusive"):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
            conn_factory=_make_conn_factory(conn),
        )
    assert not provider.closed


@pytest.mark.parametrize(
    "with_provider",
    [pytest.param(False, id="static-dsn"), pytest.param(True, id="provider")],
)
async def test_direct_tls_misconfiguration_is_a_value_error_not_a_system_exit(
    with_provider: bool,
) -> None:
    """Both DSN sources refuse an unusable direct-TLS configuration before any
    credential is fetched or socket opened, as a ValueError rather than the
    SystemExit a failure inside the try would produce."""
    provider = _FakePgProvider() if with_provider else None
    connect = AsyncMock()
    with (
        patch("asyncpg.connect", new=connect),
        pytest.raises(ValueError, match="sslmode"),
    ):
        if provider is not None:
            await apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                direct_tls=True,
                pg_provider=provider,
                close_pg_provider=True,
            )
        else:
            await apply_pending_locked("postgresql://fake/fake", schema="taskq", direct_tls=True)
    connect.assert_not_awaited()
    if provider is not None:
        assert provider.credential_fetches == 0
        assert not provider.closed, "a rejected call leaves the caller's provider open"


# ── pg_provider: connection construction ──────────────────────────────


async def test_pg_provider_connection_is_built_through_the_dedicated_factory() -> None:
    """The provider source dials through make_dedicated_conn_factory: the issued
    credential becomes the connection's user and password, the connect budget is
    forwarded, and a bare DSN is upgraded to sslmode=require. Teardown is LIFO:
    the connection drains, then the provider releases the credential it issued.
    """
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _FakePgProvider(events)
    connect = AsyncMock(return_value=conn)
    with (
        patch("asyncpg.connect", new=connect),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        await apply_pending_locked(
            "postgresql://db.invalid/taskq",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
            connect_timeout=7.5,
        )

    assert connect.await_args is not None
    kwargs = connect.await_args.kwargs
    assert kwargs["dsn"] == "postgresql://db.invalid/taskq?sslmode=require"
    assert kwargs["user"] == "taskq_app"
    assert kwargs["timeout"] == 7.5
    assert await kwargs["password"]() == "s3cret"
    assert events == ["conn-close", "provider-close"]


async def test_pg_provider_path_forwards_direct_tls() -> None:
    conn = _FakeConn()
    provider = _FakePgProvider()
    connect = AsyncMock(return_value=conn)
    with (
        patch("asyncpg.connect", new=connect),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        await apply_pending_locked(
            "postgresql://db.invalid/taskq?sslmode=require",
            schema="taskq",
            pg_provider=provider,
            direct_tls=True,
        )

    assert connect.await_args is not None
    assert connect.await_args.kwargs["direct_tls"] is True
    assert not provider.closed, "the default ownership keeps the caller's provider open"


# ── pg_provider: teardown ─────────────────────────────────────────────


@pytest.mark.parametrize(
    "failing",
    [pytest.param(False, id="success"), pytest.param(True, id="credential-failure")],
)
async def test_caller_owned_provider_stays_open_by_default(failing: bool) -> None:
    """Without the opt-in the provider is the caller's, on success and on failure."""
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _FakePgProvider(
        events, credential_error=RuntimeError("token endpoint down") if failing else None
    )
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        if failing:
            with pytest.raises(SystemExit, match="migration failed"):
                await apply_pending_locked(
                    "postgresql://fake/fake", schema="taskq", pg_provider=provider
                )
        else:
            await apply_pending_locked(
                "postgresql://fake/fake", schema="taskq", pg_provider=provider
            )

    assert not provider.closed
    assert events == ([] if failing else ["conn-close"])


async def test_opted_in_provider_closes_after_a_failed_connect() -> None:
    """A driver failure after credential issuance still releases the provider."""
    events: list[str] = []
    provider = _FakePgProvider(events)
    connect = AsyncMock(side_effect=OSError("connection refused"))
    with (
        patch("asyncpg.connect", new=connect),
        pytest.raises(SystemExit, match="migration failed"),
    ):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
        )
    connect.assert_awaited_once()
    assert provider.credential_fetches == 1
    assert events == ["provider-close"]


@pytest.mark.parametrize(
    "stalled_stage",
    [pytest.param("credential", id="credential-fetch"), pytest.param("handshake", id="handshake")],
)
async def test_connect_budget_covers_credential_fetch_and_handshake(
    stalled_stage: str,
) -> None:
    """The outer budget covers both stages and still releases the provider."""
    events: list[str] = []
    provider = (
        _HungCredentialProvider(events)
        if stalled_stage == "credential"
        else _FakePgProvider(events)
    )
    if stalled_stage == "credential":
        connect = AsyncMock()
    else:

        async def _stalled_connect(*_args: object, **_kwargs: object) -> asyncpg.Connection:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        connect = AsyncMock(side_effect=_stalled_connect)
    with (
        patch("asyncpg.connect", new=connect),
        pytest.raises(SystemExit, match="TASKQ_PG_CONNECT_TIMEOUT"),
    ):
        async with asyncio.timeout(1.0):
            await apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                pg_provider=provider,
                close_pg_provider=True,
                connect_timeout=0.05,
            )
    if stalled_stage == "credential":
        connect.assert_not_awaited()
    else:
        connect.assert_awaited_once()
    assert provider.credential_fetches == 1
    assert events == ["provider-close"]


async def test_opted_in_provider_closes_on_lock_contention() -> None:
    events: list[str] = []
    conn = _ContendedConn(events)
    provider = _FakePgProvider(events)
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        pytest.raises(SystemExit, match="could not acquire the migration advisory lock"),
    ):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
            lock_timeout=0.05,
        )
    assert events == ["conn-close", "provider-close"]


async def test_opted_in_provider_closes_on_unsupported_server_version() -> None:
    """The version refusal keeps its typed form and still tears the provider down."""
    events: list[str] = []
    conn = _UnsupportedServerConn(events)
    provider = _FakePgProvider(events)
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        pytest.raises(UnsupportedPostgresVersionError),
    ):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
        )
    assert events == ["conn-close", "provider-close"]


async def test_opted_in_provider_closes_when_the_start_callback_raises() -> None:
    """The callback refusal keeps its typed form and still tears the provider down."""
    migration = Migration(
        version="90.71.00_01",
        phase="pre",
        description="provider_close_on_callback_failure",
        filename="90.71.00_01_pre_provider_close_on_callback_failure.sql",
        sql_template="SELECT 'never runs';",
    )
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _FakePgProvider(events)

    def _refuse(_migration: Migration) -> None:
        raise RuntimeError("progress sink is closed")

    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.discover", return_value=[migration]),
        pytest.raises(MigrationStartCallbackError),
    ):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
            on_migration_start=_refuse,
        )
    assert events == ["conn-close", "provider-close"]


async def test_opted_in_provider_closes_on_migration_validation_failure() -> None:
    """Ownership has transferred when later migration validation refuses the run."""
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _FakePgProvider(events)
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        pytest.raises(SystemExit, match="invalid schema identifier"),
    ):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="bad;schema",
            pg_provider=provider,
            close_pg_provider=True,
        )

    assert provider.credential_fetches == 1
    assert events == ["conn-close", "provider-close"]


async def test_opted_in_provider_closes_on_cancellation() -> None:
    """A cancelled migration still tears down both owned resources before it propagates."""
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _FakePgProvider(events)
    entered = asyncio.Event()

    async def _stalled_apply(*_args: object, **_kwargs: object) -> list[Migration]:
        entered.set()
        await asyncio.Event().wait()
        return []

    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=_stalled_apply),
    ):
        task = asyncio.create_task(
            apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                pg_provider=provider,
                close_pg_provider=True,
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)

    assert events == ["conn-close", "provider-close"]


async def test_opted_in_provider_closes_on_cancellation_during_credential_fetch() -> None:
    """Cancellation while awaiting credential fetch (before any connection opens)
    still closes the opted-in provider cleanly and propagates CancelledError."""
    events: list[str] = []
    provider = _HungCredentialProvider(events)
    connect = AsyncMock()

    with patch("asyncpg.connect", new=connect):
        task = asyncio.create_task(
            apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                pg_provider=provider,
                close_pg_provider=True,
            )
        )
        await asyncio.wait_for(provider.fetch_entered.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)

    connect.assert_not_awaited()
    assert provider.credential_fetches == 1
    assert provider.closed
    assert events == ["provider-close"]


async def test_hung_connection_close_still_reaches_the_provider_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dead server must not strand the provider: the bounded close terminates the
    connection and the nested finally still releases the credential source."""
    events: list[str] = []
    conn = _HangCloseConn(events)
    provider = _FakePgProvider(events)
    monkeypatch.setattr("taskq.migrate.CLOSE_TIMEOUT_SECS", 0.05)
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
        )
    assert conn.terminated is True
    assert events == ["provider-close"]


async def test_a_failing_provider_close_does_not_mask_the_migration_outcome() -> None:
    """A provider that fails to release is logged, not turned into a failed migration."""
    provider = _FakePgProvider(close_error=RuntimeError("lease release failed"))
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=_FakeConn())),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        applied = await apply_pending_locked(
            "postgresql://fake/fake",
            schema="taskq",
            pg_provider=provider,
            close_pg_provider=True,
        )
    assert applied == []
    assert provider.closed


async def test_hung_provider_close_is_bounded_and_does_not_mask_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stalled lease release is attempted and bounded without failing the apply."""
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _GatedCloseProvider(events)
    monkeypatch.setattr("taskq.migrate.CLOSE_TIMEOUT_SECS", 0.05)
    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=AsyncMock(return_value=[])),
    ):
        async with asyncio.timeout(1.0):
            applied = await apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                pg_provider=provider,
                close_pg_provider=True,
            )

    assert applied == []
    assert provider.close_entered.is_set()
    assert not provider.closed
    assert events == ["conn-close"]


async def test_double_cancellation_finishes_both_bounded_closes_before_reraising() -> None:
    """A second cancellation during the shielded connection close must not skip
    either close: both finish, then the cancellation propagates."""
    events: list[str] = []
    conn = _GatedCloseConn(events)
    provider = _FakePgProvider(events)
    entered = asyncio.Event()

    async def _stalled_apply(*_args: object, **_kwargs: object) -> list[Migration]:
        entered.set()
        await asyncio.Event().wait()
        return []

    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=_stalled_apply),
    ):
        task = asyncio.create_task(
            apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                pg_provider=provider,
                close_pg_provider=True,
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        task.cancel()
        await asyncio.wait_for(conn.close_entered.wait(), timeout=5.0)
        task.cancel()
        await asyncio.sleep(0)
        conn.allow_close.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)

    assert events == ["conn-close", "provider-close"]


async def test_cancellation_during_provider_close_finishes_release_before_reraising() -> None:
    """A second cancellation during provider release cannot abandon that release."""
    events: list[str] = []
    conn = _FakeConn(events)
    provider = _GatedCloseProvider(events)
    entered = asyncio.Event()

    async def _stalled_apply(*_args: object, **_kwargs: object) -> list[Migration]:
        entered.set()
        await asyncio.Event().wait()
        return []

    with (
        patch("asyncpg.connect", new=AsyncMock(return_value=conn)),
        patch("taskq.migrate.apply_pending", new=_stalled_apply),
    ):
        task = asyncio.create_task(
            apply_pending_locked(
                "postgresql://fake/fake",
                schema="taskq",
                pg_provider=provider,
                close_pg_provider=True,
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        task.cancel()
        await asyncio.wait_for(provider.close_entered.wait(), timeout=5.0)
        task.cancel()
        await asyncio.sleep(0)
        provider.allow_close.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)

    assert provider.closed
    assert events == ["conn-close", "provider-close"]
