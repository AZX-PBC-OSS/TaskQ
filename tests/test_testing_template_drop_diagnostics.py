"""Blocked ``DROP DATABASE`` diagnostics against a real PostgreSQL cluster.

A drop that fails because a session still holds the database reports one
bounded ``pg_stat_activity`` snapshot beside the drop error, never replacing
that error when the snapshot itself cannot complete. These pins hold both drop
paths to that contract: the emitted fields, the row and wait bounds, the
sanitised names, and the sessions every attempt must close.

The lifecycle runs on the shared ``templates`` harness; the hostile-role case
needs the disposable role container because it creates a cluster role.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import pytest
import structlog

from taskq.testing.template import drop_scratch_db
from tests._template_db_fixtures import (
    _ROLE_PASSWORD,
    _CancellingConnection,
    _create_database,
    _drop_quietly,
    _drop_template,
    _DropFailingConnection,
    _execute,
    _fetchval,
    _scratch_name,
    _session_count,
    _template_prefix,
    _template_state,
    _TemplateHarness,
)

pytestmark = pytest.mark.integration

_BLOCKED_APPLICATION_NAME = "tq-drop-holder"

#: A role name carrying an ANSI escape and a newline: both are legal in a quoted
#: PostgreSQL identifier and both would forge a log line unsanitized. A role
#: name is the vector that matters: PostgreSQL escapes control characters when
#: it stores ``application_name``, so only ``usename`` reaches the sanitiser raw.
_HOSTILE_ROLE = "tq_holder\x1b[31m\nforged"

_LOCK_WAIT_TIMEOUT_SECS = 10.0
_LOCK_WAIT_POLL_INTERVAL_SECS = 0.05

_DIAGNOSTIC_SESSION_FIELDS = frozenset(
    {
        "pid",
        "usename",
        "application_name",
        "state",
        "wait_event_type",
        "wait_event",
        "backend_type",
        "xact_start",
        "state_change",
        "blocking_pids",
    }
)


_BLOCKED_DROP_CASES = [
    pytest.param("in-use", "in_use", id="object-in-use"),
    pytest.param("statement-timeout", "timeout", id="statement-timeout"),
    pytest.param("command-timeout", "timeout", id="command-timeout"),
]


def _drop_error(failure: str) -> Exception:
    """The failure a ``DROP DATABASE`` of a held-open database raises.

    ``statement-timeout`` is the server giving up on the drop statement and
    ``command-timeout`` is asyncpg's own local bound on it: both mean the drop
    ran out of time and must report the same reason.
    """
    if failure == "in-use":
        return asyncpg.exceptions.ObjectInUseError(
            "source database is being accessed by other users"
        )
    if failure == "statement-timeout":
        return asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")
    return TimeoutError("the database drop exceeded its command timeout")


def _install_blocked_drop(
    monkeypatch: pytest.MonkeyPatch,
    *,
    error: Exception,
    on_drop_failure: Callable[[], None] | None = None,
) -> list[asyncpg.Connection]:
    """Make the first ``DROP DATABASE`` fail with *error*, recording connections."""
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _DropFailingConnection(inner, error=error, on_drop_failure=on_drop_failure)

    monkeypatch.setattr(asyncpg, "connect", _connect)
    return connections


async def _drop_database(admin_dsn: str, db_name: str, *, operation: str) -> None:
    if operation == "scratch":
        await drop_scratch_db(admin_dsn, db_name)
    else:
        await _drop_template(admin_dsn, db_name)


async def _create_drop_target(
    admin_dsn: str, templates: _TemplateHarness, *, operation: str, label: str
) -> str:
    """Create a database the blocked-drop tests can drop, registered for teardown.

    A template target is marked as a template but left connectable: a sealed
    template refuses every connection, so the marked-but-connectable shape of a
    crashed build is the one a session can actually hold open.
    """
    if operation == "scratch":
        db_name = _scratch_name(label)
        templates.scratch.append(db_name)
    else:
        db_name = f"{_template_prefix()}{label}"
        templates.templates.append(db_name)
    await _create_database(admin_dsn, db_name)
    if operation == "template":
        await _execute(admin_dsn, f'ALTER DATABASE "{db_name}" WITH IS_TEMPLATE = true')
    return db_name


@contextlib.asynccontextmanager
async def _blocking_session(
    admin_dsn: str, db_name: str, *, application_name: str
) -> AsyncGenerator[asyncpg.Connection]:
    """A session holding an open transaction on *db_name*."""
    conn = await asyncpg.connect(
        admin_dsn, database=db_name, server_settings={"application_name": application_name}
    )
    try:
        transaction = conn.transaction()
        await transaction.start()
        yield conn
    finally:
        await conn.close()


class _UnsealFailingConnection:
    """Delegating connection whose template unseal statement is cancelled."""

    def __init__(self, inner: asyncpg.Connection, *, error: Exception) -> None:
        self._inner = inner
        self._error = error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if normalized.startswith("ALTER DATABASE") and "IS_TEMPLATE = FALSE" in normalized:
            raise self._error
        return await self._inner.execute(query, *args, **kwargs)


class _ReadFailingConnection:
    """Delegating connection whose ``pg_stat_activity`` read is refused."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        raise asyncpg.exceptions.InsufficientPrivilegeError(
            "permission denied for table pg_stat_activity"
        )


class _FetchCancellingConnection:
    """Delegating connection whose ``pg_stat_activity`` read cancels its caller."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)


class _HangingReadConnection:
    """Delegating connection whose catalog read and optionally close never finish."""

    def __init__(self, inner: Any, *, hang_close: bool = False) -> None:
        self._inner = inner
        self._hang_close = hang_close

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        await asyncio.Future()

    async def close(self) -> None:
        if self._hang_close:
            await asyncio.Future()
        await self._inner.close()


class _CloseFailingConnection:
    """Delegating connection whose graceful close fails with sensitive text."""

    def __init__(self, inner: Any, *, error: Exception) -> None:
        self._inner = inner
        self._error = error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def close(self) -> None:
        raise self._error


class _SnapshotStubConnection:
    """Delegating connection whose ``pg_stat_activity`` read returns crafted rows.

    ``pg_stat_activity`` caps ``usename`` and ``application_name`` at 63 bytes,
    so the snapshot's emitted-field bound is proven on rows no real cluster can
    store.
    """

    def __init__(self, inner: Any, rows: list[dict[str, Any]]) -> None:
        self._inner = inner
        self._rows = rows

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        if "pg_stat_activity" not in query:
            return await self._inner.fetch(query, *args, **kwargs)
        return self._rows


async def _wait_until_lock_wait(admin_dsn: str, backend_pid: int) -> None:
    """Wait, bounded, until *backend_pid* is parked on a lock."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _LOCK_WAIT_TIMEOUT_SECS
    while loop.time() < deadline:
        wait_event_type = await _fetchval(
            admin_dsn,
            "SELECT wait_event_type FROM pg_catalog.pg_stat_activity WHERE pid = $1",
            backend_pid,
        )
        if wait_event_type == "Lock":
            return
        await asyncio.sleep(_LOCK_WAIT_POLL_INTERVAL_SECS)
    raise AssertionError(f"backend {backend_pid} never parked on a lock")


@pytest.mark.parametrize("operation", ["scratch", "template"])
@pytest.mark.parametrize(("drop_failure", "reason"), _BLOCKED_DROP_CASES)
async def test_blocked_drop_reports_the_sessions_holding_the_database(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    operation: str,
    drop_failure: str,
    reason: str,
) -> None:
    """Both drop paths report one bounded snapshot and re-raise the drop error.

    The snapshot is the operator's only view of who holds the database, so it
    names the real session and its state while never carrying the SQL text or
    the client address ``pg_stat_activity`` also holds.
    """
    sentinel = f"sentinel_pii_marker_{operation}_{drop_failure.replace('-', '_')}"
    application_name = f"{_BLOCKED_APPLICATION_NAME}-{operation}-{drop_failure}"
    db_name = await _create_drop_target(
        pg_dsn, templates, operation=operation, label=f"blocked_{drop_failure.replace('-', '_')}"
    )

    async with _blocking_session(pg_dsn, db_name, application_name=application_name) as holder:
        holder_pid = int(await holder.fetchval("SELECT pg_backend_pid()"))
        client_address = await holder.fetchval("SELECT inet_client_addr()")
        assert client_address is not None, "the network holder must have a client address"
        usename = str(await holder.fetchval("SELECT current_user"))
        # Why last: pg_stat_activity.query holds the most recent statement, so
        # the sentinel must be what this session last ran.
        await holder.execute(f"SELECT '{sentinel}'")
        visible_query = await _fetchval(
            pg_dsn,
            "SELECT query FROM pg_catalog.pg_stat_activity WHERE pid = $1",
            holder_pid,
        )
        assert sentinel in str(visible_query), (
            "positive control: the holder's SQL text is visible and must stay out of the event"
        )

        drop_error = _drop_error(drop_failure)
        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=drop_error)
            with pytest.raises(type(drop_error)) as excinfo:
                await _drop_database(pg_dsn, db_name, operation=operation)

    assert excinfo.value is drop_error, "a blocked drop must re-raise its own error"

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1, "one blocked drop reports exactly one diagnostic"
    event = reported[0]
    assert set(event) == {
        "event",
        "log_level",
        "operation",
        "reason",
        "database",
        "host",
        "sessions",
        "session_count",
        "session_limit",
    }, "the event must carry only its structured contract and capture metadata"
    assert event["operation"] == operation
    assert event["reason"] == reason
    assert event["database"] == db_name
    assert event["host"] == urlsplit(pg_dsn).hostname
    assert event["session_limit"] == 20
    assert event["session_count"] == 1, "the blocking session is the database's only session"

    sessions = event["sessions"]
    assert len(sessions) == 1
    session = sessions[0]
    assert set(session) == _DIAGNOSTIC_SESSION_FIELDS, (
        "the snapshot must carry no query text, query id, or client address field"
    )
    assert session["pid"] == holder_pid
    assert session["usename"] == usename
    assert session["application_name"] == application_name
    assert session["state"] == "idle in transaction"
    assert session["wait_event_type"] == "Client"
    assert session["wait_event"] == "ClientRead"
    assert session["backend_type"] == "client backend"
    assert datetime.fromisoformat(session["xact_start"]).tzinfo is not None, (
        "timestamps must be ISO-8601 with their zone"
    )
    assert datetime.fromisoformat(session["state_change"]).tzinfo is not None
    assert session["blocking_pids"] == []
    assert sentinel not in repr(structlog_capture), (
        "the holder's SQL text must never reach a log record"
    )
    assert str(client_address) not in repr(sessions), (
        "the holder's client address must never reach the session payload"
    )


async def test_blocked_drop_reports_a_real_lock_wait_and_its_blocking_pid(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A waiting session's wait event and blocking pid reach the snapshot."""
    db_name = await _create_drop_target(pg_dsn, templates, operation="scratch", label="lock_wait")
    holder = await asyncpg.connect(
        pg_dsn, database=db_name, server_settings={"application_name": "tq-lock-holder"}
    )
    waiter: asyncpg.Connection | None = None
    blocked_statement: asyncio.Task[Any] | None = None
    try:
        await holder.execute("CREATE TABLE lock_holder (id integer)")
        await holder.execute("INSERT INTO lock_holder VALUES (1)")
        holder_transaction = holder.transaction()
        await holder_transaction.start()
        await holder.execute("LOCK TABLE lock_holder IN ACCESS EXCLUSIVE MODE")
        holder_pid = int(await holder.fetchval("SELECT pg_backend_pid()"))

        waiter = await asyncpg.connect(
            pg_dsn, database=db_name, server_settings={"application_name": "tq-lock-waiter"}
        )
        waiter_pid = int(await waiter.fetchval("SELECT pg_backend_pid()"))
        blocked_statement = asyncio.create_task(waiter.execute("SELECT id FROM lock_holder"))
        await _wait_until_lock_wait(pg_dsn, waiter_pid)

        drop_error = _drop_error("in-use")
        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=drop_error)
            with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
                await drop_scratch_db(pg_dsn, db_name)
        assert excinfo.value is drop_error
    finally:
        if blocked_statement is not None:
            blocked_statement.cancel()
            with contextlib.suppress(BaseException):
                await blocked_statement
        if waiter is not None:
            await waiter.close()
        await holder.close()

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1
    sessions = reported[0]["sessions"]
    assert reported[0]["session_count"] == 2
    assert [session["application_name"] for session in sessions] == [
        "tq-lock-holder",
        "tq-lock-waiter",
    ], "the oldest transaction must be reported first"
    lock_holder, lock_waiter = sessions
    assert lock_holder["pid"] == holder_pid
    assert lock_holder["blocking_pids"] == []
    assert lock_waiter["pid"] == waiter_pid
    assert lock_waiter["wait_event_type"] == "Lock"
    assert lock_waiter["wait_event"] == "relation"
    assert lock_waiter["blocking_pids"] == [holder_pid], (
        "the blocked session must name the backend that holds its lock"
    )


async def test_blocked_drop_snapshot_limits_twenty_one_sessions_to_twenty(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The snapshot's row cap is enforced by the query, not just its metadata."""
    db_name = await _create_drop_target(
        pg_dsn, templates, operation="scratch", label="session_limit"
    )
    holders: list[asyncpg.Connection] = []
    try:
        for index in range(21):
            holder = await asyncpg.connect(
                pg_dsn,
                database=db_name,
                server_settings={"application_name": f"tq-session-cap-{index}"},
            )
            holders.append(holder)
        holder_pids = [int(await holder.fetchval("SELECT pg_backend_pid()")) for holder in holders]

        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=_drop_error("in-use"))
            with pytest.raises(asyncpg.exceptions.ObjectInUseError):
                await drop_scratch_db(pg_dsn, db_name)
    finally:
        await asyncio.gather(*(holder.close() for holder in holders))

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1
    event = reported[0]
    assert event["session_limit"] == 20
    assert event["session_count"] == 20
    assert len(event["sessions"]) == 20
    assert [session["pid"] for session in event["sessions"]] == sorted(holder_pids)[:20]


@pytest.mark.parametrize("operation", ["scratch", "template"])
async def test_non_blocking_drop_failures_open_no_diagnostic_connection(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    operation: str,
) -> None:
    """A permission failure is not a blocked drop and earns no second connection."""
    db_name = await _create_drop_target(
        pg_dsn, templates, operation=operation, label="privilege_failure"
    )
    failure = asyncpg.exceptions.InsufficientPrivilegeError("must be owner of database")
    connections = _install_blocked_drop(monkeypatch, error=failure)

    with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as excinfo:
        await _drop_database(pg_dsn, db_name, operation=operation)

    assert excinfo.value is failure
    assert len(connections) == 1, "only the drop's own connection may be opened"
    assert [
        event["event"] for event in structlog_capture if event["event"].startswith("database-drop-")
    ] == []


async def test_template_unseal_timeout_does_not_report_a_blocked_drop(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Only the DROP statement's failures trigger drop diagnostics."""
    tpl_db = await templates.ensure(schema="tq_unseal_timeout", extra_fingerprint="unseal-timeout")
    failure = asyncpg.exceptions.QueryCanceledError("canceling unseal due to statement timeout")
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _UnsealFailingConnection(inner, error=failure)

    monkeypatch.setattr(asyncpg, "connect", _connect)
    with pytest.raises(asyncpg.exceptions.QueryCanceledError) as excinfo:
        await _drop_template(pg_dsn, tpl_db)

    assert excinfo.value is failure
    assert len(connections) == 1, "an unseal failure must not open a diagnostic connection"
    assert not any(event["event"].startswith("database-drop-") for event in structlog_capture), (
        "a failure before DROP DATABASE is not a blocked drop"
    )


async def _assert_session_count(
    pg_dsn: str,
    expected: int,
    *,
    message: str = "",
    max_wait_s: float = 5.0,
) -> None:
    """Wait briefly for PostgreSQL to reap closed backends from pg_stat_activity."""
    observed = await _session_count(pg_dsn)
    if observed == expected:
        return
    try:
        async with asyncio.timeout(max_wait_s):
            while observed != expected:
                await asyncio.sleep(0.05)
                observed = await _session_count(pg_dsn)
    except TimeoutError:
        pass
    assert observed == expected, message or f"expected {expected} sessions, observed {observed}"


@pytest.mark.parametrize(
    ("diagnostic_failure", "error_type"),
    [
        pytest.param("connection-refused", "ConnectionRefusedError", id="connection-refused"),
        pytest.param("query-failed", "InsufficientPrivilegeError", id="query-failed"),
    ],
)
async def test_failed_diagnostics_keep_the_drop_error_and_the_template_seal(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    diagnostic_failure: str,
    error_type: str,
) -> None:
    """A diagnostic that fails is reported by type only and changes nothing else.

    A snapshot that cannot open its connection or reaches the catalog and is
    refused there both report the same way - and the latter must still close
    the session it did open.
    """
    params: dict[str, Any] = {"schema": "tq_diag_failed", "extra_fingerprint": "diag-failed"}
    tpl_db = await templates.ensure(**params)
    drop_error = _drop_error("in-use")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        if drop_failed and diagnostic_failure == "connection-refused":
            raise ConnectionRefusedError("the diagnostic connection was refused")
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _ReadFailingConnection(conn) if drop_failed else conn

    baseline = await _session_count(pg_dsn)
    with monkeypatch.context() as scoped:
        scoped.setattr(asyncpg, "connect", _connect)
        with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
            await _drop_template(pg_dsn, tpl_db)

    assert excinfo.value is drop_error, "a failed diagnostic must not replace the drop error"
    reported = [
        event["event"] for event in structlog_capture if event["event"].startswith("database-drop-")
    ]
    assert reported == ["database-drop-diagnostics-failed"], (
        "a failed snapshot reports itself instead of a snapshot it never read"
    )
    failure_event = next(
        event for event in structlog_capture if event["event"] == "database-drop-diagnostics-failed"
    )
    assert failure_event["operation"] == "template"
    assert failure_event["reason"] == "in_use"
    assert failure_event["database"] == tpl_db
    assert failure_event["error_type"] == error_type
    assert "connection was refused" not in repr(structlog_capture), (
        "a diagnostic's own error text must never be logged"
    )
    assert "permission denied" not in repr(structlog_capture)

    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True, "the template seal must still be restored"
    assert bool(state["datallowconn"]) is False
    assert len(opened) == (2 if diagnostic_failure == "query-failed" else 1)
    assert all(conn.is_closed() for conn in opened), (
        "the diagnostic must close the session it opened even when its read fails"
    )
    await _assert_session_count(pg_dsn, baseline)


@pytest.mark.parametrize(
    ("signal_case", "expected_signal"),
    [
        pytest.param("connect-cancelled", asyncio.CancelledError, id="connect-cancelled"),
        pytest.param("fetch-cancelled", asyncio.CancelledError, id="fetch-cancelled"),
        pytest.param("close-cancelled", asyncio.CancelledError, id="close-cancelled"),
        pytest.param("connect-keyboard-interrupt", KeyboardInterrupt, id="keyboard-interrupt"),
    ],
)
async def test_cancelled_diagnostics_propagate_signal_and_preserve_seal_and_close_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    signal_case: str,
    expected_signal: type[BaseException],
) -> None:
    """External cancellation or process interrupt during diagnostics must propagate.

    The diagnostic side channel must never swallow ``asyncio.CancelledError``
    or ``KeyboardInterrupt`` and replace it with the earlier drop error; every
    opened session must still close deterministically and the restored template
    seal must remain intact.
    """
    params: dict[str, Any] = {"schema": "tq_diag_cancel", "extra_fingerprint": "diag-cancel"}
    tpl_db = await templates.ensure(**params)
    drop_error = _drop_error("in-use")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        if drop_failed and signal_case == "connect-cancelled":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        if drop_failed and signal_case == "connect-keyboard-interrupt":
            raise KeyboardInterrupt("operator interrupted drop diagnostics")
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        if not drop_failed:
            return conn
        if signal_case == "fetch-cancelled":
            return _FetchCancellingConnection(conn)
        if signal_case == "close-cancelled":
            return _CancellingConnection(conn, cancel_on="close")
        return conn

    baseline = await _session_count(pg_dsn)
    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect)
            if expected_signal is asyncio.CancelledError:
                drop = asyncio.create_task(_drop_template(pg_dsn, tpl_db))
                with pytest.raises(asyncio.CancelledError):
                    await drop
                assert drop.cancelled(), "the drop task must finish in the cancelled state"
            else:
                with pytest.raises(expected_signal):
                    await _drop_template(pg_dsn, tpl_db)

        assert not any(
            event["event"].startswith("database-drop-") for event in structlog_capture
        ), "external cancellation or interrupt must not be logged as a diagnostic outcome"
        state = await _template_state(pg_dsn, tpl_db)
        assert state is not None
        assert bool(state["datistemplate"]) is True, "the template seal must remain restored"
        assert bool(state["datallowconn"]) is False
        assert len(opened) == (2 if signal_case in {"fetch-cancelled", "close-cancelled"} else 1)
        assert all(conn.is_closed() for conn in opened), (
            "every session opened before cancellation must close deterministically"
        )
        await _assert_session_count(pg_dsn, baseline)
    finally:
        for conn in opened:
            conn.terminate()


@pytest.mark.parametrize("hang_close", [False, True], ids=["read", "close-after-read-timeout"])
async def test_hanging_diagnostic_read_times_out_and_closes_its_connection(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    hang_close: bool,
) -> None:
    """The overall bound covers a stuck read and cleanup at the expired deadline."""
    db_name = await _create_drop_target(
        pg_dsn,
        templates,
        operation="scratch",
        label=f"diagnostic_timeout_{'close' if hang_close else 'read'}",
    )
    drop_error = _drop_error("in-use")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _HangingReadConnection(conn, hang_close=hang_close) if drop_failed else conn

    monkeypatch.setattr(asyncpg, "connect", _connect)
    try:
        with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
            # The outer bound is only a test safeguard. If the diagnostic's
            # own bound disappears, the outer cancellation is not a
            # diagnostic fault and propagates, surfacing here as TimeoutError
            # instead of the drop error and failing the test.
            await asyncio.wait_for(
                drop_scratch_db(pg_dsn, db_name, operation_timeout_secs=0.2), timeout=3
            )

        assert excinfo.value is drop_error
        failures = [
            event
            for event in structlog_capture
            if event["event"] == "database-drop-diagnostics-failed"
        ]
        assert len(failures) == 1
        assert failures[0]["error_type"] == "TimeoutError"
        assert len(opened) == 2
        assert all(conn.is_closed() for conn in opened)
    finally:
        for conn in opened:
            conn.terminate()


async def test_failed_diagnostic_close_is_sanitized_and_terminates_the_session(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A close failure must not leak its message or leave the diagnostic session open."""
    db_name = await _create_drop_target(
        pg_dsn, templates, operation="scratch", label="diagnostic_close_failure"
    )
    drop_error = _drop_error("in-use")
    close_error = RuntimeError("diagnostic_close_sensitive_marker")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _CloseFailingConnection(conn, error=close_error) if drop_failed else conn

    monkeypatch.setattr(asyncpg, "connect", _connect)
    try:
        with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
            await drop_scratch_db(pg_dsn, db_name)

        assert excinfo.value is drop_error
        assert str(close_error) not in repr(structlog_capture)
        assert len(opened) == 2
        assert all(conn.is_closed() for conn in opened)
        failures = [
            event
            for event in structlog_capture
            if event["event"] == "database-drop-diagnostics-failed"
        ]
        assert len(failures) == 1
        assert failures[0]["error_type"] == "RuntimeError"
        assert not any(event["event"] == "database-drop-blocked" for event in structlog_capture), (
            "a snapshot whose connection could not be closed has not completed successfully"
        )
    finally:
        for conn in opened:
            conn.terminate()


async def test_repeated_blocked_drops_leak_no_diagnostic_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Every blocked drop closes its diagnostic session, run after run."""
    baseline = await _session_count(pg_dsn)
    # Why: a counter that can never move would make every later assertion vacuous.
    live_session = await asyncpg.connect(pg_dsn)
    try:
        assert await _session_count(pg_dsn) == baseline + 1
    finally:
        await live_session.close()
    await _assert_session_count(pg_dsn, baseline)

    drop_error = _drop_error("in-use")
    for index in range(3):
        db_name = await _create_drop_target(
            pg_dsn, templates, operation="scratch", label=f"leak_{index}"
        )
        async with _blocking_session(
            pg_dsn, db_name, application_name=f"{_BLOCKED_APPLICATION_NAME}-leak-{index}"
        ):
            with monkeypatch.context() as scoped:
                connections = _install_blocked_drop(scoped, error=drop_error)
                with pytest.raises(asyncpg.exceptions.ObjectInUseError):
                    await drop_scratch_db(pg_dsn, db_name)
        assert len(connections) == 2, "a blocked drop opens its own connection plus the snapshot's"
        assert all(conn.is_closed() for conn in connections), (
            "both sessions must be closed before the drop error propagates, not reclaimed later"
        )
        await _assert_session_count(
            pg_dsn,
            baseline,
            message="a blocked drop must close its diagnostic session and leave no holder behind",
        )

    assert (
        len([event for event in structlog_capture if event["event"] == "database-drop-blocked"])
        == 3
    )


async def test_blocked_drop_sanitizes_a_hostile_role_name(
    role_admin_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A role name carrying escapes and a newline cannot forge the log line."""
    db_name = "tq_blocked_sanitized"
    admin_conn = await asyncpg.connect(role_admin_dsn)
    try:
        statement = await admin_conn.fetchval(
            "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
            _HOSTILE_ROLE,
            _ROLE_PASSWORD,
        )
        await admin_conn.execute(str(statement))
        await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')
        await admin_conn.execute(f'CREATE DATABASE "{db_name}" WITH TEMPLATE template0')
    finally:
        await admin_conn.close()

    parts = urlsplit(role_admin_dsn)
    holder = await asyncpg.connect(
        host=parts.hostname,
        port=parts.port,
        user=_HOSTILE_ROLE,
        password=_ROLE_PASSWORD,
        database=db_name,
        server_settings={"application_name": _BLOCKED_APPLICATION_NAME},
    )
    try:
        await holder.execute("SELECT 1")
        drop_error = _drop_error("in-use")
        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=drop_error)
            with pytest.raises(asyncpg.exceptions.ObjectInUseError):
                await drop_scratch_db(role_admin_dsn, db_name)
    finally:
        await holder.close()
        await _drop_quietly(role_admin_dsn, db_name)
        cleanup = await asyncpg.connect(role_admin_dsn)
        try:
            await cleanup.execute(f'DROP ROLE IF EXISTS "{_HOSTILE_ROLE}"')
        finally:
            await cleanup.close()

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1
    session = reported[0]["sessions"][0]
    assert session["usename"] == "tq_holder forged", (
        "ANSI escapes are stripped and the newline collapses to one space"
    )


async def test_blocked_drop_bounds_oversized_and_null_diagnostic_fields(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The emitted fields bound oversized text and keep null columns null.

    ``pg_stat_activity`` caps ``usename`` and ``application_name`` at 63 bytes,
    so the 120-character rule is driven through the drop's own diagnostic read
    with a row no real cluster can store: the bound must not depend on the
    column's storage cap, and a null column must stay null rather than become
    an empty string.
    """
    db_name = await _create_drop_target(
        pg_dsn, templates, operation="scratch", label="oversized_fields"
    )
    snapshot_rows = [
        {
            "pid": 4242,
            "usename": "a" * 400,
            "application_name": None,
            "state": "idle in transaction",
            "wait_event_type": "Client",
            "wait_event": "ClientRead",
            "backend_type": "client backend",
            "xact_start": datetime(2026, 12, 7, tzinfo=UTC),
            "state_change": datetime(2026, 12, 7, tzinfo=UTC),
            "blocking_pids": [],
        }
    ]
    drop_error = _drop_error("in-use")
    drop_failed: list[bool] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _SnapshotStubConnection(conn, rows=snapshot_rows) if drop_failed else conn

    monkeypatch.setattr(asyncpg, "connect", _connect)
    with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
        await drop_scratch_db(pg_dsn, db_name)

    assert excinfo.value is drop_error, "a blocked drop must re-raise its own error"
    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1, "one blocked drop reports exactly one diagnostic"
    session = reported[0]["sessions"][0]
    assert session["pid"] == 4242, "the reported session must be the snapshot's own row"

    usename = session["usename"]
    assert len(usename) <= 120
    kept, _, marker = usename.partition("...")
    assert kept and kept == "a" * len(kept), "the value must be truncated, never rewritten"
    assert marker.startswith(" (+") and marker.endswith(" characters)"), (
        "the operator must see that the value was cut"
    )
    assert session["application_name"] is None, (
        "a null column must stay null, not become an empty string"
    )
