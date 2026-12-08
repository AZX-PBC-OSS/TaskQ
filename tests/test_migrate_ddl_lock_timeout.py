"""A transactional migration's DDL waits a bounded time for table locks.

``ALTER TABLE jobs`` takes ACCESS EXCLUSIVE, which queues behind any
session holding so much as ACCESS SHARE on ``jobs`` - an actor's open
transaction connection mid-job, an admin snapshot, ``pg_dump``. Postgres'
lock queue is FIFO, so once the DDL is queued every later ``jobs`` statement
(dispatch, enqueue, heartbeat) queues behind IT. With ``lock_timeout = 0``
the migration waited indefinitely; heartbeats (``command_timeout`` 2 s,
three failures) killed every worker in about 30 s, in-flight jobs were later
reclaimed as crashed, and the migration was still waiting.

The migration transaction sets ``SET LOCAL lock_timeout`` to a bounded
value (:data:`taskq.migrate.DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT`,
overridable per call), and regular-table ``CONCURRENTLY`` index DDL in
``-- taskq:no-transaction`` migrations applies a scoped session
``SET lock_timeout`` (explicitly setting ``0`` when ``ddl_lock_timeout=0``
and restoring the connection's prior ``lock_timeout`` in ``finally``). A lock
wait that outlives the bound fails the migration with a typed error naming the
bound and the fix.
"""

import asyncio
import time
from typing import Any

import asyncpg
import pytest
import structlog.testing
from asyncpg.serverversion import split_server_version_string

from taskq import migrate as migrate_mod
from taskq._ids import new_base62
from taskq.migrate import Migration


class _FakeTx:
    def __init__(self, executed: list[str]) -> None:
        self._executed = executed

    async def __aenter__(self) -> None:
        self._executed.append("BEGIN")

    async def __aexit__(self, *args: object) -> None:
        self._executed.append("COMMIT")


class _RecordingConn:
    """apply_pending stand-in that records every statement in order, with
    ``BEGIN``/``COMMIT`` markers where a transaction opens and closes."""

    def __init__(self, *, prior_lock_timeout: str = "0") -> None:
        self.executed: list[str] = []
        self.executed_calls: list[tuple[str, tuple[object, ...]]] = []
        self.prior_lock_timeout = prior_lock_timeout

    def is_in_transaction(self) -> bool:
        return False

    async def fetchval(self, sql: str, *args: object) -> int | bool | str:
        if "server_version_num" in sql:
            # The capability probe's fallback (this stand-in models a
            # connection whose version metadata is unusable).
            return 180006
        if "information_schema.tables" in sql:
            return True  # the schema_migrations ledger exists
        if "pg_catalog.pg_extension" in sql:
            return False  # vanilla PostgreSQL
        if "pg_catalog.pg_class" in sql and "relkind" in sql:
            return "r"  # ordinary heap table
        if "current_setting('lock_timeout')" in sql:
            return self.prior_lock_timeout
        raise AssertionError(f"unmatched fetchval: {sql}")

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object] | None:
        if "LEFT JOIN pg_catalog.pg_index" in sql:
            return None  # pre-flight: index does not exist yet
        if "ix.indisvalid" in sql:
            return {"indisvalid": True, "indisready": True, "indislive": True}
        raise AssertionError(f"unmatched fetchrow: {sql}")

    async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
        return []

    def transaction(self) -> _FakeTx:
        return _FakeTx(self.executed)

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append(sql)
        self.executed_calls.append((sql, args))
        return "OK"

    def bounded_transactions(self) -> list[list[str]]:
        """Every transaction's statements, each opened with a lock bound."""
        blocks: list[list[str]] = []
        current: list[str] | None = None
        for sql in self.executed:
            if sql == "BEGIN":
                current = []
            elif sql == "COMMIT":
                assert current is not None
                blocks.append(current)
                current = None
            elif current is not None:
                current.append(sql)
        assert current is None, "a transaction was left open"
        return [b for b in blocks if b and b[0].startswith("SET LOCAL lock_timeout")]

    def statements_outside_any_transaction(self) -> list[str]:
        outside: list[str] = []
        depth = 0
        for sql in self.executed:
            if sql == "BEGIN":
                depth += 1
            elif sql == "COMMIT":
                depth -= 1
            elif depth == 0:
                outside.append(sql)
        return outside


def _migration(sql: str, *, use_transaction: bool) -> Migration:
    return Migration(
        version="09.00.00",
        phase="pre",
        description="fabricated",
        filename="09.00.00_01_pre_fabricated.sql",
        sql_template=sql,
        use_transaction=use_transaction,
    )


async def test_transactional_migration_bounds_its_lock_wait(monkeypatch: Any) -> None:
    """The bound is set inside the migration's own transaction, before its
    DDL, and is transaction-local so it cannot outlive the migration."""
    migration = _migration("ALTER TABLE t ADD COLUMN zz int;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=12.5)  # type: ignore[arg-type]

    assert "SET LOCAL lock_timeout = 12500" in conn.executed
    assert conn.executed.index("SET LOCAL lock_timeout = 12500") < conn.executed.index(
        "ALTER TABLE t ADD COLUMN zz int;"
    )


async def test_default_bound_is_thirty_seconds(monkeypatch: Any) -> None:
    migration = _migration("SELECT 1;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    assert migrate_mod.DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT == 30.0
    assert "SET LOCAL lock_timeout = 30000" in conn.executed


async def test_sub_millisecond_bound_is_refused(monkeypatch: Any) -> None:
    """``lock_timeout`` is an integer number of milliseconds; a bound below
    one millisecond would render as ``0``, which Postgres reads as "wait
    indefinitely" - the inverse of what the caller asked for, silently."""
    migration = _migration("SELECT 1;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    with pytest.raises(ValueError, match="at least one millisecond"):
        await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=0.0005)  # type: ignore[arg-type]

    assert conn.executed == [], "a refused bound must run nothing"


@pytest.mark.parametrize(
    ("ddl_lock_timeout", "rendered"),
    [(0.001, 1), (0.0019, 1), (1.5, 1500)],
    ids=["one-ms", "just-under-two-ms", "one-and-a-half-s"],
)
async def test_bounds_of_a_millisecond_or_more_render_a_nonzero_wait(
    monkeypatch: Any, ddl_lock_timeout: float, rendered: int
) -> None:
    migration = _migration("SELECT 1;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=ddl_lock_timeout)  # type: ignore[arg-type]

    assert f"SET LOCAL lock_timeout = {rendered}" in conn.executed


async def test_zero_means_wait_indefinitely_and_is_stated_explicitly(monkeypatch: Any) -> None:
    migration = _migration("SELECT 1;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=0)  # type: ignore[arg-type]

    # 0 promises "wait indefinitely": the transaction must say so explicitly
    # (SET LOCAL lock_timeout = 0). Skipping the SET would let a session-level
    # lock_timeout (a role default, a DSN options clause, server_settings) --
    # which SET LOCAL would otherwise override -- bound the wait after all,
    # silently inverting the documented meaning of 0.
    assert "SET LOCAL lock_timeout = 0" in conn.executed


@pytest.mark.parametrize("bound", [float("nan"), float("inf"), float("-inf")])
async def test_non_finite_bounds_are_refused(monkeypatch: Any, bound: float) -> None:
    """NaN sails past both ``< 0`` and ``0 < x < 0.001`` and then fails the
    ``> 0`` gate, silently setting no bound -- the exact inversion the
    sub-millisecond guard refuses, reached by ``--ddl-lock-timeout nan`` (the
    CLI's typer parses it) or ``ddl_lock_timeout=float('nan')``. Infinities
    die later, as an OverflowError from ``int(inf * 1000)`` mid-run after
    earlier migrations of the same run already applied. Both refuse up
    front, before anything runs."""
    migration = _migration("SELECT 1;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    with pytest.raises(ValueError, match="finite"):
        await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=bound)  # type: ignore[arg-type]

    assert conn.executed == [], "a refused bound must run nothing"


# ── the advisory-lock wait bound (lock_timeout) gets the same checks ──────


class _AdvisoryConn:
    """Minimal conn for migration_advisory_lock: records every statement and
    optionally refuses the first N ``pg_try_advisory_lock`` probes."""

    def __init__(self, *, fail_first_probes: int = 0) -> None:
        self.executed: list[str] = []
        self._remaining_failures = fail_first_probes
        self.try_lock_probes = 0
        self._lock_holds = 0

    def get_server_version(self) -> object:
        return split_server_version_string("18.6")

    def is_closed(self) -> bool:
        return False

    async def fetchval(self, sql: str, *args: object) -> object:
        self.executed.append(sql)
        if "pg_try_advisory_lock" in sql:
            self.try_lock_probes += 1
            if self._remaining_failures > 0:
                self._remaining_failures -= 1
                return False
            self._lock_holds += 1
            return True
        if "pg_advisory_unlock" in sql:
            if self._lock_holds > 0:
                self._lock_holds -= 1
                return True
            return False
        return None

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append(sql)
        return "OK"


async def test_advisory_wait_sub_millisecond_bound_is_refused() -> None:
    """``lock_timeout`` shares :func:`_validate_timeout_bound` with
    ``ddl_lock_timeout``, so sub-millisecond positive values are refused up
    front before any probe or client-side deadline poll starts."""
    conn = _AdvisoryConn()
    with pytest.raises(ValueError, match="at least one millisecond"):
        async with migrate_mod.migration_advisory_lock(conn, 0.0005, schema="taskq"):  # type: ignore[arg-type]  # Why: _AdvisoryConn stands in for asyncpg.Connection.
            pass  # pragma: no cover  # Why: the cm must refuse before yielding.
    assert conn.executed == [], "a refused bound must run nothing"


@pytest.mark.parametrize("bound", [float("nan"), float("inf"), float("-inf")])
async def test_advisory_wait_non_finite_bound_is_refused(bound: float) -> None:
    """Non-finite ``lock_timeout`` values (``nan``, ``inf``, ``-inf``) are
    refused up front before any capability probe or client-side deadline poll
    starts."""
    conn = _AdvisoryConn()
    with pytest.raises(ValueError, match="finite"):
        async with migrate_mod.migration_advisory_lock(conn, bound, schema="taskq"):  # type: ignore[arg-type]  # Why: _AdvisoryConn stands in for asyncpg.Connection.
            pass  # pragma: no cover  # Why: the cm must refuse before yielding.
    assert conn.executed == [], "a refused bound must run nothing"


async def test_advisory_wait_negative_bound_is_refused() -> None:
    """A negative advisory wait bound is meaningless as a client-side deadline
    and is refused up front, mirroring ``ddl_lock_timeout >= 0``."""
    conn = _AdvisoryConn()
    with pytest.raises(ValueError, match=">= 0"):
        async with migrate_mod.migration_advisory_lock(conn, -1.0, schema="taskq"):  # type: ignore[arg-type]  # Why: _AdvisoryConn stands in for asyncpg.Connection.
            pass  # pragma: no cover  # Why: the cm must refuse before yielding.
    assert conn.executed == [], "a refused bound must run nothing"


async def test_advisory_wait_zero_waits_logs_and_acquires_without_timeout() -> None:
    """``lock_timeout=0`` disables the client-side deadline: a contended probe
    emits ``migration-advisory-lock-waiting``, retries, and acquires cleanly
    without raising ``SystemExit``, widening session GUCs only after winning."""
    conn = _AdvisoryConn(fail_first_probes=1)
    body_ran = False
    with structlog.testing.capture_logs() as captured:
        async with migrate_mod.migration_advisory_lock(conn, 0, schema="taskq"):  # type: ignore[arg-type]  # Why: _AdvisoryConn stands in for asyncpg.Connection.
            body_ran = True
            assert "SET lock_timeout = 0" in conn.executed

    assert body_ran is True
    assert conn.try_lock_probes == 2
    waiting_logs = [e for e in captured if e.get("event") == "migration-advisory-lock-waiting"]
    assert len(waiting_logs) == 1
    assert waiting_logs[0]["timeout_s"] == 0
    first_try_idx = next(i for i, sql in enumerate(conn.executed) if "pg_try_advisory_lock" in sql)
    first_set_idx = next(i for i, sql in enumerate(conn.executed) if sql.startswith("SET "))
    assert first_set_idx > first_try_idx
    assert any("pg_advisory_unlock" in sql for sql in conn.executed)


_LEDGER_UPGRADE = "ADD COLUMN IF NOT EXISTS use_transaction"


async def test_existing_ledger_upgrade_runs_under_the_same_bound(monkeypatch: Any) -> None:
    """Before the first migration of a run, the runner adds the ledger's
    ``use_transaction`` column with ``ALTER TABLE schema_migrations`` -
    ACCESS EXCLUSIVE, queued behind any reader of the ledger (a worker's
    boot-time currency check, ``pg_dump``). That wait is bounded exactly
    like a migration's DDL: inside its own transaction, behind ``SET LOCAL
    lock_timeout``, never as a bare statement on the session."""
    migration = _migration("SELECT 1;", use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=2.0)  # type: ignore[arg-type]

    assert not any(_LEDGER_UPGRADE in sql for sql in conn.statements_outside_any_transaction())
    assert any(
        any(_LEDGER_UPGRADE in sql for sql in block) and block[0] == "SET LOCAL lock_timeout = 2000"
        for block in conn.bounded_transactions()
    ), conn.executed


# ── _execute_concurrent_statement: lock_timeout restore edge cases ───────


async def test_execute_concurrent_statement_skips_restore_when_connection_closed() -> None:
    """If the connection closes during concurrent DDL execution, ``finally``
    skips ``lock_timeout`` restoration cleanly without emitting a warning."""

    class _ClosingConn:
        def __init__(self) -> None:
            self.closed = False
            self.executed: list[tuple[str, tuple[object, ...]]] = []

        def is_closed(self) -> bool:
            return self.closed

        def get_server_pid(self) -> int:
            return 5150

        async def fetchval(self, sql: str, *args: object) -> object:
            return "250ms"

        async def execute(self, sql: str, *args: object) -> str:
            self.executed.append((sql, args))
            if "CREATE INDEX CONCURRENTLY" in sql:
                self.closed = True
            return "OK"

    conn = _ClosingConn()
    migration = _migration(
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_closed_idx ON "{schema}".jobs (queue);',
        use_transaction=False,
    )
    with structlog.testing.capture_logs() as captured:
        await migrate_mod._execute_concurrent_statement(  # pyright: ignore[reportPrivateUsage]  # Why: unit-testing the concurrent lock_timeout restore guard directly.
            conn,  # type: ignore[arg-type]
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_closed_idx ON "taskq".jobs (queue)',
            migration=migration,
            ddl_lock_timeout=1.5,
        )

    assert captured == []
    assert not any("set_config" in sql for sql, _ in conn.executed)


@pytest.mark.parametrize(
    "statement_fails", [False, True], ids=["statement-ok", "statement-timeout"]
)
async def test_execute_concurrent_statement_logs_redacted_restore_failure_and_preserves_outcome(
    statement_fails: bool,
) -> None:
    """A failure while restoring prior session ``lock_timeout`` emits
    ``migration-lock-timeout-reset-failed`` with operation, residual/target
    values, backend_pid, and redacted error while preserving the statement's
    normal completion or original ``MigrationLockTimeoutError``."""

    class _RestoreFailingConn:
        def is_closed(self) -> bool:
            return False

        def get_server_pid(self) -> int:
            return 7777

        async def fetchval(self, sql: str, *args: object) -> object:
            return "250ms"

        async def execute(self, sql: str, *args: object) -> str:
            if "CREATE INDEX CONCURRENTLY" in sql and statement_fails:
                raise asyncpg.LockNotAvailableError("canceling statement due to lock timeout")
            if "set_config('lock_timeout'" in sql:
                raise RuntimeError(
                    "restore failed on postgresql://admin:topsecret@db.internal:5432/taskq"
                )
            return "OK"

    conn = _RestoreFailingConn()
    migration = _migration(
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_restore_idx ON "{schema}".jobs (queue);',
        use_transaction=False,
    )
    with structlog.testing.capture_logs() as captured:
        if statement_fails:
            with pytest.raises(migrate_mod.MigrationLockTimeoutError) as exc_info:
                await migrate_mod._execute_concurrent_statement(  # pyright: ignore[reportPrivateUsage]  # Why: unit-testing the concurrent lock_timeout restore failure path directly.
                    conn,  # type: ignore[arg-type]
                    'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_restore_idx ON "taskq".jobs (queue)',
                    migration=migration,
                    ddl_lock_timeout=1.5,
                )
            assert exc_info.value.rolled_back is False
        else:
            await migrate_mod._execute_concurrent_statement(  # pyright: ignore[reportPrivateUsage]  # Why: unit-testing the concurrent lock_timeout restore failure path directly.
                conn,  # type: ignore[arg-type]
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_restore_idx ON "taskq".jobs (queue)',
                migration=migration,
                ddl_lock_timeout=1.5,
            )

    warnings = [
        e
        for e in captured
        if e.get("log_level") == "warning"
        and e.get("event") == "migration-lock-timeout-reset-failed"
    ]
    assert len(warnings) == 1
    w = warnings[0]
    assert w["operation"] == "restore_prior_lock_timeout"
    assert w["target_lock_timeout"] == "250ms"
    assert w["residual_lock_timeout"] == "1500ms"
    assert w["backend_pid"] == 7777
    assert w["error_type"] == "RuntimeError"
    assert "topsecret" not in str(w["error"])
    assert "conn" not in w


async def test_fresh_ledger_upgrade_after_a_no_transaction_migration_is_bounded(
    monkeypatch: Any,
) -> None:
    """A fresh install has no ledger until the initial migration creates
    one; when the first recorded migration is a ``-- taskq:no-transaction``
    file, the ledger upgrade runs inside the atomic post-flight bounded
    transaction."""
    migration = _migration(
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "{schema}".t (c);',
        use_transaction=False,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()
    conn.fetchval = _no_ledger_yet  # type: ignore[method-assign]  # Why: the ledger-exists probe answers False for a fresh install.

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=2.0)  # type: ignore[arg-type]

    outside = conn.statements_outside_any_transaction()
    assert any("CREATE INDEX CONCURRENTLY" in sql for sql in outside)
    assert not any(_LEDGER_UPGRADE in sql for sql in outside)
    assert any(
        any(_LEDGER_UPGRADE in sql for sql in block) and block[0] == "SET LOCAL lock_timeout = 2000"
        for block in conn.bounded_transactions()
    ), conn.executed


async def _no_ledger_yet(sql: str, *args: object) -> int | bool | str:
    if "server_version_num" in sql:
        return 180006  # the capability probe's fallback
    if "information_schema.tables" in sql:
        return False  # no schema_migrations ledger yet: a fresh install
    if "pg_catalog.pg_extension" in sql:
        return False
    if "pg_catalog.pg_class" in sql and "relkind" in sql:
        return "r"
    if "current_setting('lock_timeout')" in sql:
        return "0"
    raise AssertionError(f"unmatched fetchval: {sql}")


async def test_no_transaction_concurrent_index_bounds_lock_wait_and_restores_prior_timeout(
    monkeypatch: Any,
) -> None:
    """Regular-table ``CREATE INDEX CONCURRENTLY`` bounds lock acquisition
    with a scoped session ``SET lock_timeout`` and restores the connection's
    prior ``lock_timeout`` via ``set_config`` in ``finally``; passing
    ``ddl_lock_timeout=0`` explicitly states ``SET lock_timeout = 0`` before
    the DDL and restores the caller's ambient ``lock_timeout`` afterward."""
    migration = _migration(
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "{schema}".t (c);',
        use_transaction=False,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn(prior_lock_timeout="150ms")

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=2.5)  # type: ignore[arg-type]

    outside = conn.statements_outside_any_transaction()
    assert outside == [
        "SET lock_timeout = 2500",
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "taskq".t (c)',
        "SELECT pg_catalog.set_config('lock_timeout', $1, false)",
    ]
    restore_calls = [
        args
        for sql, args in conn.executed_calls
        if sql == "SELECT pg_catalog.set_config('lock_timeout', $1, false)"
    ]
    assert restore_calls == [("150ms",)]
    assert not any(
        any("CONCURRENTLY" in sql for sql in block) for block in conn.bounded_transactions()
    )

    unlimited_conn = _RecordingConn(prior_lock_timeout="100ms")
    await migrate_mod.apply_pending(unlimited_conn, schema="taskq", ddl_lock_timeout=0)  # type: ignore[arg-type]
    assert unlimited_conn.statements_outside_any_transaction() == [
        "SET lock_timeout = 0",
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "taskq".t (c)',
        "SELECT pg_catalog.set_config('lock_timeout', $1, false)",
    ]
    unlimited_restore_calls = [
        args
        for sql, args in unlimited_conn.executed_calls
        if sql == "SELECT pg_catalog.set_config('lock_timeout', $1, false)"
    ]
    assert unlimited_restore_calls == [("100ms",)]


# ── Against Postgres: a held lock fails the migration within the bound ────


@pytest.mark.integration
async def test_held_table_lock_fails_the_migration_within_the_bound(
    pg_dsn: str, monkeypatch: Any
) -> None:
    schema = f"tddl_{new_base62()}".lower()
    setup = await asyncpg.connect(pg_dsn)
    try:
        await migrate_mod.apply_pending(setup, schema=schema)
    finally:
        await setup.close()

    synthetic = _migration(
        'ALTER TABLE "{schema}".jobs ADD COLUMN zz int;',
        use_transaction=True,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [synthetic])
    holder = await asyncpg.connect(pg_dsn)
    migrator = await asyncpg.connect(pg_dsn)
    reader = await asyncpg.connect(pg_dsn)
    try:
        # access share on jobs, held open: the shape of an actor's open
        # transaction connection mid-job or an admin snapshot.
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute(f'SELECT 1 FROM "{schema}".jobs LIMIT 1')  # noqa: S608  # Why: schema is a test-generated identifier.

        started = time.monotonic()
        with pytest.raises(migrate_mod.MigrationLockTimeoutError) as excinfo:
            async with asyncio.timeout(20):
                await migrate_mod.apply_pending(migrator, schema=schema, ddl_lock_timeout=1.0)
        elapsed = time.monotonic() - started
        # Derived bound: ddl_lock_timeout=1.0 — the failure must surface at
        # the lock budget plus statement scheduling epsilon, not at the
        # holder's leisure. 10 s = 10x the budget, still half the enclosing
        # asyncio.timeout(20): the pin trips strictly inside the guard.
        assert elapsed < 10, f"the migration did not fail within the bound: {elapsed:.1f}s"

        message = str(excinfo.value)
        assert synthetic.filename in message
        assert "1.0s" in message
        assert "ddl_lock_timeout" in message
        assert isinstance(excinfo.value.__cause__, asyncpg.LockNotAvailableError)
        assert getattr(excinfo.value, "taskq_failed_migration", None) is synthetic

        # Nothing recorded, nothing applied, and the queue behind the DDL
        # drained: a jobs read completes now instead of parking behind it.
        recorded = await migrator.fetchval(
            f'SELECT count(*) FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608  # Why: schema is a test-generated identifier.
            synthetic.key,
        )
        assert recorded == 0
        async with asyncio.timeout(5):
            await reader.fetchval(f'SELECT count(*) FROM "{schema}".jobs')  # noqa: S608  # Why: schema is a test-generated identifier.
        await holder_tx.rollback()
    finally:
        await holder.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()
            await reader.close()


@pytest.mark.integration
async def test_held_ledger_lock_fails_the_run_within_the_bound(
    pg_dsn: str, monkeypatch: Any
) -> None:
    """The runner's own ledger upgrade (``ALTER TABLE schema_migrations``)
    queues behind any reader holding the ledger open - the shape of
    ``pg_dump`` or an admin session mid-transaction. It is bounded like a
    migration's DDL, fails with the same typed error naming the ledger,
    and applies nothing."""
    schema = f"tddl_ledger_{new_base62()}".lower()
    setup = await asyncpg.connect(pg_dsn)
    try:
        await migrate_mod.apply_pending(setup, schema=schema)
    finally:
        await setup.close()

    synthetic = _migration('CREATE TABLE "{schema}".tddl_never (id int);', use_transaction=True)
    monkeypatch.setattr(migrate_mod, "discover", lambda: [synthetic])
    holder = await asyncpg.connect(pg_dsn)
    migrator = await asyncpg.connect(pg_dsn)
    try:
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute(f'SELECT 1 FROM "{schema}".schema_migrations LIMIT 1')  # noqa: S608  # Why: schema is a test-generated identifier.

        started = time.monotonic()
        with pytest.raises(migrate_mod.MigrationLockTimeoutError) as excinfo:
            async with asyncio.timeout(20):
                await migrate_mod.apply_pending(migrator, schema=schema, ddl_lock_timeout=1.0)
        elapsed = time.monotonic() - started
        # Derived bound: ddl_lock_timeout=1.0 — same arithmetic as the
        # migration pin above (10x the budget, half the enclosing
        # asyncio.timeout(20)).
        assert elapsed < 10, f"the ledger upgrade did not fail within the bound: {elapsed:.1f}s"

        assert excinfo.value.migration is None
        assert "schema_migrations ledger" in str(excinfo.value)
        assert isinstance(excinfo.value.__cause__, asyncpg.LockNotAvailableError)
        await holder_tx.rollback()

        # The migrator's session is reusable and nothing was applied.
        recorded = await migrator.fetchval(
            f'SELECT count(*) FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608  # Why: schema is a test-generated identifier.
            synthetic.key,
        )
        assert recorded == 0
        assert not await migrator.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{schema}".tddl_never'
        )
    finally:
        await holder.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


@pytest.mark.integration
async def test_zero_ddl_lock_timeout_overrides_ambient_session_lock_timeout_for_concurrent_index(
    pg_dsn: str, monkeypatch: Any
) -> None:
    """``ddl_lock_timeout=0`` explicitly overrides an ambient session/role
    ``lock_timeout`` during concurrent index DDL (proven by observing the
    ungranted lock wait in ``pg_locks`` past the ambient 100ms bound) and
    restores the caller's prior ``100ms`` session ``lock_timeout`` afterward
    (and also restores it on a ``MigrationLockTimeoutError`` failure)."""
    schema = f"tddl_zero_{new_base62()}".lower()
    setup = await asyncpg.connect(pg_dsn)
    try:
        real = migrate_mod.discover()
        await migrate_mod.apply_pending(setup, schema=schema)
    finally:
        await setup.close()

    synthetic = _migration(
        "-- taskq:no-transaction\n"
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS tddl_zero_idx ON "{schema}".jobs (queue);',
        use_transaction=False,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, synthetic])
    holder = await asyncpg.connect(pg_dsn)
    migrator = await asyncpg.connect(pg_dsn)
    observer = await asyncpg.connect(pg_dsn)
    try:
        migrator_pid = await migrator.fetchval("SELECT pg_backend_pid()")
        # Ambient session lock_timeout shorter than the holder's lock window.
        await migrator.execute("SET lock_timeout = '100ms'")
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')

        observed_wait = False

        async def _release_after_observed_wait() -> None:
            nonlocal observed_wait
            try:
                # Poll pg_locks deterministically until migrator is visibly
                # queued on holder's ACCESS EXCLUSIVE lock.
                async with asyncio.timeout(10):
                    while True:
                        waiting = await observer.fetchval(
                            """
                            SELECT EXISTS (
                                SELECT 1
                                FROM pg_locks
                                WHERE pid = $1 AND NOT granted
                            )
                            """,
                            migrator_pid,
                        )
                        if waiting:
                            observed_wait = True
                            break
                        await asyncio.sleep(0.01)
                # Hold past the ambient 100ms bound to prove SET lock_timeout = 0
                # overrode it, then confirm migrator is still waiting before release.
                await asyncio.sleep(0.2)
                still_waiting = await observer.fetchval(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks
                        WHERE pid = $1 AND NOT granted
                    )
                    """,
                    migrator_pid,
                )
                assert still_waiting is True, (
                    "migrator must still be waiting past its ambient 100ms lock_timeout"
                )
            finally:
                await holder_tx.rollback()

        release_task = asyncio.create_task(_release_after_observed_wait())
        try:
            async with asyncio.timeout(15):
                applied = await migrate_mod.apply_pending(
                    migrator, schema=schema, ddl_lock_timeout=0
                )
        finally:
            await release_task

        assert observed_wait is True
        assert [m.key for m in applied] == [synthetic.key]
        assert await migrator.fetchval("SELECT current_setting('lock_timeout')") == "100ms"

        # Failure path also restores the caller's ambient session lock_timeout.
        synthetic_timeout = Migration(
            version="09.00.01",
            phase="pre",
            description="fabricated_timeout",
            filename="09.00.01_01_pre_fabricated_timeout.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS tddl_fail_idx ON "{schema}".jobs (queue);'
            ),
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, synthetic, synthetic_timeout])
        await migrator.execute("SET lock_timeout = '500ms'")
        fail_tx = holder.transaction()
        await fail_tx.start()
        try:
            await holder.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(migrate_mod.MigrationLockTimeoutError):
                async with asyncio.timeout(15):
                    await migrate_mod.apply_pending(migrator, schema=schema, ddl_lock_timeout=0.1)
        finally:
            await fail_tx.rollback()
        assert await migrator.fetchval("SELECT current_setting('lock_timeout')") == "500ms"
    finally:
        await observer.close()
        await holder.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()
