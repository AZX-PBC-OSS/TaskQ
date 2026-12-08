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
and restoring ``0`` in ``finally``). A lock wait that outlives the bound
fails the migration with a typed error naming the bound and the fix.
"""

import asyncio
import time
from typing import Any

import asyncpg
import pytest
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

    def __init__(self) -> None:
        self.executed: list[str] = []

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
    """Minimal conn for migration_advisory_lock: records every statement,
    "acquires" the advisory lock instantly."""

    def __init__(self) -> None:
        self.executed: list[str] = []

    def get_server_version(self) -> object:
        return split_server_version_string("18.6")

    async def fetchval(self, sql: str, *args: object) -> object:
        self.executed.append(sql)
        if "pg_try_advisory_lock" in sql:
            return True
        return None

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append(sql)
        return "OK"


async def test_advisory_wait_sub_millisecond_bound_is_refused() -> None:
    """The advisory lock's wait bound has the same integer-millisecond
    rendering as the DDL bound, so a sub-millisecond ``lock_timeout`` would
    render as ``SET lock_timeout = 0`` -- wait indefinitely, the inverse of
    the bounded wait the caller asked for, silently. Refused, same rule as
    ``ddl_lock_timeout``."""
    conn = _AdvisoryConn()
    with pytest.raises(ValueError, match="at least one millisecond"):
        async with migrate_mod.migration_advisory_lock(conn, 0.0005, schema="taskq"):
            pass  # pragma: no cover  # Why: the cm must refuse before yielding.
    assert conn.executed == [], "a refused bound must run nothing"


@pytest.mark.parametrize("bound", [float("nan"), float("-inf")])
async def test_advisory_wait_non_finite_bound_is_refused(bound: float) -> None:
    """NaN and -inf fail every ``> 0`` gate in the acquire path, silently
    leaving the session's own (often unlimited) lock_timeout to govern the
    wait; +inf dies as an OverflowError at the SET. All refuse up front."""
    conn = _AdvisoryConn()
    with pytest.raises(ValueError, match="finite"):
        async with migrate_mod.migration_advisory_lock(conn, bound, schema="taskq"):
            pass  # pragma: no cover  # Why: the cm must refuse before yielding.
    assert conn.executed == [], "a refused bound must run nothing"


async def test_advisory_wait_negative_bound_is_refused() -> None:
    """A negative wait bound skips the SET entirely and waits on the
    session's own lock_timeout -- unbounded on the common session. Refused,
    mirroring apply_pending's ddl_lock_timeout >= 0 rule."""
    conn = _AdvisoryConn()
    with pytest.raises(ValueError, match=">= 0"):
        async with migrate_mod.migration_advisory_lock(conn, -1.0, schema="taskq"):
            pass  # pragma: no cover  # Why: the cm must refuse before yielding.
    assert conn.executed == [], "a refused bound must run nothing"


async def test_advisory_wait_zero_sets_the_bound_explicitly() -> None:
    """``lock_timeout=0`` promises an indefinite wait; delivering it on a
    session whose role default / DSN options clause bounds ``lock_timeout``
    requires saying so explicitly, not merely skipping the SET. The bounded
    path's reset leaves the session at 0 too, so both paths end alike."""
    conn = _AdvisoryConn()
    async with migrate_mod.migration_advisory_lock(conn, 0, schema="taskq"):
        assert "SET lock_timeout = 0" in conn.executed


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
    raise AssertionError(f"unmatched fetchval: {sql}")


async def test_no_transaction_concurrent_index_bounds_lock_wait_and_restores_zero(
    monkeypatch: Any,
) -> None:
    """Regular-table ``CREATE INDEX CONCURRENTLY`` bounds lock acquisition
    with a scoped session ``SET lock_timeout`` and restores ``0`` in
    ``finally``; passing ``ddl_lock_timeout=0`` explicitly states
    ``SET lock_timeout = 0`` before the DDL so an ambient role/session bound
    cannot override the unlimited opt-out."""
    migration = _migration(
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "{schema}".t (c);',
        use_transaction=False,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [migration])
    conn = _RecordingConn()

    await migrate_mod.apply_pending(conn, schema="taskq", ddl_lock_timeout=2.5)  # type: ignore[arg-type]

    outside = conn.statements_outside_any_transaction()
    assert outside == [
        "SET lock_timeout = 2500",
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "taskq".t (c)',
        "SET lock_timeout = 0",
    ]
    assert not any(
        any("CONCURRENTLY" in sql for sql in block) for block in conn.bounded_transactions()
    )

    unlimited_conn = _RecordingConn()
    await migrate_mod.apply_pending(unlimited_conn, schema="taskq", ddl_lock_timeout=0)  # type: ignore[arg-type]
    assert unlimited_conn.statements_outside_any_transaction() == [
        "SET lock_timeout = 0",
        '-- taskq:no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS i ON "taskq".t (c)',
        "SET lock_timeout = 0",
    ]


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
    """``ddl_lock_timeout=0`` must explicitly set ``SET lock_timeout = 0`` so
    an ambient session/role ``lock_timeout`` cannot abort a concurrent index
    migration that asked to wait indefinitely."""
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
    try:
        # Ambient session lock_timeout shorter than the holder's lock window.
        await migrator.execute("SET lock_timeout = '100ms'")
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')

        async def _release_after_ambient_bound() -> None:
            await asyncio.sleep(0.35)
            await holder_tx.rollback()

        release_task = asyncio.create_task(_release_after_ambient_bound())
        try:
            async with asyncio.timeout(15):
                applied = await migrate_mod.apply_pending(
                    migrator, schema=schema, ddl_lock_timeout=0
                )
        finally:
            await release_task

        assert [m.key for m in applied] == [synthetic.key]
        assert await migrator.fetchval("SELECT current_setting('lock_timeout')") == "0"
    finally:
        await holder.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()
