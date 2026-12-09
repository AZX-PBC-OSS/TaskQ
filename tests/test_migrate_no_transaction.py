"""Integration tests (real Postgres) for non-transactional migrations.

A migration carrying the ``-- taskq:no-transaction`` header directive is
discovered with ``use_transaction=False`` and applied without the
per-migration transaction wrapper, making ``CREATE INDEX CONCURRENTLY`` /
``DROP INDEX CONCURRENTLY`` expressible. These tests pin the contract:

- a non-transactional migration actually runs outside a transaction (a
  concurrent index build succeeds - impossible inside a transaction block);
- the default path still wraps in a transaction (CONCURRENTLY is rejected,
  and a failing mid-file statement rolls the whole file back);
- the ledger records a non-transactional migration only after its statements
  succeed - a failure leaves the key unrecorded while partial effects
  persist, so such migrations must be idempotent and re-runnable;
- re-running after a failure is safe;
- the interrupted-``CREATE INDEX CONCURRENTLY`` failure mode (an INVALID
  index left behind) is recovered automatically on re-run (both for single-
  statement ``CREATE INDEX CONCURRENTLY IF NOT EXISTS`` and for legacy
  drop-and-rebuild pairs, while preserving already-valid indexes untouched);
- the ledger surfaces the distinction via ``schema_migrations.use_transaction``,
  self-healed onto pre-upgrade ledgers.

Synthetic migrations are layered on top of the bundled set by monkeypatching
``discover()`` (same pattern as ``test_migrate_coverage.py``) - except
``test_discover_directive_parsing_applies_end_to_end``, which patches
``importlib.resources.files`` instead so the REAL ``discover()`` directive
parsing is exercised against a real database. Each test uses its own
``new_base62()``-suffixed schema name.
"""

from __future__ import annotations

import asyncio
import contextlib
from importlib import resources
from pathlib import Path

import asyncpg
import pytest
import structlog.testing
from typer.testing import CliRunner

from taskq import migrate as migrate_mod
from taskq._close import close_conn_bounded
from taskq._ids import new_base62
from taskq._migrate_concurrent import get_failure_context
from taskq.cli import app
from taskq.migrate import Migration
from taskq.testing.assertions import plain_cli_output

pytestmark = pytest.mark.integration


def _fake_migration(
    version: str,
    phase: str,
    sql: str,
    *,
    use_transaction: bool = True,
    hypertable_fallback_blocking: bool = False,
) -> Migration:
    return Migration(
        version=version,
        phase=phase,  # type: ignore[arg-type] # Why: test fixture; Phase is Literal["pre", "post"].
        description="synthetic",
        filename=f"{version}_{phase}_synthetic.sql",
        sql_template=sql,
        use_transaction=use_transaction,
        hypertable_fallback_blocking=hypertable_fallback_blocking,
    )


async def _drop_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def _bootstrap(conn: asyncpg.Connection, schema: str) -> list[Migration]:
    """Apply the bundled migrations (schema + ledger now exist) and return
    the real discovery list so tests can layer synthetics on top of it."""
    applied = await migrate_mod.apply_pending(conn, schema=schema)
    assert applied, "expected bundled migrations to apply"
    return migrate_mod.discover()


async def _index_validity(conn: asyncpg.Connection, schema: str, index: str) -> bool | None:
    """``pg_index.indisvalid`` for ``index`` in ``schema``; None if absent."""
    return await conn.fetchval(
        """
        SELECT i.indisvalid
        FROM pg_class c
        JOIN pg_index i ON i.indexrelid = c.oid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
        """,
        schema,
        index,
    )


async def _ledger_transactions(conn: asyncpg.Connection, schema: str) -> dict[str, bool]:
    rows = await conn.fetch(
        f'SELECT version, use_transaction FROM "{schema}".schema_migrations'  # noqa: S608 # Why: schema is a test-generated identifier, not user input; asyncpg has no parameter binding for identifiers.
    )
    return {r["version"]: r["use_transaction"] for r in rows}


async def _stage_invalid_index(
    conn: asyncpg.Connection, schema: str, table: str, index: str
) -> None:
    """Create a populated table and interrupt a concurrent build to stage an
    INVALID index deterministically."""
    await conn.execute(
        f'CREATE TABLE "{schema}"."{table}" AS SELECT generate_series(1, 2000000) AS id'
    )
    for _attempt in range(5):
        await conn.execute(f'DROP INDEX IF EXISTS "{schema}"."{index}"')
        await conn.execute("SET statement_timeout = '100ms'")
        try:
            with contextlib.suppress(asyncpg.QueryCanceledError):
                await conn.execute(
                    f'CREATE INDEX CONCURRENTLY "{index}" ON "{schema}"."{table}" (id)'
                )
        finally:
            await conn.execute("RESET statement_timeout")
        if await _index_validity(conn, schema, index) is False:
            return
    pytest.fail(f"could not stage an INVALID index {schema}.{index} via statement_timeout")


# ── Non-transactional path: concurrently works ──────────────────────────────


async def test_no_transaction_migration_runs_create_index_concurrently(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = f"mig_nt_cc_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.01.00_01",
            "post",
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".nt_jobs_queue_idx;\n'
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_jobs_queue_idx "
            'ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [m.key]
        assert any(e.get("event") == "migration-no-transaction" for e in captured), (
            "applying a migration outside a transaction must be logged"
        )
        # A concurrent build cannot run inside a transaction block - success
        # here proves the migration ran outside one, and left a valid index.
        assert await _index_validity(conn, schema, "nt_jobs_queue_idx") is True
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m.key] is False
        # Every bundled migration records the transaction state its own file
        # declares (transactional ones True; the bundle's allowlisted
        # no-transaction drop is recorded False, exactly as it ran).
        bundled = {x.key: x.use_transaction for x in real}
        assert {key: ledger[key] for key in bundled} == bundled
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_apply_pending_locked_applies_no_transaction_migration(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The startup path (--migrate / TASKQ_MIGRATE_ON_START) holds a session
    advisory lock - not a transaction - so CONCURRENTLY still works.

    The synthetic is a ``pre``-phase migration on purpose:
    ``apply_pending_locked`` deliberately defaults to ``phase="pre"`` - the
    post phase stays behind the operator's explicit ``taskq migrate up
    --phase post`` because a startup event is nobody's decision to close the
    rolling-deploy overlap window - so the startup path's no-transaction
    mechanics are driven exactly as production reaches them.
    """
    schema = f"mig_nt_lock_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.02.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_locked_idx "
            'ON "{schema}".jobs (status);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])
    finally:
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    async def _factory() -> asyncpg.Connection:
        return await asyncpg.connect(pg_dsn)

    try:
        applied = await migrate_mod.apply_pending_locked(schema=schema, conn_factory=_factory)
        assert [x.key for x in applied] == [m.key]

        conn = await asyncpg.connect(pg_dsn)
        try:
            assert await _index_validity(conn, schema, "nt_locked_idx") is True
            ledger = await _ledger_transactions(conn, schema)
            assert ledger[m.key] is False
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)
    finally:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)


# ── Directive parsing end-to-end (real discover()) ─────────────────────────


async def test_discover_directive_parsing_applies_end_to_end(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Every other test here hand-sets ``use_transaction=False``, so the
    directive-parsing path itself was never exercised against a real DB. This
    test goes through the REAL ``discover()``: the synthetic file carries the
    directive WITH a trailing note (the common real-world form), and the
    migration must be applied non-transactionally based on that parse alone."""
    schema = f"mig_nt_disc_{new_base62()}".lower()
    # Resolve and copy the bundled *.sql files before patching
    # resources.files - apply_pending re-discovers on every call, so the
    # patched dir must contain the full bundled set plus the synthetic file.
    real_dir = resources.files("taskq.migrations")
    for entry in real_dir.iterdir():
        if entry.is_file() and entry.name.endswith(".sql"):
            (tmp_path / entry.name).write_bytes(entry.read_bytes())
    synth_name = "90.05.00_01_post_directive_file.sql"
    (tmp_path / synth_name).write_text(
        "-- taskq:no-transaction - CIC cannot run inside a transaction\n"
        'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".nt_discovered_idx;\n'
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_discovered_idx "
        'ON "{schema}".jobs (queue);\n',
        encoding="utf-8",
    )
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        # Bootstrap via the real package dir; only then patch, so the
        # synthetic file is applied from the patched discovery below.
        await _bootstrap(conn, schema)
        # Patch the importlib.resources module the discover() implementation
        # reads (migrate_mod.resources is this same module object) - reached
        # via this file's own import rather than through taskq.migrate,
        # which does not export it.
        monkeypatch.setattr(resources, "files", lambda _pkg: tmp_path)

        applied = await migrate_mod.apply_pending(conn, schema=schema)

        # Parsed from the file - not hand-set. Asserted after apply_pending
        # so a parsing regression surfaces as its DB-level symptom
        # (ActiveSQLTransactionError above) rather than a local assert.
        m = next(x for x in migrate_mod.discover() if x.filename == synth_name)
        assert m.use_transaction is False, "directive must be parsed from the file"
        assert [x.key for x in applied] == [m.key]
        assert await _index_validity(conn, schema, "nt_discovered_idx") is True
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m.key] is False
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


# ── Default path: still transactional ───────────────────────────────────────


async def test_transactional_migration_rejects_concurrently(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A migration without the directive still runs inside a transaction, so
    Postgres rejects CREATE INDEX CONCURRENTLY - pinning that the default
    wrapper is intact and that the directive is what unlocks it."""
    schema = f"mig_nt_txcc_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.03.00_01",
            "post",
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_blocked_idx ON "{schema}".jobs (queue);\n',
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with pytest.raises(asyncpg.ActiveSQLTransactionError):
            await migrate_mod.apply_pending(conn, schema=schema)

        assert await _index_validity(conn, schema, "nt_blocked_idx") is None
        assert m.key not in await migrate_mod.list_applied(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_transactional_migration_rolls_back_on_failure(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression guard for the default path: a failure mid-file rolls back
    the whole migration - the table from the first statement must not persist."""
    schema = f"mig_nt_txrb_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.04.00_01",
            "post",
            'CREATE TABLE "{schema}".nt_rolled_back (id int);\nTHIS IS NOT VALID SQL;\n',
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with pytest.raises(asyncpg.PostgresSyntaxError):
            await migrate_mod.apply_pending(conn, schema=schema)

        table_exists = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = $1 AND table_name = 'nt_rolled_back'
            )
            """,
            schema,
        )
        assert table_exists is False, "transactional migration must roll back fully"
        assert m.key not in await migrate_mod.list_applied(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


# ── Non-transactional failure modes ─────────────────────────────────────────


async def test_failed_no_transaction_migration_is_not_recorded_but_effects_persist(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The distinguishing failure mode: statements before the failure commit
    independently (no rollback), yet the ledger records nothing - completion
    is recorded only after every statement succeeds."""
    schema = f"mig_nt_fail_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.05.00_01",
            "post",
            "-- taskq:no-transaction\n"
            'CREATE TABLE "{schema}".nt_partial (id int);\n'
            "SELECT nonexistent_function_xyz();\n",
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with pytest.raises(asyncpg.UndefinedFunctionError):
            await migrate_mod.apply_pending(conn, schema=schema)

        table_exists = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = $1 AND table_name = 'nt_partial'
            )
            """,
            schema,
        )
        assert table_exists is True, (
            "no transaction wrapper: the first statement must NOT roll back"
        )
        assert m.key not in await migrate_mod.list_applied(conn, schema), (
            "failed migration must not be marked applied"
        )
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_rerun_of_failed_no_transaction_migration_is_safe(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After a failed non-transactional apply, re-running an idempotent
    version of the same migration key succeeds and is recorded - without
    duplicating effects from the first, partial run."""
    schema = f"mig_nt_rerun_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        broken = _fake_migration(
            "90.06.00_01",
            "post",
            "-- taskq:no-transaction\n"
            'CREATE TABLE IF NOT EXISTS "{schema}".nt_rerun (id int);\n'
            'INSERT INTO "{schema}".nt_rerun VALUES (1);\n'
            "SELECT nonexistent_function_xyz();\n",
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, broken])
        with pytest.raises(asyncpg.UndefinedFunctionError):
            await migrate_mod.apply_pending(conn, schema=schema)

        fixed = _fake_migration(
            "90.06.00_01",
            "post",
            "-- taskq:no-transaction\n"
            'CREATE TABLE IF NOT EXISTS "{schema}".nt_rerun (id int);\n'
            'INSERT INTO "{schema}".nt_rerun SELECT 1 '
            'WHERE NOT EXISTS (SELECT 1 FROM "{schema}".nt_rerun);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, fixed])
        applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [m.key for m in applied] == [fixed.key]
        assert fixed.key in await migrate_mod.list_applied(conn, schema)
        rows = await conn.fetch(f'SELECT id FROM "{schema}".nt_rerun')  # noqa: S608 # Why: schema is a test-generated identifier, not user input.
        assert [r["id"] for r in rows] == [1], (
            "first run's INSERT persisted; the idempotent re-run must not duplicate it"
        )
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_interrupted_concurrent_build_remedy_drop_and_rebuild(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An interrupted CREATE INDEX CONCURRENTLY leaves an INVALID index. The
    documented remedy - DROP INDEX CONCURRENTLY IF EXISTS then CREATE INDEX
    CONCURRENTLY IF not EXISTS in one non-transactional migration - replaces
    it with a valid index and is then recorded."""
    schema = f"mig_nt_inv_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await _stage_invalid_index(conn, schema, "nt_stage", "nt_stage_idx")

        m = _fake_migration(
            "90.07.00_01",
            "post",
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".nt_stage_idx;\n'
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_stage_idx "
            'ON "{schema}".nt_stage (id);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])
        applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [m.key]
        assert await _index_validity(conn, schema, "nt_stage_idx") is True, (
            "the remedy migration must replace the INVALID index with a valid one"
        )
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m.key] is False
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_list_invalid_indexes_reports_then_clears_staged_debris(pg_dsn: str) -> None:
    """The CLI's failure report leans on ``list_invalid_indexes``: after an
    interrupted CREATE INDEX CONCURRENTLY leaves an INVALID index behind, the
    helper must name it; once the debris is dropped, it must report nothing."""
    schema = f"mig_nt_lii_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await _bootstrap(conn, schema)
        await _stage_invalid_index(conn, schema, "lii_stage", "lii_stage_idx")

        assert await migrate_mod.list_invalid_indexes(conn, schema) == ["lii_stage_idx"]

        await conn.execute(f'DROP INDEX "{schema}".lii_stage_idx')
        assert await migrate_mod.list_invalid_indexes(conn, schema) == []
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_no_transaction_migration_rejects_transaction_control_statements(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """BEGIN/COMMIT inside a no-transaction file would re-open an explicit
    transaction on the caller's connection - defeating CONCURRENTLY and, on
    failure, leaving the connection in an aborted transaction. The runner
    rejects the file before executing anything."""
    schema = f"mig_nt_txctl_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.09.00_01",
            "post",
            "-- taskq:no-transaction\n"
            "BEGIN;\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_txctl_idx ON "{schema}".jobs (queue);\n'
            "COMMIT;\n",
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with pytest.raises(ValueError, match="transaction-control"):
            await migrate_mod.apply_pending(conn, schema=schema)

        assert await _index_validity(conn, schema, "nt_txctl_idx") is None, (
            "nothing must execute when the guard rejects the file"
        )
        assert m.key not in await migrate_mod.list_applied(conn, schema)
        # The caller's connection is untouched (no open/aborted transaction):
        assert await conn.fetchval("SELECT 1") == 1
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


# ── Ledger surfacing / upgrade path ─────────────────────────────────────────


async def test_runner_self_heals_ledger_column_and_backfills_default(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pre-upgrade deployments have a schema_migrations ledger without the
    use_transaction column. The runner adds it when recording the next
    migration; pre-existing rows backfill to true (they all ran inside a
    transaction), and new rows record how they actually ran."""
    schema = f"mig_nt_heal_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(
            f"""
            CREATE TABLE "{schema}".schema_migrations (
                version       text PRIMARY KEY,
                applied_at    timestamptz NOT NULL DEFAULT now(),
                checksum      text NOT NULL
            )
            """
        )
        await conn.execute(
            f'INSERT INTO "{schema}".schema_migrations (version, checksum) VALUES ($1, $2)',  # noqa: S608
            "00.00.00_01:pre",
            "0" * 64,
        )

        tx = _fake_migration(
            "90.08.00_01", "post", 'CREATE TABLE "{schema}".nt_heal_tx (id int);\n'
        )
        nt = _fake_migration(
            "90.08.00_02",
            "post",
            '-- taskq:no-transaction\nCREATE TABLE "{schema}".nt_heal_nt (id int);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [tx, nt])
        applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [m.key for m in applied] == [tx.key, nt.key]
        ledger = await _ledger_transactions(conn, schema)
        assert ledger == {
            "00.00.00_01:pre": True,
            tx.key: True,
            nt.key: False,
        }
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


# ── CLI failure report (end-to-end) ─────────────────────────────────────────


def test_migrate_up_cli_reports_failed_no_transaction_migration(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner requirement, end-to-end: a failed no-transaction ``migrate up``
    must itself report what failed, the state it left the schema in, and the
    one action to take - never a traceback, never a manual-inspection
    runbook. The partial table existing afterwards proves the report told
    the truth."""
    schema = f"mig_nt_cli_{new_base62()}".lower()

    async def _setup() -> list[Migration]:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
            return await _bootstrap(conn, schema)
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    real = asyncio.run(_setup())
    m = _fake_migration(
        "90.10.00_01",
        "post",
        "-- taskq:no-transaction\n"
        'CREATE TABLE "{schema}".nt_cli_persist (id int);\n'
        "THIS IS NOT VALID SQL;\n",
        use_transaction=False,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)

    # CliRunner runs in-process, so the monkeypatched discover and the env
    # vars apply to the real CLI; it is synchronous, so this test drives
    # async setup/verify/teardown through asyncio.run and must itself stay
    # sync (asyncpg connections are bound to the loop that created them -
    # one asyncio.run per phase, like conftest's _pg_admin).
    result = CliRunner().invoke(app, ["migrate", "up"])

    async def _table_exists() -> bool:
        conn = await asyncpg.connect(pg_dsn)
        try:
            return bool(
                await conn.fetchval(
                    """
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = $1 AND table_name = 'nt_cli_persist'
                    )
                    """,
                    schema,
                )
            )
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    async def _cleanup() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    try:
        assert result.exit_code == 1
        plain = plain_cli_output(result.output)
        assert m.filename in plain
        assert "WITHOUT a transaction" in plain
        assert "NOT recorded" in plain
        assert "taskq migrate up" in plain
        assert "Traceback" not in plain
        assert asyncio.run(_table_exists()) is True, (
            "the first statement must remain applied - the report said so"
        )
    finally:
        asyncio.run(_cleanup())


# ── apply_pending_locked startup failure self-diagnosis ──────────────────────


async def test_apply_pending_locked_failure_self_diagnoses(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner requirement, startup path: a migration failing under
    ``apply_pending_locked`` (worker/UI startup) must abort with the same
    self-diagnosis the CLI prints - which migration failed, the partial
    state it left, the INVALID indexes it found, and the single action -
    joined into one greppable SystemExit line, never a raw traceback.

    The failing synthetic is ``pre``-phase on purpose:
    ``apply_pending_locked`` deliberately defaults to ``phase="pre"`` (the
    post phase stays behind the operator's explicit ``taskq migrate up
    --phase post``), so the startup failure path is driven exactly as
    production reaches it.
    """
    schema = f"mig_nt_se_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await _stage_invalid_index(conn, schema, "se_stage", "se_stage_idx")

        m = _fake_migration(
            "90.11.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            'CREATE TABLE "{schema}".se_persist (id int);\n'
            "THIS IS NOT VALID SQL;\n",
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        async def _conn_factory() -> asyncpg.Connection:
            return await asyncpg.connect(pg_dsn)

        with pytest.raises(SystemExit) as excinfo:
            await migrate_mod.apply_pending_locked(schema=schema, conn_factory=_conn_factory)
        message = str(excinfo.value)
        assert "migration failed, aborting startup" in message
        assert m.filename in message
        assert "WITHOUT a transaction" in message
        assert "NOT recorded" in message
        assert f'INVALID index(es) in schema "{schema}": se_stage_idx' in message
        assert "restart is safe" in message
        assert "\n" not in message, "the startup report must be one greppable line"
        assert "Traceback" not in message
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


# ── Concurrent index mode: multi-applier race, live writes, recovery ────────


async def test_concurrent_appliers_boot_race_create_index_concurrently_without_deadlock(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Eight barrier-started appliers racing on a populated schema with a
    pending CREATE INDEX CONCURRENTLY migration all succeed with zero
    deadlocks, exact-once apply, a valid index, and zero INVALID debris."""
    schema = f"mig_nt_race8_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE TABLE "{schema}".race_items AS SELECT generate_series(1, 100000) AS id'
        )
        m = _fake_migration(
            "90.20.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS race_items_id_idx "
            'ON "{schema}".race_items (id);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        applier_count = 8
        barrier = asyncio.Barrier(applier_count)

        async def _run_one() -> list[Migration]:
            c = await asyncpg.connect(pg_dsn)
            try:
                await barrier.wait()
                return await migrate_mod.apply_pending_locked(
                    conn=c, schema=schema, lock_timeout=60.0
                )
            finally:
                await close_conn_bounded(c, "migrate-race8", 5.0)

        results = await asyncio.gather(*(_run_one() for _ in range(applier_count)))
        counts = sorted(len(applied) for applied in results)
        assert counts == [0] * (applier_count - 1) + [1], (
            f"expected exact-once apply across {applier_count} racers, got {counts}"
        )
        assert await _index_validity(conn, schema, "race_items_id_idx") is True
        assert await migrate_mod.list_invalid_indexes(conn, schema) == []
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m.key] is False
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_concurrent_index_build_allows_live_writers_to_commit_continuously(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live INSERT/UPDATE writers with a 500ms lock_timeout commit continuously
    while a concurrent index build is provably in flight, and telemetry emits
    started + completed."""
    schema = f"mig_nt_live_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    writer_conn = await asyncpg.connect(pg_dsn)
    blocker_conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE TABLE "{schema}".live_items (id bigint PRIMARY KEY, payload text NOT NULL)'
        )
        await conn.execute(
            f'INSERT INTO "{schema}".live_items (id, payload) '  # noqa: S608  # Why: schema is a test-generated identifier.
            "SELECT g, repeat('x', 40) FROM generate_series(1, 500) AS g"
        )
        m = _fake_migration(
            "90.21.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS live_items_payload_idx "
            'ON "{schema}".live_items (payload);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        migrator_pid = await conn.fetchval("SELECT pg_backend_pid()")
        # Hold an open ROW EXCLUSIVE transaction on row 1 so CREATE INDEX
        # CONCURRENTLY pauses deterministically in its snapshot-wait phase while
        # remaining compatible with concurrent INSERT/UPDATE on other rows. If a
        # blocking plain CREATE INDEX ran instead, its queued SHARE lock would
        # stall writer_conn behind blocker_conn and trip the 500ms lock_timeout.
        blocker_tx = blocker_conn.transaction()
        await blocker_tx.start()
        try:
            await blocker_conn.execute(
                f'UPDATE "{schema}".live_items SET payload = payload WHERE id = 1'  # noqa: S608  # Why: schema is a test-generated identifier.
            )
            with structlog.testing.capture_logs() as captured:
                build_task = asyncio.create_task(migrate_mod.apply_pending(conn, schema=schema))
                try:
                    # Wait until PostgreSQL reports CREATE INDEX CONCURRENTLY in flight.
                    async with asyncio.timeout(10):
                        while True:
                            if build_task.done():
                                await build_task  # surface any failure immediately
                                pytest.fail(
                                    "index build finished before in-flight progress was observed"
                                )
                            in_flight = await writer_conn.fetchval(
                                """
                                SELECT command
                                FROM pg_stat_progress_create_index
                                WHERE pid = $1
                                """,
                                migrator_pid,
                            )
                            if in_flight == "CREATE INDEX CONCURRENTLY":
                                break
                            await asyncio.sleep(0.01)

                    await writer_conn.execute("SET lock_timeout = '500ms'")
                    writes_committed = 0
                    for next_id in range(300000, 300005):
                        await writer_conn.execute(
                            f'INSERT INTO "{schema}".live_items (id, payload) VALUES ($1, $2)',  # noqa: S608  # Why: schema is a test-generated identifier.
                            next_id,
                            f"live-{next_id}",
                        )
                        await writer_conn.execute(
                            f'UPDATE "{schema}".live_items SET payload = $1 WHERE id = $2',  # noqa: S608  # Why: schema is a test-generated identifier.
                            f"updated-{next_id}",
                            next_id,
                        )
                        writes_committed += 1

                    assert writes_committed == 5
                    assert not build_task.done(), (
                        "concurrent index build must still be in flight while writers committed"
                    )
                    assert await migrate_mod.list_invalid_indexes(writer_conn, schema) == [], (
                        "an active in-flight CREATE INDEX CONCURRENTLY build must not be "
                        "reported as orphaned INVALID index debris"
                    )
                finally:
                    await blocker_tx.rollback()
                async with asyncio.timeout(15):
                    applied = await build_task
        except BaseException:
            if blocker_conn.is_in_transaction():
                await blocker_tx.rollback()
            raise

        assert [x.key for x in applied] == [m.key]
        assert await _index_validity(conn, schema, "live_items_payload_idx") is True
        committed_count = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".live_items WHERE id >= 300000'  # noqa: S608  # Why: schema is a test-generated identifier.
        )
        assert committed_count == 5

        started_events = [
            e for e in captured if e.get("event") == "migration-concurrent-index-started"
        ]
        completed_events = [
            e for e in captured if e.get("event") == "migration-concurrent-index-completed"
        ]
        assert len(started_events) == 1
        assert started_events[0]["mode"] == "concurrent"
        assert len(completed_events) == 1
        assert completed_events[0]["log_level"] == "info"
        assert completed_events[0]["outcome"] == "ok"
        assert isinstance(completed_events[0]["duration_ms"], float)
    finally:
        await close_conn_bounded(blocker_conn, "migrate-live-blocker", 5.0)
        await close_conn_bounded(writer_conn, "migrate-live-writer", 5.0)
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_concurrent_index_build_respects_ddl_lock_timeout_without_claiming_rollback(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A conflicting ACCESS EXCLUSIVE locker trips MigrationLockTimeoutError
    with rolled_back=False within ddl_lock_timeout, leaves the ledger
    unwritten, and still emits completed telemetry with outcome='failed'."""
    schema = f"mig_nt_ltimeout_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    locker = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.22.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_locked_idx "
            'ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        locker_tx = locker.transaction()
        await locker_tx.start()
        try:
            await locker.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')
            with (
                structlog.testing.capture_logs() as captured,
                pytest.raises(migrate_mod.MigrationLockTimeoutError) as exc_info,
            ):
                async with asyncio.timeout(15):
                    await migrate_mod.apply_pending(conn, schema=schema, ddl_lock_timeout=0.5)
        finally:
            await locker_tx.rollback()

        err = exc_info.value
        assert err.rolled_back is False
        assert "The migration rolled back and nothing was applied." not in str(err)
        assert "WITHOUT a transaction" in str(err)
        assert m.key not in await migrate_mod.list_applied(conn, schema)
        assert await conn.fetchval("SELECT current_setting('lock_timeout')") == "0"

        completed_events = [
            e for e in captured if e.get("event") == "migration-concurrent-index-completed"
        ]
        failed_events = [
            e for e in captured if e.get("event") == "migration-concurrent-index-failed"
        ]
        assert completed_events == []
        assert len(failed_events) == 1
        assert failed_events[0]["log_level"] == "warning"
        assert failed_events[0]["outcome"] == "failed"
        assert failed_events[0]["error_type"] == "MigrationLockTimeoutError"
        assert "ddl_lock_timeout" in str(failed_events[0]["error"])
    finally:
        await close_conn_bounded(locker, "migrate-locker", 5.0)
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_single_statement_concurrent_index_recovers_staged_invalid_index(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A single-statement CREATE INDEX CONCURRENTLY IF NOT EXISTS recovers a
    staged INVALID index automatically by dropping invalid debris first."""
    schema = f"mig_nt_healinv_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await _stage_invalid_index(conn, schema, "heal_stage", "heal_stage_idx")

        m = _fake_migration(
            "90.23.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS heal_stage_idx "
            'ON "{schema}".heal_stage (id);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [m.key]
        assert any(e.get("event") == "migration-dropping-invalid-index" for e in captured)
        assert await _index_validity(conn, schema, "heal_stage_idx") is True
        assert await migrate_mod.list_invalid_indexes(conn, schema) == []
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m.key] is False
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_single_statement_concurrent_index_preserves_existing_valid_index_oid(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A valid pre-built index (or crash-after-build-before-ledger) is never
    dropped: its exact pg_class.oid is preserved and the ledger records it."""
    schema = f"mig_nt_oid_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE INDEX CONCURRENTLY prebuilt_jobs_q_idx ON "{schema}".jobs (queue)'
        )
        oid_before = await conn.fetchval(
            """
            SELECT c.oid
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'prebuilt_jobs_q_idx'
            """,
            schema,
        )
        assert oid_before is not None

        m = _fake_migration(
            "90.24.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS prebuilt_jobs_q_idx "
            'ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [m.key]
        assert not any(e.get("event") == "migration-dropping-invalid-index" for e in captured)
        oid_after = await conn.fetchval(
            """
            SELECT c.oid
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'prebuilt_jobs_q_idx'
            """,
            schema,
        )
        assert oid_after == oid_before, "valid pre-existing index must never be dropped"
        assert m.key in await migrate_mod.list_applied(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_concurrent_index_refuses_same_name_on_different_table_without_dropping(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If an index with the same name already exists on a DIFFERENT table,
    pre-flight fails loudly without dropping the unrelated index."""
    schema = f"mig_nt_wrongtbl_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(f'CREATE TABLE "{schema}".other_tbl (id int)')
        await conn.execute(f'CREATE INDEX shared_collision_idx ON "{schema}".other_tbl (id)')

        m = _fake_migration(
            "90.25.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS shared_collision_idx "
            'ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with pytest.raises(RuntimeError, match="different table"):
            await migrate_mod.apply_pending(conn, schema=schema)

        assert await _index_validity(conn, schema, "shared_collision_idx") is True
        assert m.key not in await migrate_mod.list_applied(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_partitioned_table_concurrent_index_requires_fallback_directive(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A native PG partitioned table refuses CONCURRENTLY without
    -- taskq:hypertable-fallback=blocking and downgrades cleanly with it."""
    schema = f"mig_nt_part_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE TABLE "{schema}".part_events (id int NOT NULL, bucket int NOT NULL) '
            "PARTITION BY RANGE (bucket)"
        )
        await conn.execute(
            f'CREATE TABLE "{schema}".part_events_p0 '
            f'PARTITION OF "{schema}".part_events FOR VALUES FROM (0) TO (100)'
        )

        without_opt_in = _fake_migration(
            "90.26.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS part_events_id_idx "
            'ON "{schema}".part_events (id);\n',
            use_transaction=False,
            hypertable_fallback_blocking=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, without_opt_in])
        with pytest.raises(migrate_mod.HypertableConcurrentIndexError) as exc_info:
            await migrate_mod.apply_pending(conn, schema=schema)
        assert exc_info.value.reason == "partitioned_table"
        assert without_opt_in.key not in await migrate_mod.list_applied(conn, schema)

        with_opt_in = _fake_migration(
            "90.26.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=blocking\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS part_events_id_idx "
            'ON "{schema}".part_events (id);\n',
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, with_opt_in])
        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [with_opt_in.key]
        assert any(
            e.get("event") == "migration-concurrently-downgraded"
            and e.get("reason") == "partitioned_table"
            for e in captured
        )
        assert await _index_validity(conn, schema, "part_events_id_idx") is True
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[with_opt_in.key] is False
        stored_checksum = await conn.fetchval(
            f'SELECT checksum FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608
            with_opt_in.key,
        )
        assert stored_checksum == with_opt_in.checksum(schema)
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_apply_pending_rejects_open_transaction_before_running_earlier_migrations(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When a caller already holds an open transaction and pending migrations
    include any use_transaction=False migration, apply_pending fails fast
    before executing any earlier transactional migration or ledger write."""
    schema = f"mig_nt_intx_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        earlier_tx = _fake_migration(
            "90.27.00_01",
            "pre",
            'CREATE TABLE "{schema}".should_not_exist (id int);\n',
            use_transaction=True,
        )
        later_nt = _fake_migration(
            "90.27.00_02",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS never_built_idx "
            'ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, earlier_tx, later_nt])

        async with conn.transaction():
            with pytest.raises(ValueError, match="already inside a transaction"):
                await migrate_mod.apply_pending(conn, schema=schema)

        exists = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{schema}".should_not_exist'
        )
        assert exists is False
        applied = await migrate_mod.list_applied(conn, schema)
        assert earlier_tx.key not in applied
        assert later_nt.key not in applied
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_vanilla_pg_concurrent_index_issues_zero_timescaledb_catalog_queries(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Vanilla PostgreSQL detects extension absence once via pg_extension and
    never queries TimescaleDB metadata views or internal catalogs."""
    schema = f"mig_nt_van_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    queries: list[str] = []

    class _QueryAuditProxy:
        def __init__(self, inner: asyncpg.Connection) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> object:
            return getattr(self._inner, name)

        async def fetchval(self, sql: str, *args: object) -> object:
            queries.append(sql)
            return await self._inner.fetchval(sql, *args)

        async def fetchrow(self, sql: str, *args: object) -> object:
            queries.append(sql)
            return await self._inner.fetchrow(sql, *args)

        async def fetch(self, sql: str, *args: object) -> object:
            queries.append(sql)
            return await self._inner.fetch(sql, *args)

        async def execute(self, sql: str, *args: object) -> str:
            queries.append(sql)
            return await self._inner.execute(sql, *args)

    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        m = _fake_migration(
            "90.28.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=blocking\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS vanilla_jobs_q_idx "
            'ON "{schema}".jobs (queue);\n',
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        applied = await migrate_mod.apply_pending(
            _QueryAuditProxy(conn),  # type: ignore[arg-type]
            schema=schema,
        )
        assert [x.key for x in applied] == [m.key]
        assert not any(
            "_timescaledb_catalog" in q or "timescaledb_information" in q for q in queries
        ), f"vanilla PG must never query TimescaleDB catalogs/views: {queries}"
        ext_probes = [q for q in queries if "pg_catalog.pg_extension" in q]
        assert len(ext_probes) == 1
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


def test_migrate_status_cli_reports_staged_invalid_index(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end CLI check: `taskq migrate status` reports an INVALID index
    left behind in PostgreSQL."""
    schema = f"mig_nt_stinv_{new_base62()}".lower()

    async def _setup() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
            await _bootstrap(conn, schema)
            await _stage_invalid_index(conn, schema, "status_stage", "status_stage_idx")
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    async def _cleanup() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    asyncio.run(_setup())
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    try:
        result = CliRunner().invoke(app, ["migrate", "status"])
        assert result.exit_code == 1, result.output
        plain = plain_cli_output(result.output)
        assert f'INVALID index(es) in schema "{schema}": status_stage_idx' in plain
    finally:
        asyncio.run(_cleanup())


@pytest.mark.parametrize(
    ("columns_sql",),
    [
        pytest.param("(queue)", id="same_definition"),
        pytest.param("(queue, priority)", id="different_definition"),
    ],
)
async def test_legacy_drop_and_create_pair_fails_closed_when_valid_index_exists(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    columns_sql: str,
) -> None:
    """A combined ``DROP INDEX CONCURRENTLY IF EXISTS; CREATE INDEX CONCURRENTLY
    IF NOT EXISTS`` pair fails closed before executing any DDL or writing the
    ledger whenever an already-VALID index with that name exists on the target
    table — for both identical and differing definitions — leaving the existing
    index OID and definition untouched."""
    schema = f"mig_nt_legfail_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        index = "prebuilt_legacy_q_idx"
        await conn.execute(f'CREATE INDEX CONCURRENTLY {index} ON "{schema}".jobs (queue)')
        row_before = await conn.fetchrow(
            """
            SELECT c.oid, pg_get_indexdef(c.oid) AS indexdef
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            """,
            schema,
            index,
        )
        assert row_before is not None

        m = _fake_migration(
            "90.29.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".{index};\n'
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {index} "
            f'ON "{schema}".jobs {columns_sql};\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with pytest.raises(ValueError, match="DROP; CREATE") as exc_info:
            await migrate_mod.apply_pending(conn, schema=schema)

        exc = exc_info.value
        ctx = get_failure_context(exc)
        assert ctx is not None and ctx.is_guard_error is True
        action = ctx.guard_action
        assert isinstance(action, str)
        assert "pg_get_indexdef" in action
        assert f'DROP INDEX CONCURRENTLY "{schema}"."{index}"' in action
        assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS" in action
        assert "separate migrations" in action

        diag = await migrate_mod.diagnose_apply_failure(conn, schema, exc)
        assert diag.guard_rejected is True
        report = "\n".join(migrate_mod.render_apply_failure_lines(diag))
        assert "Nothing was executed" in report
        assert action in report

        row_after = await conn.fetchrow(
            """
            SELECT c.oid, pg_get_indexdef(c.oid) AS indexdef
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            """,
            schema,
            index,
        )
        assert row_after is not None
        assert row_after["oid"] == row_before["oid"]
        assert row_after["indexdef"] == row_before["indexdef"]
        assert await _index_validity(conn, schema, index) is True
        assert m.key not in await migrate_mod.list_applied(conn, schema)
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_legacy_drop_and_create_pair_succeeds_when_index_absent_or_invalid(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy ``DROP INDEX CONCURRENTLY IF EXISTS; CREATE INDEX CONCURRENTLY
    IF NOT EXISTS`` pair continues to succeed cleanly when the target index is
    absent or staged as INVALID debris."""
    schema = f"mig_nt_legok_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await _stage_invalid_index(conn, schema, "legacy_stage", "legacy_invalid_idx")

        m_absent = _fake_migration(
            "90.29.01_01",
            "pre",
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".legacy_absent_idx;\n'
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS legacy_absent_idx ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        m_invalid = _fake_migration(
            "90.29.02_01",
            "pre",
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".legacy_invalid_idx;\n'
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS legacy_invalid_idx ON "{schema}".legacy_stage (id);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m_absent, m_invalid])

        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [m_absent.key, m_invalid.key]
        assert any(
            e.get("event") == "migration-dropping-invalid-index"
            and e.get("index") == "legacy_invalid_idx"
            for e in captured
        )
        assert await _index_validity(conn, schema, "legacy_absent_idx") is True
        assert await _index_validity(conn, schema, "legacy_invalid_idx") is True
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m_absent.key] is False
        assert ledger[m_invalid.key] is False
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_partitioned_table_downgraded_invalid_debris_recovery_and_committed_drop_diagnosis(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a partitioned table downgraded via ``-- taskq:hypertable-fallback=blocking``:

    1. Staged INVALID partitioned-index debris (``CREATE INDEX ... ON ONLY``) is
       dropped by preflight and rebuilt cleanly into a valid index.
    2. When the subsequent transactional build hits ``ddl_lock_timeout`` after
       preflight committed dropping INVALID debris, ``MigrationLockTimeoutError``
       reports ``rolled_back=True`` and ``prior_preflight_drop_committed=True``,
       diagnosis renders the committed-preflight-drop state, and re-running
       after unlocking builds cleanly.
    """
    schema = f"mig_nt_pinv_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    locker = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE TABLE "{schema}".part_inv_events (id int NOT NULL, bucket int NOT NULL) '
            "PARTITION BY RANGE (bucket)"
        )
        await conn.execute(
            f'CREATE TABLE "{schema}".part_inv_events_p0 '
            f'PARTITION OF "{schema}".part_inv_events FOR VALUES FROM (0) TO (100)'
        )

        # 1. Direct clean recovery of a staged INVALID partitioned index.
        await conn.execute(
            f'CREATE INDEX part_inv_heal_idx ON ONLY "{schema}".part_inv_events (id)'
        )
        assert await _index_validity(conn, schema, "part_inv_heal_idx") is False

        m_heal = _fake_migration(
            "90.31.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=blocking\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS part_inv_heal_idx "
            'ON "{schema}".part_inv_events (id);\n',
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m_heal])

        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [m_heal.key]
        assert any(
            e.get("event") == "migration-dropping-invalid-index"
            and e.get("index") == "part_inv_heal_idx"
            for e in captured
        )
        assert any(
            e.get("event") == "migration-concurrently-downgraded"
            and e.get("reason") == "partitioned_table"
            for e in captured
        )
        assert await _index_validity(conn, schema, "part_inv_heal_idx") is True

        # 2. Preflight commits dropping INVALID debris, then the subsequent
        # transactional build times out on a real ACCESS EXCLUSIVE lock.
        await conn.execute(
            f'CREATE INDEX part_inv_timeout_idx ON ONLY "{schema}".part_inv_events (id)'
        )
        assert await _index_validity(conn, schema, "part_inv_timeout_idx") is False

        m_timeout = _fake_migration(
            "90.31.01_01",
            "pre",
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=blocking\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS part_inv_timeout_idx "
            'ON "{schema}".part_inv_events (id);\n',
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m_heal, m_timeout])

        locker_tx = locker.transaction()
        lock_acquired = False

        class _LockAfterPreflightDropProxy:
            """Delegate every call to real PG; acquire ACCESS EXCLUSIVE on the
            partitioned table just before the downgraded CREATE INDEX runs (after
            preflight's DROP INDEX transaction has committed)."""

            def __init__(self, inner: asyncpg.Connection) -> None:
                self._inner = inner

            def __getattr__(self, name: str) -> object:
                return getattr(self._inner, name)

            async def execute(self, sql: str, *args: object) -> str:
                nonlocal lock_acquired
                if not lock_acquired and "CREATE INDEX IF NOT EXISTS part_inv_timeout_idx" in sql:
                    await locker_tx.start()
                    await locker.execute(
                        f'LOCK TABLE "{schema}".part_inv_events IN ACCESS EXCLUSIVE MODE'
                    )
                    lock_acquired = True
                return await self._inner.execute(sql, *args)

        try:
            with pytest.raises(migrate_mod.MigrationLockTimeoutError) as lock_exc:
                async with asyncio.timeout(15):
                    await migrate_mod.apply_pending(
                        _LockAfterPreflightDropProxy(conn),  # type: ignore[arg-type]
                        schema=schema,
                        ddl_lock_timeout=0.3,
                    )
        finally:
            if lock_acquired:
                await locker_tx.rollback()

        err = lock_exc.value
        assert lock_acquired is True
        assert err.rolled_back is True
        assert err.prior_preflight_drop_committed is True
        assert (
            "earlier preflight transaction already dropped the pre-existing INVALID index debris"
            in str(err)
        )
        assert await _index_validity(conn, schema, "part_inv_timeout_idx") is None
        assert m_timeout.key not in await migrate_mod.list_applied(conn, schema)

        diag = await migrate_mod.diagnose_apply_failure(conn, schema, err)
        assert diag.ran_in_transaction is True
        assert diag.preflight_drop_committed is True
        report = "\n".join(migrate_mod.render_apply_failure_lines(diag))
        assert "earlier preflight transaction already dropped" in report
        assert "WITHOUT a transaction" not in report

        # Re-run after unlocking rebuilds validly and records the ledger.
        reapplied = await migrate_mod.apply_pending(conn, schema=schema)
        assert [x.key for x in reapplied] == [m_timeout.key]
        assert await _index_validity(conn, schema, "part_inv_timeout_idx") is True
    finally:
        await close_conn_bounded(locker, "migrate-locker", 5.0)
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_partitioned_table_concurrent_drop_requires_fallback_and_rolls_back_on_lock_timeout(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent ``DROP INDEX CONCURRENTLY`` targeting a partitioned parent
    fails closed without ``-- taskq:hypertable-fallback=blocking``, downgrades
    the whole file transactionally with it, reports ``rolled_back=True`` when
    a lock timeout aborts that transaction, and drops all targets + records
    the ledger once unlocked."""
    schema = f"mig_nt_pdrop_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    locker = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE TABLE "{schema}".part_drop_events (id int NOT NULL, bucket int NOT NULL) '
            "PARTITION BY RANGE (bucket)"
        )
        await conn.execute(
            f'CREATE TABLE "{schema}".part_drop_events_p0 '
            f'PARTITION OF "{schema}".part_drop_events FOR VALUES FROM (0) TO (100)'
        )
        await conn.execute(
            f'CREATE INDEX part_drop_events_id_idx ON "{schema}".part_drop_events (id)'
        )
        await conn.execute(f'CREATE INDEX regular_jobs_drop_idx ON "{schema}".jobs (queue)')

        drop_sql = (
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".regular_jobs_drop_idx;\n'
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".part_drop_events_id_idx;\n'
        )
        without_opt_in = _fake_migration(
            "90.30.00_01",
            "post",
            drop_sql,
            use_transaction=False,
            hypertable_fallback_blocking=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, without_opt_in])

        with pytest.raises(migrate_mod.HypertableConcurrentIndexError) as exc_info:
            await migrate_mod.apply_pending(conn, schema=schema)
        assert exc_info.value.reason == "partitioned_table"
        assert exc_info.value.table_name == "part_drop_events"
        assert exc_info.value.index_name == "part_drop_events_id_idx"
        assert without_opt_in.key not in await migrate_mod.list_applied(conn, schema)
        assert await _index_validity(conn, schema, "regular_jobs_drop_idx") is True
        assert await _index_validity(conn, schema, "part_drop_events_id_idx") is True

        diag_refused = await migrate_mod.diagnose_apply_failure(conn, schema, exc_info.value)
        assert diag_refused.guard_rejected is True
        refused_report = "\n".join(migrate_mod.render_apply_failure_lines(diag_refused))
        assert "Nothing was executed" in refused_report
        assert "-- taskq:hypertable-fallback=blocking" in refused_report

        with_opt_in = _fake_migration(
            "90.30.00_01",
            "post",
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=blocking\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".regular_jobs_drop_idx;\n'
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".part_drop_events_id_idx;\n',
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, with_opt_in])

        # Under a held ACCESS EXCLUSIVE lock on the partitioned parent, the
        # whole downgraded drop transaction rolls back cleanly.
        locker_tx = locker.transaction()
        await locker_tx.start()
        try:
            await locker.execute(f'LOCK TABLE "{schema}".part_drop_events IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(migrate_mod.MigrationLockTimeoutError) as lock_exc:
                async with asyncio.timeout(15):
                    await migrate_mod.apply_pending(conn, schema=schema, ddl_lock_timeout=0.5)
        finally:
            await locker_tx.rollback()

        assert lock_exc.value.rolled_back is True
        assert lock_exc.value.prior_preflight_drop_committed is False
        assert "rolled back and nothing was applied" in str(lock_exc.value)
        assert with_opt_in.key not in await migrate_mod.list_applied(conn, schema)
        assert await _index_validity(conn, schema, "regular_jobs_drop_idx") is True, (
            "mixed drop file downgraded transactionally must roll back earlier drops too"
        )
        assert await _index_validity(conn, schema, "part_drop_events_id_idx") is True

        diag_timeout = await migrate_mod.diagnose_apply_failure(conn, schema, lock_exc.value)
        assert diag_timeout.ran_in_transaction is True
        timeout_report = "\n".join(migrate_mod.render_apply_failure_lines(diag_timeout))
        assert "It ran in a transaction and rolled back" in timeout_report
        assert "WITHOUT a transaction" not in timeout_report

        with structlog.testing.capture_logs() as captured:
            applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert [x.key for x in applied] == [with_opt_in.key]
        assert any(
            e.get("event") == "migration-concurrently-downgraded"
            and e.get("reason") == "partitioned_table"
            and e.get("index") == "part_drop_events_id_idx"
            for e in captured
        )
        assert await _index_validity(conn, schema, "regular_jobs_drop_idx") is None
        assert await _index_validity(conn, schema, "part_drop_events_id_idx") is None
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[with_opt_in.key] is False
        stored_checksum = await conn.fetchval(
            f'SELECT checksum FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608
            with_opt_in.key,
        )
        assert stored_checksum == with_opt_in.checksum(schema)
    finally:
        await close_conn_bounded(locker, "migrate-locker", 5.0)
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


@pytest.mark.parametrize(
    ("include_preceding_drop", "index_name"),
    [
        pytest.param(False, "jobs_sue_single_idx", id="single-statement-create"),
        pytest.param(True, "jobs_sue_pair_idx", id="legacy-drop-create-pair"),
    ],
)
async def test_concurrent_index_postflight_verification_succeeds_under_share_update_exclusive(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    include_preceding_drop: bool,
    index_name: str,
) -> None:
    """After ``CREATE INDEX CONCURRENTLY`` commits, post-flight verification
    reads ``pg_index`` without acquiring ``SHARE UPDATE EXCLUSIVE`` on the
    target table, so a concurrent session holding ``SHARE UPDATE EXCLUSIVE``
    (e.g. autovacuum, ``ANALYZE``, or concurrent DDL) cannot cause a post-flight
    lock timeout or roll back the ledger insert — for both single-statement
    creates and legacy ``DROP; CREATE`` pairs."""
    schema = f"mig_nt_sue_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    locker = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        drop_line = (
            f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".{index_name};\n'
            if include_preceding_drop
            else ""
        )
        m = _fake_migration(
            "90.33.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            f"{drop_line}"
            f'CREATE INDEX CONCURRENTLY IF NOT EXISTS {index_name} ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        locker_tx = locker.transaction()
        lock_acquired = False

        class _HoldShareUpdateExclusiveAfterBuildProxy:
            """Delegate every call to real PG; immediately after the committed
            ``CREATE INDEX CONCURRENTLY`` returns and before post-flight
            verification starts, hold ``SHARE UPDATE EXCLUSIVE`` on the target
            table from a second session."""

            def __init__(self, inner: asyncpg.Connection) -> None:
                self._inner = inner

            def __getattr__(self, name: str) -> object:
                return getattr(self._inner, name)

            async def execute(self, sql: str, *args: object) -> str:
                nonlocal lock_acquired
                result = await self._inner.execute(sql, *args)
                if (
                    not lock_acquired
                    and f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {index_name}" in sql
                ):
                    await locker_tx.start()
                    await locker.execute(
                        f'LOCK TABLE "{schema}".jobs IN SHARE UPDATE EXCLUSIVE MODE'
                    )
                    lock_acquired = True
                return result

        try:
            async with asyncio.timeout(15):
                applied = await migrate_mod.apply_pending(
                    _HoldShareUpdateExclusiveAfterBuildProxy(conn),  # type: ignore[arg-type]
                    schema=schema,
                    ddl_lock_timeout=0.3,
                )
        finally:
            if lock_acquired:
                await locker_tx.rollback()

        assert lock_acquired is True
        assert [x.key for x in applied] == [m.key]
        assert await _index_validity(conn, schema, index_name) is True
        assert m.key in await migrate_mod.list_applied(conn, schema)
    finally:
        await close_conn_bounded(locker, "migrate-locker", 5.0)
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)


async def test_preflight_refuses_dropping_in_flight_concurrent_index_build(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preflight must not classify an active in-flight ``CREATE INDEX CONCURRENTLY``
    build (present in ``pg_stat_progress_create_index``) as orphaned ``INVALID``
    debris: it refuses cleanly before issuing any DDL, leaves the live build
    running, reports pre-execution guard refusal truthfully, and once the build
    finishes a re-run of ``apply_pending`` succeeds without rebuilding."""
    schema = f"mig_nt_inflight_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    builder = await asyncpg.connect(pg_dsn)
    blocker = await asyncpg.connect(pg_dsn)
    blocker_tx = blocker.transaction()
    build_task: asyncio.Task[str] | None = None
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        await conn.execute(
            f'CREATE TABLE "{schema}".inflight_items (id bigint PRIMARY KEY, payload text NOT NULL)'
        )
        await conn.execute(
            f'INSERT INTO "{schema}".inflight_items (id, payload) '  # noqa: S608  # Why: schema is a test-generated identifier.
            "SELECT g, repeat('x', 40) FROM generate_series(1, 1000) AS g"
        )

        # Park an out-of-band CREATE INDEX CONCURRENTLY in WaitForOlderSnapshots:
        # the catalog row exists with indisvalid = false, but the build is live.
        await blocker_tx.start()
        await blocker.execute(
            f'UPDATE "{schema}".inflight_items SET payload = payload WHERE id = 1'  # noqa: S608  # Why: schema is a test-generated identifier.
        )
        builder_pid = await builder.fetchval("SELECT pg_backend_pid()")
        build_task = asyncio.create_task(
            builder.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS inflight_payload_idx "
                f'ON "{schema}".inflight_items (payload)'
            )
        )
        async with asyncio.timeout(15):
            while True:
                if build_task.done():
                    await build_task
                    pytest.fail("in-flight build finished before it could be observed")
                command = await conn.fetchval(
                    "SELECT command FROM pg_stat_progress_create_index WHERE pid = $1",
                    builder_pid,
                )
                if command == "CREATE INDEX CONCURRENTLY":
                    break
                await asyncio.sleep(0.01)

        assert await migrate_mod.list_invalid_indexes(conn, schema) == []

        m = _fake_migration(
            "90.41.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS inflight_payload_idx "
            'ON "{schema}".inflight_items (payload);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(RuntimeError, match="currently being built") as exc_info,
        ):
            async with asyncio.timeout(15):
                await migrate_mod.apply_pending(conn, schema=schema, ddl_lock_timeout=1.0)

        assert not any(e.get("event") == "migration-dropping-invalid-index" for e in captured), (
            f"preflight must not drop an active in-flight build: {captured}"
        )
        assert build_task is not None and not build_task.done(), (
            "the active in-flight build must remain running untouched"
        )
        assert "inflight_payload_idx" in str(exc_info.value)
        assert m.key not in await migrate_mod.list_applied(conn, schema)

        diag = await migrate_mod.diagnose_apply_failure(conn, schema, exc_info.value)
        assert diag.guard_rejected is True
        assert diag.failed_filename == m.filename
        report = "\n".join(migrate_mod.render_apply_failure_lines(diag))
        assert "Nothing was executed" in report
        assert "statements before the failure remain applied" not in report
        assert "wait for the active index build" in report
        assert "inflight_payload_idx" in report

        # Release the blocker so the out-of-band build finishes cleanly.
        await blocker_tx.rollback()
        async with asyncio.timeout(20):
            await build_task
        build_task = None

        oid_before = await conn.fetchval(
            """
            SELECT c.oid
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'inflight_payload_idx'
            """,
            schema,
        )
        assert oid_before is not None
        assert await _index_validity(conn, schema, "inflight_payload_idx") is True

        # Re-run now converges cleanly without dropping or rebuilding the index.
        applied = await migrate_mod.apply_pending(conn, schema=schema)
        assert [x.key for x in applied] == [m.key]
        oid_after = await conn.fetchval(
            """
            SELECT c.oid
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'inflight_payload_idx'
            """,
            schema,
        )
        assert oid_after == oid_before
        assert await _index_validity(conn, schema, "inflight_payload_idx") is True
    finally:
        if blocker.is_in_transaction():
            await blocker_tx.rollback()
        if build_task is not None:
            with contextlib.suppress(BaseException):
                async with asyncio.timeout(20):
                    await build_task
        await close_conn_bounded(blocker, "inflight-blocker", 5.0)
        await close_conn_bounded(builder, "inflight-builder", 5.0)
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "inflight-migrator", 5.0)


def test_list_invalid_indexes_and_status_exclude_staged_partitioned_parent_index(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deliberately staged partitioned parent indexes (``CREATE INDEX ... ON ONLY``,
    ``relkind = 'I'``, ``indisvalid = false``) are excluded from
    ``list_invalid_indexes`` and ``taskq migrate status`` while genuine regular-table
    ``INVALID`` debris is still reported."""
    schema = f"mig_nt_partonly_{new_base62()}".lower()

    async def _setup_and_check_catalog() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
            await _bootstrap(conn, schema)
            await conn.execute(
                f'CREATE TABLE "{schema}".part_staged (id int NOT NULL, bucket int NOT NULL) '
                "PARTITION BY RANGE (bucket)"
            )
            await conn.execute(
                f'CREATE TABLE "{schema}".part_staged_p0 '
                f'PARTITION OF "{schema}".part_staged FOR VALUES FROM (0) TO (100)'
            )
            await conn.execute(
                f'CREATE INDEX staged_parent_only_idx ON ONLY "{schema}".part_staged (id)'
            )
            row = await conn.fetchrow(
                """
                SELECT c.relkind::text AS relkind, ix.indisvalid
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
                WHERE n.nspname = $1 AND c.relname = 'staged_parent_only_idx'
                """,
                schema,
            )
            assert row is not None
            assert row["relkind"] == "I"
            assert row["indisvalid"] is False

            # Staged partitioned parent index alone: must NOT be reported as orphaned debris.
            assert await migrate_mod.list_invalid_indexes(conn, schema) == []

            # Stage a genuine regular-table INVALID index alongside it to verify
            # positive detection still fires while the partitioned parent stays excluded.
            await _stage_invalid_index(conn, schema, "real_debris_tbl", "real_debris_idx")
            assert await migrate_mod.list_invalid_indexes(conn, schema) == ["real_debris_idx"]
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    async def _cleanup() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await close_conn_bounded(conn, "migrate-no-tx", 5.0)

    asyncio.run(_setup_and_check_catalog())
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    try:
        result = CliRunner().invoke(app, ["migrate", "status"])
        assert result.exit_code == 1, result.output
        plain = plain_cli_output(result.output)
        assert f'INVALID index(es) in schema "{schema}": real_debris_idx' in plain
        assert "staged_parent_only_idx" not in plain
    finally:
        asyncio.run(_cleanup())


async def test_legacy_drop_and_create_pair_crash_after_build_before_ledger_recovery(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exact crash-after-build / before-ledger recovery on a legacy ``DROP; CREATE`` pair:

    1. Build succeeds, then the run fails before recording ``schema_migrations``.
    2. Re-running fails closed (preserving the existing valid index untouched)
       and renders actionable operator instructions naming ``pg_get_indexdef``
       and ``DROP INDEX CONCURRENTLY``.
    3. Following those instructions (inspect + explicit ``DROP INDEX CONCURRENTLY``)
       and re-running ``apply_pending`` rebuilds the valid index and records the
       ledger row cleanly.
    """
    schema = f"mig_nt_legcrash_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        real = await _bootstrap(conn, schema)
        index = "legacy_crash_recovery_idx"
        m = _fake_migration(
            "90.42.00_01",
            "pre",
            "-- taskq:no-transaction\n"
            f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".{index};\n'
            f'CREATE INDEX CONCURRENTLY IF NOT EXISTS {index} ON "{schema}".jobs (queue);\n',
            use_transaction=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m])

        # 1. Simulate a crash right after CREATE INDEX CONCURRENTLY commits and
        # before the ledger insert commits.
        class _CrashBeforeLedgerProxy:
            def __init__(self, inner: asyncpg.Connection) -> None:
                self._inner = inner

            def __getattr__(self, name: str) -> object:
                return getattr(self._inner, name)

            async def execute(self, sql: str, *args: object) -> str:
                if "INSERT INTO" in sql and "schema_migrations" in sql:
                    raise RuntimeError("simulated disconnect before ledger commit")
                return await self._inner.execute(sql, *args)

        with pytest.raises(RuntimeError, match="simulated disconnect before ledger commit"):
            await migrate_mod.apply_pending(
                _CrashBeforeLedgerProxy(conn),  # type: ignore[arg-type]
                schema=schema,
            )

        assert await _index_validity(conn, schema, index) is True
        assert m.key not in await migrate_mod.list_applied(conn, schema)
        oid_after_crash = await conn.fetchval(
            """
            SELECT c.oid
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            """,
            schema,
            index,
        )
        assert oid_after_crash is not None

        # 2. Re-run fails closed and preserves the valid index untouched.
        with pytest.raises(ValueError, match="DROP; CREATE") as exc_info:
            await migrate_mod.apply_pending(conn, schema=schema)

        diag = await migrate_mod.diagnose_apply_failure(conn, schema, exc_info.value)
        assert diag.guard_rejected is True
        report = "\n".join(migrate_mod.render_apply_failure_lines(diag))
        assert "Nothing was executed" in report
        assert f'SELECT pg_get_indexdef(\'"{schema}"."{index}"\'::regclass)' in report
        assert f'DROP INDEX CONCURRENTLY "{schema}"."{index}"' in report

        oid_after_refusal = await conn.fetchval(
            """
            SELECT c.oid
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            """,
            schema,
            index,
        )
        assert oid_after_refusal == oid_after_crash
        assert m.key not in await migrate_mod.list_applied(conn, schema)

        # 3. Follow the documented operator recovery steps verbatim and re-run.
        indexdef = await conn.fetchval(
            f'SELECT pg_get_indexdef(\'"{schema}"."{index}"\'::regclass)'
        )
        assert isinstance(indexdef, str) and index in indexdef
        await conn.execute(f'DROP INDEX CONCURRENTLY "{schema}"."{index}"')

        applied = await migrate_mod.apply_pending(conn, schema=schema)
        assert [x.key for x in applied] == [m.key]
        assert await _index_validity(conn, schema, index) is True
        ledger = await _ledger_transactions(conn, schema)
        assert ledger[m.key] is False
    finally:
        await _drop_schema(conn, schema)
        await close_conn_bounded(conn, "migrate-no-tx", 5.0)
