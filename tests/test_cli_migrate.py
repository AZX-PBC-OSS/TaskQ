"""Tests for taskq migrate CLI subcommand: status and up."""

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import asyncpg
import pytest
from asyncpg.serverversion import split_server_version_string
from typer.testing import CliRunner

import taskq._cli_common as cli_common_mod
import taskq.cli as cli_mod
from taskq._migrate_concurrent import attach_failure_context
from taskq.cli import app
from taskq.exceptions import UnsupportedPostgresVersionError
from taskq.migrate import Migration
from taskq.settings import TaskQSettings
from taskq.testing.assertions import plain_cli_output
from tests._advisory_fake import AdvisoryLockState
from tests._migrate_cli_fakes import clean_cli_subprocess_env

_REPO_ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner()


@pytest.fixture(autouse=True)
def _configured_test_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """Most migrate CLI tests exercise a configured target and patch its connection."""
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://user:password@localhost/taskq")
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)


class _FakeConn:
    """Stands in for the asyncpg connection returned by asyncpg.connect.

    close()/terminate() tracking with a hang gate for bounded-close tests:
    clear close_wait to make close() block forever (dead PG). Mirrors the
    _FakePool conventions in tests/test_cli_ui.py.
    """

    def __init__(self) -> None:
        self.close_calls = 0
        self.close_wait = asyncio.Event()
        self.close_wait.set()  # close() completes instantly by default
        self.closed = False
        self.terminated = False
        self.executed: list[str] = []
        self._advisory = AdvisoryLockState()

    def get_server_version(self) -> object:
        """Supported metadata for the pre-lock capability probe."""
        return split_server_version_string("18.6")

    def get_server_pid(self) -> int:
        return 4242

    def is_closed(self) -> bool:
        return self.closed

    def is_in_transaction(self) -> bool:
        return False

    async def execute(self, sql: str, *args: object) -> str:
        """Record statements so the advisory-lock protocol can be asserted."""
        self.executed.append(sql)
        return "SELECT 1"

    async def fetchval(self, sql: str, *args: object) -> object:
        """Serve advisory-lock acquire/release verdicts and ledger existence checks."""
        self.executed.append(sql)
        verdict = self._advisory.handle_fetchval(sql)
        if verdict is not None:
            return verdict
        if "information_schema.tables" in sql:
            return True
        raise AssertionError(f"unexpected SQL in fetchval: {sql!r}")

    async def fetch(self, sql: str, *args: object) -> list[object]:
        """Serves ledger reads (drift reporting, apply-pending) as empty: no
        rows means no applied migrations and no drift."""
        self.executed.append(sql)
        return []

    async def close(self) -> None:
        self.close_calls += 1
        await self.close_wait.wait()
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self.close_wait.set()


def _make_migration(
    version: str, phase: str, filename: str, *, use_transaction: bool = True
) -> Migration:
    return Migration(
        version=version,
        phase=phase,  # type: ignore[arg-type] # Why: test fixture; Phase is Literal["pre", "post"].
        description=f"{filename} description",
        filename=filename,
        sql_template="SELECT 1;",
        use_transaction=use_transaction,
    )


def _patch_connect(monkeypatch: Any) -> _FakeConn:
    fake_conn = _FakeConn()
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock(return_value=fake_conn))
    return fake_conn


# ── migrate status ────────────────────────────────────────────────────────


def test_migrate_status_shows_applied_and_pending(monkeypatch: Any) -> None:
    """migrate status renders a checkmark for applied migrations and a blank for pending ones."""
    _patch_connect(monkeypatch)
    applied_migration = _make_migration("01.00.00_01", "pre", "01.00.00_01_applied.sql")
    pending_migration = _make_migration("01.00.00_02", "pre", "01.00.00_02_pending.sql")

    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_applied",
        AsyncMock(return_value={f"{applied_migration.version}:{applied_migration.phase}"}),
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "discover",
        lambda: [applied_migration, pending_migration],
    )

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert "schema: taskq" in plain
    assert "applied: 1" in plain
    assert "01.00.00_01_applied.sql" in plain
    assert "01.00.00_02_pending.sql" in plain


def test_migrate_status_forwards_direct_tls_to_its_connection(monkeypatch: Any) -> None:
    """The settings-driven CLI path carries direct TLS to asyncpg, not just the pools."""
    fake_conn = _FakeConn()
    connect = AsyncMock(return_value=fake_conn)
    monkeypatch.setattr(cli_mod.asyncpg, "connect", connect)
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://u:p@h/db?sslmode=require")
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", list)

    result = runner.invoke(app, ["migrate", "status"])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connect.await_args is not None
    assert connect.await_args.args == ("postgresql://u:p@h/db?sslmode=require",)
    assert connect.await_args.kwargs["direct_tls"] is True


def test_migrate_status_closes_connection(monkeypatch: Any) -> None:
    """migrate status closes the asyncpg connection even when the command succeeds.

    No-regression pin for the bounded close: a healthy conn
    is closed exactly once and never terminated (a no-regression pin).
    """
    fake_conn = _patch_connect(monkeypatch)
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", list)

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert fake_conn.closed is True
    assert fake_conn.close_calls == 1
    assert fake_conn.terminated is False


async def test_migrate_status_terminates_hung_conn_close(monkeypatch: Any) -> None:
    """A hung conn close at migrate status exit (dead PG) is terminated after
    the bounded timeout and the command body completes."""
    fake_conn = _patch_connect(monkeypatch)
    fake_conn.close_wait.clear()  # close() blocks forever from now on
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", list)
    monkeypatch.setattr(cli_common_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    # Why the outer timeout: unguarded, _status awaits conn.close() unbounded,
    # so the red state would hang forever instead of failing fast. Driven via
    # the command coroutine directly (not runner.invoke) so asyncio.timeout
    # can bound the red state.
    async with asyncio.timeout(5):
        await cli_mod._status(TaskQSettings.load())

    assert fake_conn.terminated is True
    assert fake_conn.close_calls == 1


async def test_migrate_status_hung_close_does_not_mask_body_error(monkeypatch: Any) -> None:
    """A hung conn close cannot mask an in-flight body error: list_applied's
    RuntimeError propagates while the bounded close times out, terminates
    the conn, and never raises (so the finally-block close cannot swallow
    or replace the original exception)."""
    fake_conn = _patch_connect(monkeypatch)
    fake_conn.close_wait.clear()  # close() blocks forever from now on
    monkeypatch.setattr(
        cli_mod.migrate_mod, "list_applied", AsyncMock(side_effect=RuntimeError("boom"))
    )
    monkeypatch.setattr(cli_common_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    # Why the outer timeout: unguarded, _status awaits conn.close() unbounded,
    # so the red state would hang forever (masking "boom") instead of
    # failing fast.
    async with asyncio.timeout(5):
        with pytest.raises(RuntimeError, match="boom"):
            await cli_mod._status(TaskQSettings.load())

    assert fake_conn.terminated is True


def test_migrate_status_hung_close_does_not_mask_body_error_exit_code(
    monkeypatch: Any,
) -> None:
    """CLI surface of the masking test above: the body error reaches the
    Typer boundary (exit codes are only produced there) instead of wedging
    the process on the hung close."""
    fake_conn = _patch_connect(monkeypatch)
    fake_conn.close_wait.clear()  # close() blocks forever from now on
    monkeypatch.setattr(
        cli_mod.migrate_mod, "list_applied", AsyncMock(side_effect=RuntimeError("boom"))
    )
    monkeypatch.setattr(cli_common_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 1
    assert fake_conn.terminated is True


def test_migrate_status_marks_no_transaction_migrations(monkeypatch: Any) -> None:
    """migrate status annotates migrations that run outside a transaction so
    operators can tell online-safe migrations from blocking ones."""
    _patch_connect(monkeypatch)
    transactional = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_normal.sql")
    no_transaction = Migration(
        version="01.00.02_01",
        phase="post",
        description="concurrent index",
        filename="01.00.02_01_post_concurrent_idx.sql",
        sql_template="SELECT 1;",
        use_transaction=False,
    )

    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "discover",
        lambda: [transactional, no_transaction],
    )

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert "01.00.02_01_post_concurrent_idx.sql (no transaction)" in plain
    assert "01.00.00_01_pre_normal.sql (no transaction)" not in plain
    assert "01.00.00_01_pre_normal.sql" in plain


def test_migrate_status_surfaces_invalid_indexes(monkeypatch: Any) -> None:
    """migrate status surfaces any INVALID indexes left behind in the schema
    and exits non-zero (1) after printing the full diagnostic summary."""
    _patch_connect(monkeypatch)
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", list)
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_invalid_indexes",
        AsyncMock(return_value=["jobs_queue_idx", "jobs_status_idx"]),
    )

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert 'INVALID index(es) in schema "taskq": jobs_queue_idx, jobs_status_idx' in plain
    assert "taskq migrate up" in plain


def test_migrate_status_exits_nonzero_on_checksum_drift(monkeypatch: Any) -> None:
    """migrate status prints the full drift summary and exits non-zero (1)
    when applied migrations have drifted from the bundled files."""
    from taskq.migrate import ChecksumDrift

    _patch_connect(monkeypatch)
    drifted_migration = _make_migration("01.00.00_01", "pre", "01.00.00_01_drifted.sql")
    drift = ChecksumDrift(
        key=drifted_migration.key,
        stored="a" * 64,
        current="b" * 64,
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_applied",
        AsyncMock(return_value={drifted_migration.key}),
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "checksum_drifts",
        AsyncMock(return_value={drifted_migration.key: drift}),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [drifted_migration])
    monkeypatch.setattr(cli_mod.migrate_mod, "list_invalid_indexes", AsyncMock(return_value=[]))

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert "01.00.00_01_drifted.sql" in plain
    assert "CHECKSUM DRIFT: 1 applied migration(s)" in plain
    assert f"{drifted_migration.key}: ledger {'a' * 12} != file {'b' * 12}" in plain


def test_migrate_status_preserves_status_output_when_invalid_index_check_fails(
    monkeypatch: Any,
) -> None:
    """A transient failure in the supplementary INVALID-index catalog check
    must not hide applied, pending, or checksum-drift status output."""
    import structlog.testing

    _patch_connect(monkeypatch)
    applied_migration = _make_migration("01.00.00_01", "pre", "01.00.00_01_applied.sql")
    pending_migration = _make_migration("01.00.00_02", "pre", "01.00.00_02_pending.sql")
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_applied",
        AsyncMock(return_value={applied_migration.key}),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "checksum_drifts", AsyncMock(return_value={}))
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "discover",
        lambda: [applied_migration, pending_migration],
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_invalid_indexes",
        AsyncMock(
            side_effect=RuntimeError(
                "permission denied on pg_stat_progress_create_index for postgresql://u:secret@h/db"
            )
        ),
    )

    with structlog.testing.capture_logs() as captured:
        result = runner.invoke(app, ["migrate", "status"])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    stdout = plain_cli_output(result.stdout)
    stderr = plain_cli_output(result.stderr)
    assert "schema: taskq" in stdout
    assert "applied: 1" in stdout
    assert "01.00.00_01_applied.sql" in stdout
    assert "01.00.00_02_pending.sql" in stdout
    assert "could not inspect INVALID indexes" in stderr
    assert "secret" not in stderr
    warnings = [
        e
        for e in captured
        if e.get("log_level") == "warning"
        and e.get("event") == "migrate-status-invalid-index-check-failed"
    ]
    assert len(warnings) == 1
    assert warnings[0]["schema"] == "taskq"
    assert warnings[0]["error_type"] == "RuntimeError"
    assert "secret" not in str(warnings[0]["error"])


# ── migrate up ─────────────────────────────────────────────────────────────


def test_migrate_up_skips_cleanly_without_configured_dsn(monkeypatch: Any) -> None:
    """The shared-entrypoint no-TaskQ case exits without dialing the default."""
    monkeypatch.setattr(cli_mod, "load_cli_settings", lambda *_args, **_kwargs: TaskQSettings())
    connect = AsyncMock()
    monkeypatch.setattr(cli_mod.asyncpg, "connect", connect)

    result = runner.invoke(app, ["migrate", "up"])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "No PostgreSQL DSN configured; skipping migrations" in plain_cli_output(result.output)
    connect.assert_not_awaited()


def test_migrate_up_no_pending_migrations(monkeypatch: Any) -> None:
    """migrate up prints 'no pending migrations' when apply_pending returns an empty list."""
    _patch_connect(monkeypatch)
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=[]))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "no pending migrations" in plain_cli_output(result.output)


def test_migrate_up_applies_migrations_and_lists_filenames(monkeypatch: Any) -> None:
    """migrate up prints the count and filenames of applied migrations."""
    _patch_connect(monkeypatch)
    applied = [
        _make_migration("01.00.00_01", "pre", "01.00.00_01_first.sql"),
        _make_migration("01.00.00_02", "pre", "01.00.00_02_second.sql"),
    ]
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=applied))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert "applied 2 migration(s)" in plain
    assert "01.00.00_01_first.sql" in plain
    assert "01.00.00_02_second.sql" in plain


def test_migrate_up_forwards_phase_target_max_steps(monkeypatch: Any) -> None:
    """migrate up passes --phase, --target, --max-steps through as apply_pending kwargs."""
    _patch_connect(monkeypatch)
    apply_pending_mock = AsyncMock(return_value=[])
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", apply_pending_mock)

    result = runner.invoke(
        app,
        [
            "migrate",
            "up",
            "--phase",
            "pre",
            "--target",
            "01.00.00_01",
            "--max-steps",
            "3",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    apply_pending_mock.assert_awaited_once()
    assert apply_pending_mock.await_args is not None
    _, kwargs = apply_pending_mock.await_args
    assert kwargs["schema"] == "taskq"
    assert kwargs["phase"] == "pre"
    assert kwargs["target"] == "01.00.00_01"
    assert kwargs["max_steps"] == 3


def test_migrate_up_forwards_the_ddl_lock_timeout(monkeypatch: Any) -> None:
    """``--ddl-lock-timeout`` reaches apply_pending; unset, the runner's
    default bound applies."""
    _patch_connect(monkeypatch)
    apply_pending_mock = AsyncMock(return_value=[])
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", apply_pending_mock)

    result = runner.invoke(app, ["migrate", "up", "--ddl-lock-timeout", "2.5"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert apply_pending_mock.await_args is not None
    assert apply_pending_mock.await_args.kwargs["ddl_lock_timeout"] == 2.5

    apply_pending_mock.reset_mock()
    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert apply_pending_mock.await_args is not None
    assert (
        apply_pending_mock.await_args.kwargs["ddl_lock_timeout"]
        == cli_mod.migrate_mod.DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT
    )


def test_migrate_up_refuses_a_negative_ddl_lock_timeout(monkeypatch: Any) -> None:
    """A negative bound is refused at the option, before any connection."""
    connect = AsyncMock(return_value=_FakeConn())
    monkeypatch.setattr(cli_mod.asyncpg, "connect", connect)

    result = runner.invoke(app, ["migrate", "up", "--ddl-lock-timeout", "-1"])
    assert result.exit_code != 0
    assert "--ddl-lock-timeout" in plain_cli_output(result.output)
    connect.assert_not_awaited()


def test_migrate_up_takes_the_advisory_lock(monkeypatch: Any) -> None:
    """`taskq migrate up` must serialize on the migration advisory lock.

    The README names it as the deploy step and calls it idempotent, but a
    container platform will start two replicas or retry a failed job. Unlocked,
    the loser of a race against a virgin schema hits the pre-initial
    migration's bare CREATE TABLE and crash-loops on DuplicateTableError.
    """
    fake_conn = _patch_connect(monkeypatch)
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=[]))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"

    joined = " | ".join(fake_conn.executed)
    assert "pg_try_advisory_lock" in joined, "migrate up ran unlocked"
    assert "pg_advisory_unlock" in joined, "the lock must be released"
    lock_idx = next(i for i, sql in enumerate(fake_conn.executed) if "pg_try_advisory_lock" in sql)
    unlock_idx = next(i for i, sql in enumerate(fake_conn.executed) if "pg_advisory_unlock" in sql)
    assert "SET lock_timeout = 0" in fake_conn.executed
    assert lock_idx < fake_conn.executed.index("SET lock_timeout = 0") < unlock_idx


def test_migrate_up_lock_contention_exits_with_a_named_reason(monkeypatch: Any) -> None:
    """Losing the race must abort with a precise message, not hang."""
    fake_conn = _patch_connect(monkeypatch)

    async def _fetchval(sql: str, *args: object) -> object:
        fake_conn.executed.append(sql)
        return "pg_try_advisory_lock" not in sql

    monkeypatch.setattr(fake_conn, "fetchval", _fetchval)
    original_lock = cli_mod.migrate_mod._migration_advisory_lock_with_capabilities

    def _short_timeout_lock(
        conn: object,
        lock_timeout: float = 0.05,
        *,
        schema: str,
        prefer_sql: bool = False,
    ) -> Any:
        return original_lock(conn, 0.05, schema=schema, prefer_sql=prefer_sql)  # type: ignore[arg-type]

    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "_migration_advisory_lock_with_capabilities",
        _short_timeout_lock,
    )
    apply_pending_mock = AsyncMock(return_value=[])
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", apply_pending_mock)

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code != 0
    combined = plain_cli_output(result.output) + str(result.exception)
    assert "another process is applying migrations" in combined
    # It must not be reported as a broken migration -- that misdirects the operator.
    assert "migration failed, aborting startup" not in combined
    apply_pending_mock.assert_not_awaited()


def test_migrate_up_refuses_an_unsupported_server_without_diagnostics(monkeypatch: Any) -> None:
    """A server below TaskQ's PostgreSQL floor is a version problem, not a
    broken migration: the CLI prints the typed error naming the detected
    version and the upgrade path, and reports no schema state.
    """
    _patch_connect(monkeypatch)

    async def _refuse(*_args: object, **_kwargs: object) -> list[Migration]:
        raise UnsupportedPostgresVersionError(
            detected_version=170005, minimum_version=180006, detected_text="17.5"
        )

    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", _refuse)

    result = runner.invoke(app, ["migrate", "up"])

    assert result.exit_code == 1
    combined = plain_cli_output(result.output) + str(result.exception)
    assert "17.5" in combined
    assert "PostgreSQL 18.6 or newer" in combined
    # It must not be reported as a broken migration -- that misdirects the
    # operator towards schema state instead of the upgrade.
    assert "migration failed, aborting startup" not in combined


def test_migrate_up_probes_before_a_contended_lock(monkeypatch: Any) -> None:
    """The real probe runs before lock acquisition: PG 17 plus a held lock
    is still an upgrade refusal, never a misleading contention report."""

    class _ContendedPrePg18Conn(_FakeConn):
        def get_server_version(self) -> object:
            return split_server_version_string("17.5")

        async def execute(self, sql: str, *args: object) -> str:
            self.executed.append(sql)
            if sql.startswith("SET "):
                return "OK"
            if "pg_advisory_lock" in sql:
                raise asyncpg.LockNotAvailableError("canceling statement due to lock timeout")
            raise AssertionError(f"unexpected statement on a PG 17 server: {sql}")

    conn = _ContendedPrePg18Conn()
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock(return_value=conn))

    result = runner.invoke(app, ["migrate", "up"])

    assert result.exit_code == 1
    combined = plain_cli_output(result.output) + str(result.exception)
    assert "17.5" in combined
    assert "PostgreSQL 18.6 or newer" in combined
    assert "another process is applying migrations" not in combined
    assert conn.executed == []
    assert conn.close_calls == 1


async def test_migrate_up_capability_timeout_skips_diagnostics(
    monkeypatch: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """The CLI must not re-enter the wedged probe connection for diagnostics."""

    class _HungPoolerConn(_FakeConn):
        def get_server_version(self) -> object:
            return None

        async def fetchval(self, sql: str, *args: object) -> object:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    conn = _HungPoolerConn()
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock(return_value=conn))
    original_lock = cli_mod.migrate_mod._migration_advisory_lock_with_capabilities

    def _bounded_lock(
        conn: object,
        lock_timeout: float = 0.05,
        *,
        schema: str,
        prefer_sql: bool = False,
    ) -> Any:
        # Why the double ignores lock_timeout: the pin needs the probe to time
        # out quickly regardless of the caller's bound, so it substitutes its
        # own; the parameters mirror the real signature.
        return original_lock(conn, 0.05, schema=schema, prefer_sql=prefer_sql)  # type: ignore[arg-type]  # Why: hand-rolled pooler-shaped connection.

    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "_migration_advisory_lock_with_capabilities",
        _bounded_lock,
    )
    settings = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": "postgresql://u:p@localhost:1/taskq"})

    with pytest.raises(cli_mod.typer.Exit):
        async with asyncio.timeout(0.5):
            await cli_mod._up(settings, phase="pre", target=None, max_steps=None)

    assert "capability probe timed out" in capsys.readouterr().err
    assert conn.executed == []
    assert conn.close_calls == 1


async def test_migrate_disable_hypertables_capability_timeout_skips_diagnostics(
    monkeypatch: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """The disable command shares the lock but must not share the hang."""

    class _HungPoolerConn(_FakeConn):
        def get_server_version(self) -> object:
            return None

        async def fetchval(self, sql: str, *args: object) -> object:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    conn = _HungPoolerConn()
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock(return_value=conn))
    original_lock = cli_mod.migrate_mod._migration_advisory_lock_with_capabilities
    prefer_sql_calls: list[bool] = []

    def _bounded_lock(
        conn: object,
        lock_timeout: float = 0.05,
        *,
        schema: str,
        prefer_sql: bool = False,
    ) -> Any:
        # Why the double ignores lock_timeout: the pin needs the probe to time
        # out quickly regardless of the caller's bound, so it substitutes its
        # own; the other parameters mirror the real signature.
        prefer_sql_calls.append(prefer_sql)
        return original_lock(conn, 0.05, schema=schema, prefer_sql=prefer_sql)  # type: ignore[arg-type]  # Why: hand-rolled pooler-shaped connection.

    monkeypatch.setattr(
        cli_mod.migrate_mod, "_migration_advisory_lock_with_capabilities", _bounded_lock
    )
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://u:p@localhost:1/taskq",
            "TASKQ_PG_IS_POOLED": "true",
        }
    )

    with pytest.raises(cli_mod.typer.Exit):
        async with asyncio.timeout(0.5):
            await cli_mod._disable_hypertables(settings)

    assert "capability probe timed out" in capsys.readouterr().err
    assert prefer_sql_calls == [True]
    assert conn.executed == []
    assert conn.close_calls == 1


def test_migrate_up_closes_connection(monkeypatch: Any) -> None:
    """migrate up closes the asyncpg connection even when no migrations are pending.

    No-regression pin for the bounded close: a healthy conn
    is closed exactly once and never terminated (a no-regression pin).
    """
    fake_conn = _patch_connect(monkeypatch)
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=[]))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert fake_conn.closed is True
    assert fake_conn.close_calls == 1
    assert fake_conn.terminated is False


# ── migrate up failure diagnosis ────────────────────────────────────────────


def test_migrate_up_transactional_failure_reports_rollback_and_rerun(
    monkeypatch: Any,
) -> None:
    """A failed transactional migration rolls the whole file back: the CLI
    names the migration, says nothing was applied, and prescribes
    fix-and-re-run - never a traceback. The error line is truncated to its
    first line (asyncpg messages can be multiline)."""
    _patch_connect(monkeypatch)
    failing = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_failing.sql")
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending",
        AsyncMock(side_effect=RuntimeError("deadlock detected\nProcess 123 waits for ShareLock")),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [failing])
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration 01.00.00_01_pre_failing.sql failed: deadlock detected" in plain
    assert "Process 123 waits" not in plain, "only the exception's first line may be printed"
    assert "transaction" in plain
    assert "rolled back" in plain
    assert "nothing" in plain and "applied" in plain
    assert "taskq migrate up" in plain
    assert "Traceback" not in plain


def test_migrate_up_no_transaction_failure_lists_invalid_indexes(monkeypatch: Any) -> None:
    """A failed no-transaction migration keeps its partial effects: the CLI
    says the migration was not recorded, names any INVALID indexes an
    interrupted concurrent build left behind, and prescribes re-running the
    idempotent migration."""
    _patch_connect(monkeypatch)
    failing = _make_migration(
        "01.00.02_01", "post", "01.00.02_01_post_concurrent_idx.sql", use_transaction=False
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending",
        AsyncMock(side_effect=RuntimeError("canceling statement due to statement timeout")),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [failing])
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_invalid_indexes",
        AsyncMock(return_value=["jobs_queue_idx"]),
    )

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration 01.00.02_01_post_concurrent_idx.sql failed:" in plain
    assert "WITHOUT a transaction" in plain
    assert "NOT recorded" in plain
    assert 'INVALID index(es) in schema "taskq": jobs_queue_idx' in plain
    assert "idempotent" in plain
    assert "taskq migrate up" in plain
    assert "Traceback" not in plain


def test_migrate_up_no_transaction_failure_without_invalid_indexes(monkeypatch: Any) -> None:
    """With no INVALID-index debris, the INVALID line is omitted while the
    re-run guidance is still printed."""
    _patch_connect(monkeypatch)
    failing = _make_migration(
        "01.00.02_01", "post", "01.00.02_01_post_concurrent_idx.sql", use_transaction=False
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending",
        AsyncMock(side_effect=RuntimeError("connection was closed mid-build")),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [failing])
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(cli_mod.migrate_mod, "list_invalid_indexes", AsyncMock(return_value=[]))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration 01.00.02_01_post_concurrent_idx.sql failed:" in plain
    assert "INVALID" not in plain
    assert "taskq migrate up" in plain
    assert "Traceback" not in plain


def test_migrate_up_failure_diagnosis_never_masks_original_error(monkeypatch: Any) -> None:
    """A diagnostic query failing (e.g. the connection died with the
    migration) must not replace the original error: the base message and
    re-run action are still printed, with no secondary exception and no
    traceback."""
    _patch_connect(monkeypatch)
    failing = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_failing.sql")
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending",
        AsyncMock(side_effect=RuntimeError("boom")),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [failing])
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "list_applied",
        AsyncMock(side_effect=RuntimeError("conn dead")),
    )

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "boom" in plain
    assert "conn dead" not in plain
    assert "taskq migrate up" in plain
    assert "Traceback" not in plain


def test_migrate_up_failure_report_survives_diagnosis_itself_raising(
    monkeypatch: Any,
) -> None:
    """Belt-and-braces: if diagnose_apply_failure itself blows up (a bug, or
    a conn failure mode its suppressions don't cover), the CLI must still
    print the ORIGINAL error and the re-run action - a diagnostic must never
    mask the failure it diagnoses."""
    _patch_connect(monkeypatch)
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending",
        AsyncMock(side_effect=RuntimeError("boom")),
    )
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "diagnose_apply_failure",
        AsyncMock(side_effect=RuntimeError("diagnosis exploded")),
    )

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration failed: boom" in plain
    assert "diagnosis exploded" not in plain
    assert "taskq migrate up" in plain
    assert "Traceback" not in plain


def test_migrate_up_failure_report_exact_stderr_lines(monkeypatch: Any) -> None:
    """Byte-exact pin of one full CLI failure report (content and order) -
    complements the substring pins above; the renderer-level line lists are
    pinned in tests/test_migrations_unit.py."""
    _patch_connect(monkeypatch)
    failing = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_failing.sql")
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending",
        AsyncMock(side_effect=RuntimeError("deadlock detected")),
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [failing])
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    assert result.stderr.splitlines() == [
        "migration 01.00.00_01_pre_failing.sql failed: deadlock detected",
        "It ran in a transaction and rolled back: nothing from the migration was applied.",
        "Action: fix the error and re-run `taskq migrate up`.",
    ]


def test_migrate_up_connect_failure_reports_generic_and_skips_close(
    monkeypatch: Any,
) -> None:
    """asyncpg.connect itself can fail (PG down, bad DSN) before the apply:
    the CLI must still print the short report - original error plus re-run
    action, never a traceback - and must not attempt a close on a
    connection that was never acquired."""
    monkeypatch.setattr(
        cli_mod.asyncpg,
        "connect",
        AsyncMock(side_effect=OSError("connection refused")),
    )
    close_spy = AsyncMock()
    # The scoped adapter owns the close; patch the seam it actually calls.
    monkeypatch.setattr("taskq._cli_common.close_conn_bounded", close_spy)

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration failed: connection refused" in plain
    assert "taskq migrate up" in plain
    assert "Traceback" not in plain
    close_spy.assert_not_called()


def test_migrate_up_phase_failure_report_names_tagged_migration(
    monkeypatch: Any,
) -> None:
    """Under ``migrate up --phase pre`` an earlier-version :post migration can
    still be pending and sorts first in discover() order, so the naive
    first-unrecorded heuristic would name the wrong file. apply_pending tags
    the exception with the migration that actually failed; the report must
    name the tagged (later) file."""
    _patch_connect(monkeypatch)
    earlier_pending_post = _make_migration("01.00.00_01", "post", "01.00.00_01_post_pending.sql")
    failing_pre = _make_migration("01.00.02_01", "pre", "01.00.02_01_pre_failing.sql")
    exc = RuntimeError("deadlock detected")
    attach_failure_context(exc, failed_migration=failing_pre)
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(side_effect=exc))
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "discover",
        lambda: [earlier_pending_post, failing_pre],
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))

    result = runner.invoke(app, ["migrate", "up", "--phase", "pre"])
    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration 01.00.02_01_pre_failing.sql failed: deadlock detected" in plain
    assert "01.00.00_01_post_pending.sql" not in plain
    assert "Traceback" not in plain


def test_migrate_up_unknown_target_report_is_truthful_about_zero_execution(
    monkeypatch: Any,
) -> None:
    """`migrate up --target <unknown>` runs the real refusal path: the CLI must
    report the target it cannot satisfy, stay on corrective guidance instead of
    the restart-safe line, and blame no innocent pending migration."""
    fake_conn = _patch_connect(monkeypatch)
    pending = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_pending.sql")
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [pending])

    result = runner.invoke(app, ["migrate", "up", "--target", "99.99.99_01"])

    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration run refused: unknown migration target '99.99.99_01'" in plain
    assert "Nothing was executed" in plain
    assert "taskq migrate status" in plain
    assert "01.00.00_01_pre_pending.sql" not in plain, (
        "an unknown target names no migration; the first unrecorded file must not be blamed"
    )
    assert "restart is safe" not in plain
    assert "Traceback" not in plain
    assert "SELECT 1;" not in fake_conn.executed


def test_migrate_up_phase_mismatched_target_reports_the_phase_conflict(
    monkeypatch: Any,
) -> None:
    """`--phase pre --target <post-only version>` must name the target, both
    phases, and the status command, and must not execute anything."""
    fake_conn = _patch_connect(monkeypatch)
    pre_only = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_first.sql")
    post_only = _make_migration("01.00.01_01", "post", "01.00.01_01_post_only.sql")
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [pre_only, post_only])

    result = runner.invoke(app, ["migrate", "up", "--phase", "pre", "--target", "01.00.01_01"])

    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration 01.00.01_01_post_only.sql failed:" in plain
    assert "'01.00.01_01' has no pre-phase migration" in plain
    assert "exists only in the post phase" in plain
    assert "taskq migrate status" in plain
    assert "Nothing was executed" in plain
    assert "01.00.00_01_pre_first.sql" not in plain
    assert "SELECT 1;" not in fake_conn.executed
    assert "restart is safe" not in plain
    assert "Traceback" not in plain


def test_migrate_up_checksum_drift_report_is_truthful_about_zero_execution(
    monkeypatch: Any,
) -> None:
    """`migrate up` on a drifted ledger with pending migrations must report a
    pre-execution refusal naming the drift and restore/override remedy, without
    blaming an innocent pending file or claiming rollback/restart safety."""

    class _DriftedConn(_FakeConn):
        async def fetch(self, sql: str, *args: object) -> list[object]:
            self.executed.append(sql)
            if "schema_migrations" in sql:
                return [{"version": "01.00.00_01:pre", "checksum": "0" * 64}]
            return []

    fake_conn = _DriftedConn()
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock(return_value=fake_conn))
    applied = _make_migration("01.00.00_01", "pre", "01.00.00_01_pre_applied.sql")
    pending = _make_migration("01.00.03_01", "pre", "01.00.03_01_pre_pending.sql")
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", lambda: [applied, pending])

    result = runner.invoke(app, ["migrate", "up"])

    assert result.exit_code == 1
    plain = plain_cli_output(result.output)
    assert "migration run refused:" in plain
    assert "checksum drift" in plain
    assert "01.00.00_01:pre" in plain
    assert "Nothing was executed: the migration run was refused before any statement ran." in plain
    assert "restore the drifted migration file(s)" in plain
    assert "--allow-checksum-drift" in plain
    assert "01.00.03_01_pre_pending.sql" not in plain, (
        "checksum drift must not blame the first unapplied pending migration"
    )
    assert "rolled back" not in plain
    assert "restart is safe" not in plain
    assert "Traceback" not in plain
    assert "SELECT 1;" not in fake_conn.executed


async def test_migrate_up_terminates_hung_conn_close(monkeypatch: Any) -> None:
    """A hung conn close at migrate up exit (dead PG) is terminated after
    the bounded timeout and the command body completes."""
    fake_conn = _patch_connect(monkeypatch)
    fake_conn.close_wait.clear()  # close() blocks forever from now on
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=[]))
    monkeypatch.setattr(cli_common_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    # Why the outer timeout: unguarded, _up awaits conn.close() unbounded,
    # so the red state would hang forever instead of failing fast. Driven via
    # the command coroutine directly (not runner.invoke) so asyncio.timeout
    # can bound the red state.
    async with asyncio.timeout(5):
        await cli_mod._up(TaskQSettings.load(), phase=None, target=None, max_steps=None)

    assert fake_conn.terminated is True
    assert fake_conn.close_calls == 1


# ── --allow-checksum-drift ────────────────────────────────────────────────


def test_migrate_up_threads_allow_checksum_drift(monkeypatch: Any) -> None:
    """--allow-checksum-drift threads through to apply_pending, and the
    default run passes False: a drifted ledger refuses the run unless the
    operator asked for the escape hatch."""
    _patch_connect(monkeypatch)
    apply = AsyncMock(return_value=[])
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", apply)

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, result.output
    assert apply.call_args.kwargs["allow_checksum_drift"] is False

    result = runner.invoke(app, ["migrate", "up", "--allow-checksum-drift"])
    assert result.exit_code == 0, result.output
    assert apply.call_args.kwargs["allow_checksum_drift"] is True


@pytest.mark.parametrize("command", [("migrate", "up"), ("migrate", "disable-hypertables")])
def test_migrate_reports_a_provider_refusal_without_a_migration_report(
    monkeypatch: Any, command: tuple[str, ...]
) -> None:
    """An unusable --pg-credential-provider is the operator's own message, not
    a failed-apply diagnosis of a schema nothing reached."""
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock())
    result = runner.invoke(
        app, [*command, "--pg-credential-provider", "taskq.auth:NO_SUCH_PROVIDER"]
    )

    assert result.exit_code == 1, f"stdout: {result.stdout!r}"
    stderr = plain_cli_output(result.stderr)
    assert "attribute 'NO_SUCH_PROVIDER' not found" in stderr
    assert "Action: fix the error" not in stderr, "a provider refusal was reported as a failure"


def test_migrate_up_runs_enable_hypertables_under_migration_advisory_lock(
    monkeypatch: Any,
) -> None:
    """enable_hypertables must execute while the migration advisory lock is
    held so concurrent `migrate up` and `migrate disable-hypertables`
    invocations serialize on the same lock rather than racing policy DDL."""
    fake_conn = _patch_connect(monkeypatch)
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "true")
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=[]))

    async def _record_enable(conn: Any, **_kwargs: object) -> None:
        conn.executed.append("ENABLE_HYPERTABLES")

    monkeypatch.setattr(cli_mod, "enable_hypertables", _record_enable)

    result = runner.invoke(app, ["migrate", "up"])
    assert result.exit_code == 0, f"stdout: {result.stdout!r}\nstderr: {result.stderr!r}"

    lock_idx = next(i for i, sql in enumerate(fake_conn.executed) if "pg_try_advisory_lock" in sql)
    enable_idx = fake_conn.executed.index("ENABLE_HYPERTABLES")
    unlock_idx = next(i for i, sql in enumerate(fake_conn.executed) if "pg_advisory_unlock" in sql)
    assert lock_idx < enable_idx < unlock_idx, (
        f"enable_hypertables must run inside the migration advisory lock; "
        f"observed order: {fake_conn.executed!r}"
    )


def test_migrate_disable_hypertables_runs_under_migration_advisory_lock(
    monkeypatch: Any,
) -> None:
    """disable_hypertables must execute while the migration advisory lock is
    held so concurrent `migrate up` and `migrate disable-hypertables` serialize."""
    from taskq.timescale import HypertableReport

    fake_conn = _patch_connect(monkeypatch)
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "false")

    async def _record_disable(conn: Any, **_kwargs: object) -> HypertableReport:
        conn.executed.append("DISABLE_HYPERTABLES")
        return HypertableReport()

    monkeypatch.setattr(cli_mod, "disable_hypertables", _record_disable)

    result = runner.invoke(app, ["migrate", "disable-hypertables"])
    assert result.exit_code == 0, f"stdout: {result.stdout!r}\nstderr: {result.stderr!r}"

    lock_idx = next(i for i, sql in enumerate(fake_conn.executed) if "pg_try_advisory_lock" in sql)
    disable_idx = fake_conn.executed.index("DISABLE_HYPERTABLES")
    unlock_idx = next(i for i, sql in enumerate(fake_conn.executed) if "pg_advisory_unlock" in sql)
    assert lock_idx < disable_idx < unlock_idx, (
        f"disable_hypertables must run inside the migration advisory lock; "
        f"observed order: {fake_conn.executed!r}"
    )


def test_migrate_disable_hypertables_prints_the_archive_refusal_and_exits_one(
    monkeypatch: Any,
) -> None:
    """A parentless archived attempt is an operator-action refusal, not a
    crashed command: the CLI prints the refusal message verbatim to stderr
    and exits 1, with no generic migration-failure report or traceback."""
    from taskq.timescale import TimescaleDBUnavailableError

    _patch_connect(monkeypatch)
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "false")
    refusal = (
        "taskq migrate disable-hypertables refuses to run: the archive holds 1 archived "
        "job attempt key(s) whose job has no row in any archive parent table"
    )
    monkeypatch.setattr(
        cli_mod, "disable_hypertables", AsyncMock(side_effect=TimescaleDBUnavailableError(refusal))
    )

    result = runner.invoke(app, ["migrate", "disable-hypertables"])

    assert result.exit_code == 1
    printed = plain_cli_output(result.stderr)
    assert printed.strip() == refusal
    assert "Traceback" not in printed


def test_migrate_disable_hypertables_reports_archive_foreign_key_repair_on_plain_tables(
    monkeypatch: Any,
) -> None:
    """When tables are already plain and the re-run restores or validates the
    archive foreign key, the CLI confirms that repair instead of claiming
    nothing happened."""
    from taskq.timescale import HypertableReport

    _patch_connect(monkeypatch)
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "false")
    monkeypatch.setattr(
        cli_mod,
        "disable_hypertables",
        AsyncMock(return_value=HypertableReport(archive_foreign_key_restored=True)),
    )

    result = runner.invoke(app, ["migrate", "disable-hypertables"])

    assert result.exit_code == 0, f"stdout: {result.stdout!r}\nstderr: {result.stderr!r}"
    stdout = plain_cli_output(result.stdout)
    assert "already plain" in stdout
    assert "job_attempts_archive_job_id_fkey" in stdout
    assert "no hypertables to disable" not in stdout


@pytest.mark.integration
def test_migrate_up_checksum_drift_flag_end_to_end(pg_dsn: str, monkeypatch: Any) -> None:
    """The tampered-ledger scenario against a real PG, the full operator path
    the ChecksumDriftError text advertises: without the flag the run exits
    1 fail-closed (the failure report names the drift); with the flag the
    run proceeds past the refusal and the ``migration-checksum-drift``
    warning fires; on the next run the warning fires again (never sticky
    silence), and a no-flag default behaves exactly as before."""
    import structlog.testing

    from taskq._ids import new_base62

    schema = f"cli_drift_{new_base62()}".lower()

    real_connect = asyncpg.connect

    async def _fresh_conn(*_args: object, **_kwargs: object) -> asyncpg.Connection:
        return await real_connect(pg_dsn)

    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    monkeypatch.setattr(cli_mod.asyncpg, "connect", AsyncMock(side_effect=_fresh_conn))

    def _tamper() -> str:
        async def _do() -> str:
            conn = await asyncpg.connect(pg_dsn)
            try:
                row = await conn.fetchrow(
                    f'SELECT version FROM "{schema}".schema_migrations ORDER BY version LIMIT 1'  # noqa: S608 # Why: schema is a test-generated identifier, not user input; asyncpg has no parameter binding for identifiers.
                )
                assert row is not None
                await conn.execute(
                    f'UPDATE "{schema}".schema_migrations SET checksum = $1 WHERE version = $2',  # noqa: S608
                    "0" * 64,
                    row["version"],
                )
                return row["version"]
            finally:
                await conn.close()

        return asyncio.run(_do())

    drifted_key = ""
    try:
        # Baseline: a clean schema applies fully, flag or no flag.
        result = runner.invoke(app, ["migrate", "up"])
        assert result.exit_code == 0, result.output
        result = runner.invoke(app, ["migrate", "up", "--allow-checksum-drift"])
        assert result.exit_code == 0, result.output

        drifted_key = _tamper()

        # without the flag: fail-closed, exit 1, the report names the drift.
        result = runner.invoke(app, ["migrate", "up"])
        assert result.exit_code == 1, result.output
        assert "checksum drift" in plain_cli_output(result.output)
        assert drifted_key in plain_cli_output(result.output)

        # with the flag: the run proceeds, the drift warning still fires.
        with structlog.testing.capture_logs() as captured:
            result = runner.invoke(app, ["migrate", "up", "--allow-checksum-drift"])
        assert result.exit_code == 0, result.output
        drift_events = [e for e in captured if e.get("event") == "migration-checksum-drift"]
        assert len(drift_events) == 1, captured
        assert drift_events[0]["key"] == drifted_key

        # The next run: the warning fires again - allowing one drifted run
        # never silences the later ones.
        with structlog.testing.capture_logs() as captured_next:
            result = runner.invoke(app, ["migrate", "up", "--allow-checksum-drift"])
        assert result.exit_code == 0, result.output
        drift_next = [e for e in captured_next if e.get("event") == "migration-checksum-drift"]
        assert len(drift_next) == 1, captured_next
        assert drift_next[0]["key"] == drifted_key
    finally:

        async def _cleanup() -> None:
            conn = await asyncpg.connect(pg_dsn)
            try:
                await conn.execute(
                    f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'
                )  # Why: schema is a test-generated identifier, not user input; asyncpg has no parameter binding for identifiers.
            finally:
                await conn.close()

        asyncio.run(_cleanup())


# ── Split-DSN resolution for migrate up, status, and disable-hypertables ──


@pytest.mark.integration
def test_migrate_up_and_status_use_split_direct_dsn_without_base_dsn(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With ONLY TASKQ_PG_DSN_DIRECT (real PG) and TASKQ_PG_DSN_POOLED (unreachable port),
    ``migrate up`` and ``migrate status`` dial the direct DSN and never touch localhost or pooled."""
    from taskq._ids import new_base62

    schema = f"cli_split_{new_base62()}".lower()
    unreachable_pooled = "postgresql://taskq:taskq@127.0.0.1:1/unreachable_pooled"

    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", pg_dsn)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", unreachable_pooled)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)

    try:
        up_result = runner.invoke(app, ["migrate", "up"])
        assert up_result.exit_code == 0, (
            f"stdout: {up_result.stdout!r}\nstderr: {up_result.stderr!r}"
        )
        assert "applied " in plain_cli_output(up_result.stdout)

        status_result = runner.invoke(app, ["migrate", "status"])
        assert status_result.exit_code == 0, (
            f"stdout: {status_result.stdout!r}\nstderr: {status_result.stderr!r}"
        )
        assert f"schema: {schema}" in plain_cli_output(status_result.stdout)
    finally:

        async def _cleanup() -> None:
            conn = await asyncpg.connect(pg_dsn)
            try:
                await conn.execute(
                    f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'
                )  # Why: schema is a test-generated identifier, not user input.
            finally:
                await conn.close()

        asyncio.run(_cleanup())


def test_migrate_up_and_disable_hypertables_pass_prefer_sql_false_on_split_topology(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Split direct+pooled under TASKQ_PG_IS_POOLED=true passes ``prefer_sql=False`` on direct DDL."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager

    from taskq.backend._pg_capabilities import PgCapabilities
    from taskq.timescale import HypertableReport

    seen_prefer_sql: list[bool] = []
    seen_dsns: list[str] = []
    fake_conn = _FakeConn()

    async def _fake_connect(dsn: str, **_kwargs: object) -> _FakeConn:
        seen_dsns.append(dsn)
        return fake_conn

    @asynccontextmanager
    async def _fake_lock(
        _conn: object, *, schema: str, prefer_sql: bool = False
    ) -> AsyncGenerator[PgCapabilities, None]:
        del schema
        seen_prefer_sql.append(prefer_sql)
        yield PgCapabilities.from_server_version_num(180006)

    async def _fake_apply(*_args: object, **_kwargs: object) -> list[object]:
        return []

    async def _fake_disable(*_args: object, **_kwargs: object) -> HypertableReport:
        return HypertableReport()

    monkeypatch.setattr(cli_common_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.setattr(
        cli_mod.migrate_mod, "_migration_advisory_lock_with_capabilities", _fake_lock
    )
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", _fake_apply)
    monkeypatch.setattr(cli_mod, "disable_hypertables", _fake_disable)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://u:p@direct-host:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@pooler-host:6432/taskq")

    up_result = runner.invoke(app, ["migrate", "up"])
    assert up_result.exit_code == 0, up_result.stderr

    disable_result = runner.invoke(app, ["migrate", "disable-hypertables"])
    assert disable_result.exit_code == 0, disable_result.stderr

    assert seen_dsns == [
        "postgresql://u:p@direct-host:5432/taskq",
        "postgresql://u:p@direct-host:5432/taskq",
    ]
    assert seen_prefer_sql == [False, False]


def test_migrate_pooled_only_refuses_ddl_before_provider_and_allows_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In a pooled-only pod, ``migrate up`` and ``migrate disable-hypertables`` exit 1 before
    resolving any provider or socket, while read-only ``migrate status`` falls back to pooled."""
    provider_called = False
    connect_dsns: list[str] = []
    fake_conn = _FakeConn()

    def _fail_provider(*_args: object, **_kwargs: object) -> object:
        nonlocal provider_called
        provider_called = True
        raise AssertionError("provider must not be loaded when direct DSN is absent")

    async def _fake_connect(dsn: str, **_kwargs: object) -> _FakeConn:
        connect_dsns.append(dsn)
        return fake_conn

    monkeypatch.setattr(cli_common_mod, "cli_pg_provider", _fail_provider)
    monkeypatch.setattr(cli_common_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://svc:secret-pw@pooler:6432/taskq")
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", "myapp.auth:make_provider")

    for subcmd in (["migrate", "up"], ["migrate", "disable-hypertables"]):
        result = runner.invoke(app, subcmd)
        assert result.exit_code == 1
        assert not provider_called
        assert connect_dsns == []
        stderr = plain_cli_output(result.stderr)
        assert "TASKQ_PG_DSN_DIRECT" in stderr
        assert "secret-pw" not in stderr

    # Non-session read-only ``migrate status`` falls back to pooled.
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    monkeypatch.setattr(cli_common_mod, "cli_pg_provider", lambda *_a, **_kw: None)
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value={}))
    monkeypatch.setattr(cli_mod.migrate_mod, "checksum_drifts", AsyncMock(return_value={}))
    status_result = runner.invoke(app, ["migrate", "status"])
    assert status_result.exit_code == 0, status_result.stderr
    assert connect_dsns == ["postgresql://svc:secret-pw@pooler:6432/taskq"]


async def test_timescale_disable_hypertables_uses_role_reaches_pooler_for_scratch_apply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``timescale.disable_hypertables`` passes ``prefer_sql=False`` when direct bypasses pooler."""
    import taskq.timescale as timescale_mod
    from taskq.settings import WorkerSettings
    from taskq.timescale import StorageMode, TimescaleCapability

    seen_prefer_sql: list[bool] = []

    class _ScratchTx:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, *_exc: object) -> bool:
            return False

    class _ScratchConn:
        def is_in_transaction(self) -> bool:
            return False

        def transaction(self, **_kwargs: object) -> _ScratchTx:
            return _ScratchTx()

        async def execute(self, _sql: str, *_args: object) -> str:
            return "OK"

        async def fetch(self, _sql: str, *_args: object) -> list[object]:
            return []

        async def fetchval(self, _sql: str, *_args: object) -> object:
            return None

    async def _fake_probe(_conn: object) -> TimescaleCapability:
        return TimescaleCapability(available=True, installed=True, preloaded=True, license="apache")

    async def _fake_apply(
        _conn: object, *, prefer_sql: bool = False, **_kwargs: object
    ) -> list[object]:
        seen_prefer_sql.append(prefer_sql)
        return []

    monkeypatch.setattr(timescale_mod, "probe_timescale_capability", _fake_probe)
    monkeypatch.setattr(
        timescale_mod,
        "_classify_storage_mode",
        AsyncMock(return_value=StorageMode.TIMESCALE_APACHE),
    )
    monkeypatch.setattr(
        timescale_mod, "_remove_registered_policies", AsyncMock(return_value=((), ()))
    )
    monkeypatch.setattr(
        timescale_mod,
        "_refuse_effective_archive_orphans",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        timescale_mod,
        "_converge_crashed_swaps",
        AsyncMock(return_value=timescale_mod._CrashConvergence()),
    )
    monkeypatch.setattr(timescale_mod, "apply_pending", _fake_apply)
    monkeypatch.setattr(timescale_mod, "_restore_vanilla_table", AsyncMock(return_value=False))
    monkeypatch.setattr(timescale_mod, "_restore_vanilla_behaviors", AsyncMock(return_value=None))

    split_settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct:5432/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler:6432/taskq",
            "TASKQ_TIMESCALEDB_HYPERTABLES": "false",
        }
    )
    await timescale_mod.disable_hypertables(
        _ScratchConn(),  # type: ignore[arg-type]  # Why: narrow asyncpg stub for scratch apply_pending seam.
        schema="taskq",
        settings=split_settings,
    )

    shared_pooled = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN": "postgresql://u:p@pooler:6432/taskq",
            "TASKQ_TIMESCALEDB_HYPERTABLES": "false",
        }
    )
    await timescale_mod.disable_hypertables(
        _ScratchConn(),  # type: ignore[arg-type]  # Why: narrow asyncpg stub for scratch apply_pending seam.
        schema="taskq",
        settings=shared_pooled,
    )

    assert seen_prefer_sql == [False, True]


def test_migrate_up_emits_concurrent_progress_and_waiting_logs_to_stderr_without_capture_logs() -> (
    None
):
    """In a fresh configured CLI process, ``taskq migrate up`` configures
    structured logging at INFO by default so ``migration-advisory-lock-waiting``,
    ``migration-concurrent-index-started``, and
    ``migration-concurrent-index-completed`` reach stderr while keeping stdout
    clean."""
    import json
    import subprocess
    import sys

    src_dir = str(_REPO_ROOT / "src")
    env = clean_cli_subprocess_env(_REPO_ROOT)
    env["TASKQ_PG_DSN"] = "postgresql://user:password@localhost/taskq"
    script = """
import logging
import sys
from pathlib import Path
from unittest.mock import AsyncMock
import taskq
import taskq.cli as cli_mod
from taskq.cli import app
from taskq.migrate import Migration
from tests._migrate_cli_fakes import ConcurrentProgressConn

assert Path(taskq.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), taskq.__file__
assert logging.root.handlers == [], logging.root.handlers

cli_mod.asyncpg.connect = AsyncMock(return_value=ConcurrentProgressConn())
migration = Migration(
    version="90.50.00_01",
    phase="pre",
    description="concurrent_progress",
    filename="90.50.00_01_pre_concurrent_progress.sql",
    sql_template=(
        "-- taskq:no-transaction\\n"
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_prog_idx ON "{schema}".jobs (queue);\\n'
    ),
    use_transaction=False,
)
cli_mod.migrate_mod.discover = lambda: [migration]
app(["migrate", "up"], standalone_mode=False)
"""
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script, src_dir],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    assert "applied 1 migration(s):" in plain_cli_output(proc.stdout)
    assert "migration-concurrent-index-started" not in proc.stdout

    stderr_records = [
        json.loads(line) for line in proc.stderr.splitlines() if line.strip().startswith("{")
    ]
    events_by_name = {r.get("event"): r for r in stderr_records}
    assert "migration-advisory-lock-waiting" in events_by_name, stderr_records
    assert events_by_name["migration-advisory-lock-waiting"]["level"] == "info"
    assert "migration-concurrent-index-started" in events_by_name, stderr_records
    assert events_by_name["migration-concurrent-index-started"]["level"] == "info"
    assert "migration-concurrent-index-completed" in events_by_name, stderr_records
    assert events_by_name["migration-concurrent-index-completed"]["level"] == "info"
    assert events_by_name["migration-concurrent-index-completed"]["outcome"] == "ok"


def test_migrate_disable_hypertables_emits_info_logs_to_stderr_when_unconfigured() -> None:
    """In a fresh unconfigured CLI process, ``taskq migrate disable-hypertables``
    configures structured stderr logging at INFO so advisory-lock wait events
    actually reach stderr (fails if ``_configure_migrate_logging()`` is removed
    from ``_disable_hypertables``), while stdout stays clean."""
    import json
    import subprocess
    import sys

    src_dir = str(_REPO_ROOT / "src")
    env = clean_cli_subprocess_env(_REPO_ROOT)
    script = """
import logging
import sys
from pathlib import Path
from unittest.mock import AsyncMock
import taskq
import taskq.cli as cli_mod
from taskq.cli import app
from taskq.timescale import HypertableReport
from tests._migrate_cli_fakes import ContendedDisableConn

assert Path(taskq.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), taskq.__file__
assert logging.root.handlers == [], logging.root.handlers

cli_mod.asyncpg.connect = AsyncMock(return_value=ContendedDisableConn())
cli_mod.disable_hypertables = AsyncMock(return_value=HypertableReport())
app(["migrate", "disable-hypertables"], standalone_mode=False)
"""
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script, src_dir],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    assert "no hypertables to disable" in plain_cli_output(proc.stdout)
    assert "migration-advisory-lock-waiting" not in proc.stdout

    stderr_records = [
        json.loads(line) for line in proc.stderr.splitlines() if line.strip().startswith("{")
    ]
    events_by_name = {r.get("event"): r for r in stderr_records}
    assert "migration-advisory-lock-waiting" in events_by_name, stderr_records
    assert events_by_name["migration-advisory-lock-waiting"]["level"] == "info"


def test_migrate_status_emits_invalid_index_warning_to_stderr_when_unconfigured() -> None:
    """In a fresh unconfigured CLI process, ``taskq migrate status`` configures
    structured stderr logging so ``migrate-status-invalid-index-check-failed``
    is formatted and emitted through TaskQ's logging chain while stdout keeps
    the status report clean."""
    import json
    import subprocess
    import sys

    src_dir = str(_REPO_ROOT / "src")
    env = clean_cli_subprocess_env(_REPO_ROOT)
    script = """
import logging
import sys
from pathlib import Path
from unittest.mock import AsyncMock
import taskq
import taskq.cli as cli_mod
from taskq.cli import app
from tests._migrate_cli_fakes import StatusInvalidIndexFailConn

assert Path(taskq.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), taskq.__file__
assert logging.root.handlers == [], logging.root.handlers

cli_mod.asyncpg.connect = AsyncMock(return_value=StatusInvalidIndexFailConn())
cli_mod.migrate_mod.discover = lambda: []
app(["migrate", "status"], standalone_mode=False)
"""
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script, src_dir],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    assert "schema: taskq" in plain_cli_output(proc.stdout)
    assert "migrate-status-invalid-index-check-failed" not in proc.stdout

    stderr_records = [
        json.loads(line) for line in proc.stderr.splitlines() if line.strip().startswith("{")
    ]
    events_by_name = {r.get("event"): r for r in stderr_records}
    assert "migrate-status-invalid-index-check-failed" in events_by_name, stderr_records
    record = events_by_name["migrate-status-invalid-index-check-failed"]
    assert record["level"] == "warning"
    assert record["schema"] == "taskq"
    assert record["error_type"] == "RuntimeError"


@pytest.mark.parametrize(
    "argv",
    [("migrate", "status"), ("migrate", "up"), ("migrate", "disable-hypertables")],
    ids=["migrate-status", "migrate-up", "migrate-disable-hypertables"],
)
def test_migrate_cli_preserves_host_structlog_processor_chain(
    monkeypatch: Any,
    argv: tuple[str, ...],
) -> None:
    """In-process CLI invocations must not clobber a host-configured structlog
    processor chain (or ``capture_logs``)."""
    import structlog

    from taskq.timescale import HypertableReport

    _patch_connect(monkeypatch)
    monkeypatch.setattr(cli_mod.migrate_mod, "list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr(cli_mod.migrate_mod, "checksum_drifts", AsyncMock(return_value={}))
    monkeypatch.setattr(cli_mod.migrate_mod, "list_invalid_indexes", AsyncMock(return_value=[]))
    monkeypatch.setattr(cli_mod.migrate_mod, "discover", list)
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending", AsyncMock(return_value=[]))
    monkeypatch.setattr(cli_mod, "disable_hypertables", AsyncMock(return_value=HypertableReport()))

    recorded_events: list[dict[str, object]] = []

    def _host_processor(
        _logger: object, _method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        recorded_events.append(dict(event_dict))
        return event_dict

    host_processors: list[structlog.types.Processor] = [
        _host_processor,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=host_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )

    result = runner.invoke(app, list(argv))
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert structlog.get_config()["processors"] is host_processors

    # Host processor still intercepts subsequent events cleanly.
    cli_mod.logger.info("host-chain-check")
    assert any(e.get("event") == "host-chain-check" for e in recorded_events)


_CLEAN_MIGRATE_UP_LOGGING_SCRIPT = """
import logging
import sys
from pathlib import Path
from unittest.mock import AsyncMock
import taskq
import taskq.cli as cli_mod
from taskq.cli import app
from taskq.migrate import Migration
from tests._migrate_cli_fakes import ConcurrentProgressConn

assert Path(taskq.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), taskq.__file__
assert logging.root.handlers == [], logging.root.handlers

cli_mod.asyncpg.connect = AsyncMock(return_value=ConcurrentProgressConn())
migration = Migration(
    version="90.50.00_01",
    phase="pre",
    description="concurrent_progress",
    filename="90.50.00_01_pre_concurrent_progress.sql",
    sql_template=(
        "-- taskq:no-transaction\\n"
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_prog_idx ON "{schema}".jobs (queue);\\n'
    ),
    use_transaction=False,
)
cli_mod.migrate_mod.discover = lambda: [migration]
app(["migrate", "up"], standalone_mode=False)
"""


@pytest.mark.parametrize(
    (
        "env_overrides",
        "expect_json",
        "expected_events",
        "suppressed_events",
    ),
    [
        pytest.param(
            {
                "TASKQ_LOG_LEVEL": "WARNING",
                "TASKQ_LOG_FORMAT": "json",
                "TASKQ_LOG_EVENTS_LEVEL": "info",
            },
            True,
            ("migration-no-transaction",),
            (
                "migration-starting",
                "migration-advisory-lock-waiting",
                "migration-concurrent-index-started",
                "migration-concurrent-index-completed",
            ),
            id="log-level-warning-suppresses-info-keeps-warning",
        ),
        pytest.param(
            {
                "TASKQ_LOG_LEVEL": "INFO",
                "TASKQ_LOG_FORMAT": "console",
                "TASKQ_LOG_EVENTS_LEVEL": "info",
            },
            False,
            (
                "migration-starting",
                "migration-advisory-lock-waiting",
                "migration-no-transaction",
                "migration-concurrent-index-started",
                "migration-concurrent-index-completed",
            ),
            (),
            id="log-format-console-renders-non-json-lines",
        ),
        pytest.param(
            {
                "TASKQ_LOG_LEVEL": "INFO",
                "TASKQ_LOG_FORMAT": "json",
                "TASKQ_LOG_EVENTS_LEVEL": "info",
            },
            True,
            (
                "migration-starting",
                "migration-advisory-lock-waiting",
                "migration-no-transaction",
                "migration-concurrent-index-started",
                "migration-concurrent-index-completed",
            ),
            (),
            id="log-format-json-emits-json-lines",
        ),
        pytest.param(
            {
                "TASKQ_LOG_LEVEL": "INFO",
                "TASKQ_LOG_FORMAT": "json",
                "TASKQ_LOG_EVENTS_LEVEL": "warning",
            },
            True,
            (
                "migration-starting",
                "migration-advisory-lock-waiting",
                "migration-no-transaction",
                "migration-concurrent-index-started",
            ),
            ("migration-concurrent-index-completed",),
            id="log-events-level-warning-suppresses-happy-path-keeps-anomaly-and-unclassified",
        ),
        pytest.param(
            {
                "TASKQ_LOG_LEVEL": "INFO",
                "TASKQ_LOG_FORMAT": "json",
                "TASKQ_LOG_EVENTS_LEVEL": "off",
            },
            True,
            (
                "migration-starting",
                "migration-no-transaction",
                "migration-concurrent-index-started",
            ),
            (
                "migration-advisory-lock-waiting",
                "migration-concurrent-index-completed",
            ),
            id="log-events-level-off-suppresses-classified-info-keeps-unclassified-and-warnings",
        ),
    ],
)
def test_migrate_cli_logging_honours_operator_level_format_and_events_level(
    env_overrides: dict[str, str],
    expect_json: bool,
    expected_events: tuple[str, ...],
    suppressed_events: tuple[str, ...],
) -> None:
    """In a clean unconfigured CLI process, ``_configure_migrate_logging()``
    forwards ``TASKQ_LOG_LEVEL``, ``TASKQ_LOG_FORMAT``, and
    ``TASKQ_LOG_EVENTS_LEVEL`` to ``configure_cli_logging_if_unconfigured``."""
    import json
    import subprocess
    import sys

    src_dir = str(_REPO_ROOT / "src")
    env = {**clean_cli_subprocess_env(_REPO_ROOT), **env_overrides}
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", _CLEAN_MIGRATE_UP_LOGGING_SCRIPT, src_dir],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    assert "applied 1 migration(s):" in plain_cli_output(proc.stdout)

    stderr_lines = [line for line in proc.stderr.splitlines() if line.strip()]
    if expect_json:
        records = [json.loads(line) for line in stderr_lines]
        emitted = {r.get("event") for r in records}
        for event in expected_events:
            assert event in emitted, records
        for event in suppressed_events:
            assert event not in emitted, records
    else:
        assert not any(line.lstrip().startswith("{") for line in stderr_lines), stderr_lines
        plain_stderr = plain_cli_output(proc.stderr)
        for event in expected_events:
            assert event in plain_stderr, plain_stderr
        for event in suppressed_events:
            assert event not in plain_stderr, plain_stderr
