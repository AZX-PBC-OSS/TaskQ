"""Unit tests for the migration runner: ``apply_pending`` phase-ordering guard,
truncation interplay, advisory-lock timeout handling, bounded teardown in
``apply_pending_locked``, and the read-only ``schema_status`` /
``SchemaStatus`` contract — using fabricated migration sets and fake
connections with no real database needed.

The integration scenarios against the real 01.00.03 migration set live in
tests/test_idempotency_scope_migrations.py::TestPhaseOrderingGuard; the
real-PostgreSQL ``schema_status`` scenarios live in
tests/test_migrate_coverage.py.
"""

import asyncio
import hashlib
import re
from collections.abc import Awaitable, Callable
from dataclasses import FrozenInstanceError
from importlib import resources
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import structlog.testing

from taskq import migrate as migrate_mod
from taskq._migrate_concurrent import (
    get_failure_context,
    strip_concurrently,
    validate_no_transaction_index_statements,
)
from taskq.migrate import Migration
from tests._advisory_fake import AdvisoryLockState


class _FakeTx:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


class _FakeMigrateConn:
    """asyncpg connection stand-in for apply_pending.

    Reports schema_migrations as existing, serves the given applied keys,
    answers the capability probe's ``server_version_num`` read, and
    records executed SQL so tests can assert what actually ran.
    """

    def __init__(self, applied: set[str], *, server_version_num: int = 180006) -> None:
        self._applied = applied
        self._server_version_num = server_version_num
        self.executed: list[str] = []
        self._advisory = AdvisoryLockState()
        self._backend_pid = 4242

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    def get_server_pid(self) -> int:
        return self._backend_pid

    async def fetchval(self, sql: str, *args: object) -> object:
        verdict = self._advisory.handle_fetchval(sql)
        if verdict is not None:
            self.executed.append(sql)
            return verdict
        if "server_version_num" in sql:
            # The probe's fallback: this stand-in models a connection whose
            # version metadata is unusable (a pooler shape), so the version
            # has to come from the server. See tests/test_pg_capabilities.py
            # for the metadata path and the zero-round-trip guarantee.
            return self._server_version_num
        if "information_schema.tables" in sql:
            return True  # schema_migrations table exists
        if "current_setting('lock_timeout')" in sql:
            return "0"
        raise AssertionError(f"unmatched fetchval: {sql}")

    async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
        # Checksums are computed over the schema-rendered SQL, so the
        # stand-in must hash with the same schema the caller passed
        # (parsed from the ledger query itself) or every applied key
        # would look drifted under the fail-closed contract.
        match = re.search(r'FROM "([^"]+)"\.schema_migrations', sql)
        schema = match.group(1) if match else "taskq"
        checksums = {
            m.key: m.checksum(schema) for m in migrate_mod.discover() if m.key in self._applied
        }
        return [
            {"version": key, "checksum": checksums.get(key, "")} for key in sorted(self._applied)
        ]

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append(sql)
        return "OK"


def _make_migration(version: str, phase: str) -> Migration:
    return Migration(
        version=version,
        phase=phase,  # type: ignore[arg-type]  # Why: test fixture; Phase is Literal["pre", "post"].
        description=f"{version} {phase}",
        filename=f"{version}_{phase}_fabricated.sql",
        sql_template="SELECT 1;",
    )


def _patch_discover(monkeypatch: Any, migrations: list[Migration]) -> None:
    # discover() sorts by (version, pre-before-post); apply_pending does
    # not re-sort, so the patched list must already be in that order.
    ordered = sorted(migrations, key=lambda m: (m.version, 0 if m.phase == "pre" else 1))
    monkeypatch.setattr(migrate_mod, "discover", lambda: ordered)


# ── post-only version (no pre sibling) ──────────────────────────


async def test_post_only_version_is_allowed(monkeypatch: Any) -> None:
    """A post migration whose version has no pre-phase counterpart is not
    guarded -- the ordering rule only binds pre/post pairs."""
    _patch_discover(
        monkeypatch,
        [
            _make_migration("01.00.00_01", "pre"),
            _make_migration("02.00.00_01", "post"),
        ],
    )
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre"})

    applied = await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    assert [m.key for m in applied] == ["02.00.00_01:post"]


# ── truncation interplay ─────────────────────────────────────────


def _two_pair_migrations() -> list[Migration]:
    return [
        _make_migration("01.00.00_01", "pre"),
        _make_migration("01.00.03_01", "pre"),
        _make_migration("01.00.03_01", "post"),
        _make_migration("02.00.00_01", "pre"),
        _make_migration("02.00.00_01", "post"),
    ]


async def test_max_steps_truncation_does_not_trip_guard(monkeypatch: Any) -> None:
    """--phase post --max-steps 1 with two pending posts: the run applies
    only the first post (whose pre is applied); the guard must not refuse
    over the LATER post (whose pre is not applied) that truncation cut."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre"})

    applied = await migrate_mod.apply_pending(
        conn,
        schema="taskq",
        phase="post",
        max_steps=1,  # type: ignore[arg-type]
    )

    assert [m.key for m in applied] == ["01.00.03_01:post"]


async def test_target_truncation_does_not_trip_guard(monkeypatch: Any) -> None:
    """--phase post --target <first-post-version>: same reasoning as
    max_steps -- the target is inclusive and cuts the unguarded tail."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre"})

    applied = await migrate_mod.apply_pending(
        conn,
        schema="taskq",
        phase="post",
        target="01.00.03_01",  # type: ignore[arg-type]
    )

    assert [m.key for m in applied] == ["01.00.03_01:post"]


async def test_guard_still_refuses_unguarded_post_within_truncation(
    monkeypatch: Any,
) -> None:
    """Truncation must not become a way to sneak an unguarded post past the
    guard: targeting the second post directly still refuses."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre"})
    seen: list[str] = []

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(ValueError, match="cannot be applied before its pre-phase"),
    ):
        await migrate_mod.apply_pending(
            conn,
            schema="taskq",
            phase="post",
            max_steps=2,  # type: ignore[arg-type]
            on_migration_start=lambda m: seen.append(m.key),
        )

    assert _start_events(captured) == []
    assert seen == []


async def test_guard_passes_when_pre_applied_earlier_in_same_run(
    monkeypatch: Any,
) -> None:
    """A plain run over a fresh schema applies pre then post of the same
    version in one call -- the guard sees the pre as eligible."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied=set())

    applied = await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    keys = [m.key for m in applied]
    assert keys.index("01.00.03_01:pre") < keys.index("01.00.03_01:post")
    assert keys.index("02.00.00_01:pre") < keys.index("02.00.00_01:post")
    # Every migration executed inside its own transaction, in order.
    assert conn.executed.count("SELECT 1;") == 5


# ── target scoping: already-applied, phase-mismatched, and paired versions ──

_LEDGER_UPGRADE_MARKER = "ADD COLUMN IF NOT EXISTS use_transaction"


def _phase_split_migrations() -> list[Migration]:
    """A pre-only version and a post-only version, so a target can name a
    phase the run is not scoped to."""
    return [
        _make_migration("01.00.00_01", "pre"),
        _make_migration("01.00.01_01", "post"),
        _make_migration("01.00.02_01", "pre"),
    ]


class _DriftedLedgerConn(_FakeMigrateConn):
    """_FakeMigrateConn whose recorded checksums all differ from the files,
    so every applied migration is a checksum drift."""

    async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
        rows = await super().fetch(sql, *args)
        return [{**row, "checksum": "0" * 64} for row in rows]


async def test_already_applied_target_applies_nothing_and_skips_ledger_upgrade(
    monkeypatch: Any,
) -> None:
    """Re-running a bounded rollout whose target is already recorded must be
    a no-op: no later migration applies and the ledger's own upgrade DDL does
    not run over an empty apply."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre", "01.00.03_01:post"})

    applied = await migrate_mod.apply_pending(conn, schema="taskq", target="01.00.03_01")  # type: ignore[arg-type]

    assert applied == [], "an already-applied target must not cross into later pending migrations"
    assert "SELECT 1;" not in conn.executed
    assert _LEDGER_UPGRADE_MARKER not in " ".join(conn.executed)


async def test_already_applied_target_backfills_only_the_earlier_gap(monkeypatch: Any) -> None:
    """An already-applied target still applies an earlier pending migration,
    and never a migration ordered after the target."""
    _patch_discover(
        monkeypatch,
        [
            _make_migration("01.00.00_01", "pre"),
            _make_migration("01.00.01_01", "pre"),
            _make_migration("01.00.02_01", "pre"),
            _make_migration("01.00.03_01", "pre"),
        ],
    )
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.02_01:pre"})

    applied = await migrate_mod.apply_pending(conn, schema="taskq", target="01.00.02_01")  # type: ignore[arg-type]

    assert [m.key for m in applied] == ["01.00.01_01:pre"]


@pytest.mark.parametrize(
    ("phase", "target", "actual_phase"),
    [
        pytest.param("pre", "01.00.01_01", "post", id="pre-run-post-only-target"),
        pytest.param("post", "01.00.02_01", "pre", id="post-run-pre-only-target"),
    ],
)
async def test_phase_mismatched_target_is_refused_loudly(
    monkeypatch: Any, phase: migrate_mod.Phase, target: str, actual_phase: str
) -> None:
    """A target that exists only in another phase must refuse before any DDL
    instead of silently applying every pending migration in the requested
    phase."""
    _patch_discover(monkeypatch, _phase_split_migrations())
    conn = _FakeMigrateConn(applied=set())

    with pytest.raises(ValueError, match=f"has no {phase}-phase migration") as excinfo:
        await migrate_mod.apply_pending(  # type: ignore[arg-type]
            conn, schema="taskq", phase=phase, target=target
        )

    message = str(excinfo.value)
    assert target in message
    assert f"exists only in the {actual_phase} phase" in message
    assert "taskq migrate status" in message
    ctx = get_failure_context(excinfo.value)
    assert ctx is not None
    assert ctx.is_guard_error is True
    assert ctx.pre_execution_refusal is True
    assert ctx.guard_action is not None and f"--phase {actual_phase}" in ctx.guard_action
    assert conn.executed == [], "a refused run must execute no statement, DDL or otherwise"


async def test_unknown_target_report_blames_no_migration_and_never_suggests_restart(
    monkeypatch: Any,
) -> None:
    """An unknown target names no migration, so the diagnosis must not fall
    back to the first unrecorded file, and both report variants must stay on
    corrective guidance rather than claiming a restart self-heals."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre"})
    seen: list[str] = []

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(ValueError, match="unknown migration target") as excinfo,
    ):
        await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            target="99.99.99_01",
            on_migration_start=lambda m: seen.append(m.key),
        )

    assert _start_events(captured) == []
    assert seen == []
    d = await migrate_mod.diagnose_apply_failure(conn, "taskq", excinfo.value)  # type: ignore[arg-type]

    assert d.failed_filename is None, "an unknown target names no migration"
    assert d.pre_execution_refusal is True
    assert d.guard_rejected is True
    expected_lines = [
        f"migration run refused: {d.headline}",
        "Nothing was executed: the migration run was refused before any statement ran.",
        "Action: run `taskq migrate status` to list the bundled versions and pass "
        "one of them as `--target`.",
    ]
    assert migrate_mod.render_apply_failure_lines(d, startup=False) == expected_lines
    assert migrate_mod.render_apply_failure_lines(d, startup=True) == expected_lines


async def test_checksum_drift_report_blames_no_migration_and_never_suggests_restart(
    monkeypatch: Any,
) -> None:
    """Checksum drift refuses the run before any migration executes: diagnosis
    must not blame the first pending file, and both CLI and startup reports
    must give drift-specific restore/override guidance rather than claiming
    rollback or recommending a restart."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _DriftedLedgerConn(applied={"01.00.00_01:pre"})

    with pytest.raises(migrate_mod.ChecksumDriftError) as excinfo:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    d = await migrate_mod.diagnose_apply_failure(conn, "taskq", excinfo.value)  # type: ignore[arg-type]

    assert d.failed_filename is None, "checksum drift must not blame an unapplied pending file"
    assert d.pre_execution_refusal is True
    assert d.guard_rejected is True
    expected_lines = [
        f"migration run refused: {d.headline}",
        "Nothing was executed: the migration run was refused before any statement ran.",
        "Action: restore the drifted migration file(s) to what actually ran, "
        "or verify the database schema matches and re-run with "
        "`--allow-checksum-drift`.",
    ]
    cli_lines = migrate_mod.render_apply_failure_lines(d, startup=False)
    startup_lines = migrate_mod.render_apply_failure_lines(d, startup=True)
    assert cli_lines == expected_lines
    assert startup_lines == expected_lines
    assert "01.00.03_01_pre_fabricated.sql" not in "\n".join(startup_lines)
    assert "rolled back" not in "\n".join(startup_lines)
    assert "restart is safe" not in "\n".join(startup_lines)


async def test_unknown_target_refusal_precedes_checksum_drift_refusal(monkeypatch: Any) -> None:
    """An invalid invocation outranks a drifted ledger: the target is refused
    before checksum drift is even considered."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _DriftedLedgerConn(applied={"01.00.00_01:pre"})

    # Control: without a target the same ledger really does refuse on drift.
    with pytest.raises(migrate_mod.ChecksumDriftError):
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="unknown migration target"):
        await migrate_mod.apply_pending(conn, schema="taskq", target="99.99.99_01")  # type: ignore[arg-type]


async def test_valid_target_preserves_checksum_drift_refusal_and_override(
    monkeypatch: Any,
) -> None:
    """Bounding a run never bypasses ledger provenance checks, even when the
    target is already applied and the bounded apply list is empty."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    applied = {"01.00.00_01:pre"}

    with pytest.raises(migrate_mod.ChecksumDriftError):
        await migrate_mod.apply_pending(
            _DriftedLedgerConn(applied=applied),
            schema="taskq",
            target="01.00.00_01",  # type: ignore[arg-type]
        )

    # Provenance covers the entire ledger, including applied migrations beyond
    # the requested target bound.
    with pytest.raises(migrate_mod.ChecksumDriftError) as beyond_exc:
        await migrate_mod.apply_pending(
            _DriftedLedgerConn(applied={"01.00.03_01:pre"}),
            schema="taskq",
            target="01.00.00_01",  # type: ignore[arg-type]
        )
    assert [d.key for d in beyond_exc.value.drifts] == ["01.00.03_01:pre"]

    conn = _DriftedLedgerConn(applied=applied)
    result = await migrate_mod.apply_pending(
        conn,
        schema="taskq",
        target="01.00.00_01",
        allow_checksum_drift=True,  # type: ignore[arg-type]
    )

    assert result == []
    assert "SELECT 1;" not in conn.executed
    assert _LEDGER_UPGRADE_MARKER not in " ".join(conn.executed)


async def test_paired_version_target_includes_both_phases(monkeypatch: Any) -> None:
    """With no phase filter, a paired-version target includes both its pre and
    its post file while leaving later versions pending; the rerun is empty."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre"})

    applied = await migrate_mod.apply_pending(conn, schema="taskq", target="01.00.03_01")  # type: ignore[arg-type]

    assert [m.key for m in applied] == ["01.00.03_01:pre", "01.00.03_01:post"]
    rerun_conn = _FakeMigrateConn(
        applied={"01.00.00_01:pre", "01.00.03_01:pre", "01.00.03_01:post"}
    )
    rerun = await migrate_mod.apply_pending(rerun_conn, schema="taskq", target="01.00.03_01")  # type: ignore[arg-type]
    assert rerun == []


async def test_paired_version_target_under_phase_stops_at_that_phase(monkeypatch: Any) -> None:
    """--phase pre narrows a paired-version target to its pre file, leaving the
    post file and later versions pending; the rerun is empty."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre"})

    applied = await migrate_mod.apply_pending(
        conn,
        schema="taskq",
        phase="pre",
        target="01.00.03_01",  # type: ignore[arg-type]
    )

    assert [m.key for m in applied] == ["01.00.03_01:pre"]
    rerun_conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre"})
    rerun = await migrate_mod.apply_pending(
        rerun_conn,
        schema="taskq",
        phase="pre",
        target="01.00.03_01",  # type: ignore[arg-type]
    )
    assert rerun == []


async def test_already_applied_later_post_backfills_an_earlier_post(monkeypatch: Any) -> None:
    """A bounded rerun backfills an earlier pending post whose pre is applied,
    without crossing the already-applied later target."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(
        applied={
            "01.00.00_01:pre",
            "01.00.03_01:pre",
            "02.00.00_01:pre",
            "02.00.00_01:post",
        }
    )

    applied = await migrate_mod.apply_pending(conn, schema="taskq", target="02.00.00_01")  # type: ignore[arg-type]

    assert [m.key for m in applied] == ["01.00.03_01:post"]


async def test_already_applied_later_post_still_guards_a_missing_earlier_pre(
    monkeypatch: Any,
) -> None:
    """Target truncation must not become a way to sneak an unguarded post past
    the guard: with the earlier pre missing and the run scoped to posts, the
    refusal still fires."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "02.00.00_01:post"})

    with pytest.raises(ValueError, match="cannot be applied before its pre-phase"):
        await migrate_mod.apply_pending(
            conn,
            schema="taskq",
            phase="post",
            target="02.00.00_01",  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    ("target", "max_steps", "expected_keys"),
    [
        pytest.param(
            "02.00.00_01", 2, ["01.00.00_01:pre", "01.00.03_01:pre"], id="max-steps-first"
        ),
        pytest.param("01.00.00_01", 5, ["01.00.00_01:pre"], id="target-first"),
    ],
)
async def test_target_and_max_steps_both_bound_the_run(
    monkeypatch: Any, target: str, max_steps: int, expected_keys: list[str]
) -> None:
    """Both bounds apply: whichever is reached first stops the run."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied=set())

    applied = await migrate_mod.apply_pending(
        conn,
        schema="taskq",
        target=target,
        max_steps=max_steps,  # type: ignore[arg-type]
    )

    assert [m.key for m in applied] == expected_keys


# ── apply_pending: failure tagging for self-diagnosis ───────────────────


class _FailOnMarkerConn(_FakeMigrateConn):
    """_FakeMigrateConn whose execute raises when the SQL contains a marker.

    Lets a test fail one specific migration mid-apply while every other
    migration executes normally.
    """

    def __init__(self, applied: set[str], fail_marker: str) -> None:
        super().__init__(applied)
        self._fail_marker = fail_marker

    async def execute(self, sql: str, *args: object) -> str:
        if self._fail_marker in sql:
            raise RuntimeError(f"synthetic apply failure: {self._fail_marker}")
        return await super().execute(sql, *args)


def _failing_migration(
    version: str, phase: str, marker: str, *, use_transaction: bool
) -> Migration:
    return Migration(
        version=version,
        phase=phase,  # type: ignore[arg-type]  # Why: test fixture; Phase is Literal["pre", "post"].
        description="fabricated failing",
        filename=f"{version}_{phase}_fabricated.sql",
        sql_template=f"SELECT '{marker}';",
        use_transaction=use_transaction,
    )


async def test_apply_pending_tags_exception_with_failing_transactional_migration(
    monkeypatch: Any,
) -> None:
    """The self-diagnosis can only name the right file if the failure
    carries WHICH migration failed - the first-unrecorded-in-discover-order
    heuristic is wrong under ``--phase``. apply_pending must tag the raised
    exception with the failing migration and re-raise the same object (the
    type pins in test_migrate_no_transaction.py forbid wrapping)."""
    failing = _failing_migration("02.00.00_01", "pre", "tx-fail-marker", use_transaction=True)
    _patch_discover(monkeypatch, [_make_migration("01.00.00_01", "pre"), failing])
    conn = _FailOnMarkerConn(applied={"01.00.00_01:pre"}, fail_marker="tx-fail-marker")

    with pytest.raises(RuntimeError, match="synthetic apply failure") as excinfo:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    ctx = get_failure_context(excinfo.value)
    assert ctx is not None and ctx.failed_migration is failing


async def test_apply_pending_tags_exception_from_no_transaction_statement(
    monkeypatch: Any,
) -> None:
    """The no-transaction statement loop gets the same tagging: a mid-file
    statement failure is attributed to its own migration, not to whatever
    sorts first in discover() order."""
    failing = _failing_migration("02.00.00_01", "pre", "nt-fail-marker", use_transaction=False)
    _patch_discover(monkeypatch, [_make_migration("01.00.00_01", "pre"), failing])
    conn = _FailOnMarkerConn(applied={"01.00.00_01:pre"}, fail_marker="nt-fail-marker")

    with pytest.raises(RuntimeError, match="synthetic apply failure") as excinfo:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    ctx = get_failure_context(excinfo.value)
    assert ctx is not None and ctx.failed_migration is failing


# ── phase-ordering guard: failure-report attribution ────────────────────


async def test_phase_guard_failure_report_names_offending_migration(
    monkeypatch: Any,
) -> None:
    """``migrate up --phase post`` on a stale schema trips the ordering guard
    before the per-migration loop; the guard must attach typed
    ``MigrationFailureContext`` naming the offending migration so diagnosis
    attributes the report to it instead of falling back to the first-unrecorded
    heuristic."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied=set())  # stale schema: nothing applied yet

    with pytest.raises(ValueError, match="cannot be applied before its pre-phase") as excinfo:
        await migrate_mod.apply_pending(
            conn,
            schema="taskq",
            phase="post",  # type: ignore[arg-type]
        )

    d = await migrate_mod.diagnose_apply_failure(  # type: ignore[arg-type]  # Why: _FakeMigrateConn stands in for asyncpg.Connection; the diagnosis reads only fetchval/fetch.
        conn, "taskq", excinfo.value
    )

    assert d.failed_filename == "01.00.03_01_post_fabricated.sql", (
        "the report must name the offending post migration, not the first "
        "unapplied pre in discover() order"
    )
    assert d.pre_execution_refusal is True
    assert d.guard_rejected is True
    expected_lines = [
        f"migration 01.00.03_01_post_fabricated.sql failed: {d.headline}",
        "Nothing was executed: the migration run was refused before any statement ran.",
        "Action: run `taskq migrate up --phase pre` (or a plain `taskq migrate up`) "
        "first, then apply the post-phase migration.",
    ]
    assert migrate_mod.render_apply_failure_lines(d, startup=False) == expected_lines
    assert migrate_mod.render_apply_failure_lines(d, startup=True) == expected_lines


async def test_caller_transaction_refusal_diagnosis_reports_pre_execution_refusal(
    monkeypatch: Any,
) -> None:
    """Refusing a non-transactional migration inside a caller-owned open
    transaction attaches typed pre-execution refusal context so both CLI and
    startup reports accurately state nothing ran and instruct the caller to
    commit or roll back the outer transaction rather than claiming rollback
    or recommending a restart loop."""

    class _InTxConn(_FakeMigrateConn):
        def is_in_transaction(self) -> bool:
            return True

    nt = Migration(
        version="01.00.05_01",
        phase="pre",
        description="concurrent_index",
        filename="01.00.05_01_pre_concurrent_index.sql",
        sql_template=(
            "-- taskq:no-transaction\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON "{schema}".jobs (queue);\n'
        ),
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [nt])
    conn = _InTxConn(applied=set())

    with pytest.raises(ValueError, match="already inside a transaction") as excinfo:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    ctx = get_failure_context(excinfo.value)
    assert ctx is not None
    assert ctx.failed_migration is nt
    assert ctx.is_guard_error is True
    assert ctx.pre_execution_refusal is True

    d = await migrate_mod.diagnose_apply_failure(conn, "taskq", excinfo.value)  # type: ignore[arg-type]
    assert d.failed_filename == nt.filename
    assert d.pre_execution_refusal is True
    assert d.guard_rejected is True
    assert d.invalid_indexes == ()
    expected_lines = [
        f"migration {nt.filename} failed: {d.headline}",
        "Nothing was executed: the migration run was refused before any statement ran.",
        "Action: commit or roll back the caller-owned transaction before "
        "calling apply_pending() for non-transactional migrations.",
    ]
    assert migrate_mod.render_apply_failure_lines(d, startup=False) == expected_lines
    assert migrate_mod.render_apply_failure_lines(d, startup=True) == expected_lines


# ── transaction-control guard rejection: truthful report wording ─────────


async def test_guard_rejection_report_is_truthful_about_zero_execution(
    monkeypatch: Any,
) -> None:
    """A transaction-control guard rejection executes ZERO migration
    statements, and re-running fails identically until the offending line
    is removed - yet the report rendered the generic no-transaction wording
    ("statements before the failure remain applied", "the migration is
    idempotent"), both false for a guard rejection. The report must say
    nothing was executed and that the fix is removing the statement."""
    offending = Migration(
        version="01.00.02_01",
        phase="post",
        description="fabricated guard rejection",
        filename="01.00.02_01_post_txctl.sql",
        sql_template="-- taskq:no-transaction\nBEGIN;\nSELECT 1;",
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [offending])
    conn = _FakeMigrateConn(applied=set())

    with pytest.raises(ValueError, match="transaction-control") as excinfo:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    d = await migrate_mod.diagnose_apply_failure(  # type: ignore[arg-type]  # Why: _FakeMigrateConn stands in for asyncpg.Connection; the diagnosis reads only fetchval/fetch.
        conn, "taskq", excinfo.value
    )
    report = "\n".join(migrate_mod.render_apply_failure_lines(d))

    assert d.failed_filename == "01.00.02_01_post_txctl.sql"
    assert "Nothing was executed" in report
    assert "transaction-control statement 'BEGIN'" in report
    assert "fix the rejected migration file" in report
    assert "statements before the failure remain applied" not in report, (
        "false: a guard rejection executes zero statements"
    )
    assert "idempotent" not in report, (
        "false: re-running fails identically until the statement is removed"
    )


@pytest.mark.parametrize(
    ("bad_sql", "expected_exc_type"),
    [
        pytest.param(
            "SELECT 'ab' ~ '^[a-z]{2,3}$';\n",
            KeyError,
            id="unescaped-regex-quantifier-keyerror",
        ),
        pytest.param(
            "SELECT '{unclosed';\n",
            ValueError,
            id="unmatched-open-brace-valueerror",
        ),
        pytest.param(
            "SELECT '{}';\n",
            IndexError,
            id="empty-positional-brace-indexerror",
        ),
    ],
)
async def test_template_render_failure_attributes_offending_migration_and_executes_nothing(
    monkeypatch: Any,
    bad_sql: str,
    expected_exc_type: type[Exception],
) -> None:
    """When a later pending migration fails template rendering during planning,
    ``apply_pending`` preserves the original exception type, attributes
    ``failed_migration`` to the offending file (not an earlier valid file), and
    executes or ledgers neither migration."""
    first = Migration(
        version="01.00.00_01",
        phase="pre",
        description="valid_first",
        filename="01.00.00_01_pre_valid_first.sql",
        sql_template='SELECT 1 FROM "{schema}".jobs;\n',
    )
    second = Migration(
        version="01.00.00_02",
        phase="pre",
        description="bad_template",
        filename="01.00.00_02_pre_bad_template.sql",
        sql_template=bad_sql,
    )
    _patch_discover(monkeypatch, [first, second])
    conn = _FakeMigrateConn(applied=set())

    with pytest.raises(expected_exc_type) as exc_info:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    assert type(exc_info.value) is expected_exc_type
    ctx = get_failure_context(exc_info.value)
    assert ctx is not None
    assert ctx.failed_migration is second
    assert ctx.pre_execution_refusal is True
    assert ctx.is_guard_error is True
    assert conn.executed == [], "neither migration may execute or ledger when planning fails"

    diag = await migrate_mod.diagnose_apply_failure(conn, "taskq", exc_info.value)  # type: ignore[arg-type]
    assert diag.failed_filename == second.filename
    assert diag.pre_execution_refusal is True
    assert diag.guard_rejected is True
    assert diag.invalid_indexes == ()
    report = "\n".join(migrate_mod.render_apply_failure_lines(diag))
    assert second.filename in report
    assert first.filename not in report
    assert "Nothing was executed" in report


# ── per-migration start signal ──────────────────────────────────────────


def _record_event_on(timeline: list[tuple[str, Any]]) -> Callable[..., dict[str, Any]]:
    """structlog processor recording each emitted event on a shared timeline."""

    def processor(_logger: object, _method: str, event_dict: dict[str, Any]) -> dict[str, Any]:
        timeline.append(("event", dict(event_dict)))
        return event_dict

    return processor


class _TimelineConn(_FakeMigrateConn):
    """_FakeMigrateConn recording each statement on a shared timeline so a test
    can order the emitted start signal against the migration's own SQL."""

    def __init__(self, applied: set[str], timeline: list[tuple[str, Any]]) -> None:
        super().__init__(applied)
        self._timeline = timeline

    async def execute(self, sql: str, *args: object) -> str:
        self._timeline.append(("sql", sql))
        return await super().execute(sql, *args)


def _start_signal_migration(version: str, *, marker: str) -> Migration:
    """A transactional migration whose SQL carries *marker* so a test can tell
    its statement apart from every other statement on the connection."""
    return Migration(
        version=version,
        phase="pre",
        description="start_signal",
        filename=f"{version}_pre_start_signal.sql",
        sql_template=f"SELECT '{marker}';\n",
    )


def _start_events(captured: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [entry for entry in captured if entry.get("event") == "migration-starting"]


async def test_migration_starting_reports_identity_and_declared_mode_before_its_sql(
    monkeypatch: Any,
) -> None:
    """Every migration entering execution logs ``migration-starting`` with its
    own identity, schema, phase, and DECLARED transaction mode (what the ledger
    records, not the effective mode), and the line lands before that
    migration's first statement so a crash mid-migration attributes to the
    migration that was running."""
    transactional = _start_signal_migration("01.00.00_01", marker="tx_start_marker")
    non_transactional = Migration(
        version="01.00.01_01",
        phase="pre",
        description="start_signal_no_transaction",
        filename="01.00.01_01_pre_start_signal_no_transaction.sql",
        sql_template="-- taskq:no-transaction\nSELECT 'no_tx_start_marker';\n",
        use_transaction=False,
    )
    post_migration = Migration(
        version="01.00.01_01",
        phase="post",
        description="start_signal_post",
        filename="01.00.01_01_post_start_signal_post.sql",
        sql_template="SELECT 'post_start_marker';\n",
    )
    _patch_discover(monkeypatch, [transactional, non_transactional, post_migration])

    timeline: list[tuple[str, Any]] = []
    conn = _TimelineConn(applied=set(), timeline=timeline)
    with structlog.testing.capture_logs(processors=[_record_event_on(timeline)]) as captured:
        applied = await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="custom_schema",
            phase=None,
            on_migration_start=lambda m: timeline.append(("callback", m.key)),
        )

    assert [m.key for m in applied] == [
        transactional.key,
        non_transactional.key,
        post_migration.key,
    ]
    assert _start_events(captured) == [
        {
            "event": "migration-starting",
            "key": transactional.key,
            "filename": transactional.filename,
            "schema": "custom_schema",
            "phase": "pre",
            "transactional": True,
            "log_level": "info",
        },
        {
            "event": "migration-starting",
            "key": non_transactional.key,
            "filename": non_transactional.filename,
            "schema": "custom_schema",
            "phase": "pre",
            "transactional": False,
            "log_level": "info",
        },
        {
            "event": "migration-starting",
            "key": post_migration.key,
            "filename": post_migration.filename,
            "schema": "custom_schema",
            "phase": "post",
            "transactional": True,
            "log_level": "info",
        },
    ]

    for migration, marker in (
        (transactional, "tx_start_marker"),
        (non_transactional, "no_tx_start_marker"),
        (post_migration, "post_start_marker"),
    ):
        start_index = next(
            i
            for i, (kind, payload) in enumerate(timeline)
            if kind == "event"
            and payload["event"] == "migration-starting"
            and payload["key"] == migration.key
        )
        callback_index = next(
            i
            for i, (kind, payload) in enumerate(timeline)
            if kind == "callback" and payload == migration.key
        )
        sql_index = next(
            i for i, (kind, payload) in enumerate(timeline) if kind == "sql" and marker in payload
        )
        assert start_index < callback_index < sql_index, (
            f"{migration.key} must log, invoke the callback, then execute its first statement"
        )


async def test_on_migration_start_receives_pending_migrations_in_execution_order(
    monkeypatch: Any,
) -> None:
    """The hook receives the discovered ``Migration`` objects themselves, once
    each, in execution order - and never an already-applied migration."""
    first = _make_migration("01.00.00_01", "pre")
    second = _make_migration("01.00.01_01", "pre")
    already_applied = _make_migration("01.00.02_01", "pre")
    _patch_discover(monkeypatch, [first, second, already_applied])
    seen: list[Migration] = []

    await migrate_mod.apply_pending(
        _FakeMigrateConn(applied={already_applied.key}),  # type: ignore[arg-type]
        schema="taskq",
        on_migration_start=seen.append,
    )

    assert [m.key for m in seen] == [first.key, second.key]
    assert seen[0] is first and seen[1] is second


@pytest.mark.parametrize(
    "run_kwargs",
    [
        pytest.param({"_transactional_scratch": True}, id="transactional-scratch"),
        pytest.param({"_plain_concurrent_indexes": True}, id="plain-concurrent-indexes"),
    ],
)
async def test_start_signal_fires_once_per_pending_migration_in_internal_scratch_modes(
    monkeypatch: Any,
    run_kwargs: dict[str, bool],
) -> None:
    """Both private execution seams (``disable_hypertables``' scratch rebuild
    and the testing template DB) still emit one start signal per pending
    migration and report the declared mode."""
    migrations = [
        Migration(
            version="01.00.00_01",
            phase="pre",
            description="scratch_mode",
            filename="01.00.00_01_pre_scratch_mode.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_scratch_idx ON "{schema}".jobs (queue);\n'
            ),
            use_transaction=False,
        ),
        Migration(
            version="01.00.01_01",
            phase="pre",
            description="scratch_mode_second",
            filename="01.00.01_01_pre_scratch_mode_second.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_scratch_second_idx ON "{schema}".jobs (queue);\n'
            ),
            use_transaction=False,
        ),
    ]
    _patch_discover(monkeypatch, migrations)
    seen: list[str] = []
    conn = _FakeMigrateConn(applied=set())

    with structlog.testing.capture_logs() as captured:
        await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=lambda m: seen.append(m.key),
            **run_kwargs,
        )

    assert [e["key"] for e in _start_events(captured)] == [m.key for m in migrations]
    assert {e["transactional"] for e in _start_events(captured)} == {False}
    assert seen == [m.key for m in migrations]
    index_statements = [sql for sql in conn.executed if "CREATE INDEX" in sql]
    assert len(index_statements) == len(migrations)
    assert all("CONCURRENTLY" not in sql for sql in index_statements)


@pytest.mark.parametrize(
    "bound",
    [
        pytest.param({"max_steps": 1}, id="max-steps-truncated"),
        pytest.param({"target": "01.00.03_01"}, id="target-truncated"),
    ],
)
async def test_migrations_that_never_enter_execution_emit_no_start_signal(
    monkeypatch: Any,
    bound: dict[str, object],
) -> None:
    """Already-applied, phase-filtered, and truncated migrations never reach
    the loop, so only the migration that actually runs signals its start."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    seen: list[str] = []
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre", "02.00.00_01:pre"})

    with structlog.testing.capture_logs() as captured:
        await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            phase="post",  # type: ignore[arg-type]
            on_migration_start=lambda m: seen.append(m.key),
            **bound,  # type: ignore[arg-type]
        )

    assert [e["key"] for e in _start_events(captured)] == ["01.00.03_01:post"]
    assert seen == ["01.00.03_01:post"]


async def test_up_to_date_schema_emits_no_start_signal(monkeypatch: Any) -> None:
    """Re-running ``migrate up`` against a fully migrated schema applies
    nothing and therefore signals nothing."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)
    seen: list[str] = []
    conn = _FakeMigrateConn(applied={m.key for m in migrations})

    with structlog.testing.capture_logs() as captured:
        applied = await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=lambda m: seen.append(m.key),
        )

    assert applied == []
    assert _start_events(captured) == []
    assert seen == []


async def test_guard_error_refusal_emits_no_start_signal_and_keeps_its_attribution(
    monkeypatch: Any,
) -> None:
    """A malformed ``-- taskq:no-transaction`` file is refused pre-execution:
    it starts nothing, hands nothing to the hook, and its failure still names
    the offending file so diagnosis reports zero execution."""
    malformed = Migration(
        version="01.00.01_01",
        phase="pre",
        description="malformed_transaction_control",
        filename="01.00.01_01_pre_malformed_transaction_control.sql",
        sql_template="-- taskq:no-transaction\nBEGIN;\nSELECT 1;\n",
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [malformed])
    seen: list[str] = []

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(ValueError, match="transaction-control") as exc_info,
    ):
        await migrate_mod.apply_pending(
            _FakeMigrateConn(applied=set()),  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=lambda m: seen.append(m.key),
        )

    assert _start_events(captured) == []
    assert seen == []
    ctx = get_failure_context(exc_info.value)
    assert ctx is not None and ctx.failed_migration is malformed


async def test_checksum_drift_refusal_emits_no_start_signal(monkeypatch: Any) -> None:
    """A drifted ledger refuses the run before the loop: nothing signals a
    start and no migration is handed to the hook."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    seen: list[str] = []
    conn = _DriftedLedgerConn(applied={"01.00.00_01:pre"})

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(migrate_mod.ChecksumDriftError),
    ):
        await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=lambda m: seen.append(m.key),
        )

    assert _start_events(captured) == []
    assert seen == []


async def test_caller_transaction_refusal_emits_no_start_signal(monkeypatch: Any) -> None:
    """A non-transactional migration refused because the caller owns an open
    transaction signals nothing: it never entered execution."""

    class _InTxConn(_FakeMigrateConn):
        def is_in_transaction(self) -> bool:
            return True

    nt = Migration(
        version="01.00.01_01",
        phase="pre",
        description="no_transaction_in_caller_tx",
        filename="01.00.01_01_pre_no_transaction_in_caller_tx.sql",
        sql_template="-- taskq:no-transaction\nSELECT 1;\n",
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [nt])
    seen: list[str] = []

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(ValueError, match="already inside a transaction"),
    ):
        await migrate_mod.apply_pending(
            _InTxConn(applied=set()),  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=lambda m: seen.append(m.key),
        )

    assert _start_events(captured) == []
    assert seen == []


async def test_callback_failure_stops_the_run_with_zero_sql_for_that_migration(
    monkeypatch: Any,
) -> None:
    """A raising ``on_migration_start`` stops the run as
    ``MigrationStartCallbackError``: earlier migrations stay applied, the
    failing one and every later one execute no SQL, the cause is chained, and
    no failed-migration context is attached because no SQL failed."""
    first = _start_signal_migration("01.00.00_01", marker="first_start_marker")
    second = _start_signal_migration("01.00.01_01", marker="second_start_marker")
    third = _start_signal_migration("01.00.02_01", marker="third_start_marker")
    _patch_discover(monkeypatch, [first, second, third])
    conn = _FakeMigrateConn(applied=set())
    sink_closed = RuntimeError("progress sink is closed")

    def _refuse_second(migration: Migration) -> None:
        if migration.key == second.key:
            raise sink_closed

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(migrate_mod.MigrationStartCallbackError) as exc_info,
    ):
        await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=_refuse_second,
        )

    error = exc_info.value
    assert error.migration is second
    assert error.__cause__ is sink_closed
    assert get_failure_context(error) is None, "no SQL failed, so nothing may blame a migration"
    assert second.filename in str(error)
    assert "no SQL for that migration was executed" in str(error)
    # The refused migration's start line lands (the hook runs after it) and the
    # run never reaches the third.
    assert [e["key"] for e in _start_events(captured)] == [first.key, second.key]
    executed = " ".join(conn.executed)
    assert "first_start_marker" in executed
    assert "second_start_marker" not in executed
    assert "third_start_marker" not in executed
    assert sum("INSERT INTO" in sql for sql in conn.executed) == 1, (
        "only the migration applied before the failure is recorded"
    )


@pytest.mark.parametrize(
    "exception_type",
    [
        pytest.param(asyncio.CancelledError, id="cancelled"),
        pytest.param(KeyboardInterrupt, id="keyboard-interrupt"),
        pytest.param(SystemExit, id="system-exit"),
    ],
)
async def test_callback_control_flow_exceptions_escape_unwrapped(
    monkeypatch: Any,
    exception_type: type[BaseException],
) -> None:
    """Cancellation and process-control signals are not callback failures:
    they retain their identity and execute none of the migration's SQL."""
    migration = _start_signal_migration("01.00.00_01", marker="control_flow_marker")
    _patch_discover(monkeypatch, [migration])
    conn = _FakeMigrateConn(applied=set())
    control = exception_type("stop migration startup")

    def _interrupt(_migration: Migration) -> None:
        raise control

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(exception_type) as exc_info,
    ):
        await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            on_migration_start=_interrupt,
        )

    assert exc_info.value is control
    assert not isinstance(exc_info.value, migrate_mod.MigrationStartCallbackError)
    assert get_failure_context(exc_info.value) is None
    assert [e["key"] for e in _start_events(captured)] == [migration.key]
    assert not any("control_flow_marker" in sql for sql in conn.executed)


# ── migration_advisory_lock: reset-failure visibility ────────────────────


class _FailLockTimeoutResetConn(_FakeMigrateConn):
    """_FakeMigrateConn whose ``SET lock_timeout = 0`` reset raises - a
    caller-owned connection whose session is wedged. Every other SQL
    (acquire, DDL, unlock) completes normally."""

    def __init__(self, applied: set[str]) -> None:
        super().__init__(applied)
        self.reset_attempts = 0

    async def execute(self, sql: str, *args: object) -> str:
        if sql == "SET lock_timeout = 0":
            self.reset_attempts += 1
            raise RuntimeError("synthetic lock_timeout reset failure")
        return await super().execute(sql, *args)


async def test_migration_advisory_lock_warns_when_reset_fails() -> None:
    """A caller-owned connection whose ``SET lock_timeout`` reset silently
    fails keeps lock_timeout=120000ms for the rest of the session - later
    deliberate long lock waits abort at 120s. The reset failure must be
    visible to the connection's owner: log a warning naming the connection,
    without raising or invalidating the lock flow (acquire, body, and
    unlock still complete normally)."""
    conn = _FailLockTimeoutResetConn(applied=set())
    body_ran = False

    with structlog.testing.capture_logs() as captured:
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: _FakeMigrateConn stands in for asyncpg.Connection.
            conn, lock_timeout=120.0, schema="taskq"
        ):
            body_ran = True

    assert body_ran, "a reset failure must not abort the lock flow"
    assert conn.reset_attempts == 1
    executed = " ".join(conn.executed)
    assert "pg_try_advisory_lock" in executed
    assert "pg_advisory_unlock" in executed
    reset_warnings = [
        e
        for e in captured
        if e.get("log_level") == "warning"
        and e.get("event") == "migration-lock-timeout-reset-failed"
    ]
    assert reset_warnings, (
        "the swallowed reset failure must be logged: the caller-owned "
        "connection keeps its session lock_timeout"
    )
    warning = reset_warnings[0]
    assert warning.get("operation") == "widen_after_advisory_lock"
    assert warning.get("target_lock_timeout") == "0"
    assert warning.get("residual_lock_timeout") == "unchanged"
    assert warning.get("backend_pid") == conn.get_server_pid()
    assert warning.get("error_type") == "RuntimeError"
    assert "conn" not in warning


# ── migration_advisory_lock: statement_timeout widening ──────────────


async def test_migration_advisory_lock_widens_statement_timeout_before_the_apply_phase() -> None:
    """The apply phase must run with the session statement_timeout widened
    to unlimited: a caller-supplied session bound (server_settings, a
    role/database default, a DSN options clause) would abort a long DDL
    statement - an index build over a large table - mid-statement, and
    identically on every retry, since the runner re-executes the same
    migration after a failure. The widening happens once, under the
    advisory lock, after the acquire and before any apply-phase statement
    (the same position the lock_timeout reset occupies)."""
    conn = _FakeMigrateConn(applied=set())
    body_ran = False

    async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: _FakeMigrateConn stands in for asyncpg.Connection.
        conn, lock_timeout=120.0, schema="taskq"
    ):
        await conn.execute("SELECT 1 AS apply_phase_marker")
        body_ran = True

    assert body_ran
    executed = conn.executed
    assert "pg_try_advisory_lock" in " ".join(executed)
    lock_idx = next(i for i, sql in enumerate(executed) if "pg_try_advisory_lock" in sql)
    apply_idx = next(i for i, sql in enumerate(executed) if "apply_phase_marker" in sql)
    for widen in (
        "SET lock_timeout = 0",
        "SET statement_timeout = 0",
        "SET transaction_timeout = 0",
    ):
        assert executed.count(widen) == 1, f"{widen} must run once for the whole apply phase"
        assert lock_idx < executed.index(widen) < apply_idx, (
            f"{widen} must run after acquiring the lock and before applying migrations: {executed}"
        )


class _ContendedLockConn(_FakeMigrateConn):
    """_FakeMigrateConn whose ``pg_try_advisory_lock`` returns ``False`` - a
    caller-owned connection that loses the lock race. Every other SQL
    completes normally."""

    def __init__(self, applied: set[str]) -> None:
        super().__init__(applied)
        self.acquire_attempts = 0

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            self.acquire_attempts += 1
            return False
        return await super().fetchval(sql, *args)


async def test_migration_advisory_lock_contention_does_not_widen_statement_timeout() -> None:
    """Losing the lock race must return the caller-owned connection with
    zero session GUC mutations (lock_timeout, statement_timeout, or
    transaction_timeout) and emit the waiting info log.
    """
    conn = _ContendedLockConn(applied=set())

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(SystemExit, match="another process is applying migrations"),
    ):
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: _FakeMigrateConn stands in for asyncpg.Connection.
            conn, lock_timeout=0.08, schema="taskq"
        ):
            pytest.fail("the body must never run when the lock is not acquired")

    assert conn.acquire_attempts >= 1
    assert conn.executed == [], (
        "a contention exit mutated session GUCs on a caller-owned connection "
        f"that merely lost the lock race: {conn.executed}"
    )
    waiting_logs = [e for e in captured if e.get("event") == "migration-advisory-lock-waiting"]
    assert waiting_logs, "contention must emit migration-advisory-lock-waiting"
    assert waiting_logs[0].get("schema") == "taskq"


class _GrantThenLoseReplyConn(_FakeMigrateConn):
    """Connection whose ``pg_try_advisory_lock`` is granted server-side but
    whose reply never reaches the client before timeout or cancellation."""

    def __init__(self) -> None:
        super().__init__(applied=set())
        self.held = False
        self.probe_started = asyncio.Event()

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            self.held = True
            self.probe_started.set()
            await asyncio.sleep(3600)
        if "pg_advisory_unlock" in sql:
            self.executed.append(sql)
            if self.held:
                self.held = False
                return True
            return False
        return await super().fetchval(sql, *args)


async def test_abandoned_try_lock_probe_timeout_releases_server_granted_lock() -> None:
    """If ``pg_try_advisory_lock`` is granted server-side but its reply is lost
    to the client deadline, teardown releases the lock without mutating GUCs."""
    conn = _GrantThenLoseReplyConn()

    with pytest.raises(
        SystemExit,
        match=(
            r"another process is applying migrations.*"
            r"database/pooler connection or lock-probe query stalled or timed out"
        ),
    ):
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: _GrantThenLoseReplyConn stands in for asyncpg.Connection.
            conn, lock_timeout=0.05, schema="taskq"
        ):
            pytest.fail("the body must never run when acquisition was never observed")

    assert not conn.held, (
        "contention exit after an abandoned in-flight try-lock probe must "
        f"release the server-side lock (executed={conn.executed})"
    )
    assert any("pg_advisory_unlock" in sql for sql in conn.executed)
    assert not any(sql.startswith("SET ") for sql in conn.executed), (
        f"contender timeout must not mutate session GUCs: {conn.executed}"
    )


async def test_abandoned_try_lock_probe_cancellation_releases_server_granted_lock() -> None:
    """Cancelling an in-flight ``pg_try_advisory_lock`` probe releases any
    server-granted lock and re-raises ``CancelledError`` without mutating GUCs."""
    conn = _GrantThenLoseReplyConn()

    async def _acquire() -> None:
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: _GrantThenLoseReplyConn stands in for asyncpg.Connection.
            conn, lock_timeout=60.0, schema="taskq"
        ):
            pytest.fail("the body must never run when cancelled during acquisition")

    task = asyncio.create_task(_acquire())
    await conn.probe_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not conn.held, (
        "cancelled in-flight try-lock probe must release any server-granted "
        f"lock (executed={conn.executed})"
    )
    assert any("pg_advisory_unlock" in sql for sql in conn.executed)
    assert not any(sql.startswith("SET ") for sql in conn.executed), (
        f"cancelled contender must not mutate session GUCs: {conn.executed}"
    )


async def test_unlimited_wait_in_caller_transaction_uses_savepoint_and_compensates() -> None:
    """Unlimited wait (``lock_timeout=0``) while ``conn.is_in_transaction()``
    is True shares the unified savepoint create -> probe -> release sequence
    on success and rolls back the savepoint plus releases any server-granted
    lock on cancellation."""

    class _InTxUnlimitedConn(_FakeMigrateConn):
        def __init__(self, *, stall_probe: bool = False) -> None:
            super().__init__(applied=set())
            self._stall_probe = stall_probe
            self.held = False
            self.probe_started = asyncio.Event()

        def is_in_transaction(self) -> bool:
            return True

        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_try_advisory_lock" in sql:
                self.executed.append(sql)
                self.held = True
                self.probe_started.set()
                if self._stall_probe:
                    await asyncio.sleep(3600)
                return True
            if "pg_advisory_unlock" in sql:
                self.executed.append(sql)
                if self.held:
                    self.held = False
                    return True
                return False
            return await super().fetchval(sql, *args)

    # Happy path: savepoint created, try-lock probed, savepoint released, lock unlocked.
    happy_conn = _InTxUnlimitedConn(stall_probe=False)
    body_ran = False
    async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]
        happy_conn, lock_timeout=0, schema="taskq"
    ):
        body_ran = True
    assert body_ran is True
    assert not happy_conn.held
    sp = migrate_mod._ADVISORY_PROBE_SAVEPOINT  # pyright: ignore[reportPrivateUsage]
    savepoint_idx = happy_conn.executed.index(f"SAVEPOINT {sp}")
    probe_idx = next(
        i for i, sql in enumerate(happy_conn.executed) if "pg_try_advisory_lock" in sql
    )
    release_idx = happy_conn.executed.index(f"RELEASE SAVEPOINT {sp}")
    assert savepoint_idx < probe_idx < release_idx
    assert any("pg_advisory_unlock" in sql for sql in happy_conn.executed)

    # Cancellation path under lock_timeout=0: rollback savepoint + release server-granted lock.
    cancel_conn = _InTxUnlimitedConn(stall_probe=True)

    async def _acquire() -> None:
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]
            cancel_conn, lock_timeout=0, schema="taskq"
        ):
            pytest.fail("body must not run when cancelled during unlimited probe")

    task = asyncio.create_task(_acquire())
    await cancel_conn.probe_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not cancel_conn.held
    assert f"SAVEPOINT {sp}" in cancel_conn.executed
    assert f"ROLLBACK TO SAVEPOINT {sp}" in cancel_conn.executed
    assert f"RELEASE SAVEPOINT {sp}" in cancel_conn.executed
    assert any("pg_advisory_unlock" in sql for sql in cancel_conn.executed)


@pytest.mark.parametrize("lock_timeout", [60.0, 0.0], ids=["bounded", "unlimited"])
async def test_driver_probe_timeout_is_not_misreported_as_lock_contention(
    lock_timeout: float,
) -> None:
    """A driver-level ``TimeoutError`` raised by ``pg_try_advisory_lock`` before
    the client deadline (or under unlimited ``lock_timeout=0``) must still run
    savepoint/lock compensation and propagate ``TimeoutError`` instead of
    blaming another process holding the lock."""

    class _DriverTimeoutConn(_FakeMigrateConn):
        def __init__(self) -> None:
            super().__init__(applied=set())
            self.held = False

        def is_in_transaction(self) -> bool:
            return True

        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_try_advisory_lock" in sql:
                self.executed.append(sql)
                self.held = True
                raise TimeoutError("driver command_timeout expired")
            if "pg_advisory_unlock" in sql:
                self.executed.append(sql)
                if self.held:
                    self.held = False
                    return True
                return False
            return await super().fetchval(sql, *args)

    conn = _DriverTimeoutConn()
    with pytest.raises(TimeoutError, match="driver command_timeout expired"):
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]
            conn, lock_timeout=lock_timeout, schema="taskq"
        ):
            pytest.fail("body must not run on driver query timeout")

    sp = migrate_mod._ADVISORY_PROBE_SAVEPOINT  # pyright: ignore[reportPrivateUsage]
    assert not conn.held
    assert f"ROLLBACK TO SAVEPOINT {sp}" in conn.executed
    assert any("pg_advisory_unlock" in sql for sql in conn.executed)


async def test_release_savepoint_timeout_after_grant_is_not_misreported_as_lock_contention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If ``RELEASE SAVEPOINT`` times out after ``pg_try_advisory_lock``
    already returned ``True``, compensation must roll back the savepoint and
    release the granted lock, propagating ``TimeoutError`` instead of claiming
    another process held the lock."""

    class _SlowReleaseSavepointConn(_FakeMigrateConn):
        def __init__(self) -> None:
            super().__init__(applied=set())
            self.held = False
            self.release_calls = 0

        def is_in_transaction(self) -> bool:
            return True

        async def execute(self, sql: str, *args: object) -> str:
            if sql.startswith("RELEASE SAVEPOINT"):
                self.release_calls += 1
                if self.release_calls == 1:
                    self.executed.append(f"{sql} [stalled]")
                    await asyncio.sleep(3600)
            return await super().execute(sql, *args)

        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_try_advisory_lock" in sql:
                self.executed.append(sql)
                self.held = True
                return True
            if "pg_advisory_unlock" in sql:
                self.executed.append(sql)
                if self.held:
                    self.held = False
                    return True
                return False
            return await super().fetchval(sql, *args)

    monkeypatch.setattr(migrate_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    conn = _SlowReleaseSavepointConn()
    with pytest.raises(TimeoutError):
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]
            conn, lock_timeout=60.0, schema="taskq"
        ):
            pytest.fail("body must not run when RELEASE SAVEPOINT timed out")

    sp = migrate_mod._ADVISORY_PROBE_SAVEPOINT  # pyright: ignore[reportPrivateUsage]
    assert not conn.held
    assert f"ROLLBACK TO SAVEPOINT {sp}" in conn.executed
    assert any("pg_advisory_unlock" in sql for sql in conn.executed)


class _FailStatementTimeoutWidenConn(_FakeMigrateConn):
    """_FakeMigrateConn whose ``SET statement_timeout = 0`` widening raises
    - a wedged caller-owned connection. Every other SQL (acquire, DDL,
    unlock) completes normally."""

    def __init__(self, applied: set[str]) -> None:
        super().__init__(applied)
        self.widen_attempts = 0

    async def execute(self, sql: str, *args: object) -> str:
        if sql == "SET statement_timeout = 0":
            self.widen_attempts += 1
            raise RuntimeError("synthetic statement_timeout widen failure")
        return await super().execute(sql, *args)


async def test_migration_advisory_lock_warns_when_statement_timeout_widen_fails() -> None:
    """A caller-owned connection whose ``SET statement_timeout = 0``
    widening silently fails keeps its session statement_timeout for the
    rest of the session - a long DDL step on it can still be aborted
    mid-statement. The widening failure must be visible to the
    connection's owner: log a warning naming the connection, without
    raising or invalidating the lock flow (acquire, body, and unlock still
    complete normally)."""
    conn = _FailStatementTimeoutWidenConn(applied=set())
    body_ran = False

    with structlog.testing.capture_logs() as captured:
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: _FakeMigrateConn stands in for asyncpg.Connection.
            conn, lock_timeout=120.0, schema="taskq"
        ):
            body_ran = True

    assert body_ran, "a widening failure must not abort the lock flow"
    assert conn.widen_attempts == 1
    executed = " ".join(conn.executed)
    assert "pg_try_advisory_lock" in executed
    assert "pg_advisory_unlock" in executed
    widen_warnings = [
        e
        for e in captured
        if e.get("log_level") == "warning"
        and e.get("event") == "migration-statement-timeout-widen-failed"
    ]
    assert widen_warnings, (
        "the swallowed widening failure must be logged: the caller-owned "
        "connection keeps its session statement_timeout, so a long DDL step "
        "on it can still be aborted mid-statement"
    )
    assert widen_warnings[0].get("backend_pid") == conn.get_server_pid()
    assert widen_warnings[0].get("error_type") == "RuntimeError"
    assert "conn" not in widen_warnings[0]


# ── apply_pending_locked: target scoping ────────────────────────────────


async def test_apply_pending_locked_already_applied_target_is_a_noop(monkeypatch: Any) -> None:
    """The startup/locked entry point shares the target scoping: an
    already-applied target applies nothing beyond it and runs no ledger DDL."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _FakeMigrateConn(applied={"01.00.00_01:pre", "01.00.03_01:pre", "01.00.03_01:post"})

    applied = await migrate_mod.apply_pending_locked(
        schema="taskq",
        conn=conn,
        target="01.00.03_01",  # type: ignore[arg-type]
    )

    assert applied == []
    assert "SELECT 1;" not in conn.executed
    assert _LEDGER_UPGRADE_MARKER not in " ".join(conn.executed)


async def test_apply_pending_locked_checksum_drift_aborts_without_blaming_pending_or_suggesting_restart(
    monkeypatch: Any,
) -> None:
    """On the startup path, checksum drift aborts with a truthful refusal
    naming the drift and its remedy, never blaming a pending migration or
    claiming a restart is safe."""
    _patch_discover(monkeypatch, _two_pair_migrations())
    conn = _DriftedLedgerConn(applied={"01.00.00_01:pre"})

    with pytest.raises(SystemExit) as excinfo:
        await migrate_mod.apply_pending_locked(schema="taskq", conn=conn)  # type: ignore[arg-type]

    message = str(excinfo.value)
    assert "migration failed, aborting startup: migration run refused:" in message
    assert "checksum drift" in message
    assert "01.00.00_01:pre" in message
    assert (
        "Nothing was executed: the migration run was refused before any statement ran." in message
    )
    assert "restore the drifted migration file(s)" in message
    assert "--allow-checksum-drift" in message
    assert "01.00.03_01_pre_fabricated.sql" not in message
    assert "rolled back" not in message
    assert "restart is safe" not in message
    assert "SELECT 1;" not in conn.executed


# ── apply_pending_locked: bounded finally teardown (dead PG) ────────────


class _HangCloseMigrateConn(_FakeMigrateConn):
    """_FakeMigrateConn whose close() wedges forever (dead PG).

    Mirrors the _FakeConn hang gate in tests/test_cli_migrate.py:
    close_wait is never set, so close() blocks until cancelled;
    terminate() is the only way out and unblocks any in-flight close().
    """

    def __init__(self, applied: set[str]) -> None:
        super().__init__(applied)
        self.close_calls = 0
        self.close_wait = asyncio.Event()  # never set: close() blocks forever
        self.closed = False
        self.terminated = False

    async def close(self) -> None:
        self.close_calls += 1
        await self.close_wait.wait()
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self.close_wait.set()


class _HangUnlockMigrateConn(_FakeMigrateConn):
    """_FakeMigrateConn whose pg_advisory_unlock wedges forever
    (dead PG); every other SQL and close() complete normally.
    """

    def __init__(self, applied: set[str]) -> None:
        super().__init__(applied)
        self.unlock_wait = asyncio.Event()  # never set: unlock blocks forever
        self.closed = False

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_advisory_unlock" in sql:
            await self.unlock_wait.wait()
        return await super().fetchval(sql, *args)

    async def close(self) -> None:
        self.closed = True


def _make_conn_factory(
    fake: _FakeMigrateConn,
) -> Callable[[], Awaitable[asyncpg.Connection]]:
    async def factory() -> asyncpg.Connection:
        return fake  # type: ignore[return-value]  # Why: test fake; asyncpg.Connection is a C-extension type that cannot be subclassed.

    return factory


async def test_apply_pending_locked_bounds_hung_conn_close(monkeypatch: Any) -> None:
    """A dead PG can wedge conn.close() forever; the owned-conn close in
    apply_pending_locked's finally must be bounded and terminate the conn
    on timeout, so a dead PG at startup cannot wedge CLI/UI startup before
    the lifespan exit stack exists."""
    _patch_discover(monkeypatch, [_make_migration("01.00.00_01", "pre")])
    conn = _HangCloseMigrateConn(applied=set())
    # Shrink seam: CLOSE_TIMEOUT_SECS is read from migrate_mod's module
    # globals at call time, and the outer timeout below is what makes the
    # red hang fail fast.
    monkeypatch.setattr(migrate_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    # Why the outer timeout: unguarded, apply_pending_locked awaited c.close()
    # unbounded in its finally, so the red state hangs forever instead of
    # failing fast. Mirrors the CLI bounded-close tests.
    async with asyncio.timeout(5):
        applied = await migrate_mod.apply_pending_locked(
            schema="taskq",
            conn_factory=_make_conn_factory(conn),
        )

    assert [m.key for m in applied] == ["01.00.00_01:pre"]
    assert conn.terminated is True
    assert conn.close_calls == 1


async def test_apply_pending_locked_bounds_hung_unlock_execute(monkeypatch: Any) -> None:
    """A dead PG can wedge the advisory-unlock execute forever; it must be
    bounded so the finally still reaches the owned-conn close (itself
    bounded) instead of hanging before the lifespan exit stack exists."""
    _patch_discover(monkeypatch, [_make_migration("01.00.00_01", "pre")])
    conn = _HangUnlockMigrateConn(applied=set())
    # See the sibling test for the shrink-seam rationale.
    monkeypatch.setattr(migrate_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    # Why the outer timeout: unguarded, the unlock execute was awaited
    # unbounded in the finally, so the red state hangs forever instead of
    # failing fast.
    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            applied = await migrate_mod.apply_pending_locked(
                schema="taskq",
                conn_factory=_make_conn_factory(conn),
            )

    assert [m.key for m in applied] == ["01.00.00_01:pre"]
    assert conn.closed is True
    unlock_warnings = [
        e
        for e in captured
        if e.get("log_level") == "warning" and e.get("event") == "migration-advisory-unlock-failed"
    ]
    assert len(unlock_warnings) == 1
    assert unlock_warnings[0]["lock_name"] == migrate_mod.migration_lock_name("taskq")
    assert unlock_warnings[0]["reason"] == "normal_release"
    assert unlock_warnings[0]["outcome"] == "timeout"
    assert unlock_warnings[0]["backend_pid"] == conn.get_server_pid()
    assert unlock_warnings[0]["error_type"] == "TimeoutError"
    assert "conn" not in unlock_warnings[0]


class _GrantLoseReplyAndFailUnlockConn(_GrantThenLoseReplyConn):
    """_GrantThenLoseReplyConn whose compensating pg_advisory_unlock raises or hangs."""

    def __init__(self, *, unlock_error: Exception | None = None, hang_unlock: bool = False) -> None:
        super().__init__()
        self._unlock_error = unlock_error
        self._hang_unlock = hang_unlock
        self._unlock_hang = asyncio.Event()

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_advisory_unlock" in sql:
            self.executed.append(sql)
            if self._hang_unlock:
                await self._unlock_hang.wait()
            if self._unlock_error is not None:
                raise self._unlock_error
            return False
        return await super().fetchval(sql, *args)


async def test_abandoned_probe_unlock_failure_logs_warning_and_preserves_original_exception(
    monkeypatch: Any,
) -> None:
    """When the compensating unlock after an abandoned in-flight try-lock probe
    fails or times out, ``migration-advisory-unlock-failed`` is emitted at
    WARNING with lock/reason/error context while preserving the original
    ``SystemExit`` (timeout) or ``CancelledError`` (cancellation)."""
    monkeypatch.setattr(migrate_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    # 1. Abandoned-probe timeout where unlock raises a non-connection server
    # error (session still alive -> stranding risk) containing a secret URL.
    timeout_conn = _GrantLoseReplyAndFailUnlockConn(
        unlock_error=asyncpg.InternalServerError(
            "unlock failed on postgresql://admin:supersecret@db.internal:5432/taskq"
        )
    )
    with (
        structlog.testing.capture_logs() as captured_timeout,
        pytest.raises(SystemExit, match="another process is applying migrations"),
    ):
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: test fake stands in for asyncpg.Connection.
            timeout_conn, lock_timeout=0.05, schema="taskq"
        ):
            pytest.fail("the body must never run when acquisition timed out")

    timeout_warnings = [
        e
        for e in captured_timeout
        if e.get("log_level") == "warning" and e.get("event") == "migration-advisory-unlock-failed"
    ]
    assert len(timeout_warnings) == 1
    assert timeout_warnings[0]["lock_name"] == migrate_mod.migration_lock_name("taskq")
    assert timeout_warnings[0]["reason"] == "abandoned_probe_timeout"
    assert timeout_warnings[0]["outcome"] == "error"
    assert timeout_warnings[0]["backend_pid"] == timeout_conn.get_server_pid()
    assert timeout_warnings[0]["error_type"] == "InternalServerError"
    assert "supersecret" not in str(timeout_warnings[0]["error"])
    assert "conn" not in timeout_warnings[0]

    # 2. Abandoned-probe cancellation where unlock times out.
    cancel_conn = _GrantLoseReplyAndFailUnlockConn(hang_unlock=True)

    async def _acquire() -> None:
        async with migrate_mod.migration_advisory_lock(  # type: ignore[arg-type]  # Why: test fake stands in for asyncpg.Connection.
            cancel_conn, lock_timeout=60.0, schema="taskq"
        ):
            pytest.fail("the body must never run when cancelled during acquisition")

    with structlog.testing.capture_logs() as captured_cancel:
        task = asyncio.create_task(_acquire())
        await cancel_conn.probe_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    cancel_warnings = [
        e
        for e in captured_cancel
        if e.get("log_level") == "warning" and e.get("event") == "migration-advisory-unlock-failed"
    ]
    assert len(cancel_warnings) == 1
    assert cancel_warnings[0]["lock_name"] == migrate_mod.migration_lock_name("taskq")
    assert cancel_warnings[0]["reason"] == "abandoned_probe_cancelled"
    assert cancel_warnings[0]["outcome"] == "timeout"
    assert cancel_warnings[0]["backend_pid"] == cancel_conn.get_server_pid()
    assert cancel_warnings[0]["error_type"] == "TimeoutError"
    assert "conn" not in cancel_warnings[0]


# ── shared verdict-reading bounded advisory-lock release ─────────────────


async def test_release_advisory_lock_verdict_drain_reentrant_unconfirmed_timeout_and_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_release_advisory_lock_bounded`` drains reentrant holds via boolean
    verdicts, skips closed connections, distinguishes timeout from error and
    unconfirmed/not-held releases, and logs ``backend_pid`` cleanly."""
    from taskq._advisory import release_session_advisory_lock_bounded

    lock_name = migrate_mod.migration_lock_name("taskq")
    monkeypatch.setattr(migrate_mod, "CLOSE_TIMEOUT_SECS", 0.05)

    class _VerdictConn:
        def __init__(
            self,
            verdicts: list[object],
            *,
            closed: bool = False,
            hang: bool = False,
            raise_exc: BaseException | None = None,
            pid: int = 9001,
        ) -> None:
            self._verdicts = list(verdicts)
            self._closed = closed
            self._hang = hang
            self._raise_exc = raise_exc
            self._pid = pid
            self.calls = 0

        def is_closed(self) -> bool:
            return self._closed

        def get_server_pid(self) -> int:
            return self._pid

        async def fetchval(self, sql: str, *args: object) -> object:
            self.calls += 1
            if self._hang:
                await asyncio.Event().wait()
            if self._raise_exc is not None:
                raise self._raise_exc
            if self._verdicts:
                return self._verdicts.pop(0)
            return False

        async def execute(self, sql: str, *args: object) -> str:
            return "OK"

    # 1. Single hold (True -> False): clean release, no warning.
    single_conn = _VerdictConn([True, False])
    with structlog.testing.capture_logs() as cap_single:
        await migrate_mod._release_advisory_lock_bounded(single_conn, lock_name)  # type: ignore[arg-type]
    assert single_conn.calls == 2
    assert cap_single == []

    # 2. Reentrant stacked hold (True -> True -> True -> False): drains all holds cleanly.
    reentrant_conn = _VerdictConn([True, True, True, False])
    reentrant_result = await release_session_advisory_lock_bounded(
        reentrant_conn,  # type: ignore[arg-type]
        lock_name,
    )
    assert reentrant_result.outcome == "released"
    assert reentrant_result.released_count == 3
    assert reentrant_conn.calls == 4

    # 3. Normal release sees False immediately (not held): warns truthful outcome="not_held".
    not_held_conn = _VerdictConn([False], pid=7007)
    with structlog.testing.capture_logs() as cap_not_held:
        await migrate_mod._release_advisory_lock_bounded(
            not_held_conn,  # type: ignore[arg-type]
            lock_name,
            reason="normal_release",
        )
    assert len(cap_not_held) == 1
    assert cap_not_held[0]["event"] == "migration-advisory-unlock-failed"
    assert cap_not_held[0]["outcome"] == "not_held"
    assert cap_not_held[0]["backend_pid"] == 7007
    assert "conn" not in cap_not_held[0]

    # 4. Abandoned probe seeing False (never granted): silent clean return.
    abandoned_conn = _VerdictConn([False])
    with structlog.testing.capture_logs() as cap_abandoned:
        await migrate_mod._release_advisory_lock_bounded(
            abandoned_conn,  # type: ignore[arg-type]
            lock_name,
            reason="abandoned_probe_timeout",
        )
    assert cap_abandoned == []

    # 5. Timeout: warns outcome="timeout" (distinct from "error").
    timeout_conn = _VerdictConn([], hang=True, pid=8008)
    with structlog.testing.capture_logs() as cap_timeout:
        await migrate_mod._release_advisory_lock_bounded(timeout_conn, lock_name)  # type: ignore[arg-type]
    assert len(cap_timeout) == 1
    assert cap_timeout[0]["outcome"] == "timeout"
    assert cap_timeout[0]["backend_pid"] == 8008
    assert cap_timeout[0]["error_type"] == "TimeoutError"

    # 6. Pre-closed connection: skipped cleanly with zero SQL calls and no warning.
    closed_conn = _VerdictConn([True, False], closed=True)
    with structlog.testing.capture_logs() as cap_closed:
        await migrate_mod._release_advisory_lock_bounded(closed_conn, lock_name)  # type: ignore[arg-type]
    assert closed_conn.calls == 0
    assert cap_closed == []

    # 7. Mid-release session drop (session_closed with attached error):
    # non-stranding — never emits migration-advisory-unlock-failed.
    dropped_conn = _VerdictConn(
        [],
        raise_exc=asyncpg.PostgresConnectionError("connection closed mid-unlock"),
        pid=9099,
    )
    with structlog.testing.capture_logs() as cap_dropped:
        await migrate_mod._release_advisory_lock_bounded(dropped_conn, lock_name)  # type: ignore[arg-type]
    assert not any(e.get("event") == "migration-advisory-unlock-failed" for e in cap_dropped), (
        cap_dropped
    )
    assert len(cap_dropped) == 1
    assert cap_dropped[0]["event"] == "migration-advisory-unlock-session-closed"
    assert cap_dropped[0]["log_level"] == "debug"
    assert cap_dropped[0]["outcome"] == "session_closed"
    assert cap_dropped[0]["backend_pid"] == 9099


async def test_migration_advisory_lock_and_apply_pending_locked_survive_double_cancel_on_caller_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Double cancellation during compensating advisory-lock release must not
    strand the session advisory lock on an open caller-owned connection.

    Covers both cancellation paths:
    1. First cancel during an in-flight ``pg_try_advisory_lock`` probe (where
       PostgreSQL granted the lock before the reply reached the client), with a
       second cancel arriving during the ``abandoned_probe_cancelled`` unlock.
    2. First cancel during ``apply_pending_locked(conn=...)`` while holding the
       lock, with a second cancel arriving during the ``normal_release`` unlock.
    """
    from asyncpg.serverversion import split_server_version_string

    class _DoubleCancelConn:
        def __init__(self, *, stall_probe_after_grant: bool) -> None:
            self.advisory = AdvisoryLockState()
            self.closed = False
            self.stall_probe_after_grant = stall_probe_after_grant
            self.probe_granted = asyncio.Event()
            self.unlock_entered = asyncio.Event()
            self.allow_unlock = asyncio.Event()

        def get_server_version(self) -> object:
            return split_server_version_string("18.6")

        def get_server_pid(self) -> int:
            return 5150

        def is_closed(self) -> bool:
            return self.closed

        def is_in_transaction(self) -> bool:
            return False

        async def execute(self, sql: str, *args: object) -> str:
            return "OK"

        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_try_advisory_lock" in sql:
                granted = self.advisory.handle_fetchval(sql)
                if self.stall_probe_after_grant:
                    self.probe_granted.set()
                    await asyncio.Event().wait()
                return granted
            if "pg_advisory_unlock" in sql:
                self.unlock_entered.set()
                await self.allow_unlock.wait()
                return self.advisory.handle_fetchval(sql)
            raise AssertionError(f"unexpected fetchval SQL: {sql!r}")

    # 1. Abandoned in-flight probe double cancellation on migration_advisory_lock(conn).
    probe_conn = _DoubleCancelConn(stall_probe_after_grant=True)

    async def _run_probe_lock() -> None:
        async with migrate_mod.migration_advisory_lock(
            probe_conn,  # type: ignore[arg-type]
            schema="taskq",
        ):
            pass

    probe_task = asyncio.create_task(_run_probe_lock())
    await asyncio.wait_for(probe_conn.probe_granted.wait(), timeout=5.0)
    assert probe_conn.advisory.holds == 1

    probe_task.cancel()
    await asyncio.wait_for(probe_conn.unlock_entered.wait(), timeout=5.0)
    # Second cancellation arrives while compensating unlock is awaiting PG.
    probe_task.cancel()
    await asyncio.sleep(0)
    probe_conn.allow_unlock.set()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(probe_task, timeout=5.0)
    assert probe_conn.is_closed() is False
    assert probe_conn.advisory.holds == 0

    # 2. Held-lock double cancellation on apply_pending_locked(conn=...).
    body_conn = _DoubleCancelConn(stall_probe_after_grant=False)
    body_entered = asyncio.Event()

    async def _stalled_apply(*_args: object, **_kwargs: object) -> list[Migration]:
        body_entered.set()
        await asyncio.Event().wait()
        return []

    monkeypatch.setattr(migrate_mod, "apply_pending", _stalled_apply)

    body_task = asyncio.create_task(
        migrate_mod.apply_pending_locked(
            conn=body_conn,  # type: ignore[arg-type]
            schema="taskq",
        )
    )
    await asyncio.wait_for(body_entered.wait(), timeout=5.0)
    assert body_conn.advisory.holds == 1

    body_task.cancel()
    await asyncio.wait_for(body_conn.unlock_entered.wait(), timeout=5.0)
    # Second cancellation arrives during finally's normal_release unlock.
    body_task.cancel()
    await asyncio.sleep(0)
    body_conn.allow_unlock.set()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(body_task, timeout=5.0)
    assert body_conn.is_closed() is False
    assert body_conn.advisory.holds == 0


# ── list_invalid_indexes schema-parameter binding ────────────────────────


async def test_list_invalid_indexes_binds_schema_parameter_and_returns_names() -> None:
    """``list_invalid_indexes`` binds the validated schema as ``$1`` and returns
    the catalog ``relname`` values (real-PG catalog semantics are verified in
    ``tests/test_migrate_no_transaction.py``)."""
    recorded_queries: list[tuple[str, tuple[object, ...]]] = []

    class _CatalogConn:
        async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
            recorded_queries.append((sql, args))
            return [{"relname": "orphaned_a_idx"}, {"relname": "orphaned_b_idx"}]

    result = await migrate_mod.list_invalid_indexes(_CatalogConn(), "taskq")  # type: ignore[arg-type]
    assert result == ["orphaned_a_idx", "orphaned_b_idx"]
    assert len(recorded_queries) == 1
    _, args = recorded_queries[0]
    assert args == ("taskq",)


# ── downgraded blocking fallback diagnosis contract ──────────────────────


async def test_diagnose_apply_failure_on_downgraded_no_transaction_file_reports_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a ``use_transaction=False`` concurrent-index migration is downgraded
    to a blocking transaction (e.g. partitioned table with
    ``-- taskq:hypertable-fallback=blocking``) and fails mid-transaction,
    ``diagnose_apply_failure`` reads the typed failure context and reports
    transactional rollback without scanning or claiming non-transactional
    debris."""

    class _DowngradedFailureConn(_FakeMigrateConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_catalog.pg_class" in sql and "relkind" in sql:
                return "p"  # native partitioned table -> blocking fallback
            return await super().fetchval(sql, *args)

        async def fetchrow(self, sql: str, *args: object) -> dict[str, object] | None:
            if "LEFT JOIN pg_catalog.pg_index" in sql:
                return None  # preflight: absent before build
            raise AssertionError(f"unexpected fetchrow: {sql}")

        async def execute(self, sql: str, *args: object) -> str:
            if "CREATE INDEX IF NOT EXISTS jobs_part_idx" in sql:
                raise RuntimeError("disk full during transactional build")
            return await super().execute(sql, *args)

    migration = Migration(
        version="90.65.00_01",
        phase="pre",
        description="downgraded_tx_fail",
        filename="90.65.00_01_pre_downgraded_tx_fail.sql",
        sql_template=(
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=blocking\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_part_idx ON "{schema}".jobs (queue);\n'
        ),
        use_transaction=False,
        hypertable_fallback_blocking=True,
    )
    _patch_discover(monkeypatch, [migration])
    conn = _DowngradedFailureConn(applied=set())

    with pytest.raises(RuntimeError, match="disk full during transactional build") as exc_info:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    # Even if unrelated INVALID indexes existed, diagnosis must NOT query or
    # report non-transactional debris for a branch that rolled back.
    async def _fail_if_called(*_args: object, **_kwargs: object) -> list[str]:
        raise AssertionError("list_invalid_indexes must not be called for rolled-back branches")

    monkeypatch.setattr(migrate_mod, "list_invalid_indexes", _fail_if_called)

    diagnosis = await migrate_mod.diagnose_apply_failure(conn, "taskq", exc_info.value)  # type: ignore[arg-type]
    assert diagnosis.failed_filename == migration.filename
    assert diagnosis.use_transaction is False
    assert diagnosis.ran_in_transaction is True
    assert diagnosis.preflight_drop_committed is False
    assert diagnosis.invalid_indexes == ()
    report = "\n".join(migrate_mod.render_apply_failure_lines(diagnosis))
    assert (
        "It ran in a transaction and rolled back: nothing from the migration was applied." in report
    )
    assert "WITHOUT a transaction" not in report
    assert "INVALID index" not in report


# ── unified SQL lexical scanner agreement ────────────────────────────────


@pytest.mark.parametrize(
    ("script", "expected_index", "expected_table", "expected_dollar_body"),
    [
        pytest.param(
            "-- header; with; semicolons\r"
            "/* outer /* nested ; comment */ still comment */\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx;name"\n'
            'ON "taskq"."jobs;tbl" ((payload->>\'a;b\'))\n'
            "WHERE note <> E'it\\';s;ok' AND tag <> $tag$body;here$tag$;\n"
            "-- trailing ; comment only\n",
            "idx;name",
            "jobs;tbl",
            "$tag$body;here$tag$",
            id="comments-quotes-escapes-dollar-quoted-semicolons",
        ),
        pytest.param(
            "CREATE /* a /* b */ c */ UNIQUE INDEX CONCURRENTLY\n"
            'IF NOT EXISTS "Mixed""Semi;Idx" ON "taskq".jobs (id)\n'
            "WHERE label = $$semi;colon$$;",
            'Mixed"Semi;Idx',
            "jobs",
            "$$semi;colon$$",
            id="nested-block-comments-escaped-dquote-dollar-predicate",
        ),
    ],
)
def test_split_statements_and_concurrent_index_parser_lexical_agreement(
    script: str,
    expected_index: str,
    expected_table: str,
    expected_dollar_body: str,
) -> None:
    """``split_statements`` and ``_validate_no_transaction_index_statements``
    share one SQL lexical scanner and agree on nested block comments, CR line
    comments, quoted identifiers with semicolons/escaped quotes, ``E'...'``
    escape strings, and dollar-quoted bodies."""
    statements = migrate_mod.split_statements(script)
    assert len(statements) == 1
    migration = Migration(
        version="90.66.00_01",
        phase="pre",
        description="lexical_agreement",
        filename="90.66.00_01_pre_lexical_agreement.sql",
        sql_template=script,
        use_transaction=False,
    )
    plan = validate_no_transaction_index_statements(migration, statements, schema="taskq")
    assert plan.create is not None
    assert plan.create.index_name == expected_index
    assert plan.create.table_schema == "taskq"
    assert plan.create.table_name == expected_table
    stripped = strip_concurrently(statements[0])
    assert "CONCURRENTLY" not in stripped.split("ON")[0].upper()
    assert expected_dollar_body in stripped


@pytest.mark.parametrize(
    "sql_body",
    [
        pytest.param(
            "-- taskq:no-transaction\n/* unterminated\nSELECT 1;\n",
            id="whole-body-unterminated",
        ),
        pytest.param(
            "-- taskq:no-transaction\nSELECT 1;\n/* unterminated\nSELECT 2;\n",
            id="mid-file-unterminated",
        ),
        pytest.param(
            "-- taskq:no-transaction\n/* outer /* inner */\nSELECT 1;\n",
            id="nested-unterminated",
        ),
    ],
)
async def test_unterminated_block_comment_rejected_without_execution_or_ledger(
    monkeypatch: Any,
    sql_body: str,
) -> None:
    """An unterminated ``/* ...`` block comment in a non-transactional migration
    must raise a guard-tagged ``ValueError`` before executing any SQL or
    writing a ledger row, instead of silently discarding swallowed statements."""
    with pytest.raises(ValueError, match=r"unterminated.*block comment"):
        migrate_mod.split_statements(sql_body)

    migration = Migration(
        version="90.67.00_01",
        phase="pre",
        description="unterminated_comment",
        filename="90.67.00_01_pre_unterminated_comment.sql",
        sql_template=sql_body,
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [migration])
    conn = _FakeMigrateConn(applied=set())

    with pytest.raises(ValueError, match=r"unterminated.*block comment") as exc_info:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    ctx = get_failure_context(exc_info.value)
    assert ctx is not None
    assert ctx.failed_migration is migration
    assert ctx.is_guard_error is True
    assert not any("SELECT 1" in sql or "SELECT 2" in sql for sql in conn.executed), conn.executed
    assert not any("INSERT INTO" in sql and "schema_migrations" in sql for sql in conn.executed), (
        conn.executed
    )

    diag = await migrate_mod.diagnose_apply_failure(conn, "taskq", exc_info.value)  # type: ignore[arg-type]
    assert diag.failed_filename == migration.filename
    assert diag.guard_rejected is True
    assert diag.invalid_indexes == ()
    report = "\n".join(migrate_mod.render_apply_failure_lines(diag))
    assert "Nothing was executed" in report


async def test_comment_only_no_transaction_migration_with_closed_comments_succeeds(
    monkeypatch: Any,
) -> None:
    """A genuinely comment-only non-transactional migration with properly closed
    block and line comments still splits to empty and records completion."""
    sql_body = "-- taskq:no-transaction\n/* closed /* nested */ note */\n-- trailing note\n"
    assert migrate_mod.split_statements(sql_body) == []

    migration = Migration(
        version="90.67.00_02",
        phase="pre",
        description="comment_only",
        filename="90.67.00_02_pre_comment_only.sql",
        sql_template=sql_body,
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [migration])
    conn = _FakeMigrateConn(applied=set())

    applied = await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    assert [m.key for m in applied] == [migration.key]
    assert any("INSERT INTO" in sql and "schema_migrations" in sql for sql in conn.executed)


# ── unified migration execution plan & caller-transaction boundary ───────


@pytest.mark.parametrize(
    (
        "use_transaction",
        "sql_template",
        "transactional_scratch",
        "plain_concurrent_indexes",
        "expected_mode",
        "expected_in_tx_outcome",
    ),
    [
        pytest.param(
            True,
            'CREATE TABLE "{schema}".demo (id int);\n',
            False,
            False,
            "transactional",
            "applied",
            id="tx-default",
        ),
        pytest.param(
            True,
            'CREATE TABLE "{schema}".demo (id int);\n',
            True,
            True,
            "transactional",
            "applied",
            id="tx-with-both-flags",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_plan_idx ON "{schema}".jobs (queue);\n',
            False,
            False,
            "non_transactional",
            "refused_in_tx",
            id="nt-concurrent-create-default",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_plan_idx;\n',
            False,
            False,
            "non_transactional",
            "refused_in_tx",
            id="nt-concurrent-drop-default",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_plan_idx ON "{schema}".jobs (queue);\n',
            False,
            True,
            "transactional_stripped",
            "applied",
            id="nt-concurrent-create-plain-mode",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_plan_idx;\n',
            False,
            True,
            "transactional_stripped",
            "applied",
            id="nt-concurrent-drop-plain-mode",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\nVACUUM;\n",
            False,
            True,
            "non_transactional",
            "refused_in_tx",
            id="nt-non-concurrent-plain-mode",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\nVACUUM;\n",
            True,
            False,
            "transactional_stripped",
            "applied",
            id="nt-non-concurrent-scratch-mode",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_plan_idx ON "{schema}".jobs (queue);\n',
            True,
            False,
            "transactional_stripped",
            "applied",
            id="nt-concurrent-create-scratch-mode",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\nBEGIN;\nSELECT 1;\n",
            False,
            False,
            "guard_error",
            "guard_error",
            id="nt-malformed-tx-control-default",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\nBEGIN;\nSELECT 1;\n",
            False,
            True,
            "guard_error",
            "guard_error",
            id="nt-malformed-tx-control-plain-mode",
        ),
        pytest.param(
            False,
            "-- taskq:no-transaction\nBEGIN;\nSELECT 1;\n",
            True,
            False,
            "guard_error",
            "guard_error",
            id="nt-malformed-tx-control-scratch-mode",
        ),
    ],
)
async def test_execution_plan_flag_combinations_and_caller_transaction_boundary(
    monkeypatch: pytest.MonkeyPatch,
    use_transaction: bool,
    sql_template: str,
    transactional_scratch: bool,
    plain_concurrent_indexes: bool,
    expected_mode: str,
    expected_in_tx_outcome: str,
) -> None:
    """``_plan_migration_execution`` and ``apply_pending`` share one resolved
    execution mode across all flag combinations (``use_transaction``,
    ``_transactional_scratch``, ``_plain_concurrent_indexes``, concurrent vs
    non-concurrent vs malformed SQL, and caller-owned transactions), and
    split/parse each no-transaction migration at most once."""

    class _InTxConn(_FakeMigrateConn):
        def is_in_transaction(self) -> bool:
            return True

    migration = Migration(
        version="90.61.00_01",
        phase="pre",
        description="plan_matrix",
        filename="90.61.00_01_pre_plan_matrix.sql",
        sql_template=sql_template,
        use_transaction=use_transaction,
    )

    plan = migrate_mod._plan_migration_execution(  # pyright: ignore[reportPrivateUsage]
        migration,
        schema="taskq",
        transactional_scratch=transactional_scratch,
        plain_concurrent_indexes=plain_concurrent_indexes,
    )
    assert plan.mode == expected_mode
    if plan.index_plan is not None:
        assert tuple(ps.sql for ps in plan.index_plan.planned_statements) == plan.statements

    _patch_discover(monkeypatch, [migration])
    split_calls = 0
    real_split = migrate_mod.split_statements

    def _counting_split(sql: str) -> list[str]:
        nonlocal split_calls
        split_calls += 1
        return real_split(sql)

    import taskq._migrate_concurrent as concurrent_mod

    parse_calls = 0
    real_parse = concurrent_mod.parse_concurrent_index_statement

    def _counting_parse(
        mig: Migration,
        statement: str,
        *,
        schema: str,
    ) -> object:
        nonlocal parse_calls
        parse_calls += 1
        return real_parse(mig, statement, schema=schema)

    monkeypatch.setattr(migrate_mod, "split_statements", _counting_split)
    monkeypatch.setattr(concurrent_mod, "parse_concurrent_index_statement", _counting_parse)
    conn = _InTxConn(applied=set())

    if expected_in_tx_outcome == "refused_in_tx":
        with pytest.raises(ValueError, match="already inside a transaction") as exc_info:
            await migrate_mod.apply_pending(
                conn,  # type: ignore[arg-type]
                schema="taskq",
                _transactional_scratch=transactional_scratch,
                _plain_concurrent_indexes=plain_concurrent_indexes,
            )
        ctx = get_failure_context(exc_info.value)
        assert ctx is not None
        assert ctx.failed_migration is migration
        assert ctx.is_guard_error is True
        assert ctx.pre_execution_refusal is True
        assert conn.executed == []
    elif expected_in_tx_outcome == "guard_error":
        with pytest.raises(ValueError, match="transaction-control") as exc_info:
            await migrate_mod.apply_pending(
                conn,  # type: ignore[arg-type]
                schema="taskq",
                _transactional_scratch=transactional_scratch,
                _plain_concurrent_indexes=plain_concurrent_indexes,
            )
        ctx = get_failure_context(exc_info.value)
        assert ctx is not None
        assert ctx.is_guard_error is True
        assert ctx.failed_migration is migration
    else:
        applied = await migrate_mod.apply_pending(
            conn,  # type: ignore[arg-type]
            schema="taskq",
            _transactional_scratch=transactional_scratch,
            _plain_concurrent_indexes=plain_concurrent_indexes,
        )
        assert [m.key for m in applied] == [migration.key]
        if expected_mode == "transactional_stripped":
            assert not any("CONCURRENTLY" in sql for sql in conn.executed)

    expected_splits = 0 if use_transaction else 1
    assert split_calls == expected_splits
    expected_parses = (
        0 if (use_transaction or expected_mode == "guard_error") else len(plan.statements)
    )
    assert parse_calls == expected_parses


async def test_drops_only_concurrent_migration_consumes_validated_plan_without_reparsing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drops-only ``-- taskq:no-transaction`` migration parses each statement
    once during planning and executes directly from ``NoTransactionIndexPlan.planned_statements``
    without re-calling ``parse_concurrent_index_statement`` mid-execution."""
    import taskq._migrate_concurrent as concurrent_mod

    class _DropsConn(_FakeMigrateConn):
        async def fetchrow(self, sql: str, *args: object) -> object:
            del sql, args
            return None

        async def fetchval(self, sql: str, *args: object) -> object:
            if "current_setting('lock_timeout')" in sql:
                return "0"
            return await super().fetchval(sql, *args)

    migration = Migration(
        version="90.62.00_01",
        phase="post",
        description="drops_plan_once",
        filename="90.62.00_01_post_drops_plan_once.sql",
        sql_template=(
            "-- taskq:no-transaction\n"
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".idx_one;\n'
            'ANALYZE "{schema}".jobs;\n'
            'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".idx_two;\n'
        ),
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [migration])

    parse_calls = 0
    real_parse = concurrent_mod.parse_concurrent_index_statement

    def _counting_parse(
        mig: Migration,
        statement: str,
        *,
        schema: str,
    ) -> object:
        nonlocal parse_calls
        parse_calls += 1
        return real_parse(mig, statement, schema=schema)

    monkeypatch.setattr(concurrent_mod, "parse_concurrent_index_statement", _counting_parse)
    conn = _DropsConn(applied=set())
    applied = await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    assert [m.key for m in applied] == [migration.key]
    assert parse_calls == 3
    assert any('DROP INDEX CONCURRENTLY IF EXISTS "taskq".idx_one' in sql for sql in conn.executed)
    assert any('ANALYZE "taskq".jobs' in sql for sql in conn.executed)
    assert any('DROP INDEX CONCURRENTLY IF EXISTS "taskq".idx_two' in sql for sql in conn.executed)


async def test_plain_concurrent_indexes_runs_inside_caller_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_plain_concurrent_indexes=True`` executes concurrent-index migrations
    transactionally even when the caller connection is already inside a
    transaction (matching ``_transactional_scratch``), while still refusing
    non-concurrent ``-- taskq:no-transaction`` migrations."""

    class _InTxConn(_FakeMigrateConn):
        def is_in_transaction(self) -> bool:
            return True

    concurrent_migration = Migration(
        version="90.60.00_01",
        phase="pre",
        description="plain_concurrent_in_tx",
        filename="90.60.00_01_pre_plain_concurrent_in_tx.sql",
        sql_template=(
            "-- taskq:no-transaction\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_tx_idx ON "{schema}".jobs (queue);\n'
        ),
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [concurrent_migration])
    conn = _InTxConn(applied=set())

    applied = await migrate_mod.apply_pending(
        conn,  # type: ignore[arg-type]
        schema="taskq",
        _plain_concurrent_indexes=True,
    )
    assert [m.key for m in applied] == [concurrent_migration.key]
    assert any("CREATE INDEX IF NOT EXISTS jobs_tx_idx" in sql for sql in conn.executed)
    assert not any("CONCURRENTLY" in sql for sql in conn.executed)

    non_concurrent_nt = Migration(
        version="90.60.00_02",
        phase="pre",
        description="vacuum_in_tx",
        filename="90.60.00_02_pre_vacuum_in_tx.sql",
        sql_template="-- taskq:no-transaction\nVACUUM;\n",
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [non_concurrent_nt])
    conn_refused = _InTxConn(applied=set())
    with pytest.raises(ValueError, match="already inside a transaction"):
        await migrate_mod.apply_pending(
            conn_refused,  # type: ignore[arg-type]
            schema="taskq",
            _plain_concurrent_indexes=True,
        )
    assert conn_refused.executed == []


# ── invalid/absent index post-flight refuses ledger recording ────────────


@pytest.mark.parametrize(
    "verify_row",
    [
        pytest.param(None, id="absent-catalog-row"),
        pytest.param(
            {"indisvalid": False, "indisready": True, "indislive": True},
            id="invalid-index-row",
        ),
    ],
)
async def test_concurrent_create_refuses_ledger_record_when_postflight_index_invalid(
    monkeypatch: pytest.MonkeyPatch,
    verify_row: dict[str, bool] | None,
) -> None:
    """When post-flight verification observes a missing or invalid index row,
    ``InvalidIndexAfterMigrationError`` is raised and the migration is NOT
    recorded in ``schema_migrations``."""

    class _InvalidPostflightConn(_FakeMigrateConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_catalog.pg_class" in sql and "relkind" in sql:
                return "r"
            if "pg_catalog.pg_extension" in sql:
                return False
            if "current_setting('lock_timeout')" in sql:
                return "0"
            return await super().fetchval(sql, *args)

        async def fetchrow(self, sql: str, *args: object) -> dict[str, object] | None:
            if "LEFT JOIN pg_catalog.pg_index" in sql:
                return None  # preflight: index absent before build
            if "ix.indisvalid" in sql:
                return dict(verify_row) if verify_row is not None else None
            raise AssertionError(f"unexpected fetchrow: {sql}")

    migration = Migration(
        version="90.70.00_01",
        phase="pre",
        description="invalid_postflight",
        filename="90.70.00_01_pre_invalid_postflight.sql",
        sql_template=(
            "-- taskq:no-transaction\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_bad_idx ON "{schema}".jobs (queue);\n'
        ),
        use_transaction=False,
    )
    _patch_discover(monkeypatch, [migration])
    conn = _InvalidPostflightConn(applied=set())

    with pytest.raises(migrate_mod.InvalidIndexAfterMigrationError) as exc_info:
        await migrate_mod.apply_pending(conn, schema="taskq")  # type: ignore[arg-type]

    assert exc_info.value.migration is migration
    assert exc_info.value.schema == "taskq"
    assert exc_info.value.index_name == "jobs_bad_idx"
    assert not any("INSERT INTO" in sql and "schema_migrations" in sql for sql in conn.executed)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            "DROP INDEX CONCURRENTLY IF EXISTS taskq.jobs_old_idx",
            "DROP INDEX IF EXISTS taskq.jobs_old_idx",
        ),
        (
            "-- leading note\n/* block */ CREATE UNIQUE INDEX CONCURRENTLY idx ON taskq.jobs (id)",
            "-- leading note\n/* block */ CREATE UNIQUE INDEX idx ON taskq.jobs (id)",
        ),
        (
            "CREATE /* note */ INDEX /* inner */ CONCURRENTLY IF NOT EXISTS idx ON taskq.jobs (id)",
            "CREATE /* note */ INDEX /* inner */  IF NOT EXISTS idx ON taskq.jobs (id)",
        ),
        (
            "INSERT INTO taskq.notes(body) VALUES ('DROP INDEX CONCURRENTLY IF EXISTS x')",
            "INSERT INTO taskq.notes(body) VALUES ('DROP INDEX CONCURRENTLY IF EXISTS x')",
        ),
    ],
)
def test_strip_concurrently_anchors_to_leading_ddl_keyword(raw: str, expected: str) -> None:
    """Only leading CREATE/DROP INDEX CONCURRENTLY DDL is rewritten; string literals are untouched."""
    assert strip_concurrently(raw) == expected


# ── schema_status and SchemaStatus unit contract ─────────────────────────


class _ReadOnlyLedgerConn:
    """Minimal read-only connection double for schema_status unit tests.

    Rejects writes, transactions, and unexpected catalog queries so unit tests
    prove schema_status performs only the table-existence check and optional
    ledger read.
    """

    def __init__(
        self,
        *,
        table_exists: bool,
        rows: list[dict[str, str]] | None = None,
        error: Exception | None = None,
    ) -> None:
        self._table_exists = table_exists
        self._rows = rows or []
        self._error = error
        self.fetchval_calls: list[str] = []
        self.fetch_calls: list[str] = []

    async def fetchval(self, sql: str, *args: object) -> object:
        self.fetchval_calls.append(sql)
        if self._error is not None:
            raise self._error
        if "information_schema.tables" in sql:
            return self._table_exists
        raise AssertionError(f"unexpected fetchval query: {sql}")

    async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
        self.fetch_calls.append(sql)
        if self._error is not None:
            raise self._error
        if "schema_migrations" in sql:
            return list(self._rows)
        raise AssertionError(f"unexpected fetch query: {sql}")

    async def execute(self, sql: str, *args: object) -> str:
        raise AssertionError(f"schema_status must be read-only, attempted execute: {sql}")

    def transaction(self) -> _FakeTx:
        raise AssertionError("schema_status must not open a transaction")


def test_schema_status_empty_discovered_fails_closed() -> None:
    """An empty discovered set fails closed: neither ready nor current."""
    status = migrate_mod.SchemaStatus(
        schema="taskq",
        discovered=(),
        applied=frozenset(),
        drifts=(),
    )
    assert status.pending == ()
    assert status.pending_pre == ()
    assert status.pending_post == ()
    assert status.unknown == frozenset()
    assert status.is_ready is False
    assert status.is_current is False


def test_schema_status_is_frozen() -> None:
    """SchemaStatus is a frozen snapshot whose fields reject mutation."""
    status = migrate_mod.SchemaStatus(
        schema="taskq",
        discovered=("01.00.00_01:pre",),
        applied=frozenset({"01.00.00_01:pre"}),
        drifts=(),
    )
    with pytest.raises(FrozenInstanceError):
        status.schema = "other"  # type: ignore[misc]  # Why: asserting the frozen dataclass rejects field assignment.


async def test_schema_status_empty_discover_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """schema_status() fails closed when discover() returns no migrations."""
    _patch_discover(monkeypatch, [])
    conn = _ReadOnlyLedgerConn(table_exists=False)

    status = await migrate_mod.schema_status(conn, schema="taskq")  # type: ignore[arg-type]

    assert status.discovered == ()
    assert status.applied == frozenset()
    assert status.is_ready is False
    assert status.is_current is False


async def test_schema_status_uninitialized_reads_once_and_reports_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing ledger table runs one SELECT and reports all discovered keys pending."""
    migrations = _two_pair_migrations()
    discover_calls = 0

    def _counting_discover() -> list[Migration]:
        nonlocal discover_calls
        discover_calls += 1
        return list(migrations)

    monkeypatch.setattr(migrate_mod, "discover", _counting_discover)
    conn = _ReadOnlyLedgerConn(table_exists=False)

    status = await migrate_mod.schema_status(conn, schema="taskq")  # type: ignore[arg-type]

    assert discover_calls == 1
    assert len(conn.fetchval_calls) == 1
    assert len(conn.fetch_calls) == 0
    assert status.schema == "taskq"
    assert status.discovered == tuple(m.key for m in migrations)
    assert status.applied == frozenset()
    assert status.pending == status.discovered
    assert status.pending_pre == ("01.00.00_01:pre", "01.00.03_01:pre", "02.00.00_01:pre")
    assert status.pending_post == ("01.00.03_01:post", "02.00.00_01:post")
    assert status.unknown == frozenset()
    assert status.drifts == ()
    assert status.is_ready is False
    assert status.is_current is False


async def test_schema_status_single_pass_with_pre_only_unknown_and_drifts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """schema_status() preserves discover() order for pending/drifts and enforces readiness rules."""
    migrations = _two_pair_migrations()
    discover_calls = 0

    def _counting_discover() -> list[Migration]:
        nonlocal discover_calls
        discover_calls += 1
        return list(migrations)

    monkeypatch.setattr(migrate_mod, "discover", _counting_discover)

    # All pre applied, post pending, plus an unknown future ledger key.
    pre_rows = [
        {"version": m.key, "checksum": m.checksum("taskq")} for m in migrations if m.phase == "pre"
    ]
    pre_rows.append({"version": "99.00.00_01:pre", "checksum": "a" * 64})
    conn = _ReadOnlyLedgerConn(table_exists=True, rows=pre_rows)

    status = await migrate_mod.schema_status(conn, schema="taskq")  # type: ignore[arg-type]

    assert discover_calls == 1
    assert len(conn.fetchval_calls) == 1
    assert len(conn.fetch_calls) == 1
    assert status.pending == ("01.00.03_01:post", "02.00.00_01:post")
    assert status.pending_pre == ()
    assert status.pending_post == ("01.00.03_01:post", "02.00.00_01:post")
    assert status.unknown == frozenset({"99.00.00_01:pre"})
    assert status.drifts == ()
    assert status.is_ready is True
    assert status.is_current is False
    assert (status.is_ready and not status.unknown) is False


async def test_schema_status_checksum_drifts_ordered_and_blocks_readiness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Checksum drifts are ordered by discover() and set both is_ready and is_current to False."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)
    rows = [
        {"version": migrations[4].key, "checksum": "f" * 64},
        {"version": migrations[0].key, "checksum": "0" * 64},
        {"version": migrations[1].key, "checksum": migrations[1].checksum("taskq")},
        {"version": migrations[2].key, "checksum": migrations[2].checksum("taskq")},
        {"version": migrations[3].key, "checksum": migrations[3].checksum("taskq")},
    ]
    conn = _ReadOnlyLedgerConn(table_exists=True, rows=rows)

    status = await migrate_mod.schema_status(conn, schema="taskq")  # type: ignore[arg-type]

    assert [d.key for d in status.drifts] == [migrations[0].key, migrations[4].key]
    assert status.pending == ()
    assert status.is_ready is False
    assert status.is_current is False


async def test_schema_status_rejects_invalid_schema_before_db_touch() -> None:
    """Invalid schema identifier fails with ValueError without querying the connection."""
    conn = _ReadOnlyLedgerConn(table_exists=False)
    with pytest.raises(ValueError, match="invalid schema name"):
        await migrate_mod.schema_status(conn, schema="bad; drop table")  # type: ignore[arg-type]
    assert conn.fetchval_calls == []
    assert conn.fetch_calls == []


async def test_schema_status_propagates_database_and_discovery_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Database and discovery failures propagate directly instead of masking unhealthy state."""
    db_err = RuntimeError("connection lost")
    failing_conn = _ReadOnlyLedgerConn(table_exists=True, error=db_err)
    with pytest.raises(RuntimeError, match="connection lost"):
        await migrate_mod.schema_status(failing_conn, schema="taskq")  # type: ignore[arg-type]

    healthy_conn = _ReadOnlyLedgerConn(table_exists=False)

    def _boom() -> list[Migration]:
        raise ValueError("corrupt migration filename")

    monkeypatch.setattr(migrate_mod, "discover", _boom)
    with pytest.raises(ValueError, match="corrupt migration filename"):
        await migrate_mod.schema_status(healthy_conn, schema="taskq")  # type: ignore[arg-type]


async def test_schema_status_matches_pure_evaluation_for_same_ledger() -> None:
    """Both public surfaces agree on a mixed ledger with drift and forward keys."""
    migrations = migrate_mod.discover()
    drifted = next(m for m in migrations if m.phase == "pre")
    applied = {m.key: m.checksum("tenant") for m in migrations if m.phase == "pre"}
    applied[drifted.key] = "0" * 64
    applied["99.00.00_01:pre"] = "a" * 64
    conn = _ReadOnlyLedgerConn(
        table_exists=True,
        rows=[{"version": key, "checksum": checksum} for key, checksum in applied.items()],
    )

    database_status = await migrate_mod.schema_status(conn, schema="tenant")  # type: ignore[arg-type]
    pure_status = migrate_mod.evaluate_schema_status(applied, schema="tenant")

    assert database_status == pure_status
    assert database_status.drifts
    assert database_status.pending_post
    assert database_status.unknown == frozenset({"99.00.00_01:pre"})


# ── evaluate_schema_status: pure contract ────────────────────────────────


def _applied_checksums(migrations: list[Migration], *, schema: str = "taskq") -> dict[str, str]:
    """The ledger mapping a database holding *migrations* would record."""
    return {m.key: m.checksum(schema) for m in migrations}


def test_evaluate_schema_status_rejects_invalid_schema_before_discovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bad schema identifier fails closed before any discovery work."""
    discover_calls = 0

    def _counting_discover() -> list[Migration]:
        nonlocal discover_calls
        discover_calls += 1
        return []

    monkeypatch.setattr(migrate_mod, "discover", _counting_discover)

    with pytest.raises(ValueError, match="invalid schema name"):
        migrate_mod.evaluate_schema_status({}, schema="bad; drop table")

    assert discover_calls == 0


def test_evaluate_schema_status_empty_discovery_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Discovering no migrations is neither ready nor current."""
    _patch_discover(monkeypatch, [])

    status = migrate_mod.evaluate_schema_status({})

    assert status.schema == "taskq"
    assert status.discovered == ()
    assert status.applied == frozenset()
    assert status.pending == ()
    assert status.is_ready is False
    assert status.is_current is False


def test_evaluate_schema_status_fully_applied_is_ready_and_current(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ledger holding every bundled migration's current checksum is current."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)

    status = migrate_mod.evaluate_schema_status(_applied_checksums(migrations))

    assert status.discovered == tuple(m.key for m in migrations)
    assert status.applied == frozenset(m.key for m in migrations)
    assert status.pending == ()
    assert status.drifts == ()
    assert status.is_ready is True
    assert status.is_current is True


def test_evaluate_schema_status_uses_the_requested_schema_for_checksums(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-default ledger is checked against SQL rendered for that schema."""
    migration = Migration(
        version="01.00.00_01",
        phase="pre",
        description="schema-qualified ledger",
        filename="01.00.00_01_pre_schema_qualified_ledger.sql",
        sql_template='SELECT * FROM "{schema}".jobs;',
    )
    _patch_discover(monkeypatch, [migration])
    applied = {migration.key: migration.checksum("tenant")}

    status = migrate_mod.evaluate_schema_status(applied, schema="tenant")

    assert status.drifts == ()
    assert status.is_ready is True
    assert status.is_current is True


def test_evaluate_schema_status_pending_pre_blocks_readiness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pending pre-phase migrations keep a pod out of service."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)

    status = migrate_mod.evaluate_schema_status({})

    assert status.pending == status.discovered
    assert status.pending_pre == tuple(m.key for m in migrations if m.phase == "pre")
    assert status.pending_post == tuple(m.key for m in migrations if m.phase == "post")
    assert status.is_ready is False
    assert status.is_current is False


def test_evaluate_schema_status_pending_post_only_is_ready_not_current(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rolling-deploy window: pre-phase applied, post-phase still pending."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)
    applied = _applied_checksums([m for m in migrations if m.phase == "pre"])

    status = migrate_mod.evaluate_schema_status(applied)

    assert status.pending_pre == ()
    assert status.pending_post == tuple(m.key for m in migrations if m.phase == "post")
    assert status.drifts == ()
    assert status.is_ready is True
    assert status.is_current is False


def test_evaluate_schema_status_unknown_ledger_keys_do_not_block_readiness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Forward ledger keys from a newer release are tolerated but not current."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)
    applied = _applied_checksums(migrations)
    applied["99.00.00_01:pre"] = "a" * 64

    status = migrate_mod.evaluate_schema_status(applied)

    assert status.unknown == frozenset({"99.00.00_01:pre"})
    assert status.pending == ()
    assert status.drifts == ()
    assert status.is_ready is True
    assert status.is_current is False


def test_evaluate_schema_status_reports_drifts_in_discovery_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Drifted applied migrations are reported in discover() order and fail readiness."""
    migrations = _two_pair_migrations()
    _patch_discover(monkeypatch, migrations)
    applied = _applied_checksums(migrations)
    for key in (migrations[4].key, migrations[0].key):
        applied[key] = "0" * 64

    status = migrate_mod.evaluate_schema_status(applied)

    assert [d.key for d in status.drifts] == [migrations[0].key, migrations[4].key]
    assert [d.stored for d in status.drifts] == ["0" * 64, "0" * 64]
    assert status.pending == ()
    assert status.is_ready is False
    assert status.is_current is False


def _migration_with_published_history() -> tuple[Migration, set[str]]:
    """A bundled migration with published variants, plus every ledger checksum
    its published bytes can produce (bytes → render → hash).

    Derived from the bundle's own data, independent of the drift guard's
    internals, the way an operator reproduces a ledger checksum by hand.
    """
    package = resources.files("taskq.migrations")
    for migration in migrate_mod.discover():
        variants = package.joinpath("_variants").joinpath(Path(migration.filename).stem)
        if not variants.is_dir():
            continue
        templates = [
            migration.sql_template,
            *(
                entry.read_text(encoding="utf-8-sig")
                for entry in sorted(variants.iterdir())
                if entry.is_file() and entry.name.endswith(".sql")
            ),
        ]
        return migration, {
            hashlib.sha256(migrate_mod.render(t, "taskq").encode("utf-8")).hexdigest()
            for t in templates
        }
    raise AssertionError("the bundle carries no published migration history")


def test_evaluate_schema_status_accepts_a_published_variant_checksum() -> None:
    """A ledger checksum from a migration's published history is not drift.

    Amended bundled files keep the checksum of the bytes a database actually
    applied, so the pure evaluator must accept every published vintage.
    """
    variant_migration, published = _migration_with_published_history()
    historical = sorted(published - {variant_migration.checksum("taskq")})
    assert historical, f"{variant_migration.filename} has no historical variant to accept"
    applied = _applied_checksums(migrate_mod.discover())
    applied[variant_migration.key] = historical[0]

    status = migrate_mod.evaluate_schema_status(applied)

    assert status.drifts == ()
    assert status.is_ready is True
    assert status.is_current is True
