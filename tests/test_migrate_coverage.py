"""Coverage tests for taskq.migrate: list_applied edge cases and the
apply_pending / apply_pending_locked early-stop and drift-logging paths.

The phase/max_steps early-stop branches are exercised against a schema whose
`discover()` is monkeypatched to return synthetic migrations layered on top of
the real bundled migrations; the paired-version, already-applied, and
phase-mismatched target tests exercise the real bundled migrations directly.
Every test uses its own schema name (``new_base62()``-suffixed) to avoid
colliding with other test modules/agents sharing the same PG instance.
"""

from __future__ import annotations

import asyncpg
import pytest
import structlog.testing

from taskq import migrate as migrate_mod
from taskq._ids import new_base62
from taskq.backend._sql_templates import render as sql_render
from taskq.constants import quote_ident, require_schema
from taskq.migrate import Migration

pytestmark = pytest.mark.integration


def _fake_migration(version: str, phase: str, sql: str) -> Migration:
    return Migration(
        version=version,
        phase=phase,  # type: ignore[arg-type] # Why: test fixture; Phase is Literal["pre", "post"].
        description="synthetic",
        filename=f"{version}_{phase}_synthetic.sql",
        sql_template=sql,
    )


async def _drop_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


# ── list_applied ────────────────────────────────────────────────────────


async def test_list_applied_returns_empty_set_for_nonexistent_schema(pg_dsn: str) -> None:
    schema = f"mig_cov_absent_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        result = await migrate_mod.list_applied(conn, schema)
        assert result == set()
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_list_applied_matches_applied_migrations(pg_dsn: str) -> None:
    schema = f"mig_cov_applied_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        applied = await migrate_mod.apply_pending(conn, schema=schema)
        assert applied, "expected at least the bundled migration to apply"

        result = await migrate_mod.list_applied(conn, schema)
        assert result == {m.key for m in applied}
        assert result == {m.key for m in migrate_mod.discover()}
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_list_applied_matches_multiple_synthetic_migrations(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = f"mig_cov_multi_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        bootstrap = migrate_mod.discover()
        extra = [
            _fake_migration("50.00.00_01", "pre", 'CREATE TABLE "{schema}".fake_t1 (id int);'),
            _fake_migration("50.00.00_02", "post", 'CREATE TABLE "{schema}".fake_t2 (id int);'),
        ]
        all_migrations = bootstrap + extra
        monkeypatch.setattr(migrate_mod, "discover", lambda: all_migrations)

        applied = await migrate_mod.apply_pending(conn, schema=schema)
        assert {m.key for m in applied} == {m.key for m in all_migrations}

        result = await migrate_mod.list_applied(conn, schema)
        assert result == {m.key for m in all_migrations}
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_list_applied_rejects_invalid_schema_name(pg_dsn: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        with pytest.raises(ValueError, match="invalid schema name"):
            await migrate_mod.list_applied(conn, "bad; drop table")
    finally:
        await conn.close()


# ── apply_pending: checksum drift ───────────────────────────────────────


async def test_apply_pending_refuses_on_checksum_drift_and_applies_nothing(pg_dsn: str) -> None:
    """Checksum drift (an APPLIED migration's ledger checksum differs from
    the file) fails the run CLOSED: nothing is applied, not even pending
    migrations. The old warn-and-continue contract let `migrate up` build
    on a schema whose provenance no longer matched the files."""
    schema = f"mig_cov_drift_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        first = await migrate_mod.apply_pending(conn, schema=schema)
        assert first

        drifted_key = first[0].key
        await conn.execute(
            f'UPDATE "{schema}".schema_migrations SET checksum = $1 WHERE version = $2',  # noqa: S608 # Why: schema is a test-generated identifier, not user input; asyncpg has no parameter binding for identifiers.
            "0" * 64,
            drifted_key,
        )

        # A pending migration added on top of the drifted ledger: the
        # refusal must keep it pending, drift poisons the whole run.
        pending = _fake_migration(
            "50.00.00_01", "pre", f'CREATE TABLE "{schema}".drift_not_applied (id int);'
        )
        bundled = migrate_mod.discover()
        with (
            structlog.testing.capture_logs() as captured,
            pytest.MonkeyPatch.context() as mp,
        ):
            mp.setattr(migrate_mod, "discover", lambda: [*bundled, pending])
            with pytest.raises(migrate_mod.ChecksumDriftError, match=drifted_key):
                await migrate_mod.apply_pending(conn, schema=schema)

        table_missing = await conn.fetchval(
            "SELECT NOT EXISTS ("
            "  SELECT 1 FROM information_schema.tables"
            "  WHERE table_schema = $1 AND table_name = 'drift_not_applied'"
            ")",
            schema,
        )
        assert table_missing, "a refused run applied the pending migration anyway"
        # The drift stays visible: the warning survives the fail-closed turn.
        drift_events = [e for e in captured if e.get("event") == "migration-checksum-drift"]
        assert len(drift_events) == 1
        assert drift_events[0]["key"] == drifted_key
        assert drift_events[0]["stored_checksum"] == "0" * 64
        assert drift_events[0]["log_level"] == "warning"
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_apply_pending_allow_checksum_drift_proceeds_with_warning(pg_dsn: str) -> None:
    """--allow-checksum-drift (allow_checksum_drift=True) is the operator's
    explicit escape hatch: the run proceeds past a drifted ledger, the
    drift warning still fires, and pending migrations apply normally."""
    schema = f"mig_cov_drift_ok_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        first = await migrate_mod.apply_pending(conn, schema=schema)
        assert first

        drifted_key = first[0].key
        await conn.execute(
            f'UPDATE "{schema}".schema_migrations SET checksum = $1 WHERE version = $2',  # noqa: S608 # Why: schema is a test-generated identifier, not user input; asyncpg has no parameter binding for identifiers.
            "0" * 64,
            drifted_key,
        )
        pending = _fake_migration(
            "50.00.00_01", "pre", f'CREATE TABLE "{schema}".drift_allowed (id int);'
        )

        bundled = migrate_mod.discover()
        with (
            structlog.testing.capture_logs() as captured,
            pytest.MonkeyPatch.context() as mp,
        ):
            mp.setattr(migrate_mod, "discover", lambda: [*bundled, pending])
            applied = await migrate_mod.apply_pending(
                conn, schema=schema, allow_checksum_drift=True
            )

        assert [m.key for m in applied] == [pending.key]
        drift_events = [e for e in captured if e.get("event") == "migration-checksum-drift"]
        assert len(drift_events) == 1, "the drift warning must survive allow_checksum_drift"
        assert drift_events[0]["key"] == drifted_key
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_checksum_drifts_reports_drift_for_status(pg_dsn: str) -> None:
    """The shared status helper reports the same drift `up` refuses on,
    keyed by migration key with stored and current checksums attached."""
    schema = f"mig_cov_drift_st_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        # No ledger yet: nothing can drift.
        assert await migrate_mod.checksum_drifts(conn, schema=schema) == {}

        first = await migrate_mod.apply_pending(conn, schema=schema)
        assert first
        assert await migrate_mod.checksum_drifts(conn, schema=schema) == {}

        drifted_key = first[0].key
        await conn.execute(
            f'UPDATE "{schema}".schema_migrations SET checksum = $1 WHERE version = $2',  # noqa: S608 # Why: schema is a test-generated identifier, not user input; asyncpg has no parameter binding for identifiers.
            "0" * 64,
            drifted_key,
        )
        drifts = await migrate_mod.checksum_drifts(conn, schema=schema)
        assert set(drifts) == {drifted_key}
        assert drifts[drifted_key].stored == "0" * 64
        assert drifts[drifted_key].current == first[0].checksum(schema)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── apply_pending: phase filter ──────────────────────────────────────────


async def test_apply_pending_phase_filter_applies_only_matching_phase(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = f"mig_cov_phase_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        bootstrap = await migrate_mod.apply_pending(conn, schema=schema)
        assert bootstrap

        real = migrate_mod.discover()
        pre_extra = _fake_migration(
            "51.00.00_01", "pre", 'CREATE TABLE "{schema}".phase_pre (id int);'
        )
        post_extra = _fake_migration(
            "51.00.00_02", "post", 'CREATE TABLE "{schema}".phase_post (id int);'
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, pre_extra, post_extra])

        pre_applied = await migrate_mod.apply_pending(conn, schema=schema, phase="pre")
        assert [m.key for m in pre_applied] == [pre_extra.key]

        post_applied = await migrate_mod.apply_pending(conn, schema=schema, phase="post")
        assert [m.key for m in post_applied] == [post_extra.key]

        final = await migrate_mod.apply_pending(conn, schema=schema)
        assert final == [], "everything already applied"
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── apply_pending: target stop ───────────────────────────────────────────


async def test_apply_pending_target_stops_after_matching_version(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = f"mig_cov_target_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        bootstrap = await migrate_mod.apply_pending(conn, schema=schema)
        assert bootstrap

        real = migrate_mod.discover()
        m2 = _fake_migration("52.00.00_01", "pre", 'CREATE TABLE "{schema}".target_t2 (id int);')
        m3 = _fake_migration("52.00.00_02", "post", 'CREATE TABLE "{schema}".target_t3 (id int);')
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m2, m3])

        applied = await migrate_mod.apply_pending(conn, schema=schema, target=m2.version)
        assert [m.key for m in applied] == [m2.key], "must stop after target, leaving m3 pending"

        applied_after = await migrate_mod.list_applied(conn, schema)
        assert m3.key not in applied_after

        rest = await migrate_mod.apply_pending(conn, schema=schema)
        assert [m.key for m in rest] == [m3.key]
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_apply_pending_rejects_unknown_target_loudly(pg_dsn: str) -> None:
    """A target that names no discovered version must raise before
    anything applies, not fall through the truncation loop and silently
    apply the whole stack.

    The truncation only stops when it SEES the target, so before this
    guard a stale version, a deleted or renumbered migration such as
    01.00.11_01, was a silent apply-everything flag:
    the exact inversion of what a caller passing a target means.
    """
    schema = f"mig_cov_stale_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        with pytest.raises(ValueError, match="unknown migration target") as exc_info:
            await migrate_mod.apply_pending(conn, schema=schema, target="01.00.11_01")
        message = str(exc_info.value)
        assert "01.00.11_01" in message
        # The refusal must name the available range and the listing
        # command, so the operator can see what the runner does bundle.
        discovered = migrate_mod.discover()
        assert discovered[0].version in message
        assert discovered[-1].version in message
        assert "taskq migrate status" in message
        # Loud before anything is applied: no schema, no ledger, no DDL.
        schema_exists = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)",
            schema,
        )
        assert schema_exists is False
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_apply_pending_already_applied_target_leaves_ledger_and_schema_untouched(
    pg_dsn: str,
) -> None:
    """A bounded rerun whose target is already applied applies nothing beyond
    it and runs no schema/ledger DDL: a pre-upgrade ledger stays without the
    ``use_transaction`` column instead of being upgraded by an empty apply."""
    schema = f"mig_cov_target_applied_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)

    async def _ledger_has_use_transaction() -> bool:
        return bool(
            await conn.fetchval(
                "SELECT EXISTS ("
                "  SELECT 1 FROM information_schema.columns"
                "  WHERE table_schema = $1 AND table_name = 'schema_migrations'"
                "  AND column_name = 'use_transaction'"
                ")",
                schema,
            )
        )

    try:
        await _drop_schema(conn, schema)
        first = await migrate_mod.apply_pending(conn, schema=schema, target="01.00.04_01")
        assert first and first[-1].version == "01.00.04_01"

        await conn.execute(f'ALTER TABLE "{schema}".schema_migrations DROP COLUMN use_transaction')
        assert await _ledger_has_use_transaction() is False

        reapplied = await migrate_mod.apply_pending(conn, schema=schema, target="01.00.04_01")

        assert reapplied == [], "an already-applied target must not cross into later migrations"
        assert await _ledger_has_use_transaction() is False, (
            "an empty apply ran the ledger upgrade DDL"
        )
        recorded = await migrate_mod.list_applied(conn, schema)
        assert "01.00.05_01:pre" not in recorded, "a bounded rerun crossed its target"
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_apply_pending_paired_version_target_applies_both_phases_then_noop(
    pg_dsn: str,
) -> None:
    """With no phase filter, a target naming a version with both pre and post
    files applies the complete version and leaves later versions pending; the
    immediate rerun is an idempotent empty apply."""
    schema = f"mig_cov_target_pair_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        applied = await migrate_mod.apply_pending(conn, schema=schema, target="01.00.03_01")

        keys = [m.key for m in applied]
        assert "01.00.03_01:pre" in keys
        assert "01.00.03_01:post" in keys
        assert keys[-1] == "01.00.03_01:post", "the inclusive bound ends at the target's post file"

        recorded = await migrate_mod.list_applied(conn, schema)
        assert "01.00.04_01:pre" not in recorded, "the run crossed its target"

        assert await migrate_mod.apply_pending(conn, schema=schema, target="01.00.03_01") == []
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


@pytest.mark.parametrize(
    ("phase", "target", "actual_phase"),
    [
        pytest.param("pre", "01.00.37_01", "post", id="post-only-target-under-pre"),
        pytest.param("post", "01.00.04_01", "pre", id="pre-only-target-under-post"),
    ],
)
async def test_apply_pending_phase_mismatched_target_creates_no_schema(
    pg_dsn: str, phase: str, target: str, actual_phase: str
) -> None:
    """A target that exists only in the other phase is refused before any DDL,
    naming the requested and actual phases and the status command."""
    schema = f"mig_cov_phase_mismatch_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        with pytest.raises(ValueError, match=f"has no {phase}-phase migration") as exc_info:
            await migrate_mod.apply_pending(
                conn,
                schema=schema,
                phase=phase,
                target=target,  # type: ignore[arg-type]
            )

        message = str(exc_info.value)
        assert target in message
        assert f"exists only in the {actual_phase} phase" in message
        assert "taskq migrate status" in message
        schema_exists = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)",
            schema,
        )
        assert schema_exists is False, "a refused run created the schema anyway"
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── apply_pending: max_steps stop ────────────────────────────────────────


async def test_apply_pending_max_steps_stops_after_n_applies(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = f"mig_cov_maxsteps_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        bootstrap = await migrate_mod.apply_pending(conn, schema=schema)
        assert bootstrap

        real = migrate_mod.discover()
        m2 = _fake_migration("53.00.00_01", "pre", 'CREATE TABLE "{schema}".steps_t2 (id int);')
        m3 = _fake_migration("53.00.00_02", "post", 'CREATE TABLE "{schema}".steps_t3 (id int);')
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m2, m3])

        applied = await migrate_mod.apply_pending(conn, schema=schema, max_steps=1)
        assert [m.key for m in applied] == [m2.key]

        applied_keys = await migrate_mod.list_applied(conn, schema)
        assert m3.key not in applied_keys, "max_steps=1 must leave the second migration pending"

        rest = await migrate_mod.apply_pending(conn, schema=schema)
        assert [m.key for m in rest] == [m3.key]
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_apply_pending_max_steps_zero_still_applies_one(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Surprising boundary: the ``max_steps`` break check runs *after* a
    migration is appended to ``applied_now``, so ``max_steps=0`` does not
    prevent the first pending migration from being applied - it merely
    stops immediately after applying exactly one (same as ``max_steps=1``).
    """
    schema = f"mig_cov_maxsteps0_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        bootstrap = await migrate_mod.apply_pending(conn, schema=schema)
        assert bootstrap

        real = migrate_mod.discover()
        m2 = _fake_migration("54.00.00_01", "pre", 'CREATE TABLE "{schema}".zero_t2 (id int);')
        m3 = _fake_migration("54.00.00_02", "post", 'CREATE TABLE "{schema}".zero_t3 (id int);')
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real, m2, m3])

        applied = await migrate_mod.apply_pending(conn, schema=schema, max_steps=0)
        assert [m.key for m in applied] == [m2.key], (
            "max_steps=0 still applies exactly one migration due to the post-append break check"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── apply_pending_locked ──────────────────────────────────────────────────


async def test_apply_pending_locked_happy_path_then_noop(pg_dsn: str) -> None:
    schema = f"mig_cov_locked_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
    finally:
        await conn.close()

    try:
        with structlog.testing.capture_logs() as captured:
            first = await migrate_mod.apply_pending_locked(pg_dsn, schema=schema)
        assert first, "expected the bundled migration to apply"
        assert any(e.get("event") == "migrations-applied-before-startup" for e in captured)

        with structlog.testing.capture_logs() as captured_second:
            second = await migrate_mod.apply_pending_locked(pg_dsn, schema=schema)
        assert second == []
        assert any(e.get("event") == "no-pending-migrations" for e in captured_second)
    finally:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await conn.close()


async def test_apply_pending_locked_widens_a_preexisting_transaction_timeout(
    pg_dsn: str,
) -> None:
    """A bounded session transaction_timeout must not survive into the apply phase.

    PostgreSQL 18 managed clouds commonly ship a role-level
    ``transaction_timeout``; it is FATAL (25P04) and would kill a long DDL
    migration, closing the socket before ``diagnose_apply_failure`` can read
    anything. The lock boundary therefore widens it to 0 alongside
    ``statement_timeout``. This pins the widen on a real connection: a
    pre-existing 150 ms bound is gone (0) once the apply phase starts, and the
    migrations still run to completion.
    """
    schema = f"mig_cov_tt_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
    finally:
        await conn.close()

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("SET transaction_timeout = '150ms'")
        applied = await migrate_mod.apply_pending_locked(conn=conn, schema=schema)
        assert applied, "expected the bundled migration to apply"
        widened = await conn.fetchval("SELECT current_setting('transaction_timeout')")
        assert widened == "0", (
            "the apply phase kept a bounded transaction_timeout: a migration "
            f"longer than {widened} would die with FATAL 25P04 and leave the "
            "failure undiagnosable"
        )
    finally:
        await conn.close()
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await conn.close()


async def test_apply_pending_locked_wraps_failure_in_system_exit(pg_dsn: str) -> None:
    """An invalid schema name makes apply_pending's internal validation raise
    ValueError; apply_pending_locked must wrap it in SystemExit and still
    release the advisory lock / close the connection (finally-block cleanup).
    """
    with pytest.raises(SystemExit, match="migration failed, aborting startup"):
        await migrate_mod.apply_pending_locked(pg_dsn, schema="bad;schema")

    # The advisory lock must have been released in the finally-block: a
    # fresh apply_pending_locked call against a valid schema should not hang.
    schema = f"mig_cov_lockrelease_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
    finally:
        await conn.close()
    try:
        applied = await migrate_mod.apply_pending_locked(pg_dsn, schema=schema)
        assert applied
    finally:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await conn.close()


# ── bundled migration contents ────────────────────────────────────────────


async def test_job_events_reclaim_partial_index_applies_and_is_usable(pg_dsn: str) -> None:
    """apply_pending applies 01.00.02_01_pre_job_events_outbox.sql cleanly
    and creates the partial job_events_reclaim_idx index that
    poll_reclaim_events' fleet-wide cursor query depends on.

    Two assertions beyond "the migration ran": the index carries the exact
    predicate the poll query filters on (otherwise the cursor query
    silently falls back to scanning all of job_events), and the planner
    can actually use it for the poll query's shape.  The plan check uses
    the real SQL template (PREPARE + EXPLAIN EXECUTE) with seq scans
    disabled - an empty table would otherwise legitimately prefer a seq
    scan, so planner choice alone cannot prove applicability.
    """
    schema = f"mig_cov_reclaim_idx_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        applied = await migrate_mod.apply_pending(conn, schema=schema)
        assert "01.00.02_01:pre" in {m.key for m in applied}, (
            "the job_events_outbox migration did not apply"
        )

        indexdef = await conn.fetchval(
            "SELECT indexdef FROM pg_indexes "
            "WHERE schemaname = $1 AND tablename = 'job_events' "
            "AND indexname = 'job_events_reclaim_idx'",
            schema,
        )
        assert indexdef is not None, (
            "job_events_reclaim_idx missing after apply_pending - "
            "poll_reclaim_events would scan the full job_events table"
        )
        # The partial predicate must match the poll query's WHERE clause.
        # pg_indexes renders `detail->>'reason'` with spaces and casts.
        normalised = " ".join(str(indexdef).split())
        assert "kind = 'state_change'" in normalised
        assert "detail ->> 'reason'" in normalised
        assert "'lock_expired'" in normalised

        poll_sql = sql_render(schema).poll_reclaim_events
        await conn.execute("SET enable_seqscan = off")
        try:
            await conn.execute(f"PREPARE poll_q AS {poll_sql}")
            plan_rows = await conn.fetch("EXPLAIN (COSTS OFF) EXECUTE poll_q(0, 100, '2 seconds')")
        finally:
            await conn.execute("SET enable_seqscan = on")
        plan = "\n".join(str(r["QUERY PLAN"]) for r in plan_rows)
        assert "job_events_reclaim_idx" in plan, (
            f"planner cannot use the partial index for poll_reclaim_events' "
            f"query shape - its predicate must have drifted from the index's:\n{plan}"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── schema_status (real PostgreSQL) ──────────────────────────────────────


async def test_schema_status_lifecycle_against_real_pg(pg_dsn: str) -> None:
    """schema_status reflects uninitialized, pre-only, fully applied, unknown-key,
    and checksum-drift states accurately against real PostgreSQL."""
    schema = f"mig_cov_status_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        discovered_keys = tuple(m.key for m in migrate_mod.discover())
        expected_pre = tuple(k for k in discovered_keys if k.endswith(":pre"))
        expected_post = tuple(k for k in discovered_keys if k.endswith(":post"))
        assert expected_pre and expected_post, "bundled migrations must include both pre and post"

        # 1. Uninitialized schema
        uninit = await migrate_mod.schema_status(conn, schema=schema)
        assert uninit.schema == schema
        assert uninit.discovered == discovered_keys
        assert uninit.applied == frozenset()
        assert uninit.pending == discovered_keys
        assert uninit.pending_pre == expected_pre
        assert uninit.pending_post == expected_post
        assert uninit.unknown == frozenset()
        assert uninit.drifts == ()
        assert uninit.is_ready is False
        assert uninit.is_current is False

        # 2. Only pre-phase applied, post-phase pending
        await migrate_mod.apply_pending(conn, schema=schema, phase="pre")
        pre_only = await migrate_mod.schema_status(conn, schema=schema)
        assert pre_only.applied == frozenset(expected_pre)
        assert pre_only.pending == expected_post
        assert pre_only.pending_pre == ()
        assert pre_only.pending_post == expected_post
        assert pre_only.unknown == frozenset()
        assert pre_only.drifts == ()
        assert pre_only.is_ready is True
        assert pre_only.is_current is False

        # 3. Fully applied (pre + post)
        await migrate_mod.apply_pending(conn, schema=schema, phase="post")
        current = await migrate_mod.schema_status(conn, schema=schema)
        assert current.applied == frozenset(discovered_keys)
        assert current.pending == ()
        assert current.pending_pre == ()
        assert current.pending_post == ()
        assert current.unknown == frozenset()
        assert current.drifts == ()
        assert current.is_ready is True
        assert current.is_current is True

        # 4. Unknown future ledger key (rolling upgrade from newer package)
        future_key = "99.00.00_01:pre"
        await conn.execute(
            f'INSERT INTO "{schema}".schema_migrations (version, checksum) VALUES ($1, $2)',  # noqa: S608  # Why: schema is a test-generated identifier, not user input.
            future_key,
            "a" * 64,
        )
        with_unknown = await migrate_mod.schema_status(conn, schema=schema)
        assert with_unknown.unknown == frozenset({future_key})
        assert future_key in with_unknown.applied
        assert with_unknown.pending == ()
        assert with_unknown.drifts == ()
        assert with_unknown.is_ready is True
        assert with_unknown.is_current is False
        assert (with_unknown.is_ready and not with_unknown.unknown) is False

        # 5. Checksum drift on applied keys (ordered by discover())
        first_key = discovered_keys[0]
        second_key = discovered_keys[1]
        await conn.execute(
            f'UPDATE "{schema}".schema_migrations SET checksum = $1 WHERE version = ANY($2::text[])',  # noqa: S608  # Why: schema is a test-generated identifier, not user input.
            "0" * 64,
            [second_key, first_key],
        )
        drifted = await migrate_mod.schema_status(conn, schema=schema)
        assert [d.key for d in drifted.drifts] == [first_key, second_key]
        assert drifted.is_ready is False
        assert drifted.is_current is False
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_schema_status_rejects_invalid_schema_name(pg_dsn: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        with pytest.raises(ValueError, match="invalid schema name"):
            await migrate_mod.schema_status(conn, schema="bad; drop table")
    finally:
        await conn.close()


async def test_documented_sqlalchemy_ledger_read_matches_real_schema_status(pg_dsn: str) -> None:
    """The documented connection-owned ledger query evaluates a migrated schema."""
    schema = f"mig_cov_manual_status_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        safe_schema = require_schema(schema)
        ledger = f"{quote_ident(safe_schema)}.schema_migrations"
        exists = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = $1 AND table_name = 'schema_migrations'
            )
            """,
            safe_schema,
        )
        assert exists is True
        rows = await conn.fetch(
            f"SELECT version, checksum FROM {ledger}"  # noqa: S608  # Why: schema is validated and quoted by the public identifier helpers.
        )
        applied = {row["version"]: row["checksum"] for row in rows}

        manually_evaluated = migrate_mod.evaluate_schema_status(applied, schema=safe_schema)
        native = await migrate_mod.schema_status(conn, schema=safe_schema)
        assert manually_evaluated == native
        assert manually_evaluated.is_current is True
    finally:
        await _drop_schema(conn, schema)
        await conn.close()
