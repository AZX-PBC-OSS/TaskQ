"""``taskq doctor``'s PostgreSQL engine family: thresholds, remedies, and the
two ways a real server answers them.

Two tiers, and the split is the point:

* the PURE tier builds a :class:`PgEngineSnapshot` from numbers alone and
  pins every threshold, every remedy and every degradation path - each one a
  boundary the engine must decide on the stated side, with a control on the
  healthy side so a rule that fires on health reds here;
* the LIVE tier reads the snapshot off a real PostgreSQL 18 server through
  :func:`taskq.doctor.fetchers._read_pg_engine`: once as the superuser the
  suite connects with, and once as a restricted non-superuser role with no
  ``pg_monitor`` / ``pg_read_all_stats``. The restricted arm is the one the
  ticket exists for: every catalog read must still succeed, a visible
  ``backend_xmin`` pin must be reported, the residual no-snapshot privilege
  ambiguity must be named rather than read as a healthy empty horizon, and
  the full ``taskq doctor`` report must render under that role.

The transient settings (``jit``, ``transaction_timeout``, ``io_method``) are
read from the server, so the live assertions compare against the server's own
``pg_settings`` answer instead of assuming the container's defaults.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._ids import new_base62
from taskq.actor import ActorRef, actor
from taskq.backend._pg_capabilities import probe_pg_capabilities
from taskq.cli import app
from taskq.connections import (
    DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_STATEMENT_CACHE_SIZE,
)
from taskq.doctor.engine import DoctorReads, doctor_report
from taskq.doctor.fetchers import (  # pyright: ignore[reportPrivateUsage]  # Why: the live tier reads the engine snapshot through the fetcher itself; a re-implementation would test a copy.
    _collect_reads,
    _read_hot_tables,
    _read_pg_engine,
    collect,
)
from taskq.doctor.pg_engine import (
    PgEngineSnapshot,
    pg_engine_findings,
)
from taskq.exceptions import UnsupportedPostgresVersionError
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing.assertions import plain_cli_output
from taskq.testing.fixtures import ModulePgSchema
from taskq.timescale import StorageMode
from tests._doctor_fixtures import (
    _FREEZE_MAX_AGE,
    _context,
    _reads,
    _snapshot,
    _stranded,
    _table,
)

runner = CliRunner()


# ── The pure tier: one snapshot in, report lines out ───────────────────


def _lines(snapshot: PgEngineSnapshot) -> list[str]:
    return pg_engine_findings(snapshot)


class _PlainDoctorPayload(BaseModel):
    value: int


@actor
async def _plain_doctor_actor(payload: _PlainDoctorPayload) -> None:
    del payload


async def test_doctor_run_threads_isolated_actor_shutdown_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq.doctor.run`` threads ``has_isolated_actors`` from the loaded
    actor registry into ``settings.worst_case_shutdown_seconds_for`` so a 90s
    platform grace passes for plain registries (87s) and warns for isolated
    registries (91s)."""
    import taskq.doctor as doctor_mod
    from taskq.doctor.engine import DoctorContext, DoctorReport
    from tests._isolate_actors import compute_isolated

    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq"}
    )

    async def _fake_collect(*_args: object, **_kwargs: object) -> DoctorReads:
        return _reads()

    captured: list[tuple[DoctorContext, DoctorReport]] = []

    def _capture_render(ctx: DoctorContext, report: DoctorReport) -> None:
        captured.append((ctx, report))

    monkeypatch.setattr(doctor_mod, "collect", _fake_collect)
    monkeypatch.setattr(doctor_mod, "render_report", _capture_render)

    await doctor_mod.run(
        settings,
        {_plain_doctor_actor.name: _plain_doctor_actor},
        platform_grace_seconds=90.0,
    )
    plain_ctx, plain_report = captured[-1]
    assert plain_ctx.worst_case_shutdown_seconds == 87.0
    assert any(
        "covers the worker's modelled worst-case shutdown (87s)" in c
        for c in plain_report.confirmations
    )
    assert not any(
        "below the worker's modelled worst-case shutdown" in f for f in plain_report.findings
    )

    await doctor_mod.run(
        settings,
        {compute_isolated.name: compute_isolated},
        platform_grace_seconds=90.0,
    )
    iso_ctx, iso_report = captured[-1]
    assert iso_ctx.worst_case_shutdown_seconds == 91.0
    assert any(
        "below the worker's modelled worst-case shutdown (91s)" in f for f in iso_report.findings
    )
    assert iso_report.confirmations == ()


def _matches(lines: list[str], needle: str) -> list[str]:
    return [line for line in lines if needle in line]


# ── the version / capability line ─────────────────────────────────────


def test_the_version_line_names_the_detected_server_and_the_pg19_gap() -> None:
    lines = _lines(_snapshot())
    version = _matches(lines, "database engine: PostgreSQL 18.6 (server_version_num 180006)")
    assert version, lines
    assert "requires PostgreSQL 19" in version[0]
    # The line names the shipped statements that vary on the capability and the
    # round trips they cost here, which is the operator-facing consequence.
    assert "second round trip" in version[0]
    assert "ON CONFLICT DO NOTHING + SELECT" in version[0]


def test_the_version_line_reports_the_capability_as_the_servers_when_present() -> None:
    """On a PG 19 server the line states that the idempotent writes use the
    one-round-trip form, naming the statements that actually select it."""
    lines = _lines(
        _snapshot(server_version_num=190000, version_text="19.0", on_conflict_do_select=True)
    )
    version = _matches(lines, "database engine: PostgreSQL 19.0")
    assert version and "ON CONFLICT DO SELECT" in version[0]
    assert "one round trip" in version[0]
    assert "declared pooler-facing bundles use the PG 18.6 floor render" in version[0]
    assert "savepoint" not in version[0]
    assert "verify the connection's server first" not in version[0]
    assert "unavailable" not in version[0]


# ── hot-table health ──────────────────────────────────────────────────


def test_the_new_page_ratio_fires_past_the_threshold_and_names_the_remedy() -> None:
    lines = _lines(_snapshot(tables=(_table(updates=1_000, newpage_updates=800),)))
    findings = _matches(lines, "landed on a NEW page")
    assert any("jobs" in line and "80%" in line for line in findings), lines
    assert "fillfactor" in findings[0]
    assert 'VACUUM (ANALYZE) "taskq"."jobs"' in findings[0]


def test_the_new_page_ratio_is_silent_under_the_sample_floor() -> None:
    """A reset statistics snapshot reports a handful of updates whose ratio
    is one transaction, not the table: no finding, whatever the percentage."""
    assert (
        _matches(_lines(_snapshot(tables=(_table(updates=499, newpage_updates=499),))), "NEW page")
        == []
    )


def test_the_new_page_ratio_is_judged_at_the_sample_floor() -> None:
    """Five hundred updates is the documented first trustworthy sample,
    not another silent point below it.
    """
    lines = _lines(_snapshot(tables=(_table(updates=500, newpage_updates=300),)))

    assert _matches(lines, "landed on a NEW page")


def test_the_new_page_ratio_is_silent_at_the_threshold() -> None:
    """Boundary: exactly half is still tolerable (the fillfactor headroom is
    being used, not exhausted); the rule fires strictly past it."""
    assert (
        _matches(
            _lines(_snapshot(tables=(_table(updates=1_000, newpage_updates=500),))), "NEW page"
        )
        == []
    )


def test_the_dead_tuple_ratio_fires_past_the_threshold_and_names_the_remedy() -> None:
    lines = _lines(_snapshot(tables=(_table(live_tuples=1_000, dead_tuples=1_000),)))
    findings = _matches(lines, "dead tuple(s) against")
    assert any("1000 dead tuple(s) against 1000 live (50% dead)" in line for line in findings), (
        lines
    )
    assert "autovacuum is not keeping up" in findings[0]
    assert 'VACUUM (ANALYZE) "taskq"."jobs"' in findings[0]


def test_hot_table_remedies_qualify_the_reports_schema() -> None:
    """A custom TaskQ schema is not on the operator's default search_path.

    The report knows which schema it inspected, so its copy-pasteable \\d+ and
    VACUUM remedies must address that relation rather than an unrelated public
    table (or no table at all).
    """
    lines = _lines(_snapshot(tables=(_table(updates=1_000, newpage_updates=800),)))

    finding = _matches(lines, "landed on a NEW page")[0]
    assert '\\d+ "taskq"."jobs"' in finding
    assert 'VACUUM (ANALYZE) "taskq"."jobs"' in finding


def test_the_dead_tuple_ratio_is_silent_under_the_sample_floor() -> None:
    assert (
        _matches(
            _lines(_snapshot(tables=(_table(live_tuples=10, dead_tuples=90),))),
            "dead tuple(s) against",
        )
        == []
    )


def test_the_dead_tuple_ratio_is_judged_at_the_sample_floor() -> None:
    """The 500-tuple sample floor is inclusive once the ratio is high."""
    lines = _lines(_snapshot(tables=(_table(live_tuples=300, dead_tuples=200),)))

    assert _matches(lines, "dead tuple(s) against")


def test_the_dead_tuple_ratio_is_silent_at_the_threshold() -> None:
    """Boundary: exactly one dead tuple per four live ones is the last
    tolerable point; the rule fires strictly past it."""
    assert (
        _matches(
            _lines(_snapshot(tables=(_table(live_tuples=4_000, dead_tuples=1_000),))),
            "dead tuple(s) against",
        )
        == []
    )


def test_an_idle_append_only_table_reports_its_numbers_without_findings() -> None:
    """``job_events`` takes inserts and never updates: zero updates must read
    as "nothing to judge" rather than as a 0/0 ratio or a finding."""
    lines = _lines(_snapshot())
    events = _matches(lines, "job_events: hot-table health")
    assert events and "0 of 0 in-place update(s)" in events[0]
    assert "n/a" in events[0]
    assert _matches(lines, "job_events: ") == events  # no remedy line names it


def test_a_hypertable_line_states_the_numbers_came_from_its_chunks() -> None:
    """A hypertable parent reports zeros in ``pg_stat_all_tables``; the line
    must say the numbers were aggregated across chunks, or an operator reads
    the busiest table in the deployment as idle."""
    lines = _lines(_snapshot(tables=(_table(hypertable=True),)))
    table = _matches(lines, "jobs: hot-table health")[0]
    assert "aggregated across its chunks" in table


def test_an_unreadable_chunk_aggregate_is_stated_not_rendered_as_health() -> None:
    """A role without SELECT on ``timescaledb_information`` (or a catalog
    dropped under the detected mode) must not lose the report — and must not
    have the parent relation's zeros pass as an idle table either: the cause
    is stated beside the numbers it invalidates."""
    lines = _lines(_snapshot(chunk_stats_error="InsufficientPrivilegeError: permission denied"))
    caveat = _matches(lines, "hot-table health: the TimescaleDB chunk aggregate")
    assert len(caveat) == 1, lines
    assert "InsufficientPrivilegeError: permission denied" in caveat[0]
    assert "stay at zero" in caveat[0]
    # The tables' own lines still render: the report degrades, it does not vanish.
    assert _matches(lines, "jobs: hot-table health")
    # And the caveat never appears when the aggregate WAS read.
    assert _matches(_lines(_snapshot()), "chunk aggregate") == []


def test_a_missing_chunk_catalog_gets_a_catalog_remedy_not_only_a_grant() -> None:
    lines = _lines(_snapshot(chunk_stats_error="UndefinedTableError: relation does not exist"))

    caveat = _matches(lines, "hot-table health: the TimescaleDB chunk aggregate")[0]
    assert "Restore a missing timescaledb_information catalog" in caveat
    assert "grant the doctor role SELECT" in caveat


# ── the MVCC horizon ──────────────────────────────────────────────────


def test_the_horizon_line_reports_the_oldest_pinned_snapshot() -> None:
    lines = _lines(_snapshot(oldest_xmin_age=1_234))
    horizon = _matches(lines, "mvcc horizon:")
    assert len(horizon) == 1, lines
    assert "oldest pinned snapshot is 1234 transaction(s) old" in horizon[0]
    assert "age(datfrozenxid) = 2000000" in horizon[0]


def test_no_pinning_session_reads_as_healthy_not_as_a_missing_read() -> None:
    lines = _lines(_snapshot(oldest_xmin_age=None))
    horizon = _matches(lines, "mvcc horizon:")
    assert len(horizon) == 1 and "no other session holds a snapshot" in horizon[0]


def test_a_pinned_horizon_past_half_the_ceiling_fires() -> None:
    age = _FREEZE_MAX_AGE // 2 + 1
    lines = _lines(_snapshot(oldest_xmin_age=age))
    findings = _matches(lines, "past half of autovacuum_freeze_max_age")
    assert findings, lines
    assert "Find and end the transaction" in findings[0]
    assert "does not release this snapshot's hold" in findings[0]
    # Strictly past: exactly half is the documented last comfortable point.
    assert _matches(_lines(_snapshot(oldest_xmin_age=_FREEZE_MAX_AGE // 2)), "past half") == []


def test_an_unreadable_horizon_is_stated_as_ambiguous_not_as_healthy() -> None:
    """Measured on PostgreSQL 18.6: ``backend_xmin`` IS reported for other
    sessions in the same database even to a role without
    ``pg_read_all_stats`` (only ``state``/``query``/``backend_xid`` are
    withheld), so the pinned arm normally has a number. The honest
    degradation is the residual case — other sessions exist but no snapshot
    is visible and the role holds neither privilege — where the read cannot
    tell "nothing pinned" from "not permitted", says so, and reports the
    database-level fallback instead of a healthy horizon.
    """
    lines = _lines(_snapshot(stats_visible=False, oldest_xmin_age=None))
    horizon = _matches(lines, "mvcc horizon:")
    assert len(horizon) == 1, lines
    assert "no other session's backend_xmin is visible" in horizon[0]
    assert "not permitted for the current role" in horizon[0]
    assert "pg_read_all_stats nor pg_monitor" in horizon[0]
    assert "age(datfrozenxid) = 2000000" in horizon[0]
    # The fallback is inside its threshold, so the ambiguity is information.
    assert _matches(lines, "past three quarters") == []


def test_a_restricted_role_that_sees_a_pin_reports_it() -> None:
    """The other side of the same measurement: when the snapshot IS visible
    the privilege gap must not swallow it."""
    lines = _lines(_snapshot(stats_visible=False, oldest_xmin_age=9_999))
    horizon = _matches(lines, "mvcc horizon:")
    assert "oldest pinned snapshot is 9999" in horizon[0]
    assert "not permitted" not in horizon[0]


def test_the_database_age_fires_past_three_quarters_of_the_ceiling() -> None:
    age = int(_FREEZE_MAX_AGE * 0.75) + 1
    lines = _lines(_snapshot(datfrozenxid_age=age))
    findings = _matches(lines, "past three quarters")
    assert findings, lines
    assert 'GRANT pg_read_all_stats TO "taskq"' in findings[0]
    assert "does not unblock reclamation" in findings[0]
    # Strictly past: three quarters exactly is the last maintenance window.
    at_boundary = _lines(_snapshot(datfrozenxid_age=int(_FREEZE_MAX_AGE * 0.75)))
    assert _matches(at_boundary, "past three quarters") == []


# ── the server settings ───────────────────────────────────────────────


def test_the_settings_line_states_all_three_values() -> None:
    settings = _matches(_lines(_snapshot()), "engine settings:")
    assert settings, _lines(_snapshot())
    assert "transaction_timeout=off" in settings[0]
    assert "jit=off" in settings[0]
    assert "io_method=worker" in settings[0]


def test_a_server_wide_transaction_timeout_is_reported_with_its_mechanism() -> None:
    lines = _lines(_snapshot(transaction_timeout_ms=30_000))
    findings = _matches(lines, "server transaction_timeout is 30s")
    assert findings, lines
    assert "batch-transaction-timeout-already-armed" in findings[0]
    assert "Set it to 0" in findings[0]
    assert _matches(lines, "engine settings: transaction_timeout=30s")


def test_jit_on_is_reported_with_the_copy_pasteable_role_remedy() -> None:
    lines = _lines(_snapshot(jit_enabled=True))
    findings = _matches(lines, "jit is on")
    assert findings, lines
    assert 'ALTER ROLE "taskq" SET jit = off;' in findings[0]
    assert "45x slower" in findings[0]
    assert _matches(_lines(_snapshot(jit_enabled=False)), "jit is on") == []


def test_role_remedies_escape_quotes_in_the_connected_role() -> None:
    """PostgreSQL role names may contain double quotes.

    Such a role is reachable through a normal DSN; the SQL shown to its
    operator must double the embedded quote rather than terminating the
    identifier early.
    """
    lines = _lines(
        _snapshot(
            role='queue"role',
            jit_enabled=True,
            datfrozenxid_age=int(_FREEZE_MAX_AGE * 0.75) + 1,
        )
    )

    assert 'ALTER ROLE "queue""role" SET jit = off;' in _matches(lines, "jit is on")[0]
    assert 'GRANT pg_read_all_stats TO "queue""role"' in _matches(lines, "past three quarters")[0]


def test_a_non_worker_io_method_is_reported_with_the_worker_remedy() -> None:
    """``worker`` is the portable answer: the schema doc and docs/guides/ops.md
    both refuse ``io_uring`` as a fleet default (Azure, RDS and Docker's
    default seccomp profile refuse it)."""
    lines = _lines(_snapshot(io_method="io_uring"))
    findings = _matches(lines, "io_method is 'io_uring'")
    assert findings, lines
    assert "Azure Flexible Server" in findings[0]
    assert "Set io_method = worker" in findings[0]
    assert "io_uring" not in findings[0].split("Set io_method = worker")[1]


def test_sync_io_method_is_not_misdescribed_as_io_uring() -> None:
    """``sync`` is a supported PostgreSQL 18 method, not ``io_uring``.

    Doctor should still recommend TaskQ's portable ``worker`` baseline, but
    attributing io_uring's platform refusals to sync gives the operator a
    false diagnosis for the setting the server actually reported.
    """
    finding = _matches(_lines(_snapshot(io_method="sync")), "io_method is 'sync'")[0]

    assert "sync disables asynchronous I/O" in finding
    assert "Set io_method = worker" in finding


def test_a_server_that_does_not_report_io_method_is_stated_not_guessed() -> None:
    """A server below PG 18 has no ``io_method``; the report says so instead
    of printing a default it never read."""
    lines = _lines(_snapshot(io_method=None))
    assert "io_method=not reported" in _matches(lines, "engine settings:")[0]
    assert _matches(lines, "io_method is") == []


# ── the family's place in the whole report ────────────────────────────


async def test_an_unreadable_apache_policy_catalog_is_not_a_healthy_empty_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A denied policy-catalog read is unknown, not 'no downgrade debris'.

    The report must retain the rest of its families while stating that it
    cannot distinguish healthy Apache from dead conversion-era policies.
    """

    class _PolicyDeniedConn:
        """Supported server (so the floor probe needs no query) that denies the
        policy catalog."""

        def get_server_version(self) -> SimpleNamespace:
            return SimpleNamespace(major=18, minor=0, micro=6)

        async def fetch(self, query: str, *args: object) -> list[dict[str, Any]]:
            if "timescaledb_information.jobs" in query:
                raise asyncpg.InsufficientPrivilegeError("permission denied for view jobs")
            raise AssertionError(f"unexpected SQL: {query}")

    async def empty(*args: Any, **kwargs: Any) -> list[Any]:
        return []

    for name in (
        "list_actor_configs",
        "list_queues",
        "fetch_stranded_jobs",
        "list_worker_stall_tallies",
        "fetch_queue_imbalance",
        "fetch_wait_distribution",
        "fetch_overprovisioning",
        "fetch_drain_estimates",
        "fetch_cron_ledger",
    ):
        monkeypatch.setattr(f"taskq.doctor.fetchers.{name}", empty)

    async def empty_statuses(*args: Any, **kwargs: Any) -> dict[str, object]:
        return {}

    monkeypatch.setattr("taskq.doctor.fetchers.queue_retirement_statuses", empty_statuses)

    async def apache(conn: Any) -> StorageMode:
        return StorageMode.TIMESCALE_APACHE

    async def engine(*args: Any, **kwargs: Any) -> PgEngineSnapshot:
        return _snapshot()

    monkeypatch.setattr("taskq.doctor.fetchers.detect_storage_mode", apache)
    monkeypatch.setattr("taskq.doctor.fetchers._read_pg_engine", engine)
    settings = SimpleNamespace(
        schema_name="taskq",
        admin_worker_liveness_seconds=30,
        pg_is_pooled=False,
        has_separate_direct_dsn=False,
    )

    reads = await _collect_reads(
        cast("asyncpg.Connection", _PolicyDeniedConn()),
        cast("TaskQSettings", settings),
    )

    assert reads.downgraded_policies == ()
    assert reads.downgraded_policies_error is not None
    assert "permission denied for view jobs" in reads.downgraded_policies_error
    report = doctor_report(_context(reads=reads))
    caveat = next(line for line in report.findings if "storage mode visibility:" in line)
    assert "cannot tell a healthy apache installation from a license downgrade" in caveat
    assert "permission denied for view jobs" in caveat


def test_the_report_leads_with_the_storage_mode_then_the_engine_family() -> None:
    report = doctor_report(_context())
    assert report.findings[0].startswith("storage mode: vanilla")
    assert report.findings[1].startswith("database engine: PostgreSQL")
    for needle in ("mvcc horizon:", "engine settings:"):
        assert any(needle in finding for finding in report.findings), needle


def test_the_platform_grace_answer_is_a_confirmation_when_it_covers_the_worst_case() -> None:
    report = doctor_report(_context(platform_grace_seconds=120.0, worst_case_shutdown_seconds=90.0))
    assert report.confirmations and "covers the worker's modelled" in report.confirmations[0]
    assert not any("platform stop grace" in finding for finding in report.findings)


def test_the_platform_grace_answer_is_a_finding_when_it_undercuts_the_worst_case() -> None:
    report = doctor_report(_context(platform_grace_seconds=30.0, worst_case_shutdown_seconds=90.0))
    assert report.confirmations == ()
    shortfall = [f for f in report.findings if "below the worker's modelled" in f]
    assert shortfall and "SIGKILL" in shortfall[0]


def test_doctor_renders_the_shared_reads_workflow_root_missing_leg() -> None:
    """The leader query gained a doctor consumer; the consumer must not drop
    the control-plane-corruption leg that the old two-leg report omitted.
    """
    flow_id = "9e1e1e1e-1111-1111-1111-111111111111"
    report = doctor_report(
        _context(
            reads=_reads(
                stranded=(
                    _stranded(
                        workflow_root_missing=1,
                        root_missing_flow_ids=(flow_id,),
                    ),
                )
            )
        )
    )

    finding = next(line for line in report.findings if "STRANDED WORKFLOW" in line)
    assert "flow_actor: 1 pending/scheduled workflow job(s)" in finding
    assert flow_id in finding
    assert "restore the exact missing root" in finding


def test_doctor_renders_the_shared_reads_unresolved_hold_stamp_leg() -> None:
    """A dead hold is routable but claim-fenced: doctor must point at the
    leader reconcile, not incorrectly recommend actor or queue changes.
    """
    flow_id = "9e1e1e1e-2222-2222-2222-222222222222"
    report = doctor_report(
        _context(
            reads=_reads(
                stranded=(
                    _stranded(
                        stamp_unresolved=1,
                        stamp_unresolved_flow_ids=(flow_id,),
                    ),
                )
            )
        )
    )

    finding = next(line for line in report.findings if "WAITING ON A DEAD HOLD" in line)
    assert "flow_actor: 1 pending/scheduled job(s)" in finding
    assert flow_id in finding
    assert "hold-stamp reconcile" in finding
    assert "wf-hold-stamp-reclaimed" in finding


def test_the_engine_family_reports_every_threshold_breach_in_one_report() -> None:
    """The family's integration: a server at every threshold at once renders
    each breach with its own remedy rather than one folded line."""
    report = doctor_report(
        _context(
            reads=_reads(
                engine=_snapshot(
                    tables=(
                        _table(
                            updates=1_000, newpage_updates=900, live_tuples=1_000, dead_tuples=600
                        ),
                    ),
                    oldest_xmin_age=_FREEZE_MAX_AGE,
                    jit_enabled=True,
                    io_method="io_uring",
                    transaction_timeout_ms=60_000,
                )
            )
        )
    )
    joined = "\n".join(report.findings)
    for needle in (
        "landed on a NEW page",
        "dead tuple(s) against",
        "past half of autovacuum_freeze_max_age",
        "jit is on",
        "io_method is 'io_uring'",
        "server transaction_timeout is 60s",
    ):
        assert needle in joined, needle


async def test_a_server_below_the_floor_gets_the_named_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Doctor refuses a server under TaskQ's floor with the same named error
    migrate and the pools raise, BEFORE issuing any read.

    The engine reads cannot be answered below 18 at all (``io_method`` and
    ``total_autovacuum_time`` do not exist there), so a partial report is not
    an option and a raw ``UndefinedColumn`` would name neither the version nor
    the remedy. The refusal carries the detected version, the floor and the
    upgrade path - the message the operator can act on.

    Fast-fail is the point of the ordering: the stand-in below answers the
    version from connection metadata and raises on every other call, so a
    single catalog statement issued before the probe fails this test with an
    ``unexpected SQL`` assertion instead of passing on a late refusal.
    """

    class _PreFloorConn:
        """Metadata-only stand-in: asyncpg's ServerVersion shape for 17.4.

        Every statement raises: the floor check must run before any of them.
        """

        def get_server_version(self) -> SimpleNamespace:
            return SimpleNamespace(major=17, minor=0, micro=4)

        async def fetch(self, query: str, *args: object) -> list[object]:
            raise AssertionError(f"unexpected SQL before the floor check: {query}")

        async def fetchrow(self, query: str, *args: object) -> object:
            raise AssertionError(f"unexpected SQL before the floor check: {query}")

        async def fetchval(self, query: str, *args: object) -> object:
            raise AssertionError(f"unexpected SQL before the floor check: {query}")

    settings = cast(
        "TaskQSettings",
        SimpleNamespace(
            schema_name="taskq",
            admin_worker_liveness_seconds=30,
            pg_is_pooled=False,
        ),
    )

    with pytest.raises(UnsupportedPostgresVersionError) as refusal:
        await _collect_reads(
            cast("asyncpg.Connection", _PreFloorConn()),
            settings,
        )
    assert "17.4" in str(refusal.value)


async def test_hypertable_rows_replace_the_parents_zeroed_statistics() -> None:
    """The successful aggregate arm must replace, not merely accompany, the
    parent relation's always-zero row; otherwise the report still presents an
    active hypertable as idle even though the chunk query answered.
    """

    class _ChunkedConn:
        async def fetch(self, query: str, *args: object) -> list[dict[str, Any]]:
            if "timescaledb_information" in query:
                return [
                    {
                        "relname": "job_events",
                        "live_tuples": 8_000,
                        "dead_tuples": 250,
                        "updates": 1_200,
                        "newpage_updates": 100,
                        "autovacuum_ms": 4_500.0,
                    }
                ]
            if "FROM pg_class c" not in query:
                raise AssertionError(f"unexpected SQL: {query[:120]}")
            return [
                {
                    "relname": name,
                    "live_tuples": 0,
                    "dead_tuples": 0,
                    "updates": 0,
                    "newpage_updates": 0,
                    "autovacuum_ms": 0.0,
                }
                for name in ("jobs", "job_events")
            ]

    tables, error = await _read_hot_tables(
        cast("asyncpg.Connection", _ChunkedConn()),
        schema="taskq",
        storage_mode=StorageMode.TIMESCALE_TSL,
    )

    assert error is None
    assert [table.relname for table in tables] == ["jobs", "job_events"]
    assert tables[0].hypertable is False
    events = tables[1]
    assert events.hypertable is True
    assert (events.live_tuples, events.dead_tuples) == (8_000, 250)
    assert (events.updates, events.newpage_updates) == (1_200, 100)
    assert events.autovacuum_ms == 4_500.0


async def test_a_restricted_role_that_cannot_read_the_chunks_keeps_the_report() -> None:
    """The aggregate's own permission gap, as a managed cloud produces it: a
    role without SELECT on ``timescaledb_information`` must still get a
    report — the parent relations' rows plus the stated cause — instead of
    ``doctor failed`` mid-incident. Every non-vanilla mode asks for the
    aggregate; this arm uses ``StorageMode.TIMESCALE_APACHE`` and answers the
    parent read before denying the chunk view, the two statements the
    production path issues in that order."""

    class _ChunkDeniedConn:
        def __init__(self) -> None:
            self.statements: list[str] = []

        async def fetch(self, query: str, *args: object) -> list[dict[str, Any]]:
            self.statements.append(query)
            if "timescaledb_information" in query:
                raise asyncpg.InsufficientPrivilegeError("permission denied for view chunks")
            if "FROM pg_class c" not in query:
                raise AssertionError(f"unexpected SQL: {query[:120]}")
            return [
                {
                    "relname": name,
                    "live_tuples": 0,
                    "dead_tuples": 0,
                    "updates": 0,
                    "newpage_updates": 0,
                    "autovacuum_ms": 0.0,
                }
                for name in ("jobs", "job_events")
            ]

    conn = _ChunkDeniedConn()
    tables, error = await _read_hot_tables(
        cast("asyncpg.Connection", conn),
        schema="taskq",
        storage_mode=StorageMode.TIMESCALE_APACHE,
    )

    assert len(conn.statements) == 2, "the parent read and the aggregate are the two statements"
    assert error is not None and error.startswith("InsufficientPrivilegeError: "), error
    assert "permission denied for view chunks" in error
    assert [table.relname for table in tables] == ["jobs", "job_events"]
    assert all(table.hypertable is False for table in tables)
    # The report states it rather than presenting the zeros as an idle table.
    snapshot = _snapshot(tables=tuple(tables), chunk_stats_error=error)
    assert _matches(_lines(snapshot), "hot-table health: the TimescaleDB chunk aggregate")


async def test_an_unexpected_chunk_query_error_is_not_degraded_as_a_visibility_gap() -> None:
    """Only privilege and missing-catalog errors have a degraded answer.

    A syntax or server fault in the aggregate itself must fail the report:
    converting it into parent-only statistics would hide the defect and send
    the operator toward an irrelevant permissions remedy.
    """

    class _BrokenChunkConn:
        async def fetch(self, query: str, *args: object) -> list[dict[str, Any]]:
            if "timescaledb_information" in query:
                raise asyncpg.PostgresSyntaxError("broken chunk aggregate")
            if "FROM pg_class c" not in query:
                raise AssertionError(f"unexpected SQL: {query}")
            return [
                {
                    "relname": name,
                    "live_tuples": 0,
                    "dead_tuples": 0,
                    "updates": 0,
                    "newpage_updates": 0,
                    "autovacuum_ms": 0.0,
                }
                for name in ("jobs", "job_events")
            ]

    with pytest.raises(asyncpg.PostgresSyntaxError, match="broken chunk aggregate"):
        await _read_hot_tables(
            cast("asyncpg.Connection", _BrokenChunkConn()),
            schema="taskq",
            storage_mode=StorageMode.TIMESCALE_TSL,
        )


# ── The report connection's bounds ─────────────────────────────────────


def _one_shot_settings() -> TaskQSettings:
    return TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost/taskq",
            "TASKQ_PG_DIRECT_TLS": "false",
            "TASKQ_PG_CONNECT_TIMEOUT": "10.0",
        }
    )


async def test_collect_passes_the_connect_and_statement_budgets_to_asyncpg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The total-budget test cannot see the driver options: its fake accepts
    and discards them. Pin the two independent bounds at the real asyncpg
    boundary so removing either cannot leave the suite green.
    """
    expected = cast("DoctorReads", object())
    seen: dict[str, object] = {}

    class _Conn:
        closed = False

        async def close(self) -> None:
            self.closed = True

    conn = _Conn()

    async def fake_connect(dsn: str, **kwargs: object) -> _Conn:
        seen["dsn"] = dsn
        seen.update(kwargs)
        return conn

    async def fake_reads(conn_arg: object, settings: object) -> DoctorReads:
        assert conn_arg is conn
        return expected

    monkeypatch.setattr("taskq.doctor.fetchers.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.doctor.fetchers._collect_reads", fake_reads)

    reads = await collect(_one_shot_settings())

    assert reads is expected
    assert seen == {
        "dsn": "postgresql://taskq:taskq@localhost/taskq",
        "timeout": 10.0,
        "command_timeout": 5.0,
        "statement_cache_size": DEFAULT_STATEMENT_CACHE_SIZE,
        "max_cached_statement_lifetime": DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        "max_cacheable_statement_size": DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    }
    assert conn.closed


async def test_collect_reads_forwards_workflows_enabled_to_fetch_stranded_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_collect_reads`` forwards ``WorkerSettings.workflows_enabled`` to
    ``fetch_stranded_jobs`` so least-privilege deployments without ``wf_*``
    grants can run ``taskq doctor`` cleanly."""
    from taskq.backend._pg_capabilities import PgCapabilities
    from taskq.settings import WorkerSettings
    from taskq.timescale import StorageMode

    seen_kwargs: dict[str, object] = {}

    async def _fake_probe(*_args: object, **_kwargs: object) -> PgCapabilities:
        return PgCapabilities.from_server_version_num(180006)

    async def _fake_empty(*_args: object, **_kwargs: object) -> list[object]:
        return []

    async def _fake_stranded(
        _conn: object,
        *,
        schema: str,
        worker_liveness_seconds: int,
        workflows_enabled: bool = True,
    ) -> list[object]:
        seen_kwargs.update(
            schema=schema,
            worker_liveness_seconds=worker_liveness_seconds,
            workflows_enabled=workflows_enabled,
        )
        return []

    async def _fake_storage_mode(_conn: object) -> StorageMode:
        return StorageMode.VANILLA

    async def _fake_pg_engine(*_args: object, **_kwargs: object) -> PgEngineSnapshot:
        return cast("PgEngineSnapshot", object())

    async def _fake_retirement_statuses(*_args: object, **_kwargs: object) -> dict[str, object]:
        return {}

    monkeypatch.setattr("taskq.doctor.fetchers.probe_pg_capabilities", _fake_probe)
    monkeypatch.setattr("taskq.doctor.fetchers.list_actor_configs", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.list_queues", _fake_empty)
    monkeypatch.setattr(
        "taskq.doctor.fetchers.queue_retirement_statuses", _fake_retirement_statuses
    )
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_stranded_jobs", _fake_stranded)
    monkeypatch.setattr("taskq.doctor.fetchers.list_worker_stall_tallies", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_queue_imbalance", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_wait_distribution", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_overprovisioning", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_drain_estimates", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.fetch_cron_ledger", _fake_empty)
    monkeypatch.setattr("taskq.doctor.fetchers.detect_storage_mode", _fake_storage_mode)
    monkeypatch.setattr("taskq.doctor.fetchers._read_pg_engine", _fake_pg_engine)

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost/taskq",
            "TASKQ_WORKFLOWS_ENABLED": "false",
        }
    )
    await _collect_reads(cast("asyncpg.Connection", object()), settings)

    assert seen_kwargs["workflows_enabled"] is False


async def test_collect_uses_the_direct_dsn_and_bounded_provider_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Provider-backed doctor dials the direct role with both budgets.

    Split-DSN deployments put the pooler on the base/pooled endpoint; the
    report must instead use the direct endpoint, and the provider path must
    carry the same statement bound and TLS mode as the DSN path. The CLI
    wiring tests alone cannot catch a factory called with the wrong endpoint
    or with its command budget dropped.
    """
    expected = cast("DoctorReads", object())
    provider = object()
    seen: dict[str, object] = {}

    class _Conn:
        closed = False

        async def close(self) -> None:
            self.closed = True

    conn = _Conn()

    def fake_factory(
        dsn: str,
        provider_arg: object,
        *,
        command_timeout: float,
        connect_timeout: float = 10.0,
        statement_cache_size: int | None = None,
        max_cached_statement_lifetime: int | None = None,
        max_cacheable_statement_size: int | None = None,
        setup: object = None,
        server_settings: object = None,
        connection_class: object = None,
        direct_tls: bool,
        reload_schedule: object = None,
    ) -> Any:
        seen.update(
            dsn=dsn,
            provider=provider_arg,
            command_timeout=command_timeout,
            connect_timeout=connect_timeout,
            statement_cache_size=statement_cache_size,
            max_cached_statement_lifetime=max_cached_statement_lifetime,
            max_cacheable_statement_size=max_cacheable_statement_size,
            direct_tls=direct_tls,
        )

        async def connect() -> _Conn:
            return conn

        return connect

    async def fake_reads(conn_arg: object, settings: object) -> DoctorReads:
        assert conn_arg is conn
        return expected

    monkeypatch.setattr("taskq.doctor.fetchers.make_dedicated_conn_factory", fake_factory)
    monkeypatch.setattr("taskq.doctor.fetchers._collect_reads", fake_reads)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://u:p@pooler/taskq?sslmode=verify-full",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct/taskq?sslmode=verify-full",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler/taskq?sslmode=verify-full",
            "TASKQ_PG_DIRECT_TLS": "true",
            "TASKQ_PG_CONNECT_TIMEOUT": "3",
        }
    )

    assert await collect(settings, pg_provider=provider) is expected  # type: ignore[arg-type]  # Why: the factory double records the provider boundary; no credential is fetched.
    assert seen == {
        "dsn": "postgresql://u:p@direct/taskq?sslmode=verify-full",
        "provider": provider,
        "command_timeout": 5.0,
        "connect_timeout": 3.0,
        "statement_cache_size": DEFAULT_STATEMENT_CACHE_SIZE,
        "max_cached_statement_lifetime": DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        "max_cacheable_statement_size": DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        "direct_tls": True,
    }
    assert conn.closed


async def test_collect_forwards_the_direct_tls_mode_to_the_driver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TASKQ_PG_DIRECT_TLS`` reaches doctor's own ``asyncpg.connect``.

    Doctor opens a connection outside every pool, so it is the one place the
    operator's negotiation mode is not inherited: a direct-TLS deployment whose
    report fell back to STARTTLS would diagnose a differently-negotiated
    session than the fleet runs.
    """
    expected = cast("DoctorReads", object())
    seen: dict[str, object] = {}

    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **kwargs: object) -> _Conn:
        seen.update(kwargs)
        return _Conn()

    async def fake_reads(conn_arg: object, settings: object) -> DoctorReads:
        return expected

    monkeypatch.setattr("taskq.doctor.fetchers.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.doctor.fetchers._collect_reads", fake_reads)

    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost/taskq?sslmode=verify-full",
            "TASKQ_PG_DIRECT_TLS": "true",
            "TASKQ_PG_CONNECT_TIMEOUT": "10.0",
        }
    )
    assert await collect(settings) is expected
    assert seen["direct_tls"] is True


async def test_collect_dials_split_direct_dsn_on_taskq_settings_and_refuses_pooled_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``fetchers.collect`` uses ``resolved_pg_dsn_direct`` on ``TaskQSettings``."""
    expected = cast("DoctorReads", object())
    seen: list[str] = []

    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> _Conn:
        seen.append(dsn)
        return _Conn()

    async def fake_reads(_conn: object, _settings: object) -> DoctorReads:
        return expected

    monkeypatch.setattr("taskq.doctor.fetchers.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.doctor.fetchers._collect_reads", fake_reads)

    split = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct-host:5432/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler-host:6432/taskq",
        }
    )
    assert await collect(split) is expected
    assert seen == ["postgresql://u:p@direct-host:5432/taskq"]

    pooled_only = TaskQSettings.load_from_dict(
        {"TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler-host:6432/taskq"}
    )
    with pytest.raises(ValueError, match="TASKQ_PG_DSN_DIRECT"):
        await collect(pooled_only)
    assert seen == ["postgresql://u:p@direct-host:5432/taskq"]


@pytest.mark.parametrize("use_provider", [False, True], ids=["static_dsn", "provider_backed"])
async def test_collect_forwards_role_correct_statement_cache_kwargs(
    monkeypatch: pytest.MonkeyPatch,
    use_provider: bool,
) -> None:
    """``fetchers.collect`` disables asyncpg's statement cache on a same-endpoint
    pooler topology and preserves default cache kwargs on a true split direct role,
    across both static DSN and credential-provider connection arms."""
    from taskq.auth import PgCredential

    expected = cast("DoctorReads", object())
    calls: list[dict[str, Any]] = []

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="tok")

    class _Conn:
        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def fake_connect(*args: Any, **kwargs: Any) -> _Conn:
        target = args[0] if args else kwargs["dsn"]
        calls.append({"target": target, **kwargs})
        return _Conn()

    async def fake_reads(_conn: object, _settings: object) -> DoctorReads:
        return expected

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    monkeypatch.setattr("taskq.doctor.fetchers._collect_reads", fake_reads)

    provider = _Provider() if use_provider else None

    same_endpoint_pooler = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@pooler-host:6432/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler-host:6432/taskq",
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_POOLER_PREPARED_STATEMENTS": "false",
        }
    )
    assert await collect(same_endpoint_pooler, pg_provider=provider) is expected

    split_direct = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct-host:5432/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler-host:6432/taskq",
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_POOLER_PREPARED_STATEMENTS": "false",
        }
    )
    assert await collect(split_direct, pg_provider=provider) is expected

    assert len(calls) == 2
    assert "pooler-host:6432" in calls[0]["target"]
    assert calls[0]["statement_cache_size"] == 0
    assert calls[0]["max_cached_statement_lifetime"] == 0
    assert calls[0]["max_cacheable_statement_size"] == DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE

    assert "direct-host:5432" in calls[1]["target"]
    assert calls[1]["statement_cache_size"] == DEFAULT_STATEMENT_CACHE_SIZE
    assert calls[1]["max_cached_statement_lifetime"] == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME
    assert calls[1]["max_cacheable_statement_size"] == DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE


@pytest.mark.parametrize(
    ("pg_is_pooled", "has_separate_direct_dsn", "prefer_sql"),
    [(True, False, True), (True, True, False), (False, False, False)],
    ids=["behind-a-pooler", "split-direct-role", "direct-role"],
)
async def test_the_floor_probe_asks_the_server_only_when_the_role_reaches_a_pooler(
    pg_is_pooled: bool,
    has_separate_direct_dsn: bool,
    prefer_sql: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Doctor's floor check inherits the deployment's pooler declaration.

    A pooler answers the startup handshake, so its ``server_version`` is not
    evidence about the server behind it: the probe must ask the server (one
    round trip) exactly when the operator declared the role pooler-facing, and
    trust the free metadata answer otherwise.
    """
    from taskq.backend._pg_capabilities import PgCapabilities

    seen: dict[str, object] = {}

    async def recording_probe(
        conn: object,
        *,
        version_override: int | None = None,
        prefer_sql: bool = False,
    ) -> PgCapabilities:
        seen["prefer_sql"] = prefer_sql
        return PgCapabilities.from_server_version_num(180006)

    async def empty(*args: Any, **kwargs: Any) -> list[Any]:
        return []

    async def vanilla(conn: Any) -> StorageMode:
        return StorageMode.VANILLA

    async def engine(*args: Any, **kwargs: Any) -> PgEngineSnapshot:
        return _snapshot()

    for name in (
        "list_actor_configs",
        "list_queues",
        "fetch_stranded_jobs",
        "list_worker_stall_tallies",
        "fetch_queue_imbalance",
        "fetch_wait_distribution",
        "fetch_overprovisioning",
        "fetch_drain_estimates",
        "fetch_cron_ledger",
    ):
        monkeypatch.setattr(f"taskq.doctor.fetchers.{name}", empty)

    async def empty_statuses(*args: Any, **kwargs: Any) -> dict[str, object]:
        return {}

    monkeypatch.setattr("taskq.doctor.fetchers.queue_retirement_statuses", empty_statuses)
    monkeypatch.setattr("taskq.doctor.fetchers.probe_pg_capabilities", recording_probe)
    monkeypatch.setattr("taskq.doctor.fetchers.detect_storage_mode", vanilla)
    monkeypatch.setattr("taskq.doctor.fetchers._read_pg_engine", engine)

    settings = cast(
        "TaskQSettings",
        SimpleNamespace(
            schema_name="taskq",
            admin_worker_liveness_seconds=30,
            pg_is_pooled=pg_is_pooled,
            has_separate_direct_dsn=has_separate_direct_dsn,
        ),
    )
    await _collect_reads(cast("asyncpg.Connection", object()), settings)

    assert seen["prefer_sql"] is prefer_sql


async def test_a_connect_timeout_names_the_connect_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A handshake that consumes its bound must not reach the CLI as a bare
    ``TimeoutError`` whose type name is the operator's only diagnosis.
    """

    async def timed_out_connect(dsn: str, **kwargs: object) -> None:
        raise TimeoutError

    monkeypatch.setattr("taskq.doctor.fetchers.asyncpg.connect", timed_out_connect)

    with pytest.raises(TimeoutError) as failure:
        await collect(_one_shot_settings())

    message = str(failure.value)
    assert "connect" in message
    assert "10s" in message


# ── The live tier: the real server, privileged and restricted ─────────


@pytest.mark.integration
async def test_io_method_remedy_names_the_restart_the_guc_requires(
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """``io_method`` is a postmaster-start setting, not a reloadable one."""
    context = await clean_pg_conn.fetchval(
        "SELECT context FROM pg_settings WHERE name = 'io_method'"
    )
    assert context == "postmaster"

    finding = _matches(_lines(_snapshot(io_method="io_uring")), "io_method is")[0]
    assert "restart" in finding.lower()
    assert "SELECT pg_reload_conf()" not in finding


class _Payload(BaseModel):
    value: int


@actor(name="engine_doctor_actor", queue="default")
async def _engine_doctor_actor(payload: _Payload) -> None: ...


_REGISTRY: dict[str, ActorRef[Any, Any]] = {"engine_doctor_actor": _engine_doctor_actor}
_REGISTRY_PATH = "tests.test_doctor_pg_engine:_REGISTRY"


@pytest.fixture
async def pinned_session(pg_dsn: str, module_pg_schema: ModulePgSchema) -> AsyncIterator[object]:
    """One extra session holding an open transaction, i.e. a real
    ``backend_xmin`` pin for the horizon read to find."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("BEGIN")
        await conn.fetchval("SELECT 1")
        yield conn
    finally:
        await conn.execute("ROLLBACK")
        await conn.close()


@pytest.mark.integration
async def test_the_live_snapshot_reports_the_servers_own_answers(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    pinned_session: object,
) -> None:
    """The privileged arm: every field of the snapshot must be the server's
    own answer, including the horizon the pinned session holds."""
    schema = module_pg_schema.schema_name
    snapshot = await _read_pg_engine(
        clean_pg_conn,
        capabilities=await probe_pg_capabilities(clean_pg_conn),
        schema=schema,
        storage_mode=StorageMode.VANILLA,
    )

    served = await clean_pg_conn.fetchrow(
        "SELECT current_user AS role,"
        " current_setting('server_version_num')::int AS version_num,"
        " current_setting('io_method', true) AS io_method,"
        " current_setting('jit') AS jit,"
        " current_setting('transaction_timeout')::bigint AS transaction_timeout_ms,"
        " current_setting('autovacuum_freeze_max_age')::bigint AS freeze_max"
    )
    assert served is not None
    assert snapshot.role == served["role"]
    assert snapshot.schema == schema
    assert snapshot.server_version_num == served["version_num"]
    major, rest = divmod(int(served["version_num"]), 10000)
    assert snapshot.version_text == f"{major}.{rest}"
    assert snapshot.io_method == served["io_method"]
    assert snapshot.jit_enabled == (served["jit"] == "on")
    assert snapshot.transaction_timeout_ms == served["transaction_timeout_ms"]
    assert snapshot.autovacuum_freeze_max_age == served["freeze_max"]

    # The horizon: a superuser sees the pinned session's snapshot.
    assert snapshot.stats_visible is True
    assert snapshot.other_sessions >= 1
    assert snapshot.oldest_xmin_age is not None
    assert snapshot.oldest_xmin_age >= 0
    assert snapshot.datfrozenxid_age > 0

    # Both hot tables are reported, off the schema's own relations.
    assert [table.relname for table in snapshot.tables] == ["jobs", "job_events"]
    for table in snapshot.tables:
        assert table.hypertable is False

    # The rendered family is the same information.
    lines = pg_engine_findings(snapshot)
    assert any(line.startswith("database engine: PostgreSQL ") for line in lines)
    assert any(line.startswith("jobs: hot-table health") for line in lines)


@pytest.mark.integration
@pytest.mark.parametrize("with_pinned_session", [True, False])
async def test_the_live_snapshot_reads_honestly_for_a_restricted_role(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    with_pinned_session: bool,
) -> None:
    """The restricted arm: a role with no ``pg_monitor`` and no
    ``pg_read_all_stats``.

    Two measured cases, both of which must read honestly:

    * with a session holding an open transaction, PostgreSQL 18.6 DOES report
      that session's ``backend_xmin`` to a plain role (the withheld columns
      are ``state``, ``query`` and ``backend_xid``), so the pin must be
      REPORTED rather than swallowed by a privilege assumption;
    * with no session pinning anything, the read cannot tell "nothing is
      pinned" from "this server withholds other sessions' statistics" — the
      line must say which ambiguity it is in and report the database-level
      fallback, never a bare healthy horizon.

    In both cases every catalog read must succeed: the report is the surface
    an operator uses mid-incident, on managed clouds where nobody has a
    superuser.
    """
    schema = module_pg_schema.schema_name
    admin = await asyncpg.connect(pg_dsn)
    # PostgreSQL roles are cluster-global while module_pg_schema.schema_name is
    # fixed across per-module databases; randomize the role name so concurrent
    # xdist workers never collide on DROP ROLE.
    role = f"doctor_ro_{new_base62(8).lower()}"
    pinner: asyncpg.Connection | None = None
    try:
        if with_pinned_session:
            # A real second session holding an open transaction, i.e. a real
            # ``backend_xmin`` pin for the horizon read to find.
            pinner = await asyncpg.connect(pg_dsn)
            await pinner.execute("BEGIN")
            await pinner.fetchval("SELECT 1")
        await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        await admin.execute(f"CREATE ROLE \"{role}\" LOGIN PASSWORD 'doctor'")
        await admin.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"')
        await admin.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"')
        restricted_dsn = _dsn_for(pg_dsn, role, "doctor")
        conn = await asyncpg.connect(restricted_dsn)
        try:
            snapshot = await _read_pg_engine(
                conn,
                capabilities=await probe_pg_capabilities(conn),
                schema=schema,
                storage_mode=StorageMode.VANILLA,
            )
        finally:
            await conn.close()
    finally:
        if pinner is not None:
            await pinner.execute("ROLLBACK")
            await pinner.close()
        await _drop_role(admin, schema, role)
        await admin.close()

    assert snapshot.role == role
    assert snapshot.stats_visible is False
    assert snapshot.datfrozenxid_age > 0
    # The per-table catalogs stay readable for a plain role.
    assert [table.relname for table in snapshot.tables] == ["jobs", "job_events"]

    horizon = [line for line in pg_engine_findings(snapshot) if "mvcc horizon:" in line]
    assert len(horizon) == 1, horizon
    if with_pinned_session:
        assert snapshot.oldest_xmin_age is not None
        assert "oldest pinned snapshot" in horizon[0]
        assert "not permitted" not in horizon[0]
    else:
        assert "no other session's backend_xmin is visible" in horizon[0]
        assert "not permitted for the current role" in horizon[0]
        assert f"age(datfrozenxid) = {snapshot.datfrozenxid_age}" in horizon[0]


@pytest.mark.integration
async def test_the_whole_report_renders_under_a_restricted_role(
    monkeypatch: pytest.MonkeyPatch,
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """End to end, as the operator on a managed cloud would run it: the
    command exits 0 and prints the engine family. Any catalog read that
    raised under the restricted role would surface as ``doctor failed`` here
    instead, and the horizon line states which reading it is in."""
    schema = module_pg_schema.schema_name
    admin = await asyncpg.connect(pg_dsn)
    role = f"doctor_report_ro_{new_base62(8).lower()}"
    try:
        await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        await admin.execute(f"CREATE ROLE \"{role}\" LOGIN PASSWORD 'doctor'")
        await admin.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"')
        await admin.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"')
        restricted_dsn = _dsn_for(pg_dsn, role, "doctor")
        exit_code, output = await _run_doctor(monkeypatch, restricted_dsn, schema)
    finally:
        await _drop_role(admin, schema, role)
        await admin.close()

    assert exit_code == 0, output
    assert "doctor failed" not in output
    assert "findings (" in output
    assert "database engine: PostgreSQL " in output
    assert "mvcc horizon: " in output


def _dsn_for(dsn: str, user: str, password: str) -> str:
    """The same cluster/database as *dsn*, authenticating as *user*."""
    parts = urlsplit(dsn)
    return urlunsplit(
        (parts.scheme, f"{user}:{password}@{parts.hostname}:{parts.port}", parts.path, "", "")
    )


async def _drop_role(admin: asyncpg.Connection, schema: str, role: str) -> None:
    """Remove the scratch login role, its grants first (a role that still
    holds privileges cannot be dropped).

    Both statements are scoped to this module's throwaway schema and the
    role name derived from it - nothing outside the test's own namespace is
    touched.
    """
    await admin.execute(f'REVOKE ALL ON ALL TABLES IN SCHEMA "{schema}" FROM "{role}"')
    await admin.execute(f'REVOKE ALL ON SCHEMA "{schema}" FROM "{role}"')
    await admin.execute(f'DROP ROLE IF EXISTS "{role}"')


async def _run_doctor(monkeypatch: pytest.MonkeyPatch, pg_dsn: str, schema: str) -> tuple[int, str]:
    """Run the real CLI against *schema* as *pg_dsn*'s role."""
    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    result = await asyncio.to_thread(runner.invoke, app, ["doctor", "--actors", _REGISTRY_PATH])
    if result.exit_code != 0:
        detail = repr(result.exception) if result.exception else "(no exception)"
        return result.exit_code, f"{result.output}\n[{detail}]"
    return result.exit_code, plain_cli_output(result.output)
