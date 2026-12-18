# ruff: noqa: S608  # Why: schema is a fixed test identifier, not user input; every value is $-bound.
"""Optional TimescaleDB hypertable support: opt-in, conversion, retention
policies, and differential agreement with vanilla Postgres.

Tiers, matching the suite's conventions:

* The flag-off zero-SQL gate is pure (no Docker, no server): one stub
  connection proves that ``TASKQ_TIMESCALEDB_HYPERTABLES=false`` setup
  issues ZERO statements.
* The loud-refusal leg runs against the shared vanilla Postgres container
  (the ``pg_dsn`` fixture): opting in where the extension does not exist
  must raise :class:`TimescaleDBUnavailableError` naming the setting,
  never silently degrade.
* The conversion, retention-policy, and differential legs run against a
  ``timescaledb`` container. The image is
  ``TASKQ_TEST_TIMESCALEDB_IMAGE`` when set, else the newest tagged
  release matching the suite's Postgres 18 pin
  (``timescale/timescaledb:2.32.1-pg18``). Every container fixture calls
  :func:`skip_test_without_docker` first, so a Docker-less machine sees
  skips with reasons, never errors.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import structlog.testing
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq import timescale as timescale_mod
from taskq._ids import new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend._pg_capabilities import probe_pg_capabilities
from taskq.cli import app
from taskq.doctor.fetchers import (
    _read_hot_tables,  # pyright: ignore[reportPrivateUsage]  # Why: this is the production aggregate the live hypertable must answer, not a restated query.
    _read_pg_engine,  # pyright: ignore[reportPrivateUsage]  # Why: the live engine snapshot is the surface under test; a re-implementation would pin a copy.
)
from taskq.doctor.pg_engine import pg_engine_findings
from taskq.insights import (
    _build_failure_summary_sql,  # pyright: ignore[reportPrivateUsage]  # Why: the hypertable parity check must execute the production failure read, not a restated query.
)
from taskq.migrate import apply_pending, discover, list_invalid_indexes, render
from taskq.settings import WorkerSettings
from taskq.testing._shared_containers import (
    creator_labels,
    image_volume_paths,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.assertions import plain_cli_output
from taskq.timescale import (
    HypertableReport,
    StorageMode,
    TimescaleDBUnavailableError,
    disable_hypertables,
    enable_hypertables,
)
from taskq.worker.leader import archive_expiry_sweep, prune_terminal_jobs
from tests._pg_locks import wait_for_lock_waiter

pytestmark = [pytest.mark.integration, pytest.mark.timescale]

#: Chunk interval the short test retentions clamp to (retention/4 clamped
#: to a 1-day floor): every test leg below asserts against it.
_TEST_CHUNK_INTERVAL = timedelta(days=1)
_TEST_ARCHIVE_RETENTION = timedelta(days=2)
_TEST_EVENT_RETENTION = timedelta(days=1)

_TIMESCALE_IMAGE_DEFAULT = "timescale/timescaledb:2.32.1-pg18"
_AGED = datetime.now(UTC) - timedelta(days=31)


# ── The flag-off gate: pure, no server ───────────────────────────────────


class _RefusingConn:
    """A connection stub that fails the test if any statement reaches it."""

    def __getattr__(self, name: str) -> Any:
        def _no_sql(*args: object, **kwargs: object) -> None:
            raise AssertionError(
                f"conn.{name} was called with {args!r}: the flag-off setup "
                "path must issue ZERO statements against the server"
            )

        return _no_sql


async def test_flag_off_setup_issues_zero_statements() -> None:
    """``TASKQ_TIMESCALEDB_HYPERTABLES=false`` (the default) is a pure gate.

    A vanilla deployment's setup must not probe extensions, query
    catalogs, or run any DDL: the flag-off path is proven here by passing
    a connection that raises on first use.
    """
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
            "TASKQ_TIMESCALEDB_HYPERTABLES": "false",
        }
    )
    report = await enable_hypertables(
        _RefusingConn(),  # pyright: ignore[reportArgumentType]  # Why: the contract under test is that this value is never used.
        schema="taskq",
        settings=settings,
    )
    assert report == HypertableReport(converted=(), retention_policies=())


# ── Loud refusal on a vanilla server ─────────────────────────────────────


async def _migrate(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)


async def test_opt_in_on_vanilla_postgres_fails_loudly(pg_dsn: str) -> None:
    """Flag on, extension absent: a precise refusal, never a silent degrade.

    The error must name the setting that asked for the feature and what
    the server is missing, so an operator on a plain Postgres (or an
    Azure Flexible Server without the extension allow-listed) can act on
    the message alone.
    """
    schema = "ts_loud_vanilla"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _migrate(conn, schema)
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_TIMESCALEDB_HYPERTABLES": "true",
            }
        )
        with pytest.raises(TimescaleDBUnavailableError, match="TASKQ_TIMESCALEDB_HYPERTABLES"):
            await enable_hypertables(conn, schema=schema, settings=settings)
        # The refusal converts nothing: the schema stays vanilla and
        # usable (migrations applied, tables intact).
        tables = await conn.fetch(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = $1 ORDER BY table_name",
            schema,
        )
        assert {"jobs", "jobs_archive", "job_events"} <= {r["table_name"] for r in tables}
        pkey = await conn.fetchval(
            "SELECT count(*) FROM pg_constraint con "
            "JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname = 'jobs_archive' AND con.contype = 'p'",
            schema,
        )
        assert pkey == 1, "the vanilla archive must keep its primary key"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── Timescale container fixtures ─────────────────────────────────────────

_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT


@pytest.fixture(scope="module")
def timescale_container() -> Iterator[Any]:
    """One timescaledb container per module; skips without Docker.

    The image is ``TASKQ_TEST_TIMESCALEDB_IMAGE`` when set (CI and local
    environments can point at their own tag), else the newest tagged
    release matching the suite's Postgres 18 pin. Labeled with the
    ownership labels so a crashed run's leftover is sweepable.
    """
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


def test_timescale_data_directory_is_tmpfs_not_an_anonymous_volume(
    timescale_container: Any,
) -> None:
    """The Timescale image declares a different data path from pre-18 PG;
    inspect the running fixture so a missing or misplaced tmpfs cannot pass as
    an ordinary successful Timescale test while leaking a Docker volume."""
    attrs = timescale_container.get_wrapped_container().attrs
    assert attrs["Mounts"] == []
    declared = set(image_volume_paths(_TIMESCALE_IMAGE))
    assert declared
    host_config = attrs["HostConfig"]
    assert set(host_config["Tmpfs"]) == declared
    assert not host_config.get("Binds")


@pytest.fixture(scope="module")
def timescale_dsn(timescale_container: Any) -> str:
    """The module container's DSN in asyncpg form."""
    return timescale_container.get_connection_url().replace(
        "postgresql+psycopg2://", "postgresql://"
    )


@pytest.fixture
def ts_schema() -> str:
    """A unique schema name per test (the test body creates and drops it)."""
    return "ts_" + new_uuid().hex[:12]


@pytest.fixture
async def ts_conn(
    timescale_dsn: str,
    ts_schema: str,
) -> AsyncIterator[asyncpg.Connection]:
    """A connection to a freshly migrated and converted schema.

    Retentions are short so the retention-policy legs can run in test
    time: the archive family at 2 days, events at 1 day, chunk interval
    clamped to its 1-day floor.
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        settings = _ts_settings(timescale_dsn, ts_schema)
        report = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        # add_retention_policy's default next_start is ~now, so a policy's
        # first background run can land at any moment - including between a
        # test's seeds and its pre-policy assertions, which would make
        # "chunks before the policy runs" a race (seen on CI: the aged
        # event chunk already dropped before the explicit force). Defer
        # every policy to the far future here; the legs that need a real
        # policy run pull next_start back to now themselves
        # (_force_policies_now), so what they assert stays the policy's
        # own run, triggered on the test's clock, not the scheduler's.
        await _schedule_policies(
            conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
        )
        yield conn
    finally:
        # Schema names are per-test unique and the module container is
        # removed at teardown, so a drop here would only shorten a
        # container lifetime that is already bounded.
        await conn.close()


def _ts_settings(dsn: str, schema: str) -> WorkerSettings:
    """Worker settings for the timescale legs: flag on, short retentions."""
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_TIMESCALEDB_HYPERTABLES": "true",
            "TASKQ_ARCHIVE_RETENTION_PERIOD": f"{int(_TEST_ARCHIVE_RETENTION.total_seconds())}s",
            "TASKQ_EVENT_RETENTION_PERIOD": f"{int(_TEST_EVENT_RETENTION.total_seconds())}s",
        }
    )


async def test_doctor_hot_table_health_aggregates_the_live_chunks(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """The production read replaces the parent's zeroes with real chunk stats."""
    await _seed_parent_with_event(ts_conn, ts_schema, occurred_at=datetime.now(UTC))
    await ts_conn.execute(f'ANALYZE "{ts_schema}".job_events')

    tables, error = await _read_hot_tables(
        ts_conn, schema=ts_schema, storage_mode=StorageMode.TIMESCALE_TSL
    )

    assert error is None
    by_name = {table.relname: table for table in tables}
    assert by_name["jobs"].hypertable is False
    events = by_name["job_events"]
    assert events.hypertable is True
    assert events.live_tuples >= 1


def _dsn_for(dsn: str, user: str, password: str) -> str:
    """The same cluster/database as *dsn*, authenticating as *user*."""
    parts = urlsplit(dsn)
    return urlunsplit(
        (parts.scheme, f"{user}:{password}@{parts.hostname}:{parts.port}", parts.path, "", "")
    )


class _DoctorPayload(BaseModel):
    value: int


@actor(name="ts_doctor_actor", queue="default")
async def _ts_doctor_actor(payload: _DoctorPayload) -> None: ...


_REGISTRY: dict[str, ActorRef[Any, Any]] = {"ts_doctor_actor": _ts_doctor_actor}
_REGISTRY_PATH = "tests.test_timescaledb_hypertables:_REGISTRY"
runner = CliRunner()


async def _run_doctor(monkeypatch: pytest.MonkeyPatch, dsn: str, schema: str) -> tuple[int, str]:
    """Run the real command as the role carried by *dsn*."""
    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "true")
    result = await asyncio.to_thread(runner.invoke, app, ["doctor", "--actors", _REGISTRY_PATH])
    if result.exit_code != 0:
        detail = repr(result.exception) if result.exception else "(no exception)"
        return result.exit_code, f"{result.output}\n[{detail}]"
    return result.exit_code, plain_cli_output(result.output)


async def test_doctor_engine_reads_the_chunk_aggregate_and_degrades_when_denied(
    monkeypatch: pytest.MonkeyPatch, timescale_dsn: str, ts_schema: str
) -> None:
    """The engine family on a converted deployment, as a superuser and as the
    restricted role a managed cloud hands out.

    Two claims the stubbed arms cannot make: the chunk aggregate really
    answers from ``timescaledb_information`` with the hypertable's own
    numbers (``job_events.hypertable`` true, non-zero live tuples), and a
    role without SELECT on ``timescaledb_information.chunks`` still gets a
    report - the parent relations' rows plus the named cause - instead of the
    whole doctor read failing mid-incident.
    """
    admin = await asyncpg.connect(timescale_dsn)
    restricted_role = f"ts_doctor_ro_{ts_schema}"[:60]
    try:
        await _migrate(admin, ts_schema)
        await enable_hypertables(
            admin, schema=ts_schema, settings=_ts_settings(timescale_dsn, ts_schema)
        )
        await _seed_parent_with_event(admin, schema=ts_schema, occurred_at=datetime.now(UTC))
        await admin.execute(f'ANALYZE "{ts_schema}".job_events')

        privileged = await _read_pg_engine(
            admin,
            capabilities=await probe_pg_capabilities(admin),
            schema=ts_schema,
            storage_mode=StorageMode.TIMESCALE_TSL,
        )
        exit_code, output = await _run_doctor(monkeypatch, timescale_dsn, ts_schema)
        assert exit_code == 0, output
        assert "job_events: hot-table health aggregated across its chunks" in output
        assert privileged.chunk_stats_error is None
        events = next(t for t in privileged.tables if t.relname == "job_events")
        assert events.hypertable is True
        assert events.live_tuples >= 1
        assert not [line for line in pg_engine_findings(privileged) if "chunk aggregate" in line]

        # The privilege shape the ticket names: every catalog readable except
        # the chunk view. PUBLIC's own grant is what a restricted role
        # normally inherits, so revoking it is how the denial is produced.
        await admin.execute(f'DROP ROLE IF EXISTS "{restricted_role}"')
        await admin.execute(f"CREATE ROLE \"{restricted_role}\" LOGIN PASSWORD 'doctor'")
        await admin.execute(f'GRANT USAGE ON SCHEMA "{ts_schema}" TO "{restricted_role}"')
        await admin.execute(
            f'GRANT SELECT ON ALL TABLES IN SCHEMA "{ts_schema}" TO "{restricted_role}"'
        )
        await admin.execute("REVOKE SELECT ON timescaledb_information.chunks FROM PUBLIC")
        try:
            restricted = await asyncpg.connect(_dsn_for(timescale_dsn, restricted_role, "doctor"))
            try:
                degraded = await _read_pg_engine(
                    restricted,
                    capabilities=await probe_pg_capabilities(restricted),
                    schema=ts_schema,
                    storage_mode=StorageMode.TIMESCALE_TSL,
                )
                exit_code, output = await _run_doctor(
                    monkeypatch,
                    _dsn_for(timescale_dsn, restricted_role, "doctor"),
                    ts_schema,
                )
                assert exit_code == 0, output
                assert "doctor failed" not in output
                assert "TimescaleDB chunk aggregate could not be read" in output
                assert "InsufficientPrivilegeError" in output
            finally:
                await restricted.close()
        finally:
            await admin.execute("GRANT SELECT ON timescaledb_information.chunks TO PUBLIC")
    finally:
        await admin.execute(
            f'REVOKE ALL ON ALL TABLES IN SCHEMA "{ts_schema}" FROM "{restricted_role}"'
        )
        await admin.execute(f'REVOKE ALL ON SCHEMA "{ts_schema}" FROM "{restricted_role}"')
        await admin.execute(f'DROP ROLE IF EXISTS "{restricted_role}"')
        await admin.close()

    assert degraded.role == restricted_role
    assert degraded.chunk_stats_error is not None
    assert degraded.chunk_stats_error.startswith("InsufficientPrivilegeError: "), (
        degraded.chunk_stats_error
    )
    assert "chunks" in degraded.chunk_stats_error
    # The parent relation's zeros are kept, and the report says why they are
    # not the table's real churn rather than presenting them as health.
    degraded_events = next(t for t in degraded.tables if t.relname == "job_events")
    assert degraded_events.hypertable is False
    assert degraded_events.live_tuples == 0
    caveat = [line for line in pg_engine_findings(degraded) if "chunk aggregate" in line]
    assert len(caveat) == 1, caveat
    assert "InsufficientPrivilegeError" in caveat[0]


# ── The PG 18 storage migrations on a converted, compressed deployment ────


def _shipped_migration(version: str) -> str:
    """One bundled migration's SQL template, through the runner's own
    discovery (so the file the test re-applies is the file a deploy applies)."""
    for migration in discover():
        if migration.version == version:
            return migration.sql_template
    raise AssertionError(f"the suite's migrations no longer ship {version}")


async def test_the_storage_and_toast_migrations_are_safe_on_a_compressed_deployment(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """An existing deployment upgrades INTO these migrations with chunks that
    are already converted and compressed - the shape the guards exist for.

    ``01.00.44_04`` (event reloptions), ``_06`` (archive reloptions) and
    ``_09`` (hypertable LZ4 TOAST) each touch a table TimescaleDB may have
    converted, and the archive tables carry a live compression policy. Re-run
    them against that deployment: every file must complete (applying its
    settings where propagation is supported, guarding where it is not), the
    archive chunks must really be compressed beforehand or the test proves
    nothing, and the settings must remain re-runnable afterwards.
    """
    now = datetime.now(UTC)
    archive_ids = [
        await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=now - timedelta(days=3)),
        await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=now - timedelta(days=2)),
    ]
    for job_id, started_at in zip(
        archive_ids, (now - timedelta(days=3), now - timedelta(days=2)), strict=True
    ):
        await ts_conn.execute(
            f"""INSERT INTO {ts_schema}.job_attempts_archive (
                job_id, attempt, started_at, finished_at, outcome, metadata)
            VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
            job_id,
            started_at,
            started_at + timedelta(minutes=4),
        )
    await _seed_parent_with_event(ts_conn, ts_schema, occurred_at=now)

    # Remove the settings the first migration apply installed. Without this
    # reset, a re-apply that silently did nothing would still see the old
    # values and the assertion below would be vacuous.
    reloptions = {
        "job_events": (
            "autovacuum_vacuum_insert_scale_factor",
            "autovacuum_vacuum_max_threshold",
            "vacuum_truncate",
        ),
        "jobs_archive": (
            "autovacuum_vacuum_insert_scale_factor",
            "autovacuum_vacuum_threshold",
            "autovacuum_vacuum_max_threshold",
            "vacuum_truncate",
        ),
        "job_attempts_archive": (
            "autovacuum_vacuum_insert_scale_factor",
            "autovacuum_vacuum_threshold",
            "autovacuum_vacuum_max_threshold",
            "vacuum_truncate",
        ),
    }
    lz4_columns = {
        "jobs_archive": ("payload", "result", "progress_state", "error_traceback", "metadata"),
        "job_attempts_archive": ("error_traceback", "error_message", "metadata"),
        "job_events": ("detail",),
    }
    for table, options in reloptions.items():
        await ts_conn.execute(f'ALTER TABLE "{ts_schema}".{table} RESET ({", ".join(options)})')
        for column in lz4_columns[table]:
            await ts_conn.execute(
                f'ALTER TABLE "{ts_schema}".{table} ALTER COLUMN {column} SET COMPRESSION pglz'
            )

    # The production deploy keeps job_events in rowstore, but the migration
    # contract also covers an operator's already-compressed event chunks.
    # Enable that shape explicitly, then run the policy's own compression body
    # on all three hypertables rather than waiting out a background schedule.
    await ts_conn.execute(
        f'ALTER TABLE "{ts_schema}".job_events SET (timescaledb.enable_columnstore = true)'
    )
    for table in reloptions:
        await ts_conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => true) "
            f"FROM show_chunks('\"{ts_schema}\".{table}') c"
        )
    for table in reloptions:
        compressed = await ts_conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = $2 AND is_compressed",
            ts_schema,
            table,
        )
        assert compressed >= 1, f"no {table} chunk was compressed, so its guard arm is untested"

    notices: list[str] = []

    def _on_log(_conn: asyncpg.Connection, message: Any) -> None:
        notices.append(str(message))

    ts_conn.add_log_listener(_on_log)
    try:
        for version in ("01.00.44_04", "01.00.44_06", "01.00.44_09"):
            sql = render(_shipped_migration(version), ts_schema)
            # Twice: the first run on the compressed shape, the second proving
            # the guarded files stay idempotent on the deployment that accepted
            # them.
            await ts_conn.execute(sql)
            await ts_conn.execute(sql)
    finally:
        ts_conn.remove_log_listener(_on_log)

    async def _parent_and_chunks(table: str, projection: str) -> list[asyncpg.Record]:
        return await ts_conn.fetch(
            f"SELECT {projection} FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.oid = $1::regclass OR c.oid IN ("
            "SELECT chunk.oid FROM timescaledb_information.chunks info "
            "JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema "
            "JOIN pg_class chunk ON chunk.relnamespace = chunk_ns.oid "
            "AND chunk.relname = info.chunk_name "
            "WHERE info.hypertable_schema = $2 AND info.hypertable_name = $3)",
            f'"{ts_schema}".{table}',
            ts_schema,
            table,
        )

    # Each file has exactly two documented outcomes: it applied its settings
    # to parent AND chunks, or it named the skipped table/column in its own
    # NOTICE. A silent skip cannot hide behind values left by the first apply.
    async def _assert_reloptions(table: str, expected: set[str], marker: str) -> None:
        rows = await _parent_and_chunks(table, "c.relname, c.reloptions")
        assert len(rows) >= 2, f"{table} has no chunk to prove propagation onto"
        applied = all(expected <= set(row["reloptions"] or ()) for row in rows)
        stated = any(marker in notice for notice in notices)
        assert applied or stated, (
            f"{table} neither carries {sorted(expected)} on parent and chunks nor a server "
            f"notice saying it was refused (notices seen: {notices!r})"
        )

    await _assert_reloptions(
        "job_events",
        {
            "autovacuum_vacuum_insert_scale_factor=0.05",
            "autovacuum_vacuum_max_threshold=500000",
            "vacuum_truncate=false",
        },
        "01.00.44_04",
    )
    for table in ("jobs_archive", "job_attempts_archive"):
        await _assert_reloptions(
            table,
            {
                "autovacuum_vacuum_insert_scale_factor=0.05",
                "autovacuum_vacuum_threshold=500",
                "autovacuum_vacuum_max_threshold=200000",
                "vacuum_truncate=false",
            },
            f"01.00.44_06: {table}",
        )

    lz4_available = await ts_conn.fetchval(
        "SELECT 'lz4' = ANY(enumvals) FROM pg_catalog.pg_settings "
        "WHERE name = 'default_toast_compression'"
    )
    unavailable_stated = any("01.00.44_09: lz4 is not available" in notice for notice in notices)
    if not lz4_available:
        assert unavailable_stated, "an unavailable LZ4 build must say why every column was skipped"
    for table, columns in lz4_columns.items():
        for column in columns:
            rows = await ts_conn.fetch(
                "SELECT c.relname, a.attname, a.attcompression "
                "FROM pg_attribute a "
                "JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE a.attnum > 0 AND NOT a.attisdropped AND a.attname = $4 AND ("
                "c.oid = $1::regclass OR c.oid IN ("
                "SELECT chunk.oid FROM timescaledb_information.chunks info "
                "JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema "
                "JOIN pg_class chunk ON chunk.relnamespace = chunk_ns.oid "
                "AND chunk.relname = info.chunk_name "
                "WHERE info.hypertable_schema = $2 AND info.hypertable_name = $3))",
                f'"{ts_schema}".{table}',
                ts_schema,
                table,
                column,
            )
            assert len(rows) >= 2, f"{table}.{column} has no chunk compression row to assert"
            applied = all(row["attcompression"] == b"l" for row in rows)
            stated = (not lz4_available and unavailable_stated) or any(
                f"01.00.44_09: {table}.{column} left on its current compression method" in notice
                for notice in notices
            )
            assert applied or stated, (
                f"{table}.{column} is not LZ4 on parent and chunks and the migration gave no "
                f"NOTICE for it (notices seen: {notices!r})"
            )


# ── Conversion shape ──────────────────────────────────────────────────────


async def test_conversion_shape_and_retention_policies(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """Opt-in converts the three retention tables and registers the policies.

    Observable in the catalogs, not in any TaskQ private state: each table
    is a hypertable on its documented time column with the clamped chunk
    interval; uniqueness is widened to include the partition column (the
    hypertable rule); the ``jobs`` foreign key on job_events survives;
    the archive-attempts foreign key is gone (nothing may reference a
    hypertable) and is replaced by retention policies derived from the
    same archive retention setting.
    """
    ht = await ts_conn.fetch(
        "SELECT h.table_name, d.column_name, d.interval_length "
        "FROM _timescaledb_catalog.hypertable h "
        "JOIN _timescaledb_catalog.dimension d ON d.hypertable_id = h.id "
        "WHERE h.schema_name = $1 ORDER BY h.table_name",
        ts_schema,
    )
    got = {r["table_name"]: (r["column_name"], r["interval_length"]) for r in ht}
    assert got == {
        "job_events": ("occurred_at", _TEST_CHUNK_INTERVAL.total_seconds() * 1_000_000),
        "jobs_archive": ("finished_at", _TEST_CHUNK_INTERVAL.total_seconds() * 1_000_000),
        "job_attempts_archive": ("started_at", _TEST_CHUNK_INTERVAL.total_seconds() * 1_000_000),
    }, got

    cons = await ts_conn.fetch(
        "SELECT c.relname AS tbl, con.conname, con.contype "
        "FROM pg_constraint con "
        "JOIN pg_class c ON c.oid = con.conrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = ANY($2) "
        "AND con.contype IN ('p', 'u', 'f')",
        ts_schema,
        ["job_events", "jobs_archive", "job_attempts_archive"],
    )
    by_table: dict[str, set[bytes]] = {}
    for r in cons:
        by_table.setdefault(r["tbl"], set()).add(r["contype"])
    # Uniqueness widened to include the partition column; no bare pk survives.
    names = {(r["tbl"], r["conname"]) for r in cons}
    assert ("job_events", "job_events_id_occurred_at_uniq") in names
    assert ("jobs_archive", "jobs_archive_id_finished_at_uniq") in names
    assert ("job_attempts_archive", "job_attempts_archive_job_attempt_started_at_uniq") in names
    assert all("p" not in types for types in by_table.values()), by_table
    # job_events keeps its FK to jobs (hypertable-to-regular is supported,
    # and ON DELETE CASCADE must keep reaching events).
    assert ("job_events", "job_events_job_id_fkey") in names
    # No table may reference the hypertable archive: the attempts FK drops.
    assert ("job_attempts_archive", "job_attempts_archive_job_id_fkey") not in names

    policies = await ts_conn.fetch(
        "SELECT hypertable_name, proc_name, config "
        "FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
        ts_schema,
    )
    by_hypertable = {r["hypertable_name"]: r for r in policies}
    assert set(by_hypertable) == {"job_events", "jobs_archive", "job_attempts_archive"}
    assert all(r["proc_name"] == "policy_retention" for r in policies)
    drop_after = {name: r["config"] for name, r in by_hypertable.items()}
    assert '"drop_after": "2 days"' in drop_after["jobs_archive"]
    assert '"drop_after": "2 days"' in drop_after["job_attempts_archive"]
    assert '"drop_after": "1 day"' in drop_after["job_events"]


async def test_re_enable_converges(timescale_dsn: str, ts_schema: str) -> None:
    """A second conversion run changes nothing and duplicates no policy.

    ``taskq migrate up`` runs the conversion on every deploy; each run
    must converge (re-assert chunk intervals and policies from the
    current settings, skip already-hypertable tables) rather than
    accumulate.
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        settings = _ts_settings(timescale_dsn, ts_schema)
        first = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert len(first.converted) == 3
        second = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert second.converted == (), "an already-converted schema must not re-convert its tables"
        n_policies = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert n_policies == 3, "re-enabling must not duplicate retention policies"
        # The schema stays fully operational after the re-run.
        n_ht = await conn.fetchval(
            "SELECT count(*) FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            ts_schema,
        )
        assert n_ht == 3
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


# ── Retention policies really drop chunks ─────────────────────────────────


async def _schedule_policies(
    conn: asyncpg.Connection, schema: str, *, next_start: datetime, proc_name: str = "policy%"
) -> None:
    """Move every policy job's next run to *next_start*.

    The policies run in TimescaleDB's background workers; tests do not
    wait out a schedule interval, they move the job's next_start (the
    supported alter_job knob) and let the worker execute the registered
    policy itself, so the chunk drop under test is the real policy run.
    Defaults to ALL policy jobs — retention and the compression policy
    the deploy step arms on the archive tables: a ~now-scheduled
    compression run would age chunks into the columnstore mid-test and
    put the sweep legs on compressed chunks (the measured
    ``ConfigurationLimitExceededError`` surface), so the fixture defers
    the whole family and a leg that needs compression asserts it
    directly.
    """
    rows = await conn.fetch(
        "SELECT job_id FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name LIKE $2",
        schema,
        proc_name,
    )
    for r in rows:
        await conn.execute(
            "SELECT alter_job($1, next_start => $2::timestamptz)",
            r["job_id"],
            next_start,
        )


async def _force_policies_now(conn: asyncpg.Connection, schema: str) -> None:
    """Pull every RETENTION policy's next run to now.

    The compression policy stays deferred: these legs assert chunk
    DROPS, not compression, and a mid-test compress would change the
    sweep surface they pin.
    """
    await _schedule_policies(
        conn, schema, next_start=datetime.now(UTC), proc_name="policy_retention"
    )


async def _chunk_names(conn: asyncpg.Connection, schema: str, table: str) -> list[str]:
    """The hypertable's chunks, schema-qualified and name-ordered.

    Read from ``timescaledb_information.chunks``, not ``show_chunks``: the
    pollers below run while a background retention worker drops chunks, and
    ``show_chunks`` resolves each chunk id through the catalog separately,
    raising ``no chunk found with ID`` when the chunk it named is gone by
    the time it is looked up. The single view scan instead sees one MVCC
    snapshot throughout the concurrent drop.
    """
    rows = await conn.fetch(
        "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = $1 AND hypertable_name = $2 "
        "ORDER BY chunk_name",
        schema,
        table,
    )
    return [f"{row['chunk_schema']}.{row['chunk_name']}" for row in rows]


async def _seed_archive_row(conn: asyncpg.Connection, schema: str, *, finished_at: datetime) -> Any:
    jid = new_uuid()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {schema}.jobs_archive (
            id, actor, queue, payload, max_attempts, retry_kind, status,
            scheduled_at, schedule_to_close, finished_at, archived_at, expire_at
        ) VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4, $2, $5)""",
        jid,
        now,
        now + timedelta(hours=1),
        finished_at,
        now + timedelta(days=365),
    )
    return jid


async def _seed_parent_with_event(
    conn: asyncpg.Connection, schema: str, *, occurred_at: datetime
) -> None:
    """One terminal parent job and one event at the given age.

    job_events carries a FK to jobs, so an event needs its parent row;
    this is the production shape too (a terminal job keeps events under
    the cascade-only regime until the event retention sweeps them).
    """
    jid = new_uuid()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (id, actor, queue, payload, max_attempts,
            retry_kind, status, scheduled_at, schedule_to_close)
        VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3)""",
        jid,
        now,
        now + timedelta(hours=1),
    )
    await conn.execute(
        f"INSERT INTO {schema}.job_events (job_id, occurred_at, kind) "
        "VALUES ($1, $2, 'state_change')",
        jid,
        occurred_at,
    )


async def test_retention_policies_drop_old_chunks_keep_fresh_rows(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """The registered policies (not a test-callable shortcut) drop the aged
    chunks and preserve the fresh ones.

    Two archive rows three days apart (2-day retention, 1-day chunks): a
    real policy run must drop the old chunk outright, chunk storage, and
    the old row with it, while the fresh chunk survives. Same for
    job_events. This is the behavior that replaces the sweeps'
    long-window DELETEs on the hypertable mode.
    """
    now = datetime.now(UTC)
    old_id = await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=now - timedelta(days=3))
    fresh_id = await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=now)
    await _seed_parent_with_event(ts_conn, schema=ts_schema, occurred_at=now - timedelta(days=3))
    await _seed_parent_with_event(ts_conn, schema=ts_schema, occurred_at=now)

    assert len(await _chunk_names(ts_conn, ts_schema, "jobs_archive")) == 2
    assert len(await _chunk_names(ts_conn, ts_schema, "job_events")) == 2

    await _force_policies_now(ts_conn, ts_schema)
    archive_chunks: list[str] = []
    event_chunks: list[str] = []
    for _ in range(120):
        await asyncio.sleep(0.5)
        archive_chunks = await _chunk_names(ts_conn, ts_schema, "jobs_archive")
        event_chunks = await _chunk_names(ts_conn, ts_schema, "job_events")
        if len(archive_chunks) == 1 and len(event_chunks) == 1:
            break
    assert len(archive_chunks) == 1, "the aged archive chunk must be dropped by its policy"
    assert len(event_chunks) == 1, "the aged event chunk must be dropped by its policy"

    remaining_archive = await ts_conn.fetch(f"SELECT id FROM {ts_schema}.jobs_archive")
    assert {r["id"] for r in remaining_archive} == {fresh_id}, (
        "the policy must drop the aged row with its chunk and keep the fresh row"
    )
    remaining_events = await ts_conn.fetchval(f"SELECT count(*) FROM {ts_schema}.job_events")
    assert remaining_events == 1
    assert old_id not in {r["id"] for r in remaining_archive}


# ── The sweeps compose with the policies ─────────────────────────────────


async def test_event_sweep_still_deletes_inside_young_chunks(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """The row-level event TTL sweep keeps running on the hypertable.

    Chunk drops own the aged end of the timeline, but rows inside young
    chunks still age past the retention setting (retention < chunk
    interval is the ordinary case), and the sweep is what honors them.
    The reclaim-outbox carve-out must also survive the conversion: a
    lock_expired event younger than 100x retention stays for the
    watch_reclaims consumer while its ordinary sibling is deleted.
    """
    jid = new_uuid()
    now = datetime.now(UTC)
    await _seed_parent_job(ts_conn, ts_schema, jid)
    # Ordinary event, 30 minutes old: past the 20-minute retention below.
    await ts_conn.execute(
        f"INSERT INTO {ts_schema}.job_events (job_id, occurred_at, kind, detail) "
        "VALUES ($1, $2, 'state_change', '{}'::jsonb)",
        jid,
        now - timedelta(minutes=30),
    )
    # Outbox-slice event, same age: kept to 100x retention.
    await ts_conn.execute(
        f"INSERT INTO {ts_schema}.job_events (job_id, occurred_at, kind, detail) "
        "VALUES ($1, $2, 'state_change', '{\"reason\": \"lock_expired\"}'::jsonb)",
        jid,
        now - timedelta(minutes=30),
    )
    from taskq.backend._sweeps import sweep_expired_events

    deleted = await sweep_expired_events(
        ts_conn, schema=ts_schema, retention=timedelta(minutes=20), batch_size=100
    )
    assert deleted == 1, "the ordinary event is past retention and must be swept"
    rows = await ts_conn.fetch(f"SELECT detail FROM {ts_schema}.job_events")
    assert len(rows) == 1
    assert json.loads(rows[0]["detail"]).get("reason") == "lock_expired", (
        "the reclaim-outbox carve-out must survive the hypertable conversion"
    )


async def _seed_parent_job(conn: asyncpg.Connection, schema: str, jid: Any) -> None:
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (id, actor, queue, payload, max_attempts,
            retry_kind, status, scheduled_at, schedule_to_close)
        VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3)""",
        jid,
        now,
        now + timedelta(hours=1),
    )


async def test_archive_expiry_sweep_still_honors_expire_at(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """A row whose expire_at passes inside a still-present chunk is deleted
    by the sweep.

    Chunks drop on the NEWEST finished_at they contain, so a row can
    pass its own expire_at while its chunk is still alive; the expiry
    sweep is the only mechanism that honors expire_at exactly, and the
    hypertable mode keeps it running (compose, not skip). No runtime
    code branches on whether hypertables exist.
    """
    now = datetime.now(UTC)
    jid = await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=now)
    await ts_conn.execute(
        f"UPDATE {ts_schema}.jobs_archive SET expire_at = $2 WHERE id = $1",
        jid,
        now - timedelta(hours=1),
    )
    result = await archive_expiry_sweep(ts_conn, schema=ts_schema, batch_size=100)
    assert result.total_deleted == 1
    assert result.by_status == {"succeeded": 1}
    n = await ts_conn.fetchval(f"SELECT count(*) FROM {ts_schema}.jobs_archive WHERE id = $1", jid)
    assert n == 0


# ── Differential: prune agrees across vanilla and hypertable ──────────────


async def _prune_scenario(conn: asyncpg.Connection, schema: str) -> dict[str, Any]:
    """One shared behavior script, run identically on both legs.

    Plants the unguarded ghost state by hand (an archive row whose job is
    still live and aged) and runs the real prune: the outcome must be
    the fold in both modes. Returns the observable facts.
    """
    now = datetime.now(UTC)
    for _ in range(2):
        jid = new_uuid()
        await conn.execute(
            f"""INSERT INTO {schema}.jobs (id, actor, queue, payload, max_attempts,
                retry_kind, status, scheduled_at, schedule_to_close, finished_at)
            VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
                'succeeded', $2, $3, $4)""",
            jid,
            _AGED,
            _AGED + timedelta(hours=1),
            _AGED,
        )
        await conn.execute(
            f"""INSERT INTO {schema}.job_attempts (job_id, attempt, started_at,
                finished_at, outcome, metadata)
            VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
            jid,
            _AGED,
            _AGED + timedelta(minutes=4),
        )
    # The hand-planted ghost: archived once (an unguarded version), the job
    # retried and re-terminalized since (live, aged again).
    ghost = new_uuid()
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (id, actor, queue, payload, max_attempts,
            retry_kind, status, scheduled_at, schedule_to_close, finished_at)
        VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4)""",
        ghost,
        _AGED,
        _AGED + timedelta(hours=1),
        _AGED,
    )
    await conn.execute(
        f"""INSERT INTO {schema}.jobs_archive (id, actor, queue, payload, max_attempts,
            retry_kind, status, scheduled_at, schedule_to_close, finished_at,
            archived_at, expire_at)
        VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4, $5, $6)""",
        ghost,
        _AGED,
        _AGED + timedelta(hours=1),
        _AGED,
        now,
        now + timedelta(days=365),
    )
    result = await prune_terminal_jobs(
        conn,
        retention_per_status={"succeeded": timedelta(days=30)},
        archive_retention=timedelta(days=365),
        schema=schema,
        batch_size=100,
    )
    archive_ids = await conn.fetch(f"SELECT id FROM {schema}.jobs_archive")
    live_ids = await conn.fetch(f"SELECT id FROM {schema}.jobs WHERE status = 'succeeded'")
    attempts = await conn.fetchval(f"SELECT count(*) FROM {schema}.job_attempts_archive")
    return {
        "total_deleted": result.total_deleted,
        "archived_by_status": dict(result.by_status),
        "archive_rows": len(archive_ids),
        "ghost_archive_copies": sum(1 for r in archive_ids if r["id"] == ghost),
        "ghost_live_copies": sum(1 for r in live_ids if r["id"] == ghost),
        "archive_attempts": attempts,
        "live_terminal_rows": len(live_ids),
    }


async def test_prune_folds_ghosts_and_archives_identically_on_both_engines(
    timescale_dsn: str, pg_dsn: str
) -> None:
    """Differential: vanilla Postgres and the hypertable mode agree.

    The same behavior script (archive two aged terminal jobs with their
    attempts; meet a hand-planted unguarded ghost) runs against both
    engines and the observable outcomes must match exactly: same prune
    counts, exactly one archive row per job id (the ghost is FOLDED, the
    retried job's live row removed, no duplicate archive rows), no live
    terminal rows left, attempts archived with their jobs. The hypertable
    mode's widened uniqueness (id, finished_at) plus the archive write's
    not EXISTS guard deliver the re-archive semantics the vanilla
    primary key enforces, in both directions (no wedge, no
    duplicates).
    """
    outcomes: dict[str, dict[str, Any]] = {}
    for label, dsn in (("vanilla", pg_dsn), ("timescale", timescale_dsn)):
        schema = f"ts_diff_{label}"
        conn = await asyncpg.connect(dsn)
        try:
            await _migrate(conn, schema)
            if label == "timescale":
                await enable_hypertables(conn, schema=schema, settings=_ts_settings(dsn, schema))
                # Same deferral as the ts_conn fixture: the scenario's
                # assertions count rows a ~now-scheduled policy run could
                # drop mid-test (the seeded rows are 31 days old, the
                # retention is 2). The policy's behavior is not what this
                # leg tests - engine parity of the prune is - so the
                # policies must not fire while it runs.
                await _schedule_policies(
                    conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650)
                )
            outcomes[label] = await _prune_scenario(conn, schema)
        finally:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await conn.close()
    vanilla = outcomes["vanilla"]
    timescale = outcomes["timescale"]
    assert vanilla == timescale, f"engines disagree:\nvanilla={vanilla}\ntimescale={timescale}"
    assert vanilla["total_deleted"] == 3
    assert vanilla["archived_by_status"] == {"succeeded": 3}
    assert vanilla["archive_rows"] == 3
    assert vanilla["ghost_archive_copies"] == 1, "a ghost is folded into its archive row"
    assert vanilla["ghost_live_copies"] == 0, "the folded job's live row is removed"
    assert vanilla["archive_attempts"] == 2, "attempts archive with their jobs"
    assert vanilla["live_terminal_rows"] == 0


async def test_job_delete_still_cascades_to_attempts(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """job_attempts' FK to jobs is untouched by the conversion.

    The conversion drops job_attempts_archive's FK (it references the
    hypertable); job_attempts' FK to the REGULAR jobs table must keep
    its ON DELETE CASCADE working.
    """
    jid = new_uuid()
    now = datetime.now(UTC)
    await _seed_parent_job(ts_conn, ts_schema, jid)
    await ts_conn.execute(
        f"""INSERT INTO {ts_schema}.job_attempts (job_id, attempt, started_at,
            finished_at, outcome, metadata)
        VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
        jid,
        now,
        now + timedelta(minutes=4),
    )
    await ts_conn.execute(f"DELETE FROM {ts_schema}.jobs WHERE id = $1", jid)
    n = await ts_conn.fetchval(
        f"SELECT count(*) FROM {ts_schema}.job_attempts WHERE job_id = $1", jid
    )
    assert n == 0, "deleting a job must still cascade to its attempts"


# ── Metrics: windowed queries prune chunks ────────────────────────────────


async def test_windowed_metrics_query_prunes_chunks(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """A windowed job_events query plans against only the chunks its window
    can touch.

    With the event log chunked, every admin/metrics query that bounds
    occurred_at on both sides prunes the chunks outside the window at
    plan time: the plan references a strict subset of the hypertable's
    chunks. Pinned here via EXPLAIN with the same bound shape the
    dashboards use (a timestamptz window), the plan shape the Timescale
    leg guarantees for every windowed consumer.
    """
    now = datetime.now(UTC)
    # Events across three distinct 1-day chunks.
    for age in (0.0, 1.5, 3.0):
        await _seed_parent_with_event(
            ts_conn, schema=ts_schema, occurred_at=now - timedelta(days=age)
        )
    all_chunks = await _chunk_names(ts_conn, ts_schema, "job_events")
    assert len(all_chunks) == 3

    rows = await ts_conn.fetch(
        f"""EXPLAIN (FORMAT TEXT)
        SELECT kind, count(*) FROM "{ts_schema}".job_events
        WHERE occurred_at >= $1::timestamptz AND occurred_at < $2::timestamptz
        GROUP BY kind""",
        now - timedelta(hours=2),
        now,
    )
    plan = "\n".join(r[0] for r in rows)
    referenced = sorted({line for line in plan.splitlines() if "_hyper_" in line})
    assert referenced, f"the plan must read chunks:\n{plan}"
    chunk_tokens = {token for r in all_chunks for token in [r.split(".")[-1]]}
    referenced_chunks = {tok for tok in chunk_tokens if tok in plan}
    assert referenced_chunks < chunk_tokens, (
        "a windowed metrics query must prune at least one chunk:\n"
        f"plan={plan}\nchunks={sorted(chunk_tokens)}"
    )


# ── Vanilla cross-check for the same EXPLAIN (both modes) ─────────────────


async def test_windowed_metrics_query_runs_on_vanilla(pg_dsn: str) -> None:
    """The same windowed query plans on vanilla Postgres (no chunk nodes,
    no errors), pinning that the metrics surface needs no mode-specific
    SQL."""
    schema = "ts_metrics_vanilla"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _migrate(conn, schema)
        now = datetime.now(UTC)
        await _seed_parent_with_event(conn, schema=schema, occurred_at=now)
        rows = await conn.fetch(
            f"""EXPLAIN (FORMAT TEXT)
            SELECT kind, count(*) FROM "{schema}".job_events
            WHERE occurred_at >= $1::timestamptz AND occurred_at < $2::timestamptz
            GROUP BY kind""",
            now - timedelta(hours=2),
            now,
        )
        plan = "\n".join(r[0] for r in rows)
        assert "_hyper_" not in plan
        assert "job_events" in plan
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── Lifecycle events: the startup anchor's ceiling probe prunes chunks ───


async def test_startup_anchor_ceiling_probe_prunes_to_the_in_margin_chunks(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """The lifecycle feed's startup watermark (``latest_event_id``) carries
    the poll's held-back ceiling, and on a chunked event log that ceiling's
    probe must read only the chunks the visibility margin can touch.

    The probe's cutoff is stable (``statement_timestamp()``), so TimescaleDB
    can exclude chunks at plan time exactly as the windowed metrics queries
    do; a probe that read the aged chunks would price every subscriber's
    startup by the retained history instead of by the margin. The anchor's
    own newest-id scan stays a backward walk of the per-chunk
    ``(id, occurred_at)`` unique indexes - it stops at the first row older
    than the margin at runtime, so its plan may still list every chunk.
    """
    from taskq.backend._sql_templates import render as sql_render

    now = datetime.now(UTC)
    # One event per aged chunk (1-day chunks, ages more than a chunk apart
    # so the chunk count is alignment-proof) plus one fresh row inside the
    # visibility margin: the anchor must hold the fresh row back while the
    # aged rows answer.
    for age_days in (4.5, 3.0, 1.5):
        await _seed_parent_with_event(
            ts_conn, ts_schema, occurred_at=now - timedelta(days=age_days)
        )
    await _seed_parent_with_event(ts_conn, ts_schema, occurred_at=now)
    margin = timedelta(hours=2)

    all_chunks = await _chunk_names(ts_conn, ts_schema, "job_events")
    assert len(all_chunks) == 4, f"expected one chunk per seeded day: {all_chunks}"
    ids = [
        row["id"]
        for row in await ts_conn.fetch(f'SELECT id FROM "{ts_schema}".job_events ORDER BY id')
    ]
    assert len(ids) == 4

    statements = sql_render(ts_schema)

    # Behaviour first: on the hypertable the statement answers exactly what
    # it answers on vanilla PostgreSQL (see tests/test_events_poll_parity_pg.py).
    holding = await ts_conn.fetchval(statements.latest_event_id, margin)
    assert holding == ids[2], "the fresh row is held back; the newest aged row answers"
    admitting = await ts_conn.fetchval(statements.latest_event_id, timedelta(0))
    assert admitting == ids[3], "a zero margin admits the fresh row"

    rows = await ts_conn.fetch(f"EXPLAIN (FORMAT JSON) {statements.latest_event_id}", margin)
    plan = json.loads(rows[0]["QUERY PLAN"])[0]["Plan"]

    def _nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
        found = [node]
        for child in node.get("Plans", []):
            found.extend(_nodes(child))
        return found

    def _chunks_under(node: dict[str, Any]) -> set[str]:
        return {
            str(sub["Relation Name"])
            for sub in _nodes(node)
            if "_hyper_" in str(sub.get("Relation Name", ""))
        }

    init_plans = [n for n in _nodes(plan) if n.get("Parent Relationship") == "InitPlan"]
    # The ceiling probe is the aggregate InitPlan; the anchor's Limit
    # InitPlan sits above it (its subtree nests both) and owns the
    # per-chunk newest-id scan.
    probes = [n for n in init_plans if n.get("Node Type") == "Aggregate"]
    assert probes, f"the held-back ceiling probe never planned: {plan}"
    probe_chunks = set().union(*(_chunks_under(probe) for probe in probes))
    # show_chunks names carry the chunk schema; the plan's relation names
    # do not (the metrics pin's split(".")[-1] normalization).
    aged_chunks = {
        row["ch"].split(".")[-1]
        for row in await ts_conn.fetch(
            f'SELECT show_chunks(\'"{ts_schema}"."job_events"\', older_than => $1::timestamptz) AS ch',
            datetime.now(UTC) - margin,
        )
    }
    all_chunk_tokens = {chunk.split(".")[-1] for chunk in all_chunks}
    assert aged_chunks < all_chunk_tokens, "the fixture must own aged chunks to prune"
    in_margin_chunks = all_chunk_tokens - aged_chunks
    assert probe_chunks == in_margin_chunks, (
        "the held-back ceiling probe must prune the aged chunks at plan time "
        f"(probe read {sorted(probe_chunks)}, the margin reaches "
        f"{sorted(in_margin_chunks)}); plan: {plan}"
    )

    anchors = [n for n in init_plans if n.get("Node Type") == "Limit" and _chunks_under(n)]
    assert anchors, f"the startup anchor never planned a chunk scan: {plan}"
    for anchor in anchors:
        assert any(sub.get("Scan Direction") == "Backward" for sub in _nodes(anchor)), (
            "the startup anchor must walk the per-chunk (id, occurred_at) "
            f"indexes newest-first: {plan}"
        )


# ── Adversarial review edges: re-run convergence, mid-population conversion, failure
#    atomicity, widened uniqueness, and the deliberately dropped FK ─────────


async def test_re_run_converges_chunks_and_honors_changed_retention(
    timescale_dsn: str, ts_schema: str
) -> None:
    """Re-run twice, then re-run with a CHANGED archive retention.

    ``taskq migrate up`` re-runs the conversion on every deploy, so the
    remove-then-add policy registration must converge under three runs:
    same settings (no duplicate chunks, no duplicate policies), then a
    changed ``archive_retention_period`` (the NEW interval must take
    force, not the first-registered one, and the chunk interval must
    re-assert from the changed setting for future chunks).
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        settings = _ts_settings(timescale_dsn, ts_schema)
        first = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert set(first.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        # Same deferral as the ts_conn fixture: keep the scheduler out of
        # the assertions below; what runs here is the conversion path.
        await _schedule_policies(
            conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
        )
        # Real data so "no duplicate chunks" is observable: one row (one
        # chunk) per table.
        archive_jid = await _seed_archive_row(conn, schema=ts_schema, finished_at=datetime.now(UTC))
        await _seed_parent_with_event(conn, schema=ts_schema, occurred_at=datetime.now(UTC))
        await conn.execute(
            f"""INSERT INTO {ts_schema}.job_attempts_archive (job_id, attempt,
                started_at, finished_at, outcome, metadata)
            VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
            archive_jid,
            datetime.now(UTC),
            datetime.now(UTC) + timedelta(minutes=4),
        )
        chunks_before = {
            t: await _chunk_names(conn, ts_schema, t)
            for t in ("job_events", "jobs_archive", "job_attempts_archive")
        }
        assert all(len(c) == 1 for c in chunks_before.values()), chunks_before

        same = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert same.converted == (), "an already-converted schema must not re-convert"
        assert same.retention_policies == (
            "jobs_archive:2 days",
            "job_attempts_archive:2 days",
            "job_events:1 days",
        )
        n_policies = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert n_policies == 3, "a same-settings re-run must not duplicate policies"
        for table, before in chunks_before.items():
            assert await _chunk_names(conn, ts_schema, table) == before, (
                f"a same-settings re-run must not create or drop chunks of {table}"
            )

        changed = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": timescale_dsn,
                "TASKQ_SCHEMA_NAME": ts_schema,
                "TASKQ_TIMESCALEDB_HYPERTABLES": "true",
                "TASKQ_ARCHIVE_RETENTION_PERIOD": f"{int(timedelta(days=30).total_seconds())}s",
                "TASKQ_EVENT_RETENTION_PERIOD": f"{int(_TEST_EVENT_RETENTION.total_seconds())}s",
            }
        )
        third = await enable_hypertables(conn, schema=ts_schema, settings=changed)
        assert third.converted == ()
        assert third.retention_policies == (
            "jobs_archive:30 days",
            "job_attempts_archive:30 days",
            "job_events:1 days",
        ), "a changed archive retention must be re-registered, not kept stale"
        policies = await conn.fetch(
            "SELECT hypertable_name, config FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert len(policies) == 3, "a changed-settings re-run must not duplicate policies"
        drop_after = {r["hypertable_name"]: r["config"] for r in policies}
        assert '"drop_after": "30 days"' in drop_after["jobs_archive"]
        assert '"drop_after": "30 days"' in drop_after["job_attempts_archive"]
        assert '"drop_after": "1 day"' in drop_after["job_events"]
        # The chunk interval re-asserts from the changed setting for future
        # chunks (30d/4 = 7.5d, inside the clamp); job_events' is unchanged.
        dims = await conn.fetch(
            "SELECT h.table_name, d.interval_length "
            "FROM _timescaledb_catalog.hypertable h "
            "JOIN _timescaledb_catalog.dimension d ON d.hypertable_id = h.id "
            "WHERE h.schema_name = $1",
            ts_schema,
        )
        got = {r["table_name"]: r["interval_length"] for r in dims}
        new_archive_chunk = (timedelta(days=30) / 4).total_seconds() * 1_000_000
        assert got["jobs_archive"] == new_archive_chunk
        assert got["job_attempts_archive"] == new_archive_chunk
        assert got["job_events"] == _TEST_CHUNK_INTERVAL.total_seconds() * 1_000_000
        # And no re-run ever duplicated a chunk.
        for table, before in chunks_before.items():
            assert len(await _chunk_names(conn, ts_schema, table)) == len(before), table
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


async def test_mid_population_conversion_preserves_every_row_and_index(
    timescale_dsn: str, ts_schema: str
) -> None:
    """Converting a POPULATED table (the ``migrate_data`` path) keeps every
    row exactly and rebuilds usable chunk indexes.

    50k job_events across multiple chunks convert inside one
    ``enable_hypertables`` call: the row count and a content checksum over
    (id, occurred_at, kind, detail) must be bit-identical across the
    conversion, and a selective job_id query must plan through the carried
    index (a Seq Scan would mean the indexes did not come back).
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        # 100 parent jobs; the 50k events spread across them so a single
        # job_id lookup is genuinely selective (~1%).
        parent_ids = [new_uuid() for _ in range(100)]
        await conn.executemany(
            f"""INSERT INTO {ts_schema}.jobs (id, actor, queue, payload, max_attempts,
                retry_kind, status, scheduled_at)
            VALUES ($1, 'test_actor', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded', now())""",
            [(pid,) for pid in parent_ids],
        )
        # 50k rows spread over 2000 distinct minutes and over the 100
        # parents: real volume for migrate_data, still test-fast.
        #
        # the window is chunk-aligned on purpose, and its newest row sits
        # inside the last full chunk: a now()-anchored window's newest chunk is
        # the current day's sliver — minutes since UTC midnight worth of rows,
        # from 25 (just past midnight) to 36k (late in the day) by wall clock —
        # and the planner is right to seq-scan a 25-row chunk (bitmap ~4.0 vs
        # seq ~1.3), so this pin's own no-Seq-Scan demand failed on a correct
        # plan when a run landed in the sliver hours (the captured red planned
        # a 25-row day-chunk with a Seq Scan beside two bitmap-scanned full
        # chunks). Anchoring at the last chunk boundary (the extra minute keeps
        # the boundary instant itself — residue 0 — out of the notional next
        # chunk) makes every populated chunk a full day (~560 + ~1440 minutes),
        # so the planner demand is deterministic at every wall clock and still
        # asserts what it is here for: the conversion's carried indexes
        # actually serve a selective lookup.
        await conn.execute(
            f"""WITH p AS (
                SELECT id, row_number() OVER (ORDER BY id) - 1 AS n
                FROM {ts_schema}.jobs
            )
            INSERT INTO {ts_schema}.job_events (job_id, occurred_at, kind, detail)
            SELECT p.id, date_trunc('day', now()) - (((g % 2000) + 1) || ' minutes')::interval,
                'state_change', ('{{"g":' || g || '}}')::jsonb
            FROM generate_series(1, 50000) g
            JOIN p ON p.n = g % 100""",
        )
        # A small archive family converts in the same call.
        archive_jid = await _seed_archive_row(conn, schema=ts_schema, finished_at=datetime.now(UTC))
        await conn.execute(
            f"""INSERT INTO {ts_schema}.job_attempts_archive (job_id, attempt,
                started_at, finished_at, outcome, metadata)
            VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
            archive_jid,
            datetime.now(UTC),
            datetime.now(UTC) + timedelta(minutes=4),
        )

        checksum_sql = f"""
            SELECT count(*) AS n,
                   md5(string_agg(e.job_id::text || ':' || e.id::text || ':' ||
                                  extract(epoch from e.occurred_at)::text || ':' ||
                                  e.kind || ':' || e.detail::text, ','
                                  ORDER BY e.id)) AS digest
            FROM {ts_schema}.job_events e
        """
        before = await conn.fetchrow(checksum_sql)
        assert before is not None

        # Use a 4-day retention window so _chunk_interval stays clamped at 1 day
        # (matching _TEST_CHUNK_INTERVAL) while keeping the 2000-minute seed
        # strictly younger than the retention cutoff: with the 1-day test
        # retention, TimescaleDB's background policy_retention worker can drop
        # the older pre-midnight chunk mid-test right after add_retention_policy
        # commits, racing the checksum and pg_indexes reads below.
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": timescale_dsn,
                "TASKQ_SCHEMA_NAME": ts_schema,
                "TASKQ_TIMESCALEDB_HYPERTABLES": "true",
                "TASKQ_ARCHIVE_RETENTION_PERIOD": "345600s",
                "TASKQ_EVENT_RETENTION_PERIOD": "345600s",
            }
        )
        report = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        await _schedule_policies(
            conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
        )
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }

        after = await conn.fetchrow(checksum_sql)
        assert after is not None
        assert after["n"] == before["n"] == 50000, (
            "the migrate_data conversion must preserve every row"
        )
        assert after["digest"] == before["digest"], (
            "the migrate_data conversion must preserve row CONTENT exactly, not just counts"
        )
        assert await conn.fetchval(f"SELECT count(*) FROM {ts_schema}.job_attempts_archive") == 1, (
            "the small archive family converts with its data too"
        )

        # Indexes must come back on every chunk: each chunk carries the same
        # index set as the parent (the widened unique plus the migrated
        # secondaries, partial predicate included).
        parent_indexes = await conn.fetch(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND tablename = 'job_events'",
            ts_schema,
        )
        chunks = await _chunk_names(conn, ts_schema, "job_events")
        assert len(chunks) >= 2, "the seed must span multiple chunks for this pin"
        bare_chunks = [c.split(".")[-1] for c in chunks]
        for chunk in bare_chunks:
            chunk_indexes = await conn.fetch(
                "SELECT indexdef FROM pg_indexes "
                "WHERE schemaname = '_timescaledb_internal' AND tablename = $1",
                chunk,
            )
            assert len(chunk_indexes) == len(parent_indexes), (
                f"{chunk} must carry one index per parent index "
                f"({len(chunk_indexes)} vs {len(parent_indexes)})"
            )
        defs = "\n".join(
            r["indexdef"]
            for r in await conn.fetch(
                "SELECT indexdef FROM pg_indexes "
                "WHERE schemaname = '_timescaledb_internal' AND tablename = ANY($1)",
                bare_chunks,
            )
        )
        assert "(job_id, occurred_at)" in defs, (
            "the per-job event index must be carried onto chunks"
        )
        # The partial retention-sweep index carries its predicate onto
        # chunks in its logically-equivalent negated form (not (kind = ...
        # and ...) becomes kind <> ... or ... <> ...).
        assert "kind <> 'state_change'" in defs, (
            "the partial retention-sweep index must carry its predicate onto chunks"
        )

        # And the planner must actually use one: a selective job_id lookup
        # (~1% of 50k rows) must not fall back to a Seq Scan.
        jid = parent_ids[0]
        await conn.execute(f"ANALYZE {ts_schema}.job_events")
        plan_rows = await conn.fetch(
            f"EXPLAIN (FORMAT TEXT) SELECT count(*) FROM {ts_schema}.job_events WHERE job_id = $1",
            jid,
        )
        plan = "\n".join(r[0] for r in plan_rows)
        assert "Seq Scan" not in plan, f"chunk indexes must serve a job_id lookup:\n{plan}"
        assert "job_id_idx" in plan, f"the carried job_id index must appear in the plan:\n{plan}"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


class _FailOnceConn:
    """A forwarding proxy that injects one deterministic failure.

    Every statement runs for real against the server; when the statement
    is the ``create_hypertable`` call for *victim_table* the proxy raises
    instead of forwarding - the same observable shape as the server dying
    (or the advisory-lock holder being killed) at that exact point, but
    deterministic and without any sleep.
    """

    def __init__(self, inner: asyncpg.Connection, victim_table: str) -> None:
        self._inner = inner
        self._victim = victim_table

    async def execute(self, sql: str, *args: Any) -> str:
        if "create_hypertable" in sql and any(self._victim in str(a) for a in args):
            raise RuntimeError(f"injected mid-conversion failure of {self._victim}")
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_failure_mid_conversion_leaves_schema_usable_and_rerun_completes(
    timescale_dsn: str, ts_schema: str
) -> None:
    """A failure BETWEEN table conversions leaves the schema usable and a
    re-run converges.

    The conversion is per-statement idempotent DDL, not one transaction,
    so a crash mid-flight can strand a PARTIALLY converted schema. Pinned
    here: the failure surfaces, the server keeps answering (ordinary DML
    works), exactly the already-converted tables are hypertables, the DO
    blocks that ran stay applied, and a clean re-run converts only the
    stragglers and converges policies to 3.
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        settings = _ts_settings(timescale_dsn, ts_schema)
        # Conversion order is job_events first, then the archive family;
        # the injected failure hits at jobs_archive's create_hypertable.
        with pytest.raises(RuntimeError, match="jobs_archive"):
            await enable_hypertables(
                _FailOnceConn(conn, "jobs_archive"),  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=ts_schema,
                settings=settings,
            )

        # The server is left usable: ordinary dml and catalogs answer.
        await _seed_parent_job(conn, ts_schema, new_uuid())
        ht = await conn.fetch(
            "SELECT table_name FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            ts_schema,
        )
        assert {r["table_name"] for r in ht} == {"job_events"}, (
            "the failure must strand exactly the pre-failure conversion state, no more"
        )
        # The independently-runnable statements that did run stay applied.
        widened = await conn.fetchval(
            "SELECT count(*) FROM pg_constraint con "
            "JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname = 'jobs_archive' "
            "AND con.conname = 'jobs_archive_id_finished_at_uniq'",
            ts_schema,
        )
        assert widened == 1, "the DO block that ran before the failure must persist"

        report = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert set(report.converted) == {"jobs_archive", "job_attempts_archive"}, (
            "a re-run must convert ONLY the stragglers, not re-convert job_events"
        )
        n_ht = await conn.fetchval(
            "SELECT count(*) FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            ts_schema,
        )
        assert n_ht == 3
        n_policies = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert n_policies == 3, "the converging re-run must register exactly one policy per table"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


async def _seed_null_finished_archive_row(conn: asyncpg.Connection, schema: str) -> None:
    """The one row shape the hypertable mode cannot hold: a NULL finished_at.

    Direct-SQL written on purpose — that is the only way the shape enters
    the archive (every production terminal arm stamps finished_at, and
    the archive COPY's candidate and lock-time predicates both require it
    non-NULL), which is exactly the debris verdict the refusal encodes.
    """
    await conn.execute(
        f"""INSERT INTO {schema}.jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                scheduled_at, finished_at, archived_at, expire_at)
            VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
                'succeeded', now(), NULL, now(), now() + interval '365 days')""",
        new_uuid(),
    )


async def test_null_finished_at_archive_tail_refuses_before_any_ddl(
    timescale_dsn: str, ts_schema: str
) -> None:
    """The archive's NULL finished_at tail: refused before any DDL, loudly.

    ``jobs_archive.finished_at`` is nullable (the archive mirrors every
    ``jobs`` column, and a job's ``finished_at`` is NULL until a terminal
    transition stamps it), so a legacy archive can hold NULL-finished_at
    rows: version skew carries the shape in (the reclaim sweep's
    pre-reorder shape terminalised budget-carrying cancelled rows
    unstamped — the un-draining NULL tail of the prune's cursor walk, the
    shape its finished_at CASE comment names), and direct SQL carries it
    in today. TimescaleDB cannot convert the table while such rows exist
    (the partition column must be not NULL), and the unguarded behavior is
    the worst shape: the NotNullViolationError surfaces mid-migrate_data,
    after the primary-key drops, the unique adds, and the foreign-key
    drop have already committed — a half-converted schema whose archive
    has no primary key and whose job_events is already a hypertable.
    Pinned here, three facts:

    * the refusal is LOUD: it names the row count and both remediations
      (complete via finished_at = archived_at, or discard);
    * the refusal is ATOMIC: it fires before any statement of the
      conversion, so the schema stays byte-identical to what the operator
      arrived with — every pkey and the attempts FK still in place, no
      hypertable, and the debris row untouched;
    * the remediation unblocks: the census counts remaining rows only,
      so the backfill the message names, followed by a re-run, converts
      all three tables cleanly.
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        await _seed_null_finished_archive_row(conn, ts_schema)
        await _seed_null_finished_archive_row(conn, ts_schema)
        # A healthy row beside the debris: the conversion must not be
        # refused for a table that is merely populated.
        await _seed_archive_row(
            conn, schema=ts_schema, finished_at=datetime.now(UTC) - timedelta(days=3)
        )
        settings = _ts_settings(timescale_dsn, ts_schema)

        with pytest.raises(
            TimescaleDBUnavailableError,
            match=r"2 row\(s\) whose finished_at is NULL",
        ) as exc_info:
            await enable_hypertables(conn, schema=ts_schema, settings=settings)
        # The remediation is in the message, both branches named.
        message = str(exc_info.value)
        assert "finished_at = archived_at" in message
        assert "DELETE FROM" in message

        # atomic: nothing applied. Every vanilla constraint the
        # unguarded half-conversion drops is still in place, no table
        # converted, and the debris row is exactly where it was.
        ht = await conn.fetch(
            "SELECT table_name FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            ts_schema,
        )
        assert ht == [], "the refusal must precede every conversion statement"
        cons = await conn.fetch(
            "SELECT c.relname AS tbl, con.conname "
            "FROM pg_constraint con "
            "JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND con.contype IN ('p', 'f')",
            ts_schema,
        )
        names = {(r["tbl"], r["conname"]) for r in cons}
        assert ("jobs_archive", "jobs_archive_pkey") in names, (
            "the archive must keep its primary key: the unguarded failure "
            "dropped it before surfacing, and a duplicate-id insert succeeded"
        )
        assert ("job_attempts_archive", "job_attempts_archive_pkey") in names
        assert ("job_attempts_archive", "job_attempts_archive_job_id_fkey") in names
        assert ("job_events", "job_events_pkey") in names
        n_rows = await conn.fetchval(f"SELECT count(*) FROM {ts_schema}.jobs_archive")
        assert n_rows == 3, "the debris rows must survive the refusal untouched"

        # The remediation unblocks: the census counts only rows that are
        # still NULL, so completing them makes the very next deploy
        # convert cleanly — the refusal is a gate, never a wedge.
        await conn.execute(
            f"UPDATE {ts_schema}.jobs_archive SET finished_at = archived_at "
            "WHERE finished_at IS NULL"
        )
        report = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


async def test_widened_unique_constraints_still_reject_exact_duplicates(
    ts_conn: asyncpg.Connection, ts_schema: str
) -> None:
    """The widened UNIQUE constraints enforce the duplicates vanilla PG's
    primary keys rejected.

    A hypertable demands the partition column inside every unique
    constraint, so all three PKs widen. The narrowed claim - an EXACT
    duplicate row - must still be rejected on all three tables. The
    widening's cost (same id, different time value is now accepted) is the
    documented trade, compensated by the archive write's not EXISTS guard
    (see the differential prune test); pinned explicitly below.
    """
    # job_events: an exact duplicate (id, occurred_at) must be rejected.
    await _seed_parent_with_event(ts_conn, schema=ts_schema, occurred_at=datetime.now(UTC))
    ev = await ts_conn.fetchrow(f"SELECT id, job_id, occurred_at, kind FROM {ts_schema}.job_events")
    assert ev is not None
    with pytest.raises(asyncpg.UniqueViolationError):
        await ts_conn.execute(
            f"INSERT INTO {ts_schema}.job_events (id, job_id, occurred_at, kind) "
            "VALUES ($1, $2, $3, $4)",
            ev["id"],
            ev["job_id"],
            ev["occurred_at"],
            ev["kind"],
        )

    # jobs_archive: an exact duplicate row must be rejected.
    jid = await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=datetime.now(UTC))
    with pytest.raises(asyncpg.UniqueViolationError):
        await ts_conn.execute(
            f"INSERT INTO {ts_schema}.jobs_archive SELECT * FROM {ts_schema}.jobs_archive "
            "WHERE id = $1",
            jid,
        )

    # job_attempts_archive: an exact duplicate (job_id, attempt, started_at)
    # must be rejected.
    await ts_conn.execute(
        f"""INSERT INTO {ts_schema}.job_attempts_archive (job_id, attempt, started_at,
            finished_at, outcome, metadata)
        VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
        jid,
        datetime.now(UTC),
        datetime.now(UTC) + timedelta(minutes=4),
    )
    row = await ts_conn.fetchrow(
        f"SELECT job_id, attempt, started_at FROM {ts_schema}.job_attempts_archive "
        "WHERE job_id = $1",
        jid,
    )
    assert row is not None
    with pytest.raises(asyncpg.UniqueViolationError):
        await ts_conn.execute(
            f"""INSERT INTO {ts_schema}.job_attempts_archive (job_id, attempt, started_at,
                finished_at, outcome, metadata)
            VALUES ($1, $2, $3, $4, 'succeeded', '{{}}'::jsonb)""",
            row["job_id"],
            row["attempt"],
            row["started_at"],
            datetime.now(UTC),
        )

    # The documented trade, pinned: jobs_archive's widened UNIQUE (id,
    # finished_at) accepts a second row with the same id at a different
    # finished_at - which the vanilla PRIMARY KEY (id) would have rejected.
    # this is safe only because the archive write re-checks NOT EXISTS
    # (taskq.worker._leader_shared), which the differential prune test pins.
    await ts_conn.execute(
        f"""INSERT INTO {ts_schema}.jobs_archive (id, actor, queue, payload, max_attempts,
            retry_kind, status, scheduled_at, schedule_to_close, finished_at,
            archived_at, expire_at)
        VALUES ($1, 'test_actor', 'default', '{{"v":2}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4, $2, $5)""",
        jid,
        datetime.now(UTC),
        datetime.now(UTC) + timedelta(hours=1),
        datetime.now(UTC) + timedelta(days=1),
        datetime.now(UTC) + timedelta(days=365),
    )
    assert (
        await ts_conn.fetchval(f"SELECT count(*) FROM {ts_schema}.jobs_archive WHERE id = $1", jid)
        == 2
    ), "same id at a different finished_at is the accepted widening trade"


async def test_orphan_archive_attempt_accepted_and_danger_pinned(
    ts_conn: asyncpg.Connection,
    ts_schema: str,
    pg_dsn: str,
) -> None:
    """The dropped FK is GENUINELY gone: an orphan attempt row is accepted.

    ``job_attempts_archive``'s FK to ``jobs_archive(id) ON DELETE CASCADE``
    drops because nothing may reference a hypertable; chunk retention on
    the shared archive clock replaces it. Pinned in both directions: the
    orphan insert is REJECTED on vanilla Postgres (proving the drop, not a
    test artifact, is what changed) and ACCEPTED on the hypertable - the
    documented DANGER. The compensation is also pinned: both archive
    policies derive their drop_after from the same
    ``archive_retention_period`` setting, so an attempt row's chunk drops
    on the same clock its parent's chunk does.
    """
    orphan = new_uuid()
    await ts_conn.execute(
        f"""INSERT INTO {ts_schema}.job_attempts_archive (job_id, attempt, started_at,
            finished_at, outcome, metadata)
        VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
        orphan,
        datetime.now(UTC),
        datetime.now(UTC) + timedelta(minutes=4),
    )
    assert (
        await ts_conn.fetchval(
            f"SELECT count(*) FROM {ts_schema}.job_attempts_archive WHERE job_id = $1", orphan
        )
        == 1
    ), "with the FK dropped, an orphan attempt must be accepted (the documented trade)"

    # Contrast on vanilla Postgres: the same insert violates the FK there,
    # proving the acceptance above is the conversion's doing.
    schema = "ts_orphan_vanilla"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _migrate(conn, schema)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                f"""INSERT INTO {schema}.job_attempts_archive (job_id, attempt, started_at,
                    finished_at, outcome, metadata)
                VALUES ($1, 1, $2, $3, 'succeeded', '{{}}'::jsonb)""",
                orphan,
                datetime.now(UTC),
                datetime.now(UTC) + timedelta(minutes=4),
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

    # The compensation: one archive retention setting -> identical
    # drop_after on both archive hypertables (attempts drop on the same
    # clock as their parents, per-chunk).
    configs = await ts_conn.fetch(
        "SELECT hypertable_name, config FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention' "
        "AND hypertable_name IN ('jobs_archive', 'job_attempts_archive')",
        ts_schema,
    )
    assert {r["hypertable_name"] for r in configs} == {"jobs_archive", "job_attempts_archive"}
    drop_after = [str(r["config"]).split('"drop_after": ')[1].split(",")[0] for r in configs]
    assert len(set(drop_after)) == 1, (
        f"both archive policies must drop on the SAME clock, got {drop_after}"
    )


# ── The mirror: disable_hypertables ───────────────────────────────────────


def _vanilla_settings(dsn: str, schema: str) -> WorkerSettings:
    """The disable gate's settings: the flag flipped off first (the
    mirror of enable's flag-on gate — disable with the flag still true
    is a zero-statement no-op)."""
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_TIMESCALEDB_HYPERTABLES": "false",
            "TASKQ_ARCHIVE_RETENTION_PERIOD": f"{int(_TEST_ARCHIVE_RETENTION.total_seconds())}s",
            "TASKQ_EVENT_RETENTION_PERIOD": f"{int(_TEST_EVENT_RETENTION.total_seconds())}s",
        }
    )


async def _hypertable_names(conn: asyncpg.Connection, schema: str) -> set[str]:
    rows = await conn.fetch(
        "SELECT hypertable_name FROM timescaledb_information.hypertables "
        "WHERE hypertable_schema = $1",
        schema,
    )
    return {r["hypertable_name"] for r in rows}


async def _seed_history(
    conn: asyncpg.Connection, schema: str, *, n_events: int, n_archive: int, n_attempts: int
) -> dict[str, int]:
    """The deploy E2E's seed shapes: live parents (job_events' FK targets),
    events riding them, and the archive family with attempts. Returns the
    per-table counts seeded."""
    n_jobs = 10
    live_ids = [new_uuid() for _ in range(n_jobs)]
    await conn.executemany(
        f"""INSERT INTO {schema}.jobs (id, actor, queue, payload, max_attempts,
            retry_kind, status, scheduled_at, schedule_to_close)
        VALUES ($1, 'test_actor', 'default', '{{}}'::jsonb, 3, 'transient',
            'succeeded', now(), now() + interval '1 hour')""",
        [(jid,) for jid in live_ids],
    )
    await conn.executemany(
        f"INSERT INTO {schema}.job_events (job_id, occurred_at, kind, detail) "
        "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
        [(live_ids[i % n_jobs],) for i in range(n_events)],
    )
    archive_ids = [uuid.UUID(int=i + 1) for i in range(n_archive)]
    await conn.executemany(
        f"""INSERT INTO {schema}.jobs_archive (
            id, actor, queue, payload, status, attempt, max_attempts,
            retry_kind, expire_at, finished_at)
        VALUES ($1, 'a', 'q', '{{}}'::jsonb, 'succeeded', 0, 3, 'transient',
            clock_timestamp() + interval '365 days', clock_timestamp())""",
        [(jid,) for jid in archive_ids],
    )
    await conn.executemany(
        f"""INSERT INTO {schema}.job_attempts_archive (job_id, attempt, started_at)
        VALUES ($1, $2::smallint, clock_timestamp())""",
        [(archive_ids[i % n_archive], i // n_archive) for i in range(n_attempts)],
    )
    return {
        "job_events": n_events,
        "jobs_archive": n_archive,
        "job_attempts_archive": n_attempts,
    }


def _normalize_defs(rows: list[Any], schema: str, key: str) -> list[str]:
    """Index/constraint definitions with the schema token normalized away,
    so two schemas on the same server compare byte-equal."""
    return sorted(
        r[key].replace(f'"{schema}".', "SCHEMA.").replace(f"{schema}.", "SCHEMA.") for r in rows
    )


async def _shape_of(conn: asyncpg.Connection, schema: str, table: str) -> dict[str, list[str]]:
    """The shape a fresh vanilla migration mints for *table*: every index
    definition, every constraint definition (name + body), and the column
    order with defaults."""
    indexes = await conn.fetch(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND tablename = $2",
        schema,
        table,
    )
    constraints = await conn.fetch(
        "SELECT con.conname, pg_get_constraintdef(con.oid) AS def "
        "FROM pg_constraint con "
        "JOIN pg_class c ON c.oid = con.conrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2",
        schema,
        table,
    )
    columns = await conn.fetch(
        "SELECT column_name, column_default FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
        schema,
        table,
    )
    return {
        "indexes": _normalize_defs(indexes, schema, "indexdef"),
        "constraints": _normalize_defs(constraints, schema, "def"),
        "columns": [
            f"{r['column_name']}::{(r['column_default'] or '').replace(f'"{schema}".', 'SCHEMA.').replace(f'{schema}.', 'SCHEMA.')}"
            for r in columns
        ],
    }


async def test_disable_restores_vanilla_shape_and_every_row(timescale_dsn: str) -> None:
    """enable -> seed (the deploy E2E's shapes) -> disable: zero
    hypertables, the vanilla SHAPE byte-equal to a fresh migration's
    (constraints, indexes, FK, column order and defaults — the shape is
    cloned from the migrations' own output, never re-typed), and every
    row present, counted."""
    schema = "tsdis_" + new_uuid().hex[:12]
    fresh = "tsfresh_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        report = await enable_hypertables(
            conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
        )
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=500, n_archive=200, n_attempts=300)

        disable_report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(disable_report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }, "the disable must restore all three tables to plain"
        # The mirror reading of the report: the policies removed, at the
        # intervals the registered jobs themselves carried (the config's
        # own text — Postgres renders the singular).
        assert set(disable_report.retention_policies) == {
            "jobs_archive:2 days",
            "job_attempts_archive:2 days",
            "job_events:1 day",
        }, disable_report.retention_policies
        assert set(disable_report.compression_policies) == {
            "jobs_archive",
            "job_attempts_archive",
        }

        assert await _hypertable_names(conn, schema) == set(), (
            "the disable must leave zero hypertables"
        )
        jobs = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_schema = $1",
            schema,
        )
        assert jobs == 0, "no retention or compression policy may survive the disable"

        # The shape, byte-equal to a fresh vanilla migration's.
        await _migrate(conn, fresh)
        for table in ("job_events", "jobs_archive", "job_attempts_archive"):
            disabled_shape = await _shape_of(conn, schema, table)
            fresh_shape = await _shape_of(conn, fresh, table)
            assert disabled_shape == fresh_shape, (
                f"the restored {table} must be byte-equal to a fresh vanilla "
                f"migration's shape:\nrestored={disabled_shape}\nfresh={fresh_shape}"
            )

        # Every row present, counted per table.
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count, (
                f"every {table} row must survive the disable"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{fresh}" CASCADE')
        await conn.close()


async def test_disable_restores_vanilla_behaviors(timescale_dsn: str) -> None:
    """The behaviors the conversion traded away come back with the shape —
    the exact inverses of the conversion attack's pins: the restored bare
    primary keys reject duplicates, the restored
    ``job_attempts_archive -> jobs_archive`` FK rejects orphan attempts,
    and the event id sequence continues from the restored maximum."""
    schema = "tsbeh_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        await _seed_history(conn, schema, n_events=5, n_archive=2, n_attempts=2)

        await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )

        # Duplicate insert rejected by the restored PRIMARY KEY (id) — the
        # hypertable's widened UNIQUE (id, finished_at) accepted the same
        # id at a different finished_at; vanilla never did.
        jid = await conn.fetchval(f'SELECT id FROM "{schema}".jobs_archive LIMIT 1')
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                f'INSERT INTO "{schema}".jobs_archive SELECT * FROM "{schema}".jobs_archive '
                "WHERE id = $1",
                jid,
            )
        # Orphan attempts rejected by the restored FK — accepted on the
        # hypertable (the documented danger), never on vanilla.
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                f"""INSERT INTO "{schema}".job_attempts_archive (job_id, attempt, started_at)
                VALUES ($1, 1, clock_timestamp())""",
                new_uuid(),
            )
        # The event id sequence continues from the restored maximum: the
        # next insert omits id and gets max + 1, not a collision.
        max_before = await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        parent = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
            "VALUES ($1, clock_timestamp(), 'state_change')",
            parent,
        )
        max_after = await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        assert max_after == max_before + 1, (
            "the restored sequence must continue past the restored rows"
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_hypertables_inside_a_caller_transaction(timescale_dsn: str) -> None:
    """disable_hypertables succeeds when invoked inside a caller-owned transaction."""
    schema = "tsdistx_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        async with conn.transaction():
            report = await disable_hypertables(
                conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_is_idempotent(timescale_dsn: str) -> None:
    """Running disable twice converges: the second run restores nothing,
    reports nothing, and leaves the schema fully operational."""
    schema = "tsdis2_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=10, n_archive=3, n_attempts=3)

        first = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(first.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }

        second = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert second.converted == (), "an already-plain schema must not re-restore"
        assert second.retention_policies == ()
        assert second.compression_policies == ()
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        # The schema stays fully operational after both runs.
        parent = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
            "VALUES ($1, clock_timestamp(), 'state_change')",
            parent,
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_enable_disable_enable_round_trip(timescale_dsn: str) -> None:
    """The full round trip converges with rows preserved at every step:
    enable -> seed -> disable -> enable. The re-enable re-converts the
    restored vanilla tables (rows and all, ``migrate_data``) and
    re-registers every policy."""
    schema = "tsround_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        first = await enable_hypertables(
            conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
        )
        assert set(first.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=50, n_archive=20, n_attempts=30)

        disabled = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(disabled.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count

        again = await enable_hypertables(
            conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
        )
        assert set(again.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }, "the re-enable must re-convert the restored vanilla tables"
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        n_policies = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            schema,
        )
        assert n_policies == 3, "the re-enable re-registers every retention policy"
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count, (
                f"every {table} row must survive the full round trip"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── The columnstore adoption ─────────────────────────────────────────────


async def test_compression_adopted_on_archives_only(
    ts_conn: asyncpg.Connection, ts_schema: str, timescale_dsn: str
) -> None:
    """After enable, the archive tables carry the measured columnstore
    settings and a registered compression policy; ``job_events`` stays
    rowstore (measured: nothing to gain); the hot page still reads; and
    a re-run converges without duplicating the policy."""
    # The per-column settings, via the information view: segmentby
    # (actor, queue) / orderby finished_at desc on the archive;
    # segmentby job_id / orderby started_at desc on the attempts. Never
    # the per-row-unique id (the compression-ratio anti-pattern).
    settings_rows = await ts_conn.fetch(
        "SELECT hypertable_name, attname, segmentby_column_index, "
        "orderby_column_index, orderby_asc, orderby_nullsfirst "
        "FROM timescaledb_information.compression_settings "
        "WHERE hypertable_schema = $1",
        ts_schema,
    )
    by_table: dict[str, dict[str, tuple[Any, ...]]] = {}
    for r in settings_rows:
        by_table.setdefault(r["hypertable_name"], {})[r["attname"]] = (
            r["segmentby_column_index"],
            r["orderby_column_index"],
            r["orderby_asc"],
            r["orderby_nullsfirst"],
        )
    assert by_table["jobs_archive"] == {
        "actor": (1, None, None, None),
        "queue": (2, None, None, None),
        "finished_at": (None, 1, False, True),
    }, by_table.get("jobs_archive")
    assert by_table["job_attempts_archive"] == {
        "job_id": (1, None, None, None),
        "started_at": (None, 1, False, True),
    }, by_table.get("job_attempts_archive")
    assert "job_events" not in by_table, "job_events must stay rowstore"

    # The policy is registered per archive hypertable, compress_after at
    # one chunk interval (the 2-day test retention clamps to 1-day
    # chunks — a chunk compresses once it has stopped receiving rows).
    policy_jobs = await ts_conn.fetch(
        "SELECT hypertable_name, proc_name, config FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name IN "
        "('policy_compression', 'policy_columnstore')",
        ts_schema,
    )
    by_hypertable = {r["hypertable_name"]: r for r in policy_jobs}
    assert set(by_hypertable) == {"jobs_archive", "job_attempts_archive"}
    assert all('"compress_after": "1 day"' in r["config"] for r in by_hypertable.values()), {
        k: str(v["config"]) for k, v in by_hypertable.items()
    }
    assert (
        await ts_conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'job_events' "
            "AND proc_name IN ('policy_compression', 'policy_columnstore')",
            ts_schema,
        )
        == 0
    ), "job_events must carry no compression policy"

    # The hot page read still works: the youngest chunk is rowstore and
    # the newest-first read returns the row just seeded.
    jid = await _seed_archive_row(ts_conn, schema=ts_schema, finished_at=datetime.now(UTC))
    hot = await ts_conn.fetch(
        f'SELECT id FROM "{ts_schema}".jobs_archive ORDER BY finished_at DESC LIMIT 1'
    )
    assert hot and hot[0]["id"] == jid, "the hot page read must still work"

    # The re-run converges: same report entries, no duplicated policy.
    await _schedule_policies(
        ts_conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
    )
    again = await enable_hypertables(
        ts_conn, schema=ts_schema, settings=_ts_settings(timescale_dsn, ts_schema)
    )
    assert again.converted == ()
    assert again.compression_policies == (
        "jobs_archive:1 days",
        "job_attempts_archive:1 days",
    )
    n_jobs = await ts_conn.fetchval(
        "SELECT count(*) FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name IN "
        "('policy_compression', 'policy_columnstore')",
        ts_schema,
    )
    assert n_jobs == 2, "a re-run must not duplicate the compression policies"


async def test_decompression_guc_warning_fires_at_default_and_quiets_when_raised(
    timescale_dsn: str, ts_schema: str
) -> None:
    """The GUC prerequisite is loud, never a silent trap: on a server at
    the 100000 default the report carries the warning (and the log fires
    the same WARNING event); with the budget raised on the session, the
    same enable run reports no warning and converges without
    duplicating the compression policies."""
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)
        settings = _ts_settings(timescale_dsn, ts_schema)
        report = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        warning = report.decompression_guc_warning
        assert warning is not None, "a server at the 100000 default must carry the loud warning"
        assert "max_tuples_decompressed_per_dml_transaction" in warning
        assert "100000" in warning

        # Raise the budget to unlimited on this session (the GUC is
        # user-settable — the same knob the benchmark's server flags
        # pin): the identical run reports no warning.
        await conn.execute("SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0")
        again = await enable_hypertables(conn, schema=ts_schema, settings=settings)
        assert again.converted == ()
        assert again.decompression_guc_warning is None, "a raised budget must not warn"
        # And the remove-then-add convergence held across both runs.
        n_jobs = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name IN "
            "('policy_compression', 'policy_columnstore')",
            ts_schema,
        )
        assert n_jobs == 2, "no run may duplicate the compression policies"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


# ── The disable crash matrix: every swap stage, converge on re-run ────────


class _CrashAtSwapStageConn:
    """A forwarding proxy that dies at one disable-swap stage.

    Every statement runs for real against the server until the stage's
    statement arrives; the proxy raises INSTEAD of forwarding it — the
    same observable shape as the process being SIGKILLed at that exact
    point of the swap, deterministic and without any sleep. The stages,
    matched on the swap's own statements:

    * ``after-copy``: the trash RENAME (the copy is verified, no name has
      moved) — dies before the rename.
    * ``after-trash-rename``: the staging table's SET SCHEMA move-in —
      dies after the trash rename, with the rows in two places.
    * ``after-set-schema``: the twin-guarded rows-return INSERT — dies
      after the move-in (and the retype and the sequence anchor), before
      any row returned.
    * ``after-insert``: the trash DROP — dies with the rows already live
      in the vanilla table, both orphan copies still on disk.
    """

    _STAGES = (
        "after-copy",
        "after-trash-rename",
        "after-set-schema",
        "after-insert",
    )

    def __init__(self, inner: asyncpg.Connection, stage: str, victim_table: str) -> None:
        assert stage in self._STAGES
        self._inner = inner
        self._stage = stage
        self._victim = victim_table
        self._fired = False

    def _hits(self, sql: str) -> bool:
        statement = sql.strip()
        if self._stage == "after-insert":
            # The trash drop names only the trash table; the plain victim
            # token never appears.
            return statement.startswith("DROP TABLE") and (
                f'"{self._victim}__hypertable_trash"' in statement
            )
        # The quoted token disambiguates: '"job_events"' matches the swap
        # statement about job_events itself, never the trash-table name
        # '"job_events__hypertable_trash"' another table's stage runs on.
        if f'"{self._victim}"' not in statement:
            return False
        if self._stage == "after-copy":
            return statement.startswith("ALTER TABLE") and "RENAME TO" in statement
        if self._stage == "after-trash-rename":
            return statement.startswith("ALTER TABLE") and "SET SCHEMA" in statement
        return statement.startswith("INSERT INTO") and "WHERE NOT EXISTS" in statement

    async def execute(self, sql: str, *args: Any) -> str:
        if not self._fired and self._hits(sql):
            self._fired = True
            raise RuntimeError(f"injected crash at the disable swap stage: {self._stage}")
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


_CRASH_MATRIX_SEED = (50, 20, 30)


async def _disable_crash_matrix_case(
    timescale_dsn: str,
    schema: str,
    stage: str,
    victim_table: str,
) -> None:
    """One matrix cell: crash the disable mid-swap on *victim_table* at
    *stage*, then re-run clean and demand the full vanilla shape with
    every row — the structural convergence, never a stranded heap."""
    fresh = "tsfresh_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=50, n_archive=20, n_attempts=30)
        assert set(seeded.values()) == set(_CRASH_MATRIX_SEED)

        proxy = _CrashAtSwapStageConn(conn, stage, victim_table)  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
        with pytest.raises(RuntimeError, match="injected crash"):
            await disable_hypertables(
                proxy, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        assert proxy._fired  # Why: the crash must actually have fired at the stage under test.

        # The re-run converges: the vanilla shape, every row, nothing left.
        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert await _hypertable_names(conn, schema) == set(), (
            f"stage {stage}: the converging re-run must leave zero hypertables"
        )
        # The crashed run's completed swaps stay done (the swap order is
        # jobs_archive, job_attempts_archive, job_events): the re-run
        # converts exactly the victim — by crash convergence or the normal
        # swap — and every table after it in the order.
        order = ("jobs_archive", "job_attempts_archive", "job_events")
        expected_converted = set(order[order.index(victim_table) :])
        assert set(report.converted) == expected_converted, (
            f"stage {stage}: the re-run must convert exactly the crashed "
            f"table and the stragglers after it, got {report.converted}"
        )
        for table, count in seeded.items():
            live = await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"')
            assert live == count, (
                f"stage {stage}: every {table} row must survive the crash and the "
                f"converging re-run ({live} of {count})"
            )
        for orphan in (
            "jobs_archive__restore",
            "job_attempts_archive__restore",
            "job_events__restore",
            "jobs_archive__hypertable_trash",
            "job_attempts_archive__hypertable_trash",
            "job_events__hypertable_trash",
        ):
            left = await conn.fetchval(
                "SELECT to_regclass($1) IS NOT NULL", f'"{schema}"."{orphan}"'
            )
            assert not left, f"stage {stage}: {orphan} must be gone after the re-run"
        staging_left = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{schema}__vanilla".jobs'
        )
        assert not staging_left, f"stage {stage}: the staging schema must be gone"

        # The converged shape is byte-equal to a fresh vanilla migration's.
        await _migrate(conn, fresh)
        for table in ("job_events", "jobs_archive", "job_attempts_archive"):
            disabled_shape = await _shape_of(conn, schema, table)
            fresh_shape = await _shape_of(conn, fresh, table)
            assert disabled_shape == fresh_shape, (
                f"stage {stage}: the converged {table} must be byte-equal to a "
                f"fresh vanilla migration's shape:\nrestored={disabled_shape}\n"
                f"fresh={fresh_shape}"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{fresh}" CASCADE')
        await conn.close()


@pytest.mark.parametrize(
    "stage,victim_table",
    [
        ("after-copy", "job_events"),
        ("after-trash-rename", "job_events"),
        ("after-set-schema", "job_events"),
        ("after-insert", "job_events"),
        ("after-trash-rename", "jobs_archive"),
    ],
)
async def test_disable_crash_at_every_swap_stage_converges(
    timescale_dsn: str, stage: str, victim_table: str
) -> None:
    """The crash matrix: a disable killed at every swap stage converges on
    the re-run to the full vanilla shape with every row.

    The swap is rename-first (the copy is count-verified, the hypertable
    RENAMES to ``{table}__hypertable_trash``, the migration-built table
    moves into the freed name, the rows return from the trash twin-
    verified, and only then is the trash dropped), so after the rename the
    rows exist in TWO places and no order of death loses them. Before any
    ``DROP SCHEMA CASCADE``, the re-run finishes every crashed table's move
    under the same count/twin verification. Pinned here at
    every stage, on the last table of the swap order (job_events, so the
    earlier tables' completions ride along) and on the first (jobs_archive,
    whose retype dependency is the one the old ordering's CASCADE could
    destroy)."""
    await _disable_crash_matrix_case(
        timescale_dsn, f"tsmtx_{new_uuid().hex[:12]}", stage, victim_table
    )


async def test_disable_converges_legacy_drop_before_set_debris(timescale_dsn: str) -> None:
    """Hostile cell the matrix cannot reach by crashing the CURRENT swap:
    the pre-rename-first ordering's DROP-before-SET window (the fix commit's
    B4 state). A schema crashed under the OLD ordering holds no live table,
    no trash, the restore heap stranded with the rows, and the staging
    schema still holding the vanilla table. ``_converge_crashed_swaps``'s
    fourth state must move the staging table in, absorb the heap twin-
    first, and leave the vanilla shape with every row — before any ``DROP
    SCHEMA CASCADE`` can eat the staging table the recovery needs."""
    schema = "tslegacy_" + new_uuid().hex[:12]
    fresh = "tsfresh_" + new_uuid().hex[:12]
    staging = schema + "__vanilla"
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=50, n_archive=20, n_attempts=30)

        # Hand-build the old ordering's debris: the heap copy exists, the
        # hypertable is gone (the legacy drop ran before its set SCHEMA),
        # and the staging schema still holds the vanilla table — exactly
        # the state the rename-first swap makes unreachable but the
        # convergence still documents and must still finish.
        await conn.execute(
            f'CREATE TABLE "{schema}".jobs_archive__restore '
            f'AS SELECT * FROM "{schema}".jobs_archive'
        )
        await conn.execute(f'DROP TABLE "{schema}".jobs_archive')
        await apply_pending(conn, schema=staging)
        live_before = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{schema}".jobs_archive'
        )
        assert not live_before, "the hand-built debris must have no live jobs_archive"

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert "jobs_archive" in report.converted, (
            f"the legacy debris must converge as a converted table, got {report.converted}"
        )
        assert await _hypertable_names(conn, schema) == set(), (
            "the converging run must leave zero hypertables"
        )
        for table, count in seeded.items():
            live = await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"')
            assert live == count, (
                f"every {table} row must survive the legacy debris and the "
                f"converging re-run ({live} of {count})"
            )
        heap_left = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{schema}".jobs_archive__restore'
        )
        assert not heap_left, "the absorbed heap must be gone"
        staging_left = await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{staging}".jobs'
        )
        assert not staging_left, "the staging schema must be gone after the convergence"

        # The converged shape is byte-equal to a fresh vanilla migration's.
        await _migrate(conn, fresh)
        disabled_shape = await _shape_of(conn, schema, "jobs_archive")
        fresh_shape = await _shape_of(conn, fresh, "jobs_archive")
        assert disabled_shape == fresh_shape, (
            f"the converged jobs_archive must be byte-equal to a fresh vanilla "
            f"migration's shape:\nrestored={disabled_shape}\nfresh={fresh_shape}"
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{fresh}" CASCADE')
        await conn.close()


async def test_disable_refuses_vanilla_key_collisions_loudly(timescale_dsn: str) -> None:
    """The one unrecoverable mismatch refuses loudly before any name
    moves: the hypertable's widened uniqueness admits rows (same id,
    different partition-column value) the restored vanilla table's primary
    key cannot hold. The swap refuses to choose which row survives; the
    hypertable is untouched after the refusal."""
    schema = "tsdup_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        # The collision: the same id twice at different finished_at — the
        # widened UNIQUE (id, finished_at) holds both, vanilla's bare
        # PRIMARY KEY (id) cannot hold either of them twice.
        jid = new_uuid()
        await conn.executemany(
            f"""INSERT INTO {schema}.jobs_archive (
                id, actor, queue, payload, status, attempt, max_attempts,
                retry_kind, expire_at, finished_at)
            VALUES ($1, 'a', 'q', '{{}}'::jsonb, 'succeeded', 0, 3, 'transient',
                clock_timestamp() + interval '365 days', clock_timestamp() + ($2 * interval '1 hour'))""",
            [(jid, i) for i in range(2)],
        )
        with pytest.raises(RuntimeError, match="vanilla-key collision"):
            await disable_hypertables(
                conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        # Nothing was mutated: the hypertable is still armed, rows intact.
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == 2
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── The archive orphan preflight ───────────────────────────────────────

#: The crash copies a disable's swap stages, in the order the census reads
#: them: the trash holds the hypertable after its rename, the restore heap
#: holds the verified row copy.
_ARCHIVE_CRASH_COPIES = (
    "jobs_archive__hypertable_trash",
    "jobs_archive__restore",
    "job_attempts_archive__hypertable_trash",
    "job_attempts_archive__restore",
    "job_events__hypertable_trash",
    "job_events__restore",
)


async def _relation_exists(conn: asyncpg.Connection, schema: str, name: str) -> bool:
    return bool(await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", f'"{schema}"."{name}"'))


async def _archive_attempts_fk_validated(conn: asyncpg.Connection, schema: str) -> bool:
    """Whether this schema's ``job_attempts_archive -> jobs_archive``
    foreign key exists and PostgreSQL has validated it."""
    return bool(
        await conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_attempts_archive_job_id_fkey'
              AND n.nspname = $1 AND t.relname = 'job_attempts_archive'
            """,
            schema,
        )
    )


async def _registered_policies(conn: asyncpg.Connection, schema: str) -> set[str]:
    """Every TimescaleDB policy job registered against this schema, as
    ``table:procedure`` so a removal or a swap changes the set."""
    rows = await conn.fetch(
        "SELECT hypertable_name, proc_name FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1",
        schema,
    )
    return {f"{row['hypertable_name']}:{row['proc_name']}" for row in rows}


async def _seed_archived_parent_with_attempt(
    conn: asyncpg.Connection,
    schema: str,
    *,
    finished_at: datetime,
    expire_at: datetime,
) -> Any:
    """One archived parent and its first attempt, the archive family's
    production shape once the conversion has dropped the foreign key.
    Returns the job id."""
    job_id = new_uuid()
    await conn.execute(
        f"""INSERT INTO {schema}.jobs_archive (
            id, actor, queue, payload, max_attempts, retry_kind, status,
            scheduled_at, schedule_to_close, finished_at, archived_at, expire_at)
        VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4, $2, $5)""",
        job_id,
        finished_at,
        finished_at + timedelta(hours=1),
        finished_at,
        expire_at,
    )
    await conn.execute(
        f"""INSERT INTO {schema}.job_attempts_archive
            (job_id, attempt, started_at, finished_at, outcome)
        VALUES ($1, 1, $2, $3, 'succeeded')""",
        job_id,
        finished_at,
        finished_at + timedelta(minutes=1),
    )
    return job_id


async def _crash_copy(
    conn: asyncpg.Connection,
    schema: str,
    *,
    source: str,
    copy: str,
    where: str = "true",
    args: tuple[Any, ...] = (),
) -> None:
    """Hand-build one crash copy: the rows *source* holds that match
    *where*, under the table name the swap stages for it."""
    await conn.execute(
        f'CREATE TABLE "{schema}"."{copy}" AS SELECT * FROM "{schema}"."{source}" WHERE {where}',
        *args,
    )


async def _assert_no_staging_schema(conn: asyncpg.Connection, schema: str) -> None:
    """No vanilla staging scratch schema remains."""
    assert not await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
        f"{schema}__vanilla",
    ), "a disable must not leave the vanilla staging schema behind"


async def _assert_no_disable_debris(conn: asyncpg.Connection, schema: str) -> None:
    """The schema carries no disable crash copy of any kind and no staging
    scratch schema."""
    for copy in _ARCHIVE_CRASH_COPIES:
        assert not await _relation_exists(conn, schema, copy), (
            f"a disable must not create or leave {copy}"
        )
    await _assert_no_staging_schema(conn, schema)


async def test_disable_refuses_the_orphan_the_archive_expiry_sweep_leaves_behind(
    timescale_dsn: str,
) -> None:
    """The real producer path, end to end: the archive expiry sweep deletes
    an expired parent from ``jobs_archive`` and leaves the attempt behind,
    because the conversion dropped the foreign key that would have cascaded.

    The disable must refuse with the exact count and the remediation before
    it removes a policy or renames a table, so the converted schema is
    byte-identical afterwards. Once the orphan is gone the same command
    converges to vanilla with the validated foreign key.
    """
    schema = "tsorph_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        expired = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now - timedelta(hours=1)
        )
        kept = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        policies_before = await _registered_policies(conn, schema)
        assert policies_before, "the conversion must register policies worth preserving"

        swept = await archive_expiry_sweep(conn, schema=schema, batch_size=100)
        assert swept.total_deleted == 1, "the expired parent is the sweep's only work"
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', expired
            )
            == 0
        )
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                expired,
            )
            == 1
        ), "the sweep deletes parents only, so the attempt is now parentless"

        settings = _vanilla_settings(timescale_dsn, schema)
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(conn, schema=schema, settings=settings)
        message = str(refusal.value)
        assert "1 archived job attempt key(s)" in message, message
        assert f'"{schema}".job_attempts_archive' in message
        assert f'DELETE FROM "{schema}"."job_attempts_archive"' in message, (
            "the refusal must carry the live-table remediation"
        )

        # Zero mutation: every hypertable, every policy, the rows as the
        # sweep left them, and no staging or crash-copy relation.
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _registered_policies(conn, schema) == policies_before
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == 1
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts_archive') == 2
        await _assert_no_disable_debris(conn, schema)

        # The documented remedy, then the same command converges.
        await conn.execute(
            f'DELETE FROM "{schema}".job_attempts_archive WHERE job_id = $1', expired
        )
        report = await disable_hypertables(conn, schema=schema, settings=settings)
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        assert await _archive_attempts_fk_validated(conn, schema), (
            "the restored archive foreign key must be validated, never NOT VALID"
        )
        assert (
            await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', kept)
            == 1
        )
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1', kept
            )
            == 1
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_accepts_a_crash_state_whose_parent_survives_in_the_trash(
    timescale_dsn: str,
) -> None:
    """Crash copies hold a split parent-attempt pair: the attempt sits only in
    ``job_attempts_archive__restore`` while its only parent sits in
    ``jobs_archive__hypertable_trash``.

    An asymmetric census that scans attempt crash copies against only the live
    ``jobs_archive`` table would call that attempt parentless and refuse a
    state the same run resolves, so the preflight counts every extant parent
    and attempt copy as one population. The disable then converges with both
    rows live and the foreign key validated.
    """
    schema = "tssplit_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        moved = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        live = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        await _crash_copy(
            conn,
            schema,
            source="job_attempts_archive",
            copy="job_attempts_archive__restore",
            where="job_id = $1",
            args=(moved,),
        )
        await conn.execute(f'DELETE FROM "{schema}".job_attempts_archive WHERE job_id = $1', moved)
        await _crash_copy(
            conn,
            schema,
            source="jobs_archive",
            copy="jobs_archive__hypertable_trash",
            where="id = $1",
            args=(moved,),
        )
        await conn.execute(f'DELETE FROM "{schema}".jobs_archive WHERE id = $1', moved)

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )

        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        assert await _archive_attempts_fk_validated(conn, schema)
        for parent in (moved, live):
            assert (
                await conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', parent
                )
                == 1
            ), "every parent row must survive the absorb and the swaps"
            assert (
                await conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                    parent,
                )
                == 1
            ), "every attempt row must survive the absorb and the swaps"
        for copy in _ARCHIVE_CRASH_COPIES:
            assert not await _relation_exists(conn, schema, copy), f"{copy} must be gone"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_preserves_a_parent_found_only_in_the_pre_rename_restore_copy(
    timescale_dsn: str,
) -> None:
    """A post-copy parent delete followed by a crash must not lose the copy.

    The expiry sweep can delete a parent after the restore heap is copied but
    before the hypertable is renamed. A crash after that rename leaves no live
    parent table, a trash copy without the parent, and a restore heap with the
    only parent row. The effective-population census correctly accepts this
    state, so convergence must preserve that parent through the fresh swap.
    """
    schema = "tsheap_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        parent = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        await _crash_copy(
            conn,
            schema,
            source="jobs_archive",
            copy="jobs_archive__restore",
        )
        await conn.execute(f'DELETE FROM "{schema}".jobs_archive WHERE id = $1', parent)
        await conn.execute(
            f'ALTER TABLE "{schema}".jobs_archive RENAME TO "jobs_archive__hypertable_trash"'
        )

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )

        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        assert await _archive_attempts_fk_validated(conn, schema)
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', parent
            )
            == 1
        ), "the only surviving parent copy must reach the restored vanilla table"
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                parent,
            )
            == 1
        )
        assert not await _relation_exists(conn, schema, "jobs_archive__restore")
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_preserves_archive_rows_expiring_during_row_return(
    timescale_dsn: str,
) -> None:
    """An expiry delete after the trash insert must not fail the restore.

    The restore heap deliberately preserves an archive parent the expiry
    sweep deletes during the copy window. That same guarantee covers the
    row-return statement: the twin-verified absorb must restore the parent
    rather than letting a stale pre-absorb count refuse the disable.
    """
    schema = "tsreturnexpiry_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    hold = _HoldAfterRowReturnConn(disable_conn, schema=schema, table="jobs_archive")
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        now = datetime.now(UTC)
        expired = await _seed_archived_parent_with_attempt(
            setup_conn,
            schema,
            finished_at=now,
            expire_at=now - timedelta(hours=1),
        )
        disable_task = asyncio.create_task(
            disable_hypertables(
                hold,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            swept = await archive_expiry_sweep(setup_conn, schema=schema, batch_size=100)
            assert swept.total_deleted == 1
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            hold.release.set()
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', expired
            )
            == 1
        ), "the restore heap must preserve the expiry-swept parent"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                expired,
            )
            == 1
        )
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == (
            seeded["jobs_archive"] + 1
        )
        assert await setup_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_attempts_archive'
        ) == (seeded["job_attempts_archive"] + 1)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_disable_converges_crash_debris_holding_cascade_deleted_events(
    timescale_dsn: str,
) -> None:
    """The rerun after a crashed disable: the leftover restore heap still
    holds event rows a committed cascade delete removed from the source.

    A disable that died between its pre-lock heap copy and the row return
    leaves exactly the debris crash convergence absorbs. The heap's
    parentless event rows are that cascade's committed artifacts (the
    restored ``job_events -> jobs`` foreign key could never hold them), so
    the absorb must drop them instead of resurrecting them into a
    foreign-key violation that wedges every later run.
    """
    schema = "tscascadedebris_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=20, n_archive=5, n_attempts=5)
        contender_job = new_uuid()
        await _seed_parent_job(conn, schema, contender_job)
        await conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        # The crashed run's restore heap: copied before the contender's
        # cascade committed, so it still holds the two event rows.
        await _crash_copy(conn, schema, source="job_events", copy="job_events__restore")
        await conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job)
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events RENAME TO "job_events__hypertable_trash"'
        )

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )

        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        assert await _archive_attempts_fk_validated(conn, schema)
        event_fk_validated = await conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert event_fk_validated is True, (
            "the event foreign key must restore and validate over the rows the cascade kept"
        )
        assert (
            await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        ), "the cascade's two events must stay deleted while every seeded event survives"
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
                contender_job,
            )
            == 0
        ), "the cascade-deleted events must not resurrect from the restore heap"
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.parametrize(
    "copies",
    [
        ("job_attempts_archive__restore",),
        ("job_attempts_archive__hypertable_trash", "job_attempts_archive__restore"),
    ],
    ids=["restore-copy", "same-key-in-two-copies"],
)
async def test_disable_refuses_a_parentless_attempt_that_only_survives_in_crash_debris(
    timescale_dsn: str, copies: tuple[str, ...]
) -> None:
    """An orphan that lives only in a crash copy is still an orphan: its
    job exists in no parent relation, so absorbing the copy would hand the
    foreign key a parentless row.

    The census counts logical keys, so the same ``(job_id, attempt)`` in
    two copies counts once, and the refusal names every copy holding it and
    the delete against those copies. A live-only delete would be the wrong
    advice here: the live table may not hold the row at all.
    """
    schema = "tsdebris_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        orphan = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        policies_before = await _registered_policies(conn, schema)
        for copy in copies:
            await _crash_copy(
                conn,
                schema,
                source="job_attempts_archive",
                copy=copy,
                where="job_id = $1",
                args=(orphan,),
            )
        await conn.execute(f'DELETE FROM "{schema}".job_attempts_archive WHERE job_id = $1', orphan)
        # No parent anywhere: the live parent row is gone too.
        await conn.execute(f'DELETE FROM "{schema}".jobs_archive WHERE id = $1', orphan)

        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(
                conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        message = str(refusal.value)
        assert "1 archived job attempt key(s)" in message, message
        for copy in copies:
            assert f'"{schema}".{copy}' in message
            assert f'DELETE FROM "{schema}"."{copy}"' in message, (
                "the remediation must delete from the copy that holds the row"
            )
        assert "crashed earlier disable" in message, (
            "the guidance must say the copies are part of the population"
        )

        # Refused before any mutation, with the copies left for the operator.
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _registered_policies(conn, schema) == policies_before
        for copy in copies:
            assert await _relation_exists(conn, schema, copy)
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{copy}"') == 1, (
                f"{copy} must keep the parentless row for the operator to decide on"
            )
        await _assert_no_staging_schema(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.parametrize("fk_state", ["absent", "not-valid"])
async def test_disable_plain_tables_with_an_orphan_refuse_then_restore_a_validated_fk(
    timescale_dsn: str, fk_state: str
) -> None:
    """The stranded state an earlier failed disable produced: all three
    tables are already plain, the archive foreign key is absent or left
    ``NOT VALID``, and one attempt has no parent.

    Neither name-only shape can be trusted: a ``NOT VALID`` constraint
    looks present but has not scanned the table, and an absent one makes
    the ``ADD CONSTRAINT`` raise ForeignKeyViolationError. The preflight
    refuses first, and after the operator removes the row the re-run
    leaves the constraint present and validated, enforcing it against new
    writes.
    """
    schema = "tsplain_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        now = datetime.now(UTC)
        kept = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".job_attempts_archive '
            "DROP CONSTRAINT job_attempts_archive_job_id_fkey"
        )
        orphan = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".job_attempts_archive (job_id, attempt, started_at) '
            "VALUES ($1, 1, $2)",
            orphan,
            now,
        )
        if fk_state == "not-valid":
            # A NOT VALID constraint still enforces new writes, so the
            # parentless row has to be in place before it is added.
            await conn.execute(
                f'ALTER TABLE "{schema}".job_attempts_archive ADD CONSTRAINT '
                "job_attempts_archive_job_id_fkey FOREIGN KEY (job_id) "
                f'REFERENCES "{schema}".jobs_archive (id) ON DELETE CASCADE NOT VALID'
            )

        settings = _vanilla_settings(timescale_dsn, schema)
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(conn, schema=schema, settings=settings)
        message = str(refusal.value)
        assert "1 archived job attempt key(s)" in message, message
        assert f'DELETE FROM "{schema}"."job_attempts_archive"' in message
        assert not await _archive_attempts_fk_validated(conn, schema), (
            "the refusal must not claim the unvalidated key is restored"
        )
        await _assert_no_disable_debris(conn, schema)

        await conn.execute(f'DELETE FROM "{schema}".job_attempts_archive WHERE job_id = $1', orphan)
        import structlog.testing

        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(conn, schema=schema, settings=settings)
        assert report.converted == (), "an already-plain schema restores no table"
        assert report.archive_foreign_key_restored is True, (
            "restoring or validating the archive foreign key must be reported"
        )
        expected_action = "validated" if fk_state == "not-valid" else "created"
        fk_events = [
            e for e in captured if e.get("event") == "hypertable-archive-foreign-key-restored"
        ]
        assert len(fk_events) == 1, captured
        assert fk_events[0]["schema"] == schema
        assert fk_events[0]["constraint"] == "job_attempts_archive_job_id_fkey"
        assert fk_events[0]["action"] == expected_action
        census_stages = [
            e.get("stage")
            for e in captured
            if e.get("event") == "hypertable-disable-archive-census-started"
        ]
        assert census_stages == ["preflight", "final-locked"], captured
        assert await _archive_attempts_fk_validated(conn, schema)
        with structlog.testing.capture_logs() as rerun_captured:
            rerun_report = await disable_hypertables(conn, schema=schema, settings=settings)
        assert rerun_report.converted == ()
        assert rerun_report.archive_foreign_key_restored is False
        assert not any(
            e.get("event") == "hypertable-archive-foreign-key-restored" for e in rerun_captured
        ), rerun_captured
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                f'INSERT INTO "{schema}".job_attempts_archive (job_id, attempt, started_at) '
                "VALUES ($1, 1, $2)",
                new_uuid(),
                now,
            )
        assert (
            await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', kept)
            == 1
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_does_not_skip_the_census_while_an_archive_crash_copy_exists(
    timescale_dsn: str,
) -> None:
    """A validated foreign key on the live table is not enough to fast-path
    past the preflight while an archive crash copy exists: the next run
    absorbs the copy into the live table, so its rows are part of the
    population the constraint will govern.

    Hand-built on an already-plain schema: ``job_attempts_archive`` carries
    the validated key, and one row in ``job_attempts_archive__hypertable_trash``
    has no parent anywhere. The disable must refuse, not skip.
    """
    schema = "tsfast_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        now = datetime.now(UTC)
        kept = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        assert await _archive_attempts_fk_validated(conn, schema)
        await _crash_copy(
            conn,
            schema,
            source="job_attempts_archive",
            copy="job_attempts_archive__hypertable_trash",
        )
        orphan = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".job_attempts_archive__hypertable_trash '
            "(job_id, attempt, started_at) VALUES ($1, 1, $2)",
            orphan,
            now,
        )

        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(
                conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        message = str(refusal.value)
        assert "1 archived job attempt key(s)" in message, message
        assert f'"{schema}".job_attempts_archive__hypertable_trash' in message
        assert f'DELETE FROM "{schema}"."job_attempts_archive__hypertable_trash"' in message

        # Nothing mutated, and the live key the fast path would have trusted
        # is untouched.
        assert await _archive_attempts_fk_validated(conn, schema)
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive__hypertable_trash'
            )
            == 2
        )
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1', kept
            )
            == 1
        )
        await _assert_no_staging_schema(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


class _AwaitedArchiveWriteConn:
    """A forwarding proxy that lands one awaited archive write from a
    second connection at the statement a census window needs it at.

    *when* names that statement:

    * ``after-archive-swap``: the ``job_attempts_archive`` trash RENAME.
      ``jobs_archive`` is already swapped back to plain and populated, so a
      DELETE of one parent row (the archive expiry sweep's own statement)
      creates a parentless attempt past every earlier census; the next one
      is the locked final census.
    * ``during-convergence``: the restore heap's ``LOCK TABLE ... IN ACCESS
      EXCLUSIVE MODE``. Crash convergence is absorbing attempt debris into
      the live table here, and the delete lands after the preflight census
      passed, so the post-convergence census is the one that must see the
      orphan.

    The write is awaited, so it is committed before the disable continues:
    no sleep and no timing luck decides the outcome.
    """

    _WHENS = ("after-archive-swap", "during-convergence")

    def __init__(
        self,
        when: str,
        inner: asyncpg.Connection,
        writer: asyncpg.Connection,
        write_sql: str,
        write_args: tuple[Any, ...],
    ) -> None:
        assert when in self._WHENS
        self._when = when
        self._inner = inner
        self._writer = writer
        self._write_sql = write_sql
        self._write_args = write_args
        self._fired = False

    def _hits(self, statement: str) -> bool:
        if self._when == "after-archive-swap":
            return (
                statement.startswith("ALTER TABLE")
                and "RENAME TO" in statement
                and '"job_attempts_archive"' in statement
            )
        return (
            statement.startswith("LOCK TABLE")
            and '"job_attempts_archive__restore"' in statement
            and "IN ACCESS EXCLUSIVE MODE" in statement
        )

    async def execute(self, sql: str, *args: Any) -> str:
        statement = sql.strip()
        if not self._fired and self._hits(statement):
            self._fired = True
            await self._writer.execute(self._write_sql, *self._write_args)
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_disable_refuses_a_late_orphan_with_the_typed_error(
    timescale_dsn: str,
) -> None:
    """An orphan introduced after the preflight but before the final census
    still gets the typed refusal, not the raw ForeignKeyViolationError the
    old ordering raised after the swaps had committed.

    The proxy deletes one parent row from ``jobs_archive`` (already swapped
    back to plain) exactly when the attempt table's trash rename arrives,
    and awaits the commit before the swap continues. The locked final census
    runs under its lock and must see the row, report the exact count and the
    live remediation, and leave the schema without a foreign key rather
    than half-restored.
    """
    schema = "tslate_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        parent = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )

        proxy = _AwaitedArchiveWriteConn(
            "after-archive-swap",
            conn,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
            writer_conn,
            f'DELETE FROM "{schema}".jobs_archive WHERE id = $1',
            (parent,),
        )
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(
                proxy, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        assert proxy._fired, "the late write must have fired inside the swap"
        message = str(refusal.value)
        assert "1 archived job attempt key(s)" in message, message
        assert f'DELETE FROM "{schema}"."job_attempts_archive"' in message
        assert "plain at this point" in message, (
            "the refusal must say the tables were already restored"
        )

        # The swaps finished, the final census refused, and the constraint
        # was never created over the orphan.
        assert await _hypertable_names(conn, schema) == set()
        assert not await _archive_attempts_fk_validated(conn, schema)
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                parent,
            )
            == 1
        ), "the parentless attempt is the row the refusal is about"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
        await writer_conn.close()


async def test_disable_refuses_a_live_orphan_created_while_crash_debris_is_absorbed(
    timescale_dsn: str,
) -> None:
    """The post-convergence census: crash convergence pulls a crash copy's
    rows into the live archive tables, so the live population the foreign
    key will govern is read again before a fresh swap starts.

    The proxy deletes one expired parent (the archive expiry sweep's own
    statement) from a second connection while the attempt debris is being
    absorbed, which is after the preflight census passed. The disable must
    refuse with the typed error, the exact count, and the live remediation,
    and it must do so before it builds the staging schema or moves a table
    name.
    """
    schema = "tspostconv_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        parent = await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
        await _crash_copy(
            conn,
            schema,
            source="job_attempts_archive",
            copy="job_attempts_archive__restore",
        )

        proxy = _AwaitedArchiveWriteConn(
            "during-convergence",
            conn,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
            writer_conn,
            f'DELETE FROM "{schema}".jobs_archive WHERE id = $1',
            (parent,),
        )
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(
                proxy, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        assert proxy._fired, "the write must have landed during crash convergence"
        message = str(refusal.value)
        assert "1 archived job attempt key(s)" in message, message
        assert f'DELETE FROM "{schema}"."job_attempts_archive"' in message
        assert "live tables now" in message, (
            "the refusal must say the absorbed copies are part of the live tables"
        )
        assert "policies were already removed" in message, (
            "the post-convergence refusal must note that registered policies were already removed"
        )

        # Refused before the staging build and before any swap: the tables
        # are still hypertables and the absorbed copy is gone.
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        await _assert_no_staging_schema(conn, schema)
        assert not await _relation_exists(conn, schema, "job_attempts_archive__restore")
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                parent,
            )
            == 1
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
        await writer_conn.close()


#: Shared SQL alias identifying an archive orphan census query on test proxies.
_ARCHIVE_CENSUS_MARKER = "AS logical_orphans"


class _FinalCensusLockConn:
    """A forwarding proxy that inspects and races the final census's lock.

    The foreign-key restoration's ``LOCK TABLE`` is forwarded first, so the
    transaction holds it when the proxy looks: an observer connection then
    reads ``pg_locks`` for this backend and records which archive relations
    are held in ``ShareRowExclusiveLock``. That is the lock mode ``ALTER
    TABLE ... ADD FOREIGN KEY`` takes for itself, and it conflicts with the
    ``ROW EXCLUSIVE`` every archive write takes.

    ``fetchrow`` also records the transaction state and ``locked_relations``
    seen by every archive orphan census query, so the test proves
    deterministically that the locked final census executes after both locks
    are held rather than hoisted before the transaction.

    With the lock confirmed held, the proxy fires a REAL parentless-attempt
    INSERT from a second connection. The write can only proceed once the
    disable's transaction ends, and by then the foreign key that rejects it
    is in place, so no orphan can land between the census and the
    constraint.
    """

    _ARCHIVE_TABLES: tuple[str, ...] = ("jobs_archive", "job_attempts_archive")

    def __init__(
        self,
        inner: asyncpg.Connection,
        writer: asyncpg.Connection,
        observer: asyncpg.Connection,
        schema: str,
        insert_sql: str,
        insert_args: tuple[Any, ...],
    ) -> None:
        self._inner = inner
        self._writer = writer
        self._observer = observer
        self._schema = schema
        self._insert_sql = insert_sql
        self._insert_args = insert_args
        self._fired = False
        self.locked_relations: list[str] = []
        self.census_observations: list[tuple[bool, list[str]]] = []
        self.writer_task: asyncio.Task[str] | None = None

    async def _fire_writer(self) -> str:
        try:
            await self._writer.execute(self._insert_sql, *self._insert_args)
            return "committed"
        except asyncpg.ForeignKeyViolationError:
            return "foreign-key-violation"

    async def execute(self, sql: str, *args: Any) -> str:
        statement = sql.strip()
        result = await self._inner.execute(sql, *args)
        if (
            not self._fired
            and statement.startswith("LOCK TABLE")
            and "SHARE ROW EXCLUSIVE MODE" in statement
            and f'"{self._schema}"."jobs_archive"' in statement
            and f'"{self._schema}"."job_attempts_archive"' in statement
        ):
            self._fired = True
            pid = await self._inner.fetchval("SELECT pg_backend_pid()")
            rows = await self._observer.fetch(
                """
                SELECT c.relname
                FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE l.pid = $1 AND n.nspname = $2
                  AND l.mode = 'ShareRowExclusiveLock'
                  AND c.relname = ANY($3::text[])
                """,
                pid,
                self._schema,
                self._ARCHIVE_TABLES,
            )
            self.locked_relations = sorted(row["relname"] for row in rows)
            self.writer_task = asyncio.create_task(self._fire_writer())
        return result

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        if _ARCHIVE_CENSUS_MARKER in sql:
            self.census_observations.append(
                (self._inner.is_in_transaction(), list(self.locked_relations))
            )
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_disable_holds_both_archive_tables_locked_against_a_concurrent_writer(
    timescale_dsn: str,
) -> None:
    """Foreign-key restoration locks both archive tables in
    ``SHARE ROW EXCLUSIVE MODE`` across its locked final census and the
    foreign key it creates, so a concurrent archive writer cannot commit a
    parentless attempt in between.

    The proxy inspects ``pg_locks`` while the lock is held, records the lock
    state observed by each archive census, and fires a real
    parentless-attempt INSERT from a second connection. The write queues
    behind the lock and wakes to the restored foreign key rejecting it: the
    constraint was in place before the row could land, and the archive ends
    with a validated key and no parentless row.
    """
    schema = "tslockfk_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    observer_conn = await asyncpg.connect(timescale_dsn)
    proxy: _FinalCensusLockConn | None = None
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        await _seed_archived_parent_with_attempt(
            conn,
            schema,
            finished_at=datetime.now(UTC),
            expire_at=datetime.now(UTC) + timedelta(days=365),
        )
        orphan = new_uuid()
        proxy = _FinalCensusLockConn(
            conn,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
            writer_conn,
            observer_conn,
            schema,
            f'INSERT INTO "{schema}".job_attempts_archive (job_id, attempt, started_at) '
            "VALUES ($1, 1, clock_timestamp())",
            (orphan,),
        )

        await disable_hypertables(
            proxy, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )

        assert proxy._fired, "the foreign-key restoration archive lock must have been reached"
        assert proxy.locked_relations == ["job_attempts_archive", "jobs_archive"], (
            "both archive tables must be held in SHARE ROW EXCLUSIVE MODE across "
            f"the final census and the constraint, got {proxy.locked_relations}"
        )
        assert proxy.census_observations == [
            (False, []),
            (True, ["job_attempts_archive", "jobs_archive"]),
        ], (
            "the preflight census runs unlocked and the locked final census must run "
            "inside the transaction after both archive tables are locked, "
            f"got {proxy.census_observations}"
        )
        assert proxy.writer_task is not None
        outcome = await asyncio.wait_for(proxy.writer_task, 30)
        assert outcome == "foreign-key-violation", (
            "the writer's INSERT must wait out the lock and be rejected by the "
            f"foreign key created inside it, got: {outcome}"
        )
        assert await _archive_attempts_fk_validated(conn, schema)
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                orphan,
            )
            == 0
        ), "the rejected write must not have left a parentless row behind"
        assert await _hypertable_names(conn, schema) == set()
    finally:
        if proxy is not None and proxy.writer_task is not None and not proxy.writer_task.done():
            proxy.writer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await proxy.writer_task
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
        await writer_conn.close()
        await observer_conn.close()


class _CensusCountingConn:
    """A forwarding proxy that counts the archive orphan census queries the
    disable sends, so the cost of the post-convergence check is observable.

    A query is a census when it carries the ``AS logical_orphans`` alias. A
    rename in production stops the count matching and the comparison below
    fails loudly, so the marker cannot rot silently.
    """

    def __init__(self, inner: asyncpg.Connection) -> None:
        self._inner = inner
        self.censuses = 0

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        if _ARCHIVE_CENSUS_MARKER in sql:
            self.censuses += 1
        return await self._inner.fetchrow(sql, *args)

    async def execute(self, sql: str, *args: Any) -> str:
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def _count_disable_archive_censuses(
    conn: asyncpg.Connection,
    dsn: str,
    schema: str,
    *,
    with_attempt_debris: bool,
) -> int:
    """Enable, seed two archived pairs (optionally staged into a crash copy
    for absorption), disable through the counting proxy, and return how many
    archive censuses that disable sent."""
    await _migrate(conn, schema)
    await enable_hypertables(conn, schema=schema, settings=_ts_settings(dsn, schema))
    await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
    now = datetime.now(UTC)
    for _ in range(2):
        await _seed_archived_parent_with_attempt(
            conn, schema, finished_at=now, expire_at=now + timedelta(days=365)
        )
    if with_attempt_debris:
        await _crash_copy(
            conn,
            schema,
            source="job_attempts_archive",
            copy="job_attempts_archive__restore",
        )
    proxy = _CensusCountingConn(conn)
    await disable_hypertables(
        proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
        schema=schema,
        settings=_vanilla_settings(dsn, schema),
    )
    return proxy.censuses


async def test_disable_census_runs_again_only_when_crash_debris_was_absorbed(
    timescale_dsn: str,
) -> None:
    """The post-convergence census is conditional on an actual absorption.

    Two identical disables, one clean and one whose
    ``job_attempts_archive__restore`` copy is absorbed first. Only the
    debris run may send an extra archive census; an unconditional one would
    read both archive tables on every clean disable.
    """
    clean_schema = "tscensus_" + new_uuid().hex[:12]
    debris_schema = "tscensusd_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        clean = await _count_disable_archive_censuses(
            conn, timescale_dsn, clean_schema, with_attempt_debris=False
        )
        debris = await _count_disable_archive_censuses(
            conn, timescale_dsn, debris_schema, with_attempt_debris=True
        )
        assert (clean, debris) == (2, 3), (
            "a clean disable runs only preflight and locked final censuses (2); "
            f"absorbing crash debris adds the post-convergence census (3), got clean={clean}, debris={debris}"
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{clean_schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{debris_schema}" CASCADE')
        await conn.close()


class _WindowWriterConn:
    """A forwarding proxy that opens the absorb's drop window on purpose.

    The serialization claim under test: ``_absorb_orphan_rows``' final
    twin check and its ``DROP TABLE`` share one transaction behind
    ``LOCK TABLE ... IN ACCESS EXCLUSIVE MODE``, so the one writer that could
    otherwise destroy a row silently — a worker transaction that opened
    the orphan before the trash rename and commits after — cannot land a
    commit inside the window. This proxy proves the claim deterministically,
    without any real-world timing luck: when the ``LOCK TABLE`` statement
    for *victim_trash* arrives, it fires a REAL concurrent ``INSERT`` into
    that same table from a SECOND connection (the writer the lock must
    serialize against), racing it against the lock itself. Exactly two
    outcomes are possible, and both prove no row is destroyed silently:

    * the writer commits before the lock is granted → its row is in the
      orphan when the window opens and the twin-guard absorbs it into the
      live table;
    * the lock is granted first → the writer QUEUES behind it (measured
      on 2.30.1/pg18: the holder's in-transaction ``DROP TABLE`` proceeds
      past the queued writer, and the writer wakes at the commit to
      ``relation does not exist``) — its row never landed, and the writer
      KNOWS, loudly.

    Either way the window shut with every row accounted for.
    """

    def __init__(
        self,
        inner: asyncpg.Connection,
        writer_conn: asyncpg.Connection,
        victim_trash: str,
        insert_sql: str,
        insert_args: tuple[Any, ...],
    ) -> None:
        self._inner = inner
        self._writer_conn = writer_conn
        self._victim = victim_trash
        self._insert_sql = insert_sql
        self._insert_args = insert_args
        self._fired = False
        self.writer_task: asyncio.Task[str] | None = None

    async def _fire_writer(self) -> str:
        """The second connection's real INSERT — the row the lock must
        keep out of the drop window (or hand to the twin-guard)."""
        try:
            await self._writer_conn.execute(self._insert_sql, *self._insert_args)
            return "committed"
        except asyncpg.UndefinedTableError:
            # The blocked branch: the writer queued behind the lock, the
            # drop committed, the relation is gone. The row was never
            # landed and the writer holds the error — nothing silent.
            return "relation-gone"

    async def execute(self, sql: str, *args: Any) -> str:
        stmt = sql.lstrip()
        if not self._fired and stmt.startswith("LOCK TABLE") and f'"{self._victim}"' in stmt:
            self._fired = True
            self.writer_task = asyncio.create_task(self._fire_writer())
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_absorb_lock_holds_the_drop_window_shut_against_a_live_writer(
    timescale_dsn: str,
) -> None:
    """The absorb's ``LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`` serialization pin.

    enable -> seed -> disable through a proxy that, the instant the
    absorb's ``LOCK TABLE`` on the trash arrives, fires a real concurrent
    writer INSERT into that trash from a second connection. The window
    the lock owns is the twin-check → DROP pair; the race decides only
    WHICH proof runs (absorbed, or woken by the drop), never whether a
    row can vanish: the trash is gone at the end and every row is
    accounted — live count == seed + (1 iff the writer landed)."""
    schema = "tslock_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=10, n_archive=3, n_attempts=3)

        # The concurrent writer's row: a fresh id in the archive row's
        # own shape, aimed at the trash table the absorb is about to
        # lock and drop.
        writer_id = new_uuid()
        now = datetime.now(UTC)
        insert_sql = f"""INSERT INTO "{schema}".jobs_archive__hypertable_trash (
            id, actor, queue, payload, max_attempts, retry_kind, status,
            scheduled_at, schedule_to_close, finished_at, archived_at, expire_at
        ) VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4, $2, $5)"""
        insert_args = (
            writer_id,
            now,
            now + timedelta(hours=1),
            now,
            now + timedelta(days=365),
        )

        proxy = _WindowWriterConn(
            conn,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
            writer_conn,
            "jobs_archive__hypertable_trash",
            insert_sql,
            insert_args,
        )
        await disable_hypertables(
            proxy, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert proxy._fired, "the LOCK TABLE window must have been reached and opened"
        assert proxy.writer_task is not None
        outcome = await asyncio.wait_for(proxy.writer_task, 30)
        assert outcome in ("committed", "relation-gone"), (
            f"the concurrent writer must either commit before the lock or fail "
            f"with the relation gone, got: {outcome}"
        )
        landed = outcome == "committed"

        # The disable completed: zero hypertables, every orphan gone.
        assert await _hypertable_names(conn, schema) == set()
        for orphan in (
            "jobs_archive__hypertable_trash",
            "jobs_archive__restore",
            "job_attempts_archive__hypertable_trash",
            "job_attempts_archive__restore",
            "job_events__hypertable_trash",
            "job_events__restore",
        ):
            left = await conn.fetchval(
                "SELECT to_regclass($1) IS NOT NULL", f'"{schema}"."{orphan}"'
            )
            assert not left, f"{orphan} must be gone after the disable"

        # Every row accounted, exactly: the seed survived, and the
        # writer's row is in the live table iff its INSERT committed
        # (absorbed by the twin-guard) — never silently destroyed. The
        # per-table census is derived from the writer's own outcome, not
        # from the bare seed: committed → the row landed in the trash the
        # absorb's lock TABLE window was opening on, so the twin-guard
        # moves it into the swapped-in jobs_archive and the live census
        # counts seed + 1 (the absorbed outcome is survival, not an
        # excess row); relation-gone → the drop committed first, the
        # writer woke to the error that proves it, and the row never
        # landed (seed).
        for table, count in seeded.items():
            expected = count + (1 if landed and table == "jobs_archive" else 0)
            live = await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"')
            assert live == expected, (
                f"every {table} row must survive the disable and the concurrent "
                f"writer ({live} of {expected})"
            )
        present = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', writer_id
        )
        assert present == (1 if landed else 0), (
            f"the writer's row must be live iff the writer committed "
            f"(outcome={outcome}, found {present})"
        )
        total = await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive')
        assert total == seeded["jobs_archive"] + (1 if landed else 0), (
            f"live count must be seed + absorbed ({outcome})"
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
        await writer_conn.close()


# ── The census under attack: race window, skip premise, remediation arms ──


class _CensusRaceWriterConn:
    """A forwarding proxy that opens the census's race window on purpose.

    The census is a point-in-time autocommit SELECT; the conversion's DDL
    runs in separate transactions after it. This proxy proves the window
    deterministically, without timing luck: when ``jobs_archive``'s
    ``create_hypertable`` statement arrives — the census LONG committed,
    and the whole ``job_events`` conversion between — it fires a REAL
    concurrent ``INSERT`` of a NULL ``finished_at`` row into the still-
    vanilla archive from a SECOND connection. This is the honest posture,
    pinned, not endorsed: no TaskQ writer can produce that row (every
    production arm stamps ``finished_at``; the only archive INSERT is the
    prune's COPY, gated on non-NULL ``finished_at``; nothing updates the
    archive), so the only writer that can poison the window is direct SQL
    during the enabling deploy — exactly the writer the deploy window's
    documented maintenance-window exclusivity excludes.
    """

    def __init__(self, inner: asyncpg.Connection, writer: asyncpg.Connection, schema: str) -> None:
        self._inner = inner
        self._writer = writer
        self._schema = schema
        self.fired = False

    async def execute(self, sql: str, *args: Any) -> str:
        if (
            not self.fired
            and "create_hypertable" in sql
            and any("jobs_archive" in str(a) for a in args)
        ):
            self.fired = True
            await self._writer.execute(
                f"""INSERT INTO "{self._schema}".jobs_archive (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    scheduled_at, finished_at, archived_at, expire_at)
                VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded',
                    now(), NULL, now(), now() + interval '365 days')""",
                new_uuid(),
            )
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_census_race_window_reenters_the_mid_migrate_data_failure(
    timescale_dsn: str,
) -> None:
    """The census's race window: pinned as REAL, with the recovery.

    The census counts in its own autocommit transaction and every DDL
    statement commits separately, so a NULL ``finished_at`` row written
    between the census and ``jobs_archive``'s ``create_hypertable`` re-
    enters the unguarded failure shape: ``NotNullViolationError`` mid-
    ``migrate_data``, stranding the half-converted schema (``job_events``
    converted, the archive's primary key already dropped). A lock cannot
    close the window — the conversion is deliberately per-statement
    autocommit DDL, so no lock taken at census time can span it — and no
    TaskQ writer can fire it (see the proxy's docstring), so the honest
    posture is the deploy window's documented exclusivity: no writers
    against the schema during the enabling deploy. Pinned here so the
    window's size and the stranded state it produces are FACTS, never
    assumptions — and so the recovery is too: the refusal's own
    remediation, applied to the stranded schema, converges it on the
    re-run (the census counts the table whenever it is still vanilla,
    wrecked or not).
    """
    schema = "tsrace_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    writer = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        # Real volume so the window is the deploy-shaped one (job_events
        # converts whole before the archive's create_hypertable), though
        # the proxy makes the interleaving deterministic at any size.
        parents = [new_uuid() for _ in range(20)]
        await conn.executemany(
            f"""INSERT INTO {schema}.jobs (id, actor, queue, payload, max_attempts,
                retry_kind, status, scheduled_at)
            VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded', now())""",
            [(p,) for p in parents],
        )
        await conn.execute(
            f"""INSERT INTO {schema}.job_events (job_id, occurred_at, kind)
            SELECT p.id, now() - (g || ' minutes')::interval, 'state_change'
            FROM generate_series(1, 2000) g
            JOIN (SELECT id, row_number() OVER (ORDER BY id) - 1 AS n
                  FROM {schema}.jobs) p ON p.n = g % 20"""
        )

        proxy = _CensusRaceWriterConn(conn, writer, schema)
        with pytest.raises(asyncpg.NotNullViolationError, match="finished_at"):
            await enable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_ts_settings(timescale_dsn, schema),
            )
        assert proxy.fired, "the census-race write must have fired inside the window"

        # The unguarded stranded state, exactly: job_events converted whole,
        # the archive's pkey dropped, the poison row inside the table.
        ht = await conn.fetch(
            "SELECT table_name FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            schema,
        )
        assert {r["table_name"] for r in ht} == {"job_events"}
        pkey = await conn.fetchval(
            """SELECT count(*) FROM pg_constraint con
               JOIN pg_class c ON c.oid = con.conrelid
               JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = $1 AND c.relname = 'jobs_archive' AND con.contype = 'p'""",
            schema,
        )
        assert pkey == 0, "the mid-migrate_data failure must have dropped the archive pkey"
        n_null = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.jobs_archive WHERE finished_at IS NULL"
        )
        assert n_null == 1, "the racing writer's poison row must be in the stranded table"

        # The recovery is the refusal's own remediation, applied to the
        # wreck: discard the debris, re-run, and the stragglers convert.
        await conn.execute(f"DELETE FROM {schema}.jobs_archive WHERE finished_at IS NULL")
        report = await enable_hypertables(
            conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
        )
        assert set(report.converted) == {"jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
        await writer.close()


async def test_converted_partition_columns_are_not_null_and_dml_rejects_null(
    ts_conn: asyncpg.Connection,
    ts_schema: str,
) -> None:
    """The already-hypertable skip's premise, probed in the catalogs.

    The census counts only while ``jobs_archive`` is still vanilla; on a
    converted schema it skips. That skip hides a live failure only IF a
    converted schema could carry a NULL partition key. It cannot, twice
    over: ``create_hypertable`` leaves every partition column ``not NULL``
    in ``pg_attribute`` (the archive's nullable ``finished_at`` included —
    the conversion itself tightens the column), and DML into the converted
    table rejects a NULL partition key with ``NotNullViolationError``. The
    skip therefore skips only a schema where the NULL shape is structurally
    impossible.
    """
    nn = await ts_conn.fetch(
        """SELECT c.relname AS tbl, a.attname, a.attnotnull
           FROM pg_attribute a
           JOIN pg_class c ON c.oid = a.attrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = $1
             AND (c.relname, a.attname) IN (
                 ('jobs_archive', 'finished_at'),
                 ('job_attempts_archive', 'started_at'),
                 ('job_events', 'occurred_at'))
             AND a.attnum > 0 AND NOT a.attisdropped""",
        ts_schema,
    )
    got = {r["tbl"]: r["attnotnull"] for r in nn}
    assert got == {
        "jobs_archive": True,
        "job_attempts_archive": True,
        "job_events": True,
    }, f"every converted partition column must be NOT NULL, got {got}"

    # The enforcement backstop: the NULL insert vanilla accepts (the
    # archive mirrors jobs, where finished_at is NULL until terminal) is
    # rejected at dml time on the converted schema.
    with pytest.raises(asyncpg.NotNullViolationError):
        await ts_conn.execute(
            f"""INSERT INTO {ts_schema}.jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                scheduled_at, finished_at, archived_at, expire_at)
            VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded',
                now(), NULL, now(), now() + interval '365 days')""",
            new_uuid(),
        )


async def test_census_absent_table_skip_fails_loudly_downstream(
    timescale_dsn: str,
) -> None:
    """The absent-table census skip never turns a missing schema into a
    silent success.

    In the product path the ordering question is settled by the deploy
    wiring: ``taskq migrate up`` applies pending migrations before
    ``enable_hypertables``, inside the same advisory lock, so the archive
    table always exists when the census runs (the deploy E2E's fresh-schema
    path pins that). The skip only guards a pathological direct caller on
    a schema nothing migrated — and for that caller the DDL path fails
    LOUDLY immediately after (``UndefinedTableError`` on the first
    conversion statement), never a quiet "nothing to do".
    """
    schema = "tsabsent_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        with pytest.raises(asyncpg.UndefinedTableError):
            await enable_hypertables(
                conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
            )
        ht = await conn.fetch(
            "SELECT table_name FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            schema,
        )
        assert ht == [], "nothing may convert on a schema that was never migrated"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_remediation_arms_survive_hostile_debris_and_the_delete_cascades(
    timescale_dsn: str,
    ts_schema: str,
) -> None:
    """Both documented remediations work on the DEBRIS shapes, verified.

    * The UPDATE arm's source can never be NULL: ``archived_at`` is
      ``timestamptz not NULL DEFAULT now()`` since the initial migration,
      so a hand-inserted debris row that omits it defaults it (an explicit
      NULL is a not NULL violation) — there is no archive row on the
      bundled schema whose completion stamps NULL back.
    * The DELETE arm is the vanilla schema's own cascade: at census time
      the attempts FK is still in place, so discarding a debris job takes
      its ``job_attempts_archive`` rows with it — the operator's "discard"
      discards the attempts history too, which is what the word means.
    Either arm leaves the census counting zero and the re-run converts.
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, ts_schema)

        # Hostile debris: omit archived_at entirely (the shape a hand
        # INSERT without the column produces) — it defaults, non-NULL.
        await conn.execute(
            f"""INSERT INTO {ts_schema}.jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                scheduled_at, finished_at, expire_at)
            VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded',
                now(), NULL, now() + interval '365 days')""",
            new_uuid(),
        )
        bad = await conn.fetchval(
            f"SELECT count(*) FROM {ts_schema}.jobs_archive "
            "WHERE finished_at IS NULL AND archived_at IS NULL"
        )
        assert bad == 0, (
            "archived_at NOT NULL DEFAULT now() must keep the UPDATE arm's source non-NULL"
        )
        # And an explicit NULL archived_at is refused outright.
        with pytest.raises(asyncpg.NotNullViolationError):
            await conn.execute(
                f"""INSERT INTO {ts_schema}.jobs_archive (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    scheduled_at, finished_at, archived_at, expire_at)
                VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded',
                    now(), NULL, NULL, now() + interval '365 days')""",
                new_uuid(),
            )

        # The DELETE arm on debris that carries attempts history: the
        # vanilla FK is still in place at census time (the refusal fired
        # before any DDL), so discard cascades.
        debris_id = new_uuid()
        await conn.execute(
            f"""INSERT INTO {ts_schema}.jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                scheduled_at, finished_at, archived_at, expire_at)
            VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded',
                now(), NULL, now(), now() + interval '365 days')""",
            debris_id,
        )
        await conn.execute(
            f"""INSERT INTO {ts_schema}.job_attempts_archive (job_id, attempt, started_at)
            VALUES ($1, 1, now())""",
            debris_id,
        )
        attempts_before = await conn.fetchval(
            f"SELECT count(*) FROM {ts_schema}.job_attempts_archive WHERE job_id = $1", debris_id
        )
        assert attempts_before == 1
        refused = 0
        try:
            await enable_hypertables(
                conn, schema=ts_schema, settings=_ts_settings(timescale_dsn, ts_schema)
            )
        except TimescaleDBUnavailableError:
            refused = 1
        assert refused == 1, "the census must refuse while the debris (and its attempts) exist"
        await conn.execute(f"DELETE FROM {ts_schema}.jobs_archive WHERE finished_at IS NULL")
        attempts_after = await conn.fetchval(
            f"SELECT count(*) FROM {ts_schema}.job_attempts_archive WHERE job_id = $1", debris_id
        )
        assert attempts_after == 0, "discarding the debris job must cascade to its attempts history"

        # Either way the re-run converts: the census counts remaining
        # NULLs only.
        report = await enable_hypertables(
            conn, schema=ts_schema, settings=_ts_settings(timescale_dsn, ts_schema)
        )
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await conn.close()


async def test_disable_round_trip_after_refusal_path_enable(timescale_dsn: str) -> None:
    """The disable mirror on a schema that enabled VIA the refusal: the
    byte-equal convergence holds.

    The refusal-path enable is the same conversion once the census passes;
    the mirror must not be able to tell the difference. migrate -> debris
    -> refused -> the message's UPDATE arm -> enable -> seed -> disable:
    zero hypertables, the vanilla shape byte-equal to a fresh migration's,
    every row present."""
    schema = "tsdisr_" + new_uuid().hex[:12]
    fresh = "tsfresh_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        # Two debris rows, refused loudly, then the documented fix.
        for _ in range(2):
            await conn.execute(
                f"""INSERT INTO {schema}.jobs_archive (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    scheduled_at, finished_at, archived_at, expire_at)
                VALUES ($1, 'a', 'q', '{{}}'::jsonb, 3, 'transient', 'succeeded',
                    now(), NULL, now(), now() + interval '365 days')""",
                new_uuid(),
            )
        with pytest.raises(
            TimescaleDBUnavailableError, match=r"2 row\(s\) whose finished_at is NULL"
        ):
            await enable_hypertables(
                conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
            )
        await conn.execute(
            f"UPDATE {schema}.jobs_archive SET finished_at = archived_at WHERE finished_at IS NULL"
        )

        report = await enable_hypertables(
            conn, schema=schema, settings=_ts_settings(timescale_dsn, schema)
        )
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=50, n_archive=20, n_attempts=30)

        disabled = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(disabled.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        await _migrate(conn, fresh)
        for table in ("job_events", "jobs_archive", "job_attempts_archive"):
            disabled_shape = await _shape_of(conn, schema, table)
            fresh_shape = await _shape_of(conn, fresh, table)
            assert disabled_shape == fresh_shape, (
                f"the refusal-path schema's restored {table} must be byte-equal to a "
                f"fresh vanilla migration's shape:\nrestored={disabled_shape}\nfresh={fresh_shape}"
            )
        for table, count in seeded.items():
            expected = count + (2 if table == "jobs_archive" else 0)
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == expected, (
                "every seeded row plus the two COMPLETED debris rows (the UPDATE "
                "arm keeps them, stamped) must survive the whole round trip"
            )
        # And the remediated debris rows carry no NULLs after all of it.
        assert (
            await conn.fetchval(
                f"SELECT count(*) FROM {schema}.jobs_archive WHERE finished_at IS NULL"
            )
            == 0
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{fresh}" CASCADE')
        await conn.close()


async def test_hypertable_concurrent_index_refuses_without_fallback_and_succeeds_with_directive(
    timescale_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Already-converted hypertable refuses CONCURRENTLY without the opt-in
    directive, succeeds with ``-- taskq:hypertable-fallback=blocking`` (logged
    as downgraded, bounded by ddl_lock_timeout, byte-identical checksum and
    use_transaction=False), and ``disable_hypertables`` preserves the index."""
    import structlog.testing

    from taskq import migrate as migrate_mod
    from taskq.migrate import HypertableConcurrentIndexError, Migration

    schema = "tscic_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    locker = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        real_migrations = discover()
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))

        no_fallback = Migration(
            version="90.30.00_01",
            phase="pre",
            description="archive_actor_idx",
            filename="90.30.00_01_pre_archive_actor_idx.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_actor_queue_idx "
                'ON "{schema}".jobs_archive (actor, queue);\n'
            ),
            use_transaction=False,
            hypertable_fallback_blocking=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real_migrations, no_fallback])

        with pytest.raises(HypertableConcurrentIndexError) as exc_info:
            await apply_pending(conn, schema=schema)
        assert exc_info.value.reason == "timescaledb_hypertable"
        assert exc_info.value.table_name == "jobs_archive"
        assert no_fallback.key not in await migrate_mod.list_applied(conn, schema)

        with_fallback = Migration(
            version="90.30.00_01",
            phase="pre",
            description="archive_actor_idx",
            filename="90.30.00_01_pre_archive_actor_idx.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                "-- taskq:hypertable-fallback=blocking\n"
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_archive_actor_queue_idx "
                'ON "{schema}".jobs_archive (actor, queue);\n'
            ),
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real_migrations, with_fallback])

        # Verify ddl_lock_timeout bounds the downgraded plain index build.
        locker_tx = locker.transaction()
        await locker_tx.start()
        try:
            await locker.execute(f'LOCK TABLE "{schema}".jobs_archive IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(migrate_mod.MigrationLockTimeoutError) as lock_exc:
                async with asyncio.timeout(15):
                    await apply_pending(conn, schema=schema, ddl_lock_timeout=0.5)
            assert lock_exc.value.rolled_back is True
            assert lock_exc.value.prior_preflight_drop_committed is False
            assert "rolled back and nothing was applied" in str(lock_exc.value)
            assert with_fallback.key not in await migrate_mod.list_applied(conn, schema)
        finally:
            await locker_tx.rollback()

        with structlog.testing.capture_logs() as captured:
            applied = await apply_pending(conn, schema=schema)
        assert [m.key for m in applied] == [with_fallback.key]
        assert any(
            e.get("event") == "migration-concurrently-downgraded"
            and e.get("reason") == "timescaledb_hypertable"
            and e.get("table") == "jobs_archive"
            for e in captured
        )
        ledger_row = await conn.fetchrow(
            f'SELECT checksum, use_transaction FROM "{schema}".schema_migrations '
            "WHERE version = $1",
            with_fallback.key,
        )
        assert ledger_row is not None
        assert ledger_row["checksum"] == with_fallback.checksum(schema)
        assert ledger_row["use_transaction"] is False

        idx_valid = await conn.fetchval(
            """
            SELECT ix.indisvalid AND ix.indisready AND ix.indislive
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
            WHERE n.nspname = $1 AND c.relname = 'jobs_archive_actor_queue_idx'
            """,
            schema,
        )
        assert idx_valid is True

        # disable_hypertables rebuilds the staging schema with the same
        # discovered migration set and preserves the new index on plain PG.
        await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert await _hypertable_names(conn, schema) == set()
        preserved = await conn.fetchval(
            """
            SELECT ix.indisvalid AND ix.indisready AND ix.indislive
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
            WHERE n.nspname = $1 AND c.relname = 'jobs_archive_actor_queue_idx'
            """,
            schema,
        )
        assert preserved is True, "disable_hypertables must preserve the new index"
    finally:
        await locker.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_hypertable_concurrent_drop_requires_fallback_and_rolls_back_on_lock_timeout(
    timescale_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``DROP INDEX CONCURRENTLY`` on an already-converted hypertable refuses
    without ``-- taskq:hypertable-fallback=blocking``, rolls back cleanly on
    lock timeout with ``rolled_back=True`` when opted in, and drops the index
    + records the ledger once unlocked."""
    import structlog.testing

    from taskq import migrate as migrate_mod
    from taskq.migrate import HypertableConcurrentIndexError, Migration

    schema = "tscdrop_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    locker = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        real_migrations = discover()
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        await conn.execute(
            f'CREATE INDEX jobs_archive_drop_target_idx ON "{schema}".jobs_archive (actor)'
        )

        no_fallback = Migration(
            version="90.31.00_01",
            phase="post",
            description="drop_archive_actor_idx",
            filename="90.31.00_01_post_drop_archive_actor_idx.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_archive_drop_target_idx;\n'
            ),
            use_transaction=False,
            hypertable_fallback_blocking=False,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real_migrations, no_fallback])

        with pytest.raises(HypertableConcurrentIndexError) as exc_info:
            await apply_pending(conn, schema=schema)
        assert exc_info.value.reason == "timescaledb_hypertable"
        assert exc_info.value.table_name == "jobs_archive"
        assert exc_info.value.index_name == "jobs_archive_drop_target_idx"
        assert no_fallback.key not in await migrate_mod.list_applied(conn, schema)

        with_fallback = Migration(
            version="90.31.00_01",
            phase="post",
            description="drop_archive_actor_idx",
            filename="90.31.00_01_post_drop_archive_actor_idx.sql",
            sql_template=(
                "-- taskq:no-transaction\n"
                "-- taskq:hypertable-fallback=blocking\n"
                'DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_archive_drop_target_idx;\n'
            ),
            use_transaction=False,
            hypertable_fallback_blocking=True,
        )
        monkeypatch.setattr(migrate_mod, "discover", lambda: [*real_migrations, with_fallback])

        locker_tx = locker.transaction()
        await locker_tx.start()
        try:
            await locker.execute(f'LOCK TABLE "{schema}".jobs_archive IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(migrate_mod.MigrationLockTimeoutError) as lock_exc:
                async with asyncio.timeout(15):
                    await apply_pending(conn, schema=schema, ddl_lock_timeout=0.5)
            assert lock_exc.value.rolled_back is True
            assert lock_exc.value.prior_preflight_drop_committed is False
            assert with_fallback.key not in await migrate_mod.list_applied(conn, schema)
        finally:
            await locker_tx.rollback()

        with structlog.testing.capture_logs() as captured:
            applied = await apply_pending(conn, schema=schema)
        assert [m.key for m in applied] == [with_fallback.key]
        assert any(
            e.get("event") == "migration-concurrently-downgraded"
            and e.get("reason") == "timescaledb_hypertable"
            and e.get("table") == "jobs_archive"
            and e.get("index") == "jobs_archive_drop_target_idx"
            for e in captured
        )
        still_present = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = 'jobs_archive_drop_target_idx'
            )
            """,
            schema,
        )
        assert still_present is False
        ledger_row = await conn.fetchrow(
            f'SELECT checksum, use_transaction FROM "{schema}".schema_migrations '
            "WHERE version = $1",
            with_fallback.key,
        )
        assert ledger_row is not None
        assert ledger_row["checksum"] == with_fallback.checksum(schema)
        assert ledger_row["use_transaction"] is False
    finally:
        await locker.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── The archive failure index on a converted hypertable ───────────────────


#: Run the production current-versus-prior failure summary unchanged against
#: both engines: the archive answers it through 01.00.56_01's
#: (status, finished_at) index, and the hypertable must count the same rows its
#: plain-table twin does. The separate database clocks make ``as_of`` unsuitable
#: for cross-engine equality, so parity compares the four count columns.
_FAILURE_WINDOW = timedelta(days=7)
_FAILURE_COUNT_COLUMNS = (
    "current_failed",
    "current_crashed",
    "prior_failed",
    "prior_crashed",
)
_FAILURE_ARCHIVE_IN_WINDOW = 24
_FAILURE_ARCHIVE_CRASHED = _FAILURE_ARCHIVE_IN_WINDOW // 4
_FAILURE_ARCHIVE_BEFORE_WINDOW = 16
_FAILURE_ARCHIVE_SUCCEEDED = 12


async def _seed_failure_archive(conn: asyncpg.Connection, schema: str, *, now: datetime) -> None:
    """Seed the archived failure history the window counts read: failures
    inside the window, failures before it, and succeeded rows inside it that
    the window must exclude."""
    rows: list[tuple[object, ...]] = []
    for index in range(_FAILURE_ARCHIVE_IN_WINDOW):
        finished = now - timedelta(hours=index)
        rows.append(
            (
                new_uuid(),
                "hist.actor",
                "default",
                "crashed" if index % 4 == 0 else "failed",
                finished,
            )
        )
    for index in range(_FAILURE_ARCHIVE_BEFORE_WINDOW):
        finished = now - timedelta(days=20, hours=index)
        rows.append((new_uuid(), "hist.actor", "default", "failed", finished))
    for index in range(_FAILURE_ARCHIVE_SUCCEEDED):
        finished = now - timedelta(hours=index)
        rows.append((new_uuid(), "hist.actor", "default", "succeeded", finished))
    await conn.executemany(
        f"""INSERT INTO "{schema}".jobs_archive
            (id, actor, queue, payload, max_attempts, retry_kind, status,
             scheduled_at, finished_at, archived_at, expire_at)
        VALUES ($1, $2, $3, '{{}}'::jsonb, 3, 'transient', $4,
                $5, $5, $5, now() + interval '365 days')""",
        rows,
    )


async def test_archive_failure_index_applies_to_a_converted_hypertable_and_answers_like_vanilla(
    timescale_dsn: str, pg_dsn: str
) -> None:
    """An already-converted fleet upgrades, answers the windowed failure
    counts exactly as vanilla PostgreSQL does, and keeps the index through a
    later disable.

    The deploy order is the real one: a running TimescaleDB fleet has already
    converted ``jobs_archive`` when the next release's pending migrations
    apply, so 01.00.56_01's concurrent build is refused by the hypertable and
    must take its declared blocking fallback instead of failing the upgrade.
    The index is then built on the parent and every chunk, and the window
    counts over the chunked archive must equal the plain table's. The disable
    round trip is the second half: it moves the migrations' own archive table
    back in and retypes its status column between two schemas' enums, which no
    index definition may stand in the way of.
    """
    import structlog.testing

    schema = "tsfail_" + new_uuid().hex[:12]
    vanilla = "tsvan_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    plain = await asyncpg.connect(pg_dsn)
    try:
        # The fleet as it stands before this release: every migration through
        # the previous round applied, then the hypertable conversion.
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema, target="01.00.55_03")
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        assert "jobs_archive" in await _hypertable_names(conn, schema)
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))

        now = datetime.now(UTC)
        await _seed_failure_archive(conn, schema, now=now)
        await conn.execute(f'ANALYZE "{schema}".jobs_archive')

        with structlog.testing.capture_logs() as captured:
            applied = await apply_pending(conn, schema=schema)
        assert [migration.key for migration in applied] == [
            "01.00.56_01:pre",
            "01.00.57_01:pre",
            "01.00.58_01:pre",
        ]
        assert any(
            entry.get("event") == "migration-concurrently-downgraded"
            and entry.get("reason") == "timescaledb_hypertable"
            and entry.get("table") == "jobs_archive"
            and entry.get("index") == "jobs_archive_status_finished_at_idx"
            for entry in captured
        ), captured
        index_state = await conn.fetchrow(
            """
            SELECT ix.indisvalid AND ix.indisready AND ix.indislive AS usable
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
            WHERE n.nspname = $1 AND c.relname = 'jobs_archive_status_finished_at_idx'
            """,
            schema,
        )
        assert index_state is not None and index_state["usable"] is True, (
            "the blocking fallback must leave a usable index on the hypertable"
        )
        ledger_row = await conn.fetchrow(
            f'SELECT use_transaction FROM "{schema}".schema_migrations WHERE version = $1',
            "01.00.56_01:pre",
        )
        assert ledger_row is not None and ledger_row["use_transaction"] is False, (
            "the downgraded build stays recorded as the file's declared "
            "non-transactional mode, as every hypertable fallback does"
        )

        # The plain-table twin: the same migrations through HEAD on vanilla
        # PostgreSQL, seeded with the same history.
        await plain.execute(f'DROP SCHEMA IF EXISTS "{vanilla}" CASCADE')
        await apply_pending(plain, schema=vanilla)
        await _seed_failure_archive(plain, vanilla, now=now)
        await plain.execute(f'ANALYZE "{vanilla}".jobs_archive')

        hypertable_counts = await conn.fetchrow(_build_failure_summary_sql(schema), _FAILURE_WINDOW)
        vanilla_counts = await plain.fetchrow(_build_failure_summary_sql(vanilla), _FAILURE_WINDOW)
        assert hypertable_counts is not None and vanilla_counts is not None
        assert tuple(hypertable_counts[column] for column in _FAILURE_COUNT_COLUMNS) == tuple(
            vanilla_counts[column] for column in _FAILURE_COUNT_COLUMNS
        ), (
            "the chunked archive answered the failure window differently from "
            f"the plain table: {dict(hypertable_counts)} vs {dict(vanilla_counts)}"
        )
        assert (hypertable_counts["current_failed"], hypertable_counts["current_crashed"]) == (
            _FAILURE_ARCHIVE_IN_WINDOW - _FAILURE_ARCHIVE_CRASHED,
            _FAILURE_ARCHIVE_CRASHED,
        )
        assert (hypertable_counts["prior_failed"], hypertable_counts["prior_crashed"]) == (
            0,
            0,
        ), "failures past twice the window must not be counted"
        assert await list_invalid_indexes(conn, schema) == []

        # The disable round trip: the staging schema's migrations build the
        # index on the staging enum's status column, the table moves in, and
        # the column is retyped to this schema's enum. A definition holding
        # enum literals of either schema cannot be rebuilt there, so the
        # restored table must keep the index and answer the same counts.
        await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert await _hypertable_names(conn, schema) == set()
        restored_state = await conn.fetchrow(
            """
            SELECT ix.indisvalid AS valid
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
            WHERE n.nspname = $1 AND c.relname = 'jobs_archive_status_finished_at_idx'
            """,
            schema,
        )
        assert restored_state is not None and restored_state["valid"] is True, (
            "the disable round trip must restore a valid archive failure index"
        )
        restored_counts = await conn.fetchrow(_build_failure_summary_sql(schema), _FAILURE_WINDOW)
        assert restored_counts is not None
        assert tuple(restored_counts[column] for column in _FAILURE_COUNT_COLUMNS) == tuple(
            vanilla_counts[column] for column in _FAILURE_COUNT_COLUMNS
        ), (
            "the restored plain archive answered the failure window differently "
            f"from the vanilla twin: {dict(restored_counts)} vs {dict(vanilla_counts)}"
        )
    finally:
        await plain.execute(f'DROP SCHEMA IF EXISTS "{vanilla}" CASCADE')
        await plain.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── Hypertable DDL deadlock recovery and lock ordering ────────────────────


def _deadlock_error(detail: str | None = None) -> asyncpg.DeadlockDetectedError:
    exc = asyncpg.DeadlockDetectedError("deadlock detected")
    if detail is not None:
        exc.detail = detail
    return exc


def _is_swap_rename(sql: str, schema: str, table: str) -> bool:
    statement = sql.strip()
    return (
        statement.startswith("ALTER TABLE")
        and "RENAME TO" in statement
        and f'"{schema}"."{table}"' in statement
    )


class _DeadlockFaultConn:
    """A forwarding proxy that injects deterministic exceptions at a statement
    boundary, raising before the statement reaches the server."""

    def __init__(
        self,
        inner: asyncpg.Connection,
        *,
        predicate: Callable[[str], bool],
        failures: int,
        exception_factory: Callable[[], BaseException] | None = None,
    ) -> None:
        self._inner = inner
        self._predicate = predicate
        self._failures_left = failures
        self._exception_factory: Callable[[], BaseException] = exception_factory or _deadlock_error
        self.matched = 0
        self.raised: list[BaseException] = []

    async def execute(self, sql: str, *args: Any) -> str:
        if self._predicate(sql):
            self.matched += 1
            if self._failures_left > 0:
                self._failures_left -= 1
                exc = self._exception_factory()
                self.raised.append(exc)
                raise exc
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _HoldBeforeLockConn:
    """Pause before executing the swap's ``LOCK TABLE`` statement."""

    def __init__(self, inner: asyncpg.Connection, *, schema: str, table: str) -> None:
        self._inner = inner
        self._schema = schema
        self._table = table
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def execute(self, sql: str, *args: Any) -> str:
        statement = sql.strip()
        if statement.startswith("LOCK TABLE") and f'"{self._schema}"."{self._table}"' in statement:
            self.reached.set()
            await self.release.wait()
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _BoundaryRaceConn:
    """Park at one statement boundary and record the whole statement stream.

    *hold_predicate* names the seam a race must land on: the first matching
    statement signals ``reached`` and parks until ``release``, while every
    forwarded statement lands in ``statements`` so a test can also assert
    what the disable did and did not execute.
    """

    def __init__(
        self,
        inner: asyncpg.Connection,
        *,
        hold_predicate: Callable[[str], bool],
    ) -> None:
        self._inner = inner
        self._hold_predicate = hold_predicate
        self.reached = asyncio.Event()
        self.release = asyncio.Event()
        self.statements: list[str] = []
        self._fired = False

    async def execute(self, sql: str, *args: Any) -> str:
        statement = sql.strip()
        self.statements.append(statement)
        if not self._fired and self._hold_predicate(statement):
            self._fired = True
            self.reached.set()
            await self.release.wait()
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        statement = sql.strip()
        self.statements.append(statement)
        if not self._fired and self._hold_predicate(statement):
            self._fired = True
            self.reached.set()
            await self.release.wait()
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        statement = sql.strip()
        self.statements.append(statement)
        if not self._fired and self._hold_predicate(statement):
            self._fired = True
            self.reached.set()
            await self.release.wait()
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        statement = sql.strip()
        self.statements.append(statement)
        if not self._fired and self._hold_predicate(statement):
            self._fired = True
            self.reached.set()
            await self.release.wait()
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _HoldBeforeRowReturnConn:
    """Pause after the metadata swap commits, before rows return from trash."""

    def __init__(self, inner: asyncpg.Connection, *, schema: str, table: str) -> None:
        self._inner = inner
        self._schema = schema
        self._table = table
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    def _is_row_return(self, statement: str) -> bool:
        return (
            statement.startswith(f'INSERT INTO "{self._schema}"."{self._table}"')
            and f'FROM "{self._schema}"."{self._table}__hypertable_trash"' in statement
        )

    async def execute(self, sql: str, *args: Any) -> str:
        statement = sql.strip()
        if self._is_row_return(statement):
            self.reached.set()
            await self.release.wait()
        return await self._inner.execute(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _HoldAfterRowReturnConn(_HoldBeforeRowReturnConn):
    """Pause after the trash rows return, before twin-verified absorption."""

    async def execute(self, sql: str, *args: Any) -> str:
        result = await self._inner.execute(sql, *args)
        if self._is_row_return(sql.strip()):
            self.reached.set()
            await self.release.wait()
        return result


class _HoldAfterFinalAnchorSeqReadConn:
    """Arm at the ``job_events`` row return, then pause after the behavior
    restore's final anchor has read the live sequence state and before its
    ``setval`` -- the read-to-setval gap inside the anchor's ``SHARE ROW
    EXCLUSIVE`` transaction that a writer must not be able to commit
    through on an empty restored table.

    Arming at the row return skips the two earlier identical-shaped reads
    inside the swap transaction (its source ``max(id)`` and its own
    anchor's sequence-state read), so the hold lands on the final anchor's
    sequence-state read and nowhere else."""

    def __init__(self, inner: asyncpg.Connection, *, schema: str) -> None:
        self._inner = inner
        self._seq_state_read = f'SELECT last_value, is_called FROM "{schema}".job_events_id_seq'
        self._row_return_prefix = f'INSERT INTO "{schema}"."job_events"'
        self._row_return_source = f'FROM "{schema}"."job_events__hypertable_trash"'
        self._armed = False
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def execute(self, sql: str, *args: Any) -> str:
        result = await self._inner.execute(sql, *args)
        statement = sql.strip()
        if (
            not self._armed
            and statement.startswith(self._row_return_prefix)
            and self._row_return_source in statement
        ):
            self._armed = True
        return result

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        result = await self._inner.fetchrow(sql, *args)
        if self._armed and sql.strip() == self._seq_state_read:
            self._armed = False
            self.reached.set()
            await self.release.wait()
        return result

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _HoldAfterSetSchemaConn:
    """A forwarding proxy that pauses the swap transaction right after the
    staging table's ``SET SCHEMA`` statement has executed and before its next
    statement (the sequence anchor)."""

    def __init__(self, inner: asyncpg.Connection, *, schema: str, table: str) -> None:
        self._inner = inner
        self._staging = f"{schema}__vanilla"
        self._table = table
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def execute(self, sql: str, *args: Any) -> str:
        result = await self._inner.execute(sql, *args)
        statement = sql.strip()
        if (
            statement.startswith("ALTER TABLE")
            and "SET SCHEMA" in statement
            and f'"{self._staging}"."{self._table}"' in statement
        ):
            self.reached.set()
            await self.release.wait()
        return result

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._inner.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._inner.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def _enable_for_disable_test(
    conn: asyncpg.Connection,
    dsn: str,
    schema: str,
    *,
    n_events: int = 20,
    n_archive: int = 5,
    n_attempts: int = 5,
) -> dict[str, int]:
    await _migrate(conn, schema)
    await enable_hypertables(conn, schema=schema, settings=_ts_settings(dsn, schema))
    await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
    return await _seed_history(
        conn, schema, n_events=n_events, n_archive=n_archive, n_attempts=n_attempts
    )


async def _chunk_relations(
    conn: asyncpg.Connection, schema: str, table: str
) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = $1 AND hypertable_name = $2 ORDER BY chunk_name",
        schema,
        table,
    )
    return [(str(row["chunk_schema"]), str(row["chunk_name"])) for row in rows]


async def _assert_matches_fresh_vanilla(conn: asyncpg.Connection, schema: str) -> None:
    fresh = "tsfresh_" + new_uuid().hex[:12]
    try:
        await _migrate(conn, fresh)
        for table in ("job_events", "jobs_archive", "job_attempts_archive"):
            restored = await _shape_of(conn, schema, table)
            vanilla = await _shape_of(conn, fresh, table)
            assert restored == vanilla, (
                f"the restored {table} must be byte-equal to a fresh vanilla migration's shape:\n"
                f"restored={restored}\nfresh={vanilla}"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{fresh}" CASCADE')


async def test_disable_lock_order_waits_on_parent_jobs_before_job_events(
    timescale_dsn: str,
) -> None:
    """Canonical parent-first lock order under a live jobs writer/delete.

    The competitor holds a ``jobs`` row lock and a cascading ``DELETE FROM
    jobs`` on its connection while the disable reaches the ``job_events``
    metadata swap. The disable must wait for ``AccessExclusiveLock`` on
    ``jobs`` before requesting any lock on ``job_events`` or its chunks;
    both then complete with zero deadlocks, exact surviving rows, and the
    byte-equal vanilla shape."""
    schema = "tslockorder_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    contender = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        # The contender deletes a job with a live attempt row and two event
        # rows: both cascade over job_events while the disable's pre-lock row
        # copy already holds them, the exact production race the swap's
        # copy-window semantics must survive.
        contender_job = new_uuid()
        await _seed_parent_job(setup_conn, schema, contender_job)
        await setup_conn.execute(
            f"""INSERT INTO "{schema}".job_attempts (job_id, attempt, started_at,
                finished_at, outcome, metadata)
            VALUES ($1, 1, now(), now() + interval '1 minute', 'succeeded', '{{}}'::jsonb)""",
            contender_job,
        )
        await setup_conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        event_chunks = await _chunk_relations(setup_conn, schema, "job_events")
        assert event_chunks, "the fixture must have a real job_events chunk"
        chunk_oids = {
            await setup_conn.fetchval(
                "SELECT to_regclass($1)::oid", f'"{chunk_schema}"."{chunk_name}"'
            )
            for chunk_schema, chunk_name in event_chunks
        }
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")

        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                async with contender.transaction():
                    await contender.execute(
                        f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE', contender_job
                    )
                    await contender.execute(
                        f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job
                    )
                    await wait_for_lock_waiter(
                        setup_conn,
                        query_fragment="LOCK TABLE",
                        schema=schema,
                        timeout_s=30,
                    )
                    locks = await setup_conn.fetch(
                        """
                        SELECT l.relation, l.mode, l.granted, c.relname, n.nspname
                        FROM pg_locks l
                        LEFT JOIN pg_class c ON c.oid = l.relation
                        LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE l.pid = $1 AND l.relation IS NOT NULL
                        """,
                        pid_disable,
                    )
                    assert any(
                        row["nspname"] == schema
                        and row["relname"] == "jobs"
                        and row["mode"] == "AccessExclusiveLock"
                        and not row["granted"]
                        for row in locks
                    ), f"the disable must wait for AccessExclusiveLock on jobs: {locks}"
                    held_on_events = [
                        row
                        for row in locks
                        if row["granted"]
                        and row["mode"] == "AccessExclusiveLock"
                        and (
                            (row["nspname"] == schema and row["relname"] == "job_events")
                            or row["relation"] in chunk_oids
                        )
                    ]
                    assert held_on_events == [], (
                        "while waiting on jobs the disable must hold no AccessExclusiveLock "
                        f"on job_events or its chunks: {held_on_events}"
                    )
                report = await asyncio.wait_for(disable_task, 60)
            finally:
                if not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task

        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ], "the ordered flow must complete with zero deadlock retries"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs') == 10
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1',
                contender_job,
            )
            == 0
        ), "the executed cascading delete must remove the contender's attempt row"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
                contender_job,
            )
            == 0
        ), "the committed cascade must remove the contender's event rows"
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        ), "the cascaded events must die with their job while every seeded event survives"
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive')
            == seeded["jobs_archive"]
        )
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts_archive')
            == seeded["job_attempts_archive"]
        )
        await _assert_matches_fresh_vanilla(setup_conn, schema)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await contender.close()


async def test_disable_lock_order_waits_on_archive_chunk_before_indexes(
    timescale_dsn: str,
) -> None:
    """Archive chunk heap-before-index lock order under a concurrent
    ``SHARE UPDATE EXCLUSIVE`` (ANALYZE-shaped) holder.

    The holder locks a real ``jobs_archive`` chunk in
    ``SHARE UPDATE EXCLUSIVE MODE``. The disable waits for
    ``AccessExclusiveLock`` on the chunk while holding none on the chunk's
    indexes; once the holder releases, the disable completes cleanly with
    exact rows and zero debris."""
    schema = "tschunkorder_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    holder = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        chunks = await _chunk_relations(setup_conn, schema, "jobs_archive")
        assert chunks, "the fixture must have a real archive chunk"
        chunk_schema, chunk_name = chunks[0]
        chunk_oid = await setup_conn.fetchval(
            "SELECT to_regclass($1)::oid", f'"{chunk_schema}"."{chunk_name}"'
        )
        index_oids = {
            int(row["indexrelid"])
            for row in await setup_conn.fetch(
                "SELECT indexrelid FROM pg_index WHERE indrelid = $1", chunk_oid
            )
        }
        assert index_oids, "the archive chunk must carry its migrated indexes"
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")

        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                async with holder.transaction():
                    await holder.execute(
                        f'LOCK TABLE "{chunk_schema}"."{chunk_name}" IN SHARE UPDATE EXCLUSIVE MODE'
                    )
                    await wait_for_lock_waiter(
                        setup_conn,
                        query_fragment=["LOCK TABLE", f'"{schema}"."jobs_archive"'],
                        schema=schema,
                        timeout_s=30,
                    )
                    locks = await setup_conn.fetch(
                        """
                        SELECT l.relation, l.mode, l.granted
                        FROM pg_locks l
                        WHERE l.pid = $1 AND l.relation IS NOT NULL
                        """,
                        pid_disable,
                    )
                    assert any(
                        row["relation"] == chunk_oid
                        and row["mode"] == "AccessExclusiveLock"
                        and not row["granted"]
                        for row in locks
                    ), f"the disable must wait on the archive chunk heap: {locks}"
                    touched_indexes = [row for row in locks if row["relation"] in index_oids]
                    assert touched_indexes == [], (
                        "the chunk heap must be the first contention point, before any chunk "
                        f"index lock: {touched_indexes}"
                    )
                report = await asyncio.wait_for(disable_task, 60)
            finally:
                if not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task

        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await holder.close()


async def test_disable_recovers_from_real_postgresql_deadlock(
    timescale_dsn: str,
) -> None:
    """A real PostgreSQL ``40P01`` on the swap transaction is retried cleanly.

    Connection B holds ``SHARE UPDATE EXCLUSIVE`` on a real ``job_events``
    chunk. Connection A, with a short ``deadlock_timeout``, runs the disable
    and blocks on that chunk after holding ``jobs``; B then requests
    ``ACCESS SHARE`` on ``jobs``, forming a real deadlock cycle that aborts
    A's swap transaction. A retries and succeeds once B releases, emitting
    the structured retry warning and leaving exact rows with zero debris."""
    schema = "tsdeadlock_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    holder = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        chunks = await _chunk_relations(setup_conn, schema, "job_events")
        assert chunks, "the fixture must have a real job_events chunk"
        chunk_schema, chunk_name = chunks[0]
        await disable_conn.execute("SET deadlock_timeout = '50ms'")
        await holder.execute("SET deadlock_timeout = '5s'")
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")

        holder_tx = holder.transaction()
        await holder_tx.start()
        holder_rolled_back = False
        holder_request: asyncio.Task[str] | None = None
        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                await holder.execute(
                    f'LOCK TABLE "{chunk_schema}"."{chunk_name}" IN SHARE UPDATE EXCLUSIVE MODE'
                )
                await wait_for_lock_waiter(
                    setup_conn,
                    query_fragment="LOCK TABLE",
                    schema=schema,
                    timeout_s=30,
                )
                held = await setup_conn.fetch(
                    """
                    SELECT l.mode, l.granted, c.relname, n.nspname
                    FROM pg_locks l
                    JOIN pg_class c ON c.oid = l.relation
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE l.pid = $1
                    """,
                    pid_disable,
                )
                assert any(
                    row["nspname"] == schema
                    and row["relname"] == "jobs"
                    and row["mode"] == "AccessExclusiveLock"
                    and row["granted"]
                    for row in held
                ), f"the disable must hold jobs before waiting on the chunk: {held}"
                assert any(
                    row["nspname"] == chunk_schema
                    and row["relname"] == chunk_name
                    and row["mode"] == "AccessExclusiveLock"
                    and not row["granted"]
                    for row in held
                ), f"the disable must wait on the real job_events chunk: {held}"
                holder_request = asyncio.create_task(
                    holder.execute(f'LOCK TABLE "{schema}"."jobs" IN ACCESS SHARE MODE')
                )
                await asyncio.wait_for(holder_request, 30)
                await holder_tx.rollback()
                holder_rolled_back = True
                report = await asyncio.wait_for(disable_task, 60)
            finally:
                if holder_request is not None and not holder_request.done():
                    holder_request.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await holder_request
                if not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task
                if not holder_rolled_back:
                    with contextlib.suppress(Exception):
                        await holder_tx.rollback()

        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1, f"one deadlock victim should produce one retry: {retries}"
        retry = retries[0]
        assert retry.get("log_level") == "warning"
        assert retry["operation"] == "swap_table_metadata"
        assert retry["schema"] == schema
        assert retry["table"] == "job_events"
        assert retry["attempt"] == 1
        assert retry["max_attempts"] == 3
        assert isinstance(retry["backoff_seconds"], float)
        assert retry.get("detail"), "the real server deadlock detail must be carried"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await holder.close()


async def test_disable_blocks_job_events_insert_until_anchored_swap_commits(
    timescale_dsn: str,
) -> None:
    """The sequence-anchor publication race is closed by the atomic swap.

    The disable pauses immediately after ``SET SCHEMA`` inside the metadata
    transaction and launches a concurrent ``INSERT INTO job_events``. The
    insert blocks on the held lock instead of receiving ``id = 1``; after the
    anchor and commit it gets an id strictly past the historical maximum and
    every historical and concurrent row survives with distinct ids."""
    schema = "tsanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        historical_ids = [
            int(row["id"])
            for row in await setup_conn.fetch(f'SELECT id FROM "{schema}".job_events ORDER BY id')
        ]
        assert historical_ids and max(historical_ids) >= 1
        max_before = max(historical_ids)
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        proxy = _HoldAfterSetSchemaConn(disable_conn, schema=schema, table="job_events")
        disable_task = asyncio.create_task(
            disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        writer_task: asyncio.Task[Any] | None = None
        try:
            await asyncio.wait_for(proxy.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )
            await wait_for_lock_waiter(
                setup_conn,
                query_fragment="INSERT INTO",
                schema=schema,
                timeout_s=30,
            )
            assert not writer_task.done(), (
                "the concurrent insert must block until the anchored swap commits"
            )
            proxy.release.set()
            report = await asyncio.wait_for(disable_task, 60)
            new_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            proxy.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert new_id > max_before, (
            f"the concurrent insert must get an id past the trash maximum {max_before}, got {new_id}"
        )
        assert new_id != 1, "the moved-in staging sequence must never publish id = 1"
        rows = await setup_conn.fetch(f'SELECT id FROM "{schema}".job_events ORDER BY id')
        ids = [int(row["id"]) for row in rows]
        assert len(ids) == len(set(ids)) == seeded["job_events"] + 1
        assert set(historical_ids) < set(ids)
        assert new_id in ids
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_disable_sequence_anchor_covers_events_only_in_restore_heap(
    timescale_dsn: str,
) -> None:
    """The swap sequence anchor must cover heap-only rows as well as trash.

    The event TTL sweep can delete the newest source event after the restore
    heap is copied. A concurrent insert between the swap commit and heap
    absorption must not reuse that event's id: the twin guard keys on id, so
    reuse would silently discard the historical heap row as the new row's
    supposed twin.
    """
    schema = "tsheapanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    copy_hold = _HoldBeforeLockConn(disable_conn, schema=schema, table="job_events")
    return_hold = _HoldBeforeRowReturnConn(copy_hold, schema=schema, table="job_events")
    disable_task: asyncio.Task[HypertableReport] | None = None
    writer_task: asyncio.Task[Any] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        disable_task = asyncio.create_task(
            disable_hypertables(
                return_hold,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(copy_hold.reached.wait(), 60)
            # The production event TTL sweep issues this same delete after the
            # heap copy; the source's newest id now exists only in that heap.
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id
            )
            copy_hold.release.set()
            await asyncio.wait_for(return_hold.reached.wait(), 60)
            trash_max = int(
                await setup_conn.fetchval(
                    f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
                )
            )
            assert trash_max < heap_only_id
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            writer_id = int(await asyncio.wait_for(writer_task, 30))
            assert writer_id > trash_max
            return_hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            copy_hold.release.set()
            return_hold.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert writer_id != heap_only_id, (
            "the concurrent insert must not reuse the heap-only historical event's id"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        copy_hold.release.set()
        return_hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


@pytest.mark.parametrize("remaining_events", [1, 0], ids=["rows-remain", "empty-after-retention"])
async def test_disable_sequence_covers_ids_deleted_before_the_copy(
    timescale_dsn: str, remaining_events: int
) -> None:
    """Retention before a disable must not let the restored sequence go backward.

    The source sequence remembers allocations even after their rows are gone.
    Anchoring only to the rows left in the two copies reissues those deleted IDs,
    including IDs the event-prune watermark already reports as deleted.
    """
    schema = "tsallocatedanchor_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=5)
        highest_allocated_id = int(
            await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        )
        await conn.execute(f'DELETE FROM "{schema}".job_events WHERE id > $1', remaining_events)
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        new_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )

        assert new_id > highest_allocated_id, (
            "the restored sequence must cover IDs allocated before retention deleted their rows"
        )
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == (
            remaining_events + 1
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.parametrize(
    ("source_is_plain", "in_caller_transaction"),
    [(False, False), (True, False), (True, True)],
    ids=["hypertable", "plain", "plain-caller-transaction"],
)
async def test_disable_sequence_covers_a_legacy_uncalled_position_on_an_empty_source(
    timescale_dsn: str,
    source_is_plain: bool,
    in_caller_transaction: bool,
) -> None:
    """An empty source's uncalled legacy anchor is not a fresh sequence.

    The former empty-table anchor could persist ``setval(last_value, false)``
    after retention removed every restored row. A later disable must carry
    that position forward over either a hypertable or an already-plain source.
    """
    schema = "tslegacyuncalled_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=0)
        if source_is_plain:
            await disable_hypertables(
                conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        legacy_anchor = 17
        await conn.execute(
            "SELECT setval($1::regclass, $2, false)",
            f'"{schema}".job_events_id_seq',
            legacy_anchor,
        )
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        async def disable_and_insert() -> int:
            await disable_hypertables(
                conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
            return int(
                await conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )

        if in_caller_transaction:
            async with conn.transaction():
                new_id = await disable_and_insert()
        else:
            new_id = await disable_and_insert()

        assert new_id > legacy_anchor, (
            "an uncalled legacy position above one must remain a forward-only ceiling"
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_recovery_sequence_covers_a_legacy_uncalled_position_on_a_trash_copy(
    timescale_dsn: str,
) -> None:
    """Crash convergence must advance past an uncalled legacy trash anchor.

    Retention can leave the retired sequence at ``setval(N, false)`` after
    emptying its trash. Treating that position as fresh restarts the live
    table at ID 1 and reissues IDs the prune watermark already passed.
    """
    schema = "tslegacytrash_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=0)
        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        # Crash debris: a plain live (empty) event table plus the trash a
        # legacy swap left behind, its retired id sequence parked at the
        # uncalled legacy empty-table anchor.
        await conn.execute(
            f'CREATE TABLE "{schema}".job_events__hypertable_trash '
            f'AS SELECT * FROM "{schema}".job_events WHERE false'
        )
        await conn.execute(f'CREATE SEQUENCE "{schema}".job_events_id_seq__hypertable_trash')
        await conn.execute(
            f'ALTER SEQUENCE "{schema}".job_events_id_seq__hypertable_trash '
            f'OWNED BY "{schema}".job_events__hypertable_trash.id'
        )
        legacy_anchor = 17
        await conn.execute(
            "SELECT setval($1::regclass, $2, false)",
            f'"{schema}".job_events_id_seq__hypertable_trash',
            legacy_anchor,
        )
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        new_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )

        assert new_id > legacy_anchor, (
            "an uncalled legacy trash position above one must remain a forward-only ceiling"
        )
        assert not await _relation_exists(conn, schema, "job_events_id_seq__hypertable_trash"), (
            "convergence must drop the retired sequence with its trash"
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_recovers_renamed_back_trash_with_freed_event_sequence(
    timescale_dsn: str,
) -> None:
    """Legacy rename-back recovery must read the owned sequence after name freeing.

    A crash after renaming ``job_events`` to its trash and freeing its vanilla
    names leaves the hypertable's owned sequence renamed to
    ``job_events_id_seq__hypertable_trash``. Renaming the table back does not
    rename that sequence, so the subsequent swap must discover the owned
    sequence from the catalogs, preserve its allocated ceiling across deleted
    rows, and leave no trash table or sequence debris behind.
    """
    schema = "tsrenamebackseq_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=5)
        highest_allocated_id = int(
            await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        )
        # Delete the newest row so max(id) sits strictly below the sequence's
        # allocated ceiling, proving the renamed sequence itself is read.
        await conn.execute(f'DELETE FROM "{schema}".job_events WHERE id = $1', highest_allocated_id)
        expected_rows = [
            (int(row["id"]), row["job_id"], row["kind"], row["detail"])
            for row in await conn.fetch(
                f'SELECT id, job_id, kind, detail FROM "{schema}".job_events ORDER BY id ASC'
            )
        ]
        assert len(expected_rows) == 4
        assert expected_rows[-1][0] < highest_allocated_id
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        # Reproduce the legacy crash state after the trash rename and name
        # freeing, before the staging table moves into place.
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events RENAME TO job_events__hypertable_trash'
        )
        await timescale_mod._free_vanilla_names(  # pyright: ignore[reportPrivateUsage]  # Why: reproduces the exact legacy crash state after name freeing.
            conn, schema, "job_events__hypertable_trash"
        )
        assert not await _relation_exists(conn, schema, "job_events_id_seq")
        assert await _relation_exists(conn, schema, "job_events_id_seq__hypertable_trash")

        report = await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        assert "job_events" in report.converted
        assert not await timescale_mod._is_hypertable(  # pyright: ignore[reportPrivateUsage]  # Why: verifies the recovered table is plain vanilla.
            conn, schema, "job_events"
        )

        restored_rows = [
            (int(row["id"]), row["job_id"], row["kind"], row["detail"])
            for row in await conn.fetch(
                f'SELECT id, job_id, kind, detail FROM "{schema}".job_events ORDER BY id ASC'
            )
        ]
        assert restored_rows == expected_rows

        new_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )
        assert new_id > highest_allocated_id, (
            "post-disable inserts must continue past allocations recorded on the "
            "freed trash sequence"
        )

        leftover_debris = await conn.fetch(
            """
            SELECT c.relname, c.relkind
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND (c.relname LIKE '%__hypertable_trash%' OR c.relname LIKE '%__restore%')
            """,
            schema,
        )
        assert leftover_debris == []
        assert await _relation_exists(conn, schema, "job_events_id_seq")
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_crash_convergence_anchors_sequence_before_absorbing_heap(
    timescale_dsn: str,
) -> None:
    """Legacy crash debris must not publish a heap-only id during recovery.

    A crashed earlier disable can leave the plain live table, trash, and a
    restore heap whose newest id the old swap never included in its anchor.
    Convergence must raise that anchor before absorbing the heap, or a
    concurrent writer reuses the id and the twin guard drops the old event.
    """
    schema = "tscrashedanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    first_task: asyncio.Task[HypertableReport] | None = None
    second_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        copy_hold = _HoldBeforeLockConn(disable_conn, schema=schema, table="job_events")
        crash = _CrashAtSwapStageConn(copy_hold, stage="after-insert", victim_table="job_events")
        first_task = asyncio.create_task(
            disable_hypertables(
                crash,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(copy_hold.reached.wait(), 60)
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id
            )
            copy_hold.release.set()
            with pytest.raises(RuntimeError, match="injected crash"):
                await asyncio.wait_for(first_task, 60)
        finally:
            copy_hold.release.set()
            if not first_task.done():
                first_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await first_task

        trash_max = int(
            await setup_conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
            )
        )
        assert trash_max < heap_only_id
        # The old swap anchored only to the trash. Reproduce that legacy
        # sequence state exactly; the live plain table and both copies remain.
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq',
            trash_max,
        )
        absorb_hold = _HoldBeforeLockConn(disable_conn, schema=schema, table="job_events__restore")
        second_task = asyncio.create_task(
            disable_hypertables(
                absorb_hold,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(absorb_hold.reached.wait(), 60)
            writer_id = int(
                await writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            absorb_hold.release.set()
            await asyncio.wait_for(second_task, 60)
        finally:
            absorb_hold.release.set()
            if not second_task.done():
                second_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await second_task

        assert writer_id != heap_only_id, (
            "recovery must anchor past the heap before a writer can reuse its historical id"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        for task in (first_task, second_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def _event_lock_held_by_another_session(conn: asyncpg.Connection, schema: str) -> bool:
    """Whether another session holds a granted ACCESS EXCLUSIVE lock on the
    schema's plain ``job_events`` (the recovery anchor's lock, held across
    its ceiling read and setval)."""
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_locks
                JOIN pg_class c ON c.oid = pg_locks.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE pg_locks.granted
                  AND pg_locks.mode = 'AccessExclusiveLock'
                  AND pg_locks.pid <> pg_backend_pid()
                  AND n.nspname = $1
                  AND c.relname = 'job_events'
            )
            """,
            schema,
        )
    )


async def _event_writer_waiting_on_lock(conn: asyncpg.Connection, schema: str) -> bool:
    """Whether another session's insert into the schema's ``job_events`` is
    blocked on a lock (the behavior restore's anchor holding the table
    against writers across its read and setval)."""
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND state = 'active'
                  AND query LIKE '%INSERT INTO%'
                  AND query LIKE $1
            )
            """,
            f'%"{schema}"."job_events"%',
        )
    )


async def _insert_event_once_visible(conn: asyncpg.Connection, schema: str, parent_id: Any) -> int:
    """Insert one event as soon as the live table is public, retrying the
    undefined-table error an uncommitted (still-private) move raises (a
    bounded condition wait, never a blind sleep)."""
    insert_sql = (
        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
        "VALUES ($1, clock_timestamp(), 'state_change', "
        "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id"
    )
    deadline = asyncio.get_running_loop().time() + 60
    while True:
        try:
            return int(await conn.fetchval(insert_sql, parent_id))
        except asyncpg.UndefinedTableError:
            if asyncio.get_running_loop().time() >= deadline:
                raise
            await asyncio.sleep(0.01)


async def test_recovery_anchor_is_atomic_across_scan_and_setval(
    timescale_dsn: str,
) -> None:
    """A writer landing exactly between the recovery anchor's ceiling read
    and its setval must not be handed an id a crash copy still holds.

    An anchor that reads the copies and sets the sequence as two separate
    unlocked statements after the archive census lets a concurrent
    insert allocate the heap-only id inside that gap, and the id-only twin
    guard then trades the historical row for the unrelated new one: silent
    data loss. The anchored recovery is one bounded transaction holding
    ACCESS EXCLUSIVE on the live event table (and the trash, which a
    pre-rename writer transaction can still commit into) across the
    ceiling read and the setval, and it runs before the archive census, so
    the census window is covered too. The ceiling itself is the trash's
    retired id sequence's metadata, never a scan of the stripped,
    index-free trash under that lock.
    """
    schema = "tsanchoratomic_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    first_task: asyncio.Task[HypertableReport] | None = None
    second_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        copy_hold = _HoldBeforeLockConn(disable_conn, schema=schema, table="job_events")
        crash = _CrashAtSwapStageConn(copy_hold, stage="after-insert", victim_table="job_events")
        first_task = asyncio.create_task(
            disable_hypertables(
                crash,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(copy_hold.reached.wait(), 60)
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id
            )
            copy_hold.release.set()
            with pytest.raises(RuntimeError, match="injected crash"):
                await asyncio.wait_for(first_task, 60)
        finally:
            copy_hold.release.set()
            if not first_task.done():
                first_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await first_task

        trash_max = int(
            await setup_conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
            )
        )
        assert trash_max < heap_only_id
        # The old swap anchored only to the trash. Reproduce that legacy
        # sequence state exactly; the live plain table and both copies remain.
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq',
            trash_max,
        )

        retired_sequence = f'"{schema}"."job_events_id_seq__hypertable_trash"'
        race = _BoundaryRaceConn(
            disable_conn,
            # Park at the anchor's ceiling read wherever the code takes it:
            # the retired sequence's metadata (the locked section's only
            # read over the copies), or an anchor that instead scans the
            # stripped trash, a statement the assertions below refuse.
            hold_predicate=lambda sql: (
                retired_sequence in sql
                or ("max(id)" in sql and f'"{schema}"."job_events__hypertable_trash"' in sql)
            ),
        )
        second_task = asyncio.create_task(
            disable_hypertables(
                race,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        writer_task: asyncio.Task[int] | None = None
        try:
            await asyncio.wait_for(race.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            # The anchored recovery holds ACCESS EXCLUSIVE on the live
            # event table across the parked ceiling read, so the writer
            # parks on that lock; an unlocked anchor lets the writer commit
            # straight into the gap. Drive off whichever state is live (a
            # bounded either/or wait, never a blind sleep).
            deadline = asyncio.get_running_loop().time() + 30
            while not writer_task.done():
                if await _event_lock_held_by_another_session(setup_conn, schema):
                    break
                assert asyncio.get_running_loop().time() < deadline, (
                    "neither the writer's commit nor the anchor's lock appeared"
                )
                await asyncio.sleep(0.01)
            race.release.set()
            await asyncio.wait_for(second_task, 60)
            assert writer_task is not None
            writer_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            race.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not second_task.done():
                second_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await second_task

        assert writer_id != heap_only_id, (
            "the anchored sequence must hand the writer a fresh id, not the heap-only one"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap", (
            "the heap's historical row must survive instead of being twin-dropped "
            "for the writer's unrelated row"
        )
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        # The anchor ran before the archive census: the census window is closed.
        setval_at = next(i for i, s in enumerate(race.statements) if "SELECT setval(" in s)
        census_at = next(i for i, s in enumerate(race.statements) if "logical_orphans" in s)
        assert setval_at < census_at, "the recovery anchor must precede the archive census"
        # The trash's ceiling came from its retired sequence's metadata: the
        # anchor never scans the stripped, index-free trash under the
        # recovery lock (a whole-relation pass that would hold every event
        # writer for the scan's duration).
        assert any(retired_sequence in s for s in race.statements), (
            "the recovery anchor must read the trash's retired sequence metadata"
        )
        assert not any(
            "max(id)" in s and f'"{schema}"."job_events__hypertable_trash"' in s
            for s in race.statements
        ), "the recovery anchor must never scan the trash under its lock"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        for task in (first_task, second_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_caller_transaction_recovery_anchor_covers_concurrent_insert(
    timescale_dsn: str,
) -> None:
    """Caller-owned recovery must not reopen the read-to-setval ID race."""
    schema = "tscallanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[None] | None = None
    writer_task: asyncio.Task[int] | None = None
    race: _BoundaryRaceConn | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__hypertable_trash '
            f'AS SELECT * FROM "{schema}".job_events WHERE id <> $1',
            heap_only_id,
        )
        await setup_conn.execute(f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id)
        trash_max = int(
            await setup_conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
            )
        )
        assert trash_max < heap_only_id
        # A committed swap retires the trash's id sequence under its own
        # suffixed name, owned by the trash's id column exactly as the
        # hypertable's own sequence was; the fixture models that retired
        # sequence at the ceiling the trash's rows reached.
        await setup_conn.execute(f'CREATE SEQUENCE "{schema}".job_events_id_seq__hypertable_trash')
        await setup_conn.execute(
            f'ALTER SEQUENCE "{schema}".job_events_id_seq__hypertable_trash '
            f'OWNED BY "{schema}".job_events__hypertable_trash.id'
        )
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq__hypertable_trash',
            trash_max,
        )
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq',
            trash_max,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        race = _BoundaryRaceConn(
            disable_conn,
            hold_predicate=lambda sql: "SELECT setval(" in sql,
        )

        async def _disable_in_caller_transaction() -> None:
            async with disable_conn.transaction(isolation="read_committed"):
                await disable_hypertables(
                    race,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        disable_task = asyncio.create_task(_disable_in_caller_transaction())
        try:
            await asyncio.wait_for(race.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            deadline = asyncio.get_running_loop().time() + 30
            while not writer_task.done():
                if await _event_lock_held_by_another_session(setup_conn, schema):
                    break
                assert asyncio.get_running_loop().time() < deadline, (
                    "neither the writer's commit nor the anchor's lock appeared"
                )
                await asyncio.sleep(0.01)
            race.release.set()
            await asyncio.wait_for(disable_task, 60)
            writer_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            race.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert writer_id != heap_only_id, (
            "caller-owned recovery must not hand the writer a heap-only historical id"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        if race is not None:
            race.release.set()
        for task in (disable_task, writer_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_legacy_staging_move_anchors_before_the_table_becomes_public(
    timescale_dsn: str,
) -> None:
    """A writer landing after the legacy recovery's staging move commits must
    not draw an id from the moved-in table's fresh sequence before the
    recovery anchor has covered the heap.

    A convergence that commits the move, drops the travelled foreign keys,
    and only then anchors lets a concurrent insert allocate id 1 from the
    never-incremented staging sequence, and the id-only twin guard then
    trades the heap's historical row 1 for the unrelated new row. The
    move and the anchor must share ONE transaction, so the table only
    becomes public with its sequence already covered.
    """
    schema = "tsanchorlegacy_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        historical_id = int(await setup_conn.fetchval(f'SELECT min(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            historical_id,
        )
        # Hand-build the old ordering's debris for job_events: the heap copy
        # exists, the hypertable is gone (the legacy drop ran before its set
        # SCHEMA), and the staging schema still holds the fresh vanilla table.
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
        )
        await setup_conn.execute(f'DROP TABLE "{schema}".job_events')
        await apply_pending(setup_conn, schema=f"{schema}__vanilla")
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        max_id_before = int(
            await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events__restore')
        )
        assert historical_id < max_id_before

        race = _BoundaryRaceConn(
            disable_conn,
            hold_predicate=lambda sql: (
                "max(id)" in sql and f'"{schema}"."job_events__restore"' in sql
            ),
        )
        disable_task = asyncio.create_task(
            disable_hypertables(
                race,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        writer_task: asyncio.Task[int] | None = None
        try:
            await asyncio.wait_for(race.reached.wait(), 60)
            writer_task = asyncio.create_task(
                _insert_event_once_visible(writer_conn, schema, parent_id)
            )
            # The atomic move-and-anchor keeps the table private at the
            # parked scan, so the insert retries until that transaction
            # commits. A move committed on its own lets the insert land
            # now, before the anchor runs and with the sequence fresh.
            if not await setup_conn.fetchval(
                "SELECT to_regclass($1) IS NULL", f'"{schema}".job_events'
            ):
                await asyncio.wait_for(writer_task, 30)
            race.release.set()
            await asyncio.wait_for(disable_task, 60)
            assert writer_task is not None
            writer_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            race.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert writer_id > max_id_before, (
            f"the published table's sequence must already cover the heap "
            f"(writer drew {writer_id} against heap max {max_id_before})"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[historical_id])["origin"] == "restore-heap", (
            "the heap's historical row must survive instead of being twin-dropped "
            "for the writer's unrelated row"
        )
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        assert await _hypertable_names(setup_conn, schema) == set()
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_empty_crash_copy_does_not_reset_event_sequence(
    timescale_dsn: str,
) -> None:
    """An empty restore heap contributes no ceiling and no empty-table flag."""
    schema = "tsemptyanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    hold = _HoldBeforeLockConn(disable_conn, schema=schema, table="job_events__restore")
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        await _migrate(setup_conn, schema)
        seeded = await _seed_history(setup_conn, schema, n_events=5, n_archive=2, n_attempts=2)
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore '
            f'AS SELECT * FROM "{schema}".job_events WHERE false'
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        disable_task = asyncio.create_task(
            disable_hypertables(
                hold,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            new_id = int(
                await writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            hold.release.set()
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert new_id > seeded["job_events"]
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_final_anchor_on_an_empty_restored_table_is_atomic_across_read_and_setval(
    timescale_dsn: str,
) -> None:
    """Two writers around the behavior restore's final anchor must
    both land, on distinct ids.

    The final anchor re-anchors the event id sequence over an empty
    restored table with ``setval(..., is_called => false)`` so the first
    insert takes the anchor value again. The anchor's ``is_called``
    argument is bound in Python from its own earlier sequence-state read:
    a writer committing before that read is absorbed (the flag is seen
    true and preserved), but one committing between the read and the
    ``setval`` leaves the flag stale-bound false -- the ``setval`` resets
    it and the NEXT insert reissues the first writer's id on the primary
    key (``GREATEST`` protects the numeric value, never the flag). The
    behavior restore closes that gap by holding one short ``SHARE ROW
    EXCLUSIVE`` transaction on ``job_events`` across the state read and
    the ``setval`` (an indexed maximum probe, one catalog lookup, and one
    ``setval`` -- never the foreign-key validation that follows), so a
    writer either commits before the state read (and is seen by it) or
    parks on the lock and draws a fresh id after the anchor commits. The
    proxy parks the disable exactly inside that gap -- after the final
    anchor's sequence-state read has executed -- so the second writer's
    insert is the reissue detector.
    """
    schema = "tsfinalanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    writer_task: asyncio.Task[int] | None = None
    hold = _HoldAfterFinalAnchorSeqReadConn(disable_conn, schema=schema)
    try:
        await _enable_for_disable_test(setup_conn, timescale_dsn, schema, n_events=0)
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        disable_task = asyncio.create_task(
            disable_hypertables(
                hold,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}"."job_events" (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'first-writer')) RETURNING id",
                    parent_id,
                )
            )
            # The anchored restore holds SHARE ROW EXCLUSIVE on job_events
            # across the parked sequence-state read and its setval, so the
            # writer parks on that lock; an unlocked anchor lets the writer
            # commit straight into the read-to-setval gap. Drive off
            # whichever state is live (a bounded either/or wait, never a
            # blind sleep).
            deadline = asyncio.get_running_loop().time() + 30
            while not writer_task.done():
                if await _event_writer_waiting_on_lock(setup_conn, schema):
                    break
                assert asyncio.get_running_loop().time() < deadline, (
                    "neither the writer's commit nor the anchor's lock appeared"
                )
                await asyncio.sleep(0.01)
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
            first_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            hold.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        second_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}"."job_events" (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp(), 'state_change', "
                "jsonb_build_object('origin', 'second-writer')) RETURNING id",
                parent_id,
            )
        )
        assert second_id != first_id, (
            "the empty-table anchor must not reissue the id the first writer committed "
            "between the read and the setval"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}"."job_events"')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == 2
        assert json.loads(by_id[first_id])["origin"] == "first-writer"
        assert json.loads(by_id[second_id])["origin"] == "second-writer"
        validated = await setup_conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert validated is True, "the event foreign key must restore and validate"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_recovery_refuses_a_trash_copy_without_its_id_sequence(
    timescale_dsn: str,
) -> None:
    """A crash-copy trash that owns no id sequence is refused, never scanned.

    Every swap this module commits renames the trash's id sequence aside
    with it, so a trash without one was not left by a swap. Its ceiling
    cannot be read without a whole-relation scan of the stripped, index-
    free trash under the recovery lock (the exact pass the metadata read
    exists to avoid), so the anchor refuses loudly and leaves every table,
    row, and policy untouched for the operator to inspect.
    """
    schema = "tsnoseqtrash_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        # A plain live event table plus a hand-built trash that owns no id
        # sequence (the shape no committed swap can leave).
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__hypertable_trash '
            f'AS SELECT * FROM "{schema}".job_events WHERE false'
        )
        live_events = await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
        assert live_events is not None

        disable_task = asyncio.create_task(
            disable_hypertables(
                disable_conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await asyncio.wait_for(disable_task, 60)
        disable_task = None

        message = str(refusal.value)
        assert "owns no id sequence to read its ceiling from" in message
        assert f'"{schema}"."job_events__hypertable_trash"' in message
        # The refusal is the disable's first act, so the schema is exactly
        # as it was: same rows, the crafted trash untouched, no restore
        # heap created, no archive copy touched, no staging schema built.
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == live_events
        )
        assert await _relation_exists(setup_conn, schema, "job_events__hypertable_trash")
        assert not await _relation_exists(setup_conn, schema, "job_events__restore")
        assert not await _relation_exists(setup_conn, schema, "jobs_archive__hypertable_trash")
        assert not await _relation_exists(
            setup_conn, schema, "job_attempts_archive__hypertable_trash"
        )
        await _assert_no_staging_schema(setup_conn, schema)
    finally:
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_disable_swap_rolls_back_partial_metadata_before_retry(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deadlock after the schema move rolls back every earlier metadata
    change before the retry, rather than reusing a half-swapped table."""
    schema = "tspartialswap_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: (
                "ALTER COLUMN status TYPE" in sql and f'"{schema}".jobs_archive' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected post-move deadlock"),
        )

        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        assert proxy.matched == 2, "the post-move statement must run again after savepoint rollback"
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        assert retries[0]["operation"] == "swap_table_metadata"
        assert retries[0]["table"] == "jobs_archive"
        assert retries[0]["detail"] == "injected post-move deadlock"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_matches_fresh_vanilla(conn, schema)
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_swap_recovers_from_transient_deadlock(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two injected deadlocks on the swap metadata transaction are absorbed by
    the bounded retry and attempt 3 succeeds with structured warnings."""
    schema = "tsretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: _is_swap_rename(sql, schema, "job_events"),
            failures=2,
            exception_factory=lambda: _deadlock_error(detail="injected swap deadlock"),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert proxy.matched == 3
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 2
        assert [event["attempt"] for event in retries] == [1, 2]
        for event in retries:
            assert event.get("log_level") == "warning"
            assert event["operation"] == "swap_table_metadata"
            assert event["schema"] == schema
            assert event["table"] == "job_events"
            assert event["max_attempts"] == 3
            assert event["backoff_seconds"] == 0.0
            assert event["detail"] == "injected swap deadlock"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_swap_deadlock_exhaustion_leaves_live_source_and_converges(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three injected deadlocks exhaust the bounded retry with the original
    error intact, leave the source hypertable live with no trash copy, and a
    clean next disable absorbs the leftover restore heap and converges."""
    schema = "tsexhaust_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: _is_swap_rename(sql, schema, "jobs_archive"),
            failures=3,
            exception_factory=lambda: _deadlock_error(detail="injected exhaustion deadlock"),
        )
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(asyncpg.DeadlockDetectedError) as exc_info,
        ):
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert proxy.matched == 3
        assert exc_info.value is proxy.raised[-1]
        assert exc_info.value.detail == "injected exhaustion deadlock"
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert [event["attempt"] for event in retries] == [1, 2]
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }, "the failed swap must leave every source table as its live hypertable"
        for trash in (
            "jobs_archive__hypertable_trash",
            "job_attempts_archive__hypertable_trash",
            "job_events__hypertable_trash",
        ):
            assert not await _relation_exists(conn, schema, trash)
        assert await _relation_exists(conn, schema, "jobs_archive__restore"), (
            "the pre-copy restore heap from the failed attempt remains recoverable"
        )
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_swap_deadlock_recovers_inside_caller_transaction(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deadlock after the caller-path drops rolls back the whole swap
    savepoint, retries cleanly, and preserves the outer transaction."""
    schema = "tssavepoint_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        await conn.execute(f'CREATE TABLE "{schema}".txn_markers (seq integer PRIMARY KEY)')
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: "SELECT setval(" in sql,
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected savepoint deadlock"),
        )
        with structlog.testing.capture_logs() as captured:
            async with conn.transaction():
                await conn.execute(f'INSERT INTO "{schema}".txn_markers VALUES (1)')
                report = await disable_hypertables(
                    proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
                await conn.execute(f'INSERT INTO "{schema}".txn_markers VALUES (2)')
        assert proxy.matched == 2, (
            "the failed swap anchor and its retry run inside savepoints; "
            "the deferred copies make an empty-live-table re-anchor unnecessary"
        )
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        assert retries[0]["attempt"] == 1
        assert retries[0]["detail"] == "injected savepoint deadlock"
        markers = [
            row["seq"]
            for row in await conn.fetch(f'SELECT seq FROM "{schema}".txn_markers ORDER BY seq')
        ]
        assert markers == [1, 2]
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        # The caller path defers the row return: the verified trash and
        # restore copies hold every row until the idempotent re-run's
        # convergence absorbs them outside the caller's retained locks.
        for table in ("jobs_archive", "job_attempts_archive", "job_events"):
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == 0, (
                f"{table}: the moved-in shape must arrive empty"
            )
            assert await _relation_exists(conn, schema, f"{table}__hypertable_trash"), (
                f"{table}: the caller path must leave the verified trash for the re-run"
            )
            assert (
                await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}__hypertable_trash"')
                == seeded[table]
            ), f"{table}: the trash must carry the rows"
        second = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(second.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set(), (
            "the converging re-run must leave zero hypertables, trash included"
        )
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_matches_fresh_vanilla(conn, schema)
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_rolls_back_with_caller_transaction(
    timescale_dsn: str,
) -> None:
    """Rolling back the caller restores every hypertable, row, shape, and
    registered policy, leaving no caller-path staging or drop debris."""
    schema = "tscallerrollback_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        tables = ("jobs_archive", "job_attempts_archive", "job_events")
        original_shapes = {table: await _shape_of(conn, schema, table) for table in tables}
        original_policies = await _registered_policies(conn, schema)
        assert original_policies

        transaction = conn.transaction()
        await transaction.start()
        try:
            await disable_hypertables(
                conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        finally:
            await transaction.rollback()

        assert await _hypertable_names(conn, schema) == set(tables)
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
            assert await _shape_of(conn, schema, table) == original_shapes[table]
        assert await _registered_policies(conn, schema) == original_policies
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_caller_transaction_sequence_covers_rows_waiting_for_rerun(
    timescale_dsn: str,
) -> None:
    """An empty deferred live table must not reopen its historical IDs."""
    schema = "tsdeferredanchor_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        historical_id = int(await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'historical') WHERE id = $1",
            historical_id,
        )
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        async with conn.transaction(isolation="read_committed"):
            await disable_hypertables(
                conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == 0

        writer_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp(), 'state_change', "
                "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                parent_id,
            )
        )
        assert writer_id > historical_id, (
            "the deferred rows' sequence anchor must survive the empty live-table behavior restore"
        )

        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        rows = await conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[historical_id])["origin"] == "historical"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_caller_transaction_swap_defers_the_row_return_to_a_convergent_rerun(
    timescale_dsn: str,
) -> None:
    """The caller-transaction disable is row-silent under its locks.

    The bulk row copies and the whole-relation reconciliation that used to
    run inside the retained ACCESS EXCLUSIVE window are gone: the swap
    moves the empty vanilla shapes in atomically, and the verified trash and
    restore copies carry every row (including one committed by a writer
    during the swap window) until the idempotent re-run's convergence
    absorbs them outside every exclusive window.
    """
    schema = "tsrowreturnlock_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        max_before = await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert max_before is not None and parent_id is not None
        # Bound the competing write so a retained swap lock fails the test instead of hanging it.
        await writer_conn.execute("SET lock_timeout = '5s'")
        proxy = _BoundaryRaceConn(
            disable_conn,
            hold_predicate=lambda sql: (
                sql.startswith("LOCK TABLE") and f'"{schema}"."job_events"' in sql
            ),
        )

        async def _disable_in_caller_transaction() -> None:
            async with disable_conn.transaction(isolation="read_committed"):
                await disable_hypertables(
                    proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        disable_task = asyncio.create_task(_disable_in_caller_transaction())
        writer_task: asyncio.Task[int] | None = None
        try:
            await asyncio.wait_for(proxy.reached.wait(), 60)
            # The source hypertable is still unlocked at the parked swap lock:
            # the writer commits into it, and the rename must carry its row
            # into the trash for the re-run to absorb.
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )
            new_id = int(await asyncio.wait_for(writer_task, 30))
        finally:
            proxy.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            await asyncio.wait_for(disable_task, 60)

        # The caller-path disable must issue no row DML at all: the swap
        # under the retained locks is metadata-only (renames, the retype,
        # the sequence anchor), never a whole-relation pass over the
        # backlog.
        swapped_relation_names = tuple(
            f'"{schema_name}"."{table}"'
            for schema_name in (schema, f"{schema}__vanilla")
            for table in ("job_events", "jobs_archive", "job_attempts_archive")
        )
        row_dml = [
            statement
            for statement in proxy.statements
            if statement.startswith(("INSERT INTO", "DELETE FROM", "UPDATE"))
            and any(name in statement for name in swapped_relation_names)
        ]
        assert not row_dml, f"the caller-transaction swap must be row-silent, saw {row_dml[:3]}"

        # The deferred contract: every shape swapped, every row waiting in
        # the verified copies, nothing lost or half-returned.
        for table in ("jobs_archive", "job_attempts_archive", "job_events"):
            assert await _relation_exists(setup_conn, schema, f"{table}__hypertable_trash"), (
                f"{table}: the caller path must leave the verified trash for the re-run"
            )
            assert await _relation_exists(setup_conn, schema, f"{table}__restore"), (
                f"{table}: the caller path must leave the restore heap for the re-run"
            )
            live = await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"')
            trash = await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}"."{table}__hypertable_trash"'
            )
            heap = await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}__restore"')
            expected = seeded[table] + (1 if table == "job_events" else 0)
            assert live == 0, f"{table}: the moved-in shape must arrive empty"
            assert trash == expected, f"{table}: the trash carries the rows ({trash} of {expected})"
            assert heap == seeded[table], f"{table}: the heap keeps the verified copy"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events__hypertable_trash WHERE id = $1',
                new_id,
            )
            == 1
        ), "the swap-window writer's row must ride the trash"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events__restore WHERE id = $1',
                new_id,
            )
            == 0
        ), "the writer committed after the heap copy"

        # The idempotent re-run converges outside every exclusive window.
        second = await disable_hypertables(
            disable_conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(second.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }, "the re-run's convergence must report every deferred table"
        assert await _hypertable_names(setup_conn, schema) == set()
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == (
                count + (1 if table == "job_events" else 0)
            )
        await _assert_no_disable_debris(setup_conn, schema)
        await _assert_matches_fresh_vanilla(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_caller_transaction_rerun_keeps_an_update_committed_during_the_swap_window(
    timescale_dsn: str,
) -> None:
    """A committed event update must not lose to the older restore-heap row.

    Admin cancellation folds the operator principal into an existing event
    after the cancel commits. When that update lands during the caller-path
    swap window it rides the trash (the source's own newer version), and
    the re-run's trash-first absorption must carry the new detail rather
    than keeping the restore heap's stale natural-key twin.
    """
    schema = "tsrowupdate_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        event_id = await setup_conn.fetchval(
            f'SELECT id FROM "{schema}".job_events ORDER BY id LIMIT 1'
        )
        assert event_id is not None
        proxy = _BoundaryRaceConn(
            disable_conn,
            hold_predicate=lambda sql: (
                sql.startswith("LOCK TABLE") and f'"{schema}"."job_events"' in sql
            ),
        )

        async def _disable_in_caller_transaction() -> None:
            async with disable_conn.transaction(isolation="read_committed"):
                await disable_hypertables(
                    proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        disable_task = asyncio.create_task(_disable_in_caller_transaction())
        try:
            await asyncio.wait_for(proxy.reached.wait(), 60)
            # The hypertable is still unlocked at the parked swap lock, so
            # the update commits into the source and rides the trash.
            await writer_conn.execute(
                f'UPDATE "{schema}".job_events '
                "SET detail = jsonb_build_object('principal_subject', $2::text) "
                "WHERE id = $1",
                event_id,
                "ops-admin@example.com",
            )
        finally:
            proxy.release.set()
            await asyncio.wait_for(disable_task, 60)

        # The trash carries the newer version; the heap the stale twin.
        assert await _relation_exists(setup_conn, schema, "job_events__hypertable_trash"), (
            "the caller path must leave the verified trash for the re-run"
        )
        assert await _relation_exists(setup_conn, schema, "job_events__restore"), (
            "the caller path must leave the restore heap for the re-run"
        )
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events__hypertable_trash '
                "WHERE id = $1 AND detail ? 'principal_subject'",
                event_id,
            )
            == 1
        ), "the swap-window update must ride the trash"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events__restore '
                "WHERE id = $1 AND detail ? 'principal_subject'",
                event_id,
            )
            == 0
        ), "the heap must still hold the pre-update version"

        # The idempotent re-run converges: trash-first absorption means the
        # updated version lands and the heap's stale twin is dropped.
        await disable_hypertables(
            disable_conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        detail = await setup_conn.fetchval(
            f'SELECT detail FROM "{schema}".job_events WHERE id = $1', event_id
        )
        assert json.loads(detail)["principal_subject"] == "ops-admin@example.com", (
            "the committed update must beat the restore heap's stale twin"
        )
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_caller_transaction_rerun_drops_events_a_cascade_deleted_during_the_swap_window(
    timescale_dsn: str,
) -> None:
    """A cascade delete committed during the caller-path swap window leaves
    its event rows behind in the restore heap (the crash-safety copy taken
    before the delete).

    The cascade commits the rows' deletion in the source itself (their
    parent job is gone for good, and the restored foreign key could never
    hold them), so the re-run's heap absorption must drop them with the
    :func:`_event_row_parent_exists` guard and converge with the exact
    surviving rows instead of failing the foreign-key restore.
    """
    schema = "tscascadecaller_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        contender_job = new_uuid()
        await _seed_parent_job(setup_conn, schema, contender_job)
        await setup_conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        # Bound the competing delete so a retained swap lock fails the test instead of hanging it.
        await writer_conn.execute("SET lock_timeout = '5s'")
        proxy = _BoundaryRaceConn(
            disable_conn,
            hold_predicate=lambda sql: (
                sql.startswith("LOCK TABLE") and f'"{schema}"."job_events"' in sql
            ),
        )

        async def _disable_in_caller_transaction() -> None:
            async with disable_conn.transaction(isolation="read_committed"):
                await disable_hypertables(
                    proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        disable_task = asyncio.create_task(_disable_in_caller_transaction())
        try:
            await asyncio.wait_for(proxy.reached.wait(), 60)
            # The hypertable still carries the events->jobs foreign key, so
            # the delete cascades inside the source; only the heap (copied
            # before the delete) still holds the two rows.
            await writer_conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job)
        finally:
            proxy.release.set()
            await asyncio.wait_for(disable_task, 60)

        assert await _relation_exists(setup_conn, schema, "job_events__restore"), (
            "the caller path must leave the restore heap for the re-run"
        )
        assert await _relation_exists(setup_conn, schema, "job_events__hypertable_trash"), (
            "the caller path must leave the verified trash for the re-run"
        )
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events__restore WHERE job_id = $1',
                contender_job,
            )
            == 2
        ), "the heap must still hold the cascade's artifacts"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events__hypertable_trash WHERE job_id = $1',
                contender_job,
            )
            == 0
        ), "the source's own cascade must have removed them from the trash"

        # The idempotent re-run converges: the guard drops the heap's
        # cascade artifacts, every seeded event survives, the foreign key
        # validates, and no debris remains.
        await disable_hypertables(
            disable_conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        ), "the cascade's two events must stay deleted while every seeded event survives"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
                contender_job,
            )
            == 0
        ), "the cascade-deleted events must not survive the heap absorption"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_deferred_convergence_reports_a_parent_deleted_between_archive_tables(
    timescale_dsn: str,
) -> None:
    """A late archive cascade must produce the typed cleanup refusal.

    The deferred caller-transaction state already has a validated archive FK.
    Deleting a parent after its table converges cascades the live attempts, but
    cannot cascade the remaining restore copy. Absorbing that copy must not
    surface a raw foreign-key violation or leave the operator without the
    copy-aware cleanup.
    """
    schema = "tsdeferredcascade_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        async with disable_conn.transaction(isolation="read_committed"):
            await disable_hypertables(
                disable_conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        parent_id = await setup_conn.fetchval(
            f'SELECT id FROM "{schema}".jobs_archive__hypertable_trash ORDER BY id LIMIT 1'
        )
        assert parent_id is not None
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        proxy = _AwaitedArchiveWriteConn(
            "during-convergence",
            disable_conn,
            setup_conn,
            f'DELETE FROM "{schema}".jobs_archive WHERE id = $1',
            (parent_id,),
        )

        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        assert proxy._fired, "the parent delete must land between the archive tables' convergence"
        message = str(refusal.value)
        assert "job_attempts_archive__restore" in message
        assert f'DELETE FROM "{schema}"."job_attempts_archive__restore"' in message
        assert await _relation_exists(setup_conn, schema, "job_attempts_archive__restore")

        await setup_conn.execute(
            f'DELETE FROM "{schema}".job_attempts_archive__restore t '
            f'WHERE NOT EXISTS (SELECT 1 FROM "{schema}".jobs_archive p WHERE p.id = t.job_id)'
        )
        await disable_hypertables(
            disable_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )

        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == (
            seeded["jobs_archive"] - 1
        )
        assert await setup_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_attempts_archive'
        ) == (seeded["job_attempts_archive"] - 1)
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        )
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_autocommit_disable_anchor_sees_writer_commit_under_stable_session(
    timescale_dsn: str,
) -> None:
    """A top-level swap transaction reads ``max(id)`` after a concurrent writer
    commits while the lock is pending, even when the session default isolation
    is REPEATABLE READ."""
    schema = "tsstableautocommit_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        await disable_conn.execute(
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
        )
        proxy = _HoldBeforeLockConn(disable_conn, schema=schema, table="job_events")

        async def _disable() -> None:
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        disable_task = asyncio.create_task(_disable())
        try:
            await asyncio.wait_for(proxy.reached.wait(), 60)
            writer_id = int(
                await writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )
        finally:
            proxy.release.set()
            await asyncio.wait_for(disable_task, 60)

        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == (
            seeded["job_events"] + 1
        )
        next_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )
        assert next_id > writer_id
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


@pytest.mark.parametrize("transaction_isolation", ["repeatable_read", "serializable"])
async def test_caller_transaction_refuses_stable_snapshot_before_writes(
    timescale_dsn: str,
    transaction_isolation: Literal["repeatable_read", "serializable"],
) -> None:
    """A stable-snapshot caller transaction cannot reconcile rows committed
    during the unlocked copy, so it is refused before any mutation."""
    schema = "tsstablesnapshot_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        tables = ("jobs_archive", "job_attempts_archive", "job_events")
        shapes_before = {table: await _shape_of(setup_conn, schema, table) for table in tables}
        policies_before = await _registered_policies(setup_conn, schema)
        assert policies_before, "the conversion must register policies worth preserving"
        async with disable_conn.transaction(isolation=transaction_isolation):
            # Pin the stable snapshot before disable_hypertables runs.
            await disable_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            with pytest.raises(TimescaleDBUnavailableError, match="read committed"):
                await disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            assert await disable_conn.fetchval("SELECT 1") == 1
        assert await _hypertable_names(setup_conn, schema) == set(tables)
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
            assert await _shape_of(setup_conn, schema, table) == shapes_before[table]
        assert await _registered_policies(setup_conn, schema) == policies_before
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


@pytest.mark.parametrize("failure_kind", ["runtime", "cancelled"])
async def test_disable_swap_propagates_non_deadlock_failures_without_retry(
    timescale_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
) -> None:
    """Non-40P01 errors and cancellation propagate immediately on attempt 1
    with zero retries and no retry warning."""
    schema = "tsnondeadlock_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        if failure_kind == "runtime":
            expected: type[BaseException] = RuntimeError

            def factory() -> BaseException:
                return RuntimeError("injected non-deadlock failure")
        else:
            expected = asyncio.CancelledError

            def factory() -> BaseException:
                return asyncio.CancelledError()

        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: _is_swap_rename(sql, schema, "jobs_archive"),
            failures=1,
            exception_factory=factory,
        )
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(expected) as exc_info,
        ):
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert proxy.matched == 1
        assert exc_info.value is proxy.raised[0]
        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert await conn.fetchval("SELECT 1") == 1, "the connection must stay usable"
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert not await _relation_exists(conn, schema, "jobs_archive__hypertable_trash")
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_enable_archive_foreign_key_drop_locks_parent_before_child(
    timescale_dsn: str,
) -> None:
    """The archive FK drop on enable pre-locks the parent archive before
    its child attempts table, shown by ``pg_locks`` under a conflicting
    holder on the parent.

    A competitor holds ``ROW EXCLUSIVE`` on ``jobs_archive`` while
    ``enable_hypertables`` runs. The enable waits for
    ``AccessExclusiveLock`` on ``jobs_archive`` and holds none on
    ``job_attempts_archive``; releasing the competitor lets the enable
    converge with zero retries."""
    schema = "tsenableorder_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    enable_conn = await asyncpg.connect(timescale_dsn)
    contender = await asyncpg.connect(timescale_dsn)
    enable_task: asyncio.Task[HypertableReport] | None = None
    competitor_tx: Any = None
    try:
        await _migrate(setup_conn, schema)
        pid_enable = await enable_conn.fetchval("SELECT pg_backend_pid()")
        competitor_tx = contender.transaction()
        await competitor_tx.start()
        await contender.execute(f'LOCK TABLE "{schema}"."jobs_archive" IN ROW EXCLUSIVE MODE')
        with structlog.testing.capture_logs() as captured:
            enable_task = asyncio.create_task(
                enable_hypertables(
                    enable_conn,
                    schema=schema,
                    settings=_ts_settings(timescale_dsn, schema),
                )
            )
            try:
                await wait_for_lock_waiter(
                    setup_conn,
                    query_fragment="LOCK TABLE",
                    schema=schema,
                    timeout_s=30,
                )
                locks = await setup_conn.fetch(
                    """
                    SELECT l.mode, l.granted, c.relname, n.nspname
                    FROM pg_locks l
                    LEFT JOIN pg_class c ON c.oid = l.relation
                    LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE l.pid = $1 AND l.relation IS NOT NULL
                    """,
                    pid_enable,
                )
                assert any(
                    row["nspname"] == schema
                    and row["relname"] == "jobs_archive"
                    and row["mode"] == "AccessExclusiveLock"
                    and not row["granted"]
                    for row in locks
                ), f"the enable must wait on the parent archive: {locks}"
                held_on_child = [
                    row
                    for row in locks
                    if row["nspname"] == schema
                    and row["relname"] == "job_attempts_archive"
                    and row["mode"] == "AccessExclusiveLock"
                ]
                assert held_on_child == [], (
                    "while waiting on jobs_archive the enable must hold no "
                    f"AccessExclusiveLock on job_attempts_archive: {held_on_child}"
                )
                await competitor_tx.rollback()
                competitor_tx = None
                report = await asyncio.wait_for(enable_task, 60)
                enable_task = None
            finally:
                if enable_task is not None and not enable_task.done():
                    enable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await enable_task
                if competitor_tx is not None:
                    with contextlib.suppress(Exception):
                        await competitor_tx.rollback()
        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ], "the ordered enable must complete with zero deadlock retries"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(setup_conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        archive_fks = await setup_conn.fetchval(
            "SELECT count(*) FROM pg_constraint con "
            "JOIN pg_class cl ON cl.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = cl.relnamespace "
            "WHERE n.nspname = $1 AND cl.relname = 'job_attempts_archive' "
            "AND con.contype = 'f'",
            schema,
        )
        assert archive_fks == 0, "the archive FK must be dropped by the enable"
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await enable_conn.close()
        await contender.close()


async def test_restore_job_events_foreign_key_locks_parent_before_child(
    timescale_dsn: str,
) -> None:
    """The ``job_events -> jobs`` foreign key restoration locks the parent
    ``jobs`` before ``job_events`` in ``SHARE ROW EXCLUSIVE MODE``.

    A vanilla schema missing the event foreign key goes through
    ``disable_hypertables`` while a competitor holds ``ROW EXCLUSIVE`` on
    ``jobs``. The disable waits on ``jobs`` and holds no ``ShareRowExclusiveLock``
    on ``job_events``; on release the validated foreign key is restored."""
    schema = "tseventfklock_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    contender = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    competitor_tx: Any = None
    try:
        await _migrate(setup_conn, schema)
        await setup_conn.execute(
            f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT job_events_job_id_fkey'
        )
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")
        competitor_tx = contender.transaction()
        await competitor_tx.start()
        await contender.execute(f'LOCK TABLE "{schema}"."jobs" IN ROW EXCLUSIVE MODE')
        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                await wait_for_lock_waiter(
                    setup_conn,
                    query_fragment=["LOCK TABLE", f'"{schema}"."jobs"'],
                    schema=schema,
                    timeout_s=60,
                )
                locks = await setup_conn.fetch(
                    """
                    SELECT l.mode, l.granted, c.relname, n.nspname
                    FROM pg_locks l
                    LEFT JOIN pg_class c ON c.oid = l.relation
                    LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE l.pid = $1 AND l.relation IS NOT NULL
                    """,
                    pid_disable,
                )
                assert any(
                    row["nspname"] == schema
                    and row["relname"] == "jobs"
                    and row["mode"] == "ShareRowExclusiveLock"
                    and not row["granted"]
                    for row in locks
                ), f"the restoration must wait on the parent jobs: {locks}"
                held_on_child = [
                    row
                    for row in locks
                    if row["nspname"] == schema
                    and row["relname"] == "job_events"
                    and row["mode"] == "ShareRowExclusiveLock"
                ]
                assert held_on_child == [], (
                    "while waiting on jobs the restoration must hold no "
                    f"ShareRowExclusiveLock on job_events: {held_on_child}"
                )
                await competitor_tx.rollback()
                competitor_tx = None
                report = await asyncio.wait_for(disable_task, 120)
                disable_task = None
            finally:
                if disable_task is not None and not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task
                if competitor_tx is not None:
                    with contextlib.suppress(Exception):
                        await competitor_tx.rollback()
        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ], "the ordered foreign key restoration must complete with zero deadlock retries"
        assert report.converted == ()
        validated = await setup_conn.fetchval(
            "SELECT c.convalidated FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f' "
            "AND n.nspname = $1 AND t.relname = 'job_events'",
            schema,
        )
        assert validated is True, "the event foreign key must be restored and validated"
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await contender.close()


async def _assert_late_cascade_refuses_loudly_and_converges(
    timescale_dsn: str,
    *,
    make_park: Callable[[asyncpg.Connection, str], Any],
) -> None:
    """Drive one full late-cascade lifecycle: a disable parked at a seam
    after the plain tables hold the rows, a committed ``DELETE FROM jobs``
    that no event foreign key can cascade (the plain live table arrived
    without one and the swap stripped the trash's), the typed refusal
    carrying the cleanup SQL with the constraint already in place ``NOT
    VALID``, the operator's cleanup, and the idempotent re-run converging
    to the validated vanilla keys."""
    schema = "tslatecascade_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        contender_job = new_uuid()
        await _seed_parent_job(setup_conn, schema, contender_job)
        await setup_conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        park = make_park(disable_conn, schema)
        try:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    park,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            await asyncio.wait_for(park.reached.wait(), 60)
            await setup_conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job)
            park.release.set()
            with pytest.raises(TimescaleDBUnavailableError) as refusal:
                await asyncio.wait_for(disable_task, 120)
            disable_task = None
        finally:
            park.release.set()
            if disable_task is not None and not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        message = str(refusal.value)
        assert "job_events -> jobs foreign key" in message
        assert f'DELETE FROM "{schema}"."job_events" e WHERE NOT EXISTS' in message, (
            "the refusal must carry the operator's one-statement cleanup"
        )
        # The two-step left the constraint in place NOT VALID: every new
        # write is already constrained while the orphans wait for cleanup.
        constraint_state = await setup_conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert constraint_state is False, (
            "the event foreign key must hold as NOT VALID while the orphaned rows wait"
        )

        # The operator's cleanup, then the idempotent re-run converges.
        await setup_conn.execute(
            f'DELETE FROM "{schema}"."job_events" e WHERE NOT EXISTS '
            f'(SELECT 1 FROM "{schema}"."jobs" j WHERE j.id = e.job_id)'
        )
        report = await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        assert report.converted == ()
        validated = await setup_conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert validated is True, "the re-run must validate the event foreign key"
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."job_events"')
            == seeded["job_events"]
        ), "the cascade-intent events must be gone while every seeded event survives"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}"."job_events" WHERE job_id = $1',
                contender_job,
            )
            == 0
        ), "no orphaned event may survive the cleanup"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_disable_refuses_loudly_when_a_cascade_lands_after_the_row_return(
    timescale_dsn: str,
) -> None:
    """A ``DELETE FROM jobs`` committing after the trash rows returned and
    before the event key's lock orphans the returned events because the key was
    deliberately absent, so nothing cascaded. The restore must refuse with
    the typed cleanup refusal (the constraint already ``NOT VALID``, new
    writes constrained) and the re-run must converge after the cleanup,
    never wedge on a raw constraint violation."""
    await _assert_late_cascade_refuses_loudly_and_converges(
        timescale_dsn,
        make_park=lambda conn, schema: _HoldAfterRowReturnConn(
            conn, schema=schema, table="job_events"
        ),
    )


async def test_disable_refuses_loudly_when_a_cascade_lands_after_absorption(
    timescale_dsn: str,
) -> None:
    """The same cascade landing one window later (after the copies are
    twin-verified away, at the behavior restore's first writer-excluding
    lock on the event table) must surface the same typed refusal and
    converge identically."""
    await _assert_late_cascade_refuses_loudly_and_converges(
        timescale_dsn,
        make_park=lambda conn, schema: _BoundaryRaceConn(
            conn,
            hold_predicate=lambda sql: (
                sql.startswith("LOCK TABLE")
                and "SHARE ROW EXCLUSIVE MODE" in sql
                and f'"{schema}"."job_events"' in sql
            ),
        ),
    )


async def _seed_orphan_job_events_with_foreign_key(
    conn: asyncpg.Connection, schema: str, *, drop_one_live_event: bool = False
) -> Any | None:
    """Create a crashed orphan copy that still carries the event FK.

    Returns the deleted live event id when *drop_one_live_event* removes one
    row from the live table to force the next absorb to re-insert it."""
    await conn.execute(
        f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
    )
    await conn.execute(
        f'ALTER TABLE "{schema}".job_events__restore '
        f"ADD CONSTRAINT job_events_job_id_fkey FOREIGN KEY (job_id) "
        f'REFERENCES "{schema}".jobs (id) ON DELETE CASCADE'
    )
    if not drop_one_live_event:
        return None
    missing_id = await conn.fetchval(f'SELECT id FROM "{schema}".job_events ORDER BY id LIMIT 1')
    assert missing_id is not None
    await conn.execute(f'DELETE FROM "{schema}".job_events WHERE id = $1', missing_id)
    return missing_id


async def test_absorb_severs_legacy_orphan_foreign_keys_under_deadlock_retry(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy orphan carrying an outbound FK is severed first in its own
    parent-first retryable transaction; an injected ``40P01`` there is
    retried cleanly with every row preserved and no orphan debris."""
    schema = "tslegacyfk_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        await _seed_orphan_job_events_with_foreign_key(conn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: (
                sql.strip().startswith("ALTER TABLE")
                and "DROP CONSTRAINT" in sql
                and f'"{schema}"."job_events__restore"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(
                detail="injected legacy foreign key deadlock"
            ),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert len(proxy.raised) == 1
        assert proxy.matched == 2, "the FK severing statement must run again after rollback"
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        retry = retries[0]
        assert retry["operation"] == "sever_orphan_foreign_keys"
        assert retry["schema"] == schema
        assert retry["table"] == "job_events__restore"
        assert retry["attempt"] == 1
        assert retry["max_attempts"] == 3
        assert retry["detail"] == "injected legacy foreign key deadlock"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        assert not await _relation_exists(conn, schema, "job_events__restore")
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_absorb_orphan_rows_retries_deadlock_without_row_loss(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An injected ``40P01`` on the absorb's drop rolls back and re-runs the
    lock, twin-guarded insert, final count and drop, preserving the missing
    live row with zero orphan debris."""
    schema = "tsabsorbretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        missing_id = await _seed_orphan_job_events_with_foreign_key(
            conn, schema, drop_one_live_event=True
        )
        assert missing_id is not None
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: (
                sql.strip().startswith("DROP TABLE") and f'"{schema}"."job_events__restore"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected orphan drop deadlock"),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert len(proxy.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        retry = retries[0]
        assert retry["operation"] == "absorb_orphan_rows"
        assert retry["schema"] == schema
        assert retry["table"] == "job_events"
        assert retry["detail"] == "injected orphan drop deadlock"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE id = $1', missing_id
            )
            == 1
        ), "the row missing from the live table must survive the retried absorb"
        assert not await _relation_exists(conn, schema, "job_events__restore")
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_compressed_archive_chunk_recovers_from_trash_drop_deadlock(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A real compressed archive chunk survives a disable round trip whose
    trash drop hits an injected ``40P01``: the failed transaction rolls back,
    retries, and converges with exact rows and zero debris."""
    schema = "tscompressedretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        job_id = await _seed_archived_parent_with_attempt(
            conn,
            schema,
            finished_at=now - timedelta(days=3),
            expire_at=now + timedelta(days=365),
        )
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => true) "
            f"FROM show_chunks('\"{schema}\".jobs_archive') c"
        )
        compressed = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND is_compressed",
            schema,
        )
        assert compressed >= 1, "the fixture must compress a real archive chunk"
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: (
                sql.strip().startswith("DROP TABLE")
                and f'"{schema}"."jobs_archive__hypertable_trash"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(
                detail="injected compressed trash drop deadlock"
            ),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert len(proxy.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        retry = retries[0]
        assert retry["operation"] == "absorb_orphan_rows"
        assert retry["schema"] == schema
        assert retry["table"] == "jobs_archive"
        assert retry["detail"] == "injected compressed trash drop deadlock"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == 1
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts_archive') == 1
        assert await conn.fetchval(f'SELECT id FROM "{schema}".jobs_archive') == job_id
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = $1",
                schema,
            )
            == 0
        ), "dropping the hypertable trash must drop its compressed chunks"
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_enable_retries_deadlocks_at_conversion_statement_boundaries(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Enable retries both a pre-locked foreign-key drop and hypertable
    creation, then converges every table without leaving conversion debris."""
    schema = "tsenableretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        create_fault = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: sql.strip().startswith("SELECT create_hypertable("),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected conversion deadlock"),
        )
        archive_fault = _DeadlockFaultConn(
            create_fault,
            predicate=lambda sql: (
                "DROP CONSTRAINT IF EXISTS job_attempts_archive_job_id_fkey" in sql
                and f'"{schema}".job_attempts_archive' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected archive drop deadlock"),
        )

        with structlog.testing.capture_logs() as captured:
            report = await enable_hypertables(
                archive_fault,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_ts_settings(timescale_dsn, schema),
            )

        assert len(create_fault.raised) == 1
        assert len(archive_fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 2
        assert {event["operation"] for event in retries} == {
            "create_hypertable",
            "drop_archive_attempts_foreign_key",
        }
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set(report.converted)
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM pg_constraint con "
                "JOIN pg_class t ON t.oid = con.conrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace "
                "WHERE n.nspname = $1 AND t.relname = 'job_attempts_archive' "
                "AND con.contype = 'f'",
                schema,
            )
            == 0
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_retries_deadlocks_while_restoring_vanilla_foreign_keys(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The event key's existing NOT VALID state and the absent archive key
    are both converged to validated keys when their restoration retries."""
    schema = "tsfkretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await _seed_parent_with_event(conn, schema, occurred_at=datetime.now(UTC))
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT job_events_job_id_fkey'
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events ADD CONSTRAINT job_events_job_id_fkey '
            f'FOREIGN KEY (job_id) REFERENCES "{schema}".jobs (id) '
            "ON DELETE CASCADE NOT VALID"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".job_attempts_archive '
            "DROP CONSTRAINT job_attempts_archive_job_id_fkey"
        )
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        archive_fault = _DeadlockFaultConn(
            conn,
            predicate=lambda sql: (
                "ADD CONSTRAINT job_attempts_archive_job_id_fkey" in sql
                and f'"{schema}"."job_attempts_archive"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected archive restore deadlock"),
        )
        event_fault = _DeadlockFaultConn(
            archive_fault,
            predicate=lambda sql: (
                sql.strip().startswith("ALTER TABLE")
                and "VALIDATE CONSTRAINT job_events_job_id_fkey" in sql
                and f'"{schema}".job_events' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected event restore deadlock"),
        )

        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                event_fault,  # pyright: ignore[reportArgumentType]  # Why: the proxy is the contract under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        assert len(event_fault.raised) == 1
        assert len(archive_fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 2
        assert {event["operation"] for event in retries} == {
            "restore_job_events_foreign_key",
            "restore_archive_attempts_foreign_key",
        }
        assert report.converted == ()
        assert report.archive_foreign_key_restored is True
        validated = await conn.fetch(
            "SELECT c.conname, c.convalidated FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = $1 AND c.conname IN "
            "('job_events_job_id_fkey', 'job_attempts_archive_job_id_fkey')",
            schema,
        )
        assert {row["conname"]: row["convalidated"] for row in validated} == {
            "job_events_job_id_fkey": True,
            "job_attempts_archive_job_id_fkey": True,
        }
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
