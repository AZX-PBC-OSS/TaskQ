"""End-to-end check that bundled migrations apply cleanly to a real PG18.

If these pass, the schema in :mod:`taskq.migrations` is loadable, the
runner records every file, and a second ``apply_pending`` call is a
no-op (idempotency).
"""

import asyncio
import contextlib
from datetime import UTC, datetime

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_uuid
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._fence_probes import committed_current_assignment, stable_current_assignment
from taskq.backend._sql_templates import COPY_FROM_COLUMNS
from taskq.exceptions import (
    QueueRetirementBlockedError,
    QueueRetirementSchemaError,
    QueueRetiringError,
)
from taskq.settings import TaskQSettings
from taskq.worker.queue_ops import retarget_queue_overrides, retire_queue, set_queue_max_concurrent
from taskq.worker.startup import sync_actor_config
from tests._pg_locks import wait_for_lock_waiter

pytestmark = pytest.mark.integration


async def test_discover_finds_initial_migration() -> None:
    migrations = migrate_mod.discover()
    assert migrations, "expected at least one bundled migration"
    first = migrations[0]
    assert first.version == "01.00.00_01"
    assert first.phase == "pre"
    assert first.description == "initial"


async def test_apply_pending_creates_schema(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    applied = await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    assert len(applied) == len(migrate_mod.discover())

    rows = await pg_conn.fetch(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = $1
        ORDER BY table_name
        """,
        settings.schema_name,
    )
    table_names = {r["table_name"] for r in rows}
    assert {
        "actor_config",
        "cron_schedules",
        "job_attempts",
        "job_attempts_archive",
        "job_events",
        "jobs",
        "jobs_archive",
        "maintenance_leader",
        "rate_limit_buckets",
        "reservation_slots",
        "schema_migrations",
        "workers",
    } <= table_names


async def test_apply_pending_is_idempotent(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    first = await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    assert first, "expected initial run to apply migrations"

    second = await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    assert second == [], "second apply should be a no-op"


async def test_dispatch_index_exists(pg_conn: asyncpg.Connection, settings: TaskQSettings) -> None:
    """Spot-check the most performance-critical index from"""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    row = await pg_conn.fetchrow(
        """
        SELECT indexdef
        FROM pg_indexes
        WHERE schemaname = $1 AND indexname = 'jobs_dispatch_idx'
        """,
        settings.schema_name,
    )
    assert row is not None
    assert "queue" in row["indexdef"]
    assert "priority" in row["indexdef"]
    assert "scheduled_at" in row["indexdef"]
    assert "status = 'pending'" in row["indexdef"]


# ── Archive tables () ──────────────────────────────────


async def test_copy_from_columns_match_jobs_table_exactly(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """COPY_FROM_COLUMNS is the single source of truth for both the
    enqueue_batch_fast COPY tuple and the archive sweep's explicit column
    lists. If a future migration adds a column to `jobs` without updating
    it, the archive sweep would silently stop archiving that column (data
    loss on prune) and the COPY path would fail or misalign. Lock the
    tuple to the actual table definition: exact set equality, no missing,
    no extras."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'jobs'
        """,
        settings.schema_name,
    )
    actual = {r["column_name"] for r in rows}
    declared = set(COPY_FROM_COLUMNS)
    assert declared == actual, (
        f"COPY_FROM_COLUMNS drifted from jobs table: "
        f"missing from tuple: {sorted(actual - declared)}, "
        f"not in table: {sorted(declared - actual)}"
    )


async def test_copy_enqueue_columns_are_copy_from_minus_server_stamped(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """COPY_ENQUEUE_COLUMNS (the enqueue COPY path) is COPY_FROM_COLUMNS
    minus exactly the columns the post-COPY fixup UPDATE stamps server-side
    or a DDL default covers.  Every omitted column must be safe to omit
    from COPY: nullable or carrying a DDL default - a not NULL column
    without a default would make the COPY insert fail outright.  Order is
    positional (the record tuples are built by hand), so it must be a
    order-preserving subsequence of COPY_FROM_COLUMNS.  ``status`` is
    written explicitly, as a status the INSERT trigger's gate ignores."""
    from taskq.backend._sql_templates import COPY_ENQUEUE_COLUMNS, COPY_ENQUEUE_STATUS

    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    assert "status" in COPY_ENQUEUE_COLUMNS
    assert COPY_ENQUEUE_STATUS != "pending"
    omitted = {
        "created_at",
        "scheduled_at",
        "schedule_to_close",
        "result_expires_at",
        "snooze_count",
        "rate_limit_blocked_count",
        "interrupt_count",
        "claim_epoch",
        # 01.00.24's workflow columns: vanilla enqueues never set them (the
        # DDL defaults apply); the engine's own statements write them.
        # parent_id is not omitted: the LIB-2 fan-out ledger's trailing
        # member rides the COPY (the enqueue contextvar stamps it; the
        # merge's one parent_id — two writers, one column).
        "deps_pending",
        "map_index",
        "step_key",
        "code_version",
        # The loop-budget trio (01.00.27/01.00.31): vanilla enqueues never
        # set them either (the DDL defaults: NULL / False / NULL; only the
        # loop driver's init statement writes them).
        "budget_deadline",
        "budget_paused",
        "budget_remaining_ms",
        # 01.00.38: only guarded workflow inserts stamp the requirement.
        "required_worker_schema",
    }
    assert set(COPY_ENQUEUE_COLUMNS) == set(COPY_FROM_COLUMNS) - omitted
    assert list(COPY_ENQUEUE_COLUMNS) == [c for c in COPY_FROM_COLUMNS if c not in omitted]

    rows = await pg_conn.fetch(
        """
        SELECT column_name, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'jobs'
        """,
        settings.schema_name,
    )
    by_col = {r["column_name"]: r for r in rows}
    for col in sorted(omitted):
        rec = by_col[col]
        assert rec["is_nullable"] == "YES" or rec["column_default"] is not None, (
            f"column {col!r} is omitted from COPY_ENQUEUE_COLUMNS but is NOT NULL "
            f"without a DDL default - the enqueue COPY path cannot omit it"
        )


async def test_enqueue_copy_record_arity_matches_columns(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The arity pin (the COPY record builder vs the column list it feeds).

    The record tuples in ``_enqueue_batch_fast``'s build loop are built BY
    HAND, positionally, against ``copy_enqueue_columns`` -- nothing in the
    type system ties their lengths together. The drift is not theoretical:
    01.00.26 added budget_deadline/budget_paused/budget_remaining_ms to
    COPY_FROM_COLUMNS (hence to COPY_ENQUEUE_COLUMNS) without touching the
    builder, and every enqueue_batch_fast COPY died in asyncpg's
    protocol.pyx copy_in with a bare "IndexError: tuple index out of
    range" -- a 39-wide record against 42 columns. The failure names
    nothing useful; the mirror-divergence pins reported it as an
    InMemory-vs-PG contract break. This pin fails at the seam instead:
    drive one real enqueue through the real builder and demand the
    record's width equals the column list's, with both named on failure.
    """
    from unittest.mock import patch

    from pydantic import BaseModel

    from taskq import EnqueueItem, TaskQ
    from taskq.actor import actor
    from taskq.migrate import apply_pending

    class _Payload(BaseModel):
        value: int

    schema = f"{settings.schema_name}_copy_arity"
    await apply_pending(pg_conn, schema=schema)

    captured: list[tuple[tuple[str, ...], tuple[object, ...]]] = []
    orig = asyncpg.Connection.copy_records_to_table

    async def _probe(
        self: asyncpg.Connection,
        table: str,
        *,
        records: list[tuple[object, ...]],
        columns: tuple[str, ...],
        schema_name: str | None,
        **kw: object,
    ) -> str:
        captured.append((tuple(columns), tuple(records[0])))
        result = await orig(
            self,
            table,
            records=records,
            columns=columns,
            schema_name=schema_name,
            **kw,  # pyright: ignore[reportUnknownArgumentType]  # Why: the probe mirrors asyncpg's own signature; the pass-through is the real call.
        )
        return result  # pyright: ignore[reportReturnType]  # Why: asyncpg's COPY returns a COPY-status str; the stub's declared str matches the real call's shape.

    @actor(name="copy_arity_probe_actor")
    async def _probe_actor(payload: _Payload) -> None: ...

    async with TaskQ(dsn=str(settings.pg_dsn), schema=schema) as tq:
        with patch.object(asyncpg.Connection, "copy_records_to_table", _probe):
            await tq.enqueue_batch_fast(
                [EnqueueItem(actor_ref=_probe_actor, payload=_Payload(value=1))]
            )

    assert captured, "the COPY probe saw no call - the builder's path changed"
    for columns, record in captured:
        assert len(record) == len(columns), (
            f"COPY record arity desynced from copy_enqueue_columns: "
            f"record has {len(record)} elements, the column list has {len(columns)} "
            f"({columns[len(record) :]} unwritten). asyncpg's copy_in fails this shape "
            f"with a bare IndexError from protocol.pyx. Extend the record builder in "
            f"_enqueue_batch_fast OR add the columns to _COPY_ENQUEUE_OMITTED - "
            f"whichever the column's writer contract says."
        )


async def test_jobs_archive_columns_match_jobs_plus_archive_fields(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    jobs_cols = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'jobs'
        ORDER BY ordinal_position
        """,
        settings.schema_name,
    )
    archive_cols = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'jobs_archive'
        ORDER BY ordinal_position
        """,
        settings.schema_name,
    )

    jobs_col_map = {r["column_name"]: r for r in jobs_cols}
    archive_col_map = {r["column_name"]: r for r in archive_cols}

    for name in jobs_col_map:
        assert name in archive_col_map, f"jobs column {name!r} missing from jobs_archive"

    assert "archived_at" in archive_col_map
    assert archive_col_map["archived_at"]["is_nullable"] == "NO"
    assert "expire_at" in archive_col_map
    assert archive_col_map["expire_at"]["is_nullable"] == "NO"


async def test_job_attempts_archive_columns_match_job_attempts(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    attempts_cols = await pg_conn.fetch(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'job_attempts'
        ORDER BY ordinal_position
        """,
        settings.schema_name,
    )
    archive_cols = await pg_conn.fetch(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'job_attempts_archive'
        ORDER BY ordinal_position
        """,
        settings.schema_name,
    )

    attempts_names = {r["column_name"] for r in attempts_cols}
    archive_names = {r["column_name"] for r in archive_cols}
    assert attempts_names == archive_names, (
        f"job_attempts columns {attempts_names - archive_names} missing from "
        f"job_attempts_archive; extra: {archive_names - attempts_names}"
    )

    fk_rows = await pg_conn.fetch(
        """
        SELECT tc.constraint_name, kcu.column_name,
               ccu.table_name AS ref_table
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        JOIN information_schema.constraint_column_usage ccu
            ON tc.constraint_name = ccu.constraint_name
            AND tc.table_schema = ccu.table_schema
        WHERE tc.table_schema = $1
            AND tc.table_name = 'job_attempts_archive'
            AND tc.constraint_type = 'FOREIGN KEY'
        """,
        settings.schema_name,
    )
    assert any(
        r["column_name"] == "job_id" and r["ref_table"] == "jobs_archive" for r in fk_rows
    ), "job_attempts_archive.job_id must reference jobs_archive"

    fk_delete_rows = await pg_conn.fetch(
        """
        SELECT rc.delete_rule
        FROM information_schema.referential_constraints rc
        JOIN information_schema.table_constraints tc
            ON rc.constraint_name = tc.constraint_name
            AND rc.constraint_schema = tc.constraint_schema
        WHERE tc.table_schema = $1
            AND tc.table_name = 'job_attempts_archive'
            AND tc.constraint_type = 'FOREIGN KEY'
        """,
        settings.schema_name,
    )
    assert any(r["delete_rule"] == "CASCADE" for r in fk_delete_rows), (
        "job_attempts_archive FK must use ON DELETE CASCADE"
    )


async def test_archive_indexes_exist(pg_conn: asyncpg.Connection, settings: TaskQSettings) -> None:
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    index_names = await pg_conn.fetch(
        """
        SELECT indexname FROM pg_indexes
        WHERE schemaname = $1
            AND indexname IN (
                'jobs_archive_expire_at_idx',
                'jobs_archive_finished_at_idx'
            )
        """,
        settings.schema_name,
    )
    found = {r["indexname"] for r in index_names}
    assert {
        "jobs_archive_expire_at_idx",
        "jobs_archive_finished_at_idx",
    } <= found

    # 01.00.44_11 drops the per-job key: (job_id) is a strict prefix of the
    # primary key, so the per-job archive read is served by the PK and the
    # index only paid a second entry per archived attempt row.
    redundant = await pg_conn.fetchval(
        """
        SELECT indexname FROM pg_indexes
        WHERE schemaname = $1 AND indexname = 'job_attempts_archive_job_id_idx'
        """,
        settings.schema_name,
    )
    assert redundant is None


async def test_archive_table_comments_exist(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    for table in ("jobs_archive", "job_attempts_archive"):
        row = await pg_conn.fetchrow(
            """
            SELECT obj_description(
                ($1 || '.' || $2)::regclass, 'pg_class'
            ) AS comment
            """,
            settings.schema_name,
            table,
        )
        assert row is not None and row["comment"] is not None, f"{table} missing table comment"


async def test_cron_schedules_has_consecutive_failures_column(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1
            AND table_name = 'cron_schedules'
            AND column_name = 'consecutive_failures'
        """,
        settings.schema_name,
    )
    assert len(rows) == 1, "consecutive_failures column missing from cron_schedules"
    col = rows[0]
    assert col["data_type"] == "integer"
    assert col["is_nullable"] == "NO"
    assert col["column_default"] == "0"


async def test_cron_schedules_has_disabled_by_column(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The ``01.00.19_02_pre_cron_disabled_by`` migration adds a nullable
    ``disabled_by text`` column to ``cron_schedules``: the ownership model's
    who-disabled-it marker ('auto' = the cron loop's failure-count
    auto-disable, 'operator' = a deliberate disable, NULL = enabled or
    disabled before ownership was tracked)."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1
            AND table_name = 'cron_schedules'
            AND column_name = 'disabled_by'
        """,
        settings.schema_name,
    )
    assert len(rows) == 1, "disabled_by column missing from cron_schedules"
    col = rows[0]
    assert col["data_type"] == "text"
    assert col["is_nullable"] == "YES"
    assert col["column_default"] is None

    # The allowed values are enforced: NULL (enabled / pre-ownership) passes,
    # the two ownership markers pass, anything else is rejected.
    await pg_conn.execute(
        f'INSERT INTO "{settings.schema_name}".cron_schedules'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "(id, actor, cron_expr, next_fire_at, enabled, disabled_by) "
        "VALUES ($1, $2, '0 * * * *', statement_timestamp(), false, 'operator')",
        new_uuid(),
        "disabled_by_check_probe",
    )
    with pytest.raises(asyncpg.CheckViolationError):
        await pg_conn.execute(
            f'INSERT INTO "{settings.schema_name}".cron_schedules'  # noqa: S608
            "(id, actor, cron_expr, next_fire_at, enabled, disabled_by) "
            "VALUES ($1, $2, '0 * * * *', statement_timestamp(), false, 'nobody')",
            new_uuid(),
            "disabled_by_check_probe_bad",
        )


async def test_queues_has_max_concurrent_column(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The ``01.00.04_01_pre_queue_concurrency`` migration adds a nullable
    ``max_concurrent int`` column to the ``queues`` table."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema = $1
            AND table_name = 'queues'
            AND column_name = 'max_concurrent'
        """,
        settings.schema_name,
    )
    assert len(rows) == 1, "max_concurrent column missing from queues"
    col = rows[0]
    assert col["data_type"] == "integer"
    assert col["is_nullable"] == "YES"


async def test_queues_has_paused_at_column(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """``01.00.49_01_pre_queue_paused_at`` adds a nullable ``paused_at``
    timestamp whose default state is NULL (running).

    Nullable with no default is the metadata-only property the migration's
    lock note claims: an existing ``queues`` row is not rewritten and reads
    back unpaused.
    """
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1
            AND table_name = 'queues'
            AND column_name = 'paused_at'
        """,
        settings.schema_name,
    )
    assert len(rows) == 1, "paused_at column missing from queues"
    col = rows[0]
    assert col["data_type"] == "timestamp with time zone"
    assert col["is_nullable"] == "YES"
    assert col["column_default"] is None, (
        "a column default would make a fresh queue look paused; NULL is the "
        "running state, and the metadata-only ADD COLUMN needs no stored "
        "missing value"
    )


async def test_queue_cap_seed_helper_requires_current_queue_row_schema(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """Queue setters need the latest column in their shared returned-row shape."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_01")

    with pytest.raises(asyncpg.UndefinedColumnError, match="retiring_at"):
        await set_queue_max_concurrent(
            pg_conn, "schema_floor_probe", 4, schema=schema, if_unset=True
        )

    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_02")
    row = await set_queue_max_concurrent(
        pg_conn, "schema_floor_probe", 4, schema=schema, if_unset=True
    )
    assert row.max_concurrent == 4
    assert row.paused_at is None
    assert row.retiring_at is None


async def test_reservation_slots_has_draining_column(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """``01.00.50_01_pre_reservation_slots_draining`` adds a ``draining
    boolean NOT NULL DEFAULT false`` column to ``reservation_slots``.

    NOT NULL with a constant default is the shape the shrink path needs:
    every slot is owned by the cap unless it is explicitly marked
    draining, and a constant default keeps the ADD COLUMN metadata-only
    (no table rewrite on PostgreSQL 11+).
    """
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        """
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1
            AND table_name = 'reservation_slots'
            AND column_name = 'draining'
        """,
        settings.schema_name,
    )
    assert len(rows) == 1, "draining column missing from reservation_slots"
    col = rows[0]
    assert col["data_type"] == "boolean"
    assert col["is_nullable"] == "NO"
    assert col["column_default"] == "false"


async def test_new_reservation_slots_default_to_draining_false(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """A slot inserted without naming ``draining`` reads ``false``: the
    column default, not the writer, is the single source of the
    not-draining state."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    await pg_conn.execute(
        f'INSERT INTO "{settings.schema_name}".reservation_slots'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "(bucket_name, slot_index) VALUES ($1, 0)",
        "draining_default_probe",
    )
    draining = await pg_conn.fetchval(
        f'SELECT draining FROM "{settings.schema_name}".reservation_slots'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " WHERE bucket_name = $1 AND slot_index = 0",
        "draining_default_probe",
    )
    assert draining is False


async def test_draining_migration_does_not_backfill_existing_reservation_slots(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """Upgrading a populated schema adds the default without rewriting rows.

    The ctid alone cannot prove that: a full table rewrite renumbers from
    (0,1), so an unchanged ctid masquerades as "no rewrite" even when every
    row was rewritten. The catalog carries the real proof: a rewrite hands
    the table a new ``relfilenode``, and the metadata-only fast path leaves
    the default in ``pg_attribute`` (``atthasmissing`` with the constant
    ``false`` as the missing value) instead of stamping it into rows.
    """
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.49_02")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".reservation_slots'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "(bucket_name, slot_index) VALUES ($1, 0)",
        "draining_upgrade_probe",
    )
    before = await pg_conn.fetchrow(
        f'SELECT ctid::text AS ctid FROM "{schema}".reservation_slots'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " WHERE bucket_name = $1 AND slot_index = 0",
        "draining_upgrade_probe",
    )
    assert before is not None
    relfilenode_before = await pg_conn.fetchval(
        "SELECT c.relfilenode FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'reservation_slots'",
        schema,
    )
    assert relfilenode_before is not None

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.50_01")

    assert [migration.key for migration in applied] == ["01.00.50_01:pre"]
    after = await pg_conn.fetchrow(
        f'SELECT ctid::text AS ctid, draining FROM "{schema}".reservation_slots'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " WHERE bucket_name = $1 AND slot_index = 0",
        "draining_upgrade_probe",
    )
    assert after is not None
    assert after["draining"] is False
    assert after["ctid"] == before["ctid"], (
        "the upgrade rewrote an existing slot; a constant-default ADD COLUMN "
        "must leave its row version untouched"
    )
    relfilenode_after = await pg_conn.fetchval(
        "SELECT c.relfilenode FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'reservation_slots'",
        schema,
    )
    assert relfilenode_after == relfilenode_before, (
        "the table's storage identity changed: the migration rewrote rows "
        "rather than adding the column in the catalog"
    )
    attribute = await pg_conn.fetchrow(
        "SELECT a.atthasmissing, a.attmissingval::text AS missing "
        "FROM pg_attribute a "
        "JOIN pg_class c ON a.attrelid = c.oid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'reservation_slots' "
        "AND a.attname = 'draining'",
        schema,
    )
    assert attribute is not None
    # "{f}" is PostgreSQL's catalog rendering of the one-element missing
    # value false — the constant default the metadata-only path stores.
    assert attribute["atthasmissing"] is True and attribute["missing"] == "{f}", (
        "the default must live in the catalog as the constant false, not be stamped into every row"
    )


# ── Actor-declared defaults (01.00.58_01) ─────────────────────────────


async def test_actor_config_has_nullable_actor_defaults_columns(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """``01.00.58_01`` adds ``default_priority smallint`` and ``actor_tags
    text[]`` to ``actor_config``, both nullable with no column default.

    The absent default is the contract, not a detail: NULL is the unsynced
    state every row written before this migration reads, and a stored default
    would make those rows read as if their actor had declared one.
    """
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    rows = await pg_conn.fetch(
        "SELECT column_name, data_type, is_nullable, column_default "
        "FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = 'actor_config' "
        "AND column_name = ANY($2::text[])",
        settings.schema_name,
        ["default_priority", "actor_tags"],
    )
    columns = {row["column_name"]: row for row in rows}
    assert set(columns) == {"default_priority", "actor_tags"}, columns
    assert columns["default_priority"]["data_type"] == "smallint"
    assert columns["actor_tags"]["data_type"] == "ARRAY"
    for name, column in columns.items():
        assert column["is_nullable"] == "YES", name
        assert column["column_default"] is None, (
            f"{name} must have no column default: NULL is the unsynced state, "
            "and a default would make every pre-existing actor row read as "
            "authoritatively declared"
        )


async def test_actor_config_preserves_authoritative_zero_default_priority(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """An explicit zero priority is authoritative, not the unsynced NULL state."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema)

    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue, default_priority)'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " VALUES ($1, 'default', 0)",
        "zero_priority_actor",
    )

    stored = await pg_conn.fetchval(
        f'SELECT default_priority FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "zero_priority_actor",
    )
    assert stored == 0


async def test_actor_defaults_upgrade_leaves_existing_rows_unsynced(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """Upgrading a populated ``01.00.57`` schema adds both columns in the
    catalog alone: an actor row written before the upgrade reads NULL for
    both, and keeps its row version and the table's storage identity.
    """
    schema = settings.schema_name
    actor_name = "pre_upgrade_actor"
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.57_01")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue, max_concurrent)'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " VALUES ($1, 'default', 4)",
        actor_name,
    )
    before = await pg_conn.fetchrow(
        f'SELECT ctid::text AS ctid FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        actor_name,
    )
    assert before is not None
    relfilenode_before = await pg_conn.fetchval(
        "SELECT c.relfilenode FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'actor_config'",
        schema,
    )
    assert relfilenode_before is not None

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.58_01")

    assert [migration.key for migration in applied] == ["01.00.58_01:pre"]
    after = await pg_conn.fetchrow(
        f'SELECT ctid::text AS ctid, default_priority, actor_tags FROM "{schema}".actor_config'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " WHERE actor = $1",
        actor_name,
    )
    assert after is not None
    assert after["default_priority"] is None
    assert after["actor_tags"] is None
    assert after["ctid"] == before["ctid"], (
        "the upgrade rewrote an existing actor row; a nullable ADD COLUMN with "
        "no default must leave row versions untouched"
    )
    relfilenode_after = await pg_conn.fetchval(
        "SELECT c.relfilenode FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'actor_config'",
        schema,
    )
    assert relfilenode_after == relfilenode_before, (
        "the table's storage identity changed: the migration rewrote rows "
        "rather than adding the columns in the catalog"
    )


@pytest.mark.parametrize(
    ("actor_tags", "expected"),
    [
        pytest.param(None, None, id="unsynced"),
        pytest.param([], [], id="empty"),
        pytest.param(["a", "b"], ["a", "b"], id="one_dimensional"),
    ],
)
async def test_actor_config_accepts_supported_actor_tags_shapes(
    pg_conn: asyncpg.Connection,
    settings: TaskQSettings,
    actor_tags: list[str] | None,
    expected: list[str] | None,
) -> None:
    """NULL (unsynced), an empty tag list (authoritatively none), and a plain
    1D list (the stored defaults) all round-trip through the constraint."""
    schema = settings.schema_name
    actor_name = "shape_actor"
    await migrate_mod.apply_pending(pg_conn, schema=schema)

    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue, actor_tags)'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        " VALUES ($1, 'default', $2)",
        actor_name,
        actor_tags,
    )

    stored = await pg_conn.fetchval(
        f'SELECT actor_tags FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        actor_name,
    )
    assert (None if stored is None else list(stored)) == expected


@pytest.mark.parametrize(
    "actor_tags",
    [
        pytest.param([["a"], ["b"]], id="two_dimensional"),
        pytest.param(["a", None], id="sql_null_element"),
    ],
)
async def test_actor_config_rejects_malformed_actor_tags_shapes(
    pg_conn: asyncpg.Connection,
    settings: TaskQSettings,
    actor_tags: list[object],
) -> None:
    """A multidimensional array or an array holding SQL NULL would reach Python
    as the wrong shape (nested lists, or ``None`` inside a ``tuple[str, ...]``), so
    the storage boundary refuses both rather than letting a reader discover
    them."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema)

    with pytest.raises(asyncpg.exceptions.CheckViolationError):
        await pg_conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue, actor_tags)'  # noqa: S608  # Why: schema is a fixture-provided identifier.
            " VALUES ($1, 'default', $2)",
            "malformed_shape_actor",
            actor_tags,
        )


async def test_actor_defaults_migration_reapplies_over_its_own_result(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """A re-apply with no ledger row for the file must converge, not fail.

    ``taskq migrate up`` is the documented heal: the next run re-executes a
    file the ledger does not record, so a schema whose DDL already landed (a
    hand-applied column, a ledger row removed during recovery) must come out
    unchanged. The guarded ``ADD CONSTRAINT`` has to skip, and ``VALIDATE``
    has to accept a constraint it already validated.
    """
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema)
    await pg_conn.execute(
        f'DELETE FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "01.00.58_01:pre",
    )

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema)

    assert [migration.key for migration in applied] == ["01.00.58_01:pre"]
    constraints = await pg_conn.fetch(
        "SELECT c.conname, c.convalidated FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = $1 AND t.relname = 'actor_config' "
        "AND c.conname = 'actor_config_actor_tags_1d_no_nulls'",
        schema,
    )
    assert len(constraints) == 1, (
        f"the re-apply landed {len(constraints)} copies of the constraint; the "
        "ADD CONSTRAINT guard must skip what already exists"
    )
    assert constraints[0]["convalidated"] is True


# ── Cron overlap policy (01.00.59_01) ──────────────────────────────────


async def test_cron_schedules_overlap_policy_column_default_check_and_comment(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """``01.00.59_01`` adds ``overlap_policy`` with default ``'allow'``, a
    validated allow/skip CHECK, and a column comment describing the mode."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema)

    column = await pg_conn.fetchrow(
        "SELECT data_type, is_nullable, column_default "
        "FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = 'cron_schedules' "
        "AND column_name = 'overlap_policy'",
        schema,
    )
    assert column is not None
    assert column["data_type"] == "text"
    assert column["is_nullable"] == "NO"
    assert column["column_default"] == "'allow'::text"

    constraint = await pg_conn.fetchrow(
        "SELECT c.convalidated, pg_get_constraintdef(c.oid) AS definition "
        "FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = $1 AND t.relname = 'cron_schedules' "
        "AND c.conname = 'cron_schedules_overlap_policy_check'",
        schema,
    )
    assert constraint is not None
    assert constraint["convalidated"] is True
    assert "allow" in constraint["definition"]
    assert "skip" in constraint["definition"]

    comment = await pg_conn.fetchval(
        "SELECT col_description(a.attrelid, a.attnum) "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'cron_schedules' "
        "AND a.attname = 'overlap_policy'",
        schema,
    )
    assert comment is not None and "allow" in comment and "skip" in comment

    # An old writer omitting the column lands on 'allow'; explicit values pass
    # and anything outside the allowed set is rejected by the CHECK.
    await pg_conn.execute(
        f'INSERT INTO "{schema}".cron_schedules (id, actor, cron_expr, next_fire_at) '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "VALUES ($1, 'overlap_default_actor', '0 * * * *', $2)",
        new_uuid(),
        datetime.now(UTC),
    )
    stored_default = await pg_conn.fetchval(
        f'SELECT overlap_policy FROM "{schema}".cron_schedules WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "overlap_default_actor",
    )
    assert stored_default == "allow"

    await pg_conn.execute(
        f'INSERT INTO "{schema}".cron_schedules (id, actor, cron_expr, next_fire_at, overlap_policy) '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "VALUES ($1, 'overlap_skip_actor', '0 * * * *', $2, 'skip')",
        new_uuid(),
        datetime.now(UTC),
    )
    with pytest.raises(asyncpg.exceptions.CheckViolationError):
        await pg_conn.execute(
            f'INSERT INTO "{schema}".cron_schedules (id, actor, cron_expr, next_fire_at, overlap_policy) '  # noqa: S608  # Why: schema is a fixture-provided identifier.
            "VALUES ($1, 'overlap_bad_actor', '0 * * * *', $2, 'bogus')",
            new_uuid(),
            datetime.now(UTC),
        )


async def test_cron_overlap_policy_upgrade_backfills_existing_rows_in_place(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """Upgrading a populated ``01.00.58`` schema defaults existing rows to
    ``'allow'`` via the catalog default without rewriting their row versions or
    the table's storage identity."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.58_01")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".cron_schedules (id, actor, cron_expr, next_fire_at) '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "VALUES ($1, 'pre_overlap_actor', '0 * * * *', $2)",
        new_uuid(),
        datetime.now(UTC),
    )
    before = await pg_conn.fetchrow(
        f'SELECT ctid::text AS ctid FROM "{schema}".cron_schedules WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "pre_overlap_actor",
    )
    assert before is not None
    relfilenode_before = await pg_conn.fetchval(
        "SELECT c.relfilenode FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'cron_schedules'",
        schema,
    )

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.59_01")

    assert [migration.key for migration in applied] == ["01.00.59_01:pre"]
    after = await pg_conn.fetchrow(
        f'SELECT ctid::text AS ctid, overlap_policy FROM "{schema}".cron_schedules '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "WHERE actor = $1",
        "pre_overlap_actor",
    )
    assert after is not None
    assert after["overlap_policy"] == "allow"
    assert after["ctid"] == before["ctid"], (
        "the upgrade rewrote an existing schedule row; a NOT NULL ADD COLUMN with "
        "a constant default must leave row versions untouched"
    )
    relfilenode_after = await pg_conn.fetchval(
        "SELECT c.relfilenode FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'cron_schedules'",
        schema,
    )
    assert relfilenode_after == relfilenode_before


async def test_cron_overlap_policy_migration_reapplies_over_its_own_result(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """Removing the ledger row and re-applying must converge, not fail or
    duplicate the CHECK constraint."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema)
    await pg_conn.execute(
        f'DELETE FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "01.00.59_01:pre",
    )

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema)

    assert [migration.key for migration in applied] == ["01.00.59_01:pre"]
    constraints = await pg_conn.fetch(
        "SELECT c.convalidated FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = $1 AND t.relname = 'cron_schedules' "
        "AND c.conname = 'cron_schedules_overlap_policy_check'",
        schema,
    )
    assert len(constraints) == 1
    assert constraints[0]["convalidated"] is True


async def test_jobs_active_cron_schedule_index_shape_and_reapply(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """``01.00.59_02`` builds the partial expression index the overlap
    preflight seeks, accepts oversized legacy provenance metadata through its
    36-byte predicate guard, and is valid and idempotent on re-apply."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.59_01")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, metadata) "
        "VALUES ($1, 'legacy', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
        "jsonb_build_object('cron_schedule_id', $2::text))",
        new_uuid(),
        "x" * 4096,
    )

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.59_02")
    assert [migration.key for migration in applied] == ["01.00.59_02:pre"]

    row = await pg_conn.fetchrow(
        "SELECT ix.indisvalid AS valid, "
        "pg_get_indexdef(ix.indexrelid) AS indexdef, "
        "pg_get_expr(ix.indpred, ix.indrelid) AS predicate "
        "FROM pg_class c "
        "JOIN pg_index ix ON ix.indexrelid = c.oid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'jobs_active_cron_schedule_idx'",
        schema,
    )
    assert row is not None, "01.00.59_02 did not build jobs_active_cron_schedule_idx"
    assert row["valid"] is True
    indexdef = str(row["indexdef"])
    assert "metadata ->> 'cron_schedule_id'" in indexdef
    assert "id" in indexdef
    predicate = " ".join(str(row["predicate"]).split())
    assert "status" in predicate and "pending" in predicate and "running" in predicate
    assert "cron_schedule_id" in predicate and "36" in predicate

    await pg_conn.execute(
        f'DELETE FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "01.00.59_02:pre",
    )
    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.59_02")
    assert [migration.key for migration in applied] == ["01.00.59_02:pre"]
    still_valid = await pg_conn.fetchval(
        "SELECT ix.indisvalid FROM pg_class c "
        "JOIN pg_index ix ON ix.indexrelid = c.oid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'jobs_active_cron_schedule_idx'",
        schema,
    )
    assert still_valid is True


async def test_jobs_archive_batch_id_index_shape_and_reapply(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """``01.00.60_01`` builds the partial expression index the batch lookup
    archive probe seeks, accepts oversized and 36-byte non-UUID legacy metadata
    through its 36-byte predicate guard, and is valid and idempotent on
    re-apply."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.59_02")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".jobs_archive '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, "
        "expire_at, metadata) "
        "VALUES ($1, 'legacy', 'default', '{}'::jsonb, 'succeeded', 3, 'transient', "
        "now() + interval '1 day', jsonb_build_object('batch_id', $2::text)), "
        "($3, 'legacy', 'default', '{}'::jsonb, 'succeeded', 3, 'transient', "
        "now() + interval '1 day', jsonb_build_object('batch_id', $4::text))",
        new_uuid(),
        "x" * 4096,
        new_uuid(),
        "z" * 36,
    )

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.60_01")
    assert [migration.key for migration in applied] == ["01.00.60_01:pre"]

    row = await pg_conn.fetchrow(
        "SELECT ix.indisvalid AS valid, "
        "pg_get_indexdef(ix.indexrelid) AS indexdef, "
        "pg_get_expr(ix.indpred, ix.indrelid) AS predicate "
        "FROM pg_class c "
        "JOIN pg_index ix ON ix.indexrelid = c.oid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'jobs_archive_batch_id_idx'",
        schema,
    )
    assert row is not None, "01.00.60_01 did not build jobs_archive_batch_id_idx"
    assert row["valid"] is True
    indexdef = str(row["indexdef"])
    assert "metadata ->> 'batch_id'" in indexdef
    assert "::uuid" not in indexdef
    predicate = " ".join(str(row["predicate"]).split())
    assert "metadata ? 'batch_id'" in predicate
    assert "octet_length" in predicate and "= 36" in predicate
    assert "::uuid" not in predicate

    await pg_conn.execute(
        f'DELETE FROM "{schema}".schema_migrations WHERE version = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "01.00.60_01:pre",
    )
    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.60_01")
    assert [migration.key for migration in applied] == ["01.00.60_01:pre"]
    still_valid = await pg_conn.fetchval(
        "SELECT ix.indisvalid FROM pg_class c "
        "JOIN pg_index ix ON ix.indexrelid = c.oid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = 'jobs_archive_batch_id_idx'",
        schema,
    )
    assert still_valid is True


async def test_queue_override_and_retiring_columns_added_without_backfill(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.60_01")

    job_id = new_uuid()
    await pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "(id, actor, queue, payload, max_attempts, retry_kind) "
        "VALUES ($1, 'pre_061_actor', 'pre_061_q', '{}'::jsonb, 3, 'transient')",
        job_id,
    )

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema)
    assert [migration.key for migration in applied] == [
        "01.00.61_01:pre",
        "01.00.61_02:pre",
        "01.00.61_03:pre",
        "01.00.61_04:pre",
        "01.00.61_04:post",
        "01.00.61_05:pre",
        "01.00.61_05:post",
        "01.00.61_06:pre",
        "01.00.61_06:post",
        "01.00.61_07:pre",
        "01.00.61_07:post",
        "01.00.61_08:pre",
        "01.00.61_09:pre",
        "01.00.61_10:pre",
        "01.00.61_11:pre",
        "01.00.61_12:post",
        "01.00.61_13:post",
        "01.00.61_14:pre",
        "01.00.61_15:pre",
        "01.00.61_16:pre",
        "01.00.61_17:pre",
    ]

    columns = await pg_conn.fetch(
        """
        SELECT table_name, column_name, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1
          AND (table_name, column_name) IN (
              ('jobs', 'queue_override'),
              ('jobs_archive', 'queue_override'),
              ('queues', 'retiring_at')
          )
        ORDER BY table_name, column_name
        """,
        schema,
    )
    assert len(columns) == 3
    for col in columns:
        assert col["is_nullable"] == "YES"
        assert col["column_default"] is None
        expected_type = (
            "timestamp with time zone" if col["column_name"] == "retiring_at" else "text"
        )
        assert col["data_type"] == expected_type

    existing = await pg_conn.fetchrow(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        job_id,
    )
    assert existing is not None and existing["queue_override"] is None

    await pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, retiring_at) '  # noqa: S608  # Why: schema is a fixture-provided identifier.
        "VALUES ('pre_061_retiring', now())"
    )
    with pytest.raises(asyncpg.CheckViolationError) as exc_info:
        await pg_conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-provided identifier.
            "(actor, queue, payload, max_attempts, retry_kind) "
            "VALUES ('fence_insert', 'pre_061_retiring', '{}'::jsonb, 3, 'transient')"
        )
    assert exc_info.value.constraint_name == "jobs_queue_not_retiring"
    assert exc_info.value.sqlstate == "23514"

    with pytest.raises(asyncpg.CheckViolationError) as exc_info:
        await pg_conn.execute(
            f'UPDATE "{schema}".jobs SET queue = $1 WHERE id = $2',  # noqa: S608  # Why: schema is a fixture-provided identifier.
            "pre_061_retiring",
            job_id,
        )
    assert exc_info.value.constraint_name == "jobs_queue_not_retiring"

    # Re-pend updates that do not touch queue/queue_override drain freely.
    await pg_conn.execute(
        f'UPDATE "{schema}".jobs SET scheduled_at = clock_timestamp() WHERE id = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier.
        job_id,
    )


async def test_actor_move_before_the_retirement_column_still_completes(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """A pre-61_02 schema has no retirement concept to preflight."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_01")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: schema is a fixture-provided identifier; values are $N-bound.
        "pre_061_02_move_actor",
        "pre_061_02_old_queue",
    )

    async with pg_conn.transaction(isolation="repeatable_read"):
        result = await move_actor_queue(
            pg_conn,
            "pre_061_02_move_actor",
            "pre_061_02_new_queue",
            schema=schema,
        )

    assert result.from_queue == "pre_061_02_old_queue"
    assert result.to_queue == "pre_061_02_new_queue"
    assert (
        await pg_conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier; actor is $1-bound.
            "pre_061_02_move_actor",
        )
        == "pre_061_02_new_queue"
    )


async def test_boot_sync_before_the_retirement_column_still_completes(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """A missing retirement column must not abort the boot transaction."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_01")

    async with pg_conn.transaction(isolation="repeatable_read"):
        await sync_actor_config(
            pg_conn,
            [
                ActorConfig(
                    actor="pre_061_02_boot_actor",
                    max_concurrent=None,
                    queue="pre_061_02_boot_queue",
                )
            ],
            schema=schema,
        )

    assert (
        await pg_conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier; actor is $1-bound.
            "pre_061_02_boot_actor",
        )
        == "pre_061_02_boot_queue"
    )


async def test_boot_sync_before_the_retirement_marker_refuses_a_visible_retirement(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The pre-61_03 fallback must not discard the visible retirement row."""
    schema = settings.schema_name
    queue = "pre_061_03_boot_retiring"
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_02")
    await pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, retiring_at) VALUES ($1, now())',  # noqa: S608  # Why: schema is a fixture-provided identifier; queue is $1-bound.
        queue,
    )

    async with pg_conn.transaction(isolation="repeatable_read"):
        with pytest.raises(QueueRetiringError) as exc_info:
            await sync_actor_config(
                pg_conn,
                [ActorConfig(actor="pre_061_03_boot_actor", max_concurrent=None, queue=queue)],
                schema=schema,
            )
        assert exc_info.value.queue == queue

    assert (
        await pg_conn.fetchval(
            f'SELECT actor FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier; actor is $1-bound.
            "pre_061_03_boot_actor",
        )
        is None
    )


async def test_retirement_fence_seed_includes_a_writer_that_commits_during_install(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The marker seed and trigger install must exclude intervening queue writes."""
    schema = settings.schema_name
    queue = "migration_retiring_q"
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_02")
    await pg_conn.execute(f'INSERT INTO "{schema}".queues (name) VALUES ($1)', queue)  # noqa: S608  # Why: schema is a fixture-provided identifier; queue is $1-bound.

    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    writer = await asyncpg.connect(str(settings.pg_dsn))
    try:
        async with writer.transaction():
            await writer.execute(
                f'UPDATE "{schema}".queues SET retiring_at = clock_timestamp() WHERE name = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier; queue is $1-bound.
                queue,
            )
            migration = asyncio.create_task(
                migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_03")
            )
            await wait_for_lock_waiter(
                writer,
                query_fragment="queues_retirement_fence_sync",
                schema=schema,
                timeout_s=5.0,
            )
        await migration
    finally:
        if migration is not None and not migration.done():
            migration.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await migration
        await writer.close()

    markers = await pg_conn.fetch(
        f'SELECT queue FROM "{schema}".queue_retirement_fences'  # noqa: S608  # Why: schema is a fixture-provided identifier.
    )
    assert {row["queue"] for row in markers} == {queue}

    async with pg_conn.transaction(isolation="repeatable_read"):
        with pytest.raises(asyncpg.CheckViolationError) as exc_info:
            await pg_conn.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-provided identifier.
                "(actor, queue, payload, max_attempts, retry_kind) "
                "VALUES ('migration_actor', $1, '{}'::jsonb, 3, 'transient')",
                queue,
            )
        assert exc_info.value.constraint_name == "jobs_queue_not_retiring"


async def test_assignment_fence_seed_includes_a_writer_that_commits_during_install(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The assignment-marker seed and trigger install exclude intervening writes.

    A writer committing an assignment while 01.00.61_12 installs must land
    in the seed (the CREATE TRIGGER table lock excludes it from the gap
    between the seed and trigger activation, exactly the retirement fence's
    install discipline), and the seeded marker must then serve the guard it
    exists for: a snapshot-isolated retirement whose count cannot see the
    writer's row still refuses on the committed marker.
    """
    schema = settings.schema_name
    queue = "migration_assignment_q"
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_11")

    settings_dsn = str(settings.pg_dsn)
    retiring = await asyncpg.connect(settings_dsn)
    writer = await asyncpg.connect(settings_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    try:
        # The retirement caller's snapshot is fixed before the writer's row
        # commits, so its count cannot see the assignment the marker names.
        async with retiring.transaction(isolation="repeatable_read"):
            assert await retiring.fetchval("SELECT 1") == 1

            async with writer.transaction():
                await writer.execute(
                    f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is a fixture-provided identifier; values are $N-bound.
                    "VALUES ('migration_seed_actor', $1)",
                    queue,
                )
                migration = asyncio.create_task(
                    migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_12")
                )
                await wait_for_lock_waiter(
                    writer,
                    query_fragment="actor_config_assignment_fence_sync",
                    schema=schema,
                    timeout_s=5.0,
                )
            await migration

            with pytest.raises(QueueRetirementBlockedError) as exc_info:
                await retire_queue(retiring, queue, schema=schema)
            assert exc_info.value.actor_assignments == 1
    finally:
        if migration is not None and not migration.done():
            migration.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await migration
        await writer.close()
        await retiring.close()

    markers = await pg_conn.fetch(
        f'SELECT queue FROM "{schema}".queue_assignment_fences'  # noqa: S608  # Why: schema is a fixture-provided identifier.
    )
    assert {row["queue"] for row in markers} == {queue}


async def test_retire_queue_refuses_before_the_assignment_fence(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """Retirement refuses on a schema without the assignment fence.

    On a schema migrated only to 01.00.61_11 there is no
    queue_assignment_fences table and no actor_config fence trigger, so a
    previous-release boot's uncommitted assignment INSERT is invisible to
    any count: the guard refuses with the typed schema error before any
    retiring write lands, never committing a proof the schema cannot make.
    """
    schema = settings.schema_name
    queue = "pre_061_12_retire_q"
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_11")

    with pytest.raises(QueueRetirementSchemaError) as exc_info:
        await retire_queue(pg_conn, queue, schema=schema)
    assert exc_info.value.queue == queue
    assert "post" in str(exc_info.value)

    stored = await pg_conn.fetchval(
        f'SELECT retiring_at FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier; queue is $1-bound.
        queue,
    )
    assert stored is None, "the refusal must leave no retiring write behind"
    # The connection stayed usable: the gate is a plain read, so a follow-up
    # write on the same connection scope runs clean.
    insert_sql = f'INSERT INTO "{schema}".queues (name) VALUES ($1)'  # noqa: S608  # Why: schema is the runner-validated settings schema; the value is $1-bound.
    await pg_conn.execute(insert_sql, queue + "_2")


async def test_retarget_clear_before_the_actor_marker_uses_the_visible_assignment(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The staged clear degrades to the visible assignment before 01.00.61_13.

    There is no actor_assignment_fences table on a 01.00.61_12 schema. The
    snapshot-isolated batch resolver must use the visible actor_config row
    rather than failing on the missing marker before it can clear the pin.
    """
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_12")
    job_id = new_uuid()
    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: schema is a fixture-provided identifier; values are bound.
        "clear_fallback_actor",
        "assignment_q",
    )
    await pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-provided identifier; values are bound.
        "(id, actor, queue, queue_override, assignment_routed, payload, max_attempts, retry_kind) "
        "VALUES ($1, $2, $3, $4, true, '{}'::jsonb, 3, 'transient')",
        job_id,
        "clear_fallback_actor",
        "placement_q",
        "override_q",
    )

    async with pg_conn.transaction(isolation="repeatable_read"):
        assert (
            await stable_current_assignment(
                pg_conn,
                "clear_fallback_actor",
                fallback="placement_q",
                schema=schema,
            )
            == "assignment_q"
        )
        result = await retarget_queue_overrides(pg_conn, "override_q", clear=True, schema=schema)

    assert result.retargeted == 1
    assert (
        await pg_conn.fetchval(
            f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a fixture-provided identifier; id is bound.
            job_id,
        )
        is None
    )


async def test_actor_fence_seed_includes_a_writer_that_commits_during_install(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The per-actor marker seed and trigger re-install exclude intervening writes.

    A writer committing an assignment while 01.00.61_13 installs must land
    in the seed (the re-created trigger's table lock excludes it from the
    gap between the seed and the extended body activating), and the seeded
    marker must then serve the guard it exists for: a snapshot-isolated
    current-assignment probe whose caller cannot see the writer's row still
    resolves the committed queue through the seeded marker.
    """
    schema = settings.schema_name
    queue = "migration_actor_fence_q"
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_12")

    settings_dsn = str(settings.pg_dsn)
    probing = await asyncpg.connect(settings_dsn)
    writer = await asyncpg.connect(settings_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    migration_pid = int(await pg_conn.fetchval("SELECT pg_backend_pid()"))
    try:
        # The probing caller's snapshot is fixed before the writer's row
        # commits, so no read of actor_config can see the assignment the
        # marker names.
        async with probing.transaction(isolation="repeatable_read"):
            assert await probing.fetchval("SELECT 1") == 1

            async with writer.transaction():
                await writer.execute(
                    f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is a fixture-provided identifier; values are $N-bound.
                    "VALUES ('migration_actor_seed', $1)",
                    queue,
                )
                migration = asyncio.create_task(
                    migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.61_13")
                )
                # The barrier pins the migration connection by pid: the runner
                # sends a transactional migration as one simple-protocol query,
                # and pg_stat_activity truncates it below the first executable
                # statement, so the wait matches only SQL comment syntax rather
                # than any header prose that a doc edit could reword.
                await wait_for_lock_waiter(
                    writer,
                    query_fragment="--",
                    pid=migration_pid,
                    timeout_s=5.0,
                )
            await migration

            resolved = await committed_current_assignment(
                probing, "migration_actor_seed", candidate=queue, schema=schema
            )
            assert resolved == queue
    finally:
        if migration is not None and not migration.done():
            migration.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await migration
        await writer.close()
        await probing.close()

    markers = await pg_conn.fetch(
        f'SELECT actor, queue FROM "{schema}".actor_assignment_fences'  # noqa: S608  # Why: schema is a fixture-provided identifier.
    )
    assert {(row["actor"], row["queue"]) for row in markers} == {("migration_actor_seed", queue)}


async def test_01_00_61_post_phase_drops_the_legacy_indexes_and_installs_the_fences(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The pre window carries no actor_config fence trigger, the post phase
    installs all of them: the triggers impose the advisory-lock order the
    previous release's split-statement boot cannot keep, so their phasing is
    the rolling-deploy safety contract itself."""
    schema = settings.schema_name
    await migrate_mod.apply_pending(pg_conn, schema=schema, target="01.00.60_01")

    async def index_names() -> set[str]:
        rows = await pg_conn.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname = $1 AND tablename = 'jobs'",
            schema,
        )
        return {str(row["indexname"]) for row in rows}

    async def actor_config_fence_triggers() -> set[str]:
        rows = await pg_conn.fetch(
            """
            SELECT tg.tgname
            FROM pg_catalog.pg_trigger tg
            JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND c.relname = 'actor_config'
              AND tg.tgname LIKE 'actor_config_assignment_fence%'
              AND NOT tg.tgisinternal
            """,
            schema,
        )
        return {str(row["tgname"]) for row in rows}

    legacy = {
        "jobs_unrouted_actor_dispatch_idx",
        "jobs_unrouted_round_robin_probe_idx",
        "jobs_queue_actor_dispatch_idx",
        "jobs_assignment_routed_probe_idx",
    }
    replacements = {
        "jobs_row_routed_actor_dispatch_idx",
        "jobs_row_routed_round_robin_probe_idx",
        "jobs_row_routed_queue_actor_dispatch_idx",
        "jobs_assignment_routed_unpinned_probe_idx",
    }

    await migrate_mod.apply_pending(pg_conn, schema=schema, phase="pre")
    after_pre = await index_names()
    assert legacy <= after_pre
    assert replacements <= after_pre
    assert "jobs_actor_queue_backlog_idx" in after_pre
    # The pre window must leave actor_config trigger-free: the fence triggers
    # take advisory locks around every actor_config write, which the previous
    # release's multi-statement boot sync cannot survive.
    assert await actor_config_fence_triggers() == set()

    applied = await migrate_mod.apply_pending(pg_conn, schema=schema, phase="post")
    assert [m.key for m in applied] == [
        *(f"01.00.61_0{i}:post" for i in (4, 5, 6, 7)),
        "01.00.61_12:post",
        "01.00.61_13:post",
    ]
    after_post = await index_names()
    assert legacy.isdisjoint(after_post)
    assert replacements <= after_post
    assert "jobs_actor_queue_backlog_idx" in after_post
    assert after_pre - after_post == legacy
    assert await actor_config_fence_triggers() == {
        "actor_config_assignment_fence_sync",
        "actor_config_assignment_fence_sync_insert",
        "actor_config_assignment_fence_sync_delete",
    }


@pytest.mark.parametrize(
    ("sequence", "legacy_index"),
    [
        ("04", "jobs_unrouted_actor_dispatch_idx"),
        ("05", "jobs_unrouted_round_robin_probe_idx"),
        ("06", "jobs_queue_actor_dispatch_idx"),
        ("07", "jobs_assignment_routed_probe_idx"),
    ],
    ids=["actor-dispatch", "round-robin", "queue-actor", "assignment-routed"],
)
async def test_queue_override_post_drops_support_partitioned_jobs(
    pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
    sequence: str,
    legacy_index: str,
) -> None:
    """Each bundled post drop uses the runner's partitioned-table fallback."""
    schema = f"override_drop_{new_uuid().hex[:12]}"
    try:
        await pg_conn.execute(f'CREATE SCHEMA "{schema}"')
        await pg_conn.execute(
            f'CREATE TABLE "{schema}".schema_migrations ('
            "version text PRIMARY KEY, checksum text NOT NULL, "
            "use_transaction boolean NOT NULL DEFAULT true)"
        )
        await pg_conn.execute(
            f'CREATE TABLE "{schema}".jobs ('
            "id int NOT NULL, actor text NOT NULL, queue text NOT NULL, "
            "queue_override text, fairness_key text, priority int NOT NULL, "
            "scheduled_at timestamptz NOT NULL, status text NOT NULL, "
            "assignment_routed boolean NOT NULL) PARTITION BY RANGE (id)"
        )
        await pg_conn.execute(
            f'CREATE TABLE "{schema}".jobs_p0 '
            f'PARTITION OF "{schema}".jobs FOR VALUES FROM (0) TO (100)'
        )
        await pg_conn.execute(f'CREATE INDEX "{legacy_index}" ON "{schema}".jobs (actor)')

        version = f"01.00.61_{sequence}"
        pair = [m for m in migrate_mod.discover() if m.version == version]
        assert [m.phase for m in pair] == ["pre", "post"]
        monkeypatch.setattr(migrate_mod, "discover", lambda: pair)

        applied = await migrate_mod.apply_pending(pg_conn, schema=schema)

        assert [m.key for m in applied] == [f"{version}:pre", f"{version}:post"]
        assert (
            await pg_conn.fetchval("SELECT to_regclass($1)", f'"{schema}"."{legacy_index}"') is None
        )
    finally:
        await pg_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


# ── The fence-probe index migration's ops NOTE escape hatch ────────────


async def _reset_fence_probe_to_legacy_form(
    pg_conn: asyncpg.Connection, schema: str, version: str = "01.00.21_02"
) -> None:
    """Drag the fence-probe index back to a pre-migration state: the carrier
    migration's ledger row deleted and the LEGACY one-key form owning the
    canonical name, as on a pre-upgrade database. The condition under test
    ships in ``01.00.21_02`` — the restored ``01.00.19_01`` is immutable and
    keeps its originally-shipped (weaker) condition."""
    await pg_conn.execute(f'DROP INDEX IF EXISTS "{schema}".jobs_locked_by_worker_running_idx')
    await pg_conn.execute(f'DROP INDEX IF EXISTS "{schema}".jobs_locked_by_worker_running_idx_old')
    await pg_conn.execute(f'DROP INDEX IF EXISTS "{schema}".jobs_locked_by_worker_running_idx_new')
    await pg_conn.execute(
        f'CREATE INDEX jobs_locked_by_worker_running_idx ON "{schema}".jobs'  # Why: schema is a fixture-provided identifier.
        " (locked_by_worker) WHERE status = 'running'"
    )
    await pg_conn.execute(
        f"DELETE FROM \"{schema}\".schema_migrations WHERE version = '{version}:pre'"  # noqa: S608  # Why: schema is a fixture-provided identifier.
    )


async def test_fence_probe_migration_replaces_legacy_index(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The plain path: with the legacy one-key form owning the canonical
    name (the pre-upgrade state), re-applying the ``01.00.21_02`` carrier
    drops it and lands the two-key form under the canonical name, valid.
    The restored ``01.00.19_01`` is immutable and keeps its originally
    shipped condition; the pg_index-conditioned rebuild ships in the
    carrier."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    await _reset_fence_probe_to_legacy_form(pg_conn, settings.schema_name)

    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    row = await pg_conn.fetchrow(
        """
        SELECT indexdef
        FROM pg_indexes
        WHERE schemaname = $1 AND indexname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert row is not None, "canonical index missing after the plain path"
    assert "(locked_by_worker, id)" in row["indexdef"], (
        "the plain path must land the two-key form under the canonical name"
    )
    leftover = await pg_conn.fetchval(
        """
        SELECT count(*) FROM pg_indexes
        WHERE schemaname = $1 AND indexname LIKE 'jobs_locked_by_worker_running_idx_%'
        """,
        settings.schema_name,
    )
    assert leftover == 0, "the plain path must leave no swap leftovers"


async def test_fence_probe_migration_survives_the_documented_swap(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The OPS NOTE's escape hatch, end to end: pre-build concurrently, swap
    by name (legacy form parked under ``..._old``, two-key form installed as
    canonical), then apply the migration. The migration's drop must not
    undo the swap: the canonical two-key form survives, valid, and the
    parked legacy form is cleaned up."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    await _reset_fence_probe_to_legacy_form(pg_conn, settings.schema_name)

    # The recipe, exactly as the migration's ops NOTE documents it. (The
    # index name is deliberately NOT schema-qualified: CREATE INDEX takes
    # the table's schema, and a qualified name is a syntax error.)
    await pg_conn.execute(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS"  # Why: schema is a fixture-provided identifier.
        f" jobs_locked_by_worker_running_idx_new"
        f' ON "{settings.schema_name}".jobs (locked_by_worker, id)'
        f" WHERE status = 'running'"
    )
    async with pg_conn.transaction():
        await pg_conn.execute(
            f'ALTER INDEX "{settings.schema_name}".jobs_locked_by_worker_running_idx'
            " RENAME TO jobs_locked_by_worker_running_idx_old"
        )
        await pg_conn.execute(
            f'ALTER INDEX "{settings.schema_name}".jobs_locked_by_worker_running_idx_new'
            " RENAME TO jobs_locked_by_worker_running_idx"
        )

    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    row = await pg_conn.fetchrow(
        """
        SELECT i.indisvalid, i.indisready
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert row is not None, "the swap's canonical index must survive the migration"
    assert row["indisvalid"] and row["indisready"], (
        "the surviving canonical index must be valid and ready"
    )
    indexdef = await pg_conn.fetchval(
        """
        SELECT indexdef FROM pg_indexes
        WHERE schemaname = $1 AND indexname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert "(locked_by_worker, id)" in indexdef, (
        "the surviving canonical index must be the two-key form the operator built"
    )
    leftover = await pg_conn.fetchval(
        """
        SELECT count(*) FROM pg_indexes
        WHERE schemaname = $1 AND indexname LIKE 'jobs_locked_by_worker_running_idx_%'
        """,
        settings.schema_name,
    )
    assert leftover == 0, "the parked legacy form must be cleaned up"


async def test_fence_probe_migration_rebuilds_an_include_id_canonical(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """An operator who built the canonical name as
    ``(locked_by_worker) INCLUDE (id)`` — a plausible misreading of the
    recipe — is not holding the two-key form: an INCLUDE column is payload,
    never an Index Cond, so the fence probe still walks the whole running
    set. ``pg_attribute`` lists INCLUDE columns, so a definition check that
    reads attributes cannot tell the two forms apart — which is why the
    restored ``01.00.19_01`` (immutable, original condition) spares this
    form and the ``01.00.21_02`` carrier's pg_index-conditioned drop must
    fire on it: after the migration, ``id`` must be a KEY
    column of the canonical index, valid."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    await _reset_fence_probe_to_legacy_form(pg_conn, settings.schema_name)

    # The operator's mistake: the include form under the canonical name.
    await pg_conn.execute(f'DROP INDEX "{settings.schema_name}".jobs_locked_by_worker_running_idx')
    await pg_conn.execute(
        f"CREATE INDEX jobs_locked_by_worker_running_idx"
        f' ON "{settings.schema_name}".jobs (locked_by_worker) INCLUDE (id)'
        f" WHERE status = 'running'"
    )

    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    indexdef = await pg_conn.fetchval(
        """
        SELECT indexdef FROM pg_indexes
        WHERE schemaname = $1 AND indexname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert indexdef is not None, "canonical index missing after the migration"
    assert "(locked_by_worker, id)" in indexdef, (
        "an INCLUDE(id) form is not the two-key form: id must end up a KEY "
        f"column, got {indexdef!r}"
    )


async def test_fence_probe_migration_rebuilds_an_invalid_canonical_debris(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """An interrupted direct ``CREATE INDEX CONCURRENTLY`` under the canonical
    name leaves INVALID debris that the trailing ``IF not EXISTS`` alone
    would silently keep (the runner's own drop-the-debris discipline). The
    conditional drop must not spare it: after the migration the canonical
    index must be the two-key form, valid."""
    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)
    await _reset_fence_probe_to_legacy_form(pg_conn, settings.schema_name)

    # Reproduce the debris honestly: an uncommitted write transaction on
    # another connection parks cic's phase-2 ShareLock wait (an empty table's
    # read-only snapshot never engages it), statement_timeout cancels the
    # build mid-flight, and PG keeps the invalid index. The legacy form is
    # dropped first: the failing build targets the canonical name itself, the
    # way an operator running the recipe against the canonical name directly
    # would.
    await pg_conn.execute(f'DROP INDEX "{settings.schema_name}".jobs_locked_by_worker_running_idx')
    blocker = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await blocker.execute("BEGIN")
        await blocker.execute(
            f'DELETE FROM "{settings.schema_name}".jobs WHERE false'  # noqa: S608  # Why: schema is a fixture-provided identifier.
        )
        await pg_conn.execute("SET statement_timeout = '2s'")
        with pytest.raises(asyncpg.exceptions.QueryCanceledError):
            await pg_conn.execute(
                f"CREATE INDEX CONCURRENTLY jobs_locked_by_worker_running_idx"
                f' ON "{settings.schema_name}".jobs (locked_by_worker, id)'
                f" WHERE status = 'running'"
            )
    finally:
        await blocker.execute("ROLLBACK")
        await blocker.close()

    invalid = await pg_conn.fetchval(
        """
        SELECT NOT i.indisvalid
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert invalid is True, "setup precondition: the interrupted CIC must have left INVALID debris"

    await migrate_mod.apply_pending(pg_conn, schema=settings.schema_name)

    row = await pg_conn.fetchrow(
        """
        SELECT i.indisvalid, i.indisready
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert row is not None, "canonical index missing after the migration"
    assert row["indisvalid"] and row["indisready"], (
        "INVALID debris must be rebuilt, not silently kept behind IF NOT EXISTS"
    )
    indexdef = await pg_conn.fetchval(
        """
        SELECT indexdef FROM pg_indexes
        WHERE schemaname = $1 AND indexname = 'jobs_locked_by_worker_running_idx'
        """,
        settings.schema_name,
    )
    assert indexdef is not None and "(locked_by_worker, id)" in indexdef, (
        "the rebuilt canonical index must be the two-key form"
    )
