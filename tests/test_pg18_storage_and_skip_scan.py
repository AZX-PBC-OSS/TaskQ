"""PG 18 hot-table storage tuning, online NOT NULL DDL, the redundant-index
drop, and the B-tree Skip Scan that serves the leader's due-depth gauge.

Four claims, each pinned against a real PostgreSQL 18 schema built by the
bundled migrations:

1. ``01.00.44_01`` (and ``01.00.44_04`` for the append-only event table,
   which keeps its TimescaleDB chunk walk out of the other tables' lock
   window) sets the exact ``pg_class.reloptions`` on the six high-churn
   tables, ``01.00.44_05``/``_06`` extend the same vocabulary to the
   remaining hot and archive tables, and ``01.00.44_07``..``_09`` move the
   large columns to lz4 TOAST. The values are the contract - autovacuum and
   VACUUM read them straight off the catalog, so asserting them here is
   asserting the behaviour of the mechanism that consumes them.
2. ``01.00.44_02`` removes ``jobs_actor_pending_idx`` and leaves the
   ``(actor, id)`` key that superseded it. The queries the dropped index
   used to serve (the max_pending count, the actor backlog, cancel-by-actor
   / deregister drains) keep their plan pins in
   ``tests/test_postgres_max_pending.py`` and ``tests/test_index_audit.py``
   - this module owns the index estate, those own the plans.
3. ``_QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE`` - the leader's per-queue
   due-depth gauge, sampled on every ``queue_depth_interval`` tick
   (``worker/_leader_sweeps.py::_queue_depth_loop``) - is served by
   ``jobs_dispatch_idx`` through PG 18's B-tree skip scan, never by a
   sequential scan of the queue.
4. The online ``NOT NULL ... NOT VALID`` runbook backfills before adding the
   constraint: ``NOT VALID`` defers validation, not enforcement on later
   writes, so the reverse order rejects ordinary updates to rows still NULL.

Why the third pin is a skip-scan pin. ``jobs_dispatch_idx`` is
``(queue, priority DESC, scheduled_at) WHERE status = 'pending'`` and the
gauge predicates on ``scheduled_at`` with no condition on either leading
column (``GROUP BY queue`` supplies no equality). A plain index scan can
still apply that as an index qual, but only by walking EVERY entry of the
index - which is what the all-due backlog shape plans as
(``Index Searches: 1``, measured). The skip scan descends once per distinct
leading key instead (``Index Searches: 21`` over the seed's 4 queues x 5
priorities, measured on PG 18.6), so it is the plan that makes a SELECTIVE
due slice cheap. ``Index Searches`` is PG 18's own EXPLAIN counter and the
only field that distinguishes the two shapes: asserting it is greater than
one is asserting the skip scan actually ran, not merely that the index was
chosen. The seed below is therefore a backlog whose due slice is selective
(the retry-backoff / future-scheduled queue the gauge's "small depth, large
oldest age" alarm exists for) rather than one where every pending row is
already due.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE).

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62
from taskq.constants import _IDENT_RE
from taskq.worker._leader_shared import (
    _QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: pinning the production statement, not a copy that could drift from it.
)
from tests._pg_visibility import pages_holding_tuples, vacuum_until_all_visible

pytestmark = pytest.mark.integration

#: Exactly what 01.00.44_01, 01.00.44_04, 01.00.44_05 and 01.00.44_06 set,
#: per table: the `key=value` pairs that must appear in `pg_class.reloptions`
#: and nothing else. A missing pair is a parameter silently not applied; an
#: extra one is a value nobody chose.
_STORAGE_TUNING: dict[str, tuple[str, ...]] = {
    "jobs": (
        "fillfactor=80",
        "autovacuum_vacuum_scale_factor=0.02",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "autovacuum_analyze_scale_factor=0.01",
        "autovacuum_analyze_threshold=500",
        "vacuum_truncate=false",
    ),
    "rate_limit_buckets": (
        "fillfactor=70",
        "autovacuum_vacuum_scale_factor=0.01",
        "autovacuum_vacuum_threshold=50",
        "autovacuum_vacuum_max_threshold=50000",
        "vacuum_max_eager_freeze_failure_rate=0.0",
        "vacuum_truncate=false",
    ),
    "reservation_slots": (
        "fillfactor=70",
        "autovacuum_vacuum_scale_factor=0.01",
        "autovacuum_vacuum_threshold=50",
        "autovacuum_vacuum_max_threshold=50000",
        "vacuum_max_eager_freeze_failure_rate=0.0",
        "vacuum_truncate=false",
    ),
    "wf_step_ledger": (
        "fillfactor=85",
        "autovacuum_vacuum_scale_factor=0.02",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "wf_signals": (
        "fillfactor=85",
        "autovacuum_vacuum_scale_factor=0.02",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "job_events": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_max_threshold=500000",
        "vacuum_truncate=false",
    ),
    "wf_node_progress": (
        "fillfactor=80",
        "autovacuum_vacuum_scale_factor=0.02",
        "autovacuum_vacuum_threshold=100",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "wf_emit_capacity": (
        "fillfactor=70",
        "autovacuum_vacuum_scale_factor=0.01",
        "autovacuum_vacuum_threshold=50",
        "autovacuum_vacuum_max_threshold=50000",
        "vacuum_max_eager_freeze_failure_rate=0.0",
        "vacuum_truncate=false",
    ),
    "wf_outbox": (
        "fillfactor=90",
        "autovacuum_vacuum_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "wf_edge": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "wf_join_fire": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "wf_node_stream": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "wf_step_cache": (
        "fillfactor=90",
        "autovacuum_vacuum_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "job_attempts": (
        "fillfactor=85",
        "autovacuum_vacuum_scale_factor=0.02",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "rate_limit_window_entries": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "jobs_archive": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
    "job_attempts_archive": (
        "autovacuum_vacuum_insert_scale_factor=0.05",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_vacuum_max_threshold=200000",
        "vacuum_truncate=false",
    ),
}

_TUNED_TABLES = tuple(_STORAGE_TUNING)

#: The index 01.00.44_02 drops, and the one 01.00.06_01 built to supersede it.
_DROPPED_INDEX = "jobs_actor_pending_idx"
_CONSOLIDATED_INDEX = "jobs_actor_active_id_idx"


async def _reloptions(conn: asyncpg.Connection, schema: str) -> dict[str, list[str]]:
    rows = await conn.fetch(
        """
        SELECT c.relname, coalesce(c.reloptions, '{}') AS reloptions
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = ANY($2::text[])
        """,
        schema,
        list(_TUNED_TABLES),
    )
    return {r["relname"]: list(r["reloptions"]) for r in rows}


@pytest.fixture(scope="module")
async def storage_schema(pg_dsn: str) -> AsyncIterator[str]:
    """A throwaway schema built by the bundled migrations, end to end."""
    schema = f"pg18_storage_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.fixture(scope="module")
async def due_backlog_schema(pg_dsn: str) -> AsyncIterator[tuple[str, str]]:
    """A throwaway schema seeded into the gauge's steady state: four queues
    with deep pending backlogs across five priorities, of which only a
    small due slice is dispatchable, plus terminal history behind them so
    the whole-table walk stays the plan the planner must not choose.

    The gauge's plan is a cost decision, so the fixture owns the state it is
    decided from: autovacuum is off for this table (the tuning's aggressive
    ``autovacuum_analyze_scale_factor`` would otherwise be free to re-sample
    it behind the fixture's back), the loads commit durably and
    ``vacuum_until_all_visible`` completes the visibility map - the shared
    test cluster runs async commit, and without the map the index-only plan
    is priced as heap-fetching (the same discipline as tests/test_index_audit.py's
    fixture). The map is asserted before the plan check, so a precondition
    failure says so instead of surfacing as a mysterious plan change.

    The schema lives in its own database: the helper waits out transient
    same-database snapshots (a background ``autoanalyze`` on the catalogs
    ``apply_pending`` dirties), but a co-resident module fixture's long-lived
    snapshot would outlast its bounded wait, and in another database such a
    snapshot never pins this one's ``OldestXmin`` at all.
    """
    database = f"pg18_gauge_{new_base62()}".lower()
    schema = f"pg18_gauge_{new_base62()}".lower()
    assert _IDENT_RE.match(schema) and _IDENT_RE.match(database)
    admin = await asyncpg.connect(pg_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{database}"')
    finally:
        await admin.close()
    parts = urlsplit(pg_dsn)
    gauge_dsn = urlunsplit(
        (parts.scheme, parts.netloc, f"/{database}", parts.query, parts.fragment)
    )
    conn = await asyncpg.connect(gauge_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(f'ALTER TABLE "{schema}".jobs SET (autovacuum_enabled = false)')
        await conn.execute("SET synchronous_commit = on")
        # 100k terminal rows: parked history no queue read may walk.
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, priority, scheduled_at, finished_at, "
            "max_attempts, retry_kind) "
            "SELECT gen_random_uuid(), 'hist.actor', 'default', '{\"v\": 1}'::jsonb, "
            "'succeeded', 0, now() - interval '1 day', now() - interval '1 day', "
            "3, 'transient' "
            "FROM generate_series(1, 100000)"
        )
        # 200k pending rows, 1% of them due: the selective slice a skip scan
        # exists for, with the rest scheduled from now out to three days.
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, priority, scheduled_at, "
            "max_attempts, retry_kind) "
            "SELECT gen_random_uuid(), 'actor_' || (g % 200), "
            "(ARRAY['default', 'orders', 'email', 'reports'])[1 + g % 4], "
            "'{\"v\": 1}'::jsonb, 'pending', (ARRAY[-1, 0, 1, 5, 10])[1 + g % 5], "
            "CASE WHEN g % 100 = 0 THEN now() - interval '1 minute' "
            "ELSE now() + interval '1 second' * (g % 259200) END, "
            "3, 'transient' "
            "FROM generate_series(1, 200000) g"
        )
        await vacuum_until_all_visible(conn, schema, "jobs")
        row_count = await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')
        assert row_count == 300_000, (
            f"the seed did not land whole: {row_count} rows, expected 300000"
        )
        yield gauge_dsn, schema
    finally:
        await conn.close()
        admin = await asyncpg.connect(pg_dsn)
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
        finally:
            await admin.close()


async def test_online_not_null_backfill_precedes_constraint_to_keep_writes_working(
    storage_schema: str, pg_dsn: str
) -> None:
    """``NOT VALID`` defers the scan, not enforcement on later writes.

    Adding the constraint while existing rows still carry NULL rejects even
    an unrelated status update. Backfilling first preserves the live-fleet
    write path; the constraint then rejects new NULLs and validates normally.
    """
    conn = await asyncpg.connect(pg_dsn)
    early = f'"{storage_schema}".not_null_early_probe'
    safe = f'"{storage_schema}".not_null_safe_probe'
    try:
        for table in (early, safe):
            await conn.execute(
                f"CREATE TABLE {table} (id int PRIMARY KEY, status text, tenant_id text)"
            )
            await conn.execute(f"INSERT INTO {table} VALUES (1, 'pending', NULL)")

        await conn.execute(
            f"ALTER TABLE {early} "
            "ADD CONSTRAINT not_null_early_probe_nn NOT NULL tenant_id NOT VALID"
        )
        with pytest.raises(asyncpg.NotNullViolationError):
            await conn.execute(f"UPDATE {early} SET status = 'running' WHERE id = 1")

        # The safe online order: backfill while the column is still nullable,
        # then add the constraint and validate it.
        await conn.execute(f"UPDATE {safe} SET tenant_id = 'tenant-a' WHERE id = 1")
        await conn.execute(
            f"ALTER TABLE {safe} ADD CONSTRAINT not_null_safe_probe_nn NOT NULL tenant_id NOT VALID"
        )
        await conn.execute(f"UPDATE {safe} SET status = 'running' WHERE id = 1")
        await conn.execute(f"ALTER TABLE {safe} VALIDATE CONSTRAINT not_null_safe_probe_nn")
        with pytest.raises(asyncpg.NotNullViolationError):
            await conn.execute(f"INSERT INTO {safe} VALUES (2, 'pending', NULL)")
    finally:
        await conn.execute(f"DROP TABLE IF EXISTS {early}")
        await conn.execute(f"DROP TABLE IF EXISTS {safe}")
        await conn.close()


async def test_hot_tables_carry_exactly_the_tuned_reloptions(
    storage_schema: str, pg_dsn: str
) -> None:
    """Every one of the six tables carries exactly its specified storage
    parameters - no parameter silently missing, no value drifted, and no
    parameter nobody specified.

    Autovacuum reads these off pg_class on its next pass and VACUUM reads
    ``vacuum_truncate`` at truncation time, so this catalog state is the
    whole delivery: nothing else has to be wired for the tuning to take
    effect.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        actual = await _reloptions(conn, storage_schema)
    finally:
        await conn.close()

    assert set(actual) == set(_TUNED_TABLES), (
        f"missing tuned tables: {set(_TUNED_TABLES) - set(actual)}"
    )
    for table, expected in _STORAGE_TUNING.items():
        assert set(actual[table]) == set(expected), (
            f"{storage_schema}.{table} reloptions differ from the specified set: "
            f"missing={set(expected) - set(actual[table])}, "
            f"unexpected={set(actual[table]) - set(expected)}"
        )


async def test_reapplying_migrations_leaves_the_tuning_in_place(
    storage_schema: str, pg_dsn: str
) -> None:
    """A second boot on an already-migrated schema applies nothing and the
    reloptions survive it - the idempotent-apply contract every deploy step
    relies on."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        applied = await migrate_mod.apply_pending(conn, schema=storage_schema)
        assert applied == [], f"re-run should apply nothing, applied {[m.key for m in applied]}"
        actual = await _reloptions(conn, storage_schema)
    finally:
        await conn.close()
    assert set(actual) == set(_TUNED_TABLES)
    for table, expected in _STORAGE_TUNING.items():
        assert set(actual[table]) == set(expected), table


async def test_redundant_actor_pending_index_is_dropped(storage_schema: str, pg_dsn: str) -> None:
    """``jobs_actor_pending_idx`` is gone; the ``(actor, id)`` key with the
    same partial predicate remains, valid, and is the one the actor-keyed
    reads ride.

    Also pins that the drop ran OUTSIDE a transaction, which is what the
    ledger's ``use_transaction`` column exists to tell an operator: a
    concurrent drop, not an ACCESS EXCLUSIVE one on the queue.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            """
            SELECT c.relname, ix.indisvalid, pg_get_indexdef(c.oid) AS ddl
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_index ix ON ix.indexrelid = c.oid
            WHERE n.nspname = $1 AND c.relname = ANY($2::text[])
            """,
            storage_schema,
            [_DROPPED_INDEX, _CONSOLIDATED_INDEX],
        )
        ledger = await conn.fetch(
            f'SELECT version, use_transaction FROM "{storage_schema}".schema_migrations '
            "WHERE version = ANY($1::text[])",
            ["01.00.44_01:pre", "01.00.44_02:pre"],
        )
    finally:
        await conn.close()

    by_name = {r["relname"]: r for r in rows}
    assert _DROPPED_INDEX not in by_name, (
        f"{_DROPPED_INDEX} still exists - the redundant index was not dropped:\n"
        f"{by_name.get(_DROPPED_INDEX, {}).get('ddl')}"
    )
    kept = by_name[_CONSOLIDATED_INDEX]
    assert kept["indisvalid"] is True
    assert "(actor, id)" in kept["ddl"], kept["ddl"]
    assert "status = ANY" in kept["ddl"] or "status IN" in kept["ddl"], kept["ddl"]

    transactions = {r["version"]: r["use_transaction"] for r in ledger}
    assert transactions == {
        "01.00.44_01:pre": True,
        "01.00.44_02:pre": False,
    }, transactions


#: The PK-redundant indexes 01.00.44_10 (concurrently, on vanilla tables) and
#: 01.00.44_11 (plain, hypertable-safe) drop: each one's key is a strict
#: prefix of a primary key, so the reads they served stay index seeks.
_PK_REDUNDANT_INDEXES: tuple[str, ...] = (
    "rate_limit_window_entries_lookup",
    "wf_signals_id_status_idx",
    "reservation_slots_free_idx",
    "job_attempts_archive_job_id_idx",
)

#: The columns 01.00.44_07..09 move to lz4 TOAST compression, per table.
_LZ4_COLUMNS: dict[str, tuple[str, ...]] = {
    "jobs": ("payload", "result", "progress_state", "error_traceback", "metadata"),
    "wf_step_ledger": ("result", "capture", "error_message"),
    "wf_signals": ("payload", "payload_schema"),
    "wf_outbox": ("bindings",),
    "wf_node_stream": ("payload",),
    "wf_step_cache": ("result",),
    "job_attempts": ("error_traceback", "error_message", "metadata"),
    "job_events": ("detail",),
    "jobs_archive": (
        "payload",
        "result",
        "progress_state",
        "error_traceback",
        "metadata",
    ),
    "job_attempts_archive": ("error_traceback", "error_message", "metadata"),
}


async def test_pk_redundant_indexes_are_dropped(storage_schema: str, pg_dsn: str) -> None:
    """The four PK-prefix indexes are gone; the drop transactionality is the
    ledger's own record (01.00.44_10 rides DROP INDEX CONCURRENTLY outside a
    transaction, 01.00.44_11 is a plain transactional drop on the hypertable
    candidate)."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            """
            SELECT c.relname
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = ANY($2::text[])
            """,
            storage_schema,
            list(_PK_REDUNDANT_INDEXES),
        )
        ledger = await conn.fetch(
            f'SELECT version, use_transaction FROM "{storage_schema}".schema_migrations '
            "WHERE version = ANY($1::text[])",
            ["01.00.44_10:pre", "01.00.44_11:pre"],
        )
    finally:
        await conn.close()

    assert rows == [], f"PK-redundant indexes still exist: {[r['relname'] for r in rows]}"
    assert {r["version"]: r["use_transaction"] for r in ledger} == {
        "01.00.44_10:pre": False,
        "01.00.44_11:pre": True,
    }


async def test_large_columns_are_toasted_with_lz4(storage_schema: str, pg_dsn: str) -> None:
    """Every large column in the round's TOAST tables carries lz4.

    ``attcompression`` is the catalog's own record of the method; the
    migration reads the server's ``default_toast_compression`` enumvals
    before setting it, so on a build without lz4 the columns legitimately
    keep their prior method and this pin says so instead of failing.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        available = await conn.fetchval(
            "SELECT 'lz4' = ANY(enumvals) FROM pg_catalog.pg_settings "
            "WHERE name = 'default_toast_compression'"
        )
        rows = await conn.fetch(
            """
            SELECT c.relname, a.attname, a.attcompression
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND c.relname = ANY($2::text[])
              AND a.attnum > 0
              AND NOT a.attisdropped
            """,
            storage_schema,
            list(_LZ4_COLUMNS),
        )
    finally:
        await conn.close()

    actual = {(r["relname"], r["attname"]): r["attcompression"] for r in rows}
    expected = {(table, column) for table, columns in _LZ4_COLUMNS.items() for column in columns}
    assert expected <= set(actual), f"missing columns: {sorted(expected - set(actual))}"
    if not available:
        pytest.skip("this server build has no lz4 TOAST support")
    for key in sorted(expected):
        assert actual[key] == b"l", (
            f"{key[0]}.{key[1]} is {actual[key]!r}, not lz4 ('l') - the migration "
            "either skipped the column or the whole file"
        )


async def test_due_depth_gauge_is_served_by_dispatch_skip_scan(
    due_backlog_schema: tuple[str, str],
) -> None:
    """The leader's due-depth gauge is still served by the PG 18 skip scan
    on ``jobs_dispatch_idx``: ``scheduled_at`` is an Index Cond and the
    index is searched once per distinct leading key (more than one index
    search), never a sequential scan of ``jobs`` and never a post-scan
    Filter. Under effective-routing grouping the index node can be a
    Bitmap Index Scan atop a Bitmap Heap Scan, which keeps the same skip
    scan counters.
    """
    gauge_dsn, schema = due_backlog_schema
    conn = await asyncpg.connect(gauge_dsn)
    try:
        sql = _QUERY_QUEUE_DUE_DEPTH_SQL_TEMPLATE.format(schema=schema)
        rec = await conn.fetchrow(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}")
        assert rec is not None, "EXPLAIN returned no rows"
    finally:
        await conn.close()

    plan: Any = json.loads(rec[0])[0]
    plan_json = json.dumps(plan["Plan"], default=str)
    assert not [
        node
        for node in _walk(plan["Plan"])
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs"
    ], f"whole-table walk over jobs:\n{plan_json}"

    scan = next(
        (
            node
            for node in _walk(plan["Plan"])
            if (
                node.get("Node Type") in ("Index Scan", "Index Only Scan")
                and node.get("Relation Name") == "jobs"
            )
            or (
                node.get("Node Type") == "Bitmap Index Scan"
                and node.get("Index Name") == "jobs_dispatch_idx"
            )
        ),
        None,
    )
    assert scan is not None, f"no index scan over jobs in the plan:\n{plan_json}"
    assert scan.get("Index Name") == "jobs_dispatch_idx", (
        f"expected jobs_dispatch_idx, got {scan.get('Index Name')}:\n{plan_json}"
    )
    # scheduled_at must be pushed into the index (every entry it applies to
    # is checked against the index tuple, never the heap) ...
    assert "scheduled_at" in scan.get("Index Cond", ""), (
        f"scheduled_at is not an Index Cond:\n{plan_json}"
    )
    assert "scheduled_at" not in scan.get("Filter", ""), (
        f"scheduled_at fell back to a post-scan Filter:\n{plan_json}"
    )
    # ... and the scan must have descended more than once: one search is a
    # single full-index walk (the pre-skip-scan shape), which would make the
    # selective due slice pay for the whole pending population.
    searches = scan.get("Index Searches")
    assert isinstance(searches, int) and searches > 1, (
        f"expected a skip scan (Index Searches > 1), got {searches!r}:\n{plan_json}"
    )


async def test_due_backlog_schema_reaches_all_visible_despite_transient_same_db_snapshot(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``due_backlog_schema`` still yields an all-visible ``jobs`` table when a
    concurrent same-database snapshot (such as PostgreSQL's background
    autoanalyze worker scanning freshly migrated catalogs) spans the second
    bulk load and blocks the first ``VACUUM`` pass from advancing the
    visibility map.
    """
    real_connect: Callable[..., Awaitable[asyncpg.Connection]] = asyncpg.connect
    holder_conn: asyncpg.Connection | None = None
    holder_tx: Any = None
    fallback_task: asyncio.Task[None] | None = None
    holder_closed = False
    snapshot_injected = False

    async def release_holder() -> None:
        nonlocal holder_conn, holder_tx, fallback_task, holder_closed
        if holder_closed:
            return
        holder_closed = True
        task = fallback_task
        fallback_task = None
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        tx, conn = holder_tx, holder_conn
        holder_tx, holder_conn = None, None
        if tx is not None:
            with contextlib.suppress(asyncpg.PostgresError, asyncpg.InterfaceError):
                await tx.rollback()
        if conn is not None:
            with contextlib.suppress(asyncpg.PostgresError, asyncpg.InterfaceError):
                await conn.close()

    async def release_after_grace_window() -> None:
        await asyncio.sleep(0.5)
        await release_holder()

    class _SnapshotInjectingConn:
        def __init__(self, inner: asyncpg.Connection, target_dsn: str) -> None:
            self._inner = inner
            self._target_dsn = target_dsn
            self._job_inserts = 0
            self._vacuum_intercepted = False

        async def execute(self, query: str, *args: object, **kwargs: object) -> str:
            nonlocal holder_conn, holder_tx, fallback_task, snapshot_injected
            stripped = query.lstrip().upper()
            if stripped.startswith("VACUUM") and not self._vacuum_intercepted:
                self._vacuum_intercepted = True
                if fallback_task is not None and not fallback_task.done():
                    fallback_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await fallback_task
                    fallback_task = None
                try:
                    return await self._inner.execute(query, *args, **kwargs)
                finally:
                    await release_holder()

            result = await self._inner.execute(query, *args, **kwargs)
            if stripped.startswith("INSERT INTO") and ".JOBS " in stripped:
                self._job_inserts += 1
                if self._job_inserts == 1:
                    holder_conn = await real_connect(self._target_dsn)
                    holder_tx = holder_conn.transaction(isolation="repeatable_read")
                    await holder_tx.start()
                    await holder_conn.fetchval("SELECT 1")
                    snapshot_injected = True
                elif self._job_inserts == 2:
                    fallback_task = asyncio.create_task(release_after_grace_window())
            return result

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    async def intercepting_connect(dsn: str = "", *args: object, **kwargs: object) -> Any:
        conn = await real_connect(dsn, *args, **kwargs)
        if "/pg18_gauge_" in dsn:
            return _SnapshotInjectingConn(conn, dsn)
        return conn

    monkeypatch.setattr(asyncpg, "connect", intercepting_connect)
    fixture_fn: Callable[[str], AsyncGenerator[tuple[str, str], None]] = inspect.unwrap(
        due_backlog_schema
    )
    gen = fixture_fn(pg_dsn)
    try:
        gauge_dsn, schema = await anext(gen)
        assert snapshot_injected, "competing same-DB snapshot was never injected"
        check_conn = await real_connect(gauge_dsn)
        try:
            row = await check_conn.fetchrow(
                "SELECT relallvisible FROM pg_class WHERE oid = $1::regclass",
                f'"{schema}".jobs',
            )
            assert row is not None
            visible = int(row["relallvisible"])
            seeded_pages = await pages_holding_tuples(check_conn, schema, "jobs")
            assert visible >= seeded_pages, (
                f"expected the seeded pages all-visible, got {visible}/{seeded_pages}"
            )
        finally:
            await check_conn.close()
    finally:
        await release_holder()
        await gen.aclose()


def _walk(node: dict[str, Any]) -> Any:
    yield node
    for child in node.get("Plans", []):
        yield from _walk(child)
