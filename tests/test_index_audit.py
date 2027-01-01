"""Index-audit pins for the bounded maintenance/cancel paths (01.00.06_01).

Four pin families, the first two grounded in the SQL/index audit that
produced migration 01.00.06_01_pre_cancel_and_cascade_indexes.sql and
the statement_timestamp()/ORDER BY sweep-bound rewrite in
taskq.backend._sweeps / taskq.worker.cron_loop:

1. Migration pins - the audited indexes exist, are VALID, the
   retired single-column worker key is absent, and a re-run is a clean
   no-op. The audit set spans the cancel/cascade round (01.00.06_01),
   the triage round (01.00.51), the archive failure-history index
   (01.00.56_01), the completed-batch prune index (01.00.57_01), and the
   archived batch-member index (01.00.60_01);
   the transactional 01.00.06_01 ledger record is pinned as shipped
   (it predates the runner's non-blocking pg_try_advisory_lock poll loop,
   which keeps waiting sessions transaction- and snapshot-free so newer
   migrations such as 01.00.56_01 and 01.00.57_01 safely use
   CREATE INDEX CONCURRENTLY without 40P01 WaitForOlderSnapshots
   deadlocks).
2. Plan pins - bulk-seeded (the same discipline as
   test_postgres_max_pending.py: plans are only stable at realistic
   volumes), each audited statement's EXPLAIN names the index it is
   supposed to be served by, and the sweep bounds appear as Index
   Conds (the property that makes them terminate at the range boundary
   instead of filtering a whole-table walk). The job seeds hold the
   steady-state shape - nothing eligible yet, realistic populations in
   every partial index - because that is the every-second/every-30s
   tick the audit found to be the costly one. The batch seeds instead
   carry an eligible daily-prune backlog beside active and retained rows.
3. Prune/archive selection-bound pins - the same STABLE-bound property
   for the once-a-day prune/archive/expiry candidate CTEs in
   taskq.worker._leader_shared (their VOLATILE clock_timestamp()
   selection bounds survived the first audit pass as a documented
   follow-up): the drained steady state and the eligible backlog, the
   ad-hoc statement and the server-prepared form a long-lived
   connection runs after five same-statement executions (PREPARE x6 -
   the plancache's generic-plan consideration threshold), plus a
   source-shape drift-guard for the two-clock split (selection bound
   STABLE, write stamps VOLATILE) that no plan or behavior pin can
   observe at microsecond granularity.
4. Move-queue drain pin -- the same Index Cond property for
   ``move_actor_queue``'s per-batch backlog drain, whose WHERE fixes
   both actor and queue. Leaving either predicate as a post-scan Filter
   makes every batch re-walk the rows earlier batches already moved, so
   drain time grows quadratically in backlog size.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE) or renders a module SQL constant; all values are $n-bound.

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.actor_config_ops import (
    _MOVE_BACKLOG_BATCH_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: pinning the exact production drain statement, not a copy that could drift from it.
)
from taskq.backend._batch_sql import (
    _PRUNE_OLD_BATCHES_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: pinning the production prune statement, not a copy that could drift from it.
)
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL
from taskq.backend._sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: pinning the exact production statements is the point of these tests; redefining them here would let the pins drift from the SQL that actually runs.
    _SWEEP_1_DEFERRAL_SQL,
    _SWEEP_1_SQL,
    _SWEEP_2_SQL,
    _SWEEP_3_SQL,
    _SWEEP_4_SQL,
    _SWEEP_EVENT_TTL_SQL,
    _SWEEP_IDLE_KEYED_BUCKETS_SQL,
    _SWEEP_IDLE_KEYED_SLOTS_SQL,
    _SWEEP_RESULT_TTL_SQL,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining
    DEFAULT_CHUNK_SIZE,
    DEFAULT_CLAIM_LEASE,
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_PRUNE_BATCH_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: the production batch/retention the daily prune runs with; the corpus is seeded around them.
    DEFAULT_PRUNE_RETENTION,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    RECLAIM_OUTBOX_RETENTION_MULTIPLIER,
    WF_ON_TERMINAL_PENDING_KEY,
)
from taskq.insights import (
    _build_failure_summary_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same as above - pin the production failure statement, not a copy that could drift from it.
)
from taskq.worker._leader_shared import (
    _ARCHIVE_CANDIDATE_ACTOR_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same as above - pin the production statement, not a copy.
    _ARCHIVE_CANDIDATE_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _ARCHIVE_CTE_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _CLEANUP_STALE_WORKERS_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _EXPIRY_CTE_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _QUERY_QUEUE_DEPTH_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: same - the queue-depth gauge's exact statement.
    _compose_expiry_attempt_drain_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same - the no-FK expiry batch's production statements.
    _compose_expiry_no_fk_delete_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _compose_expiry_window_ids_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _orphan_attempts_delete_sql,  # pyright: ignore[reportPrivateUsage]  # Why: pin the production orphan-slice statements, not a copy.
    _orphan_attempts_slice_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same.
)
from taskq.worker._leader_sweeps import (
    _QUERY_ACTOR_BACKLOG_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: same as above - pin the production statement, not a copy.
    _QUERY_OLDEST_DUE_AGE_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: same as above - pin the production statement, not a copy.
    _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: same - the zombie-running gauge's exact statement.
)
from taskq.worker.cron_loop import cron_due_sql, cron_overlap_preflight_sql
from tests._pg_visibility import vacuum_until_all_visible

pytestmark = pytest.mark.integration

_AUDIT_INDEXES = (
    "jobs_queue_active_idx",
    "jobs_actor_active_id_idx",
    "jobs_error_class_created_idx",
    "jobs_archive_error_class_finished_idx",
    "job_attempts_worker_started_idx",
    "jobs_error_class_seam_idx",
    "jobs_archive_error_class_seam_idx",
    "jobs_archive_status_finished_at_idx",
    "batches_completed_at_idx",
    "jobs_active_cron_schedule_idx",
    "jobs_archive_batch_id_idx",
)

#: Indexes a shipped migration deliberately retires. The migration pins assert
#: their absence so a re-created index cannot silently come back alongside the
#: superset that replaced it.
_RETIRED_INDEXES = ("job_attempts_worker_id_idx",)

# cancel_where's pending/scheduled driving statement: the window, the
# restriction clause and the EPQ re-check exactly as
# src/taskq/backend/_cancel_bulk.py assembles them (same builder shape, same
# aggregate tail including matched_count), so the pin follows the production
# statement's plan. The SET list is trimmed to the columns the plan depends
# on; the arm's own event/cancel-origin columns are invisible to the planner.
_CANCEL_PS_CTE_TEMPLATE = """
WITH matching AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE {conditions}
      AND status IN ('pending', 'scheduled')
      AND id > ${cursor_ph}::uuid
    ORDER BY id
    LIMIT ${limit_ph}
),
batch_ids AS MATERIALIZED (
    SELECT array_agg(id ORDER BY id) AS ids,
           (SELECT id FROM matching ORDER BY id DESC LIMIT 1) AS last_id
    FROM matching
),
cancelled AS (
    UPDATE "{schema}".jobs AS j
    SET status = 'cancelled', finished_at = clock_timestamp()
    WHERE j.id = ANY ((SELECT ids FROM batch_ids)::uuid[])
      AND j.status IN ('pending', 'scheduled')
    RETURNING j.id, OLD.status AS prev_status
)
SELECT
    (SELECT count(*)::int FROM matching) AS matched_count,
    (SELECT last_id FROM batch_ids) AS last_id,
    (SELECT count(*)::int FROM cancelled) AS cancelled_directly,
    (SELECT array_agg(id ORDER BY id) FROM cancelled) AS cancelled_ids,
    (SELECT array_agg(prev_status ORDER BY id) FROM cancelled) AS cancelled_prev_statuses
"""


async def _drop_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def _explain(conn: asyncpg.Connection, sql: str, *params: object) -> str:
    """EXPLAIN (no ANALYZE: nothing executes, so UPDATE/DELETE statements
    are pinned without a rollback wrapper) as joined plan text."""
    rows = await conn.fetch(f"EXPLAIN (BUFFERS) {sql}", *params)
    return "\n".join(r["QUERY PLAN"] for r in rows)


def _total_cost(plan: str) -> float:
    """The statement's estimated total cost (the first plan line's upper bound)."""
    head = plan.splitlines()[0]
    return float(head.rsplit("cost=", 1)[1].split("..", 1)[1].split(" ", 1)[0])


def _subplan_id_containing(plan: str, needle: str) -> str:
    """The id of the ``SubPlan N`` block whose body includes *needle*.

    ``EXPLAIN`` prints a subplan's header once and its nodes indented below;
    slicing each header to the next header is enough to associate a scan with
    the subplan that owns it, rather than trusting any ``hashed SubPlan``
    printed elsewhere in the plan. PostgreSQL 18 numbers subplans (``SubPlan
    1``); 19 names them (``SubPlan expr_1``), so the id is any word.
    """
    headers = list(re.finditer(r"(?m)^\s*SubPlan (\w+)\s*$", plan))
    for index, match in enumerate(headers):
        end = headers[index + 1].start() if index + 1 < len(headers) else len(plan)
        if needle in plan[match.start() : end]:
            return match.group(1)
    raise AssertionError(f"no SubPlan block contains {needle!r}:\n{plan}")


def _plan_nodes(plan: dict[str, object]) -> list[dict[str, object]]:
    """Flatten an ``EXPLAIN (FORMAT JSON)`` plan tree."""
    nodes: list[dict[str, object]] = []
    stack: list[dict[str, object]] = [plan]
    while stack:
        node = stack.pop()
        nodes.append(node)
        children = node.get("Plans")
        if isinstance(children, list):
            stack.extend(child for child in children if isinstance(child, dict))
    return nodes


def _assert_index_cond(plan: str, index: str, cond_substring: str) -> None:
    """The plan must scan *index*, and the range bound must appear in an
    Index Cond line - the property the audit found critical: a bound
    that degrades to a post-scan Filter walks the table (or a whole
    partial index's population) per tick instead of stopping at the
    boundary. The cond may be combined with other conds in one line
    (e.g. sweep 2's ``(stc IS not NULL) and (stc < bound)``), so this
    accepts any Index Cond line containing the bound."""
    assert index in plan, f"expected {index} in plan:\n{plan}"
    cond_lines = [line for line in plan.splitlines() if "Index Cond:" in line]
    assert cond_lines and any(cond_substring in line for line in cond_lines), (
        f"expected an Index Cond containing {cond_substring!r} on {index}; a "
        f"bound that only appears as a Filter is not index-served:\n{plan}"
    )


def _assert_index_scan_with_cond(plan: str, index: str, cond_substring: str) -> None:
    """*index* must be scanned, and *cond_substring* must ride THAT scan's own
    Index Cond line.

    A plan-wide ``index in plan`` plus ``any Index Cond contains the bound``
    accepts a bound belonging to a sibling arm's scan - which is exactly the
    ambiguity a multi-armed statement (sweep 1's two arms, the deferral grant's
    two windows) introduces: one arm's bound can vouch for the other arm's
    index. The text plan indents a node's Cond lines under it, so pairing the
    index with the cond inside one node block proves the bound is index-served
    by that scan."""
    lines = plan.splitlines()
    for position, line in enumerate(lines):
        if (
            f"Index Scan using {index}" not in line
            and f"Index Only Scan using {index}" not in line
            and f"Bitmap Index Scan on {index}" not in line
        ):
            continue
        indent = len(line) - len(line.lstrip())
        for follow in lines[position + 1 :]:
            if not follow.strip():
                continue
            if len(follow) - len(follow.lstrip()) <= indent:
                break
            if follow.strip().startswith("Index Cond:") and cond_substring in follow:
                return
    raise AssertionError(
        f"expected an Index Cond containing {cond_substring!r} on the scan of "
        f"{index} itself; a bound that only appears as a Filter (or under a "
        f"sibling scan) is not index-served by this index:\n{plan}"
    )


# ── 1. migration pins ─────────────────────────────────────────────────


async def test_audit_indexes_exist_and_valid(pg_dsn: str) -> None:
    schema = f"idx_audit_exist_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        rows = await conn.fetch(
            """
            SELECT i.relname AS indexname, ix.indisvalid AS valid,
                   pg_get_expr(ix.indpred, ix.indrelid) AS predicate
            FROM pg_class i
            JOIN pg_index ix ON ix.indexrelid = i.oid
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = ANY($2::text[])
            """,
            schema,
            list(_AUDIT_INDEXES),
        )
        found = {r["indexname"]: r for r in rows}
        for name in _AUDIT_INDEXES:
            assert name in found, f"{name} missing after apply_pending"
            assert found[name]["valid"], (
                f"{name} exists but is INVALID - apply_pending left broken debris"
            )
        triage_predicates = {
            "jobs_error_class_created_idx": "(error_class IS NOT NULL)",
            "jobs_archive_error_class_finished_idx": "(error_class IS NOT NULL)",
            "jobs_error_class_seam_idx": "(error_class IS NOT NULL)",
            "jobs_archive_error_class_seam_idx": "(error_class IS NOT NULL)",
        }
        actual_predicates = {name: found[name]["predicate"] for name in triage_predicates}
        assert actual_predicates == triage_predicates
        retired = await conn.fetch(
            """
            SELECT i.relname AS indexname
            FROM pg_class i
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = ANY($2::text[])
            """,
            schema,
            list(_RETIRED_INDEXES),
        )
        assert not retired, (
            "a retired index is still present after apply_pending: "
            f"{[r['indexname'] for r in retired]}"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_audit_migration_is_transactional_and_reapplies_cleanly(pg_dsn: str) -> None:
    schema = f"idx_audit_ledger_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        # The ledger must record the transactional apply: 01.00.06_01 shipped
        # as plain CREATE INDEX before the runner adopted non-blocking
        # pg_try_advisory_lock polling and remains checksum-frozen as
        # transactional; tests/test_migrations_unit.py pins this file's
        # transactional status and the exact no-transaction allowlist.
        use_txn = await conn.fetchval(
            f'SELECT use_transaction FROM "{schema}".schema_migrations '
            "WHERE version = '01.00.06_01:pre'"
        )
        assert use_txn is True, (
            "01.00.06_01 must be recorded with use_transaction=true; a "
            "no-transaction record means the CONCURRENTLY form came back "
            f"(use_transaction={use_txn!r})"
        )

        # Re-run: nothing pending, every index still present and valid.
        applied = await migrate_mod.apply_pending(conn, schema=schema)
        assert applied == [], f"re-run should apply nothing, applied {[m.key for m in applied]}"
        valid = await conn.fetchval(
            """
            SELECT bool_and(ix.indisvalid)
            FROM pg_class i
            JOIN pg_index ix ON ix.indexrelid = i.oid
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = ANY($2::text[])
            """,
            schema,
            list(_AUDIT_INDEXES),
        )
        assert valid is True, "re-run left an INVALID index behind"
        retired = await conn.fetchval(
            """
            SELECT count(*)
            FROM pg_class i
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = ANY($2::text[])
            """,
            schema,
            list(_RETIRED_INDEXES),
        )
        assert retired == 0, "re-run resurrected a retired index"
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_partition_held_index_has_the_planned_shape(pg_dsn: str) -> None:
    """Migration 01.00.55_02 builds the partition-headroom index exactly as
    planned, on ``reservation_slots`` rather than on ``jobs``.

    The plan's admission read counts a partition's live holds through a partial
    index whose leading key is the partition segment of the bucket name, so the
    count for one queue's partitions is an index-ordered range read. The shape
    is the contract: the three key columns in this order, the two included
    columns the count and its lease filter read, and a predicate repeating the
    reserved prefix plus the keyed/holder conditions a reader must state to be
    served by it. This pin fails if the migration's expression, INCLUDE list, or
    predicate drifts from what the admission query will spell.
    """
    schema = f"idx_audit_partition_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        row = await conn.fetchrow(
            """
            SELECT ix.indisvalid AS valid,
                   ix.indnkeyatts::int AS key_columns,
                   ix.indnatts::int AS total_columns,
                   ARRAY(
                       SELECT pg_get_indexdef(ix.indexrelid, position, true)
                       FROM generate_series(1, ix.indnatts::int) AS position
                   ) AS columns,
                   pg_get_expr(ix.indpred, ix.indrelid) AS predicate
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = 'reservation_slots_partition_held_idx'
            """,
            schema,
        )
        assert row is not None, "01.00.55_02 did not build reservation_slots_partition_held_idx"
        assert row["valid"] is True, "the partition-held index is INVALID"
        assert row["key_columns"] == 3
        assert row["total_columns"] == 5, "the INCLUDE columns are part of the planned shape"
        assert list(row["columns"]) == [
            "split_part(bucket_name, ':'::text, 4)",
            "bucket_name",
            "slot_index",
            "job_id",
            "lease_expires_at",
        ]

        predicate = str(row["predicate"])
        namespace = QUEUE_PARTITION_CONCURRENCY_PREFIX
        for fragment in (
            "keyed",
            "job_id IS NOT NULL",
            "held_by_worker_id IS NOT NULL",
            f'"left"(bucket_name, {len(namespace)})',
            f"'{namespace}'::text",
        ):
            assert fragment in predicate, (
                f"the partition-held index predicate no longer states {fragment!r}; "
                "a reader repeating the planned predicate would then not be served "
                f"by this index. Predicate: {predicate}"
            )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_archive_failure_index_has_the_planned_shape(pg_dsn: str) -> None:
    """Migration 01.00.56_01 builds the archived failure-history index as planned.

    The failure reads seek the status class and the ``finished_at`` window, so
    both are keys and the definition needs no partial predicate, no included
    column, and no literal of the schema's status enum: a predicate naming
    enum literals cannot be rebuilt when the hypertable disable path retypes
    the status column across its schema move. This pin fails if the
    migration's key order or definition drifts from the access shape the
    failure reads share with the live table's ``jobs_finished_at_idx``.
    """
    schema = f"idx_audit_failure_shape_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        row = await conn.fetchrow(
            """
            SELECT ix.indisvalid AS valid,
                   ix.indnkeyatts::int AS key_columns,
                   ix.indnatts::int AS total_columns,
                   ARRAY(
                       SELECT pg_get_indexdef(ix.indexrelid, position, true)
                       FROM generate_series(1, ix.indnatts::int) AS position
                   ) AS columns,
                   pg_get_expr(ix.indpred, ix.indrelid) AS predicate
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = 'jobs_archive_status_finished_at_idx'
            """,
            schema,
        )
        assert row is not None, "01.00.56_01 did not build jobs_archive_status_finished_at_idx"
        assert row["valid"] is True, "the archive failure index is INVALID"
        assert row["key_columns"] == 2
        assert row["total_columns"] == 2, "both columns are keys; nothing is included"
        assert list(row["columns"]) == ["status", "finished_at"]
        assert row["predicate"] is None, (
            "the archive failure index must stay unconditional: an enum literal in "
            "its predicate cannot be rebuilt when the hypertable disable path "
            f"retypes the status column. Predicate: {row['predicate']}"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_batches_completed_at_index_has_the_planned_shape(pg_dsn: str) -> None:
    """Migration 01.00.57_01 builds the completed-batch prune's access path as
    planned.

    The daily prune selects a bounded window of completed batches older than
    retention, so ``completed_at`` is the range key and ``id`` - the only batch
    column the window reads once a row is located - rides as an included column
    so the candidate scan can stay inside the index. PostgreSQL derives
    ``completed_at IS NOT NULL`` from the strict cutoff comparison
    (``completed_at < $1``); this pin fails if the migration's key, included
    column, or predicate drifts so that active rows enter the index or the
    prune's cutoff comparison no longer implies the partial index predicate.
    """
    schema = f"idx_audit_batch_shape_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        row = await conn.fetchrow(
            """
            SELECT ix.indisvalid AS valid,
                   ix.indnkeyatts::int AS key_columns,
                   ix.indnatts::int AS total_columns,
                   ARRAY(
                       SELECT pg_get_indexdef(ix.indexrelid, position, true)
                       FROM generate_series(1, ix.indnatts::int) AS position
                   ) AS columns,
                   pg_get_expr(ix.indpred, ix.indrelid) AS predicate
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = 'batches_completed_at_idx'
            """,
            schema,
        )
        assert row is not None, "01.00.57_01 did not build batches_completed_at_idx"
        assert row["valid"] is True, "the completed-batch prune index is INVALID"
        assert row["key_columns"] == 1
        assert row["total_columns"] == 2, "the INCLUDE column is part of the planned shape"
        assert list(row["columns"]) == ["completed_at", "id"]
        normalized_predicate = re.sub(r"\s+", " ", (row["predicate"] or "").strip().strip("()"))
        assert normalized_predicate == "completed_at IS NOT NULL", (
            "the partial index predicate must stay implied by the prune's strict "
            "cutoff comparison and exclude active rows with NULL completed_at. "
            f"Predicate: {row['predicate']}"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_jobs_archive_batch_id_index_has_the_planned_shape(pg_dsn: str) -> None:
    """Migration 01.00.60_01 builds the archived batch-member probe's access
    path as planned.

    The batch lookup's archive probe extracts ``metadata->>'batch_id'`` as
    plain text equality and repeats the partial predicate, so the index keys
    that expression over rows carrying a 36-byte batch id. The plain-text
    expression accepts malformed legacy text without a UUID cast, and the
    byte-length guard keeps oversized values out of the index build.
    """
    schema = f"idx_audit_batch_id_shape_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        row = await conn.fetchrow(
            """
            SELECT ix.indisvalid AS valid,
                   ix.indnkeyatts::int AS key_columns,
                   ix.indnatts::int AS total_columns,
                   pg_get_indexdef(ix.indexrelid) AS indexdef,
                   pg_get_expr(ix.indpred, ix.indrelid) AS predicate
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_namespace n ON n.oid = i.relnamespace
            WHERE n.nspname = $1 AND i.relname = 'jobs_archive_batch_id_idx'
            """,
            schema,
        )
        assert row is not None, "01.00.60_01 did not build jobs_archive_batch_id_idx"
        assert row["valid"] is True, "the archived batch-member index is INVALID"
        assert row["key_columns"] == 1
        assert row["total_columns"] == 1, "the expression is the only key"
        indexdef = str(row["indexdef"])
        assert "metadata ->> 'batch_id'" in indexdef
        assert "::uuid" not in indexdef, "the expression must stay plain text"
        normalized_predicate = re.sub(r"\s+", " ", (row["predicate"] or "").strip().strip("()"))
        assert "metadata ? 'batch_id'" in normalized_predicate
        assert "octet_length" in normalized_predicate and "= 36" in normalized_predicate
        assert "::uuid" not in normalized_predicate
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


# ── 2. plan pins (bulk-seeded steady state) ──────────────────────────


@pytest.fixture(scope="module")
async def audit_schema(pg_dsn: str) -> Any:
    """Throwaway schema, all migrations applied, bulk-seeded into the
    steady-state shape: sizeable terminal history, live populations in
    every partial index, and nothing eligible for any job sweep yet (every
    lease/stc/scheduled_at/result expiry in the future) - the shape the
    every-second/every-30s ticks see ~always, and the one the audit
    found seq-scanning before the bound rewrite.

    The batches corpus is the exception, because the daily prune's steady
    state is an eligible backlog: a large active population that is never
    deletable, a completed population still inside retention, and a
    memberless completed backlog past it that the bounded window seeks."""
    schema = f"idx_audit_plan_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        # The shared test cluster runs with synchronous_commit=off (a
        # throwaway container - see taskq.testing._shared_containers),
        # and an async commit's records are not WAL-flushed when the
        # client is acknowledged. The visibility-map set is gated on the
        # page's WAL being durable, so a VACUUM after async-committed
        # COPY loads cannot mark those pages all-visible - the map
        # stalls part-covered and every candidate plan is priced as a
        # heap-fetching scan. Seeding this fixture's loads with
        # synchronous_commit=on makes every COPY commit durable by the
        # time the VACUUM below runs, so the map completes and the
        # planner can cost index-only scans - the representative steady
        # state of a production table, whose commits are durable and
        # whose autovacuum completes the map. Session-scoped: only this
        # one seeding connection pays the flushes.
        await conn.execute("SET synchronous_commit = on")

        now = datetime.now(UTC)

        def future(secs: float) -> datetime:
            return now + timedelta(seconds=secs)

        # 40k terminal history: makes whole-table walks expensive enough
        # that the planner's index choices match production-scale plans.
        terminal = [
            (
                new_uuid(),
                "hist.actor",
                "default",
                '{"v": 1}',
                "succeeded",
                now - timedelta(days=d % 30),
                3,
                "transient",
            )
            for d in range(40_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "finished_at",
                "max_attempts",
                "retry_kind",
            ],
            records=terminal,
        )
        # Steady-state live populations (nothing eligible):
        # 5k running w/ future leases, 2k scheduled future (plus 3k more
        # below via queue seeds), 2k pending w/ future stc, 3k results
        # not yet expired, 5k pending in queue 'orders' (cancel-by-queue
        # target), 2k pending for one actor (cancel/deregister target).
        running = [
            (
                new_uuid(),
                "live.actor",
                "default",
                '{"v": 1}',
                "running",
                future(600 + i),
                3,
                "transient",
            )
            for i in range(5_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "lock_expires_at",
                "max_attempts",
                "retry_kind",
            ],
            records=running,
        )
        # Heartbeat-configured running slice (nothing eligible - every
        # heartbeat fresh, every lease future): the steady-state
        # population of the heartbeat arm's partial index
        # (jobs_running_heartbeat_deadline_idx), whose every-tick cost
        # the arm's plan pin asserts stays index-bounded. A distinct
        # actor names the slice so the single UPDATE below can set
        # heartbeat_timeout on exactly these rows.
        heartbeat_running = [
            (
                new_uuid(),
                "live.heartbeat",
                "default",
                '{"v": 1}',
                "running",
                future(600 + i),
                now - timedelta(seconds=i % 30),
                3,
                "transient",
            )
            for i in range(500)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "lock_expires_at",
                "last_heartbeat_at",
                "max_attempts",
                "retry_kind",
            ],
            records=heartbeat_running,
        )
        await conn.execute(
            f'UPDATE "{schema}".jobs '  # Why: fixed actor literal - no user input, nothing to $-bind.
            "SET heartbeat_timeout = interval '30 seconds' "
            "WHERE actor = 'live.heartbeat' AND status = 'running'"
        )
        scheduled = [
            (
                new_uuid(),
                "live.actor",
                "default",
                '{"v": 1}',
                "scheduled",
                future(3600 + i),
                3,
                "transient",
            )
            for i in range(2_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "scheduled_at",
                "max_attempts",
                "retry_kind",
            ],
            records=scheduled,
        )
        stc = [
            (
                new_uuid(),
                "live.actor",
                "default",
                '{"v": 1}',
                "pending",
                future(3600 + i),
                3,
                "transient",
            )
            for i in range(2_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "schedule_to_close",
                "max_attempts",
                "retry_kind",
            ],
            records=stc,
        )
        results = [
            (
                new_uuid(),
                "hist.actor",
                "default",
                '{"v": 1}',
                "succeeded",
                '{"r": "x"}',
                future(3600 + i),
                3,
                "transient",
            )
            for i in range(3_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "result",
                "result_expires_at",
                "max_attempts",
                "retry_kind",
            ],
            records=results,
        )
        orders_queue = [
            (
                new_uuid(),
                "orders.process",
                "orders",
                '{"v": 1}',
                "pending",
                now + timedelta(seconds=i),
                3,
                "transient",
            )
            for i in range(5_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "scheduled_at",
                "max_attempts",
                "retry_kind",
            ],
            records=orders_queue,
        )
        actor_pending = [
            (
                new_uuid(),
                "sync.inventory",
                "sync",
                '{"v": 1}',
                "pending",
                now + timedelta(seconds=i),
                3,
                "transient",
            )
            for i in range(2_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "scheduled_at",
                "max_attempts",
                "retry_kind",
            ],
            records=actor_pending,
        )
        # 10k enabled cron schedules, all future (the volume at which the
        # due-tick's index-ordered path measurably beats a seq walk).
        cron = [
            (new_uuid(), f"cron.actor{i % 50}", f"n{i}", "*/5 * * * *", True, future(60 + i))
            for i in range(10_000)
        ]
        await conn.copy_records_to_table(
            "cron_schedules",
            schema_name=schema,
            columns=["id", "actor", "name", "cron_expr", "enabled", "next_fire_at"],
            records=cron,
        )
        # A stale worker with attempt history: the ri probe pin target.
        # The NULL-worker attempt bulk exists so the probe's index path
        # beats a seq scan at plan time (a 200-row table would seq-scan
        # and the pin would assert nothing about the index).
        stale_worker = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) '
            "VALUES ($1, 'stale.example', 1, '{default}')",
            stale_worker,
        )
        referencing = [
            (
                terminal[d][0],
                1,
                now - timedelta(hours=2),
                now - timedelta(hours=2),
                "succeeded",
                stale_worker,
            )
            for d in range(200)
        ]
        unreferenceable = [
            (
                terminal[200 + d][0],
                1,
                now - timedelta(hours=3),
                now - timedelta(hours=3),
                "succeeded",
                None,
            )
            for d in range(15_000)
        ]
        await conn.copy_records_to_table(
            "job_attempts",
            schema_name=schema,
            columns=["job_id", "attempt", "started_at", "finished_at", "outcome", "worker_id"],
            records=referencing + unreferenceable,
        )
        # The daily batch prune's corpus: a large active population (never
        # deletable), a completed population inside retention, and a memberless
        # completed backlog past it. At a small table the planner prices a whole
        # scan as its cheapest read and the plan pin would assert nothing about
        # the index.
        batches = (
            [(new_uuid(), "default", "active", None) for _ in range(40_000)]
            + [
                (new_uuid(), "default", "complete", now - timedelta(days=1 + d % 29))
                for d in range(40_000)
            ]
            + [
                (new_uuid(), "default", "complete", now - timedelta(days=45 + d % 5))
                for d in range(1_000)
            ]
        )
        await conn.copy_records_to_table(
            "batches",
            schema_name=schema,
            columns=["id", "queue", "status", "completed_at"],
            records=batches,
        )
        # jobs gets VACUUM (ANALYZE), not bare ANALYZE: a production jobs
        # table is constantly vacuumed (autovacuum trails every bulk
        # write), so its live pages are all-visible and the planner can
        # cost index-only scans over them - the cost model the pins must
        # be evaluated at. Bare ANALYZE leaves the COPY-loaded pages'
        # visibility bits unset (ANALYZE never touches the map), which
        # forces every candidate plan into heap-fetching scans and
        # misprices the queue-depth gauge away from its (queue, id)
        # partial index. The sibling tables keep bare ANALYZE: their
        # pins assert Index Cond seeks whose chosen plans do not depend
        # on the visibility map.
        await vacuum_until_all_visible(conn, schema, "jobs")
        await vacuum_until_all_visible(conn, schema, "batches")
        for table in ("cron_schedules", "job_attempts", "workers"):
            await conn.execute(f'ANALYZE "{schema}".{table}')
        yield schema, stale_worker
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_sweep_1_arms_and_deferral_grant_are_index_bounded(
    audit_schema: Any, pg_dsn: str
) -> None:
    """Each sweep-1 candidate arm rides its own partial index, never Seq Scan."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _SWEEP_1_SQL.format(schema=schema),
            timedelta(seconds=30),
            timedelta(seconds=10),
            100,
            DEFAULT_MAX_RETRY_BACKOFF.total_seconds(),
        )
        _assert_index_scan_with_cond(
            plan,
            "jobs_running_lock_expires_idx",
            "(lock_expires_at < statement_timestamp())",
        )
        # The row-exact heartbeat deadline is row-dependent; the partial
        # index's necessary past-heartbeat range is the indexable condition.
        _assert_index_scan_with_cond(
            plan,
            "jobs_running_heartbeat_deadline_idx",
            "(last_heartbeat_at < statement_timestamp())",
        )
        assert "Seq Scan on jobs" not in plan, plan

        # The separate deferral statement gets the same per-scan audit: a
        # marked wave cannot fill either reclaim arm's bounded window.
        deferral_plan = await _explain(
            conn,
            _SWEEP_1_DEFERRAL_SQL.format(schema=schema),
            100,
            DEFAULT_CLAIM_LEASE.total_seconds(),
        )
        _assert_index_scan_with_cond(
            deferral_plan,
            "jobs_running_lock_expires_idx",
            "(lock_expires_at < statement_timestamp())",
        )
        _assert_index_scan_with_cond(
            deferral_plan,
            "jobs_running_heartbeat_deadline_idx",
            "(last_heartbeat_at < statement_timestamp())",
        )
        assert "Seq Scan on jobs" not in deferral_plan, deferral_plan
    finally:
        await conn.close()


async def test_sweep_2_snap_is_index_bounded(audit_schema: Any, pg_dsn: str) -> None:
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _SWEEP_2_SQL.format(schema=schema), 100)
        _assert_index_cond(
            plan,
            "jobs_schedule_to_close_idx",
            "(schedule_to_close < statement_timestamp())",
        )
    finally:
        await conn.close()


async def test_sweep_3_snap_is_index_bounded(audit_schema: Any, pg_dsn: str) -> None:
    """The every-second scheduled-wake snap: ORDER BY scheduled_at pins
    it to jobs_scheduled_wake_idx with the due bound as an Index Cond -
    without the ORDER BY the planner can fractional-walk a different
    predicate-implied partial index (measured: a 21,000-entry walk of
    jobs_schedule_to_close_idx)."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _SWEEP_3_SQL.format(schema=schema), 100)
        _assert_index_cond(
            plan,
            "jobs_scheduled_wake_idx",
            "(scheduled_at <= statement_timestamp())",
        )
    finally:
        await conn.close()


async def test_result_ttl_sweep_is_index_bounded(audit_schema: Any, pg_dsn: str) -> None:
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _SWEEP_RESULT_TTL_SQL.format(schema=schema), 100)
        _assert_index_cond(
            plan,
            "jobs_result_expires_at_idx",
            "(result_expires_at < statement_timestamp())",
        )
    finally:
        await conn.close()


async def test_sweep_4_window_is_index_bounded(audit_schema: Any, pg_dsn: str) -> None:
    """Sweep 4's candidate window must seek
    reservation_slots_lease_expires_idx with the lease-expiry range as an
    Index Cond. The window's bound is statement_timestamp() (STABLE) and
    its ORDER BY pins the scan to the lease-keyed partial index - the
    same two-clock/ORDER-BY doctrine as every sibling sweep; a volatile
    clock_timestamp() bound (this sweep's old form) cannot be a btree
    index condition and degrades to a post-scan Filter over the whole
    held-slot population per tick."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        # Held slots with future leases: the steady-state shape (nothing
        # eligible yet) every sibling plan pin seeds to. 5k rows across
        # buckets so the planner's index choice matches a deployed fleet,
        # not an empty table's seq-scan default.
        now = datetime.now(UTC)
        held = [
            (
                f"bucket.{b}",
                s,
                new_uuid(),
                new_uuid(),
                now,
                now + timedelta(seconds=600 + b * 10 + s),
            )
            for b in range(500)
            for s in range(10)
        ]
        await conn.copy_records_to_table(
            "reservation_slots",
            schema_name=schema,
            columns=[
                "bucket_name",
                "slot_index",
                "job_id",
                "held_by_worker_id",
                "acquired_at",
                "lease_expires_at",
            ],
            records=held,
        )
        await conn.execute(f'ANALYZE "{schema}".reservation_slots')
        plan = await _explain(conn, _SWEEP_4_SQL.format(schema=schema), 100)
        _assert_index_cond(
            plan,
            "reservation_slots_lease_expires_idx",
            "(lease_expires_at < statement_timestamp())",
        )
    finally:
        await conn.close()


async def test_backlog_oldest_due_age_sampler_is_index_bounded(
    audit_schema: Any, pg_dsn: str
) -> None:
    """The backlog detector's oldest-due-age aggregate must seek
    jobs_scheduled_wake_idx with the due bound as an Index Cond
    (statement_timestamp() is STABLE; a volatile clock_timestamp() bound
    degrades to a post-scan Filter walking the partial index's whole
    scheduled population per worker, per interval - during the exact
    promotion-stall incident the gauge exists to expose)."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _QUERY_OLDEST_DUE_AGE_SQL_TEMPLATE.format(schema=schema))
        _assert_index_cond(
            plan,
            "jobs_scheduled_wake_idx",
            "(scheduled_at <= statement_timestamp())",
        )
    finally:
        await conn.close()


async def test_backlog_running_lease_expired_sampler_is_index_bounded(
    audit_schema: Any, pg_dsn: str
) -> None:
    """The zombie-running detector's count must seek
    jobs_running_lock_expires_idx (partial on status='running', keyed on
    lock_expires_at) with the expiry bound as an Index Cond - the same
    two-clock rule as every sibling sampler: a VOLATILE
    clock_timestamp() bound cannot be a btree index condition, so it
    would degrade to a post-scan Filter walking the whole running
    population per worker, per interval."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE.format(schema=schema),
            timedelta(seconds=0),
            timedelta(seconds=0),
        )
        _assert_index_cond(
            plan,
            "jobs_running_lock_expires_idx",
            "(lock_expires_at < statement_timestamp())",
        )
    finally:
        await conn.close()


async def test_backlog_depth_gauge_is_attributable_to_actor_and_queue() -> None:
    """Backlog depth must be attributable at actor-and-queue granularity,
    not queue alone. An actor whose queue no worker consumes is the
    condition operators most need to see, and it is invisible in a
    queue-only aggregate: a queue carrying healthy traffic for other
    actors shows an unremarkable total while one actor's jobs pile up
    inside it forever. Because a worker that can do work never refuses to
    start over an unconsumed queue, this gauge is the only place that
    misconfiguration becomes visible, so the emitted series must carry
    both dimensions."""
    # The per-(actor, queue) attribution ships as the actor_backlog /
    # oldest-pending-age series fed by this sampler; the fleet-wide
    # queue-depth gauge (_QUERY_QUEUE_DEPTH_SQL_TEMPLATE) stays
    # queue-scoped by design.
    sql = _QUERY_ACTOR_BACKLOG_SQL_TEMPLATE.format(schema="s")
    grouped = sql.lower().partition("group by")[2]
    assert "actor" in grouped and "queue" in grouped, (
        "the backlog-depth gauge must group by BOTH actor and queue so an "
        "actor accumulating jobs on a queue nobody consumes is "
        "distinguishable from healthy load on that queue; a queue-only "
        f"aggregate hides it entirely: {sql!r}"
    )
    selected = sql.lower().partition("select")[2].partition("from")[0]
    assert "actor" in selected and "queue" in selected, (
        "both the actor and the queue label must be selected so the emitted "
        f"series is attributable to the actor that is backing up: {sql!r}"
    )


async def test_backlog_depth_gauge_is_index_bounded(audit_schema: Any, pg_dsn: str) -> None:
    """The every-queue_depth_interval gauge must be served by an index
    over exactly the pending/scheduled predicate, keyed so the grouping
    columns are read from the index rather than recovered by a walk. The
    sampler runs on every leader tick, so its cost must stay independent
    of terminal history no matter how many dimensions the series
    carries - adding actor attribution must not turn the gauge into a
    sequential scan."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _QUERY_QUEUE_DEPTH_SQL_TEMPLATE.format(schema=schema))
        assert not re.search(r"Seq Scan on jobs\b", plan), (
            "the backlog-depth gauge must not fall back to a sequential scan "
            "over jobs - its cost has to stay bounded by the active "
            f"pending/scheduled population, not by terminal history:\n{plan}"
        )
        assert "Index" in plan, (
            "the backlog-depth gauge must be served by an index over the "
            "pending/scheduled predicate carrying its grouping columns "
            f"(actor and queue), so the per-tick sampler stays bounded:\n{plan}"
        )
    finally:
        await conn.close()


async def test_cron_due_tick_is_index_bounded_without_sort(audit_schema: Any, pg_dsn: str) -> None:
    """The every-second tick's due statement (the probe runs first in its
    own statement; see CRON_LOCK_SQL_TEMPLATE for why the read cannot
    share it): cron_schedules_next_fire_idx serves the bound as an Index
    Cond and presorts the first ORDER BY key (next_fire_at). The s.id
    tiebreaker exists because budget deferrals mint next_fire_at ties, and which tied
    row is funded first must not depend on heap order.  It may only be paid
    for with an Incremental Sort over the tie prefix the LIMIT actually
    reads; a plain Sort node (sorting the whole scan output) means the
    ordered path regressed."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, cron_due_sql(schema), 100)
        _assert_index_cond(
            plan,
            "cron_schedules_next_fire_idx",
            "(next_fire_at <= statement_timestamp())",
        )
        assert re.search(r"Presorted Key:\s+(?:s\.)?next_fire_at\b", plan), (
            f"the index's key order must still carry the first ORDER BY key:\n{plan}"
        )
        plain_sort = re.search(r"(?m)^\s*(?:->\s*)?Sort(?! Key)", plan)
        assert plain_sort is None, (
            "ORDER BY next_fire_at, id must stay index-presorted with a "
            "bounded Incremental Sort over the tie prefix - a plain Sort "
            "sorts the whole scan output and the every-second tick's cost "
            f"regresses:\n{plan}"
        )
    finally:
        await conn.close()


async def test_cron_overlap_preflight_is_index_bounded_without_sort(
    audit_schema: Any, pg_dsn: str
) -> None:
    """The overlap preflight's batched LATERAL probe seeks
    jobs_active_cron_schedule_idx by schedule id and consumes the index's
    id order under LIMIT 1: no sequential scan of jobs and no Sort node."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            cron_overlap_preflight_sql(schema),
            [0, 1],
            [str(new_uuid()), str(new_uuid())],
        )
        _assert_index_cond(plan, "jobs_active_cron_schedule_idx", "metadata ->> 'cron_schedule_id'")
        assert "Seq Scan on jobs" not in plan, (
            "the overlap preflight fell back to a sequential scan of jobs:\n" + plan
        )
        sort_node = re.search(r"(?m)^\s*(?:->\s*)?Sort(?! Key)", plan)
        assert sort_node is None, (
            "the LATERAL ORDER BY id LIMIT 1 must be served by the index's "
            "(cron_schedule_id, id) order with no Sort node:\n" + plan
        )
    finally:
        await conn.close()


async def test_cancel_by_queue_cte_is_index_served(audit_schema: Any, pg_dsn: str) -> None:
    """cancel_where(queue=...)'s matching CTE must seek
    jobs_queue_active_idx (queue, id) - pre-index it whole-table-walked
    jobs' PK in id order, ~30-40 ms for the drain's final empty call."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        sql = _CANCEL_PS_CTE_TEMPLATE.format(
            schema=schema, conditions="queue = $1", cursor_ph=2, limit_ph=3
        )
        plan = await _explain(conn, sql, "orders", UUID(int=0), 100)
        # The engine folds bound params to literals in EXPLAIN text, so the
        # Index Cond reads `queue = 'orders'::text`, not `queue = $1`.
        _assert_index_cond(plan, "jobs_queue_active_idx", "queue =")
    finally:
        await conn.close()


async def test_cancel_and_deregister_by_actor_is_index_served(
    audit_schema: Any, pg_dsn: str
) -> None:
    """cancel_where(actor=...) and deregister_actor's force-cancel drain
    must be served by the actor-keyed partial index - pre-index the
    planner whole-table-walked jobs' PK in id order (the (actor)-only
    jobs_actor_pending_idx could not provide the CTE's ORDER BY id, so it
    lost the plan race at realistic volume; jobs_actor_active_id_idx
    (actor, id) exists to win that race outright, and 01.00.44_02 dropped
    the redundant (actor)-only key). The assertion names that one index:
    an OR-tolerant pin would keep accepting a name that no longer exists.
    """
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        cancel_sql = _CANCEL_PS_CTE_TEMPLATE.format(
            schema=schema, conditions="actor = $1", cursor_ph=2, limit_ph=3
        )
        plan = await _explain(conn, cancel_sql, "sync.inventory", UUID(int=0), 100)
        assert "jobs_actor_active_id_idx" in plan, (
            f"cancel(actor) matching CTE must seek jobs_actor_active_id_idx:\n{plan}"
        )
        assert "Seq Scan on jobs" not in plan, f"whole-table scan regressed:\n{plan}"

        from taskq.actor_config_ops import (
            _DEREGISTER_CANCEL_PENDING_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: pinning the production statement, same rationale as the _sweeps imports.
        )

        dereg_plan = await _explain(
            conn,
            _DEREGISTER_CANCEL_PENDING_SQL.format(schema=schema),
            "sync.inventory",
            100,
        )
        assert "jobs_actor_active_id_idx" in dereg_plan, (
            f"deregister cancel CTE must seek jobs_actor_active_id_idx:\n{dereg_plan}"
        )
        assert "Seq Scan on jobs" not in dereg_plan, f"whole-table scan regressed:\n{dereg_plan}"
    finally:
        await conn.close()


async def test_worker_delete_cascade_probe_is_index_served(audit_schema: Any, pg_dsn: str) -> None:
    """The job_attempts_worker_id_fkey ON DELETE SET NULL RI trigger
    probes `worker_id = $1` once per deleted worker: with the partial
    job_attempts_worker_started_idx (leading worker_id) that probe is an
    index seek; without an index (pre-01.00.06_01) it was a full seq scan
    of job_attempts per deleted worker (measured 688 ms per 100 workers at
    123k attempts). The single-column job_attempts_worker_id_idx served
    this probe for the same reason and is retired by 01.00.51_04; the
    probe shape below is the trigger's, parameterized like the cached RI
    plan is."""
    schema, stale_worker = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(
            conn,
            f'SELECT 1 FROM "{schema}".job_attempts WHERE worker_id = $1 FOR KEY SHARE',
            stale_worker,
            analyze=True,
        )
        _assert_seek_rides_index(plan, "job_attempts", "job_attempts_worker_started_idx")
    finally:
        await conn.close()


async def test_cleanup_stale_workers_bound_is_index_qualified(
    audit_schema: Any, pg_dsn: str
) -> None:
    """cleanup_stale_workers' staleness bound uses statement_timestamp()
    for the same STABLE-vs-VOLATILE reason as the sweeps (uniform shape;
    the workers table itself is small enough that any plan is cheap)."""
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _CLEANUP_STALE_WORKERS_SQL.format(schema=schema),
            timedelta(seconds=60),
            new_uuid(),
            100,
        )
        assert "statement_timestamp()" in plan, (
            f"staleness bound should be STABLE statement_timestamp():\n{plan}"
        )
    finally:
        await conn.close()


async def test_batch_prune_window_rides_the_completed_at_index(
    audit_schema: Any, pg_dsn: str
) -> None:
    """The daily batch prune seeks batches_completed_at_idx and deletes by key
    without scanning the whole batches table.

    Each statement deletes at most one bounded window, and the backend repeats
    it to drain the eligible set. The candidate CTE must stop at the retention
    boundary via batches_completed_at_idx, and the outer DELETE must probe
    batches by primary key for only the windowed ids so the complete statement
    never falls back to a sequential scan of batches.
    """
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _PRUNE_OLD_BATCHES_SQL.format(schema=schema),
            datetime.now(UTC) - DEFAULT_PRUNE_RETENTION,
            DEFAULT_CHUNK_SIZE,
        )
        _assert_index_scan_with_cond(plan, "batches_completed_at_idx", "completed_at <")
        assert not re.search(r"Seq Scan on batches\b", plan), (
            f"batch prune regressed to a sequential scan on batches:\n{plan}"
        )
    finally:
        await conn.close()


async def test_batch_prune_prepared_window_stays_on_the_completed_at_index(
    audit_schema: Any, pg_dsn: str
) -> None:
    """The pooled connection's generic prepared plan keeps the cutoff and
    outer delete index-served.

    asyncpg caches server-side prepared statements, so the daily prune can
    settle into a generic plan after repeated executions. Force the generic
    plan inside the transaction (mirroring the failure-window generic-plan pin)
    and assert the bind parameter ``$1`` remains an Index Cond on
    batches_completed_at_idx with no sequential scan of batches. The warmups
    delete inside a transaction that rolls back, leaving the shared corpus
    unchanged.
    """
    schema, _ = audit_schema
    conn = await asyncpg.connect(pg_dsn)
    tx = conn.transaction()
    await tx.start()
    try:
        await conn.execute("SET LOCAL plan_cache_mode = force_generic_plan")
        execute = (
            "EXECUTE taskq_pin_batch_prune("
            f"statement_timestamp() - interval '{DEFAULT_PRUNE_RETENTION.days} days', "
            f"{DEFAULT_CHUNK_SIZE})"
        )
        plan = await _explain_prepared(
            conn,
            "PREPARE taskq_pin_batch_prune (timestamptz, int) AS "
            f"{_PRUNE_OLD_BATCHES_SQL.format(schema=schema)}",
            execute,
            execute,
        )
        _assert_index_scan_with_cond(plan, "batches_completed_at_idx", "completed_at < $1")
        assert not re.search(r"Seq Scan on batches\b", plan), (
            f"prepared generic batch prune regressed to a sequential scan on batches:\n{plan}"
        )
    finally:
        await tx.rollback()
        await conn.close()


# ── 2b. triage index plan pins ──────────────────────────────────────
#
# The admin triage reads filter by an exact error_class and page in the tab's
# own order, and the worker detail page reads one worker's recent attempts.
# Each pin drives the production statement (the page builder, or the worker
# detail read's own SQL constant) against a corpus large enough that a missing
# index is a Seq Scan/Sort, so the plan proves the access path rather than the
# planner's preference on a tiny table.

_TRIAGE_BACKGROUND_ROWS = 40_000
_TRIAGE_ERROR_ROWS = 4_000
_TRIAGE_RARE_ERROR_ROWS = 80
_TRIAGE_RARE_ERROR_CLASS = "RareCircuitTrip"
_TRIAGE_ERROR_CLASSES = (
    "DeadlineExceeded",
    "MaxAttemptsExceeded",
    "PayloadValidationError",
)
_TRIAGE_NULL_WORKER_ATTEMPTS = 20_000
_TRIAGE_BUSY_WORKER_ATTEMPTS = 4_000


def _assert_history_branches_ride_error_class_seam_indexes(
    plan: dict[str, object], *, cursor: bool = False
) -> None:
    """Both branches of the history UNION ALL must seek their seam-shaped
    error_class indexes in display order without a per-branch Sort, Seq Scan,
    or post-scan error_class filter. Cursor plans must also put the whole
    seam tuple in the index condition, not filter-walk from the class's start."""
    flat = _plan_nodes(plan)
    assert not [node for node in flat if node.get("Node Type") == "Seq Scan"], (
        f"history error_class page fell back to Seq Scan: {flat!r}"
    )

    branch_nodes = [node for node in flat if node.get("Node Type") == "Subquery Scan"]
    expected_by_relation = {
        "jobs_archive": "jobs_archive_error_class_seam_idx",
        "jobs": "jobs_error_class_seam_idx",
    }
    seen_relations: set[str] = set()
    for branch in branch_nodes:
        sub_nodes = _plan_nodes(branch)
        branch_sorts = [node for node in sub_nodes if "Sort" in str(node.get("Node Type", ""))]
        assert not branch_sorts, (
            f"a history branch still sorts instead of riding the error_class seam index: {sub_nodes!r}"
        )
        for relation, expected_index in expected_by_relation.items():
            rel_nodes = [node for node in sub_nodes if node.get("Relation Name") == relation]
            if not rel_nodes:
                continue
            seen_relations.add(relation)
            index_scans = [
                node
                for node in rel_nodes
                if node.get("Node Type") == "Index Scan"
                and node.get("Index Name") == expected_index
            ]
            assert index_scans, (
                f"{relation} branch did not use ordered Index Scan on {expected_index}: {sub_nodes!r}"
            )
            assert any(
                "error_class =" in str(node.get("Index Cond", "")) for node in index_scans
            ), f"error_class equality is not an Index Cond on {expected_index}: {index_scans!r}"
            if cursor:
                assert any(
                    all(
                        key in str(node.get("Index Cond", ""))
                        for key in ("COALESCE", "created_at", "id")
                    )
                    for node in index_scans
                ), f"the cursor seam is not an Index Cond on {expected_index}: {index_scans!r}"
            assert not any("error_class" in str(node.get("Filter", "")) for node in rel_nodes), (
                f"{relation} branch post-filtered error_class instead of seeking it: {rel_nodes!r}"
            )

    assert seen_relations == set(expected_by_relation), (
        f"expected both history branches in plan, saw {seen_relations!r}: {flat!r}"
    )


def _assert_ordered_seek_rides_index(
    plan: dict[str, object], relation: str, index: str, equality_column: str
) -> None:
    """*relation* seeks *index* by equality and rides its order: no Seq Scan,
    post-scan equality filter, or (incremental) Sort."""
    _assert_seek_rides_index(plan, relation, index)
    nodes = _plan_nodes(plan)
    index_nodes = [node for node in nodes if node.get("Index Name") == index]
    assert any(f"{equality_column} =" in str(node.get("Index Cond", "")) for node in index_nodes), (
        f"{equality_column} equality is not an Index Cond on {index}: {index_nodes!r}"
    )
    sorts = [node for node in nodes if "Sort" in str(node.get("Node Type", ""))]
    assert not sorts, f"the page still sorts instead of riding {index}'s order: {sorts!r}"


@pytest.fixture(scope="module")
async def triage_schema(pg_dsn: str) -> Any:
    """Throwaway schema, all migrations applied, bulk-seeded for the triage
    access paths: a failure population carrying error_class values on both the
    live queue and the archive, and a worker with a deep attempt history. The
    sizes make a missing index expensive enough that the planner takes it: a
    Seq Scan/Sort over 44k rows costs far more than the bounded seek these
    pins assert, the same realistic-volume discipline as ``audit_schema``."""
    # The triage access paths under test live in taskq.web.admin, which
    # requires taskq[fastapi]; skip before building the schema so the core
    # index pins in this module still run without the extra.
    pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
    schema = f"triage_audit_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        # Durable commits, as in ``audit_schema`` above: the visibility map
        # VACUUM completes below needs every COPY commit WAL-flushed.
        await conn.execute("SET synchronous_commit = on")

        now = datetime.now(UTC)
        background_ids = [new_uuid() for _ in range(_TRIAGE_BACKGROUND_ROWS)]
        error_ids = [new_uuid() for _ in range(_TRIAGE_ERROR_ROWS)]
        live_columns = [
            "id",
            "actor",
            "queue",
            "payload",
            "status",
            "created_at",
            "finished_at",
            "max_attempts",
            "retry_kind",
            "error_class",
        ]

        def live_row(
            job_id: object, i: int, status: str, error_class: str | None
        ) -> tuple[object, ...]:
            finished = now - timedelta(minutes=i)
            return (
                job_id,
                "hist.actor",
                "default",
                '{"v": 1}',
                status,
                finished,
                finished,
                3,
                "transient",
                error_class,
            )

        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=live_columns,
            records=[
                live_row(job_id, i, "succeeded", None) for i, job_id in enumerate(background_ids)
            ],
        )
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=live_columns,
            records=[
                live_row(
                    job_id,
                    i,
                    "failed",
                    _TRIAGE_ERROR_CLASSES[i % len(_TRIAGE_ERROR_CLASSES)],
                )
                for i, job_id in enumerate(error_ids)
            ],
        )
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=live_columns,
            records=[
                live_row(
                    new_uuid(),
                    _TRIAGE_BACKGROUND_ROWS + 1_000 + i,
                    "failed",
                    _TRIAGE_RARE_ERROR_CLASS,
                )
                for i in range(_TRIAGE_RARE_ERROR_ROWS)
            ],
        )

        archive_columns = [
            "id",
            "actor",
            "queue",
            "payload",
            "max_attempts",
            "retry_kind",
            "status",
            "priority",
            "scheduled_at",
            "schedule_to_close",
            "finished_at",
            "archived_at",
            "expire_at",
            "metadata",
            "payload_schema_ver",
            "error_class",
        ]

        def archive_row(
            job_id: object, i: int, status: str, error_class: str | None
        ) -> tuple[object, ...]:
            finished = now - timedelta(minutes=i)
            return (
                job_id,
                "hist.actor",
                "default",
                '{"v": 1}',
                3,
                "transient",
                status,
                0,
                finished,
                finished,
                finished,
                now,
                now + timedelta(days=365),
                "{}",
                1,
                error_class,
            )

        await conn.copy_records_to_table(
            "jobs_archive",
            schema_name=schema,
            columns=archive_columns,
            records=[
                archive_row(new_uuid(), i, "succeeded", None)
                for i in range(_TRIAGE_BACKGROUND_ROWS)
            ],
        )
        await conn.copy_records_to_table(
            "jobs_archive",
            schema_name=schema,
            columns=archive_columns,
            records=[
                archive_row(
                    new_uuid(),
                    i,
                    "failed",
                    _TRIAGE_ERROR_CLASSES[i % len(_TRIAGE_ERROR_CLASSES)],
                )
                for i in range(_TRIAGE_ERROR_ROWS)
            ],
        )
        await conn.copy_records_to_table(
            "jobs_archive",
            schema_name=schema,
            columns=archive_columns,
            records=[
                archive_row(
                    new_uuid(),
                    _TRIAGE_BACKGROUND_ROWS + 1_000 + i,
                    "failed",
                    _TRIAGE_RARE_ERROR_CLASS,
                )
                for i in range(_TRIAGE_RARE_ERROR_ROWS)
            ],
        )

        busy_worker = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) '
            "VALUES ($1, 'busy.example', 1, '{default}')",
            busy_worker,
        )
        attempt_columns = [
            "job_id",
            "attempt",
            "started_at",
            "finished_at",
            "outcome",
            "error_class",
            "worker_id",
        ]
        attempts = [
            (
                error_ids[i],
                1,
                now - timedelta(minutes=i),
                now - timedelta(minutes=i),
                "failed",
                _TRIAGE_ERROR_CLASSES[i % len(_TRIAGE_ERROR_CLASSES)],
                busy_worker,
            )
            for i in range(_TRIAGE_BUSY_WORKER_ATTEMPTS)
        ]
        attempts.extend(
            (
                background_ids[i],
                1,
                now - timedelta(minutes=i),
                now - timedelta(minutes=i),
                "succeeded",
                None,
                None,
            )
            for i in range(_TRIAGE_NULL_WORKER_ATTEMPTS)
        )
        await conn.copy_records_to_table(
            "job_attempts", schema_name=schema, columns=attempt_columns, records=attempts
        )

        await vacuum_until_all_visible(conn, schema, "jobs")
        await vacuum_until_all_visible(conn, schema, "jobs_archive")
        await conn.execute(f'ANALYZE "{schema}".job_attempts')
        yield schema, busy_worker
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


@pytest.mark.fastapi
async def test_live_jobs_error_class_filter_rides_the_triage_index(
    triage_schema: Any, pg_dsn: str
) -> None:
    """The live tab's exact-match error_class filter with its default order
    (created_at DESC, id DESC) must seek jobs_error_class_created_idx in that
    order - never walk and sort the live population. The predicate is the
    page's own ``_build_where`` output, so the pin fails if the filter stops
    being an index-condition equality."""
    from taskq.web.admin._constants import _ALL_STATUSES
    from taskq.web.admin.jobs import (
        _LIVE_COLS,
        _SORTABLE_LIVE,
        _build_paginated_sql,
        _build_where,
    )

    schema, _ = triage_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        where, params = _build_where(
            sorted(_ALL_STATUSES),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            error_class=_TRIAGE_ERROR_CLASSES[0],
        )
        sql, params = _build_paginated_sql(
            schema,
            "jobs",
            _LIVE_COLS,
            _SORTABLE_LIVE,
            where,
            params,
            None,
            None,
            "next",
            "created_at",
            "desc",
        )
        plan = await _explain_json(conn, sql, *params, analyze=True)
        _assert_ordered_seek_rides_index(
            plan, "jobs", "jobs_error_class_created_idx", "error_class"
        )
    finally:
        await conn.close()


@pytest.mark.fastapi
async def test_archived_jobs_error_class_filter_rides_the_triage_index_without_sort(
    triage_schema: Any, pg_dsn: str
) -> None:
    """The archive tab's exact-match error_class filter with its default order
    (finished_at DESC NULLS LAST, id DESC) must seek
    jobs_archive_error_class_finished_idx without a Sort node. A definition
    that ordered NULLs on the wrong end (bare `DESC` means NULLS FIRST) would
    serve the filter but leave the page sorting. The predicate is the page's
    own ``_build_where`` output, as on the live arm."""
    from taskq.web.admin._constants import _TERMINAL_STATUSES
    from taskq.web.admin.jobs import (
        _ARCHIVE_COLS,
        _SORTABLE_ARCHIVE,
        _build_paginated_sql,
        _build_where,
    )

    schema, _ = triage_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        where, params = _build_where(
            sorted(_TERMINAL_STATUSES),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            error_class=_TRIAGE_ERROR_CLASSES[0],
        )
        sql, params = _build_paginated_sql(
            schema,
            "jobs_archive",
            _ARCHIVE_COLS,
            _SORTABLE_ARCHIVE,
            where,
            params,
            None,
            None,
            "next",
            "finished_at",
            "desc",
        )
        plan = await _explain_json(conn, sql, *params, analyze=True)
        _assert_ordered_seek_rides_index(
            plan, "jobs_archive", "jobs_archive_error_class_finished_idx", "error_class"
        )
    finally:
        await conn.close()


@pytest.mark.fastapi
async def test_worker_recent_attempts_ride_the_worker_started_index(
    triage_schema: Any, pg_dsn: str
) -> None:
    """The worker detail page's recent-attempts read (`worker_id = $1 ORDER BY
    started_at DESC LIMIT 50`) must seek job_attempts_worker_started_idx in
    started_at order, not sort every attempt the worker ever made. The
    statement is the page's own constant, so a rewritten read is re-measured
    rather than slipping past an unchanged mirror."""
    from taskq.web.admin.workers import _WORKER_RECENT_ATTEMPTS_SQL

    schema, busy_worker = triage_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(
            conn,
            _WORKER_RECENT_ATTEMPTS_SQL.format(schema=schema),
            busy_worker,
            analyze=True,
        )
        _assert_ordered_seek_rides_index(
            plan, "job_attempts", "job_attempts_worker_started_idx", "worker_id"
        )
    finally:
        await conn.close()


@pytest.mark.fastapi
async def test_history_error_class_first_and_cursor_pages_ride_seam_indexes(
    triage_schema: Any, pg_dsn: str
) -> None:
    """The history UNION ALL filtered by a sparse/deep error_class must seek
    seam-shaped error_class indexes on both jobs_archive and jobs for first,
    forward-cursor, and backward-cursor pages without per-branch sorting or
    archive-depth filtering."""
    from taskq.web.admin._constants import _ALL_STATUSES, _FETCH_SIZE
    from taskq.web.admin.history import _history_list_sql

    schema, _ = triage_schema
    statuses = sorted(_ALL_STATUSES)
    first_sql = _history_list_sql(schema, cursor=False, limit=_FETCH_SIZE)
    next_sql = _history_list_sql(schema, cursor=True, limit=_FETCH_SIZE, backward=False)
    prev_sql = _history_list_sql(schema, cursor=True, limit=_FETCH_SIZE, backward=True)

    conn = await asyncpg.connect(pg_dsn)
    try:
        first_plan = await _explain_json(
            conn, first_sql, statuses, None, None, _TRIAGE_RARE_ERROR_CLASS, analyze=True
        )
        _assert_history_branches_ride_error_class_seam_indexes(first_plan)

        first_rows = await conn.fetch(first_sql, statuses, None, None, _TRIAGE_RARE_ERROR_CLASS)
        assert len(first_rows) == _FETCH_SIZE
        seam_row = first_rows[-2]

        next_plan = await _explain_json(
            conn,
            next_sql,
            statuses,
            None,
            None,
            _TRIAGE_RARE_ERROR_CLASS,
            seam_row["finished_at"],
            seam_row["created_at"],
            seam_row["id"],
            analyze=True,
        )
        _assert_history_branches_ride_error_class_seam_indexes(next_plan, cursor=True)

        prev_plan = await _explain_json(
            conn,
            prev_sql,
            statuses,
            None,
            None,
            _TRIAGE_RARE_ERROR_CLASS,
            seam_row["finished_at"],
            seam_row["created_at"],
            seam_row["id"],
            analyze=True,
        )
        _assert_history_branches_ride_error_class_seam_indexes(prev_plan, cursor=True)
    finally:
        await conn.close()


@pytest.mark.fastapi
async def test_error_class_facet_rides_the_error_class_leading_partial_indexes(
    triage_schema: Any, pg_dsn: str
) -> None:
    """The suggestion facet's DISTINCT error_class read must walk an
    error_class-leading partial index index-only on BOTH branches - no Seq
    Scan, Sort, or HashAggregate - whatever the distinct-class cardinality:
    with fewer distinct classes than the limit, Unique inspects every
    non-null index entry before concluding, so the access path (not the
    group count) is what keeps that walk cheap. Either error_class-leading
    partial index legitimately serves a branch, so the pin accepts both
    per table rather than hard-coding one planner choice. The fixture's
    VACUUM discipline (an all-visible heap) is what lets PostgreSQL choose
    Index Only Scan: if this pin ever fails with an aggregate in the
    trace, suspect the visibility map before the query."""
    from taskq.web.admin.history import _ERROR_CLASS_FACET_SQL

    schema, _ = triage_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(conn, _ERROR_CLASS_FACET_SQL.format(schema=schema), analyze=True)
        flat = _plan_nodes(plan)
        assert not [node for node in flat if node.get("Node Type") == "Seq Scan"], (
            f"the facet fell back to a table scan: {flat!r}"
        )
        assert not [node for node in flat if "Sort" in str(node.get("Node Type", ""))], (
            f"the facet sorts instead of walking error_class order: {flat!r}"
        )
        # The DISTINCT-over-ordered-input shape uses Unique nodes; an
        # Aggregate node of any strategy means the planner abandoned the
        # ordered walk and hash/sort-aggregated the class population.
        assert not [node for node in flat if "Aggregate" in str(node.get("Node Type", ""))], (
            f"the facet aggregated instead of reading distinct groups in order: {flat!r}"
        )
        for relation, leading_indexes in (
            ("jobs", ("jobs_error_class_created_idx", "jobs_error_class_seam_idx")),
            (
                "jobs_archive",
                (
                    "jobs_archive_error_class_finished_idx",
                    "jobs_archive_error_class_seam_idx",
                ),
            ),
        ):
            index_only_scans = [
                node
                for node in flat
                if node.get("Relation Name") == relation
                and node.get("Index Name") in leading_indexes
                and "Index Only Scan" in str(node.get("Node Type", ""))
            ]
            assert index_only_scans, (
                f"the {relation} branch did not scan an error_class-leading "
                f"partial index index-only: {flat!r}"
            )
    finally:
        await conn.close()


# ── 2c. archive failure-history plan pins ──────────────────────────
#
# The fleet's failure summary and failure trend count the archived jobs that
# ended failed or crashed over a bounded finished_at window, unioned with the
# live table's own slice of the same window. Both branches are served by the
# same access shape - equality on the status class, the window as the range -
# because the archive's own (finished_at) key carries no status and so would
# heap-fetch every archived succeeded row the window covers. The live table's
# jobs_finished_at_idx has that shape from 01.00.17_01; 01.00.56_01 gives the
# archive its own (status, finished_at). The corpus below is success-heavy
# with failures both inside and past the widest window, so both the access
# path and the window bound are measurable.

_FAILURE_WINDOW = timedelta(days=7)
_FAILURE_ARCHIVE_SUCCEEDED = 40_000
_FAILURE_ARCHIVE_IN_WINDOW = 1_200
_FAILURE_ARCHIVE_PAST_WINDOW = 1_500
_FAILURE_LIVE_SUCCEEDED = 20_000
_FAILURE_LIVE_IN_WINDOW = 400
_FAILURE_LIVE_PAST_WINDOW = 300
#: The in-window failure slices: one crashed row per six archived (per four
#: live) failure rows, so the expected counts follow from the seed arithmetic.
_FAILURE_ARCHIVE_CRASHED = _FAILURE_ARCHIVE_IN_WINDOW // 6
_FAILURE_LIVE_CRASHED = _FAILURE_LIVE_IN_WINDOW // 4
#: What the windowed count must answer: the live and archived in-window failure
#: rows together, with the past-window failures and every succeeded row out.
_FAILURE_IN_WINDOW_CRASHED = _FAILURE_ARCHIVE_CRASHED + _FAILURE_LIVE_CRASHED
_FAILURE_IN_WINDOW_FAILED = (_FAILURE_ARCHIVE_IN_WINDOW - _FAILURE_ARCHIVE_CRASHED) + (
    _FAILURE_LIVE_IN_WINDOW - _FAILURE_LIVE_CRASHED
)
#: In-window ages stay under a week; the past-window slice starts just past
#: twice that, so neither the current nor the prior window can count it.
_FAILURE_IN_WINDOW_MINUTES = 10_000
_FAILURE_PAST_WINDOW_MINUTES = 20_161


def _failure_window_sql(schema: str) -> str:
    """The fleet's current-versus-prior failure summary, rendered by
    :mod:`taskq.insights` (the production statement, never a restated copy).

    Its population is ``jobs UNION ALL jobs_archive`` filtered to the literal
    failure class over ``2 x $1``, so both plan pins are measured against the
    bound the shipped read actually carries.
    """
    return _build_failure_summary_sql(schema)


_ARCHIVE_COLUMNS = (
    "id",
    "actor",
    "queue",
    "payload",
    "max_attempts",
    "retry_kind",
    "status",
    "priority",
    "scheduled_at",
    "schedule_to_close",
    "finished_at",
    "archived_at",
    "expire_at",
    "metadata",
    "payload_schema_ver",
)


def _assert_failure_window_branch(
    plan: dict[str, Any], relation: str, index: str, expected_rows: int
) -> None:
    """*relation* answers its branch of the failure window through *index*
    alone: one index-only two-branch seek, the failure class and the window
    both as Index Conds, and exactly the in-window failure rows visited - no
    sequential scan, no post-scan filter, and (with the visibility map
    complete) no heap access that would fetch the window's succeeded rows."""
    nodes = _plan_nodes(plan)
    relation_nodes = [node for node in nodes if node.get("Relation Name") == relation]
    assert relation_nodes, f"{relation} is not in the plan at all: {nodes!r}"
    assert not [node for node in relation_nodes if node.get("Node Type") == "Seq Scan"], (
        f"the {relation} failure window fell back to a sequential scan: {relation_nodes!r}"
    )
    matching = [node for node in relation_nodes if node.get("Index Name") == index]
    assert matching, f"{relation} is not read through {index}: {relation_nodes!r}"
    (scan,) = matching
    assert scan.get("Node Type") == "Index Only Scan", (
        f"the {relation} failure window is not index-only over {index}: {scan!r}"
    )
    cond = str(scan.get("Index Cond", ""))
    assert all(key in cond for key in ("status", "finished_at", "statement_timestamp()")), (
        f"the failure class and the window are not both Index Conds on {index}; a "
        f"bound that only appears as a Filter walks the whole population: {scan!r}"
    )
    assert float(scan["Actual Rows"]) * int(scan.get("Actual Loops", 1)) == expected_rows, (
        f"the {relation} branch visited rows beyond the window's failures; "
        f"succeeded rows must never be scanned: {scan!r}"
    )
    assert int(scan.get("Heap Fetches", 0)) == 0, (
        f"the {relation} branch heap-fetched rows: {scan!r}"
    )
    assert float(scan.get("Rows Removed by Filter", 0)) == 0, (
        f"the {relation} branch filter-walked rows outside the window or the "
        f"failure class instead of seeking them: {scan!r}"
    )


@pytest.fixture(scope="module")
async def failure_window_schema(pg_dsn: str) -> Any:
    """Throwaway schema with a success-heavy terminal history on both tables.

    Succeeded rows spread uniformly over thirty days keep the finished_at
    histogram realistic while the failure populations sit inside the window
    and (for the older slice) past twice its width, so the pins can separate
    the access path from the bound.
    """
    schema = f"idx_audit_failure_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        # Durable commits so the VACUUM below can complete the visibility map
        # that the index-only pins are priced against, as in audit_schema.
        await conn.execute("SET synchronous_commit = on")

        now = datetime.now(UTC)

        def aged(minutes: int) -> datetime:
            return now - timedelta(minutes=minutes)

        def live_row(status: str, finished: datetime) -> tuple[object, ...]:
            return (
                new_uuid(),
                "hist.actor",
                "default",
                '{"v": 1}',
                status,
                finished,
                3,
                "transient",
            )

        def archive_row(status: str, finished: datetime) -> tuple[object, ...]:
            return (
                new_uuid(),
                "hist.actor",
                "default",
                '{"v": 1}',
                3,
                "transient",
                status,
                0,
                finished,
                finished,
                finished,
                finished,
                finished + timedelta(days=365),
                "{}",
                1,
            )

        live_rows = [
            live_row("succeeded", aged(i % 43_200)) for i in range(_FAILURE_LIVE_SUCCEEDED)
        ]
        live_rows += [
            live_row(
                "crashed" if i % 4 == 0 else "failed",
                aged((i * 7) % _FAILURE_IN_WINDOW_MINUTES),
            )
            for i in range(_FAILURE_LIVE_IN_WINDOW)
        ]
        live_rows += [
            live_row("failed", aged(_FAILURE_PAST_WINDOW_MINUTES + i % 5_000))
            for i in range(_FAILURE_LIVE_PAST_WINDOW)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "finished_at",
                "max_attempts",
                "retry_kind",
            ],
            records=live_rows,
        )

        archive_rows = [
            archive_row("succeeded", aged(i % 43_200)) for i in range(_FAILURE_ARCHIVE_SUCCEEDED)
        ]
        archive_rows += [
            archive_row(
                "crashed" if i % 6 == 0 else "failed",
                aged((i * 7) % _FAILURE_IN_WINDOW_MINUTES),
            )
            for i in range(_FAILURE_ARCHIVE_IN_WINDOW)
        ]
        archive_rows += [
            archive_row("failed", aged(_FAILURE_PAST_WINDOW_MINUTES + i % 5_000))
            for i in range(_FAILURE_ARCHIVE_PAST_WINDOW)
        ]
        await conn.copy_records_to_table(
            "jobs_archive",
            schema_name=schema,
            columns=list(_ARCHIVE_COLUMNS),
            records=archive_rows,
        )

        await vacuum_until_all_visible(conn, schema, "jobs")
        await vacuum_until_all_visible(conn, schema, "jobs_archive")
        yield schema
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_archived_failure_window_rides_the_status_composite_index(
    failure_window_schema: str, pg_dsn: str
) -> None:
    """The archive branch of a windowed failure count rides
    jobs_archive_status_finished_at_idx and visits exactly the window's
    failures.

    The two-branch seek is what keeps a success-heavy archive cheap: the
    failure class is an index condition and the window is the range, so the
    archive's succeeded rows are neither visited nor fetched from the heap.
    The exact counts prove the bound itself: failures older than the window are
    not counted, and the succeeded rows inside it are not either.
    """
    schema = failure_window_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(conn, _failure_window_sql(schema), _FAILURE_WINDOW, analyze=True)
        _assert_failure_window_branch(
            plan, "jobs_archive", "jobs_archive_status_finished_at_idx", _FAILURE_ARCHIVE_IN_WINDOW
        )

        window = await conn.fetchrow(_failure_window_sql(schema), _FAILURE_WINDOW)
        assert window is not None
        assert (window["current_failed"], window["current_crashed"]) == (
            _FAILURE_IN_WINDOW_FAILED,
            _FAILURE_IN_WINDOW_CRASHED,
        )
        assert (window["prior_failed"], window["prior_crashed"]) == (0, 0), (
            "failures past twice the window must not be counted"
        )
    finally:
        await conn.close()


async def test_live_failure_window_rides_the_finished_at_composite_index(
    failure_window_schema: str, pg_dsn: str
) -> None:
    """The live branch of the same window rides jobs_finished_at_idx with the
    failure class and the window both as Index Conds, visiting only the
    window's live failures and never adding an index to the hot table."""
    schema = failure_window_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(conn, _failure_window_sql(schema), _FAILURE_WINDOW, analyze=True)
        _assert_failure_window_branch(plan, "jobs", "jobs_finished_at_idx", _FAILURE_LIVE_IN_WINDOW)
    finally:
        await conn.close()


async def test_failure_window_generic_plan_rides_the_status_composite_indexes(
    failure_window_schema: str, pg_dsn: str
) -> None:
    """A long-lived connection's generic plan keeps both window branches
    index-only and bounded to their in-window failures.

    The interval remains a bind parameter when the plancache stops inlining
    it. Neither branch may fall back to the archive's finished_at-only index
    or a sequential scan, which would visit the success-heavy population.
    """
    schema = failure_window_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"PREPARE taskq_failure_window (interval) AS {_failure_window_sql(schema)}"
        )
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        for _ in range(_PREPARE_WARMUPS):
            await conn.execute("EXECUTE taskq_failure_window (interval '7 days')")
        plan = await _explain_json(
            conn, "EXECUTE taskq_failure_window (interval '7 days')", analyze=True
        )
        _assert_failure_window_branch(
            plan, "jobs_archive", "jobs_archive_status_finished_at_idx", _FAILURE_ARCHIVE_IN_WINDOW
        )
        _assert_failure_window_branch(plan, "jobs", "jobs_finished_at_idx", _FAILURE_LIVE_IN_WINDOW)
    finally:
        await conn.close()


# ── 3. prune/archive selection-bound plan pins ──────────────────────
#
# The once-a-day prune/archive/expiry candidate CTEs in
# taskq.worker._leader_shared kept volatile clock_timestamp() selection
# bounds after the sweep rewrite - bounded (LIMIT-stopped, ORDER-BY-
# pinned) but paying a post-scan Filter over the partial index's whole
# population per batch, because the planner refuses a volatile
# expression as a btree index condition. Measured on this corpus shape
# (70k terminal rows, PG 18, EXPLAIN ANALYZE, BUFFERS): the archive
# candidate scan Filter-walked all 70,000 jobs_finished_at_idx entries
# (1,757 buffers, ~11 ms) in the drained steady state where the stable
# statement_timestamp() bound is an Index Cond that terminates at the
# range boundary (2 buffers, ~0.05 ms); the expiry CTE's steady state
# walked all 30,000 jobs_archive entries (2,039 buffers, ~6.7 ms vs
# 2 buffers / 0.03 ms), and its server-prepared form (a long-lived
# connection past five same-statement executions) flips to a generic
# plan that walks the whole population under a Filter.

_BATCH = DEFAULT_PRUNE_BATCH_SIZE
_RETENTION = DEFAULT_PRUNE_RETENTION
_ARCHIVE_RETENTION = timedelta(days=365)
# Warm-up executions for the prepare pins run against the drained
# population so they archive/expire nothing; the EXPLAIN then faces the
# backlog population (a different status) without executing.
_DRAINED_STATUS = "succeeded"
_BACKLOG_STATUS = "failed"
_PREPARE_WARMUPS = 5
#: The columns ``_terminal_rows`` supplies; the rest of a terminal row is
#: defaulted and no pin reads it.
_TERMINAL_JOBS_COLS = (
    "id",
    "actor",
    "queue",
    "payload",
    "status",
    "finished_at",
    "max_attempts",
    "retry_kind",
)


def _terminal_rows(
    status: str, d_from: int, d_to: int, n: int, *, now: datetime
) -> list[tuple[UUID | str | datetime | int, ...]]:
    """*n* terminal ``test_actor`` rows whose ``finished_at`` spreads evenly
    over the *d_from*..*d_to*-days-ago window - inside the default retention
    for the drained steady state, outside it for the eligible backlog."""
    return [
        (
            new_uuid(),
            "test_actor",
            "default",
            '{"v": 1}',
            status,
            now - timedelta(days=d_from + (d_to - d_from) * i // max(n - 1, 1)),
            3,
            "transient",
        )
        for i in range(n)
    ]


def _assert_index_cond_line(plan: str, index: str, *cond_substrings: str) -> None:
    """The plan must carry one Index Cond line containing every
    *cond_substrings* - the property that makes a selection bound
    index-served (the scan terminates at the range boundary or the
    LIMIT) instead of a post-scan Filter over the population. Accepts
    the cond on either a plain Index Scan or a Bitmap Index Scan node
    (the bitmap form rechecks the same cond but still never walks the
    whole population)."""
    assert index in plan, f"expected {index} in plan:\n{plan}"
    cond_lines = [line for line in plan.splitlines() if "Index Cond:" in line]
    assert any(all(sub in line for sub in cond_substrings) for line in cond_lines), (
        f"expected an Index Cond on {index} containing {cond_substrings}; a "
        f"bound that only appears as a Filter is not index-served:\n{plan}"
    )


def _assert_bound_is_not_a_post_scan_filter(plan: str, bound_substring: str) -> None:
    """The selection bound must not also (or instead) appear as a
    post-scan Filter: the Filter form is the measured defect - the scan
    visits every row of the table or partial-index population and
    evaluates the comparison per row. Status/actor equality conds stay
    Filters by design (the partial index proves status membership), so
    only the RANGE bound is asserted here."""
    filter_lines = [line for line in plan.splitlines() if "Filter:" in line]
    assert not any(bound_substring in line for line in filter_lines), (
        f"the selection bound {bound_substring!r} degraded to a post-scan "
        f"Filter - the whole-population walk these pins exist to prevent:\n{plan}"
    )


@pytest.fixture(scope="module")
async def prune_audit_schema(pg_dsn: str) -> Any:
    """Throwaway schema, all migrations applied, bulk-seeded into the two
    states the once-a-day prune/archive/expiry ticks actually see:

    * drained steady state - 40k terminal 'succeeded' finished 1-29 days
      ago (nothing eligible at the 30-day default retention) plus 30k
      jobs_archive rows whose expire_at is a year out;
    * backlog - 30k terminal 'failed' finished 31-90 days ago (all
      eligible at the same retention).

    The two states are split by STATUS so both live in one corpus: the
    prune loop runs one statement per terminal status with the same
    retention, so one EXPLAIN per CTE pins both states with
    production-typical parameters. 5k running + 5k scheduled live rows
    keep the jobs table's stats realistic for every partial index, per
    the bulk-seeding discipline of ``audit_schema`` above: plans are
    only stable at realistic volumes."""
    schema = f"prune_audit_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        # Durable commits, as in ``audit_schema`` above: an async commit's
        # records are not WAL-flushed when the client is acknowledged, and
        # VACUUM cannot set the hint bits that make the COPY-loaded pages
        # all-visible until they are.
        await conn.execute("SET synchronous_commit = on")

        now = datetime.now(UTC)
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=_TERMINAL_JOBS_COLS,
            records=_terminal_rows(_DRAINED_STATUS, 1, 29, 40_000, now=now),
        )
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=_TERMINAL_JOBS_COLS,
            records=_terminal_rows(_BACKLOG_STATUS, 31, 90, 30_000, now=now),
        )
        running = [
            (
                new_uuid(),
                "live.actor",
                "default",
                '{"v": 1}',
                "running",
                now + timedelta(seconds=600 + i),
                3,
                "transient",
            )
            for i in range(5_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "lock_expires_at",
                "max_attempts",
                "retry_kind",
            ],
            records=running,
        )
        scheduled = [
            (
                new_uuid(),
                "live.actor",
                "default",
                '{"v": 1}',
                "scheduled",
                now + timedelta(seconds=3600 + i),
                3,
                "transient",
            )
            for i in range(5_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "scheduled_at",
                "max_attempts",
                "retry_kind",
            ],
            records=scheduled,
        )
        archive_cols = [
            "id",
            "actor",
            "queue",
            "payload",
            "max_attempts",
            "retry_kind",
            "status",
            "priority",
            "scheduled_at",
            "schedule_to_close",
            "finished_at",
            "archived_at",
            "expire_at",
            "metadata",
            "payload_schema_ver",
        ]
        archive = [
            (
                new_uuid(),
                "test_actor",
                "default",
                '{"v": 1}',
                3,
                "transient",
                "succeeded",
                0,
                now,
                now + timedelta(hours=1),
                now - timedelta(days=31),
                now,
                now + timedelta(days=365),
                "{}",
                1,
            )
            for _ in range(30_000)
        ]
        await conn.copy_records_to_table(
            "jobs_archive", schema_name=schema, columns=archive_cols, records=archive
        )
        # jobs gets VACUUM (ANALYZE), matching the audit_schema discipline
        # above: a production jobs table is constantly vacuumed, so the
        # planner's stats and the visibility map are the cost model these
        # pins are evaluated at. Bare ANALYZE updates the stats but leaves
        # the COPY-loaded pages' visibility bits unset, which forces every
        # candidate plan into heap-fetching scans and misprices the
        # archive candidate's index-only shape (the plan choice then flips
        # on nothing but the seed's noise). The sibling tables keep bare
        # ANALYZE: their pins do not depend on the visibility map.
        await vacuum_until_all_visible(conn, schema, "jobs")
        for table in ("jobs_archive", "job_attempts"):
            await conn.execute(f'ANALYZE "{schema}".{table}')
        yield schema
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def _explain_prepared(
    conn: asyncpg.Connection, prepare: str, warmup: str, explain: str
) -> str:
    """PREPARE the statement, EXECUTE it five times (the server's
    generic-plan consideration threshold - the form a long-lived
    connection's server-side prepared statement settles into), then
    EXPLAIN the next execution's plan. The statement type list must
    match what production binds: asyncpg resolves ``$1::job_status`` to
    the enum type, so PREPARE must declare the enum (a text-typed
    param would make the cast a runtime IO coercion, unfoldable at plan
    time, and even custom plans would lose the partial-index predicate
    proof)."""
    await conn.execute(prepare)
    for _ in range(_PREPARE_WARMUPS):
        await conn.execute(warmup)
    rows = await conn.fetch(f"EXPLAIN (BUFFERS) {explain}")
    return "\n".join(r["QUERY PLAN"] for r in rows)


async def test_archive_candidate_drained_steady_state_is_index_bounded(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The once-a-day prune's archive candidate window against the drained
    steady state (nothing eligible, 70k-entry terminal population): the
    STABLE bound must be an Index Cond on jobs_finished_at_idx so the
    scan terminates at the range boundary - the VOLATILE form
    Filter-walked all 70,000 entries (measured: 1,757 buffers, ~11 ms
    per call, per status)."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _ARCHIVE_CANDIDATE_SQL.format(schema=schema),
            _DRAINED_STATUS,
            _RETENTION,
            _BATCH,
        )
        _assert_index_cond_line(
            plan, "jobs_finished_at_idx", "finished_at <", "statement_timestamp"
        )
        _assert_bound_is_not_a_post_scan_filter(plan, "finished_at <")
    finally:
        await conn.close()


async def test_archive_candidate_backlog_is_index_bounded(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The same candidate window against the eligible backlog (30k
    'failed' rows older than retention): the bound must still be an
    Index Cond - in the backlog the VOLATILE form only "works" because
    the oldest entries happen to pass its Filter, and any youngest-first
    population (recent terminal rows ahead of eligible ones in index
    order) pays the Filter over everything ahead of the eligible set."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _ARCHIVE_CANDIDATE_SQL.format(schema=schema),
            _BACKLOG_STATUS,
            _RETENTION,
            _BATCH,
        )
        _assert_index_cond_line(
            plan, "jobs_finished_at_idx", "finished_at <", "statement_timestamp"
        )
        _assert_bound_is_not_a_post_scan_filter(plan, "finished_at <")
    finally:
        await conn.close()


async def test_archive_candidate_actor_is_index_bounded_drained_and_backlog(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The per-actor-retention candidate window has the same selection
    shape plus an actor equality; both states must carry the range as an
    Index Cond (the actor filter rides along as a Filter, like status)."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        for status in (_DRAINED_STATUS, _BACKLOG_STATUS):
            plan = await _explain(
                conn,
                _ARCHIVE_CANDIDATE_ACTOR_SQL.format(schema=schema),
                status,
                _RETENTION,
                _BATCH,
                "test_actor",
            )
            _assert_index_cond_line(
                plan, "jobs_finished_at_idx", "finished_at <", "statement_timestamp"
            )
            _assert_bound_is_not_a_post_scan_filter(plan, "finished_at <")
    finally:
        await conn.close()


async def test_archive_candidate_outbox_hold_is_a_hashed_subplan(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The undelivered-intent hold must not turn each finished root into a
    fresh scan of the outbox backlog.

    The IN predicate gives Postgres one hashed flow-id set per candidate
    statement. This locates the ``SubPlan`` block that actually contains the
    ``wf_outbox`` scan and requires *that* block's invocation to be hashed —
    a whole-plan ``hashed SubPlan`` regex would be satisfied by the held-root
    CTE's own hashed set even after the outbox leg was deleted. Both candidate
    statements and both statuses are covered.
    """
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        for candidate_sql in (_ARCHIVE_CANDIDATE_SQL, _ARCHIVE_CANDIDATE_ACTOR_SQL):
            for status in (_DRAINED_STATUS, _BACKLOG_STATUS):
                args: tuple[object, ...] = (status, _RETENTION, _BATCH)
                if candidate_sql is _ARCHIVE_CANDIDATE_ACTOR_SQL:
                    args += ("test_actor",)
                plan = await _explain(conn, candidate_sql.format(schema=schema), *args)
                subplan_id = _subplan_id_containing(plan, "on wf_outbox wf_ob")
                assert re.search(rf"hashed SubPlan {re.escape(subplan_id)}\b", plan), (
                    "the undelivered-outbox guard became a correlated per-root "
                    f"probe instead of one hashed set (SubPlan {subplan_id}):\n{plan}"
                )
    finally:
        await conn.close()


async def test_archive_candidate_vanilla_rows_skip_root_hold_subplans(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The root-only hold must stay inert on the vanilla prune backlog.

    A NULL step_key makes ``NOT (step_key = '__flow__' AND ...)`` evaluate
    the outbox leg to resolve three-valued logic. The null-safe non-root
    short-circuit must instead leave the hashed subplan never executed.
    """
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    tx = conn.transaction()
    await tx.start()
    try:
        await conn.copy_records_to_table(
            "wf_outbox",
            schema_name=schema,
            columns=["id", "join_job_id", "flow_id", "consumer_step_key"],
            records=[(new_uuid(), new_uuid(), new_uuid(), "consumer") for _ in range(1000)],
        )
        rows = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS) {_ARCHIVE_CANDIDATE_SQL.format(schema=schema)}",
            _BACKLOG_STATUS,
            _RETENTION,
            _BATCH,
        )
        plan = "\n".join(r["QUERY PLAN"] for r in rows)
        for marker in ("on wf_outbox wf_ob", "on jobs wf_ch"):
            scans = [line for line in plan.splitlines() if marker in line]
            assert scans and all("never executed" in line for line in scans), plan
    finally:
        await tx.rollback()
        await conn.close()


async def _assert_hook_hold_uses_partial_index(schema: str, pg_dsn: str) -> None:
    """Pin the run-level terminal hook's hold plan in *schema*.

    The leg must ride one hashed uncorrelated SubPlan over ``jobs wf_hook``,
    served by an ``Index Only Scan`` on one of the two unsettled-terminal-hook
    partial indexes (``jobs_wf_on_terminal_pending_idx`` or
    ``jobs_wf_on_terminal_pending_status_idx`` -- identical partial predicates,
    both covering ``id``, so either is a valid path), and the outer root window
    must stay a ``jobs_wf_root_retention_idx`` index-only scan. A correlated
    rewrite (or a predicate moved onto the outer scan) would turn every
    candidate root into a heap re-read of its own metadata - the exact
    regression this leg exists to avoid.
    """
    conn = await asyncpg.connect(pg_dsn)
    tx = conn.transaction()
    await tx.start()
    try:
        # A handful of unsettled hooked roots (backlog status, past retention),
        # so the leg's subplan really executes as a hashed set.
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, finished_at, max_attempts, retry_kind, "
            "step_key, metadata, idempotency_scope, idempotency_key) "
            "SELECT gen_random_uuid(), 'hook_actor', 'default', '{}', "
            f"'{_BACKLOG_STATUS}', now() - interval '40 days', 3, 'transient', '__flow__', "
            "jsonb_build_object('flow_id', gen_random_uuid()::text, 'workflow', 'w', "
            f"'{WF_ON_TERMINAL_PENDING_KEY}', true), "
            "'workflow-run', gen_random_uuid()::text "
            "FROM generate_series(1, 50)"
        )
        rows = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS) {_ARCHIVE_CANDIDATE_SQL.format(schema=schema)}",
            _BACKLOG_STATUS,
            _RETENTION,
            _BATCH,
        )
        plan = "\n".join(r["QUERY PLAN"] for r in rows)
        subplan_id = _subplan_id_containing(plan, "on jobs wf_hook")
        assert re.search(rf"hashed SubPlan {re.escape(subplan_id)}\b", plan), (
            "the run-level hook's hold became a correlated per-root probe instead "
            f"of one hashed set (SubPlan {subplan_id}):\n{plan}"
        )
        hook_scan = next(line for line in plan.splitlines() if "on jobs wf_hook" in line)
        assert "never executed" not in hook_scan, (
            "the hooked-root fixture no longer exercises execution of the "
            f"hook-hold subplan:\n{plan}"
        )
        assert any(
            f"Index Only Scan using {index} on jobs wf_hook" in plan
            for index in (
                "jobs_wf_on_terminal_pending_idx",
                "jobs_wf_on_terminal_pending_status_idx",
            )
        ), "the hook hold left its partial index:\n" + plan
        assert "Index Only Scan using jobs_wf_root_retention_idx on jobs r" in plan, (
            "the held-root window left its index-only root scan:\n" + plan
        )
        _assert_index_scan_with_cond(plan, "jobs_wf_root_retention_idx", "finished_at")
    finally:
        await tx.rollback()
        await conn.close()


async def test_archive_candidate_root_hook_hold_uses_pending_index(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The run-level terminal hook's hold must ride the unsettled-root partial
    index, never a ``metadata`` predicate on the outer retention scan.

    The leg is an uncorrelated ``IN`` set like the undelivered-intent leg: one
    hashed subplan over ``jobs wf_hook`` per statement, served by an
    ``Index Only Scan`` on either unsettled-terminal-hook partial index (both
    share the identical partial predicate and cover ``id``), and the outer
    root window stays a ``jobs_wf_root_retention_idx`` index-only scan.
    """
    await _assert_hook_hold_uses_partial_index(prune_audit_schema, pg_dsn)


async def test_archive_candidate_root_hook_hold_accepts_status_pending_index_tiebreak(
    pg_dsn: str,
) -> None:
    """With ``jobs_wf_on_terminal_pending_idx`` dropped, the hook hold must
    still ride ``jobs_wf_on_terminal_pending_status_idx`` as an ``Index Only
    Scan``.

    The two unsettled-terminal-hook partial indexes share the exact same
    partial predicate and both cover ``id``, so the pin above accepts either.
    Dropping the (finished_at, id) one in this throwaway schema forces the
    status-index branch deterministically - no reliance on PostgreSQL's
    undocumented cost-tie behaviour - proving the shared pin genuinely accepts
    it. Dropping a live index is safe here: migration ledger checksums hash the
    rendered migration SQL, not live DDL.
    """
    schema = f"hook_tiebreak_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute("SET synchronous_commit = on")

        # A small but non-empty terminal corpus: with an empty ``jobs`` the
        # planner has no stats and collapses the whole statement to Seq Scans
        # (measured), so the index-only shapes these pins assert need real rows
        # and a vacuumed visibility map, exactly as ``prune_audit_schema`` does.
        now = datetime.now(UTC)
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=_TERMINAL_JOBS_COLS,
            records=_terminal_rows(_DRAINED_STATUS, 1, 29, 500, now=now),
        )
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=_TERMINAL_JOBS_COLS,
            records=_terminal_rows(_BACKLOG_STATUS, 31, 90, 500, now=now),
        )
        # Only the (status, finished_at, id) partial index remains, so the pin
        # below can only pass via the status-index branch.
        await conn.execute(f'DROP INDEX "{schema}".jobs_wf_on_terminal_pending_idx')
        # Same visibility-map + ANALYZE discipline as ``prune_audit_schema``:
        # COPY-loaded pages need visibility bits set for ``Index Only Scan``
        # to be priced honestly (and Heap Fetches to stay 0).
        await vacuum_until_all_visible(conn, schema, "jobs")

        plan = await _explain(
            conn,
            _ARCHIVE_CANDIDATE_SQL.format(schema=schema),
            _BACKLOG_STATUS,
            _RETENTION,
            _BATCH,
        )
        assert (
            "Index Only Scan using jobs_wf_on_terminal_pending_status_idx on jobs wf_hook" in plan
        ), (
            "with jobs_wf_on_terminal_pending_idx dropped, the hook hold must "
            f"still ride the status partial index:\n{plan}"
        )

        await _assert_hook_hold_uses_partial_index(schema, pg_dsn)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_archive_candidate_root_child_hold_uses_flow_index(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """One eligible root must probe its own flow, not the active fleet.

    The held-root CTE's child probe is a correlated scalar on a flow-led live
    index (``jobs_wf_active_step_idx``): one bounded seek per candidate root.
    The held set itself rides ``jobs_wf_root_retention_idx``, and its
    exclusion from the outer window is the hashed subplan — the child scan is
    never decorrelated across the live workflow population.
    """
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    tx = conn.transaction()
    await tx.start()
    try:
        root = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, finished_at, max_attempts, retry_kind, step_key, metadata) "
            "VALUES ($1, 'root_actor', 'default', '{}', 'failed', now() - interval '40 days', "
            "3, 'transient', '__flow__', '{}')",
            root,
        )
        other_flow = new_uuid()
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "max_attempts",
                "retry_kind",
                "step_key",
                "metadata",
                "fairness_key",
            ],
            records=[
                (
                    new_uuid(),
                    "live.actor",
                    "default",
                    "{}",
                    "pending",
                    3,
                    "transient",
                    "node",
                    f'{{"flow_id":"{other_flow}"}}',
                    str(other_flow),
                )
                for _ in range(5000)
            ],
        )
        await conn.execute(f'ANALYZE "{schema}".jobs')
        rows = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS) {_ARCHIVE_CANDIDATE_ACTOR_SQL.format(schema=schema)}",
            _BACKLOG_STATUS,
            _RETENTION,
            _BATCH,
            "root_actor",
        )
        plan = "\n".join(r["QUERY PLAN"] for r in rows)
        assert "jobs_wf_root_retention_idx" in plan, (
            "the held-root set no longer rides the root-only retention index:\n" + plan
        )
        # The probe rides the live-step partial index: its population is the
        # run's live workflow rows, so the live-status restriction is the
        # index's own predicate rather than an Index Cond.
        _assert_index_cond_line(plan, "jobs_wf_active_step_idx", "metadata ->> 'flow_id'")
    finally:
        await tx.rollback()
        await conn.close()


async def test_archive_candidate_root_hold_row_work_is_bounded_by_roots(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The root hold's child probe is bounded by candidate ROOTS, not by the
    live workflow population.

    A decorrelated hold would hash every active workflow row into a ``= ANY``
    set; the held-root CTE instead evaluates its correlated scalar once per
    terminal-aged root. With one finished root and thousands of unrelated
    live children, the flow-led probe's ``Actual Loops`` must equal the
    candidate roots (one), not the live population.
    """
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    tx = conn.transaction()
    await tx.start()
    try:
        finished_at = "now() - interval '40 days'"
        seeded_roots = 2
        for _ in range(seeded_roots):
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, status, finished_at, max_attempts, retry_kind, "
                "step_key, metadata, idempotency_scope, idempotency_key) "
                "VALUES (gen_random_uuid(), 'root_actor', 'default', '{}', "
                f"'failed', {finished_at}, 3, 'transient', '__flow__', '{{}}', "
                "'workflow-run', gen_random_uuid()::text)"
            )
        live_children = 20_000
        live_records: list[tuple[object, ...]] = []
        for _ in range(live_children):
            fid = new_uuid()
            live_records.append(
                (
                    new_uuid(),
                    "live.actor",
                    "default",
                    "{}",
                    "pending",
                    3,
                    "transient",
                    "node",
                    f'{{"flow_id":"{fid}"}}',
                    str(fid),
                    0,
                )
            )
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "max_attempts",
                "retry_kind",
                "step_key",
                "metadata",
                "fairness_key",
                "deps_pending",
            ],
            records=live_records,
        )
        await conn.execute(f'ANALYZE "{schema}".jobs')
        rows = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
            f"{_ARCHIVE_CANDIDATE_SQL.format(schema=schema)}",
            _BACKLOG_STATUS,
            _RETENTION,
            _BATCH,
        )
        document: Any = rows[0]["QUERY PLAN"]
        parsed = json.loads(document) if isinstance(document, str) else document
        plan = parsed[0]["Plan"]
        child_probe = [
            node
            for node in _plan_nodes(plan)
            if node.get("Relation Name") == "jobs"
            and node.get("Index Name") == "jobs_wf_active_step_idx"
        ]
        assert child_probe, "the held CTE's child probe left the live-step index"
        child_row_work = sum(
            float(node.get("Actual Rows") or 0) * float(node.get("Actual Loops") or 0)
            for node in child_probe
        )
        child_loops = sum(float(node.get("Actual Loops") or 0) for node in child_probe)
        assert child_loops <= seeded_roots, (
            "the root hold's child probe ran "
            f"{child_loops:.0f} times for {seeded_roots} candidate roots: it is "
            "evaluated per live workflow row, not per candidate root"
        )
        assert child_row_work <= seeded_roots, (
            "the root hold's child probe processed "
            f"{child_row_work:.0f} rows (2 candidate roots, {live_children} live "
            "children of other flows): the leg is decorrelated across the live "
            "workflow population instead of seeking per candidate root"
        )
    finally:
        await tx.rollback()
        await conn.close()


async def test_archive_candidate_estimate_stays_below_jit_threshold(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The root hold must not blow up the candidate window's cost estimate.

    JIT is a defect class with its own oracle for the dispatch statement; the
    prune's candidate window is the other seat where a predicate's estimate
    matters, because a plan priced past ``jit_above_cost`` compiles a
    statement that executes in microseconds. The held-root CTE keeps the
    window near its pre-change estimate (measured ~5k on this corpus against a
    100k threshold) for both the drained and backlog states.
    """
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        threshold = float(await conn.fetchval("SHOW jit_above_cost"))
        for status in (_DRAINED_STATUS, _BACKLOG_STATUS):
            plan = await _explain(
                conn, _ARCHIVE_CANDIDATE_SQL.format(schema=schema), status, _RETENTION, _BATCH
            )
            cost = _total_cost(plan)
            assert cost < threshold * 0.5, (
                f"the {status} candidate window is estimated at {cost:.2f}, not "
                f"safely below jit_above_cost={threshold}: the guard's per-row "
                f"subplan charge is back on the terminal population:\n{plan}"
            )
    finally:
        await conn.close()


async def _sample_ids(conn: asyncpg.Connection, schema: str, status: str) -> list[object]:
    """A batch of ids of *status* rows: the write-statement pins feed the
    production statement real ids (the plan shape is what is pinned; the
    drained corpus holds none eligible by design, and the write
    statement's plan does not depend on eligibility)."""
    rows = await conn.fetch(
        f'SELECT id FROM "{schema}".jobs WHERE status = $1::"{schema}".job_status '
        "ORDER BY finished_at LIMIT $2",
        status,
        _BATCH,
    )
    return [r["id"] for r in rows]


async def test_archive_write_statement_moves_by_bound_ids_drained_and_backlog(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The archive write statement (lock arm, archive INSERT, attempts
    INSERT, DELETE) locks by the candidate ids bound as an array, and
    the lock-time re-check (terminal status and retention age) rides
    that lock in every plan form.

    The correctness-bearing property is the LOCK arm's shape: the
    EvalPlanQual fence lives in that arm's scan quals, so a plan that
    stopped seeking the bound ids there would lock rows the candidate
    window never selected (and lose the fence). It must be pkey-driven
    (id = any, no population walk inside the CTE locked section) and
    must still carry the finished_at age re-check - a job re-terminalized
    between the candidate window and this statement (status terminal
    again, finished_at zero seconds old) drops out at the lock instead
    of being archived before its retention was served.

    The moved/deleted arms' read shape is deliberately not pinned: their
    write set is fenced by `locked` regardless of join shape, and the
    planner legitimately prices a hash join over a Seq Scan when the
    batch is a large fraction of the table (the default batch is 10,000
    of this corpus's 70,000 rows)."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        for status in (_DRAINED_STATUS, _BACKLOG_STATUS):
            ids = await _sample_ids(conn, schema, status)
            assert ids, f"the {status} corpus must hold rows"
            plan = await _explain(
                conn,
                _ARCHIVE_CTE_SQL.format(schema=schema),
                status,
                _ARCHIVE_RETENTION,
                ids,
                _RETENTION,
            )
            locked_section = plan.split("CTE moved", 1)[0]
            assert "= ANY" in locked_section, (
                "the lock arm's jobs access must be driven by the bound "
                f"candidate id array:\n{plan}"
            )
            assert not re.search(r"Seq Scan on jobs\b", locked_section), (
                "the lock arm walked the jobs population - the candidate "
                f"ids did not drive the lock:\n{plan}"
            )
            assert "finished_at <" in locked_section, (
                "the lock-time retention-age re-check left the write "
                "statement - the EvalPlanQual fence against a "
                f"re-terminalized candidate is gone:\n{plan}"
            )
    finally:
        await conn.close()


async def test_archive_candidate_prepared_statement_stays_index_bounded(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """PREPARE x6 with production parameter typing: after five
    same-statement executions (the plancache's generic-plan threshold -
    a pooled connection running the daily prune), the plan the next
    execution uses must still seek jobs_finished_at_idx with the range
    as an Index Cond. Measured unguarded: the prepared statement keeps a
    custom plan whose VOLATILE bound is a Filter over the partial-index
    population, so the defect survives on long-lived connections."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        warm = (
            f"EXECUTE taskq_pin_archive('{_DRAINED_STATUS}', "
            f"interval '{_RETENTION.days} days', {_BATCH})"
        )
        backlog = (
            f"EXECUTE taskq_pin_archive('{_BACKLOG_STATUS}', "
            f"interval '{_RETENTION.days} days', {_BATCH})"
        )
        plan = await _explain_prepared(
            conn,
            f'PREPARE taskq_pin_archive ("{schema}".job_status, interval, int) '
            f"AS {_ARCHIVE_CANDIDATE_SQL.format(schema=schema)}",
            warm,
            backlog,
        )
        _assert_index_cond_line(
            plan, "jobs_finished_at_idx", "finished_at <", "statement_timestamp"
        )
        _assert_bound_is_not_a_post_scan_filter(plan, "finished_at <")
    finally:
        await conn.close()


async def test_archive_write_statement_prepared_form_moves_by_bound_ids(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """PREPARE x6 for the write statement, then EXPLAIN the next
    execution: whichever plan form the plancache picks (its generic form
    cannot prove the partial candidate index either), the LOCK arm must
    still be driven by the bound id array and must still carry the
    lock-time re-check (terminal status and retention age). Measured
    with the age qual present: the prepared form keeps the jobs_pkey
    Bitmap Index Scan under LockRows with both re-checks as its Filter -
    the EvalPlanQual fence a re-terminalized candidate hits. The
    moved/deleted arms' read shape is not pinned (their write set is
    fenced by `locked` regardless; see the custom-form pin above)."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        ids = await _sample_ids(conn, schema, _BACKLOG_STATUS)
        assert ids, "the backlog corpus must hold rows"
        id_literals = ", ".join(f"'{i}'::uuid" for i in ids[:3])
        warm = (
            f"EXECUTE taskq_pin_write('{_BACKLOG_STATUS}', "
            f"interval '{_ARCHIVE_RETENTION.days} days', "
            f"ARRAY[{id_literals}]::uuid[], "
            f"interval '{_RETENTION.days} days')"
        )
        plan = await _explain_prepared(
            conn,
            f'PREPARE taskq_pin_write ("{schema}".job_status, interval, uuid[], '
            f"interval) AS {_ARCHIVE_CTE_SQL.format(schema=schema)}",
            warm,
            warm,
        )
        locked_section = plan.split("CTE moved", 1)[0]
        assert "= ANY" in locked_section, (
            "the prepared lock arm's jobs access must be driven by the "
            f"bound candidate id array:\n{plan}"
        )
        assert not re.search(r"Seq Scan on jobs\b", locked_section), (
            "the prepared lock arm walked the jobs population - the "
            f"candidate ids did not drive the lock:\n{plan}"
        )
        assert "finished_at <" in locked_section, (
            "the lock-time retention-age re-check left the prepared write "
            f"statement - the EvalPlanQual fence is gone in the plan form "
            f"a long-lived connection settles into:\n{plan}"
        )
    finally:
        await conn.close()


async def test_archive_candidate_actor_prepared_statement_bound_stays_stable(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """PREPARE x6 for the per-actor candidate window, pinning what the
    bound must guarantee on every plan form the server can pick for it.

    Measured on this corpus: past the threshold the server can flip a
    prepared statement to a GENERIC plan (the actor equality makes the
    generic seq-scan cost-competitive), and no index can serve that
    generic form at all: ``status = $1`` / ``actor = $4`` as Params
    cannot prove the partial predicates of jobs_finished_at_idx or the
    actor partial indexes, so the generic plan seq-scans jobs whatever
    the bound's volatility. What the bound MUST guarantee here is that
    neither plan form ever regresses to the VOLATILE clock_timestamp()
    bound, which measurably degrades both (the custom form
    Filter-walks the partial-index population; the generic form's
    Filter walks it too). The write stamps never surface in EXPLAIN
    output, so ``clock_timestamp()`` absent from the plan is exactly
    the selection bound's absence."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        warm = (
            f"EXECUTE taskq_pin_actor('{_DRAINED_STATUS}', "
            f"interval '{_RETENTION.days} days', {_BATCH}, 'test_actor')"
        )
        backlog = (
            f"EXECUTE taskq_pin_actor('{_BACKLOG_STATUS}', "
            f"interval '{_RETENTION.days} days', {_BATCH}, 'test_actor')"
        )
        plan = await _explain_prepared(
            conn,
            f'PREPARE taskq_pin_actor ("{schema}".job_status, interval, int, text) '
            f"AS {_ARCHIVE_CANDIDATE_ACTOR_SQL.format(schema=schema)}",
            warm,
            backlog,
        )
        assert "statement_timestamp" in plan, (
            "the prepared actor candidate's selection bound must be STABLE "
            "statement_timestamp() in whichever plan form (custom or generic) "
            f"the server picks:\n{plan}"
        )
        assert "clock_timestamp()" not in plan, (
            "a VOLATILE selection bound regressed into the prepared actor "
            "candidate's plan - it degrades every plan form this statement "
            f"can run:\n{plan}"
        )
    finally:
        await conn.close()


async def test_archive_expiry_cte_drained_steady_state_is_index_bounded(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The archive-expiry sweep against the drained steady state (30k
    rows, nothing expired yet): the bound must be an Index Cond on
    jobs_archive_expire_at_idx - the VOLATILE form Filter-walked all
    30,000 entries (measured: 2,039 buffers, ~6.7 ms per call)."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _EXPIRY_CTE_SQL.format(schema=schema), _BATCH)
        _assert_index_cond_line(
            plan, "jobs_archive_expire_at_idx", "expire_at <", "statement_timestamp"
        )
        _assert_bound_is_not_a_post_scan_filter(plan, "expire_at <")
    finally:
        await conn.close()


async def test_archive_expiry_cte_backlog_is_index_bounded(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """The expiry sweep with a real eligible backlog: 5k of 35k rows
    expired, stats refreshed in-transaction, so the pin faces the
    selectivity the production statement plans against. The mutation
    runs inside a transaction the test rolls back, so the shared corpus
    stays pristine regardless of test order. Measured unguarded with fresh
    backlog stats: the VOLATILE bound seq-scans the whole archive table
    under a Filter; the STABLE bound is a Bitmap Index Scan whose Index
    Cond carries the range (the bitmap pays only a top-N sort of the
    LIMIT-ed batch, never of the backlog)."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("BEGIN")
        try:
            await conn.execute(
                f'UPDATE "{schema}".jobs_archive '
                "SET expire_at = clock_timestamp() - interval '1 hour' "
                f'WHERE id IN (SELECT id FROM "{schema}".jobs_archive LIMIT 5000)'
            )
            await conn.execute(f'ANALYZE "{schema}".jobs_archive')
            plan = await _explain(conn, _EXPIRY_CTE_SQL.format(schema=schema), _BATCH)
            _assert_index_cond_line(
                plan, "jobs_archive_expire_at_idx", "expire_at <", "statement_timestamp"
            )
            _assert_bound_is_not_a_post_scan_filter(plan, "expire_at <")
        finally:
            await conn.execute("ROLLBACK")
    finally:
        await conn.close()


async def test_archive_expiry_cte_prepared_statement_stays_index_bounded(
    prune_audit_schema: Any, pg_dsn: str
) -> None:
    """PREPARE x6 for the expiry CTE - the statement whose prepared form
    measurably degrades WORSE than its ad-hoc form: with the VOLATILE
    bound the server flips to a generic plan that walks the whole
    jobs_archive_expire_at_idx population under a Filter on a
    long-lived connection; the STABLE bound keeps the Index Cond in
    both plan forms."""
    schema = prune_audit_schema
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_prepared(
            conn,
            f"PREPARE taskq_pin_expiry (int) AS {_EXPIRY_CTE_SQL.format(schema=schema)}",
            f"EXECUTE taskq_pin_expiry({_BATCH})",
            f"EXECUTE taskq_pin_expiry({_BATCH})",
        )
        _assert_index_cond_line(
            plan, "jobs_archive_expire_at_idx", "expire_at <", "statement_timestamp"
        )
        _assert_bound_is_not_a_post_scan_filter(plan, "expire_at <")
    finally:
        await conn.close()


async def test_archive_orphan_attempts_keyset_is_index_bounded_on_plain_no_fk(
    pg_dsn: str,
) -> None:
    """The orphan-attempt keyset slice and its key-bound delete are index-backed
    on the plain no-FK shape (PK ``(job_id, attempt)``), never a full-table
    Seq Scan + Sort per slice."""
    schema = f"idx_orphan_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".job_attempts_archive '
            "DROP CONSTRAINT job_attempts_archive_job_id_fkey"
        )
        now = datetime.now(UTC)
        parent_ids = [new_uuid() for _ in range(2500)]
        await conn.copy_records_to_table(
            "jobs_archive",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "max_attempts",
                "retry_kind",
                "status",
                "priority",
                "scheduled_at",
                "schedule_to_close",
                "finished_at",
                "archived_at",
                "expire_at",
                "metadata",
                "payload_schema_ver",
            ],
            records=[
                (
                    jid,
                    "test_actor",
                    "default",
                    '{"v": 1}',
                    3,
                    "transient",
                    "succeeded",
                    0,
                    now,
                    now + timedelta(hours=1),
                    now - timedelta(days=31),
                    now,
                    now + timedelta(days=365),
                    "{}",
                    1,
                )
                for jid in parent_ids
            ],
        )
        attempt_rows = [
            (jid, 1, now - timedelta(minutes=5), now - timedelta(minutes=4)) for jid in parent_ids
        ] + [
            (new_uuid(), 1, now - timedelta(minutes=5), now - timedelta(minutes=4))
            for _ in range(2500)
        ]
        await conn.copy_records_to_table(
            "job_attempts_archive",
            schema_name=schema,
            columns=["job_id", "attempt", "started_at", "finished_at"],
            records=attempt_rows,
        )
        await conn.execute(f'ANALYZE "{schema}".jobs_archive')
        await conn.execute(f'ANALYZE "{schema}".job_attempts_archive')

        slice_sql = _orphan_attempts_slice_sql(schema, triple_key=False)
        plan = await _explain(conn, slice_sql, UUID(int=0), -32768, 1000)
        assert "job_attempts_archive_pkey" in plan, plan
        assert "Index Scan" in plan or "Index Only Scan" in plan, plan
        assert "Seq Scan on job_attempts_archive" not in plan, plan
        assert not re.search(r"Sort\s+\(cost", plan), plan

        delete_sql = _orphan_attempts_delete_sql(schema, triple_key=False)
        delete_plan = await _explain(conn, delete_sql, [parent_ids[0]], [1])
        assert "job_attempts_archive_pkey" in delete_plan, delete_plan
        assert "Seq Scan on job_attempts_archive" not in delete_plan, delete_plan
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_archive_expiry_no_fk_batch_statements_are_index_bounded(
    pg_dsn: str,
) -> None:
    """The no-FK expiry batch's three statements stay index-bounded on the
    plain no-FK shape: the candidate window rides ``jobs_archive_expire_at_idx``
    (the same STABLE-bound contract the cascade CTE's pins carry), the attempt
    drain's doomed window rides ``job_attempts_archive_pkey`` in key order
    under its LIMIT, and the guarded parent delete probes ``jobs_archive_pkey``
    - never a full-table Seq Scan + Sort per batch."""
    schema = f"idx_expiry_nofk_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".job_attempts_archive '
            "DROP CONSTRAINT job_attempts_archive_job_id_fkey"
        )
        now = datetime.now(UTC)
        parent_ids = [new_uuid() for _ in range(2500)]
        await conn.copy_records_to_table(
            "jobs_archive",
            schema_name=schema,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "max_attempts",
                "retry_kind",
                "status",
                "priority",
                "scheduled_at",
                "schedule_to_close",
                "finished_at",
                "archived_at",
                "expire_at",
                "metadata",
                "payload_schema_ver",
            ],
            records=[
                (
                    jid,
                    "test_actor",
                    "default",
                    '{"v": 1}',
                    3,
                    "transient",
                    "succeeded",
                    0,
                    now,
                    now + timedelta(hours=1),
                    now - timedelta(days=31),
                    now,
                    now - timedelta(hours=1),  # every seeded parent is expired
                    "{}",
                    1,
                )
                for jid in parent_ids
            ],
        )
        attempt_rows = [
            (jid, attempt, now - timedelta(minutes=5), now - timedelta(minutes=4))
            for jid in parent_ids
            for attempt in (1, 2, 3)
        ]
        await conn.copy_records_to_table(
            "job_attempts_archive",
            schema_name=schema,
            columns=["job_id", "attempt", "started_at", "finished_at"],
            records=attempt_rows,
        )
        await conn.execute(f'ANALYZE "{schema}".jobs_archive')
        await conn.execute(f'ANALYZE "{schema}".job_attempts_archive')

        window_sql = _compose_expiry_window_ids_sql(schema, None)
        window_plan = await _explain(conn, window_sql, 1000)
        _assert_index_cond_line(
            window_plan, "jobs_archive_expire_at_idx", "expire_at <", "statement_timestamp"
        )
        _assert_bound_is_not_a_post_scan_filter(window_plan, "expire_at <")

        drain_sql = _compose_expiry_attempt_drain_sql(schema, triple_key=False)
        drain_plan = await _explain(conn, drain_sql, parent_ids[:100], 1000)
        # The doomed window is the bound: an unnest walk over the windowed
        # parents, one equality seek per parent down the leading unique key
        # in index order, each capped by the per-parent LIMIT, the whole
        # capped by the outer LIMIT - never a population scan or a sort. The
        # DELETE's own join shape below the CTE is the planner's choice (a
        # hash join over a Seq Scan is legitimately priced when the batch is
        # a large fraction of a small table); it is not a bound - the write
        # set is exactly the doomed CTE's rows whatever the join shape, the
        # same trade-off _ARCHIVE_CTE_SQL's deleted arm documents.
        window_subtree = drain_plan.split("CTE Scan on doomed", 1)[0]
        assert "Function Scan on unnest" in window_subtree, drain_plan
        assert re.search(
            r"Index (Only )?Scan using job_attempts_archive_pkey on job_attempts_archive a",
            window_subtree,
        ), drain_plan
        assert "Seq Scan on job_attempts_archive a" not in window_subtree, drain_plan
        assert "Bitmap" not in window_subtree, drain_plan
        assert not re.search(r"Sort\s+\(cost", window_subtree), (
            "the per-parent seek must emit index order under its LIMIT, not "
            f"sort a matched population per batch:\n{drain_plan}"
        )

        delete_sql = _compose_expiry_no_fk_delete_sql(schema, None)
        delete_plan = await _explain(conn, delete_sql, parent_ids[:100])
        assert "jobs_archive_pkey" in delete_plan, delete_plan
        assert "Seq Scan on jobs_archive" not in delete_plan, delete_plan
        assert "job_attempts_archive_pkey" in delete_plan, (
            "the attempt-free guard must probe attempts by job_id, not scan "
            f"the attempts table per candidate:\n{delete_plan}"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


def test_prune_archive_two_clock_split_is_pinned() -> None:
    """Drift-guard for the documented two-clock split in the
    prune/archive statements: the row-SELECTION bounds must be STABLE
    statement_timestamp() (index-servable - the plan pins above catch a
    regression there), and the WRITE stamps (archived_at / expire_at)
    must stay VOLATILE clock_timestamp() (co-monotonic with the other
    clock-domain writes in the same statement - see _sweeps.py's module
    docstring). A stamp regression is invisible to every plan and
    behavior pin at microsecond granularity, so the split is pinned at
    its source here."""
    for candidate_sql in (_ARCHIVE_CANDIDATE_SQL, _ARCHIVE_CANDIDATE_ACTOR_SQL):
        assert "finished_at < statement_timestamp() - $2::interval" in candidate_sql, (
            "the archive candidate SELECTION bound must be STABLE "
            "statement_timestamp() so jobs_finished_at_idx serves it as an "
            "Index Cond"
        )
        assert "finished_at < clock_timestamp()" not in candidate_sql, (
            "a VOLATILE selection bound degrades to a post-scan Filter over "
            "the partial-index population"
        )
    assert "clock_timestamp(), clock_timestamp() + $2" in _ARCHIVE_CTE_SQL, (
        "the archived_at/expire_at WRITE stamps must stay clock_timestamp() "
        "(co-monotonic with the same statement's other clock-domain writes)"
    )
    assert "expire_at < statement_timestamp()" in _EXPIRY_CTE_SQL, (
        "the expiry SELECTION bound must be STABLE statement_timestamp() so "
        "jobs_archive_expire_at_idx serves it as an Index Cond"
    )
    assert "expire_at < clock_timestamp()" not in _EXPIRY_CTE_SQL, (
        "a VOLATILE selection bound degrades to a post-scan Filter over the "
        "whole archive population"
    )


def test_archive_candidate_window_carries_no_row_lock() -> None:
    """The candidate window stays lock-free, pinned at its source: a
    lock-bearing arm priced into THIS statement (a FOR UPDATE on the
    window, or a lock-by-id CTE joined beside it) pushes the statement's
    custom-plan cost estimate past the generic plan's - the lock prices
    heap fetches - and past five same-statement executions the plancache
    flips to the generic form, which cannot prove
    jobs_finished_at_idx's partial predicate for bound parameters, so
    the candidate scan degrades into a bitmap-plus-sort population walk
    (measured on the 70k-terminal-row corpus; see
    _ARCHIVE_CANDIDATE_SQL's comment). The race fence is the write
    statement's `locked` arm instead, which locks the small batch by
    primary key. The plan pins above catch the executed shape with a
    live server; this contract pin catches the constant's shape on
    arrival, no PG needed."""
    for name, candidate_sql in (
        ("_ARCHIVE_CANDIDATE_SQL", _ARCHIVE_CANDIDATE_SQL),
        ("_ARCHIVE_CANDIDATE_ACTOR_SQL", _ARCHIVE_CANDIDATE_ACTOR_SQL),
    ):
        assert "FOR UPDATE" not in candidate_sql, (
            f"{name} grew a row lock: the lock-bearing arm flips the "
            "plancache to the generic plan past five same-statement "
            "executions and the candidate scan degrades into a population "
            "walk; the race fence belongs on the write statement's `locked` "
            "arm, which locks the batch by primary key"
        )


# ── 4. move-queue backlog drain plan pin ─────────────────────────────


_MQ_ACTOR = "mq_drain.actor"
_MQ_OLD_QUEUE = "mq_drain_old"
_MQ_NEW_QUEUE = "mq_drain_new"
_MQ_BATCH_SIZE = 100
# Large enough that an O(n) Filter walk over the moved population is
# visible in the plan's row-count estimate, small enough to seed quickly.
_MQ_ALREADY_MOVED = 150_000


@pytest.fixture(scope="module")
async def move_drain_schema(pg_dsn: str) -> Any:
    """A backlog shaped like a move-queue drain three quarters of the way
    through a big actor backlog: most of the actor's pending/scheduled
    rows already carry the NEW queue label (a prior batch moved them), a
    smaller remainder still carries the OLD queue label (what this batch
    must find), plus unrelated neighbor rows on both queues for other
    actors sharing the source queue."""
    schema = f"idx_audit_mq_drain_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute("SET synchronous_commit = on")

        # The actor's own already-moved backlog: same status filter and
        # same actor as the drain target, but sitting on the new queue,
        # exactly the population a queue-blind actor index walks past.
        moved = [
            (new_uuid(), _MQ_ACTOR, _MQ_NEW_QUEUE, '{"v": 1}', "pending", 3, "transient")
            for _ in range(_MQ_ALREADY_MOVED)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=["id", "actor", "queue", "payload", "status", "max_attempts", "retry_kind"],
            records=moved,
        )
        # The remainder still on the source queue: what a correct batch
        # must find, cheaply, regardless of how large the moved
        # population above is.
        remaining = [
            (new_uuid(), _MQ_ACTOR, _MQ_OLD_QUEUE, '{"v": 1}', "pending", 3, "transient")
            for _ in range(500)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=["id", "actor", "queue", "payload", "status", "max_attempts", "retry_kind"],
            records=remaining,
        )
        # Neighbor actors sharing both queues: must not make the
        # queue-only index look attractive either, and must not be
        # touched by the actor-scoped drain.
        neighbors = [
            (
                new_uuid(),
                f"mq_drain.neighbor{i % 50}",
                _MQ_OLD_QUEUE if i % 2 == 0 else _MQ_NEW_QUEUE,
                '{"v": 1}',
                "pending",
                3,
                "transient",
            )
            for i in range(20_000)
        ]
        await conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            columns=["id", "actor", "queue", "payload", "status", "max_attempts", "retry_kind"],
            records=neighbors,
        )

        await vacuum_until_all_visible(conn, schema, "jobs")
        return schema
    finally:
        await conn.close()


async def test_move_queue_drain_batch_bounds_cost_on_actor_and_queue_together(
    move_drain_schema: str, pg_dsn: str
) -> None:
    """``move_actor_queue`` rewrites an actor's pending/scheduled backlog
    onto the target queue in bounded committed batches, each selecting the
    next ``batch_size`` rows still carrying the source queue. Every batch
    must cost the same regardless of how many of the actor's rows earlier
    batches already moved onto the target queue, so the plan has to fix
    both ``actor`` and ``queue`` in an Index Cond rather than leaving one
    of them as a post-scan Filter.

    With only single-column partial indexes (actor, id) and (queue, id),
    whichever one the planner picks leaves the other predicate as a Filter
    that walks the already-moved population, so each batch pays for every
    row moved earlier and total drain time grows quadratically in the
    backlog size. On a large backlog that turns a routine operator action
    into a per-batch statement timeout.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _MOVE_BACKLOG_BATCH_SQL.format(schema=move_drain_schema),
            _MQ_ACTOR,
            _MQ_OLD_QUEUE,
            _MQ_NEW_QUEUE,
            _MQ_BATCH_SIZE,
        )

        index_cond_lines = [line for line in plan.splitlines() if "Index Cond:" in line]
        combined = [line for line in index_cond_lines if "actor" in line and "queue" in line]
        assert combined, (
            "expected an Index Cond that fixes BOTH actor and queue for the "
            "drain batch's matching-rows scan (e.g. a composite index on "
            "(actor, queue, id) or (queue, actor, id) under the pending/"
            "scheduled predicate) so a batch's cost is independent of how "
            "much of the actor's backlog already moved to the target "
            f"queue; got Index Cond lines: {index_cond_lines!r}\nplan:\n{plan}"
        )

        # The Rows Removed by Filter on the matching-rows scan should be
        # small (bounded roughly by the batch/neighbor shape), never on
        # the order of the already-moved population. That gap is exactly
        # the quadratic-drain mechanism.
        filter_removed_lines = [
            line for line in plan.splitlines() if "Rows Removed by Filter" in line
        ]
        for line in filter_removed_lines:
            digits = "".join(ch for ch in line if ch.isdigit())
            removed = int(digits) if digits else 0
            assert removed < _MQ_ALREADY_MOVED // 10, (
                "the matching-rows scan filtered out a large share of the "
                "already-moved backlog instead of having it excluded by an "
                f"Index Cond, which is the quadratic-drain mechanism: {line!r}\n"
                f"plan:\n{plan}"
            )
    finally:
        await conn.close()


# ── 5. job_events retention sweep plan + cost pins ────────────────────
#
# The event-retention sweep ticks on the leader forever, and its ordinary
# arm must never pay for the crash-reclaim outbox slice it deliberately
# exempts. That slice is immortal at ordinary retention age (it drains
# only at RECLAIM_OUTBOX_RETENTION_MULTIPLIER x retention), so in a fleet
# whose reclaim consumer lags it accumulates without bound. If the age
# bound or the carve-out is not index-served, every tick re-walks that
# accumulating population: the drained steady-state tick - the one that
# runs every cycle and deletes nothing - grows more expensive the longer
# the deployment lives, until it trips its statement timeout and event
# retention stops working silently.

_EV_RETENTION = timedelta(days=30)
_EV_BATCH = 100
# Ordinary (deletable-kind) events, all newer than the retention age: the
# drained steady-state shape every sibling plan pin seeds to.
_EV_LIVE_ORDINARY = 40_000
# Events spread over many jobs, as a fleet's are.
_EV_JOBS = 2_000


def _event_ttl_sql(schema: str) -> str:
    return _SWEEP_EVENT_TTL_SQL.format(
        schema=schema, outbox_multiplier=RECLAIM_OUTBOX_RETENTION_MULTIPLIER
    )


async def _make_event_schema(conn: asyncpg.Connection, schema: str, *, outbox_rows: int) -> None:
    """Migrated schema holding a realistic event corpus: a live
    ordinary-event population inside the retention window, and
    *outbox_rows* unconsumed crash-reclaim outbox events far older than
    ordinary retention but still inside the outbox age cap - i.e. rows
    the sweep must never delete and must never pay to look at.

    Events are spread across many jobs, as a real fleet's are: piling a
    whole corpus onto one job_id makes the per-job index the cheapest
    path to everything and the plan stops resembling production."""
    await _drop_schema(conn, schema)
    await migrate_mod.apply_pending(conn, schema=schema)
    # Durable commits, as in ``audit_schema`` above: an async commit's
    # records are not WAL-flushed when the client is acknowledged, and
    # VACUUM cannot set the hint bits that make the COPY-loaded pages
    # all-visible until they are.
    await conn.execute("SET synchronous_commit = on")

    job_ids = [new_uuid() for _ in range(_EV_JOBS)]
    await conn.copy_records_to_table(
        "jobs",
        schema_name=schema,
        columns=["id", "actor", "queue", "payload", "status", "max_attempts", "retry_kind"],
        records=[
            (job_id, "ev.actor", "default", '{"v": 1}', "running", 3, "transient")
            for job_id in job_ids
        ],
    )

    now = datetime.now(UTC)
    await conn.copy_records_to_table(
        "job_events",
        schema_name=schema,
        columns=["job_id", "occurred_at", "kind", "detail"],
        records=[
            (job_ids[i % _EV_JOBS], now - timedelta(minutes=5), "progress", "{}")
            for i in range(_EV_LIVE_ORDINARY)
        ],
    )
    if outbox_rows:
        await conn.copy_records_to_table(
            "job_events",
            schema_name=schema,
            columns=["job_id", "occurred_at", "kind", "detail"],
            records=[
                (
                    job_ids[i % _EV_JOBS],
                    # Older than ordinary retention, far inside the outbox
                    # cap - exempt at this age, so the sweep deletes none.
                    now - _EV_RETENTION * 2,
                    "state_change",
                    '{"reason": "lock_expired"}',
                )
                for i in range(outbox_rows)
            ],
        )
    await vacuum_until_all_visible(conn, schema, "job_events")


@pytest.fixture(scope="module")
async def event_ttl_schema(pg_dsn: str) -> Any:
    schema = f"idx_audit_ev_ttl_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _make_event_schema(conn, schema, outbox_rows=60_000)
        yield schema
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_event_retention_window_is_index_bounded(event_ttl_schema: str, pg_dsn: str) -> None:
    """The retention sweep's ordinary-events window must seek
    ``job_events_occurred_at_idx`` with the age bound as an Index Cond.

    A bound that survives only as a post-scan Filter makes every tick
    walk the whole event table - including the exempt crash-reclaim
    outbox slice, which is immortal at this age and grows for the life of
    the deployment. The tick then gets slower forever and eventually
    times out, at which point event retention stops draining and the
    table grows without bound, with nothing but the sweep's timeout
    counter to say so."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _event_ttl_sql(event_ttl_schema), _EV_RETENTION, _EV_BATCH)
        _assert_index_cond(
            plan,
            "job_events_occurred_at_idx",
            "occurred_at <",
        )
    finally:
        await conn.close()


async def test_event_retention_outbox_arm_is_index_bounded(
    event_ttl_schema: str, pg_dsn: str
) -> None:
    """The outbox age-cap arm's own age bound must be an Index Cond, not a
    post-scan Filter.

    Confining the arm to the outbox partial index is not enough: that
    index is keyed on ``id`` alone, so an age bound left as a Filter makes
    the arm walk every unconsumed outbox row on every tick and discard
    them all. That population is exempt from ordinary retention by
    design, and in a fleet whose ``watch_reclaims`` consumer lags or is
    absent it grows for the life of the deployment - so the tick that is
    supposed to bound the outbox is itself unbounded in the outbox's
    size, which is the whole-population-walk class this audit family
    exists to prevent."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(conn, _event_ttl_sql(event_ttl_schema), _EV_RETENTION, _EV_BATCH)
        # The outbox arm's bound is retention x the multiplier; the server
        # folds that to a single interval literal, so the arm's Index Cond
        # is distinguished from the ordinary arm's by the folded value.
        outbox_bound = _EV_RETENTION * RECLAIM_OUTBOX_RETENTION_MULTIPLIER
        outbox_cond = [
            line
            for line in plan.splitlines()
            if "Index Cond:" in line
            and "occurred_at <" in line
            and f"{outbox_bound.days} days" in line
        ]
        assert outbox_cond, (
            "the outbox age-cap arm's occurred_at bound must appear as an Index "
            "Cond so the scan stops at the age boundary; as a Filter it walks "
            f"the entire unconsumed outbox population every tick:\n{plan}"
        )
    finally:
        await conn.close()


async def test_event_retention_drained_tick_cost_is_flat_in_exempt_population(
    pg_dsn: str,
) -> None:
    """A drained steady-state tick - nothing eligible, nothing deleted -
    must cost the same whether the fleet holds a handful of unconsumed
    crash-reclaim outbox events or tens of thousands of them.

    This is the operator-visible property: the leader's event-retention
    tick runs forever, and the outbox slice it exempts accumulates
    whenever a fleet's reclaim consumer lags or is absent. If the tick's
    cost tracks that population, a long-lived deployment's maintenance
    loop degrades on its own, with no change in job throughput to explain
    it, until the statement timeout fires and retention silently stops.
    Cost is measured as buffers actually touched by the executed
    statement, which is what turns into I/O on a table too large to
    cache."""
    small_schema = f"idx_audit_ev_flat_s_{new_base62()}".lower()
    large_schema = f"idx_audit_ev_flat_l_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _make_event_schema(conn, small_schema, outbox_rows=200)
        await _make_event_schema(conn, large_schema, outbox_rows=60_000)

        async def _buffers(schema: str) -> int:
            # ANALYZE so the measured cost is what the tick really pays,
            # not an estimate; the sweep deletes nothing here, so the
            # measurement is repeatable and leaves no state behind.
            rows = await conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS) {_event_ttl_sql(schema)}",
                _EV_RETENTION,
                _EV_BATCH,
            )
            plan = "\n".join(r["QUERY PLAN"] for r in rows)
            total = 0
            for line in plan.splitlines():
                if "shared hit=" in line or "shared read=" in line:
                    for token in line.replace("shared", "").split():
                        if token.startswith(("hit=", "read=")):
                            total += int(token.split("=")[1])
            assert total > 0, f"no buffer accounting in plan:\n{plan}"
            return total

        small_cost = await _buffers(small_schema)
        large_cost = await _buffers(large_schema)

        # A 300x larger exempt population must not move the tick's cost
        # materially. The allowance covers planner/visibility noise, not
        # a scan whose length tracks the population.
        assert large_cost <= small_cost * 3 + 50, (
            "the drained event-retention tick's cost grows with the exempt "
            f"crash-reclaim outbox population: {small_cost} buffers at 200 "
            f"outbox rows vs {large_cost} buffers at 60,000 - the tick is "
            "walking the rows it is required to skip, so maintenance cost "
            "degrades over the life of the deployment"
        )
    finally:
        await _drop_schema(conn, small_schema)
        await _drop_schema(conn, large_schema)
        await conn.close()


# ── 6. keyed-row fleet reclaim plan pins ──────────────────────────────
#
# The keyed-row sweeps tick on the leader against tables whose population
# is the fleet's live tenant/key cardinality - the one maintenance target
# that grows with customers rather than with backlog. Almost every row is
# fresh (in use), so the every-tick shape is the drained one: nothing
# eligible, nothing deleted. That tick must cost a seek to the age
# boundary, not a walk of every keyed row; a bound left as a post-scan
# Filter means onboarding tenants silently makes the maintenance loop
# slower until it trips its statement timeout and keyed rows stop being
# reclaimed at all.

_KEYED_HORIZON = timedelta(hours=1)
_KEYED_BATCH = 100
# Fresh keyed rows for distinct keys - the steady state a multi-tenant
# fleet sits in, at a volume where the planner's index choice is the one
# a deployment would get rather than a small table's seq-scan default.
_KEYED_LIVE_ROWS = 30_000


@pytest.fixture(scope="module")
async def keyed_reclaim_schema(pg_dsn: str) -> Any:
    schema = f"idx_audit_keyed_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        now = datetime.now(UTC)
        await conn.copy_records_to_table(
            "rate_limit_buckets",
            schema_name=schema,
            columns=["bucket_name", "kind", "state", "keyed", "last_used_at"],
            records=[
                (f"tenant.{i}", "token_bucket", "{}", True, now - timedelta(seconds=i % 60))
                for i in range(_KEYED_LIVE_ROWS)
            ],
        )
        await conn.copy_records_to_table(
            "reservation_slots",
            schema_name=schema,
            columns=["bucket_name", "slot_index", "keyed", "last_used_at"],
            records=[
                (f"tenant.{i}", 0, True, now - timedelta(seconds=i % 60))
                for i in range(_KEYED_LIVE_ROWS)
            ],
        )
        for table in ("rate_limit_buckets", "reservation_slots"):
            await conn.execute(f'ANALYZE "{schema}".{table}')
        yield schema
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_keyed_bucket_reclaim_window_is_index_bounded(
    keyed_reclaim_schema: str, pg_dsn: str
) -> None:
    """The idle keyed rate-limit-bucket sweep's candidate window must seek
    ``rate_limit_buckets_keyed_last_used_idx`` with the idle horizon as an
    Index Cond.

    Keyed buckets are created per rate-limit key, so their count is the
    fleet's live key cardinality. A horizon that survives only as a Filter
    makes every leader tick re-read every in-use bucket to find the
    handful that went idle - cost that grows with tenant count and shows
    up as a maintenance loop that gets slower as the product succeeds."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _SWEEP_IDLE_KEYED_BUCKETS_SQL.format(schema=keyed_reclaim_schema),
            _KEYED_HORIZON,
            _KEYED_BATCH,
        )
        _assert_index_cond(
            plan,
            "rate_limit_buckets_keyed_last_used_idx",
            "last_used_at <",
        )
    finally:
        await conn.close()


async def test_keyed_slot_reclaim_window_is_index_bounded(
    keyed_reclaim_schema: str, pg_dsn: str
) -> None:
    """The idle keyed reservation-slot sweep's candidate window must seek
    ``reservation_slots_keyed_last_used_idx`` with the idle horizon as an
    Index Cond - the same property as its bucket sibling, over a table
    that carries one row per slot per key and so grows faster still."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain(
            conn,
            _SWEEP_IDLE_KEYED_SLOTS_SQL.format(schema=keyed_reclaim_schema),
            _KEYED_HORIZON,
            _KEYED_BATCH,
        )
        _assert_index_cond(
            plan,
            "reservation_slots_keyed_last_used_idx",
            "last_used_at <",
        )
    finally:
        await conn.close()


@pytest.fixture(scope="module")
async def dispatch_fence_plan_schema(pg_dsn: str) -> Any:
    """A vanilla-only dispatch corpus: one actor/queue with a due backlog and
    a capability-flagged worker, so the dispatch statement claims real rows
    and the fence is evaluated per candidate."""
    schema = f"dispatch_fence_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    worker_id = new_uuid()
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            "dispatch_vanilla",
            "dispatch-vanilla-q",
        )
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata) '
            "VALUES ($1, 'dispatch-plan', 1, $2::text[], $3::jsonb)",
            worker_id,
            ["dispatch-vanilla-q"],
            json.dumps({"workflow_execution": True}),
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, priority, scheduled_at, "
            "max_attempts, retry_kind) "
            "SELECT gen_random_uuid(), $1, $2, '{}'::jsonb, 'pending', 0::smallint, "
            "clock_timestamp() - interval '1 minute', 3, 'transient' "
            "FROM generate_series(1, $3)",
            "dispatch_vanilla",
            "dispatch-vanilla-q",
            30_000,
        )
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        yield {"schema": schema, "worker_id": worker_id}
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def test_dispatch_fence_root_subplan_is_never_executed_for_vanilla_rows(
    dispatch_fence_plan_schema: Any, pg_dsn: str
) -> None:
    """The dispatch fence's root-existence leg stays inert on vanilla rows.

    ``_WF_DISPATCH_FENCE_TEMPLATE``'s header states the vanilla cost class (a
    vanilla row's plan cost is the ``step_key`` short-circuit probe). The
    prune window has that property pinned; the dispatch statement, which
    rides every round, must hold it too: with a vanilla-only backlog the root
    subplans are never entered, so the fence's extra leg costs nothing on the
    overwhelming majority of rows.
    """
    schema = str(dispatch_fence_plan_schema["schema"])
    worker_id = dispatch_fence_plan_schema["worker_id"]
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
            f"{DISPATCH_STRICT_FIFO_SQL.format(schema=schema)}",
            ["dispatch-vanilla-q"],
            50,
            worker_id,
            timedelta(seconds=30),
            2,
        )
        document: Any = rows[0]["QUERY PLAN"]
        parsed = json.loads(document) if isinstance(document, str) else document
        plan = parsed[0]["Plan"]
        assert float(plan.get("Actual Rows") or 0) > 0, (
            "the dispatch round claimed nothing, so the fence was never "
            "evaluated on a candidate and this pin would pass vacuously"
        )
        executed = [
            node
            for node in _plan_nodes(plan)
            if node.get("Subplan Name")
            and node.get("Relation Name") == "jobs"
            and float(node.get("Actual Loops") or 0) > 0
        ]
        assert not executed, (
            "the root-existence leg was entered for a vanilla-only backlog — "
            "the fence's vanilla short-circuit (step_key IS NULL) no longer "
            f"keeps the subplan out of the per-row filter: {executed!r}"
        )
    finally:
        await conn.close()


# ── The 01.00.44 PK-redundant drops: the seeks stay index seeks ──────────
#
# 01.00.44_10 / _11 drop four indexes whose key is a strict prefix of a
# primary key. The safety claim is not "the index was unused" (nothing ever
# referenced them by name) but "the PK serves the same seeks", so each
# dropped index's production read is EXPLAINed on a seeded table here: an
# index scan on the primary key, never a sequential scan and never a
# post-scan filter that would walk the table per request.


@pytest.fixture(scope="module")
async def pk_redundant_schema(pg_dsn: str) -> Any:
    """A migrated schema whose four formerly-indexed tables carry enough rows
    that the planner would pick a sequential scan if the drop had left a read
    unserved. ANALYZE runs so both candidate plans are priced on real
    statistics."""
    schema = f"pk_subset_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)

        # reservation_slots: 200 buckets x 50 slots, every bucket's last slot
        # free. The acquire's free-slot seek fixes the bucket and orders by
        # slot_index.
        await conn.execute(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            "lease_expires_at, last_used_at) "
            "SELECT 'bucket_' || b, g, gen_random_uuid(), gen_random_uuid(), "
            "clock_timestamp() - interval '5 seconds', "
            "clock_timestamp() + interval '1 hour', clock_timestamp() "
            "FROM generate_series(0, 199) b, generate_series(0, 48) g"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index) '
            "SELECT 'bucket_' || b, 49 FROM generate_series(0, 199) b"
        )

        # wf_signals: 2000 held holds; the reply-handle read addresses one by
        # its primary key.
        await conn.execute(
            f'INSERT INTO "{schema}".wf_signals '
            "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
            "SELECT gen_random_uuid(), gen_random_uuid(), 'node_' || g, 'ask', 1, "
            "'call', 'held' FROM generate_series(1, 2000) g"
        )

        # job_attempts_archive: 2000 archived jobs, each with one attempt; the
        # per-job attempt read fixes job_id and orders by attempt. The attempt
        # rows hang off the archive's foreign key, so the archive row comes
        # first.
        await conn.execute(
            f'INSERT INTO "{schema}".jobs_archive '
            "(id, actor, queue, payload, max_attempts, retry_kind, status, "
            "scheduled_at, finished_at, expire_at) "
            "SELECT gen_random_uuid(), 'ops', 'default', '{}'::jsonb, 3, 'transient', "
            "'succeeded', clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '1 hour', clock_timestamp() + interval '1 day' "
            "FROM generate_series(1, 2000)"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_attempts_archive '
            "(job_id, attempt, started_at, finished_at) "
            "SELECT a.id, 1, clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '1 hour' "
            f'FROM "{schema}".jobs_archive a'
        )

        # rate_limit_window_entries: 100 buckets x 200 entries inside a live
        # window; the sliding-window read fixes the bucket and a time bound.
        await conn.execute(
            f'INSERT INTO "{schema}".rate_limit_window_entries (bucket_name, ts, request_id) '
            "SELECT 'window_' || b, clock_timestamp() - (g || ' milliseconds')::interval, "
            "gen_random_uuid() FROM generate_series(0, 99) b, generate_series(0, 199) g"
        )

        # Ledger memoization reads: enough rows under the target flow/job that
        # discarding the arbiter's COALESCE(map_index, -1) leg would be visible
        # as a different scan, not hidden by an empty-table plan.
        ledger_flow = new_uuid()
        ledger_job = new_uuid()
        decoy_flow = new_uuid()
        decoy_job = new_uuid()
        ledger_records = (
            [
                (new_uuid(), ledger_flow, ledger_job, "memo", None, attempt, 0, "succeeded")
                for attempt in range(1, 2001)
            ]
            + [
                (
                    new_uuid(),
                    ledger_flow,
                    ledger_job,
                    "scoped" if attempt % 2 else "legacy",
                    None,
                    attempt,
                    0,
                    "succeeded",
                )
                for attempt in range(1, 201)
            ]
            + [
                (new_uuid(), decoy_flow, decoy_job, "other", None, attempt, 0, "succeeded")
                for attempt in range(1, 20001)
            ]
        )
        await conn.copy_records_to_table(
            "wf_step_ledger",
            schema_name=schema,
            columns=[
                "id",
                "flow_id",
                "job_id",
                "step_key",
                "map_index",
                "attempt",
                "claim_epoch",
                "status",
            ],
            records=ledger_records,
        )

        for table in (
            "reservation_slots",
            "wf_signals",
            "jobs_archive",
            "job_attempts_archive",
            "rate_limit_window_entries",
            "wf_step_ledger",
        ):
            await conn.execute(f'ANALYZE "{schema}"."{table}"')

        sample = {
            "job_id": await conn.fetchval(
                f'SELECT job_id FROM "{schema}".job_attempts_archive LIMIT 1'
            ),
            "hold_id": await conn.fetchval(f'SELECT id FROM "{schema}".wf_signals LIMIT 1'),
            "ledger_flow": ledger_flow,
            "ledger_job": ledger_job,
        }
        yield {"schema": schema, "sample": sample}
    finally:
        await _drop_schema(conn, schema)
        await conn.close()


async def _explain_json(
    conn: asyncpg.Connection, sql: str, *params: object, analyze: bool = False
) -> dict[str, Any]:
    """Parse one statement's JSON plan, optionally executing it with buffer
    accounting for the index-drop proofs' EXPLAIN (ANALYZE, BUFFERS) contract."""
    options = "ANALYZE, BUFFERS, FORMAT JSON" if analyze else "FORMAT JSON"
    rows = await conn.fetch(f"EXPLAIN ({options}) {sql}", *params)
    document: Any = rows[0]["QUERY PLAN"]
    parsed = json.loads(document) if isinstance(document, str) else document
    return parsed[0]["Plan"]


def _assert_seek_rides_index(plan: dict[str, Any], relation: str, index: str) -> None:
    """The plan reads *relation* through *index* and never sequentially."""
    flat = _plan_nodes(plan)
    relation_nodes = [node for node in flat if node.get("Relation Name") == relation]
    assert relation_nodes, f"{relation} is not in the plan at all"
    sequential = [node for node in relation_nodes if node.get("Node Type") == "Seq Scan"]
    assert not sequential, f"{relation} is read with a sequential scan: {sequential!r}"
    # Index names are schema-unique, so a match anywhere in the plan is this
    # relation's seek (a bitmap index scan node carries the index name but no
    # relation name of its own).
    assert any(node.get("Index Name") == index for node in flat), (
        f"expected an index scan on {index} over {relation}: {flat!r}"
    )


async def test_reservation_acquire_free_slot_seek_rides_the_primary_key(
    pk_redundant_schema: Any, pg_dsn: str
) -> None:
    """``reservation_slots_free_idx`` is gone: the acquire's free-slot seek is
    served by the ``(bucket_name, slot_index)`` primary key, with the free
    predicate applied to the fetched rows (a bounded bucket, never a table
    walk)."""
    from taskq.ratelimit.reservation import _ACQUIRE_SQL_TEMPLATE

    schema = str(pk_redundant_schema["schema"])
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(
            conn,
            _ACQUIRE_SQL_TEMPLATE.format(schema=schema),
            "bucket_0",
            new_uuid(),
            new_uuid(),
            60,
            analyze=True,
        )
    finally:
        await conn.close()
    _assert_seek_rides_index(plan, "reservation_slots", "reservation_slots_pkey")


async def test_signal_reply_handle_read_rides_the_primary_key(
    pk_redundant_schema: Any, pg_dsn: str
) -> None:
    """``wf_signals_id_status_idx`` is gone: the reply-handle read (the
    client's resolve, the admin's hold page) is a primary-key probe."""
    from taskq.workflows.api._hitl import _GET_SQL
    from taskq.workflows.api._hitl import _render as render_hitl_sql

    schema = str(pk_redundant_schema["schema"])
    hold_id = pk_redundant_schema["sample"]["hold_id"]
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(conn, render_hitl_sql(_GET_SQL, schema), hold_id, analyze=True)
    finally:
        await conn.close()
    _assert_seek_rides_index(plan, "wf_signals", "wf_signals_pkey")


async def test_archived_attempts_read_rides_the_primary_key(
    pk_redundant_schema: Any, pg_dsn: str
) -> None:
    """``job_attempts_archive_job_id_idx`` is gone: the client's
    hot-then-archive attempt read is served by the ``(job_id, attempt)``
    primary key, in attempt order with no sort."""
    from taskq.backend._sql_templates import render as render_backend_sql

    schema = str(pk_redundant_schema["schema"])
    job_id = pk_redundant_schema["sample"]["job_id"]
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_json(
            conn, render_backend_sql(schema).get_archived_attempts, job_id, analyze=True
        )
    finally:
        await conn.close()
    _assert_seek_rides_index(plan, "job_attempts_archive", "job_attempts_archive_pkey")
    assert "Sort" not in [node.get("Node Type") for node in _plan_nodes(plan)], (
        f"the primary key already orders by attempt, so no sort is needed: {plan!r}"
    )


async def test_sliding_window_read_rides_the_primary_key(
    pk_redundant_schema: Any, pg_dsn: str
) -> None:
    """``rate_limit_window_entries_lookup`` is gone: the sliding-window count
    (the request-path peek) is served by the ``(bucket_name, ts,
    request_id)`` primary key.

    The statement is the PRODUCTION one, captured from the peek's own pool
    connection rather than re-spelled here: `_peek_pg_log` builds its SQL at
    call time, so a copy in the test could silently stop matching what ships.
    """
    from taskq.ratelimit._sliding_window_pg import _peek_pg_log
    from taskq.ratelimit.sliding_window import SlidingWindow
    from taskq.settings import WorkerSettings

    schema = str(pk_redundant_schema["schema"])
    captured: list[tuple[str, tuple[object, ...]]] = []
    conn = await asyncpg.connect(pg_dsn)

    class _RecordingConn:
        async def fetchrow(self, sql: str, *args: object) -> Any:
            captured.append((sql, args))
            return await conn.fetchrow(sql, *args)

        async def fetch(self, sql: str, *args: object) -> Any:
            captured.append((sql, args))
            return await conn.fetch(sql, *args)

        async def execute(self, sql: str, *args: object) -> Any:
            captured.append((sql, args))
            return await conn.execute(sql, *args)

    class _RecordingPool:
        def acquire(self) -> Any:
            pool_conn = _RecordingConn()

            class _Ctx:
                async def __aenter__(self) -> _RecordingConn:
                    return pool_conn

                async def __aexit__(self, *exc: object) -> None:
                    return None

            return _Ctx()

    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": pg_dsn, "schema_name": schema},
    )
    window = SlidingWindow(
        name="window_0",
        limit=150,
        window=timedelta(seconds=30),
        backend="postgres",
        style="log",
    )
    try:
        await _peek_pg_log(window, _RecordingPool(), settings)  # type: ignore[arg-type]  # Why: the recording pool is a test double over a real connection; the production code only needs acquire()/fetchrow().
        assert captured, "the peek issued no statement"
        plans = [await _explain_json(conn, sql, *args, analyze=True) for sql, args in captured]
    finally:
        await conn.close()
    for plan in plans:
        _assert_seek_rides_index(
            plan, "rate_limit_window_entries", "rate_limit_window_entries_pkey"
        )


async def test_ledger_memoized_reads_ride_the_map_aware_claim_arbiter(
    pk_redundant_schema: Any, pg_dsn: str
) -> None:
    """Both memoized reads match the claim arbiter's COALESCE identity.

    The OR-NULL spelling made the map predicate a post-scan filter. These are
    the production rendered statements, executed with ANALYZE/BUFFERS over a
    populated ledger; the arbiter must serve each read with the expression in
    its Index Cond, not merely appear somewhere in a plan over another table.
    """
    from taskq.workflows._sql import WorkflowSql

    schema = str(pk_redundant_schema["schema"])
    flow_id = pk_redundant_schema["sample"]["ledger_flow"]
    job_id = pk_redundant_schema["sample"]["ledger_job"]
    wsql = WorkflowSql.build(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        plans = [
            await _explain_json(conn, wsql.ledger_memoized, flow_id, "memo", None, analyze=True),
            await _explain_json(
                conn,
                wsql.ledger_substep_memoized,
                flow_id,
                ["scoped", "legacy"],
                job_id,
                None,
                None,
                analyze=True,
            ),
        ]
    finally:
        await conn.close()

    for plan in plans:
        _assert_seek_rides_index(plan, "wf_step_ledger", "wf_step_ledger_claim_uniq")
        scans = [
            node
            for node in _plan_nodes(plan)
            if node.get("Index Name") == "wf_step_ledger_claim_uniq"
        ]
        assert any("COALESCE" in str(node.get("Index Cond", "")) for node in scans), (
            f"the map identity fell out of the arbiter's Index Cond: {scans!r}"
        )


async def test_the_timer_sweep_bounds_its_scan_with_a_stable_instant(pg_dsn: str) -> None:
    """The due-timer sweep's deadline is an INDEX COND on the timer's partial
    index, not a post-scan Filter.

    The sweep is due on a wall clock, so its comparison instant is the only
    thing that decides whether ``wf_signals_timer_due_idx`` can bound the
    scan: a VOLATILE ``clock_timestamp()`` bound cannot be a constant the
    index is probed with (measured: the whole timer population is fetched and
    filtered, and the LIMIT's rows come from that walk), while the statement's
    own STABLE ``statement_timestamp()`` can. The write stamps keep
    ``clock_timestamp()`` — they name the instant the row was resolved, not a
    scan bound.
    """
    from taskq.workflows.api._hitl import _TIMER_FIRE_SQL
    from taskq.workflows.api._hitl import _render as render_hitl_sql

    schema = f"wf_timer_plan_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        # 5000 due timer holds and 5000 human holds: enough that a whole-table
        # walk would be the cheaper plan if the bound stopped being index-legal.
        await conn.execute(
            f'INSERT INTO "{schema}".wf_signals '  # Why: schema is this test's own identifier; nothing is interpolated from input.
            "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status, expires_at) "
            "SELECT gen_random_uuid(), gen_random_uuid(), 'node_' || g, '__timer__:t', 1, "
            "'call', 'held', clock_timestamp() - (g || ' seconds')::interval "
            "FROM generate_series(1, 5000) g"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".wf_signals '  # Why: schema is this test's own identifier; nothing is interpolated from input.
            "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status, expires_at) "
            "SELECT gen_random_uuid(), gen_random_uuid(), 'human_' || g, 'ask', 1, "
            "'call', 'held', clock_timestamp() + interval '1 hour' "
            "FROM generate_series(1, 5000) g"
        )
        await conn.execute(f'ANALYZE "{schema}".wf_signals')
        plan = await _explain_json(conn, render_hitl_sql(_TIMER_FIRE_SQL, schema), 100)
    finally:
        await _drop_schema(conn, schema)
        await conn.close()

    timer_scans = [
        node for node in _plan_nodes(plan) if node.get("Index Name") == "wf_signals_timer_due_idx"
    ]
    assert timer_scans, f"the timer sweep is not served by its partial index: {plan!r}"
    # A comparison, not merely the index's IS NOT NULL leg: with a VOLATILE
    # clock_timestamp() bound the deadline falls to the scan's Filter
    # (measured: the index still bounds the partial predicate, but every due
    # AND not-yet-due timer row is fetched before the LIMIT applies), while
    # the STABLE statement_timestamp() bound joins it in the Index Cond.
    assert any("expires_at <=" in str(node.get("Index Cond", "")) for node in timer_scans), (
        "the deadline is a post-scan Filter, so the sweep fetches every timer "
        f"row before applying its LIMIT: {timer_scans!r}"
    )


# ── 7. dead-letter source lifecycle guard plan pins ───────────────────
#
# The retry guard runs on every terminal-source retry, and the unblock guard
# runs on every terminal-source archive/delete. Neither episode lookup may
# walk the closed dead-letter history. These pins fire the two INSTALLED
# `01.00.52_02`/`05` triggers on real UPDATE/DELETE statements and capture
# their nested plans through PostgreSQL's own `auto_explain` (JSON format,
# nested statements logged), so the plan under test is the one the shipped
# PL/pgSQL executes — never a hand-copied SQL literal that could drift from
# it.


async def test_source_lifecycle_guard_lookups_ride_the_two_partial_indexes(
    pg_dsn: str,
) -> None:
    """The installed retry and unblock guards' `(open OR redriven)` lookups
    ride ``dead_letter_entries_open_source_uniq`` and
    ``dead_letter_entries_redriven_source_idx``; the closed/discarded
    population is never scanned, the retry is suppressed, and the unblock
    stamps both the 'open' and the 'redriven' episode FALSE — pinning the
    folded trigger's outer-UPDATE predicate so a narrower 'redriven'-only
    rewrite fails here."""
    schema = f"dlq_guard_plan_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _drop_schema(conn, schema)
        await migrate_mod.apply_pending(conn, schema=schema)
        # A closed history that dwarfs the live set: a sequential walk here is
        # what the missing 'redriven' arm used to cost on every retry.
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, entered_at, closed_at) "
            "SELECT gen_random_uuid(), 1, 'history', 'default', 'failed', 'failed', "
            "CASE WHEN g % 2 = 0 THEN 'discarded' ELSE 'source_reopened' END, "
            "clock_timestamp() - interval '1 day', clock_timestamp() - interval '1 hour' "
            "FROM generate_series(1, 20000) g"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason) "
            "SELECT gen_random_uuid(), 1, 'live', 'default', 'failed', 'failed' "
            "FROM generate_series(1, 1000)"
        )
        source_job_id = await conn.fetchval(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, finished_at) "
            "VALUES (gen_random_uuid(), 'retry_guard', 'default', '{}'::jsonb, "
            "'failed', 1, 3, 'transient', clock_timestamp()) RETURNING id"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason) "
            "VALUES ($1, 1, 'retry_guard', 'default', 'failed', 'failed')",
            source_job_id,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, closed_at) "
            "VALUES ($1, 2, 'retry_guard', 'default', 'failed', 'failed', "
            "'redriven', clock_timestamp())",
            source_job_id,
        )
        await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')

        dle_plans: list[dict[str, Any]] = []

        def _capture_dle_plan(_conn: Any, msg: Any) -> None:
            text = str(msg.message)
            if "plan:\n" not in text:
                return
            payload = json.loads(text.split("plan:\n", 1)[1])
            plan = payload.get("Plan")
            if isinstance(plan, dict) and any(
                node.get("Relation Name") == "dead_letter_entries" for node in _plan_nodes(plan)
            ):
                dle_plans.append(payload)

        conn.add_log_listener(_capture_dle_plan)
        await conn.execute("LOAD 'auto_explain'")
        await conn.execute("SET auto_explain.log_nested_statements = on")
        await conn.execute("SET auto_explain.log_min_duration = 0")
        await conn.execute("SET auto_explain.log_format = 'json'")
        await conn.execute("SET client_min_messages = 'log'")

        # The retry guard: re-pending a terminal source that owns a redriven
        # episode is suppressed, and its episode probe is one statement.
        repended = await conn.fetchval(
            f"UPDATE \"{schema}\".jobs SET status = 'pending' WHERE id = $1 RETURNING id",
            source_job_id,
        )
        assert repended is None, "the installed retry guard must suppress the re-pend"
        retry_plans = list(dle_plans)
        assert len(retry_plans) == 1, (
            "the retry guard must probe dead_letter_entries in one statement, got "
            f"{len(retry_plans)}: {[p.get('Query Text') for p in retry_plans]}"
        )

        # The unblock trigger: the source's departure stamps every 'open' or
        # 'redriven' episode FALSE in one statement per deleted row.
        await conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', source_job_id)
        delete_plans = dle_plans[len(retry_plans) :]
        assert len(delete_plans) == 1, (
            "the unblock trigger must lock and update dead_letter_entries in one "
            f"statement per deleted job, got {len(delete_plans)}: "
            f"{[p.get('Query Text') for p in delete_plans]}"
        )
        verdicts = await conn.fetch(
            f'SELECT state, source_in_hot_jobs FROM "{schema}".dead_letter_entries '
            "WHERE source_job_id = $1 ORDER BY dead_letter_id",
            source_job_id,
        )
        assert [(row["state"], row["source_in_hot_jobs"]) for row in verdicts] == [
            ("open", False),
            ("redriven", False),
        ], (
            "the outer UPDATE must stamp BOTH the 'open' and the 'redriven' episode "
            f"FALSE: {[(row['state'], row['source_in_hot_jobs']) for row in verdicts]}"
        )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()

    for operation, payload in (("retry", retry_plans[0]), ("delete", delete_plans[0])):
        flat = _plan_nodes(payload["Plan"])
        assert not [
            node
            for node in flat
            if node.get("Relation Name") == "dead_letter_entries"
            and node.get("Node Type") == "Seq Scan"
        ], f"the {operation} guard walks the dead-letter history: {flat!r}"
        index_names = {node.get("Index Name") for node in flat}
        assert "dead_letter_entries_open_source_uniq" in index_names, (operation, flat)
        assert "dead_letter_entries_redriven_source_idx" in index_names, (operation, flat)
        assert any(node.get("Node Type") == "BitmapOr" for node in flat), (
            f"the {operation} guard's (open OR redriven) disjunction must be a "
            f"BitmapOr over the two partial indexes: {flat!r}"
        )
