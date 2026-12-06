"""Predicate pins for the cancel/cascade round's audit indexes (01.00.06_01)
and the composite that superseded its worker key (01.00.51_03), plus the
triage round's error_class seam pair (01.00.51_05/_06).

The migration header documents each index's partial WHERE clause as
critical: the active-status predicates keep terminal rows out of the
bulk-cancel key ranges (and out of index maintenance), and the
``worker_id IS not NULL`` predicate follows the RI-trigger convention
that lets the parameterized probe use the index. Existence and validity
are already pinned in tests/test_index_audit.py; what nothing pins is
that the indexes actually carry the DOCUMENTED predicates and key
columns - an index silently created unpartial, or keyed differently,
would pass the existence pin and serve none of the audited plans.

The worker lookup moved from 01.00.06_01's single-column
``job_attempts_worker_id_idx`` to 01.00.51_03's
``job_attempts_worker_started_idx``: the leading ``worker_id`` key keeps
the RI probe and the trailing ``started_at DESC`` serves the worker
detail page's recent-attempts walk, over the identical partial
predicate.

The seam pair carries the ``COALESCE(finished_at, ceiling)`` expression
the /history walk's ORDER BY and keyset cursor spell (the same
byte-for-byte rule 01.00.20_01's header documents): a seam index keyed
on bare ``finished_at`` would pass an existence pin and still leave every
error_class-filtered history page sorting.

The pin is normalization-independent: each migration index's
``pg_get_indexdef`` (minus the name) is compared against a reference
index created in the same schema from the header's documented
definition, so planner-level text normalization cannot make the pin
brittle.
"""

from __future__ import annotations

from typing import cast

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62

pytestmark = pytest.mark.integration

#: (migration index name, table, documented definition body) - the body
#: is exactly what the migration header documents for each index, minus
#: the name the create statement carries.
_AUDIT_INDEXES: tuple[tuple[str, str, str], ...] = (
    (
        "jobs_queue_active_idx",
        "jobs",
        "ON \"{schema}\".jobs (queue, id) WHERE status IN ('pending', 'scheduled')",
    ),
    (
        "jobs_actor_active_id_idx",
        "jobs",
        "ON \"{schema}\".jobs (actor, id) WHERE status IN ('pending', 'scheduled')",
    ),
    (
        "job_attempts_worker_started_idx",
        "job_attempts",
        'ON "{schema}".job_attempts (worker_id, started_at DESC) WHERE worker_id IS NOT NULL',
    ),
    (
        "jobs_error_class_seam_idx",
        "jobs",
        "ON \"{schema}\".jobs (error_class, (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC, created_at DESC, id DESC) WHERE error_class IS NOT NULL",
    ),
    (
        "jobs_archive_error_class_seam_idx",
        "jobs_archive",
        "ON \"{schema}\".jobs_archive (error_class, (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC, created_at DESC, id DESC) WHERE error_class IS NOT NULL",
    ),
)


async def _indexdef(conn: asyncpg.Connection, schema: str, index: str) -> str | None:
    row = await conn.fetchrow(
        """
        SELECT pg_get_indexdef(ix.indexrelid) AS ddl,
               (ix.indpred IS NOT NULL) AS partial,
               ix.indisvalid AS valid
        FROM pg_class i
        JOIN pg_index ix ON ix.indexrelid = i.oid
        JOIN pg_namespace n ON n.oid = i.relnamespace
        WHERE n.nspname = $1 AND i.relname = $2
        """,
        schema,
        index,
    )
    if row is None:
        return None
    assert row["partial"] is True, (
        f"{index} is not a PARTIAL index - the documented predicate is "
        "critical (terminal rows must stay out of the key range)"
    )
    assert row["valid"] is True, f"{index} exists but is INVALID"
    # Strip the name/schema prefix so the comparison is about the body:
    # key columns, order, and the WHERE clause.
    return cast("str", row["ddl"]).split(" ON ", 1)[1]


async def test_audit_indexes_carry_the_documented_predicates_and_keys(
    pg_dsn: str,
) -> None:
    """Each migration index's definition (key columns + order + partial
    predicate) must equal the header-documented definition, compared
    against a reference index created from that documentation in the same
    schema."""
    schema = f"idx_pred_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)

        for name, table, documented in _AUDIT_INDEXES:
            ref_name = f"{name}_ref_pin"
            await conn.execute(
                f'CREATE INDEX "{ref_name}" '  # Why: schema and index names are this module's own throwaway identifiers; the body is a module constant.
                + documented.format(schema=schema)
            )
            try:
                migrated = await _indexdef(conn, schema, name)
                reference = await _indexdef(conn, schema, ref_name)
            finally:
                await conn.execute(f'DROP INDEX "{schema}"."{ref_name}"')

            assert migrated is not None, f"{name} missing after apply_pending"
            assert reference is not None, f"reference {ref_name} missing (test bug)"
            assert migrated == reference, (
                f"{name} does not match its documented definition "
                f"(key columns or predicate):\n  migrated: {migrated}\n  "
                f"documented: {reference}"
            )
            assert table in migrated
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_audit_indexes_present_after_full_migration_run(pg_dsn: str) -> None:
    """Companion to the predicate pin: a FRESH schema's full migration run
    (every previous migration, then 01.00.06_01, in ledger order) leaves
    all audited indexes present, partial and valid - the apply-order path
    the pinned ledger test does not spell out."""
    schema = f"idx_full_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        applied = await migrate_mod.apply_pending(conn, schema=schema)
        applied_keys = [m.key for m in applied]
        assert "01.00.06_01:pre" in applied_keys, (
            "the audit migration must be part of a fresh schema's pending set; "
            f"applied: {applied_keys}"
        )
        # Ledger order is the runner's contract: a fresh schema's run must
        # end on the ledger's last migration - the lexicographically
        # greatest discovered version - so the audit migration's table
        # dependencies (created by earlier versions) are always in place.
        # Pinned dynamically against discover()'s own ordering so the next
        # added migration cannot stale this assert the way the hard-coded
        # "01.00.06_01 applies last" did once 01.00.07/01.00.08 landed.
        discovered_keys = [m.key for m in migrate_mod.discover()]
        assert applied_keys[-1] == discovered_keys[-1], (
            "a fresh schema's full run must apply the ledger in discover() "
            f"order and end on its last migration ({discovered_keys[-1]}), "
            f"got {applied_keys[-1]}"
        )
        for name, _table, _documented in _AUDIT_INDEXES:
            ddl = await _indexdef(conn, schema, name)
            assert ddl is not None, f"{name} missing after the full run"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
