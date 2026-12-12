"""Regression contracts for the 01.00.35 flow-history retention index
migration, structurally and on real PG.

Transactional shape (historical boot-race deadlock): the file originally
shipped in the runner's no-transaction + ``CREATE INDEX CONCURRENTLY``
shape and was reverted to the plain transactional shape (under the older
blocking ``pg_advisory_lock`` protocol, a replica's blocking advisory
wait held an open transaction that CIC's blocker scan waited on,
deadlocking the boot race). The shipped file remains byte-identical for
ledger checksum stability. The runner's own parse holds the declared
mode (``use_transaction is True``); the real-PG pin holds the applied
receipt (the ledger's mode row, a clean idempotent re-run, the shipped
indexes valid). The runner rejects transaction control and a
CONCURRENTLY build cannot run inside the transactional mode, so the
plain shape is enforced by the apply path itself.

Redundant index avoidance: ``wf_step_ledger_flow_idx`` is pure write
amplification on the family's hottest table — the claim arbiter
(``flow_id, step_key, COALESCE(map_index,-1), attempt``) already leads
with the flow probe. The live-schema pin asserts the two shipped flow
indexes (edge + join_fire) are valid and the redundant one is absent;
the plan pin proves each shipped index serves its table's flow probe.
"""

from __future__ import annotations

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq.migrate import split_statements

MIGRATION_FILENAME = "01.00.35_01_pre_wf_flow_history_indexes.sql"


def _migration() -> migrate_mod.Migration:
    discovered = [m for m in migrate_mod.discover() if m.filename == MIGRATION_FILENAME]
    assert len(discovered) == 1, discovered
    return discovered[0]


# ── Transactional plain shape (historical protocol & checksum stability) ──


def test_migration_is_transactional_no_directive() -> None:
    """The runner's own parse of the shipped file records the transactional
    mode (``use_transaction is True`` — a ``taskq:no-transaction`` header
    directive would flip it); the real-PG pin below holds the ledger's
    applied receipt to the same declaration.

    Historical context: under the older blocking ``pg_advisory_lock``
    protocol, a ``CREATE INDEX CONCURRENTLY`` version deadlocked concurrent
    boot races, so the migration shipped in plain transactional form and
    remains byte-identical for ledger checksum stability."""
    assert _migration().use_transaction is True, (
        "shipped 01.00.35_01_pre_wf_flow_history_indexes.sql must remain transactional "
        "for ledger checksum stability"
    )


# ── The runner acceptance, on real PG ────────────────────────────────────


async def test_migration_ran_and_reruns_clean(wf_conn: asyncpg.Connection, wf_schema: str) -> None:
    """The module schema's own ledger is the runner's ACCEPTANCE receipt:
    the file applied through the real runner (the fixtures apply the
    bundled set) with its declared mode ``use_transaction = true`` recorded.
    The file then RE-RUNS clean on the live schema (every statement re-executes
    idempotently: IF not EXISTS skips the built indexes), and the
    indexes are VALID with the redundant one absent."""
    # Why: the f-string interpolates only the fixture's settings-validated schema identifier (the runner's _IDENT_RE); the version key is the module's own constant.
    row = await wf_conn.fetchrow(
        f'SELECT use_transaction FROM "{wf_schema}".schema_migrations '  # noqa: S608
        "WHERE version = $1",
        "01.00.35_01:pre",
    )
    assert row is not None, "the migration is not in the module schema's ledger"
    assert row["use_transaction"] is True, (
        "the ledger records the file as non-transactional — the "
        "no-transaction CONCURRENTLY shape came back (the boot-race "
        "deadlock law)"
    )

    # The re-run: every statement again (the file is idempotent by
    # construction — IF NOT EXISTS + DROP IF EXISTS).
    migration = _migration()
    rendered = migration.render(wf_schema)
    statements = split_statements(rendered)
    assert len(statements) >= 4  # two drop + two create
    for statement in statements:
        await wf_conn.execute(statement)

    indexes = {
        rec["indexname"]: rec["indisvalid"]
        for rec in await wf_conn.fetch(
            """
            SELECT i.relname AS indexname, idx.indisvalid
            FROM pg_index idx
            JOIN pg_class i ON i.oid = idx.indexrelid
            JOIN pg_class t ON t.oid = idx.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = $1
              AND t.relname IN ('wf_edge', 'wf_join_fire', 'wf_step_ledger')
            """,
            wf_schema,
        )
    }
    assert indexes.get("wf_edge_flow_idx") is True, indexes
    assert indexes.get("wf_join_fire_flow_idx") is True, indexes
    assert "wf_step_ledger_flow_idx" not in indexes, indexes


@pytest.mark.parametrize(
    ("table", "index_name"),
    [("wf_edge", "wf_edge_flow_idx"), ("wf_join_fire", "wf_join_fire_flow_idx")],
)
async def test_flow_index_serves_the_flow_probe(
    wf_conn: asyncpg.Connection, wf_schema: str, table: str, index_name: str
) -> None:
    """The shipped indexes serve the arms' delete join leg: a per-flow
    probe on either table plans against the flow index (the two-pass
    law's delete half rides it)."""
    # Why: the f-string interpolates only the fixture's settings-validated schema identifier and the pin module's own parametrized table name (never user input); the probe's value is a bound parameter.
    plan = await wf_conn.fetchval(
        f'EXPLAIN (FORMAT JSON) SELECT 1 FROM "{wf_schema}".{table} '  # noqa: S608
        "WHERE flow_id = $1::uuid",
        "00000000-0000-0000-0000-000000000000",
    )
    plan_text = str(plan)
    assert index_name in plan_text, (
        f"the flow probe on {table} does not plan against {index_name}:\n{plan_text[:400]}"
    )
