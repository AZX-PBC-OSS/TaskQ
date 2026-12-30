"""Migration pins for the ``jobs.parent_id`` column (LIB-2, issue #670).

The fan-out ledger's exact-count half stands on this column: children
carry the parent's job id, the pending-children aggregate reads it
through one partial index. The fast pins here hold the file contract
without a database — the file exists at the next version key, and the
shipped bytes are frozen to the released digest; the applied-to-PG
behavior (the column live on both tables, the plain-column FK-less
semantics under purge churn, the partial index serving the pending-
children count) is pinned by the integration legs in
tests/test_children_count_parity.py and tests/test_backpressure_read.py.
"""

from __future__ import annotations

from pathlib import Path

from taskq.backend._sql_templates import COPY_FROM_COLUMNS

MIGRATION_DIR = Path("src/taskq/migrations")
MIGRATION_NAME = "01.00.23_01_pre_jobs_parent_id.sql"
# a3fe4f34e40ec311746dd111dc241b0349a69092e33a98af1cc0784b01acdfe3
SHIPPED_23_01_SHA256 = "a3fe4f34e40ec311746dd111dc241b0349a69092e33a98af1cc0784b01acdfe3"


def _migration_sql() -> str:
    return (MIGRATION_DIR / MIGRATION_NAME).read_text()


def test_migration_file_exists_at_the_next_version() -> None:
    """The regime: {major.minor.patch}_{nn}_{pre|post}_{description}.sql, next in line."""
    assert (MIGRATION_DIR / MIGRATION_NAME).is_file()


def test_shipped_23_01_is_byte_frozen() -> None:
    """The upgrade-path law: the merge base's own chain applied this file's
    exact bytes, and its ledger checksum (bfd0a070b649, recorded at the CI
    contract) refuses any rewrite of the version key. The consolidation's
    split-to-23_07 attempt edited the shipped file and the migrations gate
    rejected it — the columns file is frozen to the shipped digest."""
    import hashlib

    digest = hashlib.sha256(_migration_sql().encode()).hexdigest()
    assert digest == SHIPPED_23_01_SHA256, (
        "01.00.23_01 was rewritten in place; a released migration file may "
        "not be modified — fix forward with a new migration"
    )


def test_copy_from_columns_carries_parent_id() -> None:
    """The trailing law: parent_id is COPY_FROM_COLUMNS' last member.

    The list is the single source the archive CSVs and the enqueue COPY
    both derive from, and the record builder writes parent_id last (the
    ARITY pin's coherence — the batch record's trailing member matches
    the list's trailing member). The position DIED in the consolidation
    (the budget trio appended past it) and was RESTORED (93b255ff's
    resolution, carried here): the trio sits before parent_id, the
    archive-mirror parity intact. This pin holds the position — both
    omission-set comments cite it as the trailing law's enforcement;
    membership alone would let the trio's next append strand the
    builder's 40-wide record against a 39-column list again."""
    assert "parent_id" in COPY_FROM_COLUMNS
    assert COPY_FROM_COLUMNS[-1] == "parent_id"
    assert COPY_FROM_COLUMNS[-2:] == ("queue_override", "parent_id"), (
        "queue_override must sit immediately before parent_id so the archive "
        "mirror carries the durable override while parent_id keeps the trailing "
        "position"
    )
