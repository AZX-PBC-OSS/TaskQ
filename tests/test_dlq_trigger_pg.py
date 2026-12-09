"""Real-PostgreSQL pins for the dead-letter capture/reopen triggers.

The trigger is the only seam that sees every terminal writer (the consumer,
the crashes sweep, the deadline sweep, the heartbeat isolation arm,
``mark_interrupted``'s deadline arm, the workflow finalize statements) and
every rolling-deploy binary still writing ``jobs``. These tests therefore
drive rows to the terminal states through the writers that exist and, where
the writer is not the subject under test (a crash stamp, a workflow node), a
raw UPDATE that impersonates its final statement.

The module also pins the migration split: ``48_01`` may only create the new
table and its indexes (no lock or scan of ``jobs``), ``48_02`` may only
replace functions and reinstall triggers (catalog-only), ``52_02`` installs
the redrive/retry exclusion guards as one catalog-only file, and the
``52_03`` to ``52_05`` prune-readiness round adds only a null-filled column,
two partial indexes and two catalog-only triggers, retiring the superseded
prune index in a separate post-phase file. The migration runner wraps a whole
FILE in one transaction, so that split is the lock-class contract.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.migrate import discover, split_statements
from taskq.testing.fixtures import JobsApp, ModulePgSchema

from ._dlq_fixtures import (
    enqueue_and_claim,
    ensure_worker,
    entries_for,
    fail_running_job,
    fresh_worker_id,
    open_entries,
    stamp_terminal_status,
)

pytestmark = pytest.mark.integration

_SCHEMA_FILE = "01.00.48_01_pre_dead_letter_entries.sql"
_TRIGGER_FILE = "01.00.48_02_pre_dead_letter_trigger.sql"
_REDRIVEN_INDEX_FILE = "01.00.52_01_pre_dead_letter_redriven_source_index.sql"
_EXCLUSION_GUARD_FILE = "01.00.52_02_pre_dead_letter_redrive_retry_exclusion_guards.sql"
_SOURCE_HOT_JOBS_FILE = "01.00.52_03_pre_dead_letter_source_hot_jobs_column.sql"
_PRUNE_INDEX_FILE = "01.00.52_04_pre_dead_letter_prune_readiness_indexes.sql"
_PRUNE_TRIGGER_FILE = "01.00.52_05_pre_dead_letter_prune_readiness_triggers.sql"
_PRUNE_INDEX_DROP_FILE = "01.00.52_05_post_drop_dead_letter_closed_prune_index.sql"
_ISOLATED_POISON_FILE = "01.00.53_01_pre_dead_letter_isolated_poison_classes.sql"


# ── Migration structure (lock-class contract) ───────────────────────────


def _statement_bodies(sql: str) -> list[str]:
    bodies: list[str] = []
    for statement in split_statements(sql):
        lines = statement.splitlines()
        index = 0
        while index < len(lines) and lines[index].strip().startswith("--"):
            index += 1
        bodies.append("\n".join(lines[index:]))
    return bodies


def _rendered(filename: str) -> str:
    by_name = {migration.filename: migration for migration in discover()}
    return by_name[filename].render("taskq")


async def _installed_index_shape(
    conn: asyncpg.Connection, schema: str, index_name: str
) -> asyncpg.Record | None:
    """``(indisvalid, is_partial, key_columns)`` of one installed index.

    Catalog inspection, not source text: the shape asserted is the database
    state the planner actually serves queries from, so a behaviour-preserving
    rewrite of the migration file cannot break it while a genuinely different
    index fails it.
    """
    return await conn.fetchrow(
        """
        SELECT i.indisvalid,
               i.indpred IS NOT NULL AS is_partial,
               (SELECT array_agg(a.attname ORDER BY k.ord)
                  FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                  JOIN pg_attribute a
                    ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                 WHERE a.attnum > 0) AS key_columns
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
        """,
        schema,
        index_name,
    )


async def _installed_column_shape(
    conn: asyncpg.Connection, schema: str, table: str, column: str
) -> asyncpg.Record | None:
    """``(data_type, is_nullable, column_default)`` of one installed column."""
    return await conn.fetchrow(
        """
        SELECT data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = $2 AND column_name = $3
        """,
        schema,
        table,
        column,
    )


def test_schema_file_creates_only_the_table_and_its_indexes() -> None:
    """48_01 must not touch ``jobs``: its whole transaction is new-relation
    DDL, so the only locks it takes are on the new table and its indexes."""
    bodies = _statement_bodies(_rendered(_SCHEMA_FILE))
    assert bodies[0].lstrip().upper().startswith("CREATE TABLE")
    for body in bodies[1:]:
        assert (
            body.lstrip().upper().startswith(("CREATE INDEX", "CREATE UNIQUE INDEX", "COMMENT ON"))
        )
    joined = "\n".join(bodies)
    for index_name in (
        "dead_letter_entries_open_source_uniq",
        "dead_letter_entries_open_entered_idx",
        "dead_letter_entries_open_actor_idx",
        "dead_letter_entries_open_queue_idx",
        "dead_letter_entries_open_error_idx",
        "dead_letter_entries_closed_prune_idx",
    ):
        assert index_name in joined
    for forbidden in ("ALTER TABLE", "UPDATE ", "INSERT ", "DELETE "):
        assert forbidden not in joined.upper()


def test_trigger_file_is_catalog_only_and_qualified() -> None:
    """48_02 replaces functions and reinstalls triggers; every operator it
    evaluates is resolved through ``pg_catalog`` explicitly."""
    bodies = _statement_bodies(_rendered(_TRIGGER_FILE))
    for body in bodies:
        stripped = body.lstrip().upper()
        assert stripped.startswith(
            ("CREATE OR REPLACE FUNCTION", "DROP TRIGGER", "CREATE TRIGGER")
        ), stripped.splitlines()[0]
    joined = "\n".join(bodies)
    assert "OPERATOR(pg_catalog." in joined
    assert "pg_catalog.clock_timestamp()" in joined
    assert "ON CONFLICT (source_job_id)" in joined


def test_both_files_are_transactional() -> None:
    for migration in discover():
        if migration.filename in (_SCHEMA_FILE, _TRIGGER_FILE, _ISOLATED_POISON_FILE):
            assert migration.use_transaction


def test_isolated_poison_migration_is_catalog_only_and_qualified() -> None:
    """53_01 replaces only ``capture_dead_letter_entry()`` with pg_catalog-qualified
    operators (no table lock, backfill, or index DDL)."""
    bodies = _statement_bodies(_rendered(_ISOLATED_POISON_FILE))
    assert len(bodies) == 1
    body = bodies[0]
    assert body.lstrip().upper().startswith("CREATE OR REPLACE FUNCTION")
    assert "OPERATOR(pg_catalog." in body
    for forbidden in ("ALTER TABLE", "CREATE TRIGGER", "DROP TRIGGER", "CREATE INDEX"):
        assert forbidden not in body.upper(), forbidden


async def test_redriven_episode_index_is_a_transactional_partial_index(
    module_pg_schema: ModulePgSchema,
) -> None:
    """52_01 is a plain CREATE INDEX so it rides the runner's transaction, and
    the installed index is a VALID PARTIAL index keyed on the source job —
    the guard's own 'redriven' arm."""
    migration = {m.filename: m for m in discover()}[_REDRIVEN_INDEX_FILE]
    assert migration.use_transaction

    bodies = _statement_bodies(migration.render("taskq"))
    assert len(bodies) == 1
    statement = bodies[0]
    assert statement.lstrip().upper().startswith("CREATE INDEX IF NOT EXISTS")
    assert "dead_letter_entries_redriven_source_idx" in statement
    for forbidden in ("ALTER TABLE", "DROP INDEX", "CONCURRENTLY"):
        assert forbidden not in statement.upper()

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        shape = await _installed_index_shape(
            conn, module_pg_schema.schema_name, "dead_letter_entries_redriven_source_idx"
        )
    finally:
        await conn.close()
    assert shape is not None, "the index the guard's redriven arm rides is missing"
    assert shape["indisvalid"], dict(shape)
    assert shape["is_partial"], dict(shape)
    assert list(shape["key_columns"]) == ["source_job_id"], dict(shape)


def test_exclusion_guard_file_is_catalog_only() -> None:
    """52_02 installs both halves of the redrive/retry exclusion contract as
    catalog-only statements (functions and triggers, no data or index work).
    That the operators resolve through ``pg_catalog`` even under a hostile
    ``search_path`` is pinned behaviourally by the decoy-search-path tests
    below, not by re-asserting the SQL spelling here."""
    migration = {m.filename: m for m in discover()}[_EXCLUSION_GUARD_FILE]
    assert migration.use_transaction

    bodies = _statement_bodies(migration.render("taskq"))
    for body in bodies:
        stripped = body.lstrip().upper()
        assert stripped.startswith(
            ("CREATE OR REPLACE FUNCTION", "DROP TRIGGER", "CREATE TRIGGER")
        ), stripped.splitlines()[0]

    joined = "\n".join(bodies)
    for forbidden in ("INSERT INTO", "DELETE FROM", "ALTER TABLE"):
        assert forbidden not in joined.upper(), forbidden


# ── Capture: the reason ladder ──────────────────────────────────────────


@pytest.mark.parametrize(
    (
        "terminal_status",
        "error_class",
        "retry_kind",
        "max_attempts",
        "attempt",
        "stamped_status",
        "expected_reason",
    ),
    [
        ("failed", "PayloadValidationError", "transient", 3, 1, "failed", "poison"),
        ("failed", "CorruptJobDataError", "transient", 3, 1, "failed", "poison"),
        ("failed", "IsolatedPayloadTooLargeError", "transient", 3, 1, "failed", "poison"),
        ("failed", "IsolatedResultValidationError", "transient", 3, 1, "failed", "poison"),
        ("failed", "DeadlineExceeded", "transient", 3, 1, "failed", "deadline_exceeded"),
        ("crashed", "WorkerCrashed", "transient", 3, 1, "crashed", "crashed"),
        ("failed", "ValueError", "non_retryable", 3, 1, "failed", "non_retryable"),
        ("failed", "ValueError", "transient", 1, 1, "failed", "retries_exhausted"),
        ("failed", "ValueError", "transient", 3, 1, "failed", "failed"),
    ],
)
async def test_terminal_transition_captures_the_structural_reason(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    terminal_status: str,
    error_class: str,
    retry_kind: str,
    max_attempts: int,
    attempt: int,
    stamped_status: str,
    expected_reason: str,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(
        backend,
        worker_id,
        max_attempts=max_attempts,
        retry_kind=retry_kind,  # type: ignore[arg-type]
    )
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await stamp_terminal_status(
            conn,
            module_pg_schema.schema_name,
            job_id,
            status=stamped_status,
            error_class=error_class,
            attempt=attempt,
        )
    finally:
        await conn.close()

    page = await open_entries(backend)
    assert len(page.entries) == 1
    entry = page.entries[0]
    assert entry.source_job_id == job_id
    assert entry.original_status == stamped_status
    assert entry.dlq_reason == expected_reason
    assert entry.owner_kind == "vanilla"
    assert entry.has_batch_id is False
    assert entry.state == "open"


async def test_consumer_terminal_write_is_captured(
    clean_jobs_app: JobsApp,
) -> None:
    """The production consumer path (``mark_failed_or_retry`` terminal arm)
    is captured without that writer knowing the DLQ exists."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id)

    await fail_running_job(backend, job_id, worker_id, error_class="ValueError")

    page = await open_entries(backend)
    assert [entry.source_job_id for entry in page.entries] == [job_id]
    assert page.entries[0].source_attempt == 1
    assert page.entries[0].error_class == "ValueError"


async def test_root_row_is_never_captured(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``__flow__`` roots are workflow bookkeeping, not poison work."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await stamp_terminal_status(
            conn,
            module_pg_schema.schema_name,
            job_id,
            step_key="__flow__",
        )
    finally:
        await conn.close()

    assert (await open_entries(backend)).entries == []


async def test_workflow_node_is_captured_as_workflow_owned(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await stamp_terminal_status(
            conn,
            module_pg_schema.schema_name,
            job_id,
            step_key="ship",
        )
    finally:
        await conn.close()

    page = await open_entries(backend)
    assert len(page.entries) == 1
    assert page.entries[0].owner_kind == "workflow_node"
    assert page.entries[0].step_key == "ship"


async def test_batch_membership_is_recorded(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id, metadata={"batch_id": str(new_uuid())})
    await fail_running_job(backend, job_id, worker_id)

    page = await open_entries(backend)
    assert len(page.entries) == 1
    assert page.entries[0].has_batch_id is True


# ── Reopen and second episodes ──────────────────────────────────────────


async def test_source_retry_reopens_the_open_entry(
    clean_jobs_app: JobsApp,
) -> None:
    """``retry_job`` re-pends the source; the exit trigger reconciles the
    open episode without the admin path knowing the DLQ exists."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id)
    await fail_running_job(backend, job_id, worker_id)
    page = await open_entries(backend)
    assert len(page.entries) == 1
    dead_letter_id = page.entries[0].dead_letter_id

    assert await backend.retry_job(job_id) is True

    assert (await open_entries(backend)).entries == []
    closed = await backend.get_dead_letter(dead_letter_id)
    assert closed is not None
    assert closed.state == "source_reopened"
    assert closed.closed_at is not None
    assert closed.close_reason == "source_reopened"


async def test_second_episode_opens_a_new_entry_at_the_same_attempt(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id)
    await fail_running_job(backend, job_id, worker_id)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        first = await entries_for(conn, module_pg_schema.schema_name, job_id)
        assert len(first) == 1
        first_id = first[0]["dead_letter_id"]
        # The exit trigger closes the first episode...
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; values are $N binds.
            "SET status = 'scheduled', scheduled_at = clock_timestamp() "
            "WHERE id = $1",
            job_id,
        )
        closed = await entries_for(conn, module_pg_schema.schema_name, job_id)
        assert closed[0]["state"] == "source_reopened"
        # ...and the next failure at the SAME attempt opens a fresh id.
        await stamp_terminal_status(conn, module_pg_schema.schema_name, job_id, attempt=1)
        rows = await entries_for(conn, module_pg_schema.schema_name, job_id)
    finally:
        await conn.close()

    assert len(rows) == 2
    assert {row["state"] for row in rows} == {"source_reopened", "open"}
    assert {row["dead_letter_id"] for row in rows} != {first_id}


# ── Migration structure: the prune-readiness round ────────────────────


async def test_source_hot_jobs_column_file_is_a_catalog_only_alter(
    module_pg_schema: ModulePgSchema,
) -> None:
    """52_03 adds the tri-state column without touching a row: the file is a
    metadata-only ALTER + COMMENT, and the installed column is a nullable
    ``boolean`` with no default — the shape that makes the change
    rewrite-free."""
    migration = {m.filename: m for m in discover()}[_SOURCE_HOT_JOBS_FILE]
    assert migration.use_transaction

    bodies = _statement_bodies(migration.render("taskq"))
    assert bodies[0].lstrip().upper().startswith("ALTER TABLE")
    assert bodies[1].lstrip().upper().startswith("COMMENT ON COLUMN")
    joined = " ".join(" ".join(bodies).split()).upper()
    # A nullable column with no default is metadata-only: no rewrite, no scan,
    # no index, no data statement.
    for forbidden in ("DEFAULT", "CREATE INDEX", "UPDATE ", "DELETE "):
        assert forbidden not in joined, forbidden

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        shape = await _installed_column_shape(
            conn, module_pg_schema.schema_name, "dead_letter_entries", "source_in_hot_jobs"
        )
    finally:
        await conn.close()
    assert shape is not None, "the prune-readiness verdict column is missing"
    assert (shape["data_type"], shape["is_nullable"], shape["column_default"]) == (
        "boolean",
        "YES",
        None,
    ), dict(shape)


async def test_prune_readiness_index_file_builds_the_two_candidate_indexes(
    module_pg_schema: ModulePgSchema,
) -> None:
    """52_04 builds the two candidate indexes transactionally, and both
    installed indexes are VALID PARTIAL indexes keyed on ``closed_at`` —
    the populations the two prune arms select. That the planner serves the
    production prune statements from them is pinned at runtime by
    ``tests/test_dlq_redrive_pg.py``'s plan tests."""
    migration = {m.filename: m for m in discover()}[_PRUNE_INDEX_FILE]
    assert migration.use_transaction

    bodies = _statement_bodies(migration.render("taskq"))
    assert len(bodies) == 2
    for body in bodies:
        assert body.lstrip().upper().startswith("CREATE INDEX IF NOT EXISTS")
    joined = " ".join(" ".join(bodies).split())
    assert "dead_letter_entries_closed_ready_prune_idx" in joined
    assert "dead_letter_entries_redriven_unverified_prune_idx" in joined
    assert "CONCURRENTLY" not in joined.upper()
    assert "ALTER TABLE" not in joined.upper()

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        shapes = {
            name: await _installed_index_shape(conn, module_pg_schema.schema_name, name)
            for name in (
                "dead_letter_entries_closed_ready_prune_idx",
                "dead_letter_entries_redriven_unverified_prune_idx",
            )
        }
    finally:
        await conn.close()
    for name, shape in shapes.items():
        assert shape is not None, f"{name} is missing"
        assert shape["indisvalid"], (name, dict(shape))
        assert shape["is_partial"], (name, dict(shape))
        assert list(shape["key_columns"]) == ["closed_at"], (name, dict(shape))


def test_prune_readiness_trigger_file_is_catalog_only() -> None:
    """52_05 installs two invoker-rights functions and their triggers
    (catalog-only, no data or index work) and narrows 52_02's delete guard.
    The triggers' operator qualification under a hostile ``search_path`` is
    pinned behaviourally by the decoy-search-path test below."""
    migration = {m.filename: m for m in discover()}[_PRUNE_TRIGGER_FILE]
    assert migration.use_transaction

    bodies = _statement_bodies(migration.render("taskq"))
    for body in bodies:
        stripped = body.lstrip().upper()
        assert stripped.startswith(
            ("CREATE OR REPLACE FUNCTION", "DROP TRIGGER", "CREATE TRIGGER")
        ), stripped.splitlines()[0]

    joined = " ".join(" ".join(bodies).split())
    # Catalog-only: no data statement and no index work in this file.
    for forbidden in ("ALTER TABLE", "CREATE INDEX", "DROP INDEX", "DROP COLUMN"):
        assert forbidden not in joined.upper(), forbidden


def test_prune_readiness_drop_file_retires_the_superseded_index_concurrently() -> None:
    """52_05's post file is the one sanctioned concurrent drop."""
    migration = {m.filename: m for m in discover()}[_PRUNE_INDEX_DROP_FILE]
    assert migration.phase == "post"
    assert migration.use_transaction is False

    bodies = _statement_bodies(migration.render("taskq"))
    assert len(bodies) == 1
    statement = bodies[0]
    assert statement.lstrip().upper().startswith("DROP INDEX CONCURRENTLY IF EXISTS")
    assert "dead_letter_entries_closed_prune_idx" in statement


# ── search_path safety ──────────────────────────────────────────────────


@asynccontextmanager
async def _decoy_search_path(
    pg_dsn: str,
    *,
    shadow: tuple[str, ...],
) -> AsyncGenerator[asyncpg.Connection]:
    """A connection inside a transaction whose ``search_path`` is the decoy.

    Every trigger in this module runs with invoker rights, so a caller's
    ``search_path`` can shadow the text, uuid, jsonb, or smallint operators its
    body evaluates. *shadow* names the families this test proves a trigger
    never reaches; the control statement for each proves the shadow is real
    before the caller drives a write with it.

    Families are per test rather than all at once because the test's own
    fixture statements are ordinary unqualified SQL: shadowing a family they
    use would make the fixture raise instead of the trigger.
    """
    decoy = f"dlqdecoy_{new_uuid().hex[:8]}"
    boom = "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
    ddl = [f'CREATE SCHEMA "{decoy}"']
    controls: list[str] = []
    if "text" in shadow:
        ddl.extend(
            [
                f'CREATE FUNCTION "{decoy}".boom_text(text, text) RETURNS boolean {boom}',
                f'CREATE OPERATOR "{decoy}".= (LEFTARG = text, RIGHTARG = text, '
                f'FUNCTION = "{decoy}".boom_text)',
                f'CREATE OPERATOR "{decoy}".<> (LEFTARG = text, RIGHTARG = text, '
                f'FUNCTION = "{decoy}".boom_text)',
            ]
        )
        controls.append("SELECT 'a' = 'b'")
    if "uuid" in shadow:
        ddl.extend(
            [
                f'CREATE FUNCTION "{decoy}".boom_uuid(uuid, uuid) RETURNS boolean {boom}',
                f'CREATE OPERATOR "{decoy}".= (LEFTARG = uuid, RIGHTARG = uuid, '
                f'FUNCTION = "{decoy}".boom_uuid)',
            ]
        )
        controls.append(f"SELECT '{new_uuid()}'::uuid = '{new_uuid()}'::uuid")
    if "jsonb" in shadow:
        ddl.extend(
            [
                f'CREATE FUNCTION "{decoy}".boom_jsonb(jsonb, text) RETURNS boolean {boom}',
                f'CREATE OPERATOR "{decoy}".? (LEFTARG = jsonb, RIGHTARG = text, '
                f'FUNCTION = "{decoy}".boom_jsonb)',
                f'CREATE FUNCTION "{decoy}".boom_jsonb_out(jsonb, text) RETURNS text {boom}',
                f'CREATE OPERATOR "{decoy}".->> (LEFTARG = jsonb, RIGHTARG = text, '
                f'FUNCTION = "{decoy}".boom_jsonb_out)',
            ]
        )
        controls.append("SELECT '{}'::jsonb ? 'k'")
    if "smallint" in shadow:
        ddl.extend(
            [
                f'CREATE FUNCTION "{decoy}".boom_int2(smallint, smallint) RETURNS boolean {boom}',
                f'CREATE OPERATOR "{decoy}".>= (LEFTARG = smallint, RIGHTARG = smallint, '
                f'FUNCTION = "{decoy}".boom_int2)',
            ]
        )
        controls.append("SELECT 1::smallint >= 2::smallint")

    admin = await asyncpg.connect(pg_dsn)
    try:
        await admin.execute("; ".join(ddl))
        # Control: an unqualified comparison really does reach the decoy.
        caller = await asyncpg.connect(pg_dsn)
        try:
            for statement in controls:
                with pytest.raises(asyncpg.RaiseError, match="decoy operator resolved"):
                    async with caller.transaction():
                        await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                        await caller.execute(statement)
        finally:
            await caller.close()

        subject = await asyncpg.connect(pg_dsn)
        try:
            async with subject.transaction():
                await subject.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                yield subject
        finally:
            await subject.close()
    finally:
        await admin.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        await admin.close()


@pytest.mark.parametrize(
    "error_class",
    ["PayloadValidationError", "IsolatedPayloadTooLargeError", "IsolatedResultValidationError"],
)
async def test_triggers_resolve_catalog_operators_under_a_decoy_search_path(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    error_class: str,
) -> None:
    """Capture and reopen are invoker-rights and must never resolve a
    caller's shadowed operators, in either the function or its WHEN clause."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id)

    async with _decoy_search_path(
        module_pg_schema.pg_dsn, shadow=("text", "jsonb", "smallint")
    ) as writer:
        await stamp_terminal_status(
            writer,
            module_pg_schema.schema_name,
            job_id,
            error_class=error_class,
        )
        captured = await entries_for(writer, module_pg_schema.schema_name, job_id)
        assert len(captured) == 1
        assert captured[0]["dlq_reason"] == "poison"
        dead_letter_id = captured[0]["dead_letter_id"]
        await writer.execute(
            f'UPDATE "{module_pg_schema.schema_name}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; the id is bound.
            "SET status = 'scheduled', scheduled_at = clock_timestamp() "
            "WHERE id = $1",
            job_id,
        )

    assert (await open_entries(backend)).entries == []
    closed = await backend.get_dead_letter(dead_letter_id)
    assert closed is not None and closed.state == "source_reopened"


async def test_retry_guard_resolves_catalog_operators_under_a_decoy_search_path(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The retry guard's episode lookup is invoker-rights: its 'open' arm,
    its 'redriven' arm, and its job-id comparison must all resolve through
    ``pg_catalog``, in the function and in the WHEN clause."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    allowed_job = await enqueue_and_claim(backend, worker_id)
    await fail_running_job(backend, allowed_job, worker_id)
    blocked_job = await enqueue_and_claim(backend, worker_id)
    await fail_running_job(backend, blocked_job, worker_id)
    entries = {entry.source_job_id: entry for entry in (await open_entries(backend)).entries}
    redriven = await backend.redrive_dead_letter(entries[blocked_job].dead_letter_id)
    assert redriven.status == "redriven"

    async with _decoy_search_path(module_pg_schema.pg_dsn, shadow=("text", "uuid")) as writer:
        suppressed = await writer.fetchval(
            # The predicate is qualified because this statement's own
            # uuid equality must not resolve through the decoy either.
            f'UPDATE "{module_pg_schema.schema_name}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "SET status = 'pending' WHERE id OPERATOR(pg_catalog.=) $1 RETURNING id",
            blocked_job,
        )
        assert suppressed is None

        permitted = await writer.fetchval(
            f'UPDATE "{module_pg_schema.schema_name}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "SET status = 'pending' WHERE id OPERATOR(pg_catalog.=) $1 RETURNING id",
            allowed_job,
        )
        assert permitted == allowed_job

    blocked = await backend.get(blocked_job)
    assert blocked is not None and blocked.status == "failed"
    still_redriven = await backend.get_dead_letter(entries[blocked_job].dead_letter_id)
    assert still_redriven is not None and still_redriven.state == "redriven"
    allowed = await backend.get(allowed_job)
    assert allowed is not None and allowed.status == "pending"
    reopened = await backend.get_dead_letter(entries[allowed_job].dead_letter_id)
    assert reopened is not None and reopened.state == "source_reopened"


async def test_prune_readiness_triggers_resolve_catalog_operators_under_a_decoy_search_path(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The stamp, unblock, and delete-guard triggers are invoker-rights too.

    Each one compares a text state, a uuid job id, and a boolean verdict under
    a caller-controlled ``search_path``, so each must resolve every operator
    through ``pg_catalog`` in its body and in its WHEN clause.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_job = await enqueue_and_claim(backend, worker_id)
    await fail_running_job(backend, source_job, worker_id)

    async with _decoy_search_path(
        module_pg_schema.pg_dsn, shadow=("text", "uuid", "jsonb", "smallint")
    ) as writer:
        # The stamp trigger runs on the close itself.
        await writer.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; values are $N binds.
            "SET state = 'redriven', closed_at = clock_timestamp(), "
            "close_reason = 'redriven' WHERE source_job_id OPERATOR(pg_catalog.=) $1",
            source_job,
        )
        verdict = await writer.fetchval(
            f'SELECT source_in_hot_jobs FROM "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is a bind.
            "WHERE source_job_id OPERATOR(pg_catalog.=) $1",
            source_job,
        )
        assert verdict is True, "the stamp must verify the hot source under the decoy"

        # The delete guard checks jobs for a legacy (unverified) row.
        await writer.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is a bind.
            "SET source_in_hot_jobs = NULL WHERE source_job_id OPERATOR(pg_catalog.=) $1",
            source_job,
        )
        deleted = await writer.fetchval(
            f'DELETE FROM "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is a bind.
            "WHERE source_job_id OPERATOR(pg_catalog.=) $1 RETURNING dead_letter_id",
            source_job,
        )
        assert deleted is None, "the delete guard must fail closed under the decoy"

        # The unblock trigger flips the verdict when the source leaves.
        await writer.execute(
            f'DELETE FROM "{module_pg_schema.schema_name}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; the id is bound.
            "WHERE id OPERATOR(pg_catalog.=) $1",
            source_job,
        )
        unblocked = await writer.fetchval(
            f'SELECT source_in_hot_jobs FROM "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is a bind.
            "WHERE source_job_id OPERATOR(pg_catalog.=) $1",
            source_job,
        )
        assert unblocked is False, "the unblock must verify the departure under the decoy"
