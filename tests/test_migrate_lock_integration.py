"""Migration locking: reachable from the CLI, and bounded when contended.

Two defects with one root cause in `migrate.py`'s locking:

* `taskq migrate up` -- the command the README names as *the* deploy step and
  calls idempotent -- called the UNLOCKED `apply_pending`. The lock-protected
  wrapper existed in the same module but was wired only into `ui serve
  --migrate`. Concurrently against a virgin schema, the loser hits the
  pre-initial migration's bare `CREATE TABLE` (no `IF NOT EXISTS`) and
  crash-loops on `DuplicateTableError`.
* The acquire itself was `pg_advisory_lock`, which BLOCKS with no client-side
  bound and no log line. A replica arriving while another holds the lock
  mid-DDL waited indefinitely, blew past its startup probe, was killed,
  restarted, and blocked again -- restart churn stacked on the lock window.
  (The paired unlock three lines below was already bounded, with a comment
  explaining exactly why an unbounded wait is dangerous.)
"""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from taskq import migrate as migrate_mod

pytestmark = pytest.mark.integration


async def test_lock_contention_raises_instead_of_blocking_forever(pg_dsn: str) -> None:
    """A second migrator must fail fast and say why.

    Unguarded, this call blocks until the holder releases -- forever, in the
    wedged-holder case this bound exists for.
    """
    holder = await asyncpg.connect(pg_dsn)
    try:
        await holder.execute(
            "SELECT pg_advisory_lock(hashtextextended($1, 0))",
            migrate_mod.migration_lock_name("lock_contention_test"),
        )  # Why: pinning the exact key the migrator uses for this schema.

        async with asyncio.timeout(20):
            with pytest.raises(SystemExit) as excinfo:
                await migrate_mod.apply_pending_locked(
                    pg_dsn, schema="lock_contention_test", lock_timeout=1.0
                )

        msg = str(excinfo.value)
        assert "another process is applying migrations" in msg
        # Must not be misreported as a broken migration.
        assert "migration failed, aborting startup" not in msg
    finally:
        await holder.execute(
            "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
            migrate_mod.migration_lock_name("lock_contention_test"),
        )
        await holder.close()


async def test_lock_is_released_so_the_next_migrator_proceeds(pg_dsn: str) -> None:
    """The bound must not leak the lock on the failure path."""
    holder = await asyncpg.connect(pg_dsn)
    try:
        await holder.execute(
            "SELECT pg_advisory_lock(hashtextextended($1, 0))",
            migrate_mod.migration_lock_name("lock_release_test"),
        )
        with pytest.raises(SystemExit):
            await migrate_mod.apply_pending_locked(
                pg_dsn, schema="lock_release_test", lock_timeout=1.0
            )
    finally:
        await holder.execute(
            "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
            migrate_mod.migration_lock_name("lock_release_test"),
        )
        await holder.close()

    # Uncontended now: the same call must succeed and actually migrate.
    applied = await migrate_mod.apply_pending_locked(pg_dsn, schema="lock_release_test")
    assert applied, "migrations should have been applied once the lock was free"

    probe = await asyncpg.connect(pg_dsn)
    try:
        exists = await probe.fetchval(
            "SELECT to_regclass('\"lock_release_test\".jobs') IS NOT NULL"
        )
        assert exists is True
        await probe.execute('DROP SCHEMA IF EXISTS "lock_release_test" CASCADE')
    finally:
        await probe.close()


async def test_concurrent_migrations_serialize_rather_than_racing(pg_dsn: str) -> None:
    """Two migrators against a virgin schema: one applies, neither crashes.

    This is the scenario a container platform produces by itself -- two
    replicas, or a retried deploy job. Unlocked, the loser died on
    DuplicateTableError from a bare CREATE TABLE.
    """
    schema = "lock_race_test"
    try:
        results = await asyncio.gather(
            migrate_mod.apply_pending_locked(pg_dsn, schema=schema, lock_timeout=60.0),
            migrate_mod.apply_pending_locked(pg_dsn, schema=schema, lock_timeout=60.0),
            return_exceptions=True,
        )
        for r in results:
            assert not isinstance(r, BaseException), f"a concurrent migrator failed: {r!r}"

        applied_counts = sorted(len(r) for r in results)  # type: ignore[arg-type]  # Why: guarded non-exception above.
        # Exactly one does the work; the other finds nothing pending.
        assert applied_counts[0] == 0, "both migrators applied migrations -- they raced"
        assert applied_counts[1] > 0
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_locked_apply_leaves_the_triage_indexes_valid(pg_dsn: str) -> None:
    """The startup path (``apply_pending_locked``, the one-shot deploy shape
    replicas use) must leave the triage round's five indexes VALID and the
    superseded single-column worker key gone - the same end state the
    unlocked apply pins, proven through the advisory-lock path."""
    schema = "lock_triage_indexes"
    try:
        applied = await migrate_mod.apply_pending_locked(pg_dsn, schema=schema)
        applied_keys = {m.key for m in applied}
        assert {
            "01.00.51_01:pre",
            "01.00.51_02:pre",
            "01.00.51_03:pre",
            "01.00.51_04:pre",
            "01.00.51_05:pre",
            "01.00.51_06:pre",
        } <= applied_keys, sorted(applied_keys)

        probe = await asyncpg.connect(pg_dsn)
        try:
            rows = await probe.fetch(
                """
                SELECT i.relname AS name, ix.indisvalid AS valid
                FROM pg_class i
                JOIN pg_index ix ON ix.indexrelid = i.oid
                JOIN pg_namespace n ON n.oid = i.relnamespace
                WHERE n.nspname = $1 AND i.relname = ANY($2::text[])
                """,
                schema,
                [
                    "jobs_error_class_created_idx",
                    "jobs_archive_error_class_finished_idx",
                    "job_attempts_worker_started_idx",
                    "job_attempts_worker_id_idx",
                    "jobs_error_class_seam_idx",
                    "jobs_archive_error_class_seam_idx",
                ],
            )
        finally:
            await probe.close()

        found = {str(row["name"]): bool(row["valid"]) for row in rows}
        assert set(found) == {
            "jobs_error_class_created_idx",
            "jobs_archive_error_class_finished_idx",
            "job_attempts_worker_started_idx",
            "jobs_error_class_seam_idx",
            "jobs_archive_error_class_seam_idx",
        }, f"triage index inventory: {found}"
        assert all(found.values()), f"a triage index is INVALID after the locked apply: {found}"
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_prune_readiness_round_holds_the_mixed_fleet_window_until_post(pg_dsn: str) -> None:
    """The prune-readiness round's phases are ordered and each is idempotent.

    A schema below 01.00.52 refuses the post-phase index retirement until its
    pre-phase counterpart is applied; the pre phase leaves the superseded
    closed-episode index VALID beside the two new candidate indexes and the
    three readiness triggers enabled; only the post phase retires it.
    """
    schema = "lock_dlq_prune_readiness"
    try:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await migrate_mod.apply_pending(conn, schema=schema, target="01.00.51_06")

            with pytest.raises(
                ValueError,
                match=r"01\.00\.52_05:post cannot be applied before its pre-phase "
                r"counterpart 01\.00\.52_05:pre",
            ):
                await migrate_mod.apply_pending(conn, schema=schema, phase="post")

            await migrate_mod.apply_pending(conn, schema=schema, phase="pre")
            indexes = await conn.fetch(
                """
                SELECT i.relname AS name, ix.indisvalid AS valid
                FROM pg_index ix
                JOIN pg_class i ON i.oid = ix.indexrelid
                JOIN pg_namespace n ON n.oid = i.relnamespace
                WHERE n.nspname = $1 AND i.relname = ANY($2::text[])
                """,
                schema,
                [
                    "dead_letter_entries_closed_ready_prune_idx",
                    "dead_letter_entries_redriven_unverified_prune_idx",
                    "dead_letter_entries_closed_prune_idx",
                ],
            )
            assert {str(row["name"]) for row in indexes} == {
                "dead_letter_entries_closed_ready_prune_idx",
                "dead_letter_entries_redriven_unverified_prune_idx",
                "dead_letter_entries_closed_prune_idx",
            }, (
                "the pre phase must leave the old index standing beside the new "
                f"ones for the rolling-deploy window: {[dict(r) for r in indexes]}"
            )
            assert all(bool(row["valid"]) for row in indexes), [dict(r) for r in indexes]

            triggers = await conn.fetch(
                """
                SELECT t.tgname AS name, t.tgenabled::text AS enabled
                FROM pg_trigger t
                JOIN pg_class c ON c.oid = t.tgrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND t.tgname = ANY($2::text[])
                """,
                schema,
                [
                    "dead_letter_source_deleted_unblock",
                    "dead_letter_redriven_hot_source_stamp",
                    "dead_letter_redriven_hot_delete_guard",
                ],
            )
            assert {str(row["name"]) for row in triggers} == {
                "dead_letter_source_deleted_unblock",
                "dead_letter_redriven_hot_source_stamp",
                "dead_letter_redriven_hot_delete_guard",
            }
            assert all(str(row["enabled"]) == "O" for row in triggers), [dict(r) for r in triggers]

            applied_post = await migrate_mod.apply_pending(conn, schema=schema, phase="post")
            assert "01.00.52_05:post" in {migration.key for migration in applied_post}
            retired = await conn.fetchval(
                """
                SELECT count(*)
                FROM pg_class i
                JOIN pg_namespace n ON n.oid = i.relnamespace
                WHERE n.nspname = $1 AND i.relname = 'dead_letter_entries_closed_prune_idx'
                """,
                schema,
            )
            assert retired == 0, "the post phase retires the superseded prune index"
            assert await migrate_mod.apply_pending(conn, schema=schema, phase="post") == []
        finally:
            await conn.close()
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_locked_apply_installs_the_dead_letter_retry_guard(pg_dsn: str) -> None:
    """The startup path installs 01.00.52_01/_02 cleanly and idempotently:
    the redriven-episode index is VALID and the guard trigger is enabled."""
    schema = "lock_dlq_retry_guard"
    try:
        applied = await migrate_mod.apply_pending_locked(pg_dsn, schema=schema)
        assert {"01.00.52_01:pre", "01.00.52_02:pre"} <= {m.key for m in applied}

        probe = await asyncpg.connect(pg_dsn)
        try:
            index = await probe.fetchrow(
                """
                SELECT ix.indisvalid AS valid, ix.indisready AS ready,
                       pg_get_indexdef(ix.indexrelid) AS ddl
                FROM pg_index ix
                JOIN pg_class i ON i.oid = ix.indexrelid
                JOIN pg_namespace n ON n.oid = i.relnamespace
                WHERE n.nspname = $1
                  AND i.relname = 'dead_letter_entries_redriven_source_idx'
                """,
                schema,
            )
            trigger = await probe.fetchrow(
                """
                SELECT t.tgenabled::text AS enabled
                FROM pg_trigger t
                JOIN pg_class c ON c.oid = t.tgrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = 'jobs'
                  AND t.tgname = 'dead_letter_source_retry_guard'
                """,
                schema,
            )
        finally:
            await probe.close()

        assert index is not None, "the locked apply left no redriven-episode index"
        assert index["valid"] is True and index["ready"] is True
        assert "WHERE (state = 'redriven'::text)" in str(index["ddl"])
        assert trigger is not None, "the locked apply left no retry guard trigger"
        assert trigger["enabled"] == "O"

        rerun = await migrate_mod.apply_pending_locked(pg_dsn, schema=schema)
        assert rerun == []
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def _wait_for_a_waiter(monitor: asyncpg.Connection, relname: str) -> None:
    """Block until some session is queued for a lock on *relname*."""
    async with asyncio.timeout(10):
        while True:
            waiting = await monitor.fetchval(
                """
                SELECT count(*)
                FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE c.relname = $1 AND NOT l.granted
                """,
                relname,
            )
            if waiting:
                return
            await asyncio.sleep(0.02)


async def test_the_child_default_migration_never_locks_the_queue(pg_dsn: str) -> None:
    """``01.00.44_03`` touches only child/workflow tables, never ``jobs``.

    The file sets one ``DEFAULT uuidv7()`` per child/workflow table, each
    taking ACCESS EXCLUSIVE on its table until the file's COMMIT. The queue's
    own default lives in its single-table file (01.00.44_12), so this file
    can never hold a child lock while it queues for ``jobs``: the behavioural
    proof is that with a cold workflow table's lock held by another session
    and the migration parked behind it, an INSERT into ``jobs`` still
    completes under a short ``lock_timeout``.
    """
    schema = "lock_order_jobs_last"
    conn = await asyncpg.connect(pg_dsn)
    holder = await asyncpg.connect(pg_dsn)
    writer = await asyncpg.connect(pg_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_02")

        await holder.execute("BEGIN")
        await holder.execute(f'LOCK TABLE "{schema}".wf_join_fire IN ACCESS EXCLUSIVE MODE')

        migration = asyncio.create_task(
            migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_03")
        )
        await _wait_for_a_waiter(writer, "wf_join_fire")
        assert not migration.done(), "the migration must be parked behind the held lock"

        async with writer.transaction():
            await writer.execute("SET LOCAL lock_timeout = '500ms'")
            await writer.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is this test's own identifier.
                "(id, actor, queue, payload, status, max_attempts, retry_kind) "
                "VALUES (gen_random_uuid(), 'lock_order', 'default', '{}'::jsonb, "
                "'pending', 3, 'transient')"
            )

        await holder.execute("ROLLBACK")
        applied = await asyncio.wait_for(migration, timeout=30)
        assert [m.key for m in applied] == ["01.00.44_03:pre"]
    finally:
        if migration is not None and not migration.done():
            migration.cancel()
        await writer.close()
        await holder.close()
        await conn.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_child_default_migration_follows_the_finalize_ledger_outbox_order(
    pg_dsn: str,
) -> None:
    """The child-default DDL must not invert finalize's ledger → outbox writes.

    A winning terminal writes its claim-owned ledger row and can then insert a
    terminal-effect intent in the same transaction. The migration holds every
    ALTER's ACCESS EXCLUSIVE lock to COMMIT, so taking outbox before ledger
    closes a 40P01 cycle with that real writer even though `jobs` is absent.
    """
    schema = "lock_order_ledger_outbox"
    migrator = await asyncpg.connect(pg_dsn)
    worker = await asyncpg.connect(pg_dsn)
    monitor = await asyncpg.connect(pg_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    try:
        await migrator.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(migrator, schema=schema, target="01.00.44_02")

        async with worker.transaction():
            await worker.execute("SET LOCAL deadlock_timeout = '200ms'")
            await worker.execute(
                f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is this test's own identifier; values are generated or constant.
                "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
                "VALUES (gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), "
                "'step', 1, 1, 'running')"
            )
            migration = asyncio.create_task(
                migrate_mod.apply_pending(migrator, schema=schema, target="01.00.44_03")
            )
            # The migrator is queued behind this transaction's ledger write,
            # before it reaches outbox. Finalize's next outbox insert must not
            # close the cycle (an outbox-first migration would deadlock here).
            await _wait_for_a_waiter(monitor, "wf_step_ledger")
            await worker.execute(
                f'INSERT INTO "{schema}".wf_outbox '  # noqa: S608  # Why: schema is this test's own identifier; values are generated or constant.
                "(id, join_job_id, flow_id, consumer_step_key, bindings) "
                "VALUES (gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), "
                "'next', '{}'::jsonb)"
            )

        applied = await asyncio.wait_for(migration, timeout=30)
        assert [m.key for m in applied] == ["01.00.44_03:pre"]
    finally:
        if migration is not None:
            if not migration.done():
                migration.cancel()
            await asyncio.gather(migration, return_exceptions=True)
        await monitor.close()
        await worker.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_child_lz4_migration_follows_the_attempt_ledger_order(pg_dsn: str) -> None:
    """The child LZ4 DDL must not invert terminal's attempt → ledger writes.

    TERMINAL_MARK_SQL inserts the attempt history before _run_tx1's separate
    claim-owned ledger update. Holding the ledger's ACCESS EXCLUSIVE lock
    while requesting job_attempts therefore deadlocks with that real writer.
    """
    schema = "lock_order_attempt_ledger"
    migrator = await asyncpg.connect(pg_dsn)
    worker = await asyncpg.connect(pg_dsn)
    monitor = await asyncpg.connect(pg_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    try:
        await migrator.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(migrator, schema=schema, target="01.00.44_06")

        async with worker.transaction():
            await worker.execute("SET LOCAL deadlock_timeout = '200ms'")
            job_id = await worker.fetchval(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is this test's own identifier; values are generated or constant.
                "(id, actor, queue, payload, status, max_attempts, retry_kind) "
                "VALUES (gen_random_uuid(), 'lock_order', 'default', '{}'::jsonb, "
                "'running', 3, 'transient') RETURNING id"
            )
            await worker.execute(
                f'INSERT INTO "{schema}".job_attempts (job_id, attempt, started_at) '  # noqa: S608  # Why: schema is this test's own identifier; the job id is bound.
                "VALUES ($1, 1, clock_timestamp())",
                job_id,
            )
            migration = asyncio.create_task(
                migrate_mod.apply_pending(migrator, schema=schema, target="01.00.44_07")
            )
            # The migrator is queued behind this transaction's attempt write,
            # before it reaches the workflow child tables. Terminal's next
            # ledger update must not close the cycle (a ledger-first migration
            # would deadlock here).
            await _wait_for_a_waiter(monitor, "job_attempts")
            await worker.execute(
                f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is this test's own identifier; the job id is bound.
                "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
                "VALUES (gen_random_uuid(), gen_random_uuid(), $1, "
                "'step', 1, 1, 'running')",
                job_id,
            )

        applied = await asyncio.wait_for(migration, timeout=30)
        assert [m.key for m in applied] == ["01.00.44_07:pre"]
    finally:
        if migration is not None:
            if not migration.done():
                migration.cancel()
            await asyncio.gather(migration, return_exceptions=True)
        await monitor.close()
        await worker.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_the_jobs_default_migration_waits_for_no_child_table(pg_dsn: str) -> None:
    """``01.00.44_12`` is single-table: a held child lock cannot park it.

    The queue's default is isolated precisely so its ACCESS EXCLUSIVE is
    acquired with nothing else locked. The behavioural proof: with a workflow
    table's ACCESS EXCLUSIVE held by another session, the file still applies
    under a short ``lock_timeout`` - it never queues behind a child lock it
    would then invert against.
    """
    schema = "lock_order_jobs_alone"
    conn = await asyncpg.connect(pg_dsn)
    holder = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_11")

        await holder.execute("BEGIN")
        await holder.execute(f'LOCK TABLE "{schema}".wf_step_ledger IN ACCESS EXCLUSIVE MODE')

        applied = await asyncio.wait_for(
            migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_12"),
            timeout=30,
        )
        assert [m.key for m in applied] == ["01.00.44_12:pre"]

        default = await conn.fetchval(
            "SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d "
            "JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
            "JOIN pg_class c ON c.oid = d.adrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3",
            schema,
            "jobs",
            "id",
        )
        assert default == "uuidv7()"
        await holder.execute("ROLLBACK")
    finally:
        await holder.close()
        await conn.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_no_deadlock_when_a_worker_holds_jobs_and_needs_a_workflow_table(
    pg_dsn: str,
) -> None:
    """The pg18 round's 40P01 control: jobs first, workflow table second.

    Every live runtime transaction locks ``jobs`` FIRST and a
    child/workflow table SECOND. The migration chain therefore must never
    hold a child/workflow lock while it queues for ``jobs``: the worker would
    hold ``jobs`` and wait for the child, the migrator would hold the child
    and wait for ``jobs``, and PostgreSQL would kill one of them (40P01) - if
    it picks the worker, a live job dies mid-finalize.

    The scenario is the worker's own order, deterministically: a worker
    transaction takes a ``jobs`` row and (once the migrator is inside its
    child-table window) writes ``wf_step_ledger`` before committing. With the
    split files the migrator only ever waits on tables the worker has not
    touched, so both complete; a file that co-transacted ``jobs`` with a
    child table would produce the cycle and this call would raise
    ``DeadlockDetectedError``.
    """
    schema = "lock_order_worker_first"
    conn = await asyncpg.connect(pg_dsn)
    worker = await asyncpg.connect(pg_dsn)
    monitor = await asyncpg.connect(pg_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_04")
        migration_pid = int(await conn.fetchval("SELECT pg_backend_pid()"))

        async with worker.transaction():
            await worker.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is this test's own identifier.
                "(id, actor, queue, payload, status, max_attempts, retry_kind) "
                "VALUES (gen_random_uuid(), 'lock_order', 'default', '{}'::jsonb, "
                "'pending', 3, 'transient')"
            )
            migration = asyncio.create_task(
                migrate_mod.apply_pending(conn, schema=schema, target="01.00.44_12")
            )
            # Gate: the migrator is either inside its child-table window
            # (holding ACCESS EXCLUSIVE on one of them) or waiting for this
            # worker's transaction - the two states in which the worker's
            # next write is the interesting one. Bounded, never a sleep.
            await _wait_for_migration_window(monitor, schema, migration, migration_pid)
            await worker.execute(
                f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is this test's own identifier.
                "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
                "VALUES (gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), "
                "'step', 1, 1, 'running')"
            )

        applied = await asyncio.wait_for(migration, timeout=30)
        assert [m.key for m in applied] == [
            "01.00.44_05:pre",
            "01.00.44_06:pre",
            "01.00.44_07:pre",
            "01.00.44_08:pre",
            "01.00.44_09:pre",
            "01.00.44_10:pre",
            "01.00.44_11:pre",
            "01.00.44_12:pre",
        ]
        assert (
            await conn.fetchval(f'SELECT count(*) FROM "{schema}".wf_step_ledger')  # noqa: S608  # Why: schema is this test's own identifier; no caller input.
            == 1
        )
    except (
        asyncpg.exceptions.DeadlockDetectedError
    ) as exc:  # pragma: no cover - the contract under test
        pytest.fail(
            "the migration chain deadlocked with a worker transaction holding "
            f"jobs and requesting a workflow table: {exc}"
        )
    finally:
        if migration is not None and not migration.done():
            migration.cancel()
        await monitor.close()
        await worker.close()
        await conn.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_archive_write_reaches_archive_before_event_cascade(pg_dsn: str) -> None:
    """The real archive statement takes its archive lock before the event
    cascade, which is the ordering the LZ4 migration must preserve."""
    from datetime import timedelta

    from taskq.worker._leader_shared import _ARCHIVE_CTE_SQL

    schema = "lock_order_actual_archive"
    writer = await asyncpg.connect(pg_dsn)
    holder = await asyncpg.connect(pg_dsn)
    monitor = await asyncpg.connect(pg_dsn)
    write: asyncio.Task[str] | None = None
    try:
        await writer.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(writer, schema=schema)
        job_id = await writer.fetchval(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is this test's own identifier; values are $-bound.
            "(id, actor, queue, payload, status, max_attempts, retry_kind, finished_at) "
            "VALUES (gen_random_uuid(), 'archive', 'default', '{}'::jsonb, 'succeeded', "
            "3, 'transient', clock_timestamp() - interval '2 days') RETURNING id"
        )
        await writer.execute(
            f'INSERT INTO "{schema}".job_attempts (job_id, attempt, started_at) '  # noqa: S608  # Why: schema is this test's own identifier; values are $-bound.
            "VALUES ($1, 1, clock_timestamp() - interval '1 day')",
            job_id,
        )
        await writer.execute(
            f'INSERT INTO "{schema}".job_events (job_id, kind, detail) '  # noqa: S608  # Why: schema is this test's own identifier; values are $-bound.
            "VALUES ($1, 'state_change', '{}'::jsonb)",
            job_id,
        )
        writer_pid = int(await writer.fetchval("SELECT pg_backend_pid()"))

        await holder.execute("BEGIN")
        await holder.execute(f'LOCK TABLE "{schema}".jobs_archive IN ACCESS EXCLUSIVE MODE')
        write = asyncio.create_task(
            writer.execute(
                _ARCHIVE_CTE_SQL.format(schema=schema),
                "succeeded",
                timedelta(days=365),
                [job_id],
                timedelta(days=1),
            )
        )
        await _wait_for_a_waiter(monitor, "jobs_archive")
        event_locks = await monitor.fetchval(
            """
            SELECT count(*)
            FROM pg_locks l
            JOIN pg_class c ON c.oid = l.relation
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE l.pid = $1 AND n.nspname = $2
              AND c.relname = 'job_events' AND l.granted
            """,
            writer_pid,
            schema,
        )
        assert event_locks == 0, (
            "the archive writer reached the event cascade before jobs_archive; "
            "the migration's table order does not match the real statement"
        )
        await holder.execute("ROLLBACK")
        await asyncio.wait_for(write, timeout=30)
    finally:
        if write is not None and not write.done():
            write.cancel()
        await monitor.close()
        await holder.close()
        await writer.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_hypertable_lz4_follows_the_archive_writer_lock_order(
    pg_dsn: str,
) -> None:
    """``01.00.44_09`` must not invert the prune's archive→event order.

    The archive write takes RowExclusive on ``jobs_archive`` and
    ``job_attempts_archive`` before its live-row delete cascades to
    ``job_events``. The migration holds each ALTER's AccessExclusive lock to
    COMMIT, so taking ``job_events`` first and then requesting an archive
    table closes a 40P01 cycle with that writer. The two sessions below take
    exactly those locks in exactly that order; both must be able to finish.
    """
    schema = "lock_order_archive_events"
    migrator = await asyncpg.connect(pg_dsn)
    archive_writer = await asyncpg.connect(pg_dsn)
    monitor = await asyncpg.connect(pg_dsn)
    migration: asyncio.Task[list[migrate_mod.Migration]] | None = None
    try:
        await migrator.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(migrator, schema=schema, target="01.00.44_08")

        async with archive_writer.transaction():
            await archive_writer.execute("SET LOCAL deadlock_timeout = '200ms'")
            await archive_writer.execute(
                f'LOCK TABLE "{schema}".jobs_archive IN ROW EXCLUSIVE MODE'
            )
            await archive_writer.execute(
                f'LOCK TABLE "{schema}".job_attempts_archive IN ROW EXCLUSIVE MODE'
            )
            migration = asyncio.create_task(
                migrate_mod.apply_pending(migrator, schema=schema, target="01.00.44_09")
            )
            await _wait_for_a_waiter(monitor, "jobs_archive")
            await archive_writer.execute(f'LOCK TABLE "{schema}".job_events IN ROW EXCLUSIVE MODE')

        applied = await asyncio.wait_for(migration, timeout=30)
        assert [m.key for m in applied] == ["01.00.44_09:pre"]
    except asyncpg.exceptions.DeadlockDetectedError as exc:
        pytest.fail(f"the hypertable LZ4 migration deadlocked with the archive writer: {exc}")
    finally:
        if migration is not None:
            if not migration.done():
                migration.cancel()
            elif not migration.cancelled():
                migration.exception()
        await monitor.close()
        await archive_writer.close()
        await migrator.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def _wait_for_migration_window(
    monitor: asyncpg.Connection,
    schema: str,
    migration: asyncio.Task[list[migrate_mod.Migration]],
    migration_pid: int,
) -> None:
    """Block until the migration holds a child-table ACCESS EXCLUSIVE lock,
    queues on a lock, or completes.

    The first two are the states in which this test's next worker write is
    meaningful; completion means no deadlock is reachable from here. The
    waiting leg is scoped to the MIGRATION's own backend, so an unrelated
    waiter on the shared instance cannot stand in for it. Bounded so a wedged
    migration fails the test instead of hanging it.
    """
    async with asyncio.timeout(20):
        while not migration.done():
            held = await monitor.fetchval(
                """
                SELECT count(*)
                FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND l.mode = 'AccessExclusiveLock'
                  AND l.granted
                  AND c.relname IN ('wf_step_ledger', 'wf_signals', 'wf_outbox',
                                    'wf_node_stream', 'wf_step_cache', 'job_attempts')
                """,
                schema,
            )
            waiting = await monitor.fetchval(
                """
                SELECT count(*)
                FROM pg_locks
                WHERE NOT granted AND pid = $1
                """,
                migration_pid,
            )
            if held or waiting:
                return
            await asyncio.sleep(0.02)


class _GrantThenStallConn:
    """Delegating wrapper over a real ``asyncpg.Connection`` whose try-lock
    probe grants the session advisory lock server-side and then stalls in the
    same statement until cancelled or timed out."""

    _GRANT_THEN_STALL_SQL = "SELECT pg_try_advisory_lock(hashtextextended($1, 0)), pg_sleep(5)"

    def __init__(
        self,
        conn: asyncpg.Connection,
        *,
        pause_rollback: bool = False,
    ) -> None:
        self._conn = conn
        self._pause_rollback = pause_rollback
        self.probe_started = asyncio.Event()
        self.rollback_entered = asyncio.Event()
        self.allow_rollback = asyncio.Event()

    def is_closed(self) -> bool:
        return self._conn.is_closed()

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def get_server_pid(self) -> int:
        return self._conn.get_server_pid()

    def get_server_version(self) -> object:
        return self._conn.get_server_version()

    async def execute(self, sql: str, *args: object) -> str:
        if self._pause_rollback and sql.startswith("ROLLBACK TO SAVEPOINT"):
            self.rollback_entered.set()
            await self.allow_rollback.wait()
        return await self._conn.execute(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            self.probe_started.set()
            return await self._conn.fetchval(self._GRANT_THEN_STALL_SQL, *args)
        return await self._conn.fetchval(sql, *args)


@pytest.mark.parametrize("tx_style", ["raw_begin", "managed_transaction"])
async def test_abandoned_probe_timeout_in_caller_transaction_releases_lock_and_preserves_tx(
    pg_dsn: str,
    tx_style: str,
) -> None:
    """When a caller-owned connection arrives already inside an open
    transaction (raw ``BEGIN`` or ``conn.transaction()``) and an in-flight
    ``pg_try_advisory_lock`` probe is granted server-side before hitting the
    deadline, savepoint rollback clears ``25P02`` so the compensating unlock
    releases the session lock and preserves the caller's outer transaction."""
    schema = f"lock_strand_timeout_{tx_style}"
    lock_name = migrate_mod.migration_lock_name(schema)
    try_sql = "SELECT pg_try_advisory_lock(hashtextextended($1, 0))"

    owner = await asyncpg.connect(pg_dsn)
    rival = await asyncpg.connect(pg_dsn)
    managed_tx = owner.transaction() if tx_style == "managed_transaction" else None
    try:
        if managed_tx is not None:
            await managed_tx.start()
        else:
            await owner.execute("BEGIN")
        await owner.execute("CREATE TEMP TABLE caller_work (id int) ON COMMIT DROP")
        await owner.execute("INSERT INTO caller_work VALUES (42)")

        conn = _GrantThenStallConn(owner)
        with pytest.raises(SystemExit, match="another process is applying migrations"):
            async with migrate_mod.migration_advisory_lock(
                conn,  # type: ignore[arg-type]  # Why: delegating wrapper over a real asyncpg.Connection.
                0.2,
                schema=schema,
            ):
                pytest.fail("the body must never run when acquisition timed out")

        acquired_by_rival = await rival.fetchval(try_sql, lock_name)
        assert acquired_by_rival is True, (
            "abandoned in-flight probe granted server-side must be released even "
            "when the caller-owned connection arrived inside a transaction"
        )
        await rival.fetchval("SELECT pg_advisory_unlock_all()")

        assert owner.is_in_transaction() is True
        assert await owner.fetchval("SELECT id FROM caller_work") == 42
        if managed_tx is not None:
            await managed_tx.rollback()
        else:
            await owner.execute("ROLLBACK")
    finally:
        await owner.close()
        await rival.close()


async def test_abandoned_probe_double_cancel_in_caller_transaction_releases_lock_and_preserves_tx(
    pg_dsn: str,
) -> None:
    """Double cancellation while recovering a savepoint-scoped abandoned
    ``pg_try_advisory_lock`` probe inside a caller transaction still rolls back
    the savepoint, releases the session advisory lock, and leaves the outer
    transaction usable."""
    schema = "lock_strand_double_cancel"
    lock_name = migrate_mod.migration_lock_name(schema)
    try_sql = "SELECT pg_try_advisory_lock(hashtextextended($1, 0))"

    owner = await asyncpg.connect(pg_dsn)
    rival = await asyncpg.connect(pg_dsn)
    try:
        owner_pid = owner.get_server_pid()
        async with owner.transaction():
            await owner.execute("CREATE TEMP TABLE caller_work (id int) ON COMMIT DROP")
            await owner.execute("INSERT INTO caller_work VALUES (42)")

            conn = _GrantThenStallConn(owner, pause_rollback=True)

            async def _acquire() -> None:
                async with migrate_mod.migration_advisory_lock(
                    conn,  # type: ignore[arg-type]  # Why: delegating wrapper over a real asyncpg.Connection.
                    60.0,
                    schema=schema,
                ):
                    pytest.fail("the body must never run when acquisition is cancelled")

            task = asyncio.create_task(_acquire())
            await asyncio.wait_for(conn.probe_started.wait(), timeout=5.0)
            # Wait deterministically until PostgreSQL reports the advisory lock granted on owner.
            async with asyncio.timeout(5.0):
                while True:
                    granted = await rival.fetchval(
                        "SELECT count(*) FROM pg_locks "
                        "WHERE pid = $1 AND locktype = 'advisory' AND granted",
                        owner_pid,
                    )
                    if granted:
                        break
                    await asyncio.sleep(0.01)

            task.cancel()
            await asyncio.wait_for(conn.rollback_entered.wait(), timeout=5.0)
            # Second cancellation arrives mid-savepoint rollback.
            task.cancel()
            await asyncio.sleep(0)
            conn.allow_rollback.set()

            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=5.0)

            acquired_by_rival = await rival.fetchval(try_sql, lock_name)
            assert acquired_by_rival is True, (
                "double-cancelled abandoned probe inside a caller transaction must "
                "still release the session advisory lock"
            )
            await rival.fetchval("SELECT pg_advisory_unlock_all()")

            assert owner.is_in_transaction() is True
            assert await owner.fetchval("SELECT id FROM caller_work") == 42
    finally:
        await owner.close()
        await rival.close()
