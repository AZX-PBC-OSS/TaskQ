# ruff: noqa: S608  # Why: schema is a fixed test identifier, every value is $-bound.
"""Upgrade-path attack: the hypertable flag cycle with WORK IN the MIDDLE.

The pinned flag shapes (``tests/test_timescaledb_hypertables.py``) cover
conversion, re-enable convergence, and both engines' prune agreement.
The shape production actually walks when an operator flips the flag
mid-life has work landing between the flips:

    flag ON → jobs archived (real prunes into hypertable chunks)
    → flag off → more prunes (the vanilla statements now run against
      tables that are still hypertables, the conversion is forward-only)
    → a re-pended ghost whose archive row already exists (the fold guard
      under the off phase) → flag ON again.

Nothing may be orphaned across the whole cycle: every pruned live row
holds exactly one archive row with its attempts, the fold guard converges
the ghost instead of wedging, the migration ledger's checksums stay
intact (no hypertable DDL ever touches it), and the final re-enable
converges (no re-conversion, no duplicate policies).
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from taskq.migrate import (
    apply_pending,
    checksum_drifts,
    discover,
    list_applied,
    list_invalid_indexes,
)
from taskq.settings import WorkerSettings
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.pg import create_pending_job
from taskq.timescale import enable_hypertables
from taskq.worker._leader_shared import prune_terminal_jobs

pytestmark = pytest.mark.integration

_TIMESCALE_IMAGE = (
    os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or "timescale/timescaledb:2.32.1-pg18"
)
_AGED = datetime.now(UTC) - timedelta(hours=6)


@pytest.fixture(scope="module")
def flip_dsn() -> Iterator[str]:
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
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture
async def flip_conn(flip_dsn: str) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(flip_dsn)
    try:
        yield conn
    finally:
        await conn.close()


def _settings(dsn: str, schema: str, *, hypertables: bool) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_TIMESCALEDB_HYPERTABLES": "true" if hypertables else "false",
            "TASKQ_ARCHIVE_RETENTION_PERIOD": "172800s",  # 2 days
            "TASKQ_EVENT_RETENTION_PERIOD": "86400s",  # 1 day
        }
    )


async def _defer_policy_jobs(conn: asyncpg.Connection, schema: str) -> None:
    """Push every TimescaleDB policy job's next run to the far future.

    ``enable_hypertables`` registers retention and compression policies with a
    ~now ``next_start``, so a background policy run can collide with migration
    DDL such as ``CREATE INDEX CONCURRENTLY`` and deadlock. Deferring the
    whole ``policy%`` family keeps the scheduler off the test's clock.
    """
    next_start = datetime.now(UTC) + timedelta(days=3650)
    rows = await conn.fetch(
        "SELECT job_id FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name LIKE 'policy%'",
        schema,
    )
    for row in rows:
        await conn.execute(
            "SELECT alter_job($1, next_start => $2::timestamptz)",
            row["job_id"],
            next_start,
        )


async def _seed_terminal_job(
    conn: asyncpg.Connection, schema: str, *, with_attempt: bool = True
) -> object:
    jid = await create_pending_job(conn, schema, scheduled_at=_AGED)
    await conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'succeeded', "
        "finished_at = clock_timestamp() - interval '6 hours' WHERE id = $1",
        jid,
    )
    if with_attempt:
        await conn.execute(
            f'INSERT INTO "{schema}".job_attempts (job_id, attempt, started_at, '
            "finished_at, outcome) VALUES ($1, 1, clock_timestamp() - interval '6 hours', "
            "clock_timestamp() - interval '6 hours', 'succeeded')",
            jid,
        )
    return jid


async def _counts(conn: asyncpg.Connection, schema: str, table: str) -> int:
    return int(await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"'))


async def test_flag_flip_cycle_with_work_in_the_middle(
    flip_dsn: str, flip_conn: asyncpg.Connection
) -> None:
    conn = flip_conn
    schema = "atk_flip_cycle"
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)

    # ── Phase 1: flag on, convert, archive real jobs ──
    on = await enable_hypertables(
        conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
    )
    await _defer_policy_jobs(conn, schema)
    assert set(on.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
    for _ in range(4):
        await _seed_terminal_job(conn, schema)
    pruned = await prune_terminal_jobs(
        conn,
        retention_per_status={"succeeded": timedelta(hours=1)},
        archive_retention=timedelta(days=30),
        schema=schema,
    )
    assert pruned.total_deleted == 4
    assert await _counts(conn, schema, "jobs") == 0
    assert await _counts(conn, schema, "jobs_archive") == 4
    assert await _counts(conn, schema, "job_attempts_archive") == 4, (
        "each phase-1 job's attempt must ride into the hypertable archive"
    )

    # ── Phase 2: flag off. The conversion is forward-only: the tables are
    # still hypertables, and the vanilla prune statements must keep
    # landing on them.
    for _ in range(3):
        await _seed_terminal_job(conn, schema)
    pruned2 = await prune_terminal_jobs(
        conn,
        retention_per_status={"succeeded": timedelta(hours=1)},
        archive_retention=timedelta(days=30),
        schema=schema,
    )
    assert pruned2.total_deleted == 3
    assert await _counts(conn, schema, "jobs") == 0
    assert await _counts(conn, schema, "jobs_archive") == 7, (
        "the off-phase prunes must archive into the still-hypertable tables"
    )
    assert await _counts(conn, schema, "job_attempts_archive") == 7

    # ── Phase 3 (still off): the fold guard against chunk residue. A
    # re-pended job whose id already holds an archive row re-enters the
    # prune; the guard must fold it (the standing archive row wins, the
    # live row is removed) instead of wedging on uniqueness.
    ghost = await _seed_terminal_job(conn, schema)
    await conn.execute(
        f'INSERT INTO "{schema}".jobs_archive '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, "
        "scheduled_at, schedule_to_close, finished_at, archived_at, expire_at) "
        f"SELECT id, actor, queue, payload, max_attempts, retry_kind, status, "
        "scheduled_at, schedule_to_close, finished_at, clock_timestamp(), "
        "clock_timestamp() + interval '30 days' "
        f'FROM "{schema}".jobs WHERE id = $1',
        ghost,
    )
    pruned3 = await prune_terminal_jobs(
        conn,
        retention_per_status={"succeeded": timedelta(hours=1)},
        archive_retention=timedelta(days=30),
        schema=schema,
    )
    assert pruned3.total_deleted == 1, "the ghost must leave the live table either way"
    archive_dups = await conn.fetchval(
        f'SELECT count(*) FROM (SELECT id FROM "{schema}".jobs_archive '
        "GROUP BY id, finished_at HAVING count(*) > 1) d"
    )
    assert archive_dups == 0, "the fold must not write a second archive row"
    assert await _counts(conn, schema, "jobs") == 0
    ghost_attempt_archived = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts_archive a WHERE a.job_id = $1',
        ghost,
    )
    assert ghost_attempt_archived == 0, (
        "the fold's documented edge (the standing archive row is the "
        "pre-retry version; the folded job's post-retry attempts are "
        "lost with the live row's cascade) must hold identically on the "
        "still-hypertable shape"
    )
    orphan_attempts = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts_archive a '
        f'WHERE NOT EXISTS (SELECT 1 FROM "{schema}".jobs_archive j WHERE j.id = a.job_id)'
    )
    assert orphan_attempts == 0, (
        "every archived attempt's parent archive row must exist after the cycle"
    )

    # ── Phase 4: flag on again. Already-hypertable tables must skip
    # conversion, policies must not duplicate, and the schema keeps
    # serving.
    again = await enable_hypertables(
        conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
    )
    await _defer_policy_jobs(conn, schema)
    assert again.converted == (), "a converted schema must not re-convert"
    n_policies = await conn.fetchval(
        "SELECT count(*) FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
        schema,
    )
    assert n_policies == 3, "the flip cycle must not duplicate retention policies"

    # ── Whole-cycle integrity ──
    assert await list_invalid_indexes(conn, schema) == []
    assert await checksum_drifts(conn, schema=schema) == {}
    assert await list_applied(conn, schema) == {m.key for m in discover()}
    # Every live-side artifact is gone; the archive holds exactly the
    # pruned population (4 + 3 prunes + the folded ghost's standing row).
    assert await _counts(conn, schema, "job_events") == 0, (
        "pruned jobs' events ride the cascade away; none may be orphaned"
    )
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_preconverted_job_events_receives_storage_tuning_on_parent_and_chunks(
    flip_dsn: str, flip_conn: asyncpg.Connection
) -> None:
    """An existing hypertable must take 01.00.44_04 on its parent AND chunks.

    Fresh deploys tune ``job_events`` before conversion. The production
    upgrade order is the reverse: a schema already converted by an earlier
    release applies the tuning to an existing hypertable with existing
    chunks. Tuning only the parent would leave the actual event storage on
    the old autovacuum and truncation behavior.
    """
    conn = flip_conn
    schema = "atk_flip_pg18_storage"
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    try:
        await apply_pending(conn, schema=schema, target="01.00.43_01")
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
        )
        await _defer_policy_jobs(conn, schema)
        job_id = await create_pending_job(conn, schema)
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, kind, detail) '
            "VALUES ($1, 'progress', '{}'::jsonb)",
            job_id,
        )
        chunks_before = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'job_events'",
            schema,
        )
        assert chunks_before > 0, "the upgrade fixture must own a pre-existing event chunk"

        applied = await apply_pending(conn, schema=schema, target="01.00.44_04")

        assert [m.key for m in applied] == [
            "01.00.44_01:pre",
            "01.00.44_02:pre",
            "01.00.44_03:pre",
            "01.00.44_04:pre",
        ]
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
            == 1
        )
        rows = await conn.fetch(
            """
            SELECT c.relname, c.reloptions
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.oid = $1::regclass
               OR c.oid IN (
                   SELECT chunk.oid
                   FROM timescaledb_information.chunks info
                   JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema
                   JOIN pg_class chunk
                     ON chunk.relnamespace = chunk_ns.oid
                    AND chunk.relname = info.chunk_name
                   WHERE info.hypertable_schema = $2
                     AND info.hypertable_name = 'job_events'
               )
            """,
            f'"{schema}".job_events',
            schema,
        )
        expected = {
            "autovacuum_vacuum_insert_scale_factor=0.05",
            "autovacuum_vacuum_max_threshold=500000",
            "vacuum_truncate=false",
        }
        assert len(rows) == chunks_before + 1
        for row in rows:
            assert expected <= set(row["reloptions"] or ()), (
                f"{row['relname']} did not inherit the event-table tuning: {row['reloptions']}"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_converted_chunks_inherit_the_tuning_applied_before_conversion(
    flip_dsn: str, flip_conn: asyncpg.Connection
) -> None:
    """The fresh-deploy order: migrations first, hypertable conversion after.

    TimescaleDB propagates a hypertable's reloptions to chunks it creates, so
    ``01.00.44_04`` applied before ``enable_hypertables`` must reach the chunks
    the conversion then makes - not only the parent. The other order (a
    pre-converted hypertable taking the tuning) is pinned by
    ``test_preconverted_job_events_receives_storage_tuning_on_parent_and_chunks``;
    together they prove the propagation in both directions.
    """
    conn = flip_conn
    schema = "atk_flip_pg18_fresh_order"
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    try:
        await apply_pending(conn, schema=schema)
        job_id = await create_pending_job(conn, schema)
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, kind, detail) '
            "VALUES ($1, 'progress', '{}'::jsonb)",
            job_id,
        )
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
        )
        await _defer_policy_jobs(conn, schema)
        chunks = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'job_events'",
            schema,
        )
        assert chunks > 0, "the conversion must have created at least one chunk"

        rows = await conn.fetch(
            """
            SELECT chunk.relname, chunk.reloptions
            FROM timescaledb_information.chunks info
            JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema
            JOIN pg_class chunk
              ON chunk.relnamespace = chunk_ns.oid
             AND chunk.relname = info.chunk_name
            WHERE info.hypertable_schema = $1 AND info.hypertable_name = 'job_events'
            """,
            schema,
        )
        expected = {
            "autovacuum_vacuum_insert_scale_factor=0.05",
            "autovacuum_vacuum_max_threshold=500000",
            "vacuum_truncate=false",
        }
        assert len(rows) == chunks
        for row in rows:
            assert expected <= set(row["reloptions"] or ()), (
                f"{row['relname']} did not inherit the tuning the parent carried "
                f"before conversion: {row['reloptions']}"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_preconverted_hypertables_take_the_pg18_tuning_lz4_and_index_drop(
    flip_dsn: str, flip_conn: asyncpg.Connection
) -> None:
    """The production upgrade order for the pg18 round: already-hypertabled
    archive/event tables, then 01.00.44_05..12.

    The chunk-walking files must reach parent AND chunks on an existing
    hypertable: 01.00.44_06's archive reloptions, 01.00.44_09's lz4 columns,
    and 01.00.44_11's index drop. A file that only touched the parent would
    leave the actual storage on the old behaviour (or leave every chunk's
    copy of the dropped index paying write amplification).
    """
    conn = flip_conn
    schema = "atk_flip_pg18_round"
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    try:
        await apply_pending(conn, schema=schema, target="01.00.43_01")
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
        )
        await _defer_policy_jobs(conn, schema)
        # One chunk per hypertable so the chunk-walking files have work to do.
        job_id = await create_pending_job(conn, schema)
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, kind, detail) '
            "VALUES ($1, 'progress', '{}'::jsonb)",
            job_id,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs_archive '
            "(id, actor, queue, payload, max_attempts, retry_kind, status, "
            "scheduled_at, finished_at, expire_at) "
            "VALUES ($1, 'ops', 'default', '{}'::jsonb, 3, 'transient', "
            "'succeeded', clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '1 hour', clock_timestamp() + interval '1 day')",
            job_id,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_attempts_archive '
            "(job_id, attempt, started_at, finished_at) "
            "VALUES ($1, 1, clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '1 hour')",
            job_id,
        )

        applied = await apply_pending(conn, schema=schema)
        # The whole round applies on the pre-converted shape. The chain's exact
        # inventory is pinned by the capability guard; here the claim is that
        # these files run at all on an existing hypertable schema.
        applied_keys = {m.key for m in applied}
        assert {
            "01.00.44_06:pre",
            "01.00.44_09:pre",
            "01.00.44_10:pre",
            "01.00.44_11:pre",
        } <= applied_keys, sorted(applied_keys)

        chunk_relations = await conn.fetch(
            """
            SELECT info.hypertable_name, chunk.relname AS chunk_name, chunk.oid AS chunk_oid
            FROM timescaledb_information.chunks info
            JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema
            JOIN pg_class chunk
              ON chunk.relnamespace = chunk_ns.oid
             AND chunk.relname = info.chunk_name
            WHERE info.hypertable_schema = $1
            """,
            schema,
        )
        assert {r["hypertable_name"] for r in chunk_relations} == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }

        # 01.00.44_06: the archive tuning reached every chunk.
        archive_expected = {
            "autovacuum_vacuum_insert_scale_factor=0.05",
            "autovacuum_vacuum_threshold=500",
            "autovacuum_vacuum_max_threshold=200000",
            "vacuum_truncate=false",
        }
        for hypertable in ("jobs_archive", "job_attempts_archive"):
            rows = await conn.fetch(
                """
                SELECT c.relname, c.reloptions
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE c.oid = $1::regclass
                   OR c.oid IN (
                       SELECT chunk.oid
                       FROM timescaledb_information.chunks info
                       JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema
                       JOIN pg_class chunk
                         ON chunk.relnamespace = chunk_ns.oid
                        AND chunk.relname = info.chunk_name
                       WHERE info.hypertable_schema = $2
                         AND info.hypertable_name = $3
                   )
                """,
                f'"{schema}".{hypertable}',
                schema,
                hypertable,
            )
            assert rows, hypertable
            for row in rows:
                assert archive_expected <= set(row["reloptions"] or ()), (
                    f"{hypertable}.{row['relname']} did not take the archive tuning: "
                    f"{row['reloptions']}"
                )

        # 01.00.44_11: the per-job archive index is gone from parent AND chunks.
        surviving = await conn.fetchval(
            """
            SELECT count(*)
            FROM pg_index i
            JOIN pg_class idx ON idx.oid = i.indexrelid
            JOIN pg_namespace n ON n.oid = idx.relnamespace
            WHERE idx.relname LIKE 'job_attempts_archive_job_id_idx%%'
              AND (
                  n.nspname = $1
                  OR i.indrelid IN (
                      SELECT chunk.oid
                      FROM timescaledb_information.chunks info
                      JOIN pg_namespace chunk_ns ON chunk_ns.nspname = info.chunk_schema
                      JOIN pg_class chunk
                        ON chunk.relnamespace = chunk_ns.oid
                       AND chunk.relname = info.chunk_name
                      WHERE info.hypertable_schema = $1
                        AND info.hypertable_name = 'job_attempts_archive'
                  )
              )
            """,
            schema,
        )
        assert surviving == 0, "a chunk still carries the dropped per-job archive index"

        # 01.00.44_09: lz4 reached the hypertable columns on parent and chunks.
        lz4_available = await conn.fetchval(
            "SELECT 'lz4' = ANY(enumvals) FROM pg_catalog.pg_settings "
            "WHERE name = 'default_toast_compression'"
        )
        if lz4_available:
            lz4_columns = {
                "jobs_archive": (
                    "payload",
                    "result",
                    "progress_state",
                    "error_traceback",
                    "metadata",
                ),
                "job_attempts_archive": ("error_traceback", "error_message", "metadata"),
                "job_events": ("detail",),
            }
            for hypertable, columns in lz4_columns.items():
                compressed = await conn.fetch(
                    """
                    SELECT c.relname, a.attname, a.attcompression
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    WHERE a.attnum > 0
                      AND NOT a.attisdropped
                      AND a.attname = ANY($4::text[])
                      AND (
                          c.oid = $1::regclass
                          OR c.oid IN (
                              SELECT chunk.oid
                              FROM timescaledb_information.chunks info
                              JOIN pg_namespace chunk_ns
                                ON chunk_ns.nspname = info.chunk_schema
                              JOIN pg_class chunk
                                ON chunk.relnamespace = chunk_ns.oid
                               AND chunk.relname = info.chunk_name
                              WHERE info.hypertable_schema = $2
                                AND info.hypertable_name = $3
                          )
                      )
                    """,
                    f'"{schema}".{hypertable}',
                    schema,
                    hypertable,
                    list(columns),
                )
                relation_names = {hypertable} | {
                    str(row["chunk_name"])
                    for row in chunk_relations
                    if row["hypertable_name"] == hypertable
                }
                expected = {(relation, column) for relation in relation_names for column in columns}
                actual = {
                    (str(row["relname"]), str(row["attname"])): row["attcompression"]
                    for row in compressed
                }
                assert set(actual) == expected, (
                    f"{hypertable}'s parent/chunk LZ4 column set differs: "
                    f"missing={sorted(expected - set(actual))}, "
                    f"unexpected={sorted(set(actual) - expected)}"
                )
                for (relation, column), compression in actual.items():
                    # ``attcompression`` is a "char" column: asyncpg hands it
                    # back as one byte; 'l' = lz4, 'p' = pglz, '' = default.
                    assert compression == b"l", (
                        f"{relation}.{column} is {compression!r}, not lz4 ('l')"
                    )

        # The TimescaleDB unique key (job_id, attempt, started_at) must serve
        # the same per-job read after the parent/chunk index drop. Execute the
        # production read with buffer accounting: a parent-only proof would
        # miss a chunk that fell back to a sequential scan. A bitmap scan may
        # still sort the small per-job result; the dropped key's required
        # property is the unique-key seek, not order preservation.
        from taskq.backend._sql_templates import render as render_backend_sql

        plan_rows = await conn.fetch(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
            + render_backend_sql(schema).get_archived_attempts,
            job_id,
        )
        document = plan_rows[0][0]
        parsed = json.loads(document) if isinstance(document, str) else document
        stack = [parsed[0]["Plan"]]
        nodes = []
        while stack:
            node = stack.pop()
            nodes.append(node)
            stack.extend(node.get("Plans", []))
        archive_nodes = [
            node
            for node in nodes
            if node.get("Relation Name") == "job_attempts_archive"
            or str(node.get("Relation Name", "")).startswith("_hyper_")
        ]
        assert archive_nodes, f"the archive read touched no hypertable relation: {nodes!r}"
        assert all(node.get("Node Type") != "Seq Scan" for node in archive_nodes), nodes
        assert any(
            str(node.get("Index Name", "")).endswith(
                "job_attempts_archive_job_attempt_started_at_uniq"
            )
            for node in nodes
        ), f"the TimescaleDB unique key did not serve the archive read: {nodes!r}"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_preconverted_jobs_archive_takes_the_error_class_triage_index(
    flip_dsn: str, flip_conn: asyncpg.Connection
) -> None:
    """The triage round's production upgrade order: jobs_archive is already a
    hypertable, with a compressed chunk, when 01.00.51_02 and _06 run. A
    bundled transactional CREATE INDEX must land on the parent and every
    chunk (TimescaleDB rejects the concurrent form on a hypertable), and
    01.00.51_04 must retire the single-column worker key from the plain
    job_attempts table."""
    conn = flip_conn
    schema = "atk_flip_triage_index"
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    try:
        await apply_pending(conn, schema=schema, target="01.00.50_01")
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
        )
        await _defer_policy_jobs(conn, schema)
        # One chunk, so the triage build has a chunk copy to propagate to.
        job_id = await create_pending_job(conn, schema)
        await conn.execute(
            f'INSERT INTO "{schema}".jobs_archive '
            "(id, actor, queue, payload, max_attempts, retry_kind, status, "
            "scheduled_at, finished_at, expire_at, error_class) "
            "VALUES ($1, 'ops', 'default', '{}'::jsonb, 3, 'transient', "
            "'failed', clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '1 hour', clock_timestamp() + interval '1 day', "
            "'DeadlineExceeded')",
            job_id,
        )
        # The production shape the migration must survive: an existing archive
        # chunk already compressed by the columnstore policy when the index
        # build arrives.
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => true) "
            f"FROM show_chunks('\"{schema}\".jobs_archive') c"
        )
        compressed_chunks = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND is_compressed",
            schema,
        )
        assert compressed_chunks >= 1, (
            "no jobs_archive chunk was compressed, so the triage build's "
            "compressed-chunk arm is untested"
        )

        applied = await apply_pending(conn, schema=schema)
        assert {
            "01.00.51_01:pre",
            "01.00.51_02:pre",
            "01.00.51_03:pre",
            "01.00.51_04:pre",
            "01.00.51_05:pre",
            "01.00.51_06:pre",
        } <= {m.key for m in applied}, sorted(m.key for m in applied)

        # Both archive triage indexes land on the hypertable parent with the
        # documented keys: the tab's own ordering, and the walk's
        # COALESCE-leading seam ordering.
        parents = await conn.fetch(
            """
            SELECT i.relname AS name, ix.indisvalid AS valid,
                   pg_get_indexdef(ix.indexrelid) AS ddl
            FROM pg_class i
            JOIN pg_index ix ON ix.indexrelid = i.oid
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = $1 AND t.relname = 'jobs_archive'
              AND i.relname = ANY($2::text[])
            """,
            schema,
            ["jobs_archive_error_class_finished_idx", "jobs_archive_error_class_seam_idx"],
        )
        parent_ddl = {str(row["name"]): str(row["ddl"]) for row in parents}
        assert set(parent_ddl) == {
            "jobs_archive_error_class_finished_idx",
            "jobs_archive_error_class_seam_idx",
        }, f"the triage indexes did not both land on the hypertable parent: {parent_ddl}"
        assert all(bool(row["valid"]) for row in parents)
        assert (
            "error_class, finished_at DESC NULLS LAST, id DESC"
            in parent_ddl["jobs_archive_error_class_finished_idx"]
        )
        assert (
            "error_class, COALESCE(finished_at" in parent_ddl["jobs_archive_error_class_seam_idx"]
        )
        assert "created_at DESC, id DESC" in parent_ddl["jobs_archive_error_class_seam_idx"]

        chunk_total = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive'",
            schema,
        )
        assert chunk_total, "the fixture created no jobs_archive chunk to verify"
        # Every chunk - the compressed one included - carries BOTH indexes,
        # valid: the plain transactional build propagates to each chunk.
        # TimescaleDB names a chunk-local index after its chunk table, so
        # the match is on the index-name suffix, not the exact parent name.
        chunk_indexes = await conn.fetch(
            """
            SELECT i.relname AS name, ix.indisvalid AS valid
            FROM timescaledb_information.chunks info
            JOIN pg_namespace ns ON ns.nspname = info.chunk_schema
            JOIN pg_class t ON t.relnamespace = ns.oid AND t.relname = info.chunk_name
            JOIN pg_index ix ON ix.indrelid = t.oid
            JOIN pg_class i ON i.oid = ix.indexrelid
            WHERE info.hypertable_schema = $1
              AND info.hypertable_name = 'jobs_archive'
              AND i.relname LIKE ANY($2::text[])
            """,
            schema,
            ["%jobs_archive_error_class_finished_idx", "%jobs_archive_error_class_seam_idx"],
        )
        assert all(row["valid"] is True for row in chunk_indexes), (
            f"a chunk copy of a triage index is INVALID: {chunk_indexes!r}"
        )
        assert len(chunk_indexes) == chunk_total * 2, (
            f"only {len(chunk_indexes)} of {chunk_total * 2} expected chunk index "
            "copies landed (both triage indexes on every jobs_archive chunk): "
            f"{[(str(r['name']), bool(r['valid'])) for r in chunk_indexes]}"
        )

        worker_indexes = {
            str(row["relname"]): bool(row["valid"])
            for row in await conn.fetch(
                """
                SELECT i.relname, ix.indisvalid AS valid
                FROM pg_class i
                JOIN pg_index ix ON ix.indexrelid = i.oid
                JOIN pg_namespace n ON n.oid = i.relnamespace
                WHERE n.nspname = $1
                  AND i.relname = ANY($2::text[])
                """,
                schema,
                ["job_attempts_worker_started_idx", "job_attempts_worker_id_idx"],
            )
        }
        assert worker_indexes.get("job_attempts_worker_started_idx") is True
        assert "job_attempts_worker_id_idx" not in worker_indexes
        assert await list_invalid_indexes(conn, schema) == []
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_flip_cycle_checksum_ledger_survives_a_fresh_cycle(flip_dsn: str) -> None:
    """The ledger-level v2v check for the cycle: a schema that walked the
    flip cycle still verifies against the bundled files - a re-run of
    ``migrate up`` applies nothing and finds no drift."""
    conn = await asyncpg.connect(flip_dsn)
    schema = "atk_flip_ledger"
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
        )
        await _defer_policy_jobs(conn, schema)
        # Off phase: the deploy step issues zero SQL; the ledger is untouched.
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=False)
        )
        await _defer_policy_jobs(conn, schema)
        await enable_hypertables(
            conn, schema=schema, settings=_settings(flip_dsn, schema, hypertables=True)
        )
        await _defer_policy_jobs(conn, schema)
        assert await checksum_drifts(conn, schema=schema) == {}
        applied = await apply_pending(conn, schema=schema)
        assert applied == [], "a cycled schema must have no pending migrations"
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
