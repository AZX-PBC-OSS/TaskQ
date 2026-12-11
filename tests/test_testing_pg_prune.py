"""``taskq.testing.pg.prune_terminal_jobs``: the public retention helper.

Integration tests exercise terminal-job retention and archiving, and until
this helper existed they had to reach into ``taskq.worker._leader_shared``
(an asyncpg-importing private module) or hand-write an approximation of the
prune. The helper runs the leader's real archive-and-delete SQL, so the
behaviour pinned here is production retention behaviour, not a test double:
the default zero-window drain, explicit and per-status retention windows,
actor overrides, the archive expiry horizon, savepoint/``SET LOCAL`` safety
inside a caller's transaction, and fail-closed argument validation that
refuses before any SQL runs.
"""

from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from taskq._ids import new_job_id
from taskq.backend._protocol import JobId
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import DEFAULT_ARCHIVE_RETENTION
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import prune_terminal_jobs
from taskq.types import PruneResult

pytestmark = pytest.mark.integration


async def _seed_terminal_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str = "test_actor",
    status: str = "succeeded",
    finished_ago: timedelta = timedelta(seconds=1),
) -> JobId:
    """One terminal job whose ``finished_at`` is *finished_ago* in the past."""
    job_id = new_job_id()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, schedule_to_close, finished_at
        ) VALUES (
            $1, $2, 'default', '{{"v": 1}}'::jsonb, 3, 'transient',
            $3::"{schema}".job_status, 0, $4, $5, $6
        )""",  # noqa: S608  # Why: schema is fixture-derived; every value is $N-bound.
        job_id,
        actor,
        status,
        now - finished_ago,
        now + timedelta(hours=1),
        now - finished_ago,
    )
    return job_id


async def _live_row_count(conn: asyncpg.Connection, schema: str, job_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is fixture-derived; every value is $N-bound.
            job_id,
        )
    )


async def _archived_row_count(conn: asyncpg.Connection, schema: str, job_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1',  # noqa: S608  # Why: schema is fixture-derived; every value is $N-bound.
            job_id,
        )
    )


async def test_default_window_prunes_terminal_rows_and_archives_them(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """With no retention arguments, every already-finished terminal row is
    archived and deleted, and the result reports the run's groupings and the
    database-clock cutoffs it applied to each terminal status."""
    schema = module_pg_schema.schema_name
    job_ids = [
        await _seed_terminal_job(
            clean_pg_conn,
            schema,
            status=status,
            finished_ago=timedelta(minutes=5),
        )
        for status in sorted(TERMINAL_STATUSES)
    ]

    result = await prune_terminal_jobs(clean_pg_conn, schema)

    assert isinstance(result, PruneResult)
    assert result.total_deleted == len(TERMINAL_STATUSES)
    assert result.archived == len(TERMINAL_STATUSES)
    assert result.by_status == dict.fromkeys(TERMINAL_STATUSES, 1)
    assert result.by_actor == {"test_actor": len(TERMINAL_STATUSES)}
    assert set(result.cutoffs) == set(TERMINAL_STATUSES)
    assert result.duration_ms >= 0
    for job_id in job_ids:
        assert await _live_row_count(clean_pg_conn, schema, job_id) == 0
        assert await _archived_row_count(clean_pg_conn, schema, job_id) == 1


async def test_explicit_retention_keeps_rows_inside_the_window(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An explicit window spares terminal rows younger than it and prunes the
    same rows once the window has passed."""
    schema = module_pg_schema.schema_name
    job_id = await _seed_terminal_job(clean_pg_conn, schema, finished_ago=timedelta(minutes=30))

    inside = await prune_terminal_jobs(clean_pg_conn, schema, retention=timedelta(hours=1))

    assert inside.total_deleted == 0
    assert await _live_row_count(clean_pg_conn, schema, job_id) == 1

    outside = await prune_terminal_jobs(clean_pg_conn, schema, retention=timedelta(minutes=10))

    assert outside.total_deleted == 1
    assert await _live_row_count(clean_pg_conn, schema, job_id) == 0
    assert await _archived_row_count(clean_pg_conn, schema, job_id) == 1


async def test_retention_per_status_applies_each_status_its_own_window(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Per-status windows are independent, and a terminal status left out of
    the mapping keeps the default retention rather than being pruned at once."""
    schema = module_pg_schema.schema_name
    age = timedelta(hours=2)
    succeeded_id = await _seed_terminal_job(
        clean_pg_conn, schema, status="succeeded", finished_ago=age
    )
    failed_id = await _seed_terminal_job(clean_pg_conn, schema, status="failed", finished_ago=age)

    result = await prune_terminal_jobs(
        clean_pg_conn,
        schema,
        retention_per_status={"succeeded": timedelta(hours=1)},
    )

    assert result.total_deleted == 1
    assert result.by_status == {"succeeded": 1}
    assert await _live_row_count(clean_pg_conn, schema, succeeded_id) == 0
    assert await _live_row_count(clean_pg_conn, schema, failed_id) == 1


async def test_actor_overrides_prune_only_the_named_actor(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A shorter per-actor window prunes that actor's rows while the same
    status under the fleet-wide window keeps another actor's rows."""
    schema = module_pg_schema.schema_name
    age = timedelta(minutes=30)
    early_actor_id = await _seed_terminal_job(
        clean_pg_conn, schema, actor="actor_a", finished_ago=age
    )
    other_actor_id = await _seed_terminal_job(
        clean_pg_conn, schema, actor="actor_b", finished_ago=age
    )

    result = await prune_terminal_jobs(
        clean_pg_conn,
        schema,
        retention=timedelta(days=1),
        actor_overrides={"actor_a": timedelta(minutes=10)},
    )

    assert result.total_deleted == 1
    assert result.by_actor == {"actor_a": 1}
    assert await _live_row_count(clean_pg_conn, schema, early_actor_id) == 0
    assert await _live_row_count(clean_pg_conn, schema, other_actor_id) == 1


async def test_archive_retention_sets_the_archived_rows_expiry_horizon(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``archive_retention`` lands on the archived row as its ``expire_at``
    horizon, which is what the archive-expiry sweep later deletes against."""
    schema = module_pg_schema.schema_name
    job_id = await _seed_terminal_job(clean_pg_conn, schema, finished_ago=timedelta(minutes=5))

    await prune_terminal_jobs(clean_pg_conn, schema, archive_retention=timedelta(days=7))

    row = await clean_pg_conn.fetchrow(
        f'SELECT archived_at, expire_at FROM "{schema}".jobs_archive WHERE id = $1',  # noqa: S608  # Why: schema is fixture-derived; every value is $N-bound.
        job_id,
    )
    assert row is not None
    horizon = row["expire_at"] - row["archived_at"]
    # archived_at and expire_at are two clock_timestamp() calls in one
    # statement, so the horizon is the interval plus the statement's own
    # microsecond drift.
    assert timedelta(days=7) <= horizon < timedelta(days=7, seconds=1)


async def test_default_archive_retention_matches_production_365_day_horizon(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Omitting ``archive_retention`` stamps archived rows with the production
    365-day ``DEFAULT_ARCHIVE_RETENTION`` horizon rather than the 30-day
    hot-table prune default."""
    schema = module_pg_schema.schema_name
    job_id = await _seed_terminal_job(clean_pg_conn, schema, finished_ago=timedelta(minutes=5))

    await prune_terminal_jobs(clean_pg_conn, schema)

    row = await clean_pg_conn.fetchrow(
        f'SELECT archived_at, expire_at FROM "{schema}".jobs_archive WHERE id = $1',  # noqa: S608  # Why: schema is fixture-derived; every value is $N-bound.
        job_id,
    )
    assert row is not None
    horizon = row["expire_at"] - row["archived_at"]
    assert DEFAULT_ARCHIVE_RETENTION <= horizon < DEFAULT_ARCHIVE_RETENTION + timedelta(seconds=1)


async def test_the_prune_runs_as_savepoints_inside_a_caller_transaction(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Called inside an open transaction, each batch is a savepoint of it: the
    prune's writes are visible to the caller's transaction, the batch's
    ``SET LOCAL`` bounds are restored, and the caller's rollback undoes the
    archive with it."""
    schema = module_pg_schema.schema_name
    job_ids = [
        await _seed_terminal_job(clean_pg_conn, schema, finished_ago=timedelta(minutes=5))
        for _ in range(2)
    ]
    timeout_before = await clean_pg_conn.fetchval("SHOW statement_timeout")

    transaction = clean_pg_conn.transaction()
    await transaction.start()
    result = await prune_terminal_jobs(clean_pg_conn, schema, batch_size=1)
    assert result.total_deleted == len(job_ids)
    for job_id in job_ids:
        assert await _live_row_count(clean_pg_conn, schema, job_id) == 0
    assert await clean_pg_conn.fetchval("SHOW statement_timeout") == timeout_before
    await transaction.rollback()

    for job_id in job_ids:
        assert await _live_row_count(clean_pg_conn, schema, job_id) == 1
        assert await _archived_row_count(clean_pg_conn, schema, job_id) == 0
    assert await clean_pg_conn.fetchval("SHOW statement_timeout") == timeout_before


async def test_validation_fails_before_any_row_is_touched(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A rejected argument combination raises before the prune reaches the
    schema: the seeded terminal row and the archive are untouched."""
    schema = module_pg_schema.schema_name
    job_id = await _seed_terminal_job(clean_pg_conn, schema, finished_ago=timedelta(minutes=5))

    with pytest.raises(ValueError, match="not both"):
        await prune_terminal_jobs(
            clean_pg_conn,
            schema,
            retention=timedelta(days=1),
            retention_per_status={"succeeded": timedelta(days=1)},
        )

    assert await _live_row_count(clean_pg_conn, schema, job_id) == 1
    assert await _archived_row_count(clean_pg_conn, schema, job_id) == 0


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        ({"retention": timedelta(seconds=-1)}, "retention must not be negative"),
        (
            {"retention_per_status": {"failed": timedelta(seconds=-1)}},
            "retention_per_status must not be negative",
        ),
        (
            {"retention_per_status": {"pending": timedelta(days=1)}},
            "non-terminal status",
        ),
        ({"archive_retention": timedelta(seconds=-1)}, "archive_retention must not be negative"),
        (
            {"actor_overrides": {"actor_a": timedelta(seconds=-1)}},
            "actor_overrides must not be negative",
        ),
        ({"batch_size": 0}, "batch_size must be >= 1"),
        ({"statement_timeout_ms": 0}, "statement_timeout_ms must be >= 1"),
    ],
)
async def test_rejects_invalid_prune_arguments(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    arguments: dict[str, object],
    message: str,
) -> None:
    """Invalid windows, status names, and batch bounds fail closed with a
    ``ValueError`` that names the offending argument."""
    with pytest.raises(ValueError, match=message):
        await prune_terminal_jobs(clean_pg_conn, module_pg_schema.schema_name, **arguments)  # pyright: ignore[reportArgumentType]  # Why: the parameters are typed precisely; the table drives deliberate invalid values through them.
