"""Cross-backend parity for the dead-letter operator surfaces.

Each test drives the SAME scenario through ``PostgresBackend`` and
``InMemoryBackend`` and compares the answer, not the object identity, the
same selection-parity discipline the dispatch registry uses. The twins must
agree on what is open, what a refusal means, and what a redrive/discard/prune
does; a divergence here is exactly the class of bug the registry exists to
catch.

The in-memory backend models vanilla jobs only (``JobRow`` carries no
``step_key``), so workflow-owner capture/refusal is pinned against real PG in
``test_dlq_trigger_pg.py`` instead of being compared here.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend.postgres import PostgresBackend
from taskq.dlq import DeadLetterFilter
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend

from ._dlq_fixtures import (
    age_closed_episodes,
    ensure_worker,
    fresh_worker_id,
)
from ._dlq_fixtures import (
    failed_job as _pg_failed_job,
)
from ._dlq_memory import (
    evict_hot_source_job as evict_memory_hot_source,
)
from ._dlq_memory import (
    failed_job as memory_failed_job,
)
from ._dlq_memory import (
    make_backend as make_memory_backend,
)

pytestmark = pytest.mark.integration


async def _pg_entry(backend: PostgresBackend, actor: str | None = None):
    page = await backend.list_dead_letters(DeadLetterFilter(actor=actor), limit=100, cursor=None)
    return page.entries


async def _memory_entry(backend: InMemoryBackend, actor: str | None = None):
    page = await backend.list_dead_letters(DeadLetterFilter(actor=actor), limit=100)
    return page.entries


def _project(entry: Any) -> tuple[str, ...]:
    return (
        entry.actor,
        entry.queue,
        str(entry.error_class),
        entry.original_status,
        entry.dlq_reason,
        entry.owner_kind,
        str(entry.has_batch_id),
        entry.state,
    )


async def test_list_selection_parity(
    clean_jobs_app: JobsApp,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    for error_class in ("ValueError", "PayloadValidationError", "DeadlineExceeded"):
        await _pg_failed_job(pg_backend, worker_id, error_class=error_class)
        await memory_failed_job(memory_backend, error_class=error_class)

    pg_entries = sorted(_project(entry) for entry in await _pg_entry(pg_backend))
    memory_entries = sorted(_project(entry) for entry in await _memory_entry(memory_backend))

    assert pg_entries == memory_entries
    reasons_by_error = [row[4] for row in sorted(pg_entries, key=lambda row: row[2])]
    assert reasons_by_error == ["deadline_exceeded", "poison", "failed"]


async def test_redrive_outcome_parity(
    clean_jobs_app: JobsApp,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    pg_job = await _pg_failed_job(pg_backend, worker_id)
    memory_job, _ = await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]

    pg_outcome = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id, max_attempts=4)
    memory_outcome = await memory_backend.redrive_dead_letter(
        memory_entry.dead_letter_id, max_attempts=4
    )

    assert (pg_outcome.status, memory_outcome.status) == ("redriven", "redriven")
    pg_clone = await pg_backend.get(pg_outcome.redriven_job_id)  # type: ignore[arg-type]
    memory_clone = await memory_backend.get(memory_outcome.redriven_job_id)  # type: ignore[arg-type]
    assert pg_clone is not None and memory_clone is not None
    assert (
        pg_clone.status,
        pg_clone.attempt,
        pg_clone.max_attempts,
        pg_clone.assignment_routed,
        pg_clone.idempotency_key,
    ) == (
        memory_clone.status,
        memory_clone.attempt,
        memory_clone.max_attempts,
        memory_clone.assignment_routed,
        memory_clone.idempotency_key,
    )
    assert pg_clone.metadata["redriven_from_job_id"] == str(pg_job)
    assert memory_clone.metadata["redriven_from_job_id"] == str(memory_job)
    assert await _pg_entry(pg_backend) == []
    assert await _memory_entry(memory_backend) == []


async def test_bulk_redrive_parity(
    clean_jobs_app: JobsApp,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    for _ in range(3):
        await _pg_failed_job(pg_backend, worker_id)
        await memory_failed_job(memory_backend)

    pg_result = await pg_backend.redrive_dead_letters(DeadLetterFilter(), limit=3, batch_size=2)
    memory_result = await memory_backend.redrive_dead_letters(
        DeadLetterFilter(), limit=3, batch_size=2
    )

    assert (pg_result.redriven, memory_result.redriven) == (3, 3)
    assert await _pg_entry(pg_backend) == []
    assert await _memory_entry(memory_backend) == []


async def test_idempotent_replay_parity(
    clean_jobs_app: JobsApp,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    await _pg_failed_job(pg_backend, worker_id)
    await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]
    request_id = new_uuid()

    pg_first = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id, request_id=request_id)
    memory_first = await memory_backend.redrive_dead_letter(
        memory_entry.dead_letter_id, request_id=request_id
    )
    pg_replay = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id, request_id=request_id)
    memory_replay = await memory_backend.redrive_dead_letter(
        memory_entry.dead_letter_id, request_id=request_id
    )

    assert (pg_first.status, memory_first.status) == ("redriven", "redriven")
    assert (pg_replay.status, memory_replay.status) == (
        "already_redriven",
        "already_redriven",
    )
    assert pg_replay.redriven_job_id == pg_first.redriven_job_id
    assert memory_replay.redriven_job_id == memory_first.redriven_job_id


async def test_source_unavailable_parity(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    pg_job = await _pg_failed_job(pg_backend, worker_id)
    memory_job, _ = await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'DELETE FROM "{module_pg_schema.schema_name}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; value is $1-bound.
            pg_job,
        )
    finally:
        await conn.close()
    evict_memory_hot_source(
        memory_backend, memory_job
    )  # simulates the same expired source in the twin.

    pg_outcome = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
    memory_outcome = await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)

    assert (pg_outcome.status, memory_outcome.status) == (
        "source_unavailable",
        "source_unavailable",
    )
    assert await _pg_entry(pg_backend)
    assert await _memory_entry(memory_backend)


async def test_discard_and_prune_parity(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    for _ in range(2):
        await _pg_failed_job(pg_backend, worker_id)
        await memory_failed_job(memory_backend)

    pg_discard = await pg_backend.discard_dead_letters(
        DeadLetterFilter(), reason="parity", actor_by="ops"
    )
    memory_discard = await memory_backend.discard_dead_letters(
        DeadLetterFilter(), reason="parity", actor_by="ops"
    )
    assert (pg_discard.discarded, memory_discard.discarded) == (2, 2)
    assert await _pg_entry(pg_backend) == []
    assert await _memory_entry(memory_backend) == []

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "SET closed_at = clock_timestamp() - interval '10 days' "
            "WHERE state <> 'open'"
        )
    finally:
        await conn.close()
    memory_backend.advance_clock_to(datetime(2025, 1, 10, tzinfo=UTC))

    pg_pruned = await pg_backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)
    memory_pruned = await memory_backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)

    assert (pg_pruned, memory_pruned) == (2, 2)
    # The aged closed episodes are gone on both backends; the open set was
    # already empty, and neither backend age-deletes an open episode.
    pg_discarded = await pg_backend.get_dead_letter(pg_discard.dead_letter_ids[0])
    memory_discarded = await memory_backend.get_dead_letter(memory_discard.dead_letter_ids[0])
    assert pg_discarded is None and memory_discarded is None


async def test_redriven_source_retry_refusal_parity(
    clean_jobs_app: JobsApp,
) -> None:
    """A redriven source is unretryable on both backends; only the clone runs."""
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    pg_job = await _pg_failed_job(pg_backend, worker_id)
    memory_job, _ = await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]

    pg_redrive = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
    memory_redrive = await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)

    assert (pg_redrive.status, memory_redrive.status) == ("redriven", "redriven")
    assert await pg_backend.retry_job(pg_job) is False
    assert await memory_backend.retry_job(memory_job) is False
    pg_source = await pg_backend.get(pg_job)
    memory_source = await memory_backend.get(memory_job)
    assert pg_source is not None and memory_source is not None
    assert (pg_source.status, memory_source.status) == ("failed", "failed")
    pg_clone = await pg_backend.get(pg_redrive.redriven_job_id)  # type: ignore[arg-type]  # Why: a redriven outcome always carries its clone id.
    memory_clone = await memory_backend.get(memory_redrive.redriven_job_id)  # type: ignore[arg-type]  # Why: a redriven outcome always carries its clone id.
    assert pg_clone is not None and memory_clone is not None
    assert (pg_clone.status, memory_clone.status) == ("pending", "pending")


async def test_discarded_episode_leaves_the_source_retryable_parity(
    clean_jobs_app: JobsApp,
) -> None:
    """A discard is not a redrive: the plain operator retry still works."""
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    pg_job = await _pg_failed_job(pg_backend, worker_id)
    memory_job, _ = await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]
    await pg_backend.discard_dead_letters(
        [pg_entry.dead_letter_id], reason="resolved", actor_by="ops"
    )
    await memory_backend.discard_dead_letters(
        [memory_entry.dead_letter_id], reason="resolved", actor_by="ops"
    )

    assert await pg_backend.retry_job(pg_job) is True
    assert await memory_backend.retry_job(memory_job) is True
    pg_source = await pg_backend.get(pg_job)
    memory_source = await memory_backend.get(memory_job)
    assert pg_source is not None and memory_source is not None
    assert (pg_source.status, memory_source.status) == ("pending", "pending")


async def test_prune_retention_parity(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both backends retain a redriven episode while its source is hot.

    The discarded episode is pruned on both; the redriven one survives, keeps
    refusing the source retry, and is pruned only once the source has left the
    hot store.
    """
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    # The redrive is seeded last on each backend: it leaves a pending clone.
    pg_discarded_job = await _pg_failed_job(pg_backend, worker_id)
    memory_discarded_job, _ = await memory_failed_job(memory_backend)
    pg_redriven_job = await _pg_failed_job(pg_backend, worker_id)
    memory_redriven_job, _ = await memory_failed_job(memory_backend)
    pg_entries = {entry.source_job_id: entry for entry in await _pg_entry(pg_backend)}
    memory_entries = {entry.source_job_id: entry for entry in await _memory_entry(memory_backend)}

    await pg_backend.discard_dead_letters(
        [pg_entries[pg_discarded_job].dead_letter_id], reason="aged", actor_by="ops"
    )
    await memory_backend.discard_dead_letters(
        [memory_entries[memory_discarded_job].dead_letter_id], reason="aged", actor_by="ops"
    )
    pg_redrive = await pg_backend.redrive_dead_letter(pg_entries[pg_redriven_job].dead_letter_id)
    memory_redrive = await memory_backend.redrive_dead_letter(
        memory_entries[memory_redriven_job].dead_letter_id
    )
    assert (pg_redrive.status, memory_redrive.status) == ("redriven", "redriven")

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "SET closed_at = clock_timestamp() - interval '10 days' "
            "WHERE state <> 'open'"
        )
    finally:
        await conn.close()
    memory_backend.advance_clock_to(datetime(2025, 1, 10, tzinfo=UTC))

    pg_pruned = await pg_backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)
    memory_pruned = await memory_backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)

    assert (pg_pruned, memory_pruned) == (1, 1), (
        "only the discarded episode is prune-ready while the redriven source is hot"
    )
    pg_retained = await pg_backend.get_dead_letter(pg_entries[pg_redriven_job].dead_letter_id)
    memory_retained = await memory_backend.get_dead_letter(
        memory_entries[memory_redriven_job].dead_letter_id
    )
    assert pg_retained is not None and memory_retained is not None
    assert (pg_retained.state, memory_retained.state) == ("redriven", "redriven")
    assert await pg_backend.get_dead_letter(pg_entries[pg_discarded_job].dead_letter_id) is None
    assert (
        await memory_backend.get_dead_letter(memory_entries[memory_discarded_job].dead_letter_id)
        is None
    )
    assert await pg_backend.retry_job(pg_redriven_job) is False
    assert await memory_backend.retry_job(memory_redriven_job) is False

    # Each backend's "source left the hot store" path.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'DELETE FROM "{module_pg_schema.schema_name}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            pg_redriven_job,
        )
    finally:
        await conn.close()
    evict_memory_hot_source(
        memory_backend, memory_redriven_job
    )  # simulates the same departure in the twin.

    pg_after = await pg_backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)
    memory_after = await memory_backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)
    assert (pg_after, memory_after) == (1, 1)
    assert await pg_backend.get_dead_letter(pg_entries[pg_redriven_job].dead_letter_id) is None
    assert (
        await memory_backend.get_dead_letter(memory_entries[memory_redriven_job].dead_letter_id)
        is None
    )


async def test_source_reopened_episode_prunes_while_source_is_hot_parity(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A completed source retry makes its old episode prune-ready immediately.

    The source remains pending in hot jobs. Only a redriven episode needs
    hot-source retention; retaining source_reopened history forever would be
    an unnecessary storage regression on both backends.
    """
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    pg_job = await _pg_failed_job(pg_backend, worker_id)
    memory_job, _ = await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]
    assert await pg_backend.retry_job(pg_job) is True
    assert await memory_backend.retry_job(memory_job) is True

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await age_closed_episodes(conn, module_pg_schema.schema_name, age=timedelta(days=10))
    finally:
        await conn.close()
    memory_backend.advance_clock_to(datetime(2025, 1, 10, tzinfo=UTC))

    assert await pg_backend.prune_closed_dead_letters(timedelta(days=1)) == 1
    assert await memory_backend.prune_closed_dead_letters(timedelta(days=1)) == 1
    assert await pg_backend.get_dead_letter(pg_entry.dead_letter_id) is None
    assert await memory_backend.get_dead_letter(memory_entry.dead_letter_id) is None
    pg_source = await pg_backend.get(pg_job)
    memory_source = await memory_backend.get(memory_job)
    assert pg_source is not None and memory_source is not None
    assert (pg_source.status, memory_source.status) == ("pending", "pending")
