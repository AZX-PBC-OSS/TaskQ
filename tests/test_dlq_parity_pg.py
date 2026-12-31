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
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.actor import actor
from taskq.actor_config import actor_config_from_ref
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._protocol import ErrorInfo
from taskq.backend.postgres import PostgresBackend
from taskq.dlq import DeadLetterFilter
from taskq.exceptions import QueueRetiringError
from taskq.retry import RetryPolicy
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.worker.startup import sync_actor_config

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

    for error_class in (
        "ValueError",
        "PayloadValidationError",
        "IsolatedPayloadTooLargeError",
        "IsolatedResultValidationError",
        "DeadlineExceeded",
    ):
        await _pg_failed_job(pg_backend, worker_id, error_class=error_class)
        await memory_failed_job(memory_backend, error_class=error_class)

    pg_entries = sorted(_project(entry) for entry in await _pg_entry(pg_backend))
    memory_entries = sorted(_project(entry) for entry in await _memory_entry(memory_backend))

    assert pg_entries == memory_entries
    reasons_by_error = {row[2]: row[4] for row in pg_entries}
    assert reasons_by_error == {
        "DeadlineExceeded": "deadline_exceeded",
        "IsolatedPayloadTooLargeError": "poison",
        "IsolatedResultValidationError": "poison",
        "PayloadValidationError": "poison",
        "ValueError": "failed",
    }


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


async def test_redrive_preserves_queue_override_on_both_backends(
    clean_jobs_app: JobsApp,
) -> None:
    """The clone keeps the durable target and the source placement label."""
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    await _pg_failed_job(pg_backend, worker_id, queue_override="pinned_q")
    await memory_failed_job(memory_backend, queue_override="pinned_q")
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]

    pg_outcome = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
    memory_outcome = await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)

    assert (pg_outcome.status, memory_outcome.status) == ("redriven", "redriven")
    pg_clone = await pg_backend.get(pg_outcome.redriven_job_id)  # type: ignore[arg-type]  # Why: a redriven outcome proves the optional clone id is set.
    memory_clone = await memory_backend.get(memory_outcome.redriven_job_id)  # type: ignore[arg-type]  # Why: same proof for the in-memory clone.
    assert pg_clone is not None and memory_clone is not None
    assert pg_clone.queue == memory_clone.queue == "default"
    assert pg_clone.queue_override == memory_clone.queue_override == "pinned_q"

    # The clone's durable override routes it: its placement label does not
    # claim it, the pinned target does, and both project the claim route.
    for backend in (pg_backend, memory_backend):
        assert (
            await backend.dispatch_batch(new_uuid(), ["default"], 10, timedelta(seconds=30)) == []
        )
    pg_claimed = await pg_backend.dispatch_batch(
        new_uuid(), ["pinned_q"], 10, timedelta(seconds=30)
    )
    memory_claimed = await memory_backend.dispatch_batch(
        new_uuid(), ["pinned_q"], 10, timedelta(seconds=30)
    )
    assert [row.id for row in pg_claimed] == [pg_outcome.redriven_job_id]
    assert [row.id for row in memory_claimed] == [memory_outcome.redriven_job_id]
    for row in (*pg_claimed, *memory_claimed):
        assert (row.queue, row.queue_override, row.claimed_routing_queue) == (
            "default",
            "pinned_q",
            "pinned_q",
        )


async def test_redrive_refuses_a_retiring_override_target_on_both_backends(
    clean_jobs_app: JobsApp,
) -> None:
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    await _pg_failed_job(pg_backend, worker_id, queue_override="pinned_retiring")
    await memory_failed_job(memory_backend, queue_override="pinned_retiring")
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]

    await pg_backend.set_queue_retiring("pinned_retiring", True)
    await memory_backend.set_queue_retiring("pinned_retiring", True)
    try:
        with pytest.raises(QueueRetiringError) as pg_exc:
            await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
        with pytest.raises(QueueRetiringError) as memory_exc:
            await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)
    finally:
        await pg_backend.set_queue_retiring("pinned_retiring", False)
        await memory_backend.set_queue_retiring("pinned_retiring", False)
    assert pg_exc.value.queue == memory_exc.value.queue == "pinned_retiring"


async def test_redrive_refuses_a_retiring_actor_assignment_on_both_backends(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An unpinned clone follows the actor's new queue, so that queue fences it."""
    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    memory_backend = make_memory_backend()

    await _pg_failed_job(pg_backend, worker_id)
    await memory_failed_job(memory_backend)
    pg_entry = (await _pg_entry(pg_backend))[0]
    memory_entry = (await _memory_entry(memory_backend))[0]

    move_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await move_actor_queue(
            move_conn,
            "test_actor",
            "retiring_assignment",
            schema=pg_backend._schema_name,
        )
    finally:
        if not move_conn.is_closed():
            await move_conn.close()
    memory_backend.register_actor_config(actor="test_actor", queue="retiring_assignment")
    await pg_backend.set_queue_retiring("retiring_assignment", True)
    await memory_backend.set_queue_retiring("retiring_assignment", True)
    try:
        with pytest.raises(QueueRetiringError) as pg_exc:
            await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
        with pytest.raises(QueueRetiringError) as memory_exc:
            await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)
    finally:
        await pg_backend.set_queue_retiring("retiring_assignment", False)
        await memory_backend.set_queue_retiring("retiring_assignment", False)
    assert pg_exc.value.queue == memory_exc.value.queue == "retiring_assignment"


async def test_memory_redrive_wakes_override_target_not_actor_queue() -> None:
    memory_backend = make_memory_backend()
    await memory_failed_job(memory_backend, queue_override="pinned_wake_q")
    entry = (await _memory_entry(memory_backend))[0]
    memory_backend.register_actor_config(actor="test_actor", queue="moved_actor_q")

    async with (
        memory_backend.subscribe_wake(queues=["pinned_wake_q"]) as target_wake,
        memory_backend.subscribe_wake(queues=["moved_actor_q"]) as moved_wake,
    ):
        outcome = await memory_backend.redrive_dead_letter(entry.dead_letter_id)
        assert outcome.status == "redriven"
        assert target_wake.is_set(), "the twin redrive wake missed the override target"
        assert not moved_wake.is_set(), (
            "the twin redrive wake woke the actor's assignment instead of the "
            "row's durable override target"
        )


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


class _ConfiguredRedrivePayload(BaseModel):
    value: int = 1


async def test_redrive_default_max_attempts_from_actor_config_parity(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Unspecified redrive ``max_attempts`` resolves from stored actor config on both backends.

    PostgreSQL seeds ``actor_config`` via ``sync_actor_config(actor_config_from_ref(ref))``
    and ``InMemoryBackend`` via ``register_actor(ref)``; both must give the
    redriven clone the actor's declared retry budget rather than a default.
    """

    @actor(
        name="configured_redrive_actor",
        queue="default",
        retry=RetryPolicy(max_attempts=5),
        result_ttl=timedelta(days=7),
    )
    async def configured_redrive_actor(payload: _ConfiguredRedrivePayload) -> None:
        return None

    pg_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await sync_actor_config(
            conn,
            [actor_config_from_ref(configured_redrive_actor)],
            schema=module_pg_schema.schema_name,
        )
    finally:
        await conn.close()

    start = datetime(2025, 1, 1, tzinfo=UTC)
    memory_backend = InMemoryBackend(clock=FakeClock(start))
    memory_backend.register_actor(configured_redrive_actor)

    await _pg_failed_job(pg_backend, worker_id, actor="configured_redrive_actor", max_attempts=1)
    memory_row = await memory_backend.enqueue(
        make_enqueue_args(actor="configured_redrive_actor", max_attempts=1, scheduled_at=start)
    )
    memory_worker = new_uuid()
    claimed = await memory_backend.dispatch_batch(
        memory_worker, ["default"], 10, timedelta(seconds=60)
    )
    assert [job.id for job in claimed] == [memory_row.id]
    await memory_backend.mark_failed_or_retry(
        memory_row.id,
        memory_worker,
        ErrorInfo(error_class="ValueError", error_message="boom", error_traceback=None),
        None,
        attempt=1,
        claim_epoch=1,
    )

    pg_entry = (await _pg_entry(pg_backend, actor="configured_redrive_actor"))[0]
    memory_entry = (await _memory_entry(memory_backend, actor="configured_redrive_actor"))[0]

    pg_outcome = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
    memory_outcome = await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)

    assert (pg_outcome.status, memory_outcome.status) == ("redriven", "redriven")
    assert pg_outcome.redriven_job_id is not None
    assert memory_outcome.redriven_job_id is not None
    pg_clone = await pg_backend.get(pg_outcome.redriven_job_id)
    memory_clone = await memory_backend.get(memory_outcome.redriven_job_id)
    assert pg_clone is not None and memory_clone is not None
    assert (pg_clone.max_attempts, memory_clone.max_attempts) == (5, 5)


async def test_redrive_refuses_a_retiring_target_on_both_backends(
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

    await pg_backend.set_queue_retiring("default", True)
    await memory_backend.set_queue_retiring("default", True)

    with pytest.raises(QueueRetiringError) as pg_exc:
        await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
    with pytest.raises(QueueRetiringError) as memory_exc:
        await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)
    assert pg_exc.value.queue == memory_exc.value.queue == "default"

    await pg_backend.set_queue_retiring("default", False)
    await memory_backend.set_queue_retiring("default", False)
    pg_outcome = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
    memory_outcome = await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)
    assert (pg_outcome.status, memory_outcome.status) == ("redriven", "redriven")
