"""Real-PostgreSQL operator-surface pins for the dead-letter queue.

Covers the paged read, always-clone redrive (hot and archived sources), the
fail-closed and hard-refusal outcomes, idempotent replay, bounded bulk
commits, discard, the closed-only prune, and the partial-index plan pin.
The capture side lives in ``test_dlq_trigger_pg.py``; the cross-backend
parity lives in ``test_dlq_parity_pg.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq import WorkflowRetryRequiredError
from taskq._ids import new_uuid
from taskq.backend._dlq import _prune_closed_dead_letters, _redrive_dead_letters
from taskq.backend._dlq_read import _list_dead_letters
from taskq.backend.postgres import PostgresBackend
from taskq.constants import wake_channel
from taskq.dlq import DeadLetterFilter
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker._leader_shared import prune_terminal_jobs

from ._dlq_fixtures import (
    DEFAULT_ACTOR,
    DEFAULT_QUEUE,
    enqueue_and_claim,
    ensure_worker,
    fail_running_job,
    fresh_worker_id,
    open_entries,
    stamp_terminal_status,
)
from ._dlq_fixtures import (
    failed_job as _failed_job,
)

pytestmark = pytest.mark.integration


async def _open_entry(
    backend: PostgresBackend,
    *,
    actor: str | None = None,
):
    page = await backend.list_dead_letters(DeadLetterFilter(actor=actor), limit=100, cursor=None)
    assert len(page.entries) == 1, page
    return page.entries[0]


async def _set_schedule_to_close(
    conn: asyncpg.Connection, schema: str, job_id: UUID, *, seconds: int
) -> None:
    await conn.execute(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
        "SET schedule_to_close = clock_timestamp() + ($2 * interval '1 second') "
        "WHERE id = $1",
        job_id,
        seconds,
    )


# ── Read ────────────────────────────────────────────────────────────────


async def _seed_entry(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str = DEFAULT_ACTOR,
    queue: str = DEFAULT_QUEUE,
    entered_at: datetime,
) -> UUID:
    return await conn.fetchval(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, entered_at) "
        "VALUES (pg_catalog.uuidv7(), 1, $1, $2, 'failed', 'failed', $3) "
        "RETURNING dead_letter_id",
        actor,
        queue,
        entered_at,
    )


async def test_list_pages_newest_first_with_a_keyset_cursor(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        base = datetime.now(UTC)
        ids = [
            await _seed_entry(
                conn, module_pg_schema.schema_name, entered_at=base + timedelta(seconds=n)
            )
            for n in range(3)
        ]
    finally:
        await conn.close()

    first = await backend.list_dead_letters(DeadLetterFilter(), limit=2)
    assert [entry.dead_letter_id for entry in first.entries] == [ids[2], ids[1]]
    assert first.next_cursor is not None

    second = await backend.list_dead_letters(DeadLetterFilter(), limit=2, cursor=first.next_cursor)
    assert [entry.dead_letter_id for entry in second.entries] == [ids[0]]
    assert second.next_cursor is None


async def test_list_filters_and_hides_closed_episodes(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        now = datetime.now(UTC)
        target = await _seed_entry(
            conn, module_pg_schema.schema_name, actor="target", entered_at=now
        )
        await _seed_entry(
            conn,
            module_pg_schema.schema_name,
            actor="other",
            entered_at=now + timedelta(seconds=1),
        )
        discarded = await _seed_entry(
            conn, module_pg_schema.schema_name, actor="target", entered_at=now
        )
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; value is $1-bound.
            "SET state = 'discarded', closed_at = clock_timestamp() "
            "WHERE dead_letter_id = $1",
            discarded,
        )
    finally:
        await conn.close()

    page = await backend.list_dead_letters(DeadLetterFilter(actor="target"), limit=10)
    assert [entry.dead_letter_id for entry in page.entries] == [target]


# ── Redrive: hot, archive, fail-closed, replay ──────────────────────────


async def test_redrive_clones_the_hot_source_and_keeps_it_terminal(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(
        backend,
        worker_id,
        metadata={"business": "keep"},
        max_attempts=2,
        retry_kind="non_retryable",
        identity_key="customer-42",
        fairness_key="tenant-7",
        idempotency_key="original-request",
        idempotency_scope="shop",
        priority=7,
        tags=("ops", "dlq"),
    )
    entry = await _open_entry(backend)

    outcome = await backend.redrive_dead_letter(
        entry.dead_letter_id, actor_by="ops", max_attempts=2
    )

    assert outcome.status == "redriven"
    assert outcome.redriven_job_id is not None
    source = await backend.get(job_id)
    assert source is not None and source.status == "failed"
    assert source.idempotency_key == "original-request"
    assert source.idempotency_scope == "shop"
    clone = await backend.get(outcome.redriven_job_id)
    assert clone is not None
    assert clone.status == "pending"
    assert clone.attempt == 0
    assert clone.max_attempts == 2
    assert clone.assignment_routed is True
    assert clone.actor == DEFAULT_ACTOR
    assert clone.payload == source.payload
    assert clone.identity_key == "customer-42"
    assert clone.fairness_key == "tenant-7"
    assert clone.retry_kind == "non_retryable"
    assert clone.priority == 7
    assert clone.tags == ("ops", "dlq")
    assert clone.idempotency_key is None and clone.idempotency_scope == ""
    assert clone.metadata["business"] == "keep"
    assert clone.metadata["redriven_from_job_id"] == str(job_id)
    assert clone.metadata["dead_letter_id"] == str(entry.dead_letter_id)

    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None
    assert closed.state == "redriven"
    assert closed.redriven_job_id == outcome.redriven_job_id
    assert closed.closed_by == "ops"
    assert (await open_entries(backend)).entries == []


async def test_redrive_after_actor_queue_move_wakes_the_current_assignment(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{schema}".actor_config SET queue = $2 WHERE actor = $1',  # noqa: S608  # Why: fixture-owned schema identifier; values are bound.
            DEFAULT_ACTOR,
            "moved",
        )
    finally:
        await conn.close()

    target_wake = asyncio.Event()
    notification_payloads: list[str] = []

    def on_notify(_conn: asyncpg.Connection, _pid: int, _channel: str, payload: str) -> None:
        notification_payloads.append(payload)
        if payload == "moved":
            target_wake.set()

    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await listener.add_listener(wake_channel(schema), on_notify)
        outcome = await backend.redrive_dead_letter(entry.dead_letter_id)
        assert outcome.status == "redriven"
        assert outcome.redriven_job_id is not None
        await asyncio.wait_for(target_wake.wait(), timeout=2)
    finally:
        await listener.close()

    assert notification_payloads.count("moved") == 1
    clone = await backend.get(outcome.redriven_job_id)
    assert clone is not None and clone.queue == DEFAULT_QUEUE
    assert clone.assignment_routed is True
    claimed = await backend.dispatch_batch(
        worker_id, ["moved"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [job.id for job in claimed] == [outcome.redriven_job_id]


async def test_fresh_ceiling_precedence(
    clean_jobs_app: JobsApp,
) -> None:
    """explicit override -> stored actor_config -> source ceiling."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    first_job = await _failed_job(backend, worker_id, max_attempts=1)
    second_job = await _failed_job(backend, worker_id, max_attempts=1)
    entries = {entry.source_job_id: entry for entry in (await open_entries(backend)).entries}

    from_config = await backend.redrive_dead_letter(entries[first_job].dead_letter_id)
    from_config_clone = await backend.get(from_config.redriven_job_id)  # type: ignore[arg-type]
    assert from_config_clone is not None
    assert from_config_clone.max_attempts == 3  # the seeded actor_config ceiling

    explicit = await backend.redrive_dead_letter(entries[second_job].dead_letter_id, max_attempts=5)
    explicit_clone = await backend.get(explicit.redriven_job_id)  # type: ignore[arg-type]
    assert explicit_clone is not None and explicit_clone.max_attempts == 5


async def test_redrive_reads_the_archived_source(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        result = await prune_terminal_jobs(
            conn,
            retention_per_status={"failed": timedelta(0)},
            archive_retention=timedelta(days=30),
            schema=module_pg_schema.schema_name,
        )
        assert result.archived >= 1
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{module_pg_schema.schema_name}".jobs WHERE id = $1',  # noqa: S608
                job_id,
            )
            == 0
        )
    finally:
        await conn.close()

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "redriven"
    assert outcome.redriven_job_id is not None
    clone = await backend.get(outcome.redriven_job_id)
    assert clone is not None and clone.status == "pending" and clone.attempt == 0


async def test_redrive_fails_closed_when_the_source_is_gone(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await prune_terminal_jobs(
            conn,
            retention_per_status={"failed": timedelta(0)},
            archive_retention=timedelta(days=30),
            schema=module_pg_schema.schema_name,
        )
        await conn.execute(
            f'DELETE FROM "{module_pg_schema.schema_name}".jobs_archive WHERE id = $1',  # noqa: S608
            job_id,
        )
    finally:
        await conn.close()

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "source_unavailable"
    assert outcome.redriven_job_id is None
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_recorded_episode_mismatch_fails_closed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An entry whose recorded attempt no longer matches its source must not
    clone an episode nobody recorded."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; value is $1-bound.
            "SET source_attempt = source_attempt + 1 WHERE dead_letter_id = $1",
            entry.dead_letter_id,
        )
    finally:
        await conn.close()

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "source_unavailable"
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_redrive_clears_only_an_elapsed_deadline(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    now = datetime.now(UTC)
    expired_job = await _failed_job(
        backend, worker_id, schedule_to_close=now + timedelta(seconds=30)
    )
    future_job = await _failed_job(backend, worker_id, schedule_to_close=now + timedelta(days=1))
    entries = {entry.source_job_id: entry for entry in (await open_entries(backend)).entries}
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _set_schedule_to_close(conn, module_pg_schema.schema_name, expired_job, seconds=-1)
    finally:
        await conn.close()

    expired = await backend.redrive_dead_letter(entries[expired_job].dead_letter_id)
    future = await backend.redrive_dead_letter(entries[future_job].dead_letter_id)

    expired_clone = await backend.get(expired.redriven_job_id)  # type: ignore[arg-type]
    future_clone = await backend.get(future.redriven_job_id)  # type: ignore[arg-type]
    assert expired_clone is not None and expired_clone.schedule_to_close is None
    assert future_clone is not None and future_clone.schedule_to_close is not None


async def test_request_id_replay_returns_the_recorded_clone(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    request_id = new_uuid()

    first = await backend.redrive_dead_letter(entry.dead_letter_id, request_id=request_id)
    replay = await backend.redrive_dead_letter(entry.dead_letter_id, request_id=request_id)
    different = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert first.status == "redriven"
    assert replay.status == "already_redriven"
    assert replay.redriven_job_id == first.redriven_job_id
    assert different.status == "not_open"
    assert (await open_entries(backend)).entries == []


async def test_missing_entry_reports_not_found(clean_jobs_app: JobsApp) -> None:
    outcome = await clean_jobs_app.backend.redrive_dead_letter(new_uuid())
    assert outcome.status == "not_found"


async def test_active_singleton_reports_skipped(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id, metadata={"singleton": True})
    # A second, live singleton for the same actor occupies the unique index.
    await enqueue_and_claim(backend, worker_id, metadata={"singleton": True})
    entry = await _open_entry(backend)

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "skipped_singleton_active"
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_bulk_redrive_contains_a_singleton_conflict_per_item(
    clean_jobs_app: JobsApp,
) -> None:
    """A singleton unique violation rolls back only its own savepoint."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    singleton_source = await _failed_job(backend, worker_id, metadata={"singleton": True})
    await enqueue_and_claim(backend, worker_id, metadata={"singleton": True})
    ordinary_source = await _failed_job(backend, worker_id)
    entries = {entry.source_job_id: entry for entry in (await open_entries(backend)).entries}

    result = await backend.redrive_dead_letters(DeadLetterFilter(), limit=2, batch_size=2)

    outcomes = {outcome.dead_letter_id: outcome.status for outcome in result.outcomes}
    assert outcomes[entries[singleton_source].dead_letter_id] == "skipped_singleton_active"
    assert outcomes[entries[ordinary_source].dead_letter_id] == "redriven"
    singleton_entry = await backend.get_dead_letter(entries[singleton_source].dead_letter_id)
    ordinary_entry = await backend.get_dead_letter(entries[ordinary_source].dead_letter_id)
    assert singleton_entry is not None and singleton_entry.state == "open"
    assert ordinary_entry is not None and ordinary_entry.state == "redriven"


async def test_hard_refusals_never_clone(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)

    await _failed_job(backend, worker_id, metadata={"batch_id": str(new_uuid())})
    batch_entry = await _open_entry(backend)
    batch = await backend.redrive_dead_letter(batch_entry.dead_letter_id)
    assert batch.status == "skipped_batch_member"
    closed = await backend.get_dead_letter(batch_entry.dead_letter_id)
    assert closed is not None and closed.state == "open"

    # A workflow node is identified at capture time by its step_key; stamp it
    # while the row is running, then terminalise it the way the engine does.
    flow_id = str(new_uuid())
    node_job = await enqueue_and_claim(
        backend,
        worker_id,
        metadata={"flow_id": flow_id},
        fairness_key=flow_id,
    )
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".jobs SET step_key = $2 WHERE id = $1',  # noqa: S608
            node_job,
            "ship",
        )
        await stamp_terminal_status(conn, module_pg_schema.schema_name, node_job)
    finally:
        await conn.close()
    node_entry = next(
        entry for entry in (await open_entries(backend)).entries if entry.source_job_id == node_job
    )
    assert node_entry.owner_kind == "workflow_node"
    node = await backend.redrive_dead_letter(node_entry.dead_letter_id)
    assert node.status == "skipped_workflow_owned"
    assert node.flow_id == flow_id
    assert node.step_key == "ship"
    closed = await backend.get_dead_letter(node_entry.dead_letter_id)
    assert closed is not None and closed.state == "open"


async def test_indefinite_retry_with_an_elapsed_deadline_requires_a_budget(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id, retry_kind="indefinite")
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _set_schedule_to_close(conn, module_pg_schema.schema_name, job_id, seconds=-1)
    finally:
        await conn.close()
    await fail_running_job(backend, job_id, worker_id)
    entry = await _open_entry(backend)

    refused = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert refused.status == "skipped_deadline_required"

    redriven = await backend.redrive_dead_letter(
        entry.dead_letter_id, time_budget=timedelta(minutes=5)
    )
    assert redriven.status == "redriven"
    clone = await backend.get(redriven.redriven_job_id)  # type: ignore[arg-type]
    assert clone is not None and clone.schedule_to_close is not None


# ── Bounded bulk redrive, discard, prune ────────────────────────────────


class _RecordingPool:
    """Delegating pool that records every ``fetch``/``fetchval`` issued through it."""

    def __init__(self, pool: Any) -> None:
        self._pool = pool
        self.queries: list[tuple[str, tuple[object, ...]]] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:
            outer = self

            class _Recorder:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                async def fetch(self, sql: str, *args: object) -> Any:
                    outer.queries.append((sql, args))
                    return await self._inner.fetch(sql, *args)

                async def fetchval(self, sql: str, *args: object) -> Any:
                    outer.queries.append((sql, args))
                    return await self._inner.fetchval(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            yield _Recorder(conn)


async def test_bulk_redrive_uses_bounded_keyset_windows(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    for _ in range(5):
        await _failed_job(backend, worker_id)
    assert len((await open_entries(backend)).entries) == 5

    recording = _RecordingPool(backend._worker_pool)  # pyright: ignore[reportPrivateUsage]
    result = await _redrive_dead_letters(
        recording,  # type: ignore[arg-type]  # Why: the fake models only acquire(); the function only uses that surface.
        backend._schema_name,  # pyright: ignore[reportPrivateUsage]
        DeadLetterFilter(),
        limit=5,
        batch_size=2,
        actor_by="ops",
    )

    assert result.redriven == 5
    page_queries = [sql for sql, _ in recording.queries if "ORDER BY entered_at DESC" in sql]
    assert len(page_queries) == 3, "5 entries at batch_size=2 must be three bounded windows"
    assert (await open_entries(backend)).entries == []


async def test_discard_by_filter_and_by_ids(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    first = await _failed_job(backend, worker_id)
    second = await _failed_job(backend, worker_id)
    third = await _failed_job(backend, worker_id)
    entries = (await open_entries(backend)).entries
    by_source = {entry.source_job_id: entry.dead_letter_id for entry in entries}

    filtered = await backend.discard_dead_letters(
        DeadLetterFilter(source_job_id=first), reason="no longer needed", actor_by="ops"
    )
    assert filtered.dead_letter_ids == (by_source[first],)

    explicit = await backend.discard_dead_letters(
        [by_source[second], by_source[third]],
        reason="duplicate",
        actor_by="ops",
    )
    assert set(explicit.dead_letter_ids) == {by_source[second], by_source[third]}

    for dead_letter_id in (by_source[first], by_source[second], by_source[third]):
        closed = await backend.get_dead_letter(dead_letter_id)
        assert closed is not None
        assert closed.state == "discarded"
        assert closed.closed_by == "ops"
    assert (await open_entries(backend)).entries == []


async def test_dry_run_writes_nothing(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    redrive = await backend.redrive_dead_letters(DeadLetterFilter(), dry_run=True)
    discard = await backend.discard_dead_letters(DeadLetterFilter(), reason="preview", dry_run=True)

    assert [outcome.status for outcome in redrive.outcomes] == ["would_redrive"]
    assert discard.dead_letter_ids == (entry.dead_letter_id,)
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_prune_deletes_only_aged_closed_episodes_and_stays_bounded(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    for _ in range(3):
        await _failed_job(backend, worker_id)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await backend.discard_dead_letters(
            [entry.dead_letter_id for entry in (await open_entries(backend)).entries],
            reason="aged",
        )
        # An aged open episode must survive the aged-closed prune.
        await _seed_entry(
            conn,
            module_pg_schema.schema_name,
            actor=DEFAULT_ACTOR,
            entered_at=datetime.now(UTC) - timedelta(days=10),
        )
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "SET closed_at = clock_timestamp() - interval '10 days' "
            "WHERE state <> 'open'"
        )
        # Seeded after the backdating above, so it stays inside the retention
        # window: the prune is a window, not "delete everything closed".
        recent = await _seed_entry(
            conn,
            module_pg_schema.schema_name,
            actor=DEFAULT_ACTOR,
            entered_at=datetime.now(UTC),
        )
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "SET state = 'discarded', closed_at = clock_timestamp(), closed_by = 'test' "
            "WHERE dead_letter_id = $1",
            recent,
        )
    finally:
        await conn.close()

    first = await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=2)
    second = await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=2)
    assert first == 2
    assert second == 1
    assert await backend.prune_closed_dead_letters(timedelta(days=1)) == 0
    # Neither the aged open episode nor the recently-closed one is deleted.
    survivors = await backend.list_dead_letters(DeadLetterFilter(), limit=10)
    assert survivors.entries
    recent_survivor = await backend.get_dead_letter(recent)
    assert recent_survivor is not None and recent_survivor.state == "discarded"


async def test_closed_prune_plan_uses_the_closed_at_index(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The leader's repeated batches must not rescan the closed population."""
    backend = clean_jobs_app.backend
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _seed_plan_population(conn, module_pg_schema.schema_name)
        recording = _RecordingPool(backend._worker_pool)  # pyright: ignore[reportPrivateUsage]
        assert (
            await _prune_closed_dead_letters(
                recording,  # type: ignore[arg-type]  # Why: the recorder models the pool surface the prune uses.
                module_pg_schema.schema_name,
                timedelta(hours=12),
                batch_size=2,
            )
            == 2
        )
        sql, args = next((sql, args) for sql, args in recording.queries if "WITH doomed" in sql)
        plan_rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", *args)
    finally:
        await conn.close()

    plan = "\n".join(str(row["QUERY PLAN"]) for row in plan_rows)
    assert "Index Scan using dead_letter_entries_closed_prune_idx" in plan, plan
    assert re.search(r"Index Cond: .*closed_at <", plan), plan
    assert "Seq Scan on dead_letter_entries" not in plan, plan


# ── Plan pin ────────────────────────────────────────────────────────────


async def _seed_plan_population(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
        "'discarded', clock_timestamp() - interval '1 hour', "
        "clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, 3000)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, entered_at) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
        "clock_timestamp() "
        "FROM generate_series(1, 1000)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, entered_at) "
        "SELECT pg_catalog.uuidv7(), 1, 'target_actor', 'target_queue', 'failed', 'failed', "
        "clock_timestamp() "
        "FROM generate_series(1, 200)"
    )
    await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')


async def _plan_for(
    pool: Any,
    conn: asyncpg.Connection,
    schema: str,
    filters: DeadLetterFilter,
) -> str:
    recording = _RecordingPool(pool)
    await _list_dead_letters(recording, schema, filters, limit=50, cursor=None)  # type: ignore[arg-type]
    assert recording.queries, "the list issued no query"
    sql, args = recording.queries[0]
    rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", *args)
    return "\n".join(str(row["QUERY PLAN"]) for row in rows)


@pytest.mark.parametrize(
    ("filters", "expected_index"),
    [
        (DeadLetterFilter(), "dead_letter_entries_open_entered_idx"),
        (DeadLetterFilter(actor="target_actor"), "dead_letter_entries_open_actor_idx"),
        (DeadLetterFilter(queue="target_queue"), "dead_letter_entries_open_queue_idx"),
    ],
)
async def test_open_page_plan_uses_the_partial_index(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    filters: DeadLetterFilter,
    expected_index: str,
) -> None:
    backend = clean_jobs_app.backend
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _seed_plan_population(conn, module_pg_schema.schema_name)
        plan = await _plan_for(
            backend._worker_pool,  # pyright: ignore[reportPrivateUsage]
            conn,
            module_pg_schema.schema_name,
            filters,
        )
    finally:
        await conn.close()

    assert expected_index in plan, plan
    assert "Seq Scan on dead_letter_entries" not in plan, plan


# ── Mutual exclusion with the source job's operator retry ───────────────
#
# Redrive closes the episode as 'redriven' and leaves the source terminal;
# retry_job must not re-pend that source as well. The database arbitrates:
# the guard trigger locks every 'open'/'redriven' episode for the row and
# suppresses the UPDATE when a 'redriven' one exists. The barriers below hold
# a lock the real operation needs so both orders are deterministic rather
# than racing on scheduler timing.

_BARRIER_TIMEOUT_S = 10.0


async def _wait_for_relation_waiter(
    monitor: asyncpg.Connection,
    schema: str,
    relation: str,
) -> None:
    """Block until a session queues for a lock on one relation."""
    async with asyncio.timeout(_BARRIER_TIMEOUT_S):
        while True:
            waiting = await monitor.fetchval(
                """
                SELECT count(*)
                FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
                  AND l.locktype = 'relation' AND NOT l.granted
                """,
                schema,
                relation,
            )
            if waiting:
                return
            await asyncio.sleep(0.02)


async def _wait_for_lock_waiter(monitor: asyncpg.Connection, query_fragment: str) -> None:
    """Block until a session in this database waits on a lock running *query_fragment*."""
    async with asyncio.timeout(_BARRIER_TIMEOUT_S):
        while True:
            waiting = await monitor.fetchval(
                """
                SELECT count(*)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND query LIKE $1
                """,
                f"%{query_fragment}%",
            )
            if waiting:
                return
            await asyncio.sleep(0.02)


async def _pending_executions(backend: PostgresBackend) -> dict[str, int]:
    return await backend.count_pending_jobs([DEFAULT_ACTOR])


async def _count_redriven_clones(module_pg_schema: ModulePgSchema) -> int:
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        return int(
            await conn.fetchval(
                f'SELECT count(*) FROM "{module_pg_schema.schema_name}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
                "WHERE metadata ? 'redriven_from_job_id'"
            )
        )
    finally:
        await conn.close()


async def _dismantle_barrier(
    blocker: asyncpg.Connection,
    monitor: asyncpg.Connection,
    *tasks: asyncio.Task[Any] | None,
    rollback: bool,
) -> None:
    """Cancel unfinished work, release the held lock, and close the connections."""
    for task in tasks:
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    if rollback:
        await blocker.execute("ROLLBACK")
    await blocker.close()
    await monitor.close()


@pytest.mark.parametrize("source_status", ["failed", "crashed"])
async def test_redriven_source_is_not_retried(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    source_status: str,
) -> None:
    """After a redrive either terminal source stays terminal; only its clone runs."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    if source_status == "failed":
        job_id = await _failed_job(backend, worker_id)
    else:
        job_id = await enqueue_and_claim(backend, worker_id)
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await stamp_terminal_status(
                conn,
                module_pg_schema.schema_name,
                job_id,
                status="crashed",
                error_class="WorkerCrashed",
            )
        finally:
            await conn.close()
    entry = await _open_entry(backend)

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert outcome.status == "redriven"

    assert await backend.retry_job(job_id) is False

    source = await backend.get(job_id)
    assert source is not None and source.status == source_status
    assert await _pending_executions(backend) == {DEFAULT_ACTOR: 1}
    clone = await backend.get(outcome.redriven_job_id)  # type: ignore[arg-type]
    assert clone is not None and clone.status == "pending"
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "redriven"


async def test_legacy_redriven_episode_blocks_retry_immediately(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A legacy 'redriven' row with no clone link still guards."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "SET state = 'redriven', closed_at = clock_timestamp(), "
            "close_reason = 'redriven' WHERE dead_letter_id = $1",
            entry.dead_letter_id,
        )
    finally:
        await conn.close()

    assert await backend.retry_job(job_id) is False
    source = await backend.get(job_id)
    assert source is not None and source.status == "failed"


async def test_discarded_episode_does_not_block_source_retry(
    clean_jobs_app: JobsApp,
) -> None:
    """Discarding closes the operator episode without disabling generic retry."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    discarded = await backend.discard_dead_letters([entry.dead_letter_id], reason="resolved")
    assert discarded.dead_letter_ids == (entry.dead_letter_id,)

    assert await backend.retry_job(job_id) is True

    source = await backend.get(job_id)
    assert source is not None and source.status == "pending"
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "discarded"


async def test_batch_redrive_refusal_leaves_the_source_retryable(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id, metadata={"batch_id": str(new_uuid())})
    entry = await _open_entry(backend)

    refused = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert refused.status == "skipped_batch_member"

    assert await backend.retry_job(job_id) is True
    source = await backend.get(job_id)
    assert source is not None and source.status == "pending"
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "source_reopened"


async def test_workflow_redrive_refusal_preserves_workflow_retry_ownership(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A refused workflow redrive neither enables nor changes generic retry."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    flow_id = str(new_uuid())
    job_id = await enqueue_and_claim(
        backend,
        worker_id,
        metadata={"flow_id": flow_id},
        fairness_key=flow_id,
    )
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
    entry = await _open_entry(backend)

    refused = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert refused.status == "skipped_workflow_owned"
    with pytest.raises(WorkflowRetryRequiredError) as retry_refusal:
        await backend.retry_job(job_id)

    assert retry_refusal.value.step_key == "ship"
    assert retry_refusal.value.flow_id == flow_id
    source = await backend.get(job_id)
    assert source is not None and source.status == "failed"
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_singleton_redrive_refusal_leaves_the_source_retryable(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id, metadata={"singleton": True})
    live_singleton = await enqueue_and_claim(backend, worker_id, metadata={"singleton": True})
    entry = await _open_entry(backend)

    refused = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert refused.status == "skipped_singleton_active"
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"

    # The singleton rule is independent of the redriven guard: release the
    # live singleton, then the refused redrive must not block the retry.
    await fail_running_job(backend, live_singleton, worker_id)
    assert await backend.retry_job(job_id) is True
    source = await backend.get(job_id)
    assert source is not None and source.status == "pending"


async def test_elapsed_budget_redrive_refusal_leaves_the_source_retryable(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await enqueue_and_claim(backend, worker_id, retry_kind="indefinite")
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _set_schedule_to_close(conn, module_pg_schema.schema_name, job_id, seconds=-1)
    finally:
        await conn.close()
    await fail_running_job(backend, job_id, worker_id)
    entry = await _open_entry(backend)

    refused = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert refused.status == "skipped_deadline_required"

    assert await backend.retry_job(job_id) is True
    source = await backend.get(job_id)
    assert source is not None and source.status == "pending"


async def test_dry_run_redrive_leaves_the_source_retryable(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)

    preview = await backend.redrive_dead_letters(
        DeadLetterFilter(source_job_id=job_id), dry_run=True
    )
    assert [outcome.status for outcome in preview.outcomes] == ["would_redrive"]

    assert await backend.retry_job(job_id) is True
    source = await backend.get(job_id)
    assert source is not None and source.status == "pending"


async def test_failed_clone_can_itself_be_retried(
    clean_jobs_app: JobsApp,
) -> None:
    """The guard protects a redriven source, not the clone's own episodes."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    redriven = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert redriven.status == "redriven"
    clone_id = redriven.redriven_job_id
    assert clone_id is not None

    claimed = await backend.dispatch_batch(
        worker_id, [DEFAULT_QUEUE], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [job.id for job in claimed] == [clone_id]
    await fail_running_job(backend, clone_id, worker_id)
    clone_entry = next(
        candidate
        for candidate in (await open_entries(backend)).entries
        if candidate.source_job_id == clone_id
    )

    assert await backend.retry_job(clone_id) is True

    clone = await backend.get(clone_id)
    assert clone is not None and clone.status == "pending"
    source = await backend.get(source_id)
    assert source is not None and source.status == "failed"
    closed = await backend.get_dead_letter(clone_entry.dead_letter_id)
    assert closed is not None and closed.state == "source_reopened"


async def test_redrive_holding_the_episode_suppresses_a_concurrent_retry(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Single redrive wins: the retry waits in the guard and re-pends nothing."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    redrive_task: asyncio.Task[Any] | None = None
    retry_task: asyncio.Task[bool] | None = None
    blocking = False
    try:
        # Redrive locks the episode before its clone lookup reads
        # actor_config. Holding that unrelated table lets retry lock the
        # source and reach the guard, where it must wait on the episode.
        await blocker.execute("BEGIN")
        blocking = True
        await blocker.execute(f'LOCK TABLE "{schema}".actor_config IN ACCESS EXCLUSIVE MODE')
        redrive_task = asyncio.create_task(backend.redrive_dead_letter(entry.dead_letter_id))
        await _wait_for_relation_waiter(monitor, schema, "actor_config")

        retry_task = asyncio.create_task(backend.retry_job(job_id))
        await _wait_for_lock_waiter(monitor, f'UPDATE "{schema}".jobs')

        await blocker.execute("ROLLBACK")
        blocking = False
        outcome = await asyncio.wait_for(redrive_task, _BARRIER_TIMEOUT_S)
        retried = await asyncio.wait_for(retry_task, _BARRIER_TIMEOUT_S)
    finally:
        await _dismantle_barrier(blocker, monitor, redrive_task, retry_task, rollback=blocking)

    assert outcome.status == "redriven"
    assert retried is False
    source = await backend.get(job_id)
    assert source is not None and source.status == "failed"
    assert await _pending_executions(backend) == {DEFAULT_ACTOR: 1}
    clone = await backend.get(outcome.redriven_job_id)  # type: ignore[arg-type]
    assert clone is not None and clone.status == "pending"


async def test_bulk_redrive_holding_the_episode_suppresses_a_concurrent_retry(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The bulk redrive's SKIP LOCKED page holds the episode the same way."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    redrive_task: asyncio.Task[Any] | None = None
    retry_task: asyncio.Task[bool] | None = None
    blocking = False
    try:
        await blocker.execute("BEGIN")
        blocking = True
        await blocker.execute(f'LOCK TABLE "{schema}".actor_config IN ACCESS EXCLUSIVE MODE')
        redrive_task = asyncio.create_task(
            backend.redrive_dead_letters(DeadLetterFilter(), limit=1, batch_size=1)
        )
        await _wait_for_relation_waiter(monitor, schema, "actor_config")

        retry_task = asyncio.create_task(backend.retry_job(job_id))
        await _wait_for_lock_waiter(monitor, f'UPDATE "{schema}".jobs')

        await blocker.execute("ROLLBACK")
        blocking = False
        result = await asyncio.wait_for(redrive_task, _BARRIER_TIMEOUT_S)
        retried = await asyncio.wait_for(retry_task, _BARRIER_TIMEOUT_S)
    finally:
        await _dismantle_barrier(blocker, monitor, redrive_task, retry_task, rollback=blocking)

    assert [(outcome.dead_letter_id, outcome.status) for outcome in result.outcomes] == [
        (entry.dead_letter_id, "redriven")
    ]
    assert retried is False
    source = await backend.get(job_id)
    assert source is not None and source.status == "failed"
    assert await _pending_executions(backend) == {DEFAULT_ACTOR: 1}


async def test_retry_committing_first_makes_the_redrive_lose(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Retry wins: a waiting single redrive wakes to source_reopened; the
    bulk page skips the locked episode. Nothing is cloned twice."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)

    retry_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    redrive_task: asyncio.Task[Any] | None = None
    retry_open = False
    try:
        # Drive the production retry statement on a connection the test can
        # hold open, so the retry's own transaction is still uncommitted
        # while both redrives arrive. A committing retry_job() cannot be
        # paused between its write and its commit.
        await retry_conn.execute("BEGIN")
        retry_open = True
        retry_row = await retry_conn.fetchrow(backend._sql.retry_job, job_id)  # pyright: ignore[reportPrivateUsage]
        assert retry_row is not None, "the retry's guarded UPDATE matched no row"

        redrive_task = asyncio.create_task(backend.redrive_dead_letter(entry.dead_letter_id))
        await _wait_for_lock_waiter(
            monitor, f'FROM "{module_pg_schema.schema_name}".dead_letter_entries'
        )

        bulk = await backend.redrive_dead_letters(DeadLetterFilter(), limit=5, batch_size=5)

        await retry_conn.execute("COMMIT")
        retry_open = False
        outcome = await asyncio.wait_for(redrive_task, _BARRIER_TIMEOUT_S)
    finally:
        await _dismantle_barrier(retry_conn, monitor, redrive_task, rollback=retry_open)

    assert outcome.status == "not_open"
    assert bulk.outcomes == ()
    source = await backend.get(job_id)
    assert source is not None and source.status == "pending"
    assert await _pending_executions(backend) == {DEFAULT_ACTOR: 1}
    reopened = await backend.get_dead_letter(entry.dead_letter_id)
    assert reopened is not None and reopened.state == "source_reopened"

    clone_count = await _count_redriven_clones(module_pg_schema)
    assert clone_count == 0
