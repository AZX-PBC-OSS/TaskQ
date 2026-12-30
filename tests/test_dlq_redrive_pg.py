"""Real-PostgreSQL operator-surface pins for the dead-letter queue.

Covers the paged read, always-clone redrive (hot and archived sources), the
fail-closed and hard-refusal outcomes, idempotent replay, bounded bulk
commits, discard, the closed-episode prune (hot-``jobs`` retention, the
two bounded candidate arms, and their plan pins), the mixed-fleet legacy
prune and the assignment-resolution fallback during the ``--phase pre``
window, and the open page's partial-index plan pin. The capture side lives
in ``test_dlq_trigger_pg.py``; the
cross-backend parity lives in ``test_dlq_parity_pg.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

import taskq.backend._dlq as dlq_mod
from taskq import WorkflowRetryRequiredError
from taskq._ids import new_base62, new_uuid
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import deregister_actor, move_actor_queue
from taskq.backend._dlq import (
    _classify_unverified_redriven_sql,  # pyright: ignore[reportPrivateUsage]  # Why: the plan pins explain the production statement, never a copy that could drift from it.
    _delete_unverified_redriven_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _prune_closed_dead_letters,
    _prune_ready_sql,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _redrive_dead_letters,
    _redrive_locked,  # pyright: ignore[reportPrivateUsage]  # Why: the snapshot must be established between entry loading and the production redrive core.
)
from taskq.backend._dlq_read import _list_dead_letters, _load_entry_for_update
from taskq.backend._protocol import JobId
from taskq.backend.postgres import PostgresBackend
from taskq.connections import (
    _RetryGuard,  # pyright: ignore[reportPrivateUsage]  # Why: the batch contention pin drives one production batch attempt without the deadlock retry masking the waits-for cycle.
)
from taskq.constants import wake_channel
from taskq.dlq import DeadLetterEntry, DeadLetterFilter
from taskq.exceptions import QueueRetiringError
from taskq.migrate import apply_pending, list_applied
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker._leader_shared import prune_terminal_jobs
from taskq.worker.queue_ops import retarget_queue_overrides, retire_queue, set_queue_retiring
from taskq.worker.startup import sync_actor_config
from tests._fleet import open_fleet
from tests._pg_locks import wait_for_lock_waiter

from ._dlq_fixtures import (
    DEFAULT_ACTOR,
    DEFAULT_QUEUE,
    age_closed_episodes,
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


def _pause_assignment_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[asyncio.Event, asyncio.Event]:
    resolved = asyncio.Event()
    resume = asyncio.Event()
    original_resolver = dlq_mod.stable_current_assignment

    async def pause_after_resolution(*args: Any, **kwargs: Any) -> str | None:
        result = await original_resolver(*args, **kwargs)
        resolved.set()
        await resume.wait()
        return result

    monkeypatch.setattr(dlq_mod, "stable_current_assignment", pause_after_resolution)
    return resolved, resume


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


async def test_snapshot_isolated_redrive_sees_retirement_of_the_current_assignment(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The actor-assignment preflight must not trust an old queue snapshot."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await move_actor_queue(
        clean_pg_conn,
        DEFAULT_ACTOR,
        "retiring_assignment",
        schema=schema,
    )

    retiring_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            await set_queue_retiring(retiring_conn, "retiring_assignment", True, schema=schema)

            with pytest.raises(QueueRetiringError) as exc_info:
                await _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
            assert exc_info.value.queue == "retiring_assignment"
    finally:
        await retiring_conn.close()

    assert (await _open_entry(backend)).state == "open"


async def test_snapshot_isolated_redrive_follows_an_assignment_moved_after_its_snapshot(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The fence must cover the committed assignment, not a stale queue read."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await move_actor_queue(clean_pg_conn, DEFAULT_ACTOR, "old_assignment", schema=schema)

    moving_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            await move_actor_queue(moving_conn, DEFAULT_ACTOR, "retiring_assignment", schema=schema)
            await set_queue_retiring(moving_conn, "retiring_assignment", True, schema=schema)

            with pytest.raises(QueueRetiringError) as exc_info:
                await _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
            assert exc_info.value.queue == "retiring_assignment"
    finally:
        await moving_conn.close()

    assert (await _open_entry(backend)).state == "open"


async def test_snapshot_isolated_redrive_follows_an_assignment_created_after_its_snapshot(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An actor absent from the snapshot still needs a current-target proof."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await deregister_actor(clean_pg_conn, DEFAULT_ACTOR, schema=schema)

    assigning_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            await sync_actor_config(
                assigning_conn,
                [
                    ActorConfig(
                        actor=DEFAULT_ACTOR, max_concurrent=None, queue="retiring_assignment"
                    )
                ],
                schema=schema,
            )
            await set_queue_retiring(assigning_conn, "retiring_assignment", True, schema=schema)

            with pytest.raises(QueueRetiringError) as exc_info:
                await _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
            assert exc_info.value.queue == "retiring_assignment"
    finally:
        await assigning_conn.close()

    assert (await _open_entry(backend)).state == "open"


async def test_snapshot_isolated_redrive_fences_an_assignment_created_after_target_proof(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A committed assignment the caller's snapshot cannot see still fences.

    The assignment (and its queue's retirement) commits after the redrive
    transaction's REPEATABLE READ snapshot is fixed and before the
    assignment resolver runs, so no visible read can see either fact. The
    resolver holds the actor-scoped SHARED assignment lock and resolves
    once under it: the committed-marker probe discovers the moved-to
    queue's name, and the committed-retirement probe refuses it - the
    redrive fails closed on the queue the snapshot never saw.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await deregister_actor(clean_pg_conn, DEFAULT_ACTOR, schema=schema)
    retiring = f"late_retiring_{'q' * 241}"  # 255 characters: the public maximum.

    assigning_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    redrive_task: asyncio.Task[Any] | None = None
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            # The snapshot is now fixed: the assignment and the retirement
            # below are invisible to every plain read this transaction
            # makes, and the resolver discovers them through the committed
            # marker probes instead.
            await sync_actor_config(
                assigning_conn,
                [
                    ActorConfig(
                        actor=DEFAULT_ACTOR,
                        max_concurrent=None,
                        queue=retiring,
                    )
                ],
                schema=schema,
            )
            await set_queue_retiring(assigning_conn, retiring, True, schema=schema)

            redrive_task = asyncio.create_task(
                _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
            )
            with pytest.raises(QueueRetiringError) as exc_info:
                await redrive_task
            assert exc_info.value.queue == retiring
    finally:
        if redrive_task is not None and not redrive_task.done():
            redrive_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await redrive_task
        await assigning_conn.close()

    assert (await _open_entry(backend)).state == "open"


async def test_snapshot_isolated_redrive_wakes_an_assignment_created_after_target_proof(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The assignment proof also selects the clone's wake queue.

    Same shape as the fencing test, with a late-committed assignment onto
    an OPEN queue: the resolver discovers the committed queue the snapshot
    cannot see, the clone insert's own fence re-proves and accepts it, and
    the wake notifies that effective target - not the stored label the
    snapshot still believes in.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await deregister_actor(clean_pg_conn, DEFAULT_ACTOR, schema=schema)

    assigning_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    target_wake = asyncio.Event()

    def on_notify(_conn: asyncpg.Connection, _pid: int, _channel: str, payload: str) -> None:
        if payload == "late_open_assignment":
            target_wake.set()

    redrive_task: asyncio.Task[Any] | None = None
    try:
        await listener.add_listener(wake_channel(schema), on_notify)
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            await sync_actor_config(
                assigning_conn,
                [
                    ActorConfig(
                        actor=DEFAULT_ACTOR,
                        max_concurrent=None,
                        queue="late_open_assignment",
                    )
                ],
                schema=schema,
            )
            redrive_task = asyncio.create_task(
                _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
            )
            outcome = await redrive_task
            assert outcome.status == "redriven"

        # The clone insert wakes its stored label. The effective assignment
        # the resolver proved under the held actor lock needs its own
        # notification too, and the preflight's proof is the write's proof:
        # the actor lock froze the assignment through this commit.
        await asyncio.wait_for(target_wake.wait(), timeout=2)
    finally:
        if redrive_task is not None and not redrive_task.done():
            redrive_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await redrive_task
        await listener.close()
        await assigning_conn.close()


async def test_snapshot_isolated_insert_fence_refuses_without_a_python_preflight(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The insert-side fence owns the proof: no Python preflight required.

    A raw INSERT of the assignment-routed unpinned clone shape under a
    fixed REPEATABLE READ snapshot - after an assignment onto a retiring
    queue committed past that snapshot - is refused by
    guard_jobs_queue_not_retiring itself: the trigger takes the
    actor-scoped shared lock, discovers the committed queue through the
    marker probe, and raises the placement check violation. The Python
    resolver is an optimization and an early refusal, never the fence.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await deregister_actor(clean_pg_conn, DEFAULT_ACTOR, schema=schema)
    retiring = f"raw_insert_retiring_{new_base62(8)}"

    assigning_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            await sync_actor_config(
                assigning_conn,
                [ActorConfig(actor=DEFAULT_ACTOR, max_concurrent=None, queue=retiring)],
                schema=schema,
            )
            await set_queue_retiring(assigning_conn, retiring, True, schema=schema)

            with pytest.raises(asyncpg.CheckViolationError) as exc_info:
                await clean_pg_conn.execute(
                    f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
                    "(id, actor, queue, assignment_routed, payload, max_attempts, retry_kind) "
                    "VALUES ($1, $2, $3, true, '{}'::jsonb, 3, 'transient')",
                    new_uuid(),
                    DEFAULT_ACTOR,
                    DEFAULT_QUEUE,
                )
            assert exc_info.value.constraint_name == QueueRetiringError.constraint_name
    finally:
        await assigning_conn.close()


async def test_redrive_holding_the_actor_lock_blocks_a_concurrent_boot_sync(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The resolver's actor-scoped SHARED lock is held, not advisory.

    Once the redrive's assignment resolver returns, its actor lock is held
    through the transaction: a concurrent boot sync registering the same
    actor blocks (its INSERT statement trigger needs the EXCLUSIVE twin)
    until the redrive commits. The pause seam below parks the redrive
    between the resolver and the insert, wait_for_lock_waiter proves the
    boot sync is blocked, and releasing the pause lets both complete in
    the one lock order - the redrive first, the registration after.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await deregister_actor(clean_pg_conn, DEFAULT_ACTOR, schema=schema)

    resolved, resume = _pause_assignment_resolution(monkeypatch)
    assigning_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    redrive_task: asyncio.Task[Any] | None = None
    sync_task: asyncio.Task[Any] | None = None
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            redrive_task = asyncio.create_task(
                _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
            )
            await asyncio.wait_for(resolved.wait(), timeout=2)
            sync_task = asyncio.create_task(
                sync_actor_config(
                    assigning_conn,
                    [ActorConfig(actor=DEFAULT_ACTOR, max_concurrent=None, queue=DEFAULT_QUEUE)],
                    schema=schema,
                )
            )
            await wait_for_lock_waiter(
                monitor,
                query_fragment=["INSERT INTO", "actor_config"],
                schema=schema,
                timeout_s=5.0,
            )
            resume.set()
            outcome = await redrive_task
            assert outcome.status == "redriven"
        # The redrive transaction committed; the registration's EXCLUSIVE
        # actor lock is granted and its own commit follows.
        await asyncio.wait_for(sync_task, timeout=5)
    finally:
        resume.set()
        for task in (redrive_task, sync_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
        await monitor.close()
        await assigning_conn.close()


async def test_batch_redrive_holds_every_override_target_lock_through_the_batch(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every durable target in a bulk redrive joins the ordered lock set.

    The batch holds its first clone's target lock while cloning the next
    entry. If a second durable target is omitted from the batch's sorted
    pre-acquisition, that target can retire while the batch is still
    cloning, and the next clone is refused instead of completing.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    hash_rows = await clean_pg_conn.fetch(
        "SELECT q, pg_catalog.hashtextextended("
        "pg_catalog.format('taskq:queue_retirement:%s:%s', $1::text, q), 0) AS lock_key "
        "FROM unnest($2::text[]) AS q",
        schema,
        ["override_alpha", "override_beta"],
    )
    by_hash = sorted(
        ((str(row["q"]), int(row["lock_key"])) for row in hash_rows),
        key=lambda item: item[1],
    )
    low_target, high_target = by_hash[0][0], by_hash[-1][0]
    await sync_actor_config(
        clean_pg_conn,
        [
            ActorConfig(actor="redrive_a", max_concurrent=None, queue="home"),
            ActorConfig(actor="redrive_b", max_concurrent=None, queue="home"),
        ],
        schema=schema,
    )
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(
        backend,
        worker_id,
        actor="redrive_a",
        queue_override=low_target,
    )
    high_source = await _failed_job(
        backend,
        worker_id,
        actor="redrive_b",
        queue_override=high_target,
    )
    # Newest-first batch order puts the higher-hashed target first. Retirement
    # and the actor move below exercise the same pair in canonical hash order.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the source id is bound.
        "SET entered_at = clock_timestamp() + interval '1 second' WHERE source_job_id = $1",
        high_source,
    )

    original_redrive = dlq_mod._redrive_locked
    first_clone_done = asyncio.Event()
    resume_second_clone = asyncio.Event()
    redrive_count = 0

    async def pause_after_first_clone(*args: Any, **kwargs: Any) -> Any:
        nonlocal redrive_count
        outcome = await original_redrive(*args, **kwargs)
        if outcome.status == "redriven":
            redrive_count += 1
            if redrive_count == 1:
                first_clone_done.set()
                await resume_second_clone.wait()
        return outcome

    monkeypatch.setattr(dlq_mod, "_redrive_locked", pause_after_first_clone)
    guard = _RetryGuard(
        backend._worker_pool,  # pyright: ignore[reportPrivateUsage]  # Why: the production batch's own pool.
        "redrive_dead_letters",
    )
    batch_task = asyncio.create_task(
        dlq_mod._one_redrive_batch(
            guard,
            pool_schema=schema,
            filters=DeadLetterFilter(),
            take=2,
            cursor=None,
            request_id=None,
            actor_by=None,
            max_attempts=None,
            time_budget=None,
            dry_run=False,
            statement_timeout_ms=5000,
        )
    )
    retiring_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    retire_task: asyncio.Task[Any] | None = None
    try:
        await asyncio.wait_for(first_clone_done.wait(), timeout=5)
        # The second target must already be fenced before the first clone
        # commits. Otherwise retirement lands mid-batch and the next clone
        # raises QueueRetiringError instead of finishing the batch.
        retire_task = asyncio.create_task(retire_queue(retiring_conn, low_target, schema=schema))
        await wait_for_lock_waiter(
            monitor,
            query_fragment=f'INSERT INTO "{schema}".queues',
            timeout_s=5.0,
        )
        resume_second_clone.set()
        batch_result, retire_result = await asyncio.gather(batch_task, retire_task)
    finally:
        resume_second_clone.set()
        for task in (batch_task, retire_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
        await monitor.close()
        await retiring_conn.close()

    outcomes = batch_result[0]
    assert [outcome.status for outcome in outcomes] == ["redriven", "redriven"]
    assert retire_result.retiring_at is not None


async def test_batch_redrive_locks_pinned_sources_against_midbatch_retargeting(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source's durable target cannot change after the batch locks it."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id, queue_override="override_first")
    second_source = await _failed_job(backend, worker_id, queue_override="override_second")
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the source id is bound.
        "SET entered_at = clock_timestamp() + interval '1 second' WHERE source_job_id = $1",
        second_source,
    )

    original_redrive = dlq_mod._redrive_locked
    first_clone_done = asyncio.Event()
    resume_second_clone = asyncio.Event()
    redrive_count = 0

    async def pause_after_first_clone(*args: Any, **kwargs: Any) -> Any:
        nonlocal redrive_count
        outcome = await original_redrive(*args, **kwargs)
        if outcome.status == "redriven":
            redrive_count += 1
            if redrive_count == 1:
                first_clone_done.set()
                await resume_second_clone.wait()
        return outcome

    monkeypatch.setattr(dlq_mod, "_redrive_locked", pause_after_first_clone)
    guard = _RetryGuard(
        backend._worker_pool,  # pyright: ignore[reportPrivateUsage]  # Why: the production batch's own pool.
        "redrive_dead_letters",
    )
    batch_task = asyncio.create_task(
        dlq_mod._one_redrive_batch(
            guard,
            pool_schema=schema,
            filters=DeadLetterFilter(),
            take=2,
            cursor=None,
            request_id=None,
            actor_by=None,
            max_attempts=None,
            time_budget=None,
            dry_run=False,
            statement_timeout_ms=5000,
        )
    )
    retarget_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    retarget_task: asyncio.Task[Any] | None = None
    try:
        await asyncio.wait_for(first_clone_done.wait(), timeout=5)
        retarget_task = asyncio.create_task(
            retarget_queue_overrides(
                retarget_conn,
                "override_second",
                to_queue="override_retargeted",
                schema=schema,
            )
        )
        await wait_for_lock_waiter(
            monitor,
            query_fragment="SET queue_override",
            schema=schema,
            timeout_s=5.0,
        )
        resume_second_clone.set()
        batch_result, retarget_result = await asyncio.gather(batch_task, retarget_task)
    finally:
        resume_second_clone.set()
        for task in (batch_task, retarget_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
        await monitor.close()
        await retarget_conn.close()

    assert [outcome.status for outcome in batch_result[0]] == ["redriven", "redriven"]
    assert retarget_result.retargeted == 1


async def test_snapshot_isolated_redrive_holds_the_assignment_fence_through_the_clone_write(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The clone insert's no-assignment proof must be held through the write.

    The insert-side fence proves the actor's committed current assignment
    under the actor-scoped shared lock and holds it through the redrive
    transaction's commit: a registration that starts after the proof
    waits for that commit, so the clone can never land beside a later
    assignment that re-routes it to a queue nobody proved. Without the
    held fence the redrive would publish an assignment-routed clone whose
    actor was concurrently being placed on an unproved queue.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await deregister_actor(clean_pg_conn, DEFAULT_ACTOR, schema=schema)

    assigning_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    registering: asyncio.Task[object] | None = None
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            outcome = await _redrive_locked(
                clean_pg_conn,
                schema,
                locked_entry,
                request_id=None,
                actor_by=None,
                max_attempts=None,
                time_budget=None,
                dry_run=False,
            )
            assert outcome.status == "redriven"

            registering = asyncio.create_task(
                sync_actor_config(
                    assigning_conn,
                    [ActorConfig(actor=DEFAULT_ACTOR, max_concurrent=None, queue="q")],
                    schema=schema,
                )
            )
            await wait_for_lock_waiter(
                monitor,
                query_fragment=["INSERT INTO", "actor_config"],
                schema=schema,
                timeout_s=5.0,
            )
        await registering
    finally:
        if registering is not None and not registering.done():
            registering.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await registering
        await monitor.close()
        await assigning_conn.close()

    assert (
        await clean_pg_conn.fetchval(
            f'SELECT state FROM "{schema}".dead_letter_entries WHERE dead_letter_id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is bound.
            entry.dead_letter_id,
        )
        == "redriven"
    )


async def test_snapshot_isolated_redrive_follows_an_assignment_moved_to_an_open_queue(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The currency proof must not over-refuse a move to a live queue.

    A stale selection is wrong in both directions: after a committed move
    to an OPEN queue, the redrive must still publish (the effective target
    is that queue, and it is open), while the old queue's post-snapshot
    retirement must not be probed against the clone. Without the committed
    current-assignment resolution the preflight would probe the retired old
    queue and refuse a perfectly safe redrive.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    await move_actor_queue(clean_pg_conn, DEFAULT_ACTOR, "old_assignment", schema=schema)

    moving_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    target_wake = asyncio.Event()

    def on_notify(_conn: asyncpg.Connection, _pid: int, _channel: str, payload: str) -> None:
        if payload == "q":
            target_wake.set()

    try:
        await listener.add_listener(wake_channel(schema), on_notify)
        try:
            async with clean_pg_conn.transaction(isolation="repeatable_read"):
                locked_entry = await _load_entry_for_update(
                    clean_pg_conn, schema, entry.dead_letter_id
                )
                assert locked_entry is not None
                await move_actor_queue(moving_conn, DEFAULT_ACTOR, "q", schema=schema)
                await retire_queue(moving_conn, "old_assignment", schema=schema)

                outcome = await _redrive_locked(
                    clean_pg_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
                assert outcome.status == "redriven"
                assert outcome.redriven_job_id is not None
        finally:
            await moving_conn.close()

        # NOTIFY is delivered on the outer transaction's commit, not on the
        # redrive core's nested savepoint release.
        await asyncio.wait_for(target_wake.wait(), timeout=2)
    finally:
        await listener.close()

    # Read through a fresh statement snapshot: inside the caller's fixed
    # snapshot the join's actor_config leg is the stale assignment, which is
    # exactly the blindness this test pins the repair of.
    effective = await clean_pg_conn.fetchval(
        f"SELECT COALESCE(ac.queue, j.queue) "  # noqa: S608  # Why: fixture-owned schema identifier; ids are bound.
        f'FROM "{schema}".jobs AS j '
        f'LEFT JOIN "{schema}".actor_config AS ac ON ac.actor = j.actor '
        "WHERE j.id = $1",
        outcome.redriven_job_id,
    )
    assert effective == "q"
    assert (await open_entries(backend)).entries == []


async def test_snapshot_isolated_redrive_falls_back_to_the_label_once_the_actor_is_deregistered(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A deregistered actor's committed answer is "no assignment", not a ghost.

    The three-way probe's clean arm (no committed marker row) must fall
    back to the clone's stored label exactly the way a visible absent
    assignment always has. A stale-visible implementation instead probes
    the ghost queue - visible in the snapshot, deregistered after it - and
    refuses once that queue retires, so the committed "no assignment"
    answer keeps the redrive publishable on the row's own label.
    """
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    job_id = await _failed_job(backend, worker_id)
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    stored_label = await clean_pg_conn.fetchval(
        f'SELECT queue FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; id is bound.
        job_id,
    )
    await move_actor_queue(clean_pg_conn, DEFAULT_ACTOR, "moved_then_gone", schema=schema)

    moving_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with clean_pg_conn.transaction(isolation="repeatable_read"):
            locked_entry = await _load_entry_for_update(clean_pg_conn, schema, entry.dead_letter_id)
            assert locked_entry is not None
            await deregister_actor(moving_conn, DEFAULT_ACTOR, schema=schema)
            await retire_queue(moving_conn, "moved_then_gone", schema=schema)

            outcome = await _redrive_locked(
                clean_pg_conn,
                schema,
                locked_entry,
                request_id=None,
                actor_by=None,
                max_attempts=None,
                time_budget=None,
                dry_run=False,
            )
            assert outcome.status == "redriven"
            assert outcome.redriven_job_id is not None
    finally:
        await moving_conn.close()

    effective = await clean_pg_conn.fetchval(
        f"SELECT COALESCE(ac.queue, j.queue) "  # noqa: S608  # Why: fixture-owned schema identifier; ids are bound.
        f'FROM "{schema}".jobs AS j '
        f'LEFT JOIN "{schema}".actor_config AS ac ON ac.actor = j.actor '
        "WHERE j.id = $1",
        outcome.redriven_job_id,
    )
    assert effective == stored_label
    assert (await open_entries(backend)).entries == []


async def test_redrive_wakes_a_retargeted_override_target(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_id = await _failed_job(backend, worker_id, queue_override="initial_override_q")
    entry = await _open_entry(backend)
    schema = module_pg_schema.schema_name
    moved_queue = "moved_default_q"
    retargeted = "retarget_wake_q"
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{schema}".jobs SET queue_override = $2 WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; values are bound.
            source_id,
            retargeted,
        )
        await conn.execute(
            f'UPDATE "{schema}".actor_config SET queue = $2 WHERE actor = $1',  # noqa: S608
            DEFAULT_ACTOR,
            moved_queue,
        )
    finally:
        await conn.close()

    target_wake = asyncio.Event()
    notification_payloads: list[str] = []

    def on_notify(_conn: asyncpg.Connection, _pid: int, _channel: str, payload: str) -> None:
        notification_payloads.append(payload)
        if payload == retargeted:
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

    assert notification_payloads.count(retargeted) == 1, notification_payloads
    assert moved_queue not in notification_payloads, (
        "the redrive wake named the actor's current assignment instead of the "
        "row's retargeted durable override: "
        f"{notification_payloads}"
    )
    assert (
        await backend.dispatch_batch(
            worker_id, [moved_queue], limit=10, lock_lease=timedelta(seconds=60)
        )
        == []
    )
    claimed = await backend.dispatch_batch(
        worker_id, [retargeted], limit=10, lock_lease=timedelta(seconds=60)
    )
    assert [job.id for job in claimed] == [outcome.redriven_job_id]
    assert claimed[0].claimed_routing_queue == retargeted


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
                f'SELECT count(*) FROM "{module_pg_schema.schema_name}".jobs WHERE id = $1',  # noqa: S608  # Why: generated schema identifier; the id is $1-bound.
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

    # Archiving already verified the source absent. Redriving from the archive
    # must preserve that verdict rather than retaining the closed episode
    # forever behind a fresh hot-jobs probe.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        assert (
            await _episode_verdict(conn, module_pg_schema.schema_name, entry.dead_letter_id)
        ) == (
            "redriven",
            False,
        )
        await age_closed_episodes(
            conn,
            module_pg_schema.schema_name,
            age=timedelta(days=10),
            dead_letter_ids=[entry.dead_letter_id],
        )
    finally:
        await conn.close()
    assert await backend.prune_closed_dead_letters(timedelta(days=1)) == 1
    assert await backend.get_dead_letter(entry.dead_letter_id) is None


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
            f'DELETE FROM "{module_pg_schema.schema_name}".jobs_archive WHERE id = $1',  # noqa: S608  # Why: generated schema identifier; the id is $1-bound.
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
            f'UPDATE "{module_pg_schema.schema_name}".jobs SET step_key = $2 WHERE id = $1',  # noqa: S608  # Why: generated schema identifier; both values are binds.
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
    """Delegating pool that records every statement issued through it."""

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

                async def execute(self, sql: str, *args: object) -> Any:
                    outer.queries.append((sql, args))
                    return await self._inner.execute(sql, *args)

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


async def test_redrive_batch_reuses_assignment_checks_for_present_and_absent_actors(
    clean_jobs_app: JobsApp,
) -> None:
    """The redrive batch's invariant probes are bounded by the BATCH, not
    the entry count: one isolation answer and one batched shared-lock
    statement serve a whole window of distinct unpinned actors, and no
    per-entry resolution re-issues its own single-actor lock statement."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    actors = ["probe_actor_a", "probe_actor_b", "probe_actor_c", "probe_actor_absent"]
    async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: the test-only registration seam the module's sibling tests use.
        await sync_actor_config(
            conn,
            [
                ActorConfig(actor=actor, max_concurrent=None, queue=DEFAULT_QUEUE)
                for actor in actors
            ],
            schema=backend._schema_name,  # pyright: ignore[reportPrivateUsage]
        )
    for actor in actors:
        await _failed_job(backend, worker_id, actor=actor)
    assert len((await open_entries(backend)).entries) == 4
    async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: the same registration seam as the setup above.
        await deregister_actor(
            conn,
            "probe_actor_absent",
            schema=backend._schema_name,  # pyright: ignore[reportPrivateUsage]
        )

    recording = _RecordingPool(backend._worker_pool)  # pyright: ignore[reportPrivateUsage]
    result = await _redrive_dead_letters(
        recording,  # type: ignore[arg-type]  # Why: the fake models only acquire(); the function only uses that surface.
        backend._schema_name,  # pyright: ignore[reportPrivateUsage]
        DeadLetterFilter(),
        limit=4,
        batch_size=4,
        actor_by="ops",
    )

    assert result.redriven == 4, [o.status for o in result.outcomes]
    assert (await open_entries(backend)).entries == []
    isolation_probes = [sql for sql, _ in recording.queries if "transaction_isolation" in sql]
    assert len(isolation_probes) == 1, (
        "one isolation answer must serve the whole window, never one probe "
        f"per entry; got {len(isolation_probes)}: {isolation_probes!r}"
    )
    batched_actor_locks = [
        sql for sql, _ in recording.queries if "taskq:actor_assignment:%s:%s" in sql
    ]
    assert len(batched_actor_locks) == 1, "one batched shared-lock statement per window"
    # The actor and queue singular shared locks spell identically and differ
    # only in the bound key, so the pin reads the argument: no per-entry
    # actor lock may remain once the window pre-acquired them all.
    per_entry_actor_locks = [
        sql
        for sql, args in recording.queries
        if "pg_advisory_xact_lock_shared(pg_catalog.hashtextextended($1, 0))" in sql
        and args
        and isinstance(args[0], str)
        and args[0].startswith("taskq:actor_assignment:")
    ]
    assert per_entry_actor_locks == [], (
        "an entry whose window pre-acquired the shared actor locks must not "
        "issue its own single-actor lock statement, including when the bulk "
        "read proved its actor assignment absent"
    )
    assert not [sql for sql, _ in recording.queries if "SELECT ac.queue FROM" in sql], (
        "the bulk read's proved absence must be reused instead of re-read per entry"
    )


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


# ── The prune's hot-jobs retention and bounded work ──────────────────────
#
# A 'redriven' episode is the record retry_job's redriven-source guard reads,
# so it must outlive the retention window for as long as its source job is in
# hot jobs. The verdict lives on the row (01.00.52_03's source_in_hot_jobs),
# written by 01.00.52_05's triggers, so the prune spends its batch only on
# rows no retry can still act on: a retained row is not a candidate at all,
# and so can never occupy the window and starve the rows queued behind it.


def _plan_nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten an ``EXPLAIN (FORMAT JSON)`` plan tree."""
    nodes = [node]
    for child in node.get("Plans", []):
        nodes.extend(_plan_nodes(child))
    return nodes


async def _explain_json(
    conn: asyncpg.Connection,
    sql: str,
    *args: object,
) -> dict[str, Any]:
    row = await conn.fetchrow(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *args)
    assert row is not None
    return json.loads(str(row["QUERY PLAN"]))[0]["Plan"]


async def _entry_for_source(backend: PostgresBackend, source_job_id: UUID) -> DeadLetterEntry:
    entries = [
        entry
        for entry in (await open_entries(backend)).entries
        if entry.source_job_id == source_job_id
    ]
    assert len(entries) == 1, entries
    return entries[0]


async def _redrive_failed_job(
    backend: PostgresBackend, worker_id: UUID
) -> tuple[JobId, UUID, UUID]:
    """Fail a job, redrive it, and return ``(source, episode, clone)``."""
    source_id = await _failed_job(backend, worker_id)
    entry = await _entry_for_source(backend, source_id)
    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert outcome.status == "redriven"
    assert outcome.redriven_job_id is not None
    return source_id, entry.dead_letter_id, outcome.redriven_job_id


async def _discard_failed_job(backend: PostgresBackend, worker_id: UUID) -> tuple[JobId, UUID]:
    source_id = await _failed_job(backend, worker_id)
    entry = await _entry_for_source(backend, source_id)
    await backend.discard_dead_letters([entry.dead_letter_id], reason="aged")
    return source_id, entry.dead_letter_id


async def _episode_verdict(
    conn: asyncpg.Connection, schema: str, dead_letter_id: UUID
) -> tuple[str, bool | None]:
    rec = await conn.fetchrow(
        f'SELECT state, source_in_hot_jobs FROM "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
        "WHERE dead_letter_id = $1",
        dead_letter_id,
    )
    assert rec is not None
    return rec["state"], rec["source_in_hot_jobs"]


async def _seed_terminal_source(
    conn: asyncpg.Connection, schema: str, *, status: str = "failed"
) -> JobId:
    """One terminal source row, as the terminal writers leave it."""
    job_id: UUID = await conn.fetchval(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
        "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, finished_at) "
        "VALUES (pg_catalog.uuidv7(), 'test_actor', 'default', '{}'::jsonb, "
        f"$1::\"{schema}\".job_status, 1, 3, 'transient', clock_timestamp()) "
        "RETURNING id",
        status,
    )
    return JobId(job_id)


async def _seed_closed_episode(
    conn: asyncpg.Connection,
    schema: str,
    source_job_id: JobId,
    *,
    state: str,
    closed_age: timedelta,
    original_status: str = "failed",
) -> UUID:
    """One aged closed episode in *state* for *source_job_id*.

    A 'redriven' row is stamped by the installed trigger exactly as a real
    redrive leaves it; a suite that needs the pre-column shape clears the
    verdict afterwards (:func:`_forget_hot_jobs_verdict`).
    """
    dead_letter_id: UUID = await conn.fetchval(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at) "
        "VALUES ($1, 1, 'test_actor', 'default', $4, 'failed', $2, "
        "clock_timestamp() - interval '2 days', clock_timestamp() - $3::interval) "
        "RETURNING dead_letter_id",
        source_job_id,
        state,
        closed_age,
        original_status,
    )
    return dead_letter_id


async def _forget_hot_jobs_verdict(
    conn: asyncpg.Connection, schema: str, dead_letter_id: UUID
) -> None:
    """Give one episode the shape a pre-01.00.52 row has: no verdict."""
    await conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
        "SET source_in_hot_jobs = NULL WHERE dead_letter_id = $1",
        dead_letter_id,
    )
    assert (await _episode_verdict(conn, schema, dead_letter_id))[1] is None


async def _archive_failed_jobs(conn: asyncpg.Connection, schema: str) -> None:
    """Move terminal jobs to jobs_archive through the real sweep."""
    await prune_terminal_jobs(
        conn,
        retention_per_status={"failed": timedelta(0)},
        archive_retention=timedelta(days=30),
        schema=schema,
    )


async def test_prune_retains_a_redriven_episode_until_its_source_leaves_hot_jobs(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The guard outlives the retention window for as long as it is needed.

    An aged 'discarded' episode is pruned; an aged 'redriven' one is kept
    while its source is in hot jobs, so the source stays unretryable. Once the
    source is archived - the real retention sweep, which deletes the hot row
    and leaves it in jobs_archive - the unblock trigger flips the verdict and
    the next prune deletes the episode.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    # The redrive is seeded last: it leaves a pending clone in the default
    # queue, and a later enqueue on that queue would be claimed behind it.
    _, discarded_id = await _discard_failed_job(backend, worker_id)
    source_id, redriven_id, clone_id = await _redrive_failed_job(backend, worker_id)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await age_closed_episodes(
            conn, schema, age=timedelta(days=10), dead_letter_ids=[redriven_id, discarded_id]
        )
        assert (await _episode_verdict(conn, schema, redriven_id)) == ("redriven", True), (
            "the redrive must stamp the source as present in hot jobs"
        )
    finally:
        await conn.close()

    assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10) == 1
    retained = await backend.get_dead_letter(redriven_id)
    assert retained is not None and retained.state == "redriven", (
        "the aged redriven episode is the source's retry guard; it must survive"
    )
    assert await backend.get_dead_letter(discarded_id) is None
    assert await backend.retry_job(source_id) is False
    source = await backend.get(source_id)
    assert source is not None and source.status == "failed"

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _archive_failed_jobs(conn, schema)
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
                source_id,
            )
            == 0
        )
        assert (await _episode_verdict(conn, schema, redriven_id)) == ("redriven", False), (
            "the archiving delete must verify the source absent and unblock the episode"
        )
    finally:
        await conn.close()

    assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10) == 1
    assert await backend.get_dead_letter(redriven_id) is None
    # Nothing can re-pend an archived source, so the episode was dead weight.
    assert await backend.retry_job(source_id) is False
    assert await backend.get(JobId(clone_id)) is not None


async def test_crashed_source_deletion_unblocks_a_redriven_episode(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The jobs-delete trigger covers crashed sources as well as failed ones."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        source_id = await _seed_terminal_source(conn, schema, status="crashed")
        episode_id = await _seed_closed_episode(
            conn,
            schema,
            source_id,
            state="redriven",
            closed_age=timedelta(days=10),
            original_status="crashed",
        )
        assert (await _episode_verdict(conn, schema, episode_id)) == ("redriven", True)

        await conn.execute(
            f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            source_id,
        )
        assert (await _episode_verdict(conn, schema, episode_id)) == ("redriven", False)
    finally:
        await conn.close()

    assert await backend.prune_closed_dead_letters(timedelta(days=1)) == 1
    assert await backend.get_dead_letter(episode_id) is None


@pytest.mark.parametrize("terminal_status", ["succeeded", "cancelled", "abandoned"])
async def test_legacy_redriven_episode_unblocks_after_a_reopened_source_leaves_hot_jobs(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    terminal_status: str,
) -> None:
    """A pre-guard retry may have moved a redriven source to another terminal state.

    That legacy source can subsequently be archived from any terminal status.
    Its departure must release the old episode just as a still-failed source's does.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        source_id = await _seed_terminal_source(conn, schema, status=terminal_status)
        episode_id = await _seed_closed_episode(
            conn,
            schema,
            source_id,
            state="redriven",
            closed_age=timedelta(days=10),
        )
        assert (await _episode_verdict(conn, schema, episode_id)) == ("redriven", True)

        assert await backend.retry_job(source_id) is False
        source = await backend.get(source_id)
        assert source is not None and source.status == terminal_status

        await conn.execute(
            f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            source_id,
        )
        assert (await _episode_verdict(conn, schema, episode_id)) == ("redriven", False)
    finally:
        await conn.close()

    assert await backend.prune_closed_dead_letters(timedelta(days=1)) == 1
    assert await backend.get_dead_letter(episode_id) is None


async def test_prune_never_starves_eligible_episodes_behind_retained_redriven_rows(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """More retained rows than the batch never blocks the drain.

    Five aged 'redriven' episodes whose sources stay hot are interleaved,
    by close time, with four eligible episodes (two discarded, two whose
    sources left hot jobs). A batch of three must reach the eligible rows on
    every call and never report an empty batch while any remain.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        retained: list[tuple[JobId, UUID]] = []
        for _ in range(5):
            source_id = await _seed_terminal_source(conn, schema)
            redriven_id = await _seed_closed_episode(
                conn, schema, source_id, state="redriven", closed_age=timedelta(days=10)
            )
            assert (await _episode_verdict(conn, schema, redriven_id)) == ("redriven", True)
            retained.append((source_id, redriven_id))

        # Eligible rows both older and newer than every retained one.
        eligible = [
            await _seed_closed_episode(
                conn,
                schema,
                await _seed_terminal_source(conn, schema),
                state="discarded",
                closed_age=timedelta(days=12),
            ),
            # No source row was ever created, so the trigger verified it absent.
            await _seed_closed_episode(
                conn, schema, new_uuid(), state="redriven", closed_age=timedelta(days=11)
            ),
            await _seed_closed_episode(
                conn,
                schema,
                await _seed_terminal_source(conn, schema),
                state="discarded",
                closed_age=timedelta(days=9),
            ),
            await _seed_closed_episode(
                conn, schema, new_uuid(), state="redriven", closed_age=timedelta(days=8)
            ),
        ]
    finally:
        await conn.close()

    counts: list[int] = []
    # Bounded so a drain that never reaches an empty batch fails here with
    # the collected counts instead of hanging until the suite timeout.
    for _ in range(10):
        deleted = await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=3)
        counts.append(deleted)
        if deleted == 0:
            break
    else:
        pytest.fail(f"the prune drain never reached an empty batch: {counts}")
    assert counts == [3, 1, 0], (
        "every batch must reach eligible rows, oldest first, and the drain must not "
        f"stop on an empty batch while any remain: {counts}"
    )
    for dead_letter_id in eligible:
        assert await backend.get_dead_letter(dead_letter_id) is None
    for source_id, redriven_id in retained:
        kept = await backend.get_dead_letter(redriven_id)
        assert kept is not None and kept.state == "redriven"
        assert await backend.retry_job(source_id) is False


async def test_prune_self_heals_legacy_unverified_redriven_rows(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Pre-01.00.52 rows are resolved once, in bounded batches, and parked.

    A legacy row whose source is gone is deleted; one whose source is hot is
    parked TRUE, which removes it from both candidate indexes so the next tick
    re-reads nothing.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        hot_source = await _seed_terminal_source(conn, schema)
        hot_episode = await _seed_closed_episode(
            conn, schema, hot_source, state="redriven", closed_age=timedelta(days=10)
        )
        # No source row was ever created: the shape of a pre-01.00.52 episode
        # whose source was deleted before the verdict column existed.
        gone_episode = await _seed_closed_episode(
            conn, schema, new_uuid(), state="redriven", closed_age=timedelta(days=10)
        )
        for episode in (hot_episode, gone_episode):
            await _forget_hot_jobs_verdict(conn, schema, episode)
    finally:
        await conn.close()

    assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=2) == 1
    parked = await backend.get_dead_letter(hot_episode)
    assert parked is not None and parked.state == "redriven"
    assert await backend.get_dead_letter(gone_episode) is None
    assert await backend.retry_job(hot_source) is False
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        assert (await _episode_verdict(conn, schema, hot_episode)) == ("redriven", True)
    finally:
        await conn.close()

    # Drained: the parked row left both candidate indexes, so the arm that
    # resolved it has nothing to read and the prune is a no-op.
    assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=2) == 0
    still_parked = await backend.get_dead_letter(hot_episode)
    assert still_parked is not None and still_parked.state == "redriven"


async def test_prune_spends_the_unverified_arm_only_on_the_remaining_budget(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A full ready batch skips the legacy arm entirely."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        for closed_age in (timedelta(days=12), timedelta(days=11)):
            await _seed_closed_episode(
                conn,
                schema,
                await _seed_terminal_source(conn, schema),
                state="discarded",
                closed_age=closed_age,
            )
        legacy_episode = await _seed_closed_episode(
            conn, schema, new_uuid(), state="redriven", closed_age=timedelta(days=10)
        )
        await _forget_hot_jobs_verdict(conn, schema, legacy_episode)
    finally:
        await conn.close()

    recording = _RecordingPool(backend._worker_pool)  # pyright: ignore[reportPrivateUsage]
    assert (
        await _prune_closed_dead_letters(
            recording,  # type: ignore[arg-type]  # Why: the recorder models the pool surface the prune uses.
            schema,
            timedelta(days=1),
            batch_size=2,
        )
        == 2
    )
    assert not [sql for sql, _ in recording.queries if "WITH unverified" in sql], (
        "the ready arm filled the batch, so the legacy arm must not spend any budget"
    )
    assert await backend.get_dead_letter(legacy_episode) is not None

    # The legacy arm only gets what the next batch leaves over.
    assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=2) == 1
    assert await backend.get_dead_letter(legacy_episode) is None


async def test_prune_never_parks_a_row_a_concurrent_source_delete_unblocked(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A concurrent unblock wins over the prune's hot verdict.

    While a source delete holds its episode's row, the legacy arm skips the
    locked row (SKIP LOCKED) instead of parking it TRUE. The delete's FALSE
    verdict survives, and the next prune deletes the row.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    deleting = False
    try:
        source_id = await _seed_terminal_source(conn, schema)
        episode = await _seed_closed_episode(
            conn, schema, source_id, state="redriven", closed_age=timedelta(days=10)
        )
        await _forget_hot_jobs_verdict(conn, schema, episode)
        await conn.execute("BEGIN")
        deleting = True
        await conn.execute(
            f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            source_id,
        )

        assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10) == 0, (
            "the candidate row is locked by the in-flight delete; the legacy arm must skip it"
        )

        await conn.execute("COMMIT")
        deleting = False
        assert (await _episode_verdict(conn, schema, episode)) == ("redriven", False), (
            "the prune must never overwrite the concurrent unblock's FALSE verdict"
        )
    finally:
        if deleting:
            await conn.execute("ROLLBACK")
        await conn.close()

    assert await backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10) == 1
    assert await backend.get_dead_letter(episode) is None


async def test_unblock_survives_a_redrive_holding_the_episode_rows_lock(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A source delete that waits behind a redrive keeps its FALSE verdict.

    The redrive closes the episode while the delete is already waiting on that
    row, so the delete's unblock wakeup lands after the redrive's TRUE stamp
    and must overwrite it. Neither side may deadlock: the redrive never locks
    the source row, and the delete reaches the episode only after its own
    source row.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_id = await _failed_job(backend, worker_id)
    entry = await _entry_for_source(backend, source_id)

    gate = await asyncpg.connect(module_pg_schema.pg_dsn)
    deleter = await asyncpg.connect(module_pg_schema.pg_dsn)
    monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
    redrive_task: asyncio.Task[Any] | None = None
    delete_task: asyncio.Task[Any] | None = None
    gate_open = False
    delete_open = False
    try:
        # Hold the table the redrive's clone lookup reads, so the redrive
        # takes the episode row's lock first and then waits here.
        await gate.execute("BEGIN")
        gate_open = True
        await gate.execute(f'LOCK TABLE "{schema}".actor_config IN ACCESS EXCLUSIVE MODE')
        redrive_task = asyncio.create_task(backend.redrive_dead_letter(entry.dead_letter_id))
        await _wait_for_relation_waiter(monitor, schema, "actor_config")

        # The delete now reaches the unblock trigger, which must wait on the
        # episode row the redrive holds.
        await deleter.execute("BEGIN")
        delete_open = True
        delete_task = asyncio.create_task(
            deleter.execute(
                f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
                source_id,
            )
        )
        await _wait_for_lock_waiter(
            monitor,
            f'DELETE FROM "{schema}".jobs',  # noqa: S608  # Why: a pg_stat_activity LIKE pattern, never executed.
        )

        await gate.execute("ROLLBACK")
        gate_open = False
        outcome = await asyncio.wait_for(redrive_task, _BARRIER_TIMEOUT_S)
        await asyncio.wait_for(delete_task, _BARRIER_TIMEOUT_S)
        await deleter.execute("COMMIT")
        delete_open = False
    finally:
        await _dismantle_barrier(gate, monitor, redrive_task, delete_task, rollback=gate_open)
        if delete_open:
            await deleter.execute("ROLLBACK")
        await deleter.close()

    assert outcome.status == "redriven"
    clone = await backend.get(outcome.redriven_job_id)  # type: ignore[arg-type]
    assert clone is not None and clone.status == "pending"
    assert await backend.retry_job(source_id) is False
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        assert (await _episode_verdict(conn, schema, entry.dead_letter_id)) == (
            "redriven",
            False,
        ), "the delete's unblock wakeup must land after the redrive's TRUE stamp"
    finally:
        await conn.close()


async def test_unblock_trigger_probes_dead_letter_entries_once_per_deleted_job(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Deleting a terminal job executes ONE statement against dead_letter_entries.

    The AFTER DELETE trigger runs per deleted terminal row in ``jobs``,
    including archive/prune batches where most rows have no episode. Folding
    ordered episode locking and the ``source_in_hot_jobs = FALSE`` update into
    a single statement avoids paying two indexed lookups on every deleted row.
    """
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    redriven_source_id, episode_id, _clone_id = await _redrive_failed_job(backend, worker_id)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        no_episode_source_id = await _seed_terminal_source(conn, schema, status="succeeded")

        await conn.execute("LOAD 'auto_explain'")
        await conn.execute("SET auto_explain.log_nested_statements = on")
        await conn.execute("SET auto_explain.log_min_duration = 0")
        await conn.execute("SET auto_explain.log_format = 'json'")
        await conn.execute("SET client_min_messages = 'log'")

        dle_plans: list[dict[str, Any]] = []

        def _capture_dle_plan(_conn: Any, msg: Any) -> None:
            text = str(msg.message)
            if "plan:\n" not in text:
                return
            payload = json.loads(text.split("plan:\n", 1)[1])
            plan = payload.get("Plan")
            if isinstance(plan, dict) and any(
                node.get("Relation Name") == "dead_letter_entries" for node in _plan_nodes(plan)
            ):
                dle_plans.append(payload)

        conn.add_log_listener(_capture_dle_plan)

        # Case 1: terminal source job with a hot 'redriven' episode.
        await conn.execute(
            f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            redriven_source_id,
        )
        delete_with_episode_plans = list(dle_plans)
        assert (await _episode_verdict(conn, schema, episode_id)) == ("redriven", False)
        assert len(delete_with_episode_plans) == 1, (
            "unblock_dead_letter_source_delete must lock and update dead_letter_entries "
            f"in one statement per deleted job, got {len(delete_with_episode_plans)}: "
            f"{[p.get('Query Text') for p in delete_with_episode_plans]}"
        )

        # Case 2: terminal job with no dead-letter episode (the common archive/prune case).
        dle_plans.clear()
        await conn.execute(
            f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            no_episode_source_id,
        )
        assert len(dle_plans) == 1, (
            "deleting a terminal job with no episode must execute at most one "
            f"dead_letter_entries probe, got {len(dle_plans)}: "
            f"{[p.get('Query Text') for p in dle_plans]}"
        )
    finally:
        await conn.close()


#: The 01.00.48 prune statement, frozen: it is what a leader binary older than
#: 01.00.52 keeps running through the --phase pre window. A test cannot import
#: it (the current release replaced it), and a copy that drifted from the old
#: release would pin the wrong thing, so the text is the shipped statement.
_LEGACY_PRUNE_SQL = """\
WITH doomed AS MATERIALIZED (
    SELECT dead_letter_id
    FROM "{schema}".dead_letter_entries
    WHERE state <> 'open'
      AND closed_at IS NOT NULL
      AND closed_at < statement_timestamp() - $1::interval
    ORDER BY closed_at
    LIMIT $2
),
deleted AS (
    DELETE FROM "{schema}".dead_letter_entries AS d
    USING doomed
    WHERE d.dead_letter_id = doomed.dead_letter_id
    RETURNING d.dead_letter_id
)
SELECT count(*)::int FROM deleted"""


@pytest.mark.parametrize(
    "pause_target",
    ["01.00.52_02", "01.00.52_03"],
    ids=["before the verdict column", "at the documented index-build pause"],
)
async def test_paused_pre_phase_apply_never_exposes_a_guarded_redriven_episode(
    pg_dsn: str, pause_target: str
) -> None:
    """A redriven episode stays guarded across every partial-apply window.

    Migration files commit independently, so the pre phase can sit at any file
    boundary: the upgrade guide pauses at 01.00.52_03 to pre-build an index out
    of band, and an interrupted apply can stop one file earlier, where the
    verdict column does not exist yet. The retry guard and the delete guard
    that preserves its episode therefore ship in one file, and an old leader's
    legacy prune running against either window must still fail closed.
    """
    schema = f"dlq_pre_guard_order_{new_base62()}".lower()
    try:
        admin = await asyncpg.connect(pg_dsn)
        try:
            await apply_pending(admin, schema=schema, phase="pre", target=pause_target)
            assert "01.00.52_05:pre" not in set(await list_applied(admin, schema))
            # This guard test pauses the 01.00.52 pre phase and then drives
            # the current backend against that older window. The additive
            # 01.00.61 job columns the current writers name are not part of
            # that window, so provision them explicitly for the fixture.
            for table in ("jobs", "jobs_archive"):
                await admin.execute(
                    f'ALTER TABLE "{schema}"."{table}" ADD COLUMN IF NOT EXISTS queue_override text'  # Why: fixture-owned schema identifier and fixed table names.
                )
            guards = {
                str(row["tgname"])
                for row in await admin.fetch(
                    """
                    SELECT t.tgname
                    FROM pg_trigger t
                    JOIN pg_class c ON c.oid = t.tgrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = $1
                      AND t.tgname = ANY($2::text[])
                    """,
                    schema,
                    ["dead_letter_source_retry_guard", "dead_letter_redriven_hot_delete_guard"],
                )
            }
        finally:
            await admin.close()

        assert guards == {
            "dead_letter_source_retry_guard",
            "dead_letter_redriven_hot_delete_guard",
        }, (
            "the retry guard must never be installed without the delete guard that "
            f"preserves the episode it reads, got {sorted(guards)}"
        )

        async with open_fleet(
            pg_dsn,
            schema=schema,
            pods=("old-release",),
            actors=((DEFAULT_ACTOR, DEFAULT_QUEUE),),
            migrate=False,
        ) as fleet:
            backend = fleet.pod("old-release").backend
            worker_id = fresh_worker_id()
            await ensure_worker(backend, worker_id)
            source_id = await _failed_job(backend, worker_id)
            entry = await _entry_for_source(backend, source_id)
            redriven = await backend.redrive_dead_letter(entry.dead_letter_id)
            assert redriven.status == "redriven"
            assert await backend.retry_job(source_id) is False

            conn = await asyncpg.connect(pg_dsn)
            try:
                await age_closed_episodes(
                    conn,
                    schema,
                    age=timedelta(days=10),
                    dead_letter_ids=[entry.dead_letter_id],
                )
                deleted = await conn.fetchval(
                    _LEGACY_PRUNE_SQL.format(schema=schema), timedelta(days=1), 100
                )
            finally:
                await conn.close()

            assert (deleted, await backend.retry_job(source_id)) == (0, False), (
                "an old leader must not delete the redriven episode and re-enable "
                "its source while the pre-phase apply is still in progress"
            )
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_legacy_prune_during_the_pre_phase_window_fails_closed(
    pg_dsn: str,
) -> None:
    """An old leader's prune cannot drop a hot source's redriven guard.

    The schema holds only the pre phase, exactly the rolling-deploy window:
    the old closed-episode index is still live and every 01.00.52 trigger is
    installed. The legacy statement deletes the discarded and absent-source
    rows, refuses the hot-source rows whichever verdict they carry, and stays
    index-served (never a sequential walk of the closed population).
    """
    schema = f"dlq_pre_rollout_{new_base62()}".lower()
    try:
        admin = await asyncpg.connect(pg_dsn)
        try:
            await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await apply_pending(admin, schema=schema, phase="pre")
            applied = set(await list_applied(admin, schema))
            assert "01.00.52_05:pre" in applied
            assert "01.00.52_05:post" not in applied, (
                "the schema must hold the rolling-deploy window, not the finished upgrade"
            )
        finally:
            await admin.close()

        async with open_fleet(
            pg_dsn,
            schema=schema,
            pods=("old-release",),
            actors=((DEFAULT_ACTOR, DEFAULT_QUEUE),),
            migrate=False,
        ) as fleet:
            backend = fleet.pod("old-release").backend
            conn = await asyncpg.connect(pg_dsn)
            try:
                blank_source = await _seed_terminal_source(conn, schema)
                blank_episode = await _seed_closed_episode(
                    conn, schema, blank_source, state="redriven", closed_age=timedelta(days=10)
                )
                known_source = await _seed_terminal_source(conn, schema)
                known_episode = await _seed_closed_episode(
                    conn, schema, known_source, state="redriven", closed_age=timedelta(days=10)
                )
                gone_source = await _seed_terminal_source(conn, schema)
                gone_episode = await _seed_closed_episode(
                    conn, schema, gone_source, state="redriven", closed_age=timedelta(days=10)
                )
                await conn.execute(
                    f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: generated schema identifier; the id is $1-bound.
                    gone_source,
                )
                discarded_episode = await _seed_closed_episode(
                    conn,
                    schema,
                    await _seed_terminal_source(conn, schema),
                    state="discarded",
                    closed_age=timedelta(days=10),
                )
                # A new leader has already stamped one hot source TRUE; the
                # other carries the legacy shape (no verdict at all). Both must
                # survive an old leader's prune.
                assert (await _episode_verdict(conn, schema, known_episode)) == (
                    "redriven",
                    True,
                ), "the redrive must stamp the hot source present"
                await _forget_hot_jobs_verdict(conn, schema, blank_episode)
                await _seed_open_backlog(conn, schema)

                legacy = _LEGACY_PRUNE_SQL.format(schema=schema)
                deleted = await conn.fetchval(legacy, timedelta(days=1), 100)
                await conn.execute("BEGIN")
                try:
                    plan = await _explain_json(conn, legacy, timedelta(days=1), 100)
                finally:
                    await conn.execute("ROLLBACK")
            finally:
                await conn.close()

            assert deleted == 2, (
                "the legacy statement may delete only the discarded and the "
                f"absent-source episodes, deleted {deleted}"
            )
            for episode in (blank_episode, known_episode):
                survivor = await backend.get_dead_letter(episode)
                assert survivor is not None and survivor.state == "redriven", (
                    "the delete guard must fail closed for a hot source, with or without a verdict"
                )
            assert await backend.retry_job(blank_source) is False
            assert await backend.retry_job(known_source) is False
            assert await backend.get_dead_letter(discarded_episode) is None
            assert await backend.get_dead_letter(gone_episode) is None

            nodes = _plan_nodes(plan)
            assert "dead_letter_entries_closed_prune_idx" in {
                node.get("Index Name") for node in nodes
            }, plan
            assert not [
                node
                for node in nodes
                if node.get("Relation Name") == "dead_letter_entries"
                and node.get("Node Type") == "Seq Scan"
            ], plan
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def _seed_open_backlog(conn: asyncpg.Connection, schema: str, *, count: int = 5000) -> None:
    """A large open population: the prune's never-delete side.

    It dominates the table so the planner's choice between the closed-episode
    index and a sequential walk is decided the way it is on a live queue.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the count is a $1 bind.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason) "
        "SELECT pg_catalog.uuidv7(), 1, 'test_actor', 'default', 'failed', 'failed' "
        "FROM generate_series(1, $1)",
        count,
    )
    await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')


async def _seed_prune_plan_population(conn: asyncpg.Connection, schema: str) -> None:
    """A closed history dominated by retained 'redriven' rows, plus eligible ones.

    The retained population is far larger than the batch, so an arm that
    walked it would show up as an unindexed scan or as more actual rows than
    the batch allows.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at, source_in_hot_jobs) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
        "'redriven', clock_timestamp() - interval '2 days', "
        "clock_timestamp() - interval '1 day', TRUE "
        "FROM generate_series(1, 4000)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
        "'discarded', clock_timestamp() - interval '2 days', "
        "clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, 2000)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed' "
        "FROM generate_series(1, 1000)"
    )
    await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')


async def test_pre_phase_ready_prune_uses_the_ready_index_beside_the_legacy_index(
    pg_dsn: str,
) -> None:
    """The legacy index's presence cannot recapture the new prune's plan.

    During the rolling-deploy window both indexes exist. The ready arm must
    still ride its narrower index rather than walking retained redriven rows
    through the legacy all-closed index.
    """
    schema = f"dlq_pre_ready_plan_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema, phase="pre")
        assert await conn.fetchval(
            "SELECT to_regclass($1)",
            f'"{schema}".dead_letter_entries_closed_prune_idx',
        )
        await _seed_prune_plan_population(conn, schema)
        await conn.execute("BEGIN")
        try:
            plan = await _explain_json(conn, _prune_ready_sql(schema), timedelta(days=1), 50)
        finally:
            await conn.execute("ROLLBACK")
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

    nodes = _plan_nodes(plan)
    assert "dead_letter_entries_closed_ready_prune_idx" in {
        node.get("Index Name") for node in nodes
    }, plan
    assert not [
        node
        for node in nodes
        if node.get("Relation Name") == "dead_letter_entries"
        and node.get("Node Type") == "Seq Scan"
    ], plan
    assert all(
        node.get("Actual Rows", 0) <= 50
        for node in nodes
        if node.get("Relation Name") == "dead_letter_entries"
    ), plan


async def test_pre_phase_window_redrive_resolves_the_visible_assignment(
    pg_dsn: str,
) -> None:
    """The pre-phase window runs the redrive without the assignment fences.

    The schema holds only the pre phase - exactly the rolling-deploy window -
    so the ``actor_assignment_fences`` marker does not exist yet (its trigger
    rides the post phase, whose lock order the previous release's
    split-statement boot cannot survive). A snapshot-isolated redrive's
    committed-marker probe must degrade to the visible current assignment -
    the shipped proof of the pre-fence schema - never abort on the missing
    marker, and the unpinned clone must still claim through the actor's
    moved queue.
    """
    schema = f"dlq_pre_window_{new_base62()}".lower()
    admin = await asyncpg.connect(pg_dsn)
    try:
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(admin, schema=schema, phase="pre")
    finally:
        await admin.close()

    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pre-window",),
        actors=((DEFAULT_ACTOR, DEFAULT_QUEUE),),
        migrate=False,
    ) as fleet:
        backend = fleet.pod("pre-window").backend
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        await _failed_job(backend, worker_id)
        entry = await _open_entry(backend)

        mover = await asyncpg.connect(pg_dsn)
        try:
            await move_actor_queue(mover, DEFAULT_ACTOR, "moved_pre_window", schema=schema)
        finally:
            await mover.close()

        redrive_conn = await asyncpg.connect(pg_dsn)
        try:
            async with redrive_conn.transaction(isolation="repeatable_read"):
                locked_entry = await _load_entry_for_update(
                    redrive_conn, schema, entry.dead_letter_id
                )
                assert locked_entry is not None
                outcome = await _redrive_locked(
                    redrive_conn,
                    schema,
                    locked_entry,
                    request_id=None,
                    actor_by=None,
                    max_attempts=None,
                    time_budget=None,
                    dry_run=False,
                )
        finally:
            await redrive_conn.close()

        assert outcome.status == "redriven"
        assert outcome.redriven_job_id is not None
        clone = await backend.get(outcome.redriven_job_id)
        assert clone is not None
        assert clone.status == "pending"
        assert clone.assignment_routed is True
        claimed = await backend.dispatch_batch(
            worker_id, ["moved_pre_window"], limit=1, lock_lease=timedelta(seconds=60)
        )
        assert [job.id for job in claimed] == [outcome.redriven_job_id], (
            "the window clone must still dispatch through the actor's live assignment"
        )


async def test_prune_ready_arm_rides_the_ready_index_with_no_jobs_lookup(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The ready arm is bounded by the batch and never touches jobs."""
    schema = module_pg_schema.schema_name
    batch_size = 50
    sql = _prune_ready_sql(schema)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _seed_prune_plan_population(conn, schema)
        await conn.execute("BEGIN")
        try:
            plan = await _explain_json(conn, sql, timedelta(days=1), batch_size)
        finally:
            await conn.execute("ROLLBACK")

        await clean_jobs_app.backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10_000)
        await conn.execute("BEGIN")
        try:
            drained = await _explain_json(conn, sql, timedelta(days=1), batch_size)
        finally:
            await conn.execute("ROLLBACK")
    finally:
        await conn.close()

    nodes = _plan_nodes(plan)
    assert "dead_letter_entries_closed_ready_prune_idx" in {
        node.get("Index Name") for node in nodes
    }, plan
    assert any(
        "closed_at <" in str(node.get("Index Cond"))
        for node in nodes
        if node.get("Index Name") == "dead_letter_entries_closed_ready_prune_idx"
    ), plan
    assert not [
        node
        for node in nodes
        if node.get("Relation Name") == "dead_letter_entries"
        and node.get("Node Type") == "Seq Scan"
    ], plan
    assert not [node for node in nodes if node.get("Relation Name") == "jobs"], (
        "the ready arm must not read jobs at all"
    )
    assert all(
        node.get("Actual Rows", 0) <= batch_size
        for node in nodes
        if node.get("Relation Name") == "dead_letter_entries"
    ), plan

    drained_nodes = _plan_nodes(drained)
    assert all(
        node.get("Actual Rows", 0) == 0
        for node in drained_nodes
        if node.get("Relation Name") == "dead_letter_entries"
    ), f"a drained prune still reads dead-letter rows: {drained}"


async def test_prune_unverified_arm_checks_jobs_at_most_once_per_row(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Each legacy row costs one jobs check, and nothing more."""
    schema = module_pg_schema.schema_name
    batch_size = 10

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await _seed_prune_plan_population(conn, schema)
        legacy = await conn.fetch(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, entered_at, closed_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
            "'redriven', clock_timestamp() - interval '2 days', "
            "clock_timestamp() - interval '1 day' "
            "FROM generate_series(1, 20) RETURNING dead_letter_id, source_job_id"
        )
        for row in legacy:
            await _forget_hot_jobs_verdict(conn, schema, row["dead_letter_id"])
        for row in legacy[:8]:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
                "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, finished_at) "
                "VALUES ($1, 'bulk_actor', 'bulk_queue', '{}'::jsonb, 'failed', 1, 3, "
                "'transient', clock_timestamp())",
                row["source_job_id"],
            )
        await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')
        await conn.execute(f'ANALYZE "{schema}".jobs')

        await conn.execute("BEGIN")
        try:
            classify_plan = await _explain_json(
                conn,
                _classify_unverified_redriven_sql(schema),
                timedelta(days=1),
                batch_size,
            )
        finally:
            await conn.execute("ROLLBACK")

        await conn.execute("BEGIN")
        try:
            classified = await conn.fetch(
                _classify_unverified_redriven_sql(schema), timedelta(days=1), batch_size
            )
            absent = [
                row["dead_letter_id"] for row in classified if row["source_in_hot_jobs"] is False
            ]
            assert absent, "the corpus must hold absent-source legacy rows"
            delete_plan = await _explain_json(conn, _delete_unverified_redriven_sql(schema), absent)
        finally:
            await conn.execute("ROLLBACK")
    finally:
        await conn.close()

    # Drained steady state: the eligibility arms have nothing left to read, so
    # the retained population costs the prune no scan at all.
    await clean_jobs_app.backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10_000)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute("BEGIN")
        try:
            drained = await _explain_json(
                conn, _classify_unverified_redriven_sql(schema), timedelta(days=1), batch_size
            )
        finally:
            await conn.execute("ROLLBACK")
    finally:
        await conn.close()

    classify_nodes = _plan_nodes(classify_plan)
    assert "dead_letter_entries_redriven_unverified_prune_idx" in {
        node.get("Index Name") for node in classify_nodes
    }, classify_plan
    assert not [
        node
        for node in classify_nodes
        if node.get("Relation Name") == "dead_letter_entries"
        and node.get("Node Type") == "Seq Scan"
    ], classify_plan
    assert all(
        node.get("Actual Rows", 0) <= batch_size
        for node in classify_nodes
        if node.get("Relation Name") == "dead_letter_entries"
    ), classify_plan
    job_lookups = sum(
        node.get("Actual Loops", 0)
        for node in classify_nodes
        if node.get("Relation Name") == "jobs"
    )
    drained_nodes = _plan_nodes(drained)
    assert all(
        node.get("Actual Rows", 0) == 0
        for node in drained_nodes
        if node.get("Relation Name") == "dead_letter_entries"
    ), f"a drained legacy arm still reads dead-letter rows: {drained}"
    assert 0 < job_lookups <= batch_size, (
        f"the legacy arm read jobs {job_lookups} times for a batch of {batch_size}"
    )

    delete_nodes = _plan_nodes(delete_plan)
    assert "dead_letter_entries_pkey" in {node.get("Index Name") for node in delete_nodes}, (
        delete_plan
    )
    assert not [node for node in delete_nodes if node.get("Relation Name") == "jobs"], (
        "the delete works from the verified ids and must not read jobs again"
    )
    assert all(
        node.get("Actual Rows", 0) <= batch_size
        for node in delete_nodes
        if node.get("Relation Name") == "dead_letter_entries"
    ), delete_plan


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
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, entered_at) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
        "clock_timestamp() "
        "FROM generate_series(1, 1000)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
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
    """Block until a session queues for a lock on one relation.

    The database filter keeps a co-tenant database on a shared cluster from
    satisfying the barrier: ``pg_locks`` lists ungranted relation locks from
    every database, so without it another tenant's waiter on an identically
    named relation would release this barrier early.
    """
    async with asyncio.timeout(_BARRIER_TIMEOUT_S):
        while True:
            waiting = await monitor.fetchval(
                """
                SELECT count(*)
                FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
                  AND l.database = (SELECT oid FROM pg_database
                                     WHERE datname = current_database())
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
    clone = await backend.get(outcome.redriven_job_id)  # type: ignore[arg-type]  # Why: a redriven outcome always carries its clone id.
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
