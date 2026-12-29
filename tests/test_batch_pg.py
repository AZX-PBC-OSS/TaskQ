"""Integration tests for PostgresBackend batch operations against real PG.

Covers create_batch, get_batch, increment_batch_failures,
reset_batch_failures, abort_batch, complete_batch,
count_batch_non_terminal, list_batches, and prune_old_batches.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import actor
from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import BatchFilter, BatchRow, EnqueueArgs, JobFilter
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client import JobsClient
from taskq.exceptions import (
    BatchIdExistsError,
    MaxPendingExceededError,
    QueueRetiringError,
    SingletonCollisionError,
)
from taskq.testing.fixtures import JobsApp
from taskq.testing.jobs import make_enqueue_args

if TYPE_CHECKING:
    from asyncpg.pool import PoolConnectionProxy

    type _Conn = asyncpg.Connection | PoolConnectionProxy
else:
    type _Conn = object  # pyright: ignore[reportInvalidTypeForm]  # Why: runtime fallback - asyncpg is TYPE_CHECKING-only to avoid transitive import

pytestmark = pytest.mark.integration


class _BatchOverridePayload(BaseModel):
    value: int = 0


@actor(name="batch_pg_override_actor")
async def _batch_override_actor(_payload: _BatchOverridePayload) -> None:
    pass


async def _insert_test_job(
    conn: _Conn,
    schema: str,
    batch_id: UUID,
    *,
    status: str = "pending",
) -> UUID:
    """Insert a job row directly via asyncpg with batch_id metadata."""
    job_id = new_job_id()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: test helper - schema is a validated constant from settings, not user input
        "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status) "
        "VALUES ($1, 'default', 'test_actor', '{}'::jsonb, "
        "1, 'non_retryable', $2::jsonb, $3)",
        job_id,
        json.dumps({"batch_id": str(batch_id)}),
        status,
    )
    return job_id


# ── create_batch + get_batch ─────────────────────────────────────


class TestPostgresCreateBatch:
    async def test_create_and_get_batch(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()
        fin_id = new_uuid()

        await backend.create_batch(
            bid,
            "default",
            expected_size=10,
            failure_threshold=5,
            finalizer_job_id=fin_id,
            originating_actor="test_actor",
        )

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.id == bid
        assert row.queue == "default"
        assert row.status == "active"
        assert row.expected_size == 10
        assert row.consecutive_failures == 0
        assert row.failure_threshold == 5
        assert row.finalizer_job_id == fin_id
        assert row.originating_actor == "test_actor"
        assert row.created_at is not None
        assert row.completed_at is None
        assert row.metadata == {}

    async def test_create_batch_with_nulls(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(
            bid,
            "default",
            expected_size=0,
            failure_threshold=None,
            finalizer_job_id=None,
            originating_actor=None,
        )

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.failure_threshold is None
        assert row.finalizer_job_id is None
        assert row.originating_actor is None

    async def test_get_batch_nonexistent(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        row = await backend.get_batch(new_uuid())
        assert row is None

    async def test_create_batch_with_connection(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        bid = new_uuid()

        async with deps.worker_pool.acquire() as conn:
            await backend.create_batch(
                bid,
                "default",
                expected_size=3,
                failure_threshold=2,
                finalizer_job_id=None,
                originating_actor=None,
                connection=conn,
            )

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.id == bid


# ── increment_batch_failures ─────────────────────────────────────


class TestPostgresIncrementBatchFailures:
    async def test_increment_returns_count_threshold_remaining(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        async with deps.worker_pool.acquire() as conn:
            await _insert_test_job(conn, schema, bid, status="pending")
            await _insert_test_job(conn, schema, bid, status="pending")
            await _insert_test_job(conn, schema, bid, status="succeeded")

        count, threshold, remaining = await backend.increment_batch_failures(bid)
        assert count == 1
        assert threshold == 3
        assert remaining == 2

        count, threshold, remaining = await backend.increment_batch_failures(bid)
        assert count == 2
        assert threshold == 3
        assert remaining == 2

    async def test_increment_no_batch_returns_zeros(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        count, threshold, remaining = await backend.increment_batch_failures(new_uuid())
        assert count == 0
        assert threshold is None
        assert remaining == 0

    async def test_increment_with_null_threshold(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, None, None, None)

        count, threshold, _remaining = await backend.increment_batch_failures(bid)
        assert count == 1
        assert threshold is None


# ── abort_batch ──────────────────────────────────────────────────


class TestPostgresAbortBatch:
    async def test_abort_cancels_pending_jobs(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        async with deps.worker_pool.acquire() as conn:
            j1 = await _insert_test_job(conn, schema, bid, status="pending")
            j2 = await _insert_test_job(conn, schema, bid, status="scheduled")
            await _insert_test_job(conn, schema, bid, status="running")
            await _insert_test_job(conn, schema, bid, status="succeeded")

        cancelled_count = await backend.abort_batch(bid)
        assert cancelled_count == 2

        async with deps.worker_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT id, status, error_class, error_message, "  # noqa: S608  # Why: test helper - schema is a validated constant from settings, not user input
                f"cancel_requested_at, cancel_phase "
                f'FROM "{schema}".jobs '
                f"WHERE id = ANY($1::uuid[])",
                [j1, j2],
            )
            for r in rows:
                assert r["status"] == "cancelled"
                assert r["error_class"] == "BatchAbortedError"
                assert r["error_message"] == "Batch aborted due to consecutive failures"
                assert r["cancel_requested_at"] is not None
                assert r["cancel_phase"] == 2

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.status == "aborted"
        assert row.completed_at is not None

    async def test_abort_no_batch_returns_zero(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        count = await backend.abort_batch(new_uuid())
        assert count == 0

    async def test_abort_drains_a_multi_page_member_set(self, jobs_app: JobsApp) -> None:
        """A member set larger than one drain page aborts ALL members.

        The member cancel runs as a keyset drain (the _cancel_bulk.py
        discipline) instead of one unbounded UPDATE, so the whole-set
        contract now rides the cursor loop: the drain must not stop
        after the first full page, must not re-count a page, and must
        leave the batch outcome exactly the single-statement contract
        (status 'aborted', every pending/scheduled member 'cancelled'
        with the BatchAbortedError markers, running members untouched).
        """
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 0, None, None, None)

        # 105 pending members against the drain's 100-row default page:
        # the second page is the contract under test.
        member_ids: list[UUID] = []
        async with deps.worker_pool.acquire() as conn:
            for _ in range(105):
                member_ids.append(await _insert_test_job(conn, schema, bid, status="pending"))
            running_id = await _insert_test_job(conn, schema, bid, status="running")

        cancelled_count = await backend.abort_batch(bid)
        assert cancelled_count == 105, (
            "the drain must cancel every member across its pages, not just the first page's worth"
        )

        async with deps.worker_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT id, status, error_class "  # noqa: S608  # Why: test helper; schema is a validated constant from settings, not user input
                f'FROM "{schema}".jobs '
                f"WHERE id = ANY($1::uuid[])",
                member_ids,
            )
            assert len(rows) == 105
            for r in rows:
                assert r["status"] == "cancelled", (
                    "a member was left un-aborted: the drain lost the tail "
                    "of the member set across the page boundary"
                )
                assert r["error_class"] == "BatchAbortedError"
            running_row = await conn.fetchrow(
                f'SELECT status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: same
                running_id,
            )
            assert running_row is not None and running_row["status"] == "running", (
                "the abort must not touch a running member (the worker owns "
                "its terminal write), same as the single-statement contract"
            )

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.status == "aborted"
        assert row.completed_at is not None


# ── reset_batch_failures ─────────────────────────────────────────


class TestPostgresResetBatchFailures:
    async def test_reset_returns_remaining(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        async with deps.worker_pool.acquire() as conn:
            await _insert_test_job(conn, schema, bid, status="pending")
            await _insert_test_job(conn, schema, bid, status="pending")
            await _insert_test_job(conn, schema, bid, status="succeeded")

        await backend.increment_batch_failures(bid)
        await backend.increment_batch_failures(bid)

        remaining = await backend.reset_batch_failures(bid)
        assert remaining == 2

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.consecutive_failures == 0

    async def test_reset_no_batch_returns_zero(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        remaining = await backend.reset_batch_failures(new_uuid())
        assert remaining == 0


# ── complete_batch ───────────────────────────────────────────────


class TestPostgresCompleteBatch:
    async def test_complete_sets_status_and_completed_at(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        await backend.complete_batch(bid)

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.status == "complete"
        assert row.completed_at is not None

    async def test_complete_noop_if_already_terminal(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)
        await backend.abort_batch(bid)

        row_before = await backend.get_batch(bid)
        assert row_before is not None
        assert row_before.status == "aborted"
        completed_before = row_before.completed_at

        await backend.complete_batch(bid)

        row_after = await backend.get_batch(bid)
        assert row_after is not None
        assert row_after.status == "aborted"
        assert row_after.completed_at == completed_before


# ── count_batch_non_terminal ─────────────────────────────────────


class TestPostgresCountBatchNonTerminal:
    async def test_counts_non_terminal_jobs(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 10, 5, None, None)

        async with deps.worker_pool.acquire() as conn:
            await _insert_test_job(conn, schema, bid, status="pending")
            await _insert_test_job(conn, schema, bid, status="scheduled")
            await _insert_test_job(conn, schema, bid, status="running")
            await _insert_test_job(conn, schema, bid, status="succeeded")
            await _insert_test_job(conn, schema, bid, status="failed")
            await _insert_test_job(conn, schema, bid, status="cancelled")

        count = await backend.count_batch_non_terminal(bid)
        assert count == 3

    async def test_count_zero_when_no_jobs(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 10, 5, None, None)

        count = await backend.count_batch_non_terminal(bid)
        assert count == 0


# ── list_batches ─────────────────────────────────────────────────


class TestPostgresListBatches:
    async def test_list_active_batches(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid1 = new_uuid()
        bid2 = new_uuid()

        await backend.create_batch(bid1, "default", 10, 5, None, None)
        await backend.create_batch(bid2, "other_queue", 5, 3, None, None)

        async with deps.worker_pool.acquire() as conn:
            await _insert_test_job(conn, schema, bid1, status="pending")
            await _insert_test_job(conn, schema, bid1, status="succeeded")
            await _insert_test_job(conn, schema, bid2, status="pending")

        results = await backend.list_batches(BatchFilter(active=True))
        assert len(results) == 2
        ids = {r[0].id for r in results}
        assert bid1 in ids
        assert bid2 in ids

        _row1, counts1 = next(r for r in results if r[0].id == bid1)
        assert counts1.total == 2
        assert counts1.pending == 1
        assert counts1.succeeded == 1

    async def test_list_filter_by_queue(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid1 = new_uuid()
        bid2 = new_uuid()

        await backend.create_batch(bid1, "default", 10, 5, None, None)
        await backend.create_batch(bid2, "other_queue", 5, 3, None, None)

        results = await backend.list_batches(BatchFilter(queue="other_queue"))
        assert len(results) == 1
        assert results[0][0].id == bid2
        assert results[0][0].queue == "other_queue"

    async def test_list_filter_active_false(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid1 = new_uuid()
        bid2 = new_uuid()

        await backend.create_batch(bid1, "default", 10, 5, None, None)
        await backend.create_batch(bid2, "default", 5, 3, None, None)
        await backend.complete_batch(bid1)
        await backend.abort_batch(bid2)

        results = await backend.list_batches(BatchFilter(active=False))
        assert len(results) == 2
        statuses = {r[0].status for r in results}
        assert statuses == {"complete", "aborted"}

    async def test_list_filter_by_batch_id(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid1 = new_uuid()
        bid2 = new_uuid()

        await backend.create_batch(bid1, "default", 10, 5, None, None)
        await backend.create_batch(bid2, "default", 5, 3, None, None)

        results = await backend.list_batches(BatchFilter(batch_id=bid1))
        assert len(results) == 1
        assert results[0][0].id == bid1

    async def test_list_limit(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        for _ in range(5):
            await backend.create_batch(new_uuid(), "default", 1, 1, None, None)

        results = await backend.list_batches(BatchFilter(limit=3))
        assert len(results) == 3


# ── prune_old_batches ────────────────────────────────────────────


class TestPostgresPruneOldBatches:
    async def test_prune_completed_batch_after_cutoff(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)
        await backend.complete_batch(bid)

        cutoff = datetime.now(UTC) + timedelta(seconds=1)
        pruned = await backend.prune_old_batches(cutoff)
        assert pruned == 1

        row = await backend.get_batch(bid)
        assert row is None

    async def test_prune_does_not_remove_active_batch(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        cutoff = datetime.now(UTC) + timedelta(hours=1)
        pruned = await backend.prune_old_batches(cutoff)
        assert pruned == 0

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.status == "active"

    async def test_prune_does_not_remove_batch_with_jobs(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)
        await backend.complete_batch(bid)

        async with deps.worker_pool.acquire() as conn:
            await _insert_test_job(conn, schema, bid, status="succeeded")

        cutoff = datetime.now(UTC) + timedelta(hours=1)
        pruned = await backend.prune_old_batches(cutoff)
        assert pruned == 0

        row = await backend.get_batch(bid)
        assert row is not None

    async def test_prune_stops_the_batch_drain_on_a_refused_gate(self, jobs_app: JobsApp) -> None:
        """The gate is consulted between committed batches: a refusal keeps the
        remainder for the next attempt and returns the committed partial count."""
        backend = jobs_app.backend
        for _ in range(3):
            bid = new_uuid()
            await backend.create_batch(bid, "default", 1, 1, None, None)
            await backend.complete_batch(bid)

        cutoff = datetime.now(UTC) + timedelta(seconds=1)
        answers = iter([True, False])
        gate_calls: list[int] = []

        def gate() -> bool:
            gate_calls.append(1)
            return next(answers, False)

        pruned = await backend.prune_old_batches(cutoff, drain_gate=gate, batch_size=1)

        assert pruned == 1, "only the batch committed before the refusal is reported"
        assert len(gate_calls) == 2, "one gate check per batch, the refusing one included"
        remaining = await backend.list_batches(BatchFilter(active=False))
        assert len(remaining) == 2, f"the refused remainder must survive; got {remaining!r}"

    async def test_prune_runs_each_batch_under_the_statement_timeout(
        self, jobs_app: JobsApp
    ) -> None:
        """A statement bound and a checkout bound run each self-committing batch
        inside its own bounded transaction on a pooled connection."""
        backend = jobs_app.backend
        for _ in range(2):
            bid = new_uuid()
            await backend.create_batch(bid, "default", 1, 1, None, None)
            await backend.complete_batch(bid)

        cutoff = datetime.now(UTC) + timedelta(seconds=1)
        pruned = await backend.prune_old_batches(
            cutoff,
            acquire_timeout=5.0,
            statement_timeout_ms=4321,
            batch_size=1,
        )

        assert pruned == 2
        assert await backend.list_batches(BatchFilter(active=False)) == []


# ── enqueue_batch_atomic on a caller connection ──────────────────


def _batch_row_for(batch_id: UUID, *, expected_size: int) -> BatchRow:
    """The caller-carried batch row ``JobsClient.enqueue_batch`` builds."""
    return BatchRow(
        id=batch_id,
        queue="default",
        status="active",
        expected_size=expected_size,
        consecutive_failures=0,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor=None,
        created_at=datetime.now(UTC),
        completed_at=None,
        metadata={},
    )


async def _count_batch_members(conn: _Conn, schema: str, batch_id: UUID) -> int:
    value: int = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608  # Why: schema is a validated test identifier, not user input
        json.dumps({"batch_id": str(batch_id)}),
    )
    return value


async def _count_actor_jobs(conn: _Conn, schema: str, actor: str) -> int:
    value: int = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: same
        actor,
    )
    return value


class TestPostgresEnqueueBatchAtomicCallerConnection:
    """``enqueue_batch_atomic(..., connection=...)`` joins the caller's scope.

    ``async with connection.transaction()`` is a nested ``SAVEPOINT`` inside
    an open caller transaction and a real transaction on a bare caller
    connection, so the caller decides durability while a refusal here only
    ever costs this call's own rows.
    """

    async def test_outer_transaction_rollback_discards_the_whole_batch(
        self, jobs_app: JobsApp
    ) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()
        items = [make_enqueue_args(actor="atomic_member", queue="default") for _ in range(2)]
        finalizer = make_enqueue_args(actor="atomic_finalizer", queue="default")

        async with deps.worker_pool.acquire() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                rows = await backend.enqueue_batch_atomic(
                    items,
                    batch_id=bid,
                    batch_row=_batch_row_for(bid, expected_size=2),
                    finalizer_args=finalizer,
                    connection=conn,
                )
                # Sized batches write finalizer first but still RETURN
                # members first: the positional contract JobsClient slices.
                assert [row.id for row in rows] == [item.id for item in items] + [finalizer.id]
                assert await _count_batch_members(conn, schema, bid) == 2
                assert await _count_actor_jobs(conn, schema, "atomic_finalizer") == 1
            finally:
                # The writes joined this transaction, so discarding it must
                # discard every one of them.
                await tx.rollback()

        async with deps.worker_pool.acquire() as conn:
            assert await _count_batch_members(conn, schema, bid) == 0
            assert await _count_actor_jobs(conn, schema, "atomic_finalizer") == 0
        assert await backend.get_batch(bid) is None

    async def test_outer_transaction_commit_persists_the_whole_batch(
        self, jobs_app: JobsApp
    ) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()
        items = [make_enqueue_args(actor="atomic_member", queue="default") for _ in range(2)]
        finalizer = make_enqueue_args(actor="atomic_finalizer", queue="default")

        async with deps.worker_pool.acquire() as conn, conn.transaction():
            await backend.enqueue_batch_atomic(
                items,
                batch_id=bid,
                batch_row=_batch_row_for(bid, expected_size=2),
                finalizer_args=finalizer,
                connection=conn,
            )
            # Visible on the caller's own connection before its commit: the
            # writes joined this transaction rather than committing themselves.
            assert await _count_batch_members(conn, schema, bid) == 2
            assert await _count_actor_jobs(conn, schema, "atomic_finalizer") == 1

        batch = await backend.get_batch(bid)
        assert batch is not None
        assert batch.expected_size == 2
        assert batch.finalizer_job_id == finalizer.id
        async with deps.worker_pool.acquire() as conn:
            assert await _count_batch_members(conn, schema, bid) == 2
            assert await _count_actor_jobs(conn, schema, "atomic_finalizer") == 1
            # The finalizer is deliberately unstamped, so the batch's member
            # count never counts it as its own child.
            finalizer_row = await conn.fetchrow(
                f'SELECT metadata FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: same
                finalizer.id,
            )
            assert finalizer_row is not None
            assert json.loads(finalizer_row["metadata"]).get("batch_id") is None

    async def test_duplicate_batch_id_refuses_before_member_cap_admission(
        self, jobs_app: JobsApp
    ) -> None:
        """A sized batch's duplicate ``batch_id`` must win over a member that
        would fail ``max_pending`` admission.

        The sized write order (finalizer, batch row, members) is what makes
        the refusal ``BatchIdExistsError``: with members first, the capped
        member chunk would refuse first and report ``MaxPendingExceededError``.
        """
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()
        await backend.create_batch(bid, "default", 1, None, None, None)

        # Fill the member actor's cap so a member chunk would refuse.
        await backend.enqueue(make_enqueue_args(actor="atomic_capped_member", queue="default"))
        items = [
            replace(make_enqueue_args(actor="atomic_capped_member", queue="default"), max_pending=1)
            for _ in range(2)
        ]
        after_refusal = make_enqueue_args(actor="atomic_after_refusal", queue="default")

        async with deps.worker_pool.acquire() as conn, conn.transaction():
            # The cap is genuinely armed: the same members under a fresh
            # batch_id refuse on admission, which is exactly the refusal the
            # duplicate batch_id has to pre-empt.
            armed_bid = new_uuid()
            with pytest.raises(MaxPendingExceededError):
                await backend.enqueue_batch_atomic(
                    items,
                    batch_id=armed_bid,
                    batch_row=_batch_row_for(armed_bid, expected_size=2),
                    finalizer_args=None,
                    connection=conn,
                )
            with pytest.raises(BatchIdExistsError) as exc_info:
                await backend.enqueue_batch_atomic(
                    items,
                    batch_id=bid,
                    batch_row=_batch_row_for(bid, expected_size=2),
                    finalizer_args=None,
                    connection=conn,
                )
            assert exc_info.value.reason == "exists"
            # The nested savepoint rolled back, so the caller's own
            # transaction still takes writes and its commit lands.
            await backend.enqueue_with_conn(conn, after_refusal)

        assert await backend.get(after_refusal.id) is not None
        async with deps.worker_pool.acquire() as conn:
            assert await _count_batch_members(conn, schema, bid) == 0, (
                "the refused call's member chunks must never have inserted"
            )
            assert await _count_batch_members(conn, schema, armed_bid) == 0
        batch = await backend.get_batch(bid)
        assert batch is not None and batch.expected_size == 1, (
            "the pre-existing batch row must be untouched by the refused call"
        )
        assert await backend.get_batch(armed_bid) is None

    async def test_bare_supplied_connection_commits_on_its_own(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()
        items = [make_enqueue_args(actor="atomic_member", queue="default")]

        async with deps.worker_pool.acquire() as conn:
            assert not conn.is_in_transaction(), "the call must own the top-level transaction"
            await backend.enqueue_batch_atomic(
                items,
                batch_id=bid,
                batch_row=_batch_row_for(bid, expected_size=1),
                finalizer_args=None,
                connection=conn,
            )
            # The call opened and committed its own transaction, so it must
            # hand the connection back outside one: left open, every later
            # statement on this connection would ride an invisible transaction.
            assert not conn.is_in_transaction(), (
                "the atomic call must close the transaction it opened on a bare connection"
            )

        assert await backend.get_batch(bid) is not None
        async with deps.worker_pool.acquire() as conn:
            assert await _count_batch_members(conn, schema, bid) == 1

    async def test_keyed_hit_inside_the_savepoint_leaves_the_holder_intact(
        self, jobs_app: JobsApp
    ) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        bid = new_uuid()
        holder = await backend.enqueue(
            make_enqueue_args(actor="atomic_keyed", queue="default", idempotency_key="atomic-key")
        )
        keyed = make_enqueue_args(
            actor="atomic_keyed", queue="default", idempotency_key="atomic-key"
        )
        fresh = make_enqueue_args(actor="atomic_fresh", queue="default")

        async with deps.worker_pool.acquire() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                rows = await backend.enqueue_batch_atomic(
                    [keyed, fresh],
                    batch_id=bid,
                    batch_row=_batch_row_for(bid, expected_size=2),
                    finalizer_args=None,
                    connection=conn,
                )
                assert rows[0].id == holder.id, "a keyed hit must report the stored holder"
                assert rows[1].id == fresh.id
            finally:
                await tx.rollback()

        assert await backend.get(holder.id) is not None
        assert await backend.get(fresh.id) is None
        assert await backend.get_batch(bid) is None

    async def test_singleton_collision_inside_the_savepoint_leaves_outer_tx_usable(
        self, jobs_app: JobsApp
    ) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        bid = new_uuid()
        blocker = await backend.enqueue(
            make_enqueue_args(
                actor="atomic_singleton", queue="default", metadata={"singleton": True}
            )
        )
        colliding = make_enqueue_args(
            actor="atomic_singleton", queue="default", metadata={"singleton": True}
        )
        after_refusal = make_enqueue_args(actor="atomic_after_singleton", queue="default")

        async with deps.worker_pool.acquire() as conn, conn.transaction():
            with pytest.raises(SingletonCollisionError):
                await backend.enqueue_batch_atomic(
                    [colliding],
                    batch_id=bid,
                    batch_row=_batch_row_for(bid, expected_size=1),
                    finalizer_args=None,
                    connection=conn,
                )
            await backend.enqueue_with_conn(conn, after_refusal)

        assert await backend.get(after_refusal.id) is not None
        assert await backend.get(colliding.id) is None
        assert await backend.get(blocker.id) is not None
        assert await backend.get_batch(bid) is None


# ── enqueue_batch_atomic rollback ────────────────────────────────


class TestPostgresEnqueueBatchAtomicRollback:
    async def test_enqueue_batch_atomic_rolls_back_on_generator_failure(
        self, jobs_app: JobsApp
    ) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        def gen() -> Iterator[EnqueueArgs]:
            yield make_enqueue_args(actor="a1", queue="default")
            yield make_enqueue_args(actor="a2", queue="default")
            raise ValueError("generator exploded")

        with pytest.raises(ValueError, match="generator exploded"):
            await backend.enqueue_batch_atomic(
                gen(),
                batch_id=bid,
                batch_row=None,
                finalizer_args=None,
            )

        # No jobs with this batch_id should exist (transaction rolled back).
        async with deps.worker_pool.acquire() as conn:
            count = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: test helper - schema is a validated constant from settings, not user input
                "WHERE metadata @> $1::jsonb",
                json.dumps({"batch_id": str(bid)}),
            )
        assert count == 0

        # No batch row should exist.
        row = await backend.get_batch(bid)
        assert row is None


# ── abort_batch no-row contract ──────────────────────────────────


class TestPostgresAbortBatchNoRow:
    async def test_abort_cancels_jobs_without_batch_row(self, jobs_app: JobsApp) -> None:
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        # Insert jobs with batch_id metadata but do not create a batches row.
        async with deps.worker_pool.acquire() as conn:
            j1 = await _insert_test_job(conn, schema, bid, status="pending")
            j2 = await _insert_test_job(conn, schema, bid, status="scheduled")
            await _insert_test_job(conn, schema, bid, status="succeeded")

        cancelled = await backend.abort_batch(bid)
        assert cancelled == 2

        # Verify jobs were cancelled.
        async with deps.worker_pool.acquire() as conn:
            rows = await conn.fetch(
                f'SELECT id, status FROM "{schema}".jobs '  # noqa: S608  # Why: test helper - schema is a validated constant from settings, not user input
                "WHERE id = ANY($1::uuid[])",
                [j1, j2],
            )
            for r in rows:
                assert r["status"] == "cancelled"

        # No batches row should have been created.
        row = await backend.get_batch(bid)
        assert row is None


# ── Concurrent increment test ─────────────────────────────────────


class TestPostgresConcurrentIncrement:
    async def test_concurrent_increments_final_count_matches_n(self, jobs_app: JobsApp) -> None:
        """N concurrent increment_batch_failures calls produce consecutive_failures == N."""
        backend = jobs_app.backend
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 100, None, None)

        n = 20
        async with asyncio.TaskGroup() as tg:
            tasks = [tg.create_task(backend.increment_batch_failures(bid)) for _ in range(n)]
        results = [t.result() for t in tasks]

        # Every call should have returned a valid (count, threshold, remaining).
        for count, threshold, _remaining in results:
            assert 1 <= count <= n
            assert threshold == 100

        # The final stored consecutive_failures must equal N.
        row = await backend.get_batch(bid)
        assert row is not None
        assert row.consecutive_failures == n


# ── Rolling-deploy UndefinedTableError ────────────────────────────


class TestPostgresRollingDeployUndefinedTable:
    async def test_get_batch_raises_undefined_table_when_batches_missing(
        self, jobs_app: JobsApp
    ) -> None:
        """get_batch raises UndefinedTableError when the batches table doesn't exist.

        This is the expected behaviour for the protocol method during a
        rolling-deploy window where the migration hasn't been applied yet.
        The defensive wait_for_batch path catches this; the raw protocol
        method does not.
        """
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            await conn.execute(f'DROP TABLE "{schema}".batches CASCADE')

        with pytest.raises(asyncpg.exceptions.UndefinedTableError):
            await backend.get_batch(new_uuid())


# ── complete_stale_batches negative case ──────────────────────────


class TestPostgresCompleteStaleBatchesNegative:
    async def test_mixed_statuses_not_completed_by_sweep(self, jobs_app: JobsApp) -> None:
        """A batch with some terminal and some running jobs is not completed by the sweep."""
        from taskq.worker._leader_shared import complete_stale_batches

        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        async with deps.worker_pool.acquire() as conn:
            await _insert_test_job(conn, schema, bid, status="succeeded")
            await _insert_test_job(conn, schema, bid, status="failed")
            await _insert_test_job(conn, schema, bid, status="running")

            count = await complete_stale_batches(conn, schema=schema)

        assert count == 0

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.status == "active"


# ── Abort sets cancel columns ─────────────────────────────────────


class TestPostgresAbortSetsCancelColumns:
    async def test_abort_sets_cancel_columns_matching_normal_cancel_path(
        self, jobs_app: JobsApp
    ) -> None:
        """Abort sets error_class, cancel_requested_at, cancel_phase on cancelled jobs.

        Verifies the cancel columns match the normal cancel path:
        error_class='BatchAbortedError', cancel_phase=2 (FORCED),
        cancel_requested_at is set.
        """
        deps = jobs_app.deps
        backend = jobs_app.backend
        schema = deps.settings.schema_name
        bid = new_uuid()

        await backend.create_batch(bid, "default", 5, 3, None, None)

        async with deps.worker_pool.acquire() as conn:
            j1 = await _insert_test_job(conn, schema, bid, status="pending")
            j2 = await _insert_test_job(conn, schema, bid, status="scheduled")
            await _insert_test_job(conn, schema, bid, status="running")
            await _insert_test_job(conn, schema, bid, status="succeeded")

        cancelled_count = await backend.abort_batch(bid)
        assert cancelled_count == 2

        async with deps.worker_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT id, status, error_class, error_message, "  # noqa: S608  # Why: test helper - schema is a validated constant from settings, not user input
                f"cancel_requested_at, cancel_phase "
                f'FROM "{schema}".jobs '
                f"WHERE id = ANY($1::uuid[])",
                [j1, j2],
            )
            assert len(rows) == 2
            for r in rows:
                assert r["status"] == "cancelled"
                assert r["error_class"] == "BatchAbortedError"
                assert r["error_message"] == "Batch aborted due to consecutive failures"
                assert r["cancel_requested_at"] is not None
                assert r["cancel_phase"] == 2  # CancelPhase.forced

        row = await backend.get_batch(bid)
        assert row is not None
        assert row.status == "aborted"
        assert row.completed_at is not None


# ── Client batch item queue overrides ─────────────────────────────


def _override_item(value: int, queue: str | None = None) -> EnqueueItem[None]:
    return EnqueueItem(
        actor_ref=_batch_override_actor,
        payload=_BatchOverridePayload(value=value),
        queue=queue,
    )


class TestClientBatchItemQueueOverrides:
    async def test_item_queue_override_written_on_every_batch_mode(self, jobs_app: JobsApp) -> None:
        backend = jobs_app.backend
        client = JobsClient(backend)

        plain = await client.enqueue_batch([_override_item(1, "gpu"), _override_item(2)])
        managed = await client.enqueue_batch(
            [_override_item(3, "gpu"), _override_item(4)],
            failure_policy=AbortBatchAfter(1),
            finalizer=_override_item(5, "final_gpu"),
        )
        streamed = await client.enqueue_batch_streaming(
            [_override_item(6, "gpu"), _override_item(7)], chunk_size=1
        )
        streamed_managed = await client.enqueue_batch_streaming(
            [_override_item(8, "gpu")],
            failure_policy=AbortBatchAfter(1),
            finalizer=_override_item(9, "final_gpu"),
            chunk_size=1,
        )

        before_fast = {row.id for row in await backend.list_jobs(JobFilter(limit=200))}
        assert await client.enqueue_batch_fast([_override_item(10, "gpu"), _override_item(11)]) == 2
        fast_rows = [
            row
            for row in await backend.list_jobs(JobFilter(limit=200))
            if row.id not in before_fast
        ]

        expected: list[tuple[UUID, str, str | None]] = [
            (plain.item_handles[0].job_id, "gpu", "gpu"),
            (plain.item_handles[1].job_id, _batch_override_actor.queue, None),
            (managed.item_handles[0].job_id, "gpu", "gpu"),
            (managed.item_handles[1].job_id, _batch_override_actor.queue, None),
            (streamed.item_handles[0].job_id, "gpu", "gpu"),
            (streamed.item_handles[1].job_id, _batch_override_actor.queue, None),
            (streamed_managed.item_handles[0].job_id, "gpu", "gpu"),
        ]
        assert managed.finalizer_handle is not None
        expected.append((managed.finalizer_handle.job_id, "final_gpu", "final_gpu"))
        assert streamed_managed.finalizer_handle is not None
        expected.append((streamed_managed.finalizer_handle.job_id, "final_gpu", "final_gpu"))
        fast_rows.sort(key=lambda row: int(row.payload["value"]))  # type: ignore[arg-type]  # Why: payload values are test-controlled ints.
        expected.extend(
            [
                (fast_rows[0].id, "gpu", "gpu"),
                (fast_rows[1].id, _batch_override_actor.queue, None),
            ]
        )

        for job_id, expected_queue, expected_override in expected:
            row = await backend.get(job_id)
            assert row is not None
            assert (row.queue, row.queue_override) == (expected_queue, expected_override)

    async def test_managed_batch_rows_keep_the_first_items_placement_queue(
        self, jobs_app: JobsApp
    ) -> None:
        backend = jobs_app.backend
        client = JobsClient(backend)

        managed = await client.enqueue_batch(
            [_override_item(1, "gpu")], failure_policy=AbortBatchAfter(1)
        )
        streamed = await client.enqueue_batch_streaming(
            [_override_item(2, "gpu")], failure_policy=AbortBatchAfter(1), chunk_size=1
        )

        for batch_id in (managed.batch_id, streamed.batch_id):
            row = await backend.get_batch(batch_id)
            assert row is not None
            assert row.queue == "gpu"

    async def test_retiring_item_queue_override_refused_on_every_batch_mode(
        self, jobs_app: JobsApp
    ) -> None:
        backend = jobs_app.backend
        client = JobsClient(backend)
        await backend.set_queue_retiring("retiring", True)
        retired_item = _override_item(1, "retiring")
        ordinary_item = _override_item(2)

        with pytest.raises(QueueRetiringError):
            await client.enqueue_batch([retired_item])
        with pytest.raises(QueueRetiringError):
            await client.enqueue_batch([ordinary_item], finalizer=retired_item)
        with pytest.raises(QueueRetiringError):
            await client.enqueue_batch_fast([retired_item])
        with pytest.raises(QueueRetiringError):
            await client.enqueue_batch_streaming([retired_item], chunk_size=1)
        with pytest.raises(QueueRetiringError):
            await client.enqueue_batch_streaming(
                [ordinary_item], finalizer=retired_item, chunk_size=1
            )

        assert await backend.list_jobs(JobFilter(limit=200)) == []
        assert await backend.list_batches(BatchFilter(limit=200)) == []
