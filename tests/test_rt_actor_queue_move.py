"""Real-PG attacks on the one-step actor queue move (``move_actor_queue``).

Contract under attack, in the feature's own words:

* the ``actor_config_ops`` module docstring: the backlog rewrite plus the
  flip exist "so old-queue strays drain through the target's consumers";
* ``ActorQueueMoveResult``: the running rows left behind are "deliberately
  untouched - their queue field is inert once claimed and they finish on
  the worker that claimed them";
* the ``move_actor_queue`` docstring: a crash mid-drain "leaves the batches
  already committed as partial progress; a re-run continues where it
  stopped", and a move that loses the concurrent-assignment race raises
  ``ValueError``;
* the stale-producer residual carve-outs: jobs enqueued to the source queue
  after the flip, or onto a queue the drain never observed, are served by that
  queue's consumers; operators quiesce stale producers before moving.

The author's own pins cover the happy-path move, the both-sides boot
window, the refusal errors, and the configured-target carry.  This file
attacks what those pins do not: the running-job tail (every re-pend path -
failure retry, lease-expiry reclaim, operator retry - keeps the row's OLD
queue label as an audit trail while ``assignment_routed`` sends it through
the actor's current assignment), the mid-drain abort's report, two
concurrent moves of one actor, the unconfigured-to-unconfigured queue-row
carry, and the target queue's move slot (moves of two actors onto one
shared target hold it together, and its exclusive contention refuses a move
without writes).  Integration tier only:
every attack runs against a real migrated schema (``module_pg_schema``)
through the production enqueue, dispatch, terminal-write, and sweep paths.
"""

# ruff: noqa: S608  # Why: schema is fixture-derived (module_pg_schema), not user input; values are $-bound.

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog
from asyncpg.exceptions import QueryCanceledError

from taskq._advisory import (
    AdvisoryUnlockResult,
    acquire_session_advisory_lock_bounded,
    release_session_advisory_lock_bounded,
)
from taskq._ids import new_job_id, new_uuid
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import ActorQueueMoveResult, move_actor_queue
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._fence_probes import AssignmentCurrencyUnattributableError
from taskq.backend._protocol import EnqueueArgs, ErrorInfo, JobId
from taskq.backend._sweeps import sweep_expired_locks, sweep_scheduled_to_pending
from taskq.exceptions import ActorMoveLockTimeoutError
from taskq.queue_retirement import (
    actor_queue_move_lock_key,
    actor_queue_move_target_lock_key,
)
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.queue_ops import set_queue_paused
from taskq.worker.startup import sync_actor_config
from tests._pg_locks import held_row_lock as _held_row_lock
from tests._pg_locks import wait_for_lock_waiter

from .test_rt_cron_harness import cron_settings, make_backend, pool_backend

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)
_GRACE = timedelta(seconds=1)
_OLD_QUEUE = "tqm_old"
_NEW_QUEUE = "tqm_new"
_ALT_QUEUE = "tqm_alt"
_ACTOR = "tqm_actor"
_DUE = datetime(2020, 1, 1, tzinfo=UTC)


async def _enqueue(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    count: int = 1,
    max_attempts: int = 3,
) -> None:
    settings = cron_settings(schema)
    backend = make_backend(settings)
    args = [
        EnqueueArgs(
            id=new_job_id(),
            actor=actor,
            queue=queue,
            payload={"probe": actor},
            max_attempts=max_attempts,
            retry_kind="transient",
            scheduled_at=_DUE,
        )
        for _ in range(count)
    ]
    await backend.enqueue_batch(args, connection=conn)


async def _dispatch(
    conn: asyncpg.Connection, schema: str, queues: list[str], limit_n: int
) -> list[asyncpg.Record]:
    return await dispatch_batch_sql(
        conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=queues,
        limit_n=limit_n,
        worker_id=new_uuid(),
        lock_lease=_LEASE,
    )


async def _count_jobs(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    status: str,
) -> int:
    total: object = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1 AND queue = $2 AND status::text = $3',
        actor,
        queue,
        status,
    )
    return int(total or 0)


async def _stored_queue(conn: asyncpg.Connection, schema: str, actor: str) -> str:
    stored: object = await conn.fetchval(
        f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', actor
    )
    return str(stored)


async def _row_state(conn: asyncpg.Connection, schema: str, job_id: UUID) -> tuple[str, str]:
    row = await conn.fetchrow(
        f'SELECT status::text AS status, queue FROM "{schema}".jobs WHERE id = $1', job_id
    )
    assert row is not None
    return str(row["status"]), str(row["queue"])


async def _move_actor_with_one_running_job(
    conn: asyncpg.Connection, schema: str, *, max_attempts: int
) -> asyncpg.Record:
    """Steady state every tail attack starts from: the actor lives on the old
    queue with exactly one claimed (running) row there, then the move flips
    the assignment and deliberately leaves that row behind."""
    await sync_actor_config(
        conn,
        [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
        schema=schema,
    )
    await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1, max_attempts=max_attempts)
    claimed = await _dispatch(conn, schema, [_OLD_QUEUE], 1)
    assert len(claimed) == 1 and claimed[0]["actor"] == _ACTOR
    result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)
    assert result.running_jobs_left == 1
    return claimed[0]


async def _make_tail_due(conn: asyncpg.Connection, schema: str, job_id: UUID) -> None:
    """Normalize a re-pend's backoff/due stamp to a past instant: the attacks
    assert WHERE the tail re-landed, not when it next comes due."""
    await conn.execute(f'UPDATE "{schema}".jobs SET scheduled_at = $2 WHERE id = $1', job_id, _DUE)


# ═══════════════════════════════════════════════════════════════════════════════
# The running-job tail: the move's left-behind rows re-enter the dispatchable
# pool through the retry/reclaim paths - on the old queue.
# ═══════════════════════════════════════════════════════════════════════════════


class TestRunningJobTail:
    """The left-behind running rows keep their OLD queue label as an audit
    trail when they re-pend, but ``assignment_routed`` sends them through the
    actor's current assignment. These pins prove the tail drains through the
    target queue's consumers rather than stranding on the retired source."""

    async def test_failure_retry_tail_is_served_by_the_target_queue(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """The worker's own failure-retry (``mark_failed_or_retry`` with a
        backoff) is the most common tail: a transient error on the claimed
        row after the flip."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        claimed = await _move_actor_with_one_running_job(conn, schema, max_attempts=3)
        job_id = UUID(str(claimed["id"]))

        backend = pool_backend(cron_settings(schema), module_pg_pool)
        await backend.mark_failed_or_retry(
            JobId(job_id),
            UUID(str(claimed["locked_by_worker"])),
            ErrorInfo(
                error_class="TransientError", error_message="attack probe", error_traceback=None
            ),
            timedelta(seconds=5),
            attempt=int(claimed["attempt"]),
            claim_epoch=int(claimed["claim_epoch"]),
        )
        status, queue = await _row_state(conn, schema, job_id)
        assert status == "scheduled"
        assert queue == _OLD_QUEUE
        await _make_tail_due(conn, schema, job_id)
        promoted = await sweep_scheduled_to_pending(conn, schema=schema)
        assert promoted == 1

        claimed_new = await _dispatch(conn, schema, [_NEW_QUEUE], 5)
        claimed_old = await _dispatch(conn, schema, [_OLD_QUEUE], 5)
        assert len(claimed_new) == 1, (
            "the target's consumers must serve the moved actor's failure-retry "
            f"tail (its queue field is claimed to be inert once claimed); the "
            f"row re-landed status={status} on queue={queue}, the target's "
            f"consumers claimed {len(claimed_new)} of it and only the retired "
            f"source queue's consumers claimed {len(claimed_old)}"
        )

    async def test_lease_expiry_reclaim_tail_is_served_by_the_target_queue(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """The crash tail: the claiming worker dies, the leader's reclaim
        sweep re-pends the row with its retry budget - onto the old queue."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        claimed = await _move_actor_with_one_running_job(conn, schema, max_attempts=3)
        job_id = UUID(str(claimed["id"]))

        await conn.execute(
            f'UPDATE "{schema}".jobs SET lock_expires_at = $2 WHERE id = $1', job_id, _DUE
        )
        reclaimed = await sweep_expired_locks(conn, _GRACE, _GRACE, schema=schema)
        assert reclaimed == 1
        status, queue = await _row_state(conn, schema, job_id)
        assert status == "pending"
        assert queue == _OLD_QUEUE
        await _make_tail_due(conn, schema, job_id)

        claimed_new = await _dispatch(conn, schema, [_NEW_QUEUE], 5)
        claimed_old = await _dispatch(conn, schema, [_OLD_QUEUE], 5)
        assert len(claimed_new) == 1, (
            "the target's consumers must serve the moved actor's crash-reclaim "
            f"tail; the sweep re-pended the row status={status} on queue={queue}, "
            f"the target's consumers claimed {len(claimed_new)} of it and only "
            f"the retired source queue's consumers claimed {len(claimed_old)}"
        )

    async def test_operator_retry_tail_is_served_by_the_target_queue(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """The operator tail: the left-behind row fails terminally, an
        operator re-runs it via the admin retry - back onto the old queue."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        claimed = await _move_actor_with_one_running_job(conn, schema, max_attempts=1)
        job_id = UUID(str(claimed["id"]))

        backend = pool_backend(cron_settings(schema), module_pg_pool)
        await backend.mark_failed_or_retry(
            JobId(job_id),
            UUID(str(claimed["locked_by_worker"])),
            ErrorInfo(
                error_class="PermanentError", error_message="attack probe", error_traceback=None
            ),
            None,
            attempt=int(claimed["attempt"]),
            claim_epoch=int(claimed["claim_epoch"]),
        )
        status, queue = await _row_state(conn, schema, job_id)
        assert status == "failed"
        assert queue == _OLD_QUEUE
        retried = await backend.retry_job(JobId(job_id))
        assert retried is True
        status, queue = await _row_state(conn, schema, job_id)
        assert status == "pending"
        assert queue == _OLD_QUEUE
        await _make_tail_due(conn, schema, job_id)

        claimed_new = await _dispatch(conn, schema, [_NEW_QUEUE], 5)
        claimed_old = await _dispatch(conn, schema, [_OLD_QUEUE], 5)
        assert len(claimed_new) == 1, (
            "the target's consumers must serve the moved actor's operator-retry "
            f"tail; the retry re-pended the row status={status} on queue={queue}, "
            f"the target's consumers claimed {len(claimed_new)} of it and only "
            f"the retired source queue's consumers claimed {len(claimed_old)}"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# The mid-drain abort: committed partial progress that nothing reports.
# ═══════════════════════════════════════════════════════════════════════════════


class TestMidDrainAbort:
    """A batch that cannot finish (here: a row lock held by another
    connection until the batch's own ``statement_timeout`` cancels it) is
    the documented crash-mid-drain state: earlier batches stay committed,
    the assignment still names the source queue, and a re-run continues
    where the aborted drain stopped.  The abort also destroys durable
    state (rows already rewritten onto the target), so the failure itself
    must surface what it began - the count already moved - to whoever
    operates the queue."""

    async def test_mid_drain_abort_is_re_runnable_and_reports_partial_progress(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=12)
        id_rows = await conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE actor = $1 ORDER BY id', _ACTOR
        )
        assert len(id_rows) == 12
        blocked_id: Any = id_rows[6]["id"]

        surfaced = False
        async with _held_row_lock(
            module_pg_schema.pg_dsn,
            f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',
            blocked_id,
        ):
            with (
                structlog.testing.capture_logs() as logs,
                pytest.raises(QueryCanceledError) as exc_info,
            ):
                await move_actor_queue(
                    conn,
                    _ACTOR,
                    _NEW_QUEUE,
                    schema=schema,
                    batch_size=5,
                    statement_timeout_ms=1000,
                )
            assert (
                await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending")
                == 5
            )
            assert (
                await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending")
                == 7
            )
            assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE
            surfaced = "moved" in str(exc_info.value).lower() or any(
                "move" in str(event.get("event", "")).lower() for event in logs
            )

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, batch_size=5)
        assert result.jobs_moved == 7
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 12
        )
        assert await _stored_queue(conn, schema, _ACTOR) == _NEW_QUEUE
        assert surfaced, (
            "the aborted move rewrote 5 of 12 rows onto the target before "
            "failing, and neither the raised error nor any log event during "
            "the call names that partial progress - an operator sees a "
            "cancelled statement and no evidence of the durable writes "
            "already committed"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# Two concurrent moves of one actor.
# ═══════════════════════════════════════════════════════════════════════════════


class TestConcurrentMoves:
    """Two concurrent moves serialize under the per-actor move lock: one
    completes and the other wakes to a changed assignment and refuses before
    writing, so every row ends on the winner's target and none on the loser's.
    Moves of different actors onto one shared target hold that queue's move
    slot together instead of serializing, because the slot is shared."""

    async def test_two_concurrent_moves_flip_exactly_once_and_lose_no_rows(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=30)

        conn_b = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            outcomes = await asyncio.gather(
                move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, batch_size=3),
                move_actor_queue(conn_b, _ACTOR, _ALT_QUEUE, schema=schema, batch_size=3),
                return_exceptions=True,
            )
        finally:
            await conn_b.close()

        winners = [o for o in outcomes if isinstance(o, ActorQueueMoveResult)]
        losers = [o for o in outcomes if isinstance(o, BaseException)]
        assert len(winners) == 1
        assert len(losers) == 1
        assert isinstance(losers[0], ValueError)
        assert "changed" in str(losers[0])
        winner = winners[0]
        assert winner.to_queue in (_NEW_QUEUE, _ALT_QUEUE)
        loser_queue = _ALT_QUEUE if winner.to_queue == _NEW_QUEUE else _NEW_QUEUE
        assert await _stored_queue(conn, schema, _ACTOR) == winner.to_queue

        rows = await conn.fetch(
            f'SELECT queue, status::text AS status FROM "{schema}".jobs WHERE actor = $1',  # Why: schema is fixture-derived; actor is $1-bound.
            _ACTOR,
        )
        assert len(rows) == 30
        assert all(row["queue"] == winner.to_queue for row in rows), (
            f"every pending row must live on the winning target {winner.to_queue!r}; "
            f"got {sorted({row['queue'] for row in rows})!r}"
        )
        assert all(row["status"] == "pending" for row in rows)
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 0
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=loser_queue, status="pending") == 0
        )

    async def test_two_actors_moving_onto_one_target_do_not_serialize(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """The target queue's move slot is shared: a second actor's move onto
        the same target completes while a first move is still parked mid-drain
        holding the slot, so the slot fences queue-removal decisions without
        fencing moves against each other."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        actor_a = "tqm_shared_a"
        actor_b = "tqm_shared_b"
        src_a = "tqm_src_a"
        src_b = "tqm_src_b"
        await sync_actor_config(
            conn,
            [
                ActorConfig(actor=actor_a, max_concurrent=None, queue=src_a),
                ActorConfig(actor=actor_b, max_concurrent=None, queue=src_b),
            ],
            schema=schema,
        )
        paused = await set_queue_paused(conn, src_a, True, schema=schema)
        await _enqueue(conn, schema, actor=actor_a, queue=src_a, count=1)
        await _enqueue(conn, schema, actor=actor_b, queue=src_b, count=2)
        job_a = await conn.fetchval(f'SELECT id FROM "{schema}".jobs WHERE actor = $1', actor_a)

        move_a_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        move_b_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        move_a_task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            await blocker.execute("BEGIN")
            await blocker.execute(f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE', job_a)
            move_a_task = asyncio.create_task(
                move_actor_queue(move_a_conn, actor_a, _NEW_QUEUE, schema=schema)
            )
            await wait_for_lock_waiter(
                blocker,
                query_fragment=["WITH matching AS MATERIALIZED", "SET queue = $3"],
                schema=schema,
                timeout_s=10.0,
            )
            carried = await conn.fetchrow(
                f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
            )
            assert carried is not None and carried["paused_at"] == paused.paused_at, (
                "setup: the parked move's carry must commit before it blocks"
            )

            # The pinned property: actor_b's move finishes while actor_a's is
            # still parked holding the slot. A serialized slot would park this
            # acquire until the blocker releases, past the bounded wait.
            result_b = await asyncio.wait_for(
                move_actor_queue(move_b_conn, actor_b, _NEW_QUEUE, schema=schema),
                timeout=10.0,
            )
            assert result_b.jobs_moved == 2
            assert await _stored_queue(conn, schema, actor_b) == _NEW_QUEUE

            await blocker.execute("ROLLBACK")
            result_a = await asyncio.wait_for(move_a_task, timeout=15.0)
        finally:
            if move_a_task is not None and not move_a_task.done():
                move_a_task.cancel()
                with contextlib.suppress(BaseException):
                    await move_a_task
            if blocker.is_in_transaction():
                await blocker.execute("ROLLBACK")
            await blocker.close()
            await move_a_conn.close()
            await move_b_conn.close()

        assert result_a.jobs_moved == 1
        assert await _stored_queue(conn, schema, actor_a) == _NEW_QUEUE
        for actor, expected in ((actor_a, 1), (actor_b, 2)):
            assert (
                await _count_jobs(conn, schema, actor=actor, queue=_NEW_QUEUE, status="pending")
                == expected
            )
        target = await conn.fetchrow(
            f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
        )
        assert target is not None and target["paused_at"] == paused.paused_at

    async def test_concurrent_caller_transactions_revalidate_committed_assignment(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A fixed snapshot must not hide the winning move after the lock wait.

        Both caller transactions start before either move commits. The loser
        must revalidate the committed assignment, refuse before writing, and
        leave its caller transaction usable instead of draining toward its
        stale target and failing on a serialization error.
        """
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        # A configured source makes the loser's carry observable too: refusal
        # must precede both that write and every drain batch.
        await set_queue_paused(clean_pg_conn, _OLD_QUEUE, True, schema=schema)
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=3)
        first = await asyncpg.connect(module_pg_schema.pg_dsn)
        second = await asyncpg.connect(module_pg_schema.pg_dsn)
        second_task: asyncio.Task[ActorQueueMoveResult] | None = None
        first_tx = first.transaction(isolation="repeatable_read")
        second_tx = second.transaction(isolation="repeatable_read")
        try:
            await first_tx.start()
            await second_tx.start()
            await first.fetchval("SELECT 1")
            await second.fetchval("SELECT 1")

            await move_actor_queue(first, _ACTOR, _NEW_QUEUE, schema=schema)
            second_pid = int(await second.fetchval("SELECT pg_backend_pid()"))
            second_task = asyncio.create_task(
                move_actor_queue(second, _ACTOR, _ALT_QUEUE, schema=schema)
            )
            await wait_for_lock_waiter(
                clean_pg_conn,
                query_fragment="pg_advisory_xact_lock",
                pid=second_pid,
                timeout_s=5.0,
            )
            await first_tx.commit()

            with pytest.raises(ValueError, match="changed"):
                await asyncio.wait_for(second_task, timeout=10.0)
            assert await second.fetchval("SELECT 1") == 1
            assert (
                await second.fetchval(
                    f'SELECT count(*) FROM "{schema}".queues WHERE name = $1',
                    _ALT_QUEUE,
                )
                == 0
            )
            assert (
                await _count_jobs(second, schema, actor=_ACTOR, queue=_ALT_QUEUE, status="pending")
                == 0
            )
            await second_tx.rollback()
        finally:
            if second_task is not None and not second_task.done():
                second_task.cancel()
                with contextlib.suppress(BaseException):
                    await second_task
            for connection, transaction in ((first, first_tx), (second, second_tx)):
                if connection.is_in_transaction():
                    await transaction.rollback()
                await connection.close()

        assert await _stored_queue(clean_pg_conn, schema, _ACTOR) == _NEW_QUEUE
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 3
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_ALT_QUEUE, status="pending"
            )
            == 0
        )

    async def test_snapshot_isolated_revalidation_refuses_unattributable_exotic_assignment(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A raw-SQL assignment to an exotic queue name committed under a fixed
        snapshot must surface as the typed stale-assignment ValueError."""
        schema = module_pg_schema.schema_name
        exotic = "exotic queue!"
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        writer = await asyncpg.connect(module_pg_schema.pg_dsn)
        loser = await asyncpg.connect(module_pg_schema.pg_dsn)
        loser_task: asyncio.Task[ActorQueueMoveResult] | None = None
        loser_tx = loser.transaction(isolation="repeatable_read")
        move_key = actor_queue_move_lock_key(schema, _ACTOR)
        try:
            await loser_tx.start()
            await loser.fetchval("SELECT 1")
            await writer.execute("BEGIN")
            await writer.fetchval("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", move_key)
            loser_pid = int(await loser.fetchval("SELECT pg_backend_pid()"))
            loser_task = asyncio.create_task(
                move_actor_queue(loser, _ACTOR, _NEW_QUEUE, schema=schema)
            )
            await wait_for_lock_waiter(
                clean_pg_conn,
                query_fragment="pg_advisory_xact_lock",
                pid=loser_pid,
                timeout_s=5.0,
            )
            await writer.execute(
                f'UPDATE "{schema}".actor_config SET queue = $1 WHERE actor = $2',
                exotic,
                _ACTOR,
            )
            await writer.execute("COMMIT")

            with pytest.raises(ValueError, match="changed") as exc_info:
                await asyncio.wait_for(loser_task, timeout=10.0)
            assert isinstance(exc_info.value.__cause__, AssignmentCurrencyUnattributableError)
            assert await loser.fetchval("SELECT 1") == 1
            await loser_tx.rollback()
        finally:
            if writer.is_in_transaction():
                await writer.execute("ROLLBACK")
            if loser_task is not None and not loser_task.done():
                loser_task.cancel()
                with contextlib.suppress(BaseException):
                    await loser_task
            if loser.is_in_transaction():
                await loser_tx.rollback()
            if not writer.is_closed():
                await writer.close()
            if not loser.is_closed():
                await loser.close()

        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == exotic
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending"
            )
            == 2
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 0
        )


# ═══════════════════════════════════════════════════════════════════════════════
# The queue-row carry's unconfigured-to-unconfigured variant.
# ═══════════════════════════════════════════════════════════════════════════════


class TestQueueRowCarry:
    """The carry is fill-in: a configured target stands, an unconfigured
    source contributes nothing - so an unconfigured-to-unconfigured move must
    leave the ``queues`` table exactly as it found it (no row created for
    the target) while the moved backlog stays dispatchable from the target
    on the queue-table defaults. It also commits before the backlog drain, so
    a move that aborts leaves its moved rows on a target that already holds
    the source's pause."""

    async def test_unconfigured_to_unconfigured_carry_creates_no_queue_row(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        rows_before: object = await conn.fetchval(f'SELECT count(*) FROM "{schema}".queues')
        assert int(rows_before or 0) == 0

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        assert result.queues_row_carried is False
        rows_after: object = await conn.fetchval(f'SELECT count(*) FROM "{schema}".queues')
        assert int(rows_after or 0) == 0
        assert await _stored_queue(conn, schema, _ACTOR) == _NEW_QUEUE
        claimed = await _dispatch(conn, schema, [_NEW_QUEUE], 5)
        assert len(claimed) == 2
        assert all(r["queue"] == _NEW_QUEUE for r in claimed)

    async def test_aborted_move_leaves_the_carried_pause_over_its_moved_rows(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """The carry commits before the drain, so a mid-drain abort cannot
        leave already-moved rows on a target still running the defaults: the
        pause the source queue carried keeps them held until the operator
        re-runs (which finds the carry already in place and finishes the
        drain).
        """
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=12)
        id_rows = await conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE actor = $1 ORDER BY id', _ACTOR
        )
        assert len(id_rows) == 12
        paused = await set_queue_paused(conn, _OLD_QUEUE, True, schema=schema)

        async with _held_row_lock(
            module_pg_schema.pg_dsn,
            f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',
            id_rows[6]["id"],
        ):
            with pytest.raises(QueryCanceledError):
                await move_actor_queue(
                    conn,
                    _ACTOR,
                    _NEW_QUEUE,
                    schema=schema,
                    batch_size=5,
                    statement_timeout_ms=1000,
                )

        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 5
        )
        target = await conn.fetchrow(
            f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
        )
        assert target is not None, "the carry must commit before the drain it gates"
        assert target["paused_at"] == paused.paused_at
        assert await _dispatch(conn, schema, [_NEW_QUEUE], 5) == []

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, batch_size=5)
        assert result.jobs_moved == 7
        assert result.queues_row_carried is False, (
            "the re-run reports only its own write; the aborted attempt carried the row"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# The documented stale-producer residual, pinned so the running-job tail's
# undocumented status stays distinguishable from it.
# ═══════════════════════════════════════════════════════════════════════════════


class TestSourceQueueStray:
    """The one residual the feature documents: a stale producer enqueuing to
    the source queue after the flip is served by source-queue consumers -
    never by the target's.  This pins that the documented remedy actually
    holds, and that the stray is invisible to the target's consumers - the
    same invisibility the running-job tail suffers without any documented
    remedy or consumer guidance."""

    async def test_post_move_producer_stray_is_served_by_a_source_queue_consumer(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
        await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
        stray_rows = await conn.fetch(
            f'SELECT id FROM "{schema}".jobs '
            f"WHERE actor = $1 AND queue = $2 AND status = 'pending'",
            _ACTOR,
            _OLD_QUEUE,
        )
        assert len(stray_rows) == 1
        stray_id = UUID(str(stray_rows[0]["id"]))

        claimed_new = await _dispatch(conn, schema, [_NEW_QUEUE], 5)
        assert stray_id not in {UUID(str(r["id"])) for r in claimed_new}
        claimed_old = await _dispatch(conn, schema, [_OLD_QUEUE], 5)
        assert [UUID(str(r["id"])) for r in claimed_old] == [stray_id]


# ═══════════════════════════════════════════════════════════════════════════════
# Abandoned-target recovery and honest completion reporting.
# ═══════════════════════════════════════════════════════════════════════════════


async def _advisory_lock_count(conn: asyncpg.Connection) -> int:
    count = await conn.fetchval(
        "SELECT count(*)::int FROM pg_locks "
        "WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted"
    )
    return int(count or 0)


async def _assert_producer_placement_flip_fence(
    conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    *,
    abandoned: str,
    preload_abandoned: bool,
    min_jobs_moved: int,
) -> None:
    """A producer placement during the move is handled by the observed-queue fence.

    Producer placement takes the shared twin of a queue's lifecycle lock, and
    the move's flip takes the exclusive twin on the source queue and on every
    abandoned target its bounded drain observed. When *preload_abandoned* gives
    the abandoned queue a visible backlog, the drain observes it, so an
    in-flight producer placement into that queue either commits before the
    flip and the guard refuses completion with the assignment unchanged, or
    waits until the flip commits. A queue absent from the observed set takes
    no exclusive lock: the move completes and flips the assignment while the
    producer transaction is open, and the row committed afterward remains
    producer-side residual on that queue. Operators quiesce stale producers
    targeting old or abandoned queues before moving.
    """
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        conn,
        [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
        schema=schema,
    )
    await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
    if preload_abandoned:
        await _enqueue(conn, schema, actor=_ACTOR, queue=abandoned, count=1)
    producer = await asyncpg.connect(module_pg_schema.pg_dsn)
    move_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    move_task: asyncio.Task[ActorQueueMoveResult] | None = None
    try:
        await producer.execute("BEGIN")
        await _enqueue(producer, schema, actor=_ACTOR, queue=abandoned, count=1)
        move_pid = int(await move_conn.fetchval("SELECT pg_backend_pid()"))
        move_task = asyncio.create_task(
            move_actor_queue(move_conn, _ACTOR, _NEW_QUEUE, schema=schema)
        )

        if not preload_abandoned:
            # The unobserved queue is absent from the drain set, so the move
            # neither locks it nor sees the uncommitted placement; it finishes
            # and flips the assignment while the producer transaction is open.
            result = await asyncio.wait_for(move_task, timeout=10.0)
            await producer.execute("COMMIT")
            assert result.jobs_moved >= min_jobs_moved
            assert await _stored_queue(conn, schema, _ACTOR) == _NEW_QUEUE
            assert (
                await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending")
                == 1
            )
            return

        async def _flip_fenced_or_finished() -> bool:
            if move_task.done():
                return True
            await conn.execute("SELECT pg_stat_clear_snapshot()")
            return bool(
                await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                    "WHERE pid = $1 AND state = 'active' "
                    "AND wait_event_type = 'Lock')",
                    move_pid,
                )
            )

        await wait_for_condition(
            _flip_fenced_or_finished,
            description="the move to reach the producer-placement fence or finish",
        )
        await producer.execute("COMMIT")
        try:
            result = await asyncio.wait_for(move_task, timeout=10.0)
        except ValueError as exc:
            assert "abandoned" in str(exc)
            assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE
            assert (
                await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending")
                == 1
            )
            return
    finally:
        if producer.is_in_transaction():
            await producer.execute("ROLLBACK")
        if move_task is not None and not move_task.done():
            move_task.cancel()
            with contextlib.suppress(BaseException):
                await move_task
        if not move_conn.is_closed():
            await move_conn.close()
        if not producer.is_closed():
            await producer.close()

    assert result.jobs_moved >= min_jobs_moved
    assert await _stored_queue(conn, schema, _ACTOR) == _NEW_QUEUE
    assert await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending") == 0


class TestAbandonedTargetRecovery:
    """An aborted move leaves committed rows on its abandoned target; a later
    move to another target drains them too so no row is left behind there."""

    async def test_aborted_move_then_retarget_drains_abandoned_target(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        abandoned = "tqm_abandoned"
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=12)
        id_rows = await conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE actor = $1 ORDER BY id',  # Why: schema is fixture-derived; actor is $1-bound.
            _ACTOR,
        )
        assert len(id_rows) == 12
        blocked_id: Any = id_rows[6]["id"]

        async with _held_row_lock(
            module_pg_schema.pg_dsn,
            f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',  # Why: schema is fixture-derived; id is $1-bound.
            blocked_id,
        ):
            with pytest.raises(QueryCanceledError):
                await move_actor_queue(
                    conn,
                    _ACTOR,
                    abandoned,
                    schema=schema,
                    batch_size=5,
                    statement_timeout_ms=1000,
                )
        assert await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending") == 5
        assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE

        result = await move_actor_queue(conn, _ACTOR, _ALT_QUEUE, schema=schema, batch_size=5)

        assert result.jobs_moved == 12
        assert result.from_queue == _OLD_QUEUE
        assert result.to_queue == _ALT_QUEUE
        assert await _stored_queue(conn, schema, _ACTOR) == _ALT_QUEUE
        assert await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending") == 0
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 0
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_ALT_QUEUE, status="pending") == 12
        )

    async def test_producer_row_committed_after_the_flip_guard_is_recovered_or_refused(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        await _assert_producer_placement_flip_fence(
            clean_pg_conn,
            module_pg_schema,
            abandoned="tqm_late_abandoned",
            preload_abandoned=True,
            min_jobs_moved=2,
        )

    async def test_producer_row_on_an_unobserved_queue_remains_producer_residual(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        await _assert_producer_placement_flip_fence(
            clean_pg_conn,
            module_pg_schema,
            abandoned="tqm_unobserved_abandoned",
            preload_abandoned=False,
            min_jobs_moved=1,
        )

    async def test_flip_guard_refuses_completion_then_retry_drains_the_stranded_row(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        abandoned = "tqm_guard_abandoned"
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)

        async def _drained_to_target() -> bool:
            return (
                await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending")
                == 2
            )

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        move_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        move_task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            await blocker.execute("BEGIN")
            await blocker.execute(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1 FOR UPDATE',
                _ACTOR,
            )
            move_task = asyncio.create_task(
                move_actor_queue(move_conn, _ACTOR, _NEW_QUEUE, schema=schema)
            )
            await wait_for_condition(
                _drained_to_target,
                description="the drain to finish before the flip guard runs",
            )
            await _enqueue(conn, schema, actor=_ACTOR, queue=abandoned, count=1)
            await blocker.execute("ROLLBACK")
            with pytest.raises(ValueError, match="abandoned"):
                await asyncio.wait_for(move_task, timeout=10.0)
        finally:
            if move_task is not None and not move_task.done():
                move_task.cancel()
                with contextlib.suppress(BaseException):
                    await move_task
            if not move_conn.is_closed():
                await move_conn.close()
            if not blocker.is_closed():
                await blocker.close()

        assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE
        assert await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending") == 1
        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)
        assert result.to_queue == _NEW_QUEUE
        assert await _count_jobs(conn, schema, actor=_ACTOR, queue=abandoned, status="pending") == 0
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 3
        )


# ═══════════════════════════════════════════════════════════════════════════════
# Per-actor move lock lifetimes and cancellation.
# ═══════════════════════════════════════════════════════════════════════════════


class _GrantThenHangConn:
    """Delegating connection double whose blocking session lock grants then hangs."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    def is_closed(self) -> bool:
        return self._conn.is_closed()

    def get_server_pid(self) -> int:
        return self._conn.get_server_pid()

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def transaction(self) -> Any:
        return self._conn.transaction()

    async def fetchval(self, query: str, *args: object) -> object:
        if "pg_try_advisory_lock" in query:
            return False
        return await self._conn.fetchval(query, *args)

    async def execute(self, query: str, *args: object) -> str:
        if "pg_advisory_lock(" in query:
            result = await self._conn.execute(query, *args)
            await asyncio.Event().wait()
            return result
        return await self._conn.execute(query, *args)

    async def close(self) -> None:
        await self._conn.close()

    def terminate(self) -> None:
        self._conn.terminate()


class _GrantThenFailRestoreConn(_GrantThenHangConn):
    """Fail the lock-timeout restore after a real shared lock grant."""

    async def execute(self, query: str, *args: object) -> str:
        if "set_config('lock_timeout'" in query and args == ("0",):
            raise QueryCanceledError("injected post-grant lock-timeout restore failure")
        return await self._conn.execute(query, *args)


class _GrantThenQueryCanceledConn(_GrantThenHangConn):
    """Raise a server error after a real blocking shared session lock grant."""

    async def execute(self, query: str, *args: object) -> str:
        if "pg_advisory_lock_shared(" in query:
            await self._conn.execute(query, *args)
            raise QueryCanceledError("canceling statement due to statement timeout")
        return await super().execute(query, *args)


class _TryGrantThenQueryCanceledConn(_GrantThenHangConn):
    """Raise a server error after the try-tier session lock grant lands."""

    async def fetchval(self, query: str, *args: object) -> object:
        if "pg_try_advisory_lock" in query:
            granted = await self._conn.fetchval(query, *args)
            assert granted is True
            raise QueryCanceledError("canceling statement due to statement timeout")
        return await self._conn.fetchval(query, *args)


class TestMoveSerializationLock:
    """The per-actor move lock is bounded, cancellable, and compensated."""

    async def test_lock_timeout_refuses_session_and_caller_transaction_branches_without_writes(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_pool: asyncpg.Pool,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        key = actor_queue_move_lock_key(schema, _ACTOR)
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            acquired = await blocker.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key
            )
            assert acquired is True

            with pytest.raises(ActorMoveLockTimeoutError) as exc_info:
                await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=50)
            assert exc_info.value.actor == _ACTOR
            assert exc_info.value.timeout_ms == 50

            async with module_pg_pool.acquire() as pooled, pooled.transaction():
                with pytest.raises(ActorMoveLockTimeoutError):
                    await move_actor_queue(
                        pooled, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=50
                    )
                assert await pooled.fetchval("SELECT 1") == 1
        finally:
            if not blocker.is_closed():
                await blocker.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
                await blocker.close()

        assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 2
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 0
        )

    async def test_target_slot_timeout_refuses_without_writes_on_both_branches(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_pool: asyncpg.Pool,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The target queue's move slot is the purge rendezvous: a holder of
        its exclusive twin (a purge's removal decision, simulated here) fences
        the move on both branches, exactly like the per-actor lock does, with
        zero writes and a retry that then succeeds."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        slot_key = actor_queue_move_target_lock_key(schema, _NEW_QUEUE)
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            acquired = await blocker.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", slot_key
            )
            assert acquired is True

            with pytest.raises(ActorMoveLockTimeoutError) as exc_info:
                await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=50)
            assert exc_info.value.actor == _ACTOR
            assert exc_info.value.timeout_ms == 50
            assert exc_info.value.lock == "target-queue move"

            async with module_pg_pool.acquire() as pooled, pooled.transaction():
                with pytest.raises(ActorMoveLockTimeoutError) as pooled_exc_info:
                    await move_actor_queue(
                        pooled, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=50
                    )
                assert pooled_exc_info.value.lock == "target-queue move"
                assert await pooled.fetchval("SELECT 1") == 1
        finally:
            if not blocker.is_closed():
                await blocker.fetchval(
                    "SELECT pg_advisory_unlock(hashtextextended($1, 0))", slot_key
                )
                await blocker.close()

        assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 2
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 0
        )
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
            )
            == 0
        ), "the refusal must precede the carry, so no target queue row exists"

        # The contention was the only obstacle: once the holder releases, the
        # same move completes, proving the refusal leaked no lock or write.
        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)
        assert result.jobs_moved == 2
        assert await _stored_queue(conn, schema, _ACTOR) == _NEW_QUEUE

    async def test_teardown_releases_both_locks_when_cancelled_mid_release(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A cancellation landing while the teardown's first release is still
        running must not skip the second: each release re-raises a
        cancellation it absorbed, so the whole loop is one shielded unit and
        both session locks reach zero on every exit path. The work itself has
        already committed, so the caller sees a cancellation over a finished
        move and no lock survives it."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
        slot_key = actor_queue_move_target_lock_key(schema, _NEW_QUEUE)
        actor_key = actor_queue_move_lock_key(schema, _ACTOR)
        real_release = release_session_advisory_lock_bounded
        first_release_started = asyncio.Event()
        first_release_may_finish = asyncio.Event()

        async def _gated_release(
            conn_arg: object,
            lock_name: str,
            *,
            timeout_s: float | None = None,
            shared: bool = False,
            **_kwargs: object,
        ) -> AdvisoryUnlockResult:
            if lock_name == slot_key and not first_release_started.is_set():
                first_release_started.set()
                await first_release_may_finish.wait()
            return await real_release(
                conn_arg,  # pyright: ignore[reportArgumentType]  # Why: delegates to the real helper on this test's live connection.
                lock_name,
                timeout_s=timeout_s,
                shared=shared,
            )

        monkeypatch.setattr(
            "taskq.actor_config_ops.release_session_advisory_lock_bounded", _gated_release
        )

        monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
        task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            task = asyncio.create_task(move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema))
            await asyncio.wait_for(first_release_started.wait(), timeout=10.0)
            # The move's work is done and the teardown is parked inside its
            # first release; deliver the cancellation exactly there.
            assert await _stored_queue(monitor, schema, _ACTOR) == _NEW_QUEUE
            task.cancel()
            first_release_may_finish.set()

            with pytest.raises(asyncio.CancelledError):
                await task

            # Both keys back to zero holds: an exclusive try from another
            # session succeeds for each, which a leaked hold would refuse.
            for key in (slot_key, actor_key):
                acquired = await monitor.fetchval(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key
                )
                assert acquired is True, f"lock {key} leaked past the cancelled teardown"
                assert (
                    await monitor.fetchval(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))", key
                    )
                    is True
                )
        finally:
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
            first_release_may_finish.set()
            if not monitor.is_closed():
                await monitor.close()

    async def test_cancellation_while_waiting_on_move_lock_releases_cleanly(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        key = actor_queue_move_lock_key(schema, _ACTOR)
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            acquired = await blocker.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key
            )
            assert acquired is True
            move_pid = int(await conn.fetchval("SELECT pg_backend_pid()"))
            task = asyncio.create_task(
                move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=30000)
            )
            await wait_for_lock_waiter(
                blocker,
                query_fragment="pg_advisory_lock",
                pid=move_pid,
                timeout_s=5.0,
            )
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
            if not blocker.is_closed():
                await blocker.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
                await blocker.close()

        assert await _advisory_lock_count(conn) == 0
        assert await conn.fetchval("SELECT 1") == 1

    async def test_in_flight_session_lock_grant_is_compensated_on_cancellation(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        conn = clean_pg_conn
        key = actor_queue_move_lock_key(module_pg_schema.schema_name, _ACTOR)
        wrapper = _GrantThenHangConn(conn)
        monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
        task = asyncio.create_task(
            acquire_session_advisory_lock_bounded(wrapper, key, timeout_ms=30000)
        )
        try:

            async def _lock_granted() -> bool:
                count = await monitor.fetchval(
                    "SELECT count(*)::int FROM pg_locks "
                    "WHERE pid = $1 AND locktype = 'advisory' AND granted",
                    conn.get_server_pid(),
                )
                return int(count or 0) > 0

            await wait_for_condition(
                _lock_granted, description="the in-flight session lock grant to land"
            )
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
            if not monitor.is_closed():
                await monitor.close()

        assert await _advisory_lock_count(conn) == 0
        assert await conn.fetchval("SELECT 1") == 1

    async def test_shared_lock_post_grant_failure_compensates_in_shared_mode(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A post-grant error must not leave the shared target slot held.

        The contended acquire restores the caller's lock_timeout after the
        server grants its session lock. If that restore fails, compensation
        must use pg_advisory_unlock_shared; the exclusive unlock reports
        not_held while the shared hold survives on the reusable connection.
        """
        conn = clean_pg_conn
        key = actor_queue_move_target_lock_key(module_pg_schema.schema_name, _NEW_QUEUE)
        wrapper = _GrantThenFailRestoreConn(conn)
        monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
        acquired = False
        try:
            with pytest.raises(QueryCanceledError, match="post-grant"):
                await acquire_session_advisory_lock_bounded(
                    wrapper, key, timeout_ms=30_000, shared=True
                )

            acquired = bool(
                await monitor.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key)
            )
            if acquired:
                await monitor.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
            assert acquired, "the failed shared acquire leaked its target slot"
            assert await conn.fetchval("SELECT 1") == 1
        finally:
            if not acquired and not conn.is_closed():
                await conn.fetchval(
                    "SELECT pg_advisory_unlock_shared(hashtextextended($1, 0))", key
                )
            if not monitor.is_closed():
                await monitor.close()

    async def test_post_grant_query_cancel_does_not_leak_session_lock(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A contended acquire that grants the shared session lock then raises a
        non-timeout server error must compensate in shared mode."""
        conn = clean_pg_conn
        key = actor_queue_move_target_lock_key(module_pg_schema.schema_name, _NEW_QUEUE)
        wrapper = _GrantThenQueryCanceledConn(conn)
        monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
        monitor_holds = False
        try:
            with pytest.raises(QueryCanceledError):
                await acquire_session_advisory_lock_bounded(
                    wrapper, key, timeout_ms=30_000, shared=True
                )

            monitor_holds = bool(
                await monitor.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key)
            )
            assert monitor_holds, "post-grant QueryCanceledError leaked the shared session lock"
        finally:
            if monitor_holds:
                await monitor.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
            if not monitor.is_closed():
                await monitor.close()
        assert await conn.fetchval("SELECT 1") == 1

    async def test_try_acquire_post_grant_error_compensates(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A try-tier acquire that grants then raises must still compensate."""
        conn = clean_pg_conn
        key = actor_queue_move_lock_key(module_pg_schema.schema_name, _ACTOR)
        wrapper = _TryGrantThenQueryCanceledConn(conn)
        monitor = await asyncpg.connect(module_pg_schema.pg_dsn)
        monitor_holds = False
        try:
            with pytest.raises(QueryCanceledError):
                await acquire_session_advisory_lock_bounded(wrapper, key, timeout_ms=30_000)

            monitor_holds = bool(
                await monitor.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key)
            )
            assert monitor_holds, "post-grant try-acquire error leaked the session lock"
        finally:
            if monitor_holds:
                await monitor.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
            if not monitor.is_closed():
                await monitor.close()
        assert await conn.fetchval("SELECT 1") == 1

    async def test_cancellation_mid_drain_releases_lock_and_keeps_committed_batches(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        job_rows = await conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE actor = $1 ORDER BY id', _ACTOR
        )
        assert len(job_rows) == 2
        parked_id = job_rows[1]["id"]
        move_pid = int(await conn.fetchval("SELECT pg_backend_pid()"))
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            await blocker.execute("BEGIN")
            await blocker.execute(
                f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE', parked_id
            )
            task = asyncio.create_task(
                move_actor_queue(
                    conn,
                    _ACTOR,
                    _NEW_QUEUE,
                    schema=schema,
                    batch_size=1,
                    statement_timeout_ms=5000,
                )
            )
            await wait_for_lock_waiter(
                blocker,
                query_fragment=["WITH matching AS MATERIALIZED", "SET queue = $3"],
                pid=move_pid,
                timeout_s=10.0,
            )
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await blocker.execute("ROLLBACK")
        finally:
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
            if not blocker.is_closed():
                await blocker.close()

        assert await _advisory_lock_count(conn) == 0
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 1
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 1
        )
        assert await _stored_queue(conn, schema, _ACTOR) == _OLD_QUEUE
        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema, batch_size=1)
        assert result.jobs_moved == 1
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 2
        )
