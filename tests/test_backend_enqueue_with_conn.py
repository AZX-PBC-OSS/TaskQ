"""Tests for Backend.enqueue_with_conn and supports_transactional_simulation.

Covers:
- In-memory: enqueue_with_conn delegates to enqueue and returns structurally
  identical results.
- In-memory: supports_transactional_simulation is True on InMemoryBackend.
- PostgresBackend: supports_transactional_simulation is False.
- Backend Protocol: enqueue_with_conn is part of the protocol surface.
- PG integration tests (smoke-level) are marked with pytest.mark.integration.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import ConcurrentConnectionError, JobsClient, SubJobEnqueuer, TaskQ, actor
from taskq.backend._protocol import JobRow
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.constants import require_schema, wake_channel
from taskq.exceptions import (
    IdempotencyKeyActorMismatchError,
    MaxPendingExceededError,
    SingletonCollisionError,
    TaskQError,
)
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema, _open_pg_backend_on_schema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args

_START = datetime(2025, 1, 1, tzinfo=UTC)


# ── supports_transactional_simulation ────────────────────────────────────


class TestSupportsTransactionalSimulation:
    """Verify the ClassVar value on each backend class."""

    def test_in_memory_is_true(self) -> None:
        assert InMemoryBackend.supports_transactional_simulation is True

    def test_pg_is_false(self) -> None:
        from taskq.backend.postgres import PostgresBackend

        assert PostgresBackend.supports_transactional_simulation is False

    def test_backend_protocol_default_is_false(self) -> None:
        from taskq.backend._protocol import Backend

        assert Backend.supports_transactional_simulation is False


# ── In-memory: enqueue_with_conn delegates to enqueue ────────────────────


class TestInMemoryEnqueueWithConn:
    """InMemoryBackend.enqueue_with_conn delegates to enqueue."""

    async def test_enqueue_with_conn_inserts_row(self) -> None:
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        args = make_enqueue_args(scheduled_at=_START)

        row = await backend.enqueue_with_conn(None, args)

        assert isinstance(row, JobRow)
        assert row.id == args.id
        stored = await backend.get(args.id)
        assert stored is not None
        assert stored.id == args.id

    async def test_enqueue_with_conn_matches_enqueue(self) -> None:
        clock = FakeClock(_START)
        backend1 = InMemoryBackend(clock=clock)
        backend2 = InMemoryBackend(clock=clock)
        args1 = make_enqueue_args(scheduled_at=_START)
        args2 = make_enqueue_args(
            actor=args1.actor,
            queue=args1.queue,
            scheduled_at=_START,
        )

        row_via_conn = await backend1.enqueue_with_conn(None, args1)
        row_via_enq = await backend2.enqueue(args2)

        assert row_via_conn.actor == row_via_enq.actor
        assert row_via_conn.queue == row_via_enq.queue
        assert row_via_conn.status == row_via_enq.status
        assert row_via_conn.payload == row_via_enq.payload

    async def test_enqueue_with_conn_idempotency_dedup(self) -> None:
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        args1 = make_enqueue_args(idempotency_key="k1", scheduled_at=_START)
        args2 = make_enqueue_args(idempotency_key="k1", scheduled_at=_START)

        row1 = await backend.enqueue_with_conn(None, args1)
        row2 = await backend.enqueue_with_conn(None, args2)

        assert row2.id == row1.id

    async def test_enqueue_autonomous_still_works(self) -> None:
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        args = make_enqueue_args(scheduled_at=_START)

        row = await backend.enqueue(args)

        assert isinstance(row, JobRow)
        assert row.id == args.id

    async def test_enqueue_accepts_acquire_timeout_as_noop(self) -> None:
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        args = make_enqueue_args(scheduled_at=_START)

        row = await backend.enqueue(args, acquire_timeout=1.5)

        assert row.id == args.id

    @pytest.mark.parametrize(
        "acquire_timeout",
        [0, -1.0, float("inf"), float("nan"), True, False],
        ids=["zero", "negative", "inf", "nan", "true", "false"],
    )
    async def test_enqueue_rejects_invalid_acquire_timeout(self, acquire_timeout: object) -> None:
        backend = InMemoryBackend(clock=FakeClock(_START))
        args = make_enqueue_args(scheduled_at=_START)

        with pytest.raises(ValueError, match="acquire_timeout"):
            await backend.enqueue(
                args,
                acquire_timeout=acquire_timeout,  # type: ignore[arg-type]  # Why: invalid runtime inputs are the boundary contract under test.
            )
        assert await backend.get(args.id) is None


# ── PG integration: enqueue_with_conn uses supplied conn ──────────────────


class TestPGEnqueueWithConn:
    """PostgresBackend.enqueue_with_conn integration tests (smoke-level)."""

    pytestmark = pytest.mark.integration

    async def test_enqueue_with_conn_uses_supplied_conn(
        self,
        clean_pg_conn: object,
        module_pg_schema: object,
    ) -> None:
        """enqueue_with_conn on a real PG connection inserts a row and it persists."""
        pg_schema: ModulePgSchema = module_pg_schema  # type: ignore[assignment]
        stack, _deps, backend = await _open_pg_backend_on_schema(
            pg_schema.pg_dsn,
            pg_schema.schema_name,
        )
        try:
            args = make_enqueue_args()
            async with clean_pg_conn.transaction():  # type: ignore[union-attr]
                row = await backend.enqueue_with_conn(clean_pg_conn, args)
            assert row.id == args.id
            # Verify the row persisted after commit
            stored = await backend.get(args.id)
            assert stored is not None
            assert stored.id == args.id
        finally:
            await stack.aclose()

    async def test_enqueue_with_conn_rolls_back_on_caller_rollback(
        self,
        clean_pg_conn: object,
        module_pg_schema: object,
    ) -> None:
        """enqueue_with_conn inside a rolled-back transaction leaves no row."""
        pg_schema: ModulePgSchema = module_pg_schema  # type: ignore[assignment]
        stack, _deps, backend = await _open_pg_backend_on_schema(
            pg_schema.pg_dsn,
            pg_schema.schema_name,
        )
        try:
            args = make_enqueue_args()
            try:
                async with clean_pg_conn.transaction():  # type: ignore[union-attr]
                    row = await backend.enqueue_with_conn(clean_pg_conn, args)
                    assert row.id == args.id
                    raise RuntimeError("simulated rollback")
            except RuntimeError:
                pass
            # Verify the row was not persisted (rolled back)
            stored = await backend.get(args.id)
            assert stored is None
        finally:
            await stack.aclose()


# ── Client enqueue(..., connection=...) real-PostgreSQL integration ──────


class _OrderPayload(BaseModel):
    order_id: str


@actor(name="tx_enqueue_order_actor")
async def _tx_order_actor(_payload: _OrderPayload) -> None:
    pass


@actor(name="tx_enqueue_other_actor")
async def _tx_other_actor(_payload: _OrderPayload) -> None:
    pass


@actor(name="tx_enqueue_unique_actor", unique_for=timedelta(minutes=5))
async def _tx_unique_actor(_payload: _OrderPayload) -> None:
    pass


@actor(name="tx_enqueue_singleton_actor", singleton=True)
async def _tx_singleton_actor(_payload: _OrderPayload) -> None:
    pass


@actor(name="tx_enqueue_capped_actor", max_pending=1)
async def _tx_capped_actor(_payload: _OrderPayload) -> None:
    pass


_WAKE_TIMEOUT_S = 5.0


class _WakeTap:
    """Deterministic recorder for wake-channel NOTIFY payloads."""

    def __init__(self) -> None:
        self.payloads: list[str] = []
        self._queue: asyncio.Queue[str] = asyncio.Queue()

    def on_notify(
        self,
        _conn: asyncpg.Connection | asyncpg.pool.PoolConnectionProxy,
        _pid: int,
        _channel: str,
        payload: str,
    ) -> None:
        self.payloads.append(payload)
        self._queue.put_nowait(payload)

    async def wait_for(self, expected: str) -> None:
        async with asyncio.timeout(_WAKE_TIMEOUT_S):
            while True:
                item = await self._queue.get()
                if item == expected:
                    return


async def _insert_domain_order(conn: asyncpg.Connection, schema: str, order_id: str) -> None:
    safe_schema = require_schema(schema)
    await conn.execute(
        f'INSERT INTO "{safe_schema}".tx_enqueue_orders (order_id) VALUES ($1)',  # noqa: S608  # Why: schema is validated by require_schema; table name is a fixed literal.
        order_id,
    )


async def _count_domain_order(conn: asyncpg.Connection, schema: str, order_id: str) -> int:
    safe_schema = require_schema(schema)
    count = await conn.fetchval(
        f'SELECT count(*) FROM "{safe_schema}".tx_enqueue_orders WHERE order_id = $1',  # noqa: S608  # Why: schema is validated by require_schema; table name is a fixed literal.
        order_id,
    )
    return int(count)


class TestClientEnqueueWithConnectionIntegration:
    """End-to-end PostgreSQL contracts for JobsClient.enqueue / TaskQ.enqueue
    with a caller-supplied ``connection=``."""

    pytestmark = pytest.mark.integration

    async def test_atomic_commit_with_domain_row_and_post_commit_wake_notify(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Domain write and job enqueue commit atomically via TaskQ.enqueue(..., connection=...),
        and wake NOTIFY is delivered only after COMMIT."""
        schema = require_schema(module_pg_schema.schema_name)
        channel = wake_channel(schema)
        queue_name = "tx_commit_queue"
        sentinel = "tx_commit_sentinel"
        domain_table = f'"{schema}".tx_enqueue_orders'

        listener = await asyncpg.connect(module_pg_schema.pg_dsn)
        observer = await asyncpg.connect(module_pg_schema.pg_dsn)
        tap = _WakeTap()
        try:
            await observer.execute(
                f"CREATE TABLE IF NOT EXISTS {domain_table} (order_id TEXT PRIMARY KEY)"
            )
            await observer.execute(f"TRUNCATE TABLE {domain_table}")
            await listener.add_listener(channel, tap.on_notify)

            async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
                async with clean_pg_conn.transaction():
                    await _insert_domain_order(clean_pg_conn, schema, "ord-commit-1")
                    handle = await tq.enqueue(
                        _tx_order_actor,
                        _OrderPayload(order_id="ord-commit-1"),
                        queue=queue_name,
                        connection=clean_pg_conn,
                    )
                    assert handle.was_existing is False

                    # Before COMMIT: neither row is visible to an independent connection
                    # and no wake NOTIFY for queue_name has been delivered.
                    assert await _count_domain_order(observer, schema, "ord-commit-1") == 0
                    assert await tq.get(handle.job_id) is None

                    await observer.execute("SELECT pg_notify($1, $2)", channel, sentinel)
                    await tap.wait_for(sentinel)
                    assert queue_name not in tap.payloads

                # After COMMIT: wake NOTIFY arrives and both rows are visible.
                await tap.wait_for(queue_name)
                assert await _count_domain_order(observer, schema, "ord-commit-1") == 1
                persisted = await tq.get(handle.job_id)
                assert persisted is not None
                assert persisted.job_id == handle.job_id
                assert persisted.row.queue == queue_name
        finally:
            await listener.close()
            await observer.execute(f"DROP TABLE IF EXISTS {domain_table}")
            await observer.close()

    async def test_rollback_discards_domain_and_job_rows_with_zero_wake_notify(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Rolling back the caller transaction discards both the domain row and
        the enqueued job row, and emits zero wake notifications."""
        schema = require_schema(module_pg_schema.schema_name)
        channel = wake_channel(schema)
        queue_name = "tx_rollback_queue"
        sentinel = "tx_rollback_sentinel"
        domain_table = f'"{schema}".tx_enqueue_orders'

        listener = await asyncpg.connect(module_pg_schema.pg_dsn)
        observer = await asyncpg.connect(module_pg_schema.pg_dsn)
        tap = _WakeTap()
        try:
            await observer.execute(
                f"CREATE TABLE IF NOT EXISTS {domain_table} (order_id TEXT PRIMARY KEY)"
            )
            await observer.execute(f"TRUNCATE TABLE {domain_table}")
            await listener.add_listener(channel, tap.on_notify)

            async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
                enqueued_job_id = None
                with pytest.raises(RuntimeError, match="abort caller transaction"):
                    async with clean_pg_conn.transaction():
                        await _insert_domain_order(clean_pg_conn, schema, "ord-rollback-1")
                        handle = await tq.enqueue(
                            _tx_order_actor,
                            _OrderPayload(order_id="ord-rollback-1"),
                            queue=queue_name,
                            connection=clean_pg_conn,
                        )
                        enqueued_job_id = handle.job_id
                        raise RuntimeError("abort caller transaction")

                assert enqueued_job_id is not None
                # Flush NOTIFY delivery deterministically via a committed sentinel on observer.
                await observer.execute("SELECT pg_notify($1, $2)", channel, sentinel)
                await tap.wait_for(sentinel)
                assert queue_name not in tap.payloads

                assert await _count_domain_order(observer, schema, "ord-rollback-1") == 0
                assert await tq.get(enqueued_job_id) is None
        finally:
            await listener.close()
            await observer.execute(f"DROP TABLE IF EXISTS {domain_table}")
            await observer.close()

    async def test_idempotency_dedup_and_cross_actor_mismatch_preserve_outer_transaction(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Same-actor idempotency_key dedups inside the caller transaction
        (was_existing=True), and a cross-actor mismatch raises
        IdempotencyKeyActorMismatchError without aborting the outer transaction."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn,
            module_pg_schema.schema_name,
        )
        try:
            client = JobsClient(backend)
            async with clean_pg_conn.transaction():
                first = await client.enqueue(
                    _tx_order_actor,
                    _OrderPayload(order_id="ord-idem-1"),
                    idempotency_key="tx-idem-shared-key",
                    connection=clean_pg_conn,
                )
                dup = await client.enqueue(
                    _tx_order_actor,
                    _OrderPayload(order_id="ord-idem-1"),
                    idempotency_key="tx-idem-shared-key",
                    connection=clean_pg_conn,
                )
                assert first.was_existing is False
                assert dup.was_existing is True
                assert dup.job_id == first.job_id

                with pytest.raises(IdempotencyKeyActorMismatchError) as exc_info:
                    await client.enqueue(
                        _tx_other_actor,
                        _OrderPayload(order_id="ord-idem-1"),
                        idempotency_key="tx-idem-shared-key",
                        connection=clean_pg_conn,
                    )
                assert exc_info.value.actor == _tx_other_actor.name
                assert exc_info.value.existing_actor == _tx_order_actor.name
                assert exc_info.value.existing_job_id == first.job_id

                # Outer transaction remains usable after catching the mismatch refusal.
                assert await clean_pg_conn.fetchval("SELECT 1") == 1

            persisted = await backend.get(first.job_id)
            assert persisted is not None
            assert persisted.id == first.job_id
        finally:
            await stack.aclose()

    async def test_unique_for_uncommitted_dedup_and_singleton_savepoint_rollback(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """unique_for deduplicates against an uncommitted row in the same caller
        transaction, and a SingletonCollisionError triggered on the unique index
        rolls back only its savepoint without poisoning the outer transaction."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn,
            module_pg_schema.schema_name,
        )
        try:
            client = JobsClient(backend)

            # Part 1: unique_for dedup against uncommitted row in same transaction.
            async with clean_pg_conn.transaction():
                first = await client.enqueue(
                    _tx_unique_actor,
                    _OrderPayload(order_id="u-1"),
                    identity_key="entity-tx-1",
                    connection=clean_pg_conn,
                )
                second = await client.enqueue(
                    _tx_unique_actor,
                    _OrderPayload(order_id="u-1"),
                    identity_key="entity-tx-1",
                    connection=clean_pg_conn,
                )
                assert first.was_existing is False
                assert second.was_existing is True
                assert second.job_id == first.job_id

            stored_unique = await backend.get(first.job_id)
            assert stored_unique is not None

            # Part 2: SingletonCollisionError via savepoint rollback on jobs_singleton_uniq.
            # REPEATABLE READ freezes clean_pg_conn's snapshot before the competing commit so
            # the preflight SELECT sees nothing and the INSERT inside the savepoint hits the
            # unique index directly, exercising savepoint rollback without poisoning outer tx.
            async with clean_pg_conn.transaction(isolation="repeatable_read"):
                assert await clean_pg_conn.fetchval("SELECT 1") == 1
                committed_singleton = await client.enqueue(
                    _tx_singleton_actor,
                    _OrderPayload(order_id="s-winner"),
                )
                assert committed_singleton.was_existing is False

                with pytest.raises(SingletonCollisionError) as exc_info:
                    await client.enqueue(
                        _tx_singleton_actor,
                        _OrderPayload(order_id="s-loser"),
                        connection=clean_pg_conn,
                    )
                assert exc_info.value.actor == _tx_singleton_actor.name
                assert exc_info.value.blocking_job_id is None

                # Outer transaction is still healthy and can continue writing.
                assert await clean_pg_conn.fetchval("SELECT 1") == 1
                follow_up = await client.enqueue(
                    _tx_order_actor,
                    _OrderPayload(order_id="after-singleton-savepoint"),
                    connection=clean_pg_conn,
                )

            assert await backend.get(follow_up.job_id) is not None
        finally:
            await stack.aclose()

    async def test_bare_connection_succeeds_for_plain_and_max_pending_actors(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Passing a bare asyncpg.Connection (not in a transaction) works for
        both plain and max_pending-capped actors and leaves no dangling transaction."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn,
            module_pg_schema.schema_name,
        )
        try:
            client = JobsClient(backend)
            assert not clean_pg_conn.is_in_transaction()

            plain = await client.enqueue(
                _tx_order_actor,
                _OrderPayload(order_id="bare-plain"),
                connection=clean_pg_conn,
            )
            assert not clean_pg_conn.is_in_transaction()
            assert await backend.get(plain.job_id) is not None

            capped = await client.enqueue(
                _tx_capped_actor,
                _OrderPayload(order_id="bare-capped-1"),
                connection=clean_pg_conn,
            )
            assert not clean_pg_conn.is_in_transaction()
            assert await backend.get(capped.job_id) is not None

            with pytest.raises(MaxPendingExceededError) as exc_info:
                await client.enqueue(
                    _tx_capped_actor,
                    _OrderPayload(order_id="bare-capped-2"),
                    connection=clean_pg_conn,
                )
            assert exc_info.value.actor == _tx_capped_actor.name
            assert exc_info.value.max_pending == 1
            assert not clean_pg_conn.is_in_transaction()
        finally:
            await stack.aclose()

    async def test_concurrent_enqueue_on_same_connection_refuses_without_stranding_transaction(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Overlapping ``enqueue(..., connection=conn)`` calls on one connection
        refuse cleanly with a typed ``TaskQError`` instead of letting asyncpg
        raise ``InterfaceError`` and strand the caller's open transaction."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn,
            module_pg_schema.schema_name,
        )
        try:
            client = JobsClient(backend)
            async with clean_pg_conn.transaction():
                results = await asyncio.gather(
                    *(
                        client.enqueue(
                            _tx_order_actor,
                            _OrderPayload(order_id=f"concurrent-{i}"),
                            connection=clean_pg_conn,
                        )
                        for i in range(5)
                    ),
                    return_exceptions=True,
                )

            assert not clean_pg_conn.is_in_transaction()
            succeeded = [r for r in results if not isinstance(r, BaseException)]
            errors = [r for r in results if isinstance(r, BaseException)]
            assert len(succeeded) >= 1
            assert len(errors) >= 1
            assert all(isinstance(err, TaskQError) for err in errors), (
                f"expected typed TaskQError refusals, got {errors!r}"
            )
            assert not any(isinstance(err, asyncpg.InterfaceError) for err in errors)
            for handle in succeeded:
                assert await backend.get(handle.job_id) is not None
        finally:
            await stack.aclose()

    async def _assert_one_wins_one_refused[T](
        self, results: list[T | BaseException]
    ) -> tuple[T, ConcurrentConnectionError]:
        """Exactly one overlapping write won and the other refused with
        ``ConcurrentConnectionError``: the guard registers the connection
        synchronously before the winner's first backend round trip
        suspends, so a second overlap can only be refused, never missed
        and never raced into asyncpg's ``InterfaceError``."""
        errors = [r for r in results if isinstance(r, BaseException)]
        successes = [r for r in results if not isinstance(r, BaseException)]
        assert len(successes) == 1, f"expected exactly one winning write, got {results!r}"
        assert len(errors) == 1, f"expected exactly one refusal, got {results!r}"
        assert isinstance(errors[0], ConcurrentConnectionError), f"got {errors[0]!r}"
        return successes[0], errors[0]

    async def test_concurrent_enqueue_batch_on_same_connection_refuses(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Overlapping ``enqueue_batch(..., connection=conn)`` calls: one
        batch lands, the other refuses with ``ConcurrentConnectionError``."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn, module_pg_schema.schema_name
        )
        try:
            client = JobsClient(backend)
            async with clean_pg_conn.transaction():
                results = await asyncio.gather(
                    client.enqueue_batch(
                        [
                            EnqueueItem(
                                actor_ref=_tx_order_actor, payload=_OrderPayload(order_id=f"cb-{i}")
                            )
                            for i in range(2)
                        ],
                        connection=clean_pg_conn,
                    ),
                    client.enqueue_batch(
                        [
                            EnqueueItem(
                                actor_ref=_tx_order_actor,
                                payload=_OrderPayload(order_id=f"cb2-{i}"),
                            )
                            for i in range(2)
                        ],
                        connection=clean_pg_conn,
                    ),
                    return_exceptions=True,
                )

            assert not clean_pg_conn.is_in_transaction()
            winner, _ = await self._assert_one_wins_one_refused(results)
            for handle in winner.job_handles:
                assert await backend.get(handle.job_id) is not None
        finally:
            await stack.aclose()

    async def test_concurrent_enqueue_batch_streaming_on_same_connection_refuses(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Overlapping ``enqueue_batch_streaming(..., connection=conn)`` calls:
        one stream drains, the other refuses with ``ConcurrentConnectionError``."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn, module_pg_schema.schema_name
        )
        try:
            client = JobsClient(backend)
            async with clean_pg_conn.transaction():
                results = await asyncio.gather(
                    client.enqueue_batch_streaming(
                        (
                            EnqueueItem(
                                actor_ref=_tx_order_actor, payload=_OrderPayload(order_id=f"cs-{i}")
                            )
                            for i in range(3)
                        ),
                        connection=clean_pg_conn,
                    ),
                    client.enqueue_batch_streaming(
                        (
                            EnqueueItem(
                                actor_ref=_tx_order_actor,
                                payload=_OrderPayload(order_id=f"cs2-{i}"),
                            )
                            for i in range(3)
                        ),
                        connection=clean_pg_conn,
                    ),
                    return_exceptions=True,
                )

            assert not clean_pg_conn.is_in_transaction()
            winner, _ = await self._assert_one_wins_one_refused(results)
            assert len(winner.job_handles) == 3
        finally:
            await stack.aclose()

    async def test_concurrent_enqueue_batch_fast_on_same_connection_refuses(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Overlapping ``enqueue_batch_fast(..., connection=conn)`` calls: one
        COPY lands, the other refuses with ``ConcurrentConnectionError``."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn, module_pg_schema.schema_name
        )
        try:
            client = JobsClient(backend)
            async with clean_pg_conn.transaction():
                results = await asyncio.gather(
                    client.enqueue_batch_fast(
                        [
                            EnqueueItem(
                                actor_ref=_tx_order_actor, payload=_OrderPayload(order_id=f"cf-{i}")
                            )
                            for i in range(2)
                        ],
                        connection=clean_pg_conn,
                    ),
                    client.enqueue_batch_fast(
                        [
                            EnqueueItem(
                                actor_ref=_tx_order_actor,
                                payload=_OrderPayload(order_id=f"cf2-{i}"),
                            )
                            for i in range(2)
                        ],
                        connection=clean_pg_conn,
                    ),
                    return_exceptions=True,
                )

            assert not clean_pg_conn.is_in_transaction()
            winner, _ = await self._assert_one_wins_one_refused(results)
            assert winner == 2
        finally:
            await stack.aclose()

    async def test_concurrent_sub_job_enqueuer_enqueue_on_same_connection_refuses(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Overlapping ``SubJobEnqueuer.enqueue(..., connection=conn)`` calls:
        one child lands, the other refuses with ``ConcurrentConnectionError``."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn, module_pg_schema.schema_name
        )
        try:
            enqueuer = SubJobEnqueuer(None, None, backend)
            async with clean_pg_conn.transaction():
                results = await asyncio.gather(
                    enqueuer.enqueue(
                        _tx_order_actor,
                        _OrderPayload(order_id="sub-concurrent-1"),
                        connection=clean_pg_conn,
                    ),
                    enqueuer.enqueue(
                        _tx_order_actor,
                        _OrderPayload(order_id="sub-concurrent-2"),
                        connection=clean_pg_conn,
                    ),
                    return_exceptions=True,
                )

            assert not clean_pg_conn.is_in_transaction()
            winner, _ = await self._assert_one_wins_one_refused(results)
            assert await backend.get(winner.job_id) is not None
        finally:
            await stack.aclose()

    @pytest.mark.parametrize("managed", [False, True], ids=["plain", "managed"])
    async def test_concurrent_sub_job_enqueuer_enqueue_batch_on_same_connection_refuses(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        managed: bool,
    ) -> None:
        """Overlapping plain and managed sub-job batches on one connection:
        one batch lands, the other refuses with ``ConcurrentConnectionError``."""
        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn, module_pg_schema.schema_name
        )
        try:
            enqueuer = SubJobEnqueuer(None, None, backend)
            async with clean_pg_conn.transaction():
                results = await asyncio.gather(
                    enqueuer.enqueue_batch(
                        [
                            EnqueueItem(
                                actor_ref=_tx_order_actor, payload=_OrderPayload(order_id=f"sb-{i}")
                            )
                            for i in range(2)
                        ],
                        connection=clean_pg_conn,
                        failure_policy=AbortBatchAfter(2) if managed else None,
                    ),
                    enqueuer.enqueue_batch(
                        [
                            EnqueueItem(
                                actor_ref=_tx_order_actor,
                                payload=_OrderPayload(order_id=f"sb2-{i}"),
                            )
                            for i in range(2)
                        ],
                        connection=clean_pg_conn,
                        failure_policy=AbortBatchAfter(2) if managed else None,
                    ),
                    return_exceptions=True,
                )

            assert not clean_pg_conn.is_in_transaction()
            winner, _ = await self._assert_one_wins_one_refused(results)
            for handle in winner.item_handles:
                assert await backend.get(handle.job_id) is not None
        finally:
            await stack.aclose()

    async def test_client_enqueue_refuses_while_workflow_emit_holds_the_connection(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """An enqueue racing a workflow emit on one connection is refused:
        the in-flight registry is shared across both surfaces, so an
        ``EmitTransactionError``-holding emit and a ``ConcurrentConnectionError``
        -raising enqueue guard the same connection, not two registries that
        could each admit their own side of an overlap."""
        from taskq.workflows._emit import caller_conn_guard

        stack, _deps, backend = await _open_pg_backend_on_schema(
            module_pg_schema.pg_dsn, module_pg_schema.schema_name
        )
        try:
            client = JobsClient(backend)
            async with caller_conn_guard(clean_pg_conn):
                with pytest.raises(ConcurrentConnectionError):
                    await client.enqueue(
                        _tx_order_actor,
                        _OrderPayload(order_id="cross-surface"),
                        connection=clean_pg_conn,
                    )
            # The refused write left no row and no transaction state; the
            # connection is usable again once the emit released it.
            assert not clean_pg_conn.is_in_transaction()
            follow_up = await client.enqueue(
                _tx_order_actor,
                _OrderPayload(order_id="cross-surface-after"),
                connection=clean_pg_conn,
            )
            assert await backend.get(follow_up.job_id) is not None
        finally:
            await stack.aclose()
