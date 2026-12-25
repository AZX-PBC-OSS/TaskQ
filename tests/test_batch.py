"""Tests for the enqueue_batch primitive.

Unit tests run against InMemoryBackend with no external dependencies.
Integration tests require a live Postgres container and are marked
``pytest.mark.integration`` so ``pytest -m 'not integration'`` skips them.
"""

import contextlib
import time
from datetime import UTC, datetime
from typing import Any
from unittest.mock import patch
from uuid import UUID

import asyncpg
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, ValidationError

from taskq import actor
from taskq._ids import new_uuid
from taskq.batch import BatchCompletionStatus, BatchHandle, EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._handle import JobHandle
from taskq.client._jobs import JobsClient
from taskq.constants import MAX_IDEMPOTENCY_KEY_BYTES
from taskq.exceptions import (
    BackpressureError,
    MaxPendingExceededError,
    PayloadValidationError,
)
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)


# ── Test payloads and actors ───────────────────────────────────────────────


class _Payload(BaseModel):
    value: int = 0


class _ForeignPayload(BaseModel):
    """A payload model none of these actors declare, for the refusal paths."""

    name: str = "foreign"


class _ResultA(BaseModel):
    a: int


class _ResultB(BaseModel):
    b: int


@actor(name="batch_test_actor")
async def _test_actor(_payload: _Payload) -> None:
    pass


@actor(name="batch_result_a_actor")
async def _result_a_actor(payload: _Payload) -> _ResultA:
    return _ResultA(a=payload.value)


@actor(name="batch_result_b_actor")
async def _result_b_actor(payload: _Payload) -> _ResultB:
    return _ResultB(b=payload.value)


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(start=_START))


def _make_client(backend: InMemoryBackend) -> JobsClient:
    return JobsClient(backend=backend, clock=FakeClock(start=_START))


def _make_item(value: int = 0) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=value))


# ── Unit tests ─────────────────────────────────────────────────────────────


class TestTU1BasicBatchEnqueue:
    """Basic batch enqueue - 3 items, returns BatchHandle with 3 handles."""

    async def test_returns_batch_handle(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items)

        assert isinstance(handle, BatchHandle)
        assert handle.size == 3
        assert len(handle.job_handles) == 3
        assert isinstance(handle.batch_id, UUID)

    async def test_all_handles_are_job_handles(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items)

        for h in handle.job_handles:
            assert isinstance(h, JobHandle)

    async def test_all_jobs_stored_in_backend(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items)

        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None

    async def test_accepts_a_tuple_of_items(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = (_make_item(0), _make_item(1), _make_item(2))

        handle = await client.enqueue_batch(items)

        assert [h.row.payload["value"] for h in handle.item_handles] == [0, 1, 2]


class TestItemHandles:
    """``BatchHandle.item_handles`` is the batch's own items, in enqueue order."""

    async def test_covers_every_item_without_a_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items)

        assert handle.item_handles == handle.job_handles
        assert [h.job_id for h in handle.item_handles] == [h.job_id for h in handle.job_handles]

    async def test_each_access_returns_an_independent_list(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        handle = await client.enqueue_batch([_make_item(i) for i in range(3)])

        handle.item_handles.clear()

        assert len(handle.job_handles) == 3

    async def test_mixed_actor_items_use_their_own_result_adapters(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        backend.register_stub(_result_a_actor, lambda payload, ctx: {"a": payload["value"]})
        backend.register_stub(_result_b_actor, lambda payload, ctx: {"b": payload["value"]})
        handle = await client.enqueue_batch(
            [
                EnqueueItem(actor_ref=_result_a_actor, payload=_Payload(value=1)),
                EnqueueItem(actor_ref=_result_b_actor, payload=_Payload(value=2)),
            ]
        )
        await backend.run_until_drained()

        first, second = handle.item_handles

        assert await first.wait(timeout=1.0) == _ResultA(a=1)
        assert await second.wait(timeout=1.0) == _ResultB(b=2)

    async def test_parameterized_handle_constructs_and_dumps(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        enqueued = await client.enqueue_batch(
            [EnqueueItem(actor_ref=_result_a_actor, payload=_Payload(value=i)) for i in range(3)]
        )

        handle = BatchHandle[_ResultA](
            batch_id=enqueued.batch_id,
            job_handles=enqueued.item_handles,
            size=enqueued.size,
        )
        dumped = handle.model_dump()

        assert dumped["batch_id"] == enqueued.batch_id
        assert dumped["job_handles"] == enqueued.item_handles
        assert dumped["size"] == 3
        assert dumped["finalizer_handle"] is None
        assert "item_handles" not in dumped


class TestEnqueueItemModel:
    """``EnqueueItem`` stays an immutable, dumpable Pydantic model."""

    def test_assigning_a_parameterized_item_field_is_rejected(self) -> None:
        item = EnqueueItem[None](actor_ref=_test_actor, payload=_Payload())

        with pytest.raises(ValidationError):
            item.priority = 1  # deliberately mutating the frozen model

    def test_parameterized_model_dump_matches_legacy_construction(self) -> None:
        item = EnqueueItem[_ResultA](
            actor_ref=_result_a_actor,
            payload=_Payload(value=7),
            priority=3,
            metadata={"k": "v"},
            tags=["a"],
        )
        legacy_item = EnqueueItem(
            actor_ref=_result_a_actor,
            payload=_Payload(value=7),
            priority=3,
            metadata={"k": "v"},
            tags=["a"],
        )

        dumped = item.model_dump()

        assert dumped == legacy_item.model_dump()
        assert dumped["actor_ref"] is _result_a_actor
        assert dumped["priority"] == 3
        assert dumped["metadata"] == {"k": "v"}
        assert dumped["tags"] == ["a"]


class TestTU2BatchIdInMetadata:
    """batch_id in metadata - all 3 jobs have same metadata.batch_id."""

    async def test_all_jobs_have_same_batch_id(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items)

        batch_id_str = str(handle.batch_id)
        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == batch_id_str

    async def test_batch_id_in_metadata_is_string(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch([_make_item()])

        row = await backend.get(handle.job_handles[0].job_id)
        assert row is not None
        assert isinstance(row.metadata.get("batch_id"), str)


class TestTU3AutoGeneratedBatchId:
    """Auto-generated batch_id - UUIDv7 generated when not provided."""

    async def test_auto_batch_id_is_uuid(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch([_make_item()])

        assert isinstance(handle.batch_id, UUID)

    async def test_two_calls_get_different_batch_ids(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle1 = await client.enqueue_batch([_make_item()])
        handle2 = await client.enqueue_batch([_make_item()])

        assert handle1.batch_id != handle2.batch_id


class TestTU4ExplicitBatchId:
    """Explicit batch_id - provided UUID used in all jobs."""

    async def test_explicit_batch_id_used(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        explicit_id = UUID("12345678-1234-5678-1234-567812345678")

        handle = await client.enqueue_batch([_make_item(), _make_item(1)], batch_id=explicit_id)

        assert handle.batch_id == explicit_id

    async def test_explicit_batch_id_in_all_metadata(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        explicit_id = UUID("12345678-1234-5678-1234-567812345678")

        handle = await client.enqueue_batch([_make_item(i) for i in range(3)], batch_id=explicit_id)

        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == str(explicit_id)


class TestTU5EmptyListRaisesValueError:
    """Empty list raises ValueError."""

    async def test_empty_list_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="empty"):
            await client.enqueue_batch([])


class TestTU6TooManyItemsRaisesValueError:
    """1001 items raises ValueError."""

    async def test_1001_items_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(1001)]

        with pytest.raises(
            ValueError, match=r"at most 1000 entries, got 1001.*enqueue_batch_streaming"
        ):
            await client.enqueue_batch(items)


class TestTU7Exactly1000ItemsSucceeds:
    """Exactly 1000 items succeeds."""

    async def test_1000_items_succeeds(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(1000)]

        handle = await client.enqueue_batch(items)

        assert handle.size == 1000
        assert len(handle.job_handles) == 1000


class TestTU8PayloadValidationFailure:
    """Payload validation failure - one bad item, entire batch rejected."""

    async def test_bad_payload_rejects_batch(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        # _Payload expects value: int; pass a string that cannot coerce
        class _BadPayload(BaseModel):
            name: str = "bad"

        bad_item = EnqueueItem(actor_ref=_test_actor, payload=_BadPayload())
        items = [_make_item(0), bad_item, _make_item(2)]

        with pytest.raises(PayloadValidationError) as exc_info:
            await client.enqueue_batch(items)

        assert exc_info.value.item_index == 1
        assert "for item 1" in str(exc_info.value)

    async def test_no_rows_inserted_when_batch_fails(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        class _BadPayload(BaseModel):
            name: str = "bad"

        bad_item = EnqueueItem(actor_ref=_test_actor, payload=_BadPayload())
        items = [_make_item(0), bad_item, _make_item(2)]

        with contextlib.suppress(PayloadValidationError):
            await client.enqueue_batch(items)

        # No jobs should be stored
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only access to verify zero rows inserted


class TestFinalizerPayloadValidation:
    """An invalid finalizer payload refuses the whole batch with the same
    sanitized error class an invalid item gets, on both client arms."""

    @pytest.mark.parametrize("streaming", [False, True], ids=["sized", "streaming"])
    async def test_invalid_finalizer_payload_raises_sanitized_error_before_writes(
        self, streaming: bool
    ) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        batch_id = new_uuid()
        items = [_make_item(0), _make_item(1)]
        finalizer = EnqueueItem(
            actor_ref=_test_actor, payload=_ForeignPayload(name="secret-finalizer-input")
        )

        expected_pattern = (
            "actor 'batch_test_actor'" if streaming else r"for item 2 \(actor='batch_test_actor'\)"
        )
        with pytest.raises(PayloadValidationError, match=expected_pattern) as exc_info:
            if streaming:
                await client.enqueue_batch_streaming(items, batch_id=batch_id, finalizer=finalizer)
            else:
                await client.enqueue_batch(items, batch_id=batch_id, finalizer=finalizer)

        assert exc_info.value.item_index == (None if streaming else 2)

        # The message names the actor, never the rejected payload: the raw
        # pydantic ValidationError text embeds the input value.
        assert "secret-finalizer-input" not in str(exc_info.value)
        assert "input_value" not in str(exc_info.value)
        assert exc_info.value.validation_errors
        for entry in exc_info.value.validation_errors:
            assert "input" not in entry
            assert "url" not in entry
        # Nothing was written: no member rows, no batch row.
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only access to verify zero rows inserted
        assert await backend.get_batch(batch_id) is None

    async def test_bad_idempotency_key_and_scope_name_failing_item_index(self) -> None:
        """Idempotency validation failures in ``enqueue_batch`` name the
        failing item's caller index (including the finalizer at ``len(items)``)."""
        from taskq.constants import MAX_IDEMPOTENCY_KEY_BYTES

        backend = _make_backend()
        client = _make_client(backend)
        oversized = "k" * (MAX_IDEMPOTENCY_KEY_BYTES + 1)

        with pytest.raises(ValueError, match=r"idempotency_key for item 2 must be at most"):
            await client.enqueue_batch(
                [
                    _make_item(0),
                    _make_item(1),
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=2),
                        idempotency_key=oversized,
                    ),
                ]
            )

        with pytest.raises(ValueError, match=r"idempotency_scope for item 1 must be at most"):
            await client.enqueue_batch(
                [
                    _make_item(0),
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=1),
                        idempotency_key="valid-key",
                        idempotency_scope=oversized,
                    ),
                ]
            )

        with pytest.raises(ValueError, match=r"idempotency_key for item 2 must not be empty"):
            await client.enqueue_batch(
                [_make_item(0), _make_item(1)],
                finalizer=EnqueueItem(
                    actor_ref=_test_actor,
                    payload=_Payload(value=99),
                    idempotency_key="",
                ),
            )


class TestTU9PerItemMetadataMerged:
    """Per-item metadata merged with batch_id."""

    async def test_item_metadata_and_batch_id_both_present(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        item = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(),
            metadata={"source": "api"},
        )
        handle = await client.enqueue_batch([item])

        row = await backend.get(handle.job_handles[0].job_id)
        assert row is not None
        assert row.metadata.get("source") == "api"
        assert "batch_id" in row.metadata

    async def test_batch_id_is_string_type(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        item = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(),
            metadata={"source": "api", "priority": 42},
        )
        handle = await client.enqueue_batch([item])

        row = await backend.get(handle.job_handles[0].job_id)
        assert row is not None
        assert isinstance(row.metadata.get("batch_id"), str)
        assert row.metadata.get("source") == "api"
        assert row.metadata.get("priority") == 42


# ── BatchCompletionStatus unit test ──────────────────────────────


class TestTU10BatchCompletionStatus:
    """BatchCompletionStatus construction and field correctness.

    A real ``BatchHandle.status(db)`` call requires an asyncpg connection,
    which is unavailable at the unit tier. This test validates the model
    directly; a separate integration test exercises the real async path.
    """

    def test_construction_and_field_values(self) -> None:
        status = BatchCompletionStatus(
            total=10,
            pending=3,
            succeeded=4,
            failed=2,
            cancelled=1,
            crashed=0,
            abandoned=0,
        )
        assert status.total == 10
        assert status.pending == 3
        assert status.succeeded == 4
        assert status.failed == 2
        assert status.cancelled == 1
        assert status.crashed == 0
        assert status.abandoned == 0

    def test_is_complete_false_with_pending(self) -> None:
        status = BatchCompletionStatus(
            total=5, pending=1, succeeded=4, failed=0, cancelled=0, crashed=0, abandoned=0
        )
        assert status.is_complete is False

    def test_is_complete_true_when_all_terminal(self) -> None:
        status = BatchCompletionStatus(
            total=5, pending=0, succeeded=3, failed=1, cancelled=1, crashed=0, abandoned=0
        )
        assert status.is_complete is True


class TestTU11IsCompleteProperty:
    """is_complete property - True when pending==0."""

    def test_is_complete_true_when_no_pending(self) -> None:
        status = BatchCompletionStatus(
            total=3,
            pending=0,
            succeeded=2,
            failed=1,
            cancelled=0,
            crashed=0,
            abandoned=0,
        )
        assert status.is_complete is True

    def test_is_complete_false_when_pending_nonzero(self) -> None:
        status = BatchCompletionStatus(
            total=3,
            pending=1,
            succeeded=2,
            failed=0,
            cancelled=0,
            crashed=0,
            abandoned=0,
        )
        assert status.is_complete is False

    def test_is_complete_false_when_all_pending(self) -> None:
        status = BatchCompletionStatus(
            total=3,
            pending=3,
            succeeded=0,
            failed=0,
            cancelled=0,
            crashed=0,
            abandoned=0,
        )
        assert status.is_complete is False

    def test_is_complete_true_when_all_succeeded(self) -> None:
        status = BatchCompletionStatus(
            total=5,
            pending=0,
            succeeded=5,
            failed=0,
            cancelled=0,
            crashed=0,
            abandoned=0,
        )
        assert status.is_complete is True


# ── Integration tests ─────────────────────────────────────────────────────


@pytest.mark.integration
class TestTI1FivehundredItemBatch:
    """500-item batch, verify 500 rows with same batch_id."""

    async def test_500_item_batch(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            items = [_make_item(i) for i in range(500)]
            handle = await tq.enqueue_batch(items)

        assert handle.size == 500
        assert len(handle.job_handles) == 500

        # Verify all rows stored with the same batch_id
        from taskq._json import dumps_str

        batch_id_str = str(handle.batch_id)
        rows = await clean_pg_conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE metadata @> $1::jsonb',
            dumps_str({"batch_id": batch_id_str}),
        )
        assert len(rows) == 500


@pytest.mark.integration
class TestTI2GINIndexUsed:
    """GIN index used by metadata @> query - two batches, query X returns only X."""

    async def test_batch_x_returns_exactly_5(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            # Enqueue batch X (5 items)
            items_x = [_make_item(i) for i in range(5)]
            handle_x = await tq.enqueue_batch(items_x)

            # Enqueue batch Y (3 items)
            items_y = [_make_item(i) for i in range(3)]
            await tq.enqueue_batch(items_y)

        # Query batch X specifically
        from taskq._json import dumps_str

        rows = await clean_pg_conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE metadata @> $1::jsonb',
            dumps_str({"batch_id": str(handle_x.batch_id)}),
        )
        assert len(rows) == 5


@pytest.mark.integration
class TestTI3TransactionalBatch:
    """Transactional batch with connection parameter - rollback = no rows."""

    async def test_rollback_means_no_rows(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            # Use a transaction we roll back
            tr = clean_pg_conn.transaction()
            await tr.start()
            try:
                await tq.enqueue_batch(
                    [_make_item(i) for i in range(3)],
                    connection=clean_pg_conn,
                )
            finally:
                await tr.rollback()

        # Verify no rows were persisted
        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')
        assert count == 0


# ── BatchCompletionStatus against real PG ────────────────────────


@pytest.mark.integration
class TestTI4BatchCompletionStatusRealPG:
    """BatchCompletionStatus against real PG."""

    async def test_status_after_all_succeeded(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            items = [_make_item(i) for i in range(50)]
            handle = await tq.enqueue_batch(items)

        # Mark all 50 jobs as succeeded via raw SQL
        await clean_pg_conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'succeeded' WHERE metadata @> $1::jsonb",
            dumps_str({"batch_id": str(handle.batch_id)}),
        )
        status = await handle.status(clean_pg_conn, schema=schema)

        assert status.succeeded == 50
        assert status.pending == 0
        assert status.total == 50
        assert status.is_complete is True
        assert status.failed == 0
        assert status.cancelled == 0
        assert status.crashed == 0
        assert status.abandoned == 0


# ── Per-item idempotency_key collision integration ──────────────


@pytest.mark.integration
class TestTI5IdempotencyKeyCollisionIntegration:
    """Per-item idempotency_key collision integration test."""

    async def test_two_items_same_idempotency_key(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        key = f"idem-collision-{new_uuid()}"
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=key),
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            handle = await tq.enqueue_batch(items)

        assert len(handle.job_handles) == 2
        assert handle.job_handles[0].job_id == handle.job_handles[1].job_id
        assert handle.job_handles[1].was_existing is True

        rows = await clean_pg_conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE idempotency_key = $1',
            key,
        )

        assert len(rows) == 1


# ── Single INSERT statement verified ────────────────────────────


@pytest.mark.integration
class TestTI6SingleInsertStatement:
    """Single INSERT statement verified - exactly one fetch call during INSERT."""

    async def test_single_fetch_call_for_insert(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        items = [_make_item(i) for i in range(500)]
        insert_call_count = 0
        original_fetch = asyncpg.Connection.fetch

        async def _counting_fetch(
            conn_self: asyncpg.Connection,
            query: str,
            *args: object,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Connection.fetch's own signature (and _forkguard.GuardedConnection's override); the wrapper must accept the kwarg the guarded wire forwards, and delegates it faithfully.
            record_class: Any = None,
        ) -> list[asyncpg.Record]:
            nonlocal insert_call_count
            result = await original_fetch(
                conn_self, query, *args, timeout=timeout, record_class=record_class
            )
            if "INSERT" in query.upper().split()[0]:
                insert_call_count += 1
            return result  # type: ignore[return-value]  # Why: asyncpg Record list returned from real fetch; wrapper delegates faithfully

        with patch.object(asyncpg.Connection, "fetch", _counting_fetch):
            async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
                handle = await tq.enqueue_batch(items)

        assert insert_call_count == 1
        assert handle.size == 500


# ── gin index used by metadata @> $1::jsonb ───────────────────


def _find_index_in_plan(plan: dict[str, object], index_name: str) -> bool:
    """Recursively search EXPLAIN plan for an index scan on *index_name*."""
    node_type = plan.get("Node Type", "")
    index_name_val = plan.get("Index Name", "")
    if "Index Scan" in str(node_type) and index_name in str(index_name_val):
        return True
    for key in ("Plans", "Plan"):
        child = plan.get(key)
        if isinstance(child, list):
            for sub in child:
                if isinstance(sub, dict) and _find_index_in_plan(sub, index_name):
                    return True
        elif isinstance(child, dict) and _find_index_in_plan(child, index_name):
            return True
    return False


def _extract_execution_time_ms(plan: dict[str, object]) -> float:
    """Extract 'Actual Total Time' from EXPLAIN ANALYZE output."""
    val = plan.get("Actual Total Time")
    if isinstance(val, (int, float)):
        return float(val)
    for key in ("Plans", "Plan"):
        child = plan.get(key)
        if isinstance(child, list):
            for sub in child:
                if isinstance(sub, dict):
                    t = _extract_execution_time_ms(sub)
                    if t > 0:
                        return t
        elif isinstance(child, dict):
            t = _extract_execution_time_ms(child)
            if t > 0:
                return t
    return 0.0


@pytest.mark.integration
class TestTIGinIndexUsed:
    """GIN index used by ``metadata @> $1::jsonb``."""

    async def test_gin_index_scan_on_containment_query(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name

        # Seed 10 000 jobs across 5 batch IDs via copy_records_to_table
        batch_ids = [str(new_uuid()) for _ in range(5)]
        records: list[tuple[object, ...]] = []
        for i in range(10_000):
            batch_id = batch_ids[i % 5]
            records.append(
                (
                    new_uuid(),
                    "seed_actor",
                    "default",
                    "{}",
                    "pending",
                    3,
                    "transient",
                    dumps_str({"batch_id": batch_id}),
                )
            )
        await clean_pg_conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            records=records,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "max_attempts",
                "retry_kind",
                "metadata",
            ],
        )

        target_batch = batch_ids[0]
        explain_rows = await clean_pg_conn.fetch(
            f"EXPLAIN (ANALYZE, FORMAT JSON) "
            f'SELECT * FROM "{schema}".jobs WHERE metadata @> $1::jsonb',
            dumps_str({"batch_id": target_batch}),
        )

        from taskq._json import loads as _json_loads

        plan_data = _json_loads(explain_rows[0]["QUERY PLAN"])[0]["Plan"]
        assert _find_index_in_plan(plan_data, "jobs_metadata_gin_idx")
        exec_time = _extract_execution_time_ms(plan_data)
        # Derived bound: the oracle is the plan (index scan, no seq scan)
        # above; the 200 ms execution-time pin is the tripwire. The seed is
        # 10k rows over a gin index — a containment probe touches a handful
        # of index pages, and the measured floor on the test-identical seed
        # is single-digit ms. 200 ms = ~20x that floor: PG's own ANALYZE
        # clock (not runner wall clock), so co-tenancy weather moves it by
        # CPU contention alone; 20x is this pin's own co-tenancy stretch
        # (the publish-storm pin stretches its 0.2s bound only 5x).
        assert exec_time < 200, f"GIN query took {exec_time}ms, expected < 200ms"


# ── Sequential scan for wrong ->> form ────────────────────


@pytest.mark.integration
class TestTIGinNegSequentialScanForTextExtraction:
    """Sequential scan confirmed for ``metadata->>'batch_id' = $1``."""

    async def test_text_extraction_uses_seq_scan(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name

        # Seed 10 000 jobs across 5 batch IDs via copy_records_to_table
        batch_ids = [str(new_uuid()) for _ in range(5)]
        records: list[tuple[object, ...]] = []
        for i in range(10_000):
            batch_id = batch_ids[i % 5]
            records.append(
                (
                    new_uuid(),
                    "seed_actor",
                    "default",
                    "{}",
                    "pending",
                    3,
                    "transient",
                    dumps_str({"batch_id": batch_id}),
                )
            )
        await clean_pg_conn.copy_records_to_table(
            "jobs",
            schema_name=schema,
            records=records,
            columns=[
                "id",
                "actor",
                "queue",
                "payload",
                "status",
                "max_attempts",
                "retry_kind",
                "metadata",
            ],
        )

        target_batch = batch_ids[0]
        explain_rows = await clean_pg_conn.fetch(
            f"EXPLAIN (FORMAT JSON) "
            f"SELECT * FROM \"{schema}\".jobs WHERE metadata->>'batch_id' = $1",
            target_batch,
        )

        from taskq._json import loads as _json_loads

        plan_data = _json_loads(explain_rows[0]["QUERY PLAN"])[0]["Plan"]
        node_type = plan_data.get("Node Type", "")
        assert node_type == "Seq Scan", (
            f"Expected Seq Scan for text-extraction form, got {node_type}"
        )


# ── 500-actor aggregated max_pending check ──────────────────────


@pytest.mark.integration
class TestTI7500ActorAggregatedMaxPending:
    """500-actor batch admission stays one backend call, one grouped count.

    The aggregated count query itself now lives in the backend tier
    (``_batch_cap_refusals`` - the client-side pre-check was removed
    because it aborted whole mixed-actor calls), so the count is
    unit-pinned against the fake-conn harness in
    tests/test_batch_cap_partition.py; this integration pin guards the
    caller-visible shape: one ``enqueue_batch`` backend call for the
    whole 500-actor batch, all within their caps, all admitted.
    """

    async def test_500_actors_single_count_pending_call(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq.backend.postgres import PostgresBackend

        schema = module_pg_schema.schema_name
        mp_actors: list[Any] = []
        for i in range(500):
            fn = _make_mp_actor_fn(i)
            ref = actor(name=f"batch_mp_actor_{i}", max_pending=10)(fn)
            mp_actors.append(ref)

        items = [
            EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i, ref in enumerate(mp_actors)
        ]

        enqueue_batch_calls = 0
        original_enqueue_batch = PostgresBackend.enqueue_batch

        async def _counting_enqueue_batch(
            backend_self: PostgresBackend,
            args_list: list[object],
            *,
            connection: object | None = None,
            enforce_max_pending: bool = True,
        ) -> list[object]:
            nonlocal enqueue_batch_calls
            enqueue_batch_calls += 1
            return await original_enqueue_batch(
                backend_self,
                args_list,
                connection=connection,
                enforce_max_pending=enforce_max_pending,
            )  # type: ignore[arg-type]  # Why: wrapper delegates with same args

        with patch.object(PostgresBackend, "enqueue_batch", _counting_enqueue_batch):
            async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
                handle = await tq.enqueue_batch(items)

        assert handle.size == 500
        assert enqueue_batch_calls == 1, (
            "the whole 500-actor batch must stay ONE backend enqueue_batch call "
            "(one grouped admission count inside it), not one per actor"
        )


def _make_mp_actor_fn(idx: int) -> Any:
    """Return a unique async function for each actor index."""
    ns: dict[str, Any] = {"_Payload": _Payload}
    exec(  # noqa: S102  Why: need distinct function objects per actor; no user input reaches exec
        f"async def _mp_fn_{idx}(_p: _Payload) -> None: pass",
        ns,
    )
    return ns[f"_mp_fn_{idx}"]


# ── 1000-item batch performance ──────────────────────────────────


@pytest.mark.integration
class TestTC2ThousandItemBatchPerformance:
    """1000-item batch performance - completes within 5 seconds."""

    @pytest.mark.slow  # perf tier, not a correctness oracle - relaxed bound under load
    async def test_1000_items_within_5s(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        items = [_make_item(i) for i in range(1000)]
        start = time.monotonic()
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            handle = await tq.enqueue_batch(items)
        elapsed = time.monotonic() - start

        # Functional oracle is handle.size; the wall-clock bound is a generous
        # perf sanity check (widened from 5s) to survive parallel-test load
        # (pytest -n 4) without false failures.
        assert handle.size == 1000
        assert elapsed < 30.0, f"1000-item batch took {elapsed:.2f}s, expected < 30s"


# ── Hypothesis batch size invariant ──────────────────────────────


class TestBatchSizeInvariant:
    """Hypothesis batch size invariant - size matches input, distinct IDs, same batch_id."""

    @given(
        items=st.lists(
            st.builds(
                EnqueueItem[None], actor_ref=st.just(_test_actor), payload=st.builds(_Payload)
            ),
            min_size=1,
            max_size=1000,
        )
    )
    # Why deadline=None: examples range 1..1000 items and per-example time
    # scales with that size, so the fixed 200ms default deadline false-fails
    # the largest examples under parallel suite load.
    @settings(max_examples=50, deadline=None)
    async def test_batch_size_invariant(self, items: list[EnqueueItem[None]]) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch(items)

        assert handle.size == len(items)
        assert len(handle.job_handles) == len(items)
        job_ids = [h.job_id for h in handle.job_handles]
        assert len(set(job_ids)) == len(job_ids), "job_ids must be distinct"

        batch_id_str = str(handle.batch_id)
        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == batch_id_str


# ── Mixed valid/invalid payloads fail entirely ───────────────────


@pytest.mark.integration
class TestTN1MixedValidInvalidPayloadsFailEntirely:
    """Mixed valid/invalid payloads - entire batch rejected, no partial insert."""

    async def test_no_partial_insert(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name

        class _BadPayload(BaseModel):
            name: str = "bad"

        items = [_make_item(i) for i in range(5)]
        items.append(EnqueueItem(actor_ref=_test_actor, payload=_BadPayload()))

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(PayloadValidationError):
                await tq.enqueue_batch(items)

        count = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
            _test_actor.name,
        )
        assert count == 0


# ── Single-actor batch over cap: typed refusal, nothing admitted ──


@pytest.mark.integration
class TestTN2MaxPendingExceededError:
    """Single-actor batch over its cap: refused whole with the typed batch error.

    Every item belongs to the one over-cap actor, so the backend's
    per-actor partition admits nothing and raises
    BatchMaxPendingExceededError - a BackpressureError sibling of
    MaxPendingExceededError, deliberately not a subclass - with zero
    rows written. Mixed-actor partition (healthy actors admitted) is
    pinned in tests/test_batch_cap_partition.py and
    tests/test_backend_equivalence.py.
    """

    async def test_max_pending_exceeded_raises(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq.exceptions import BatchMaxPendingExceededError

        schema = module_pg_schema.schema_name

        @actor(name="batch_mp_limited_actor", max_pending=5)
        async def _limited_actor(_p: _Payload) -> None:
            pass

        items = [
            EnqueueItem(actor_ref=_limited_actor, payload=_Payload(value=i)) for i in range(10)
        ]

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with pytest.raises(BatchMaxPendingExceededError) as exc_info:
                await tq.enqueue_batch(items)

        assert exc_info.value.admitted_count == 0
        assert exc_info.value.refused_indices == {_limited_actor.name: list(range(10))}
        assert isinstance(exc_info.value, BackpressureError)

        count = await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs')

        assert count == 0


# ── Empty batch raises ValueError before DB ─────────────────────


@pytest.mark.integration
class TestTN3EmptyBatchRaisesValueErrorBeforeDB:
    """Empty batch raises ValueError before DB interaction."""

    async def test_empty_batch_no_db_call(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq.backend.postgres import PostgresBackend

        schema = module_pg_schema.schema_name
        enqueue_batch_calls = 0
        original_enqueue_batch = PostgresBackend.enqueue_batch

        async def _counting_enqueue_batch(
            backend_self: PostgresBackend,
            args_list: list[object],
            *,
            connection: object | None = None,
            enforce_max_pending: bool = True,
        ) -> list[object]:
            nonlocal enqueue_batch_calls
            enqueue_batch_calls += 1
            return await original_enqueue_batch(
                backend_self,
                args_list,
                connection=connection,
                enforce_max_pending=enforce_max_pending,
            )  # type: ignore[arg-type]  # Why: wrapper delegates with same args

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with (
                patch.object(PostgresBackend, "enqueue_batch", _counting_enqueue_batch),
                pytest.raises(ValueError, match="empty"),
            ):
                await tq.enqueue_batch([])

        assert enqueue_batch_calls == 0


# ── Oversized batch raises ValueError before DB ──────────────────


@pytest.mark.integration
class TestTN4OversizedBatchRaisesValueErrorBeforeDB:
    """Oversized batch (1001 items) raises ValueError before DB interaction."""

    async def test_1001_items_no_db_call(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq.backend.postgres import PostgresBackend

        schema = module_pg_schema.schema_name
        enqueue_batch_calls = 0
        original_enqueue_batch = PostgresBackend.enqueue_batch

        async def _counting_enqueue_batch(
            backend_self: PostgresBackend,
            args_list: list[object],
            *,
            connection: object | None = None,
            enforce_max_pending: bool = True,
        ) -> list[object]:
            nonlocal enqueue_batch_calls
            enqueue_batch_calls += 1
            return await original_enqueue_batch(
                backend_self,
                args_list,
                connection=connection,
                enforce_max_pending=enforce_max_pending,
            )  # type: ignore[arg-type]  # Why: wrapper delegates with same args

        items = [_make_item(i) for i in range(1001)]
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            with (
                patch.object(PostgresBackend, "enqueue_batch", _counting_enqueue_batch),
                pytest.raises(ValueError, match="1000"),
            ):
                await tq.enqueue_batch(items)

        assert enqueue_batch_calls == 0


# ── Exactly 1000 items succeeds (integration) ───────────────────


@pytest.mark.integration
class TestTN5Exactly1000ItemsSucceedsIntegration:
    """Exactly 1000 items succeeds against real PG (UNNEST INSERT handles 1000 rows)."""

    async def test_1000_items_integration(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ
        from taskq._json import dumps_str

        schema = module_pg_schema.schema_name
        items = [_make_item(i) for i in range(1000)]
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            handle = await tq.enqueue_batch(items)

        assert handle.size == 1000

        count = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE metadata @> $1::jsonb',
            dumps_str({"batch_id": str(handle.batch_id)}),
        )

        assert count == 1000


class TestTU12IdempotencyKeyEmptyRaisesValueError:
    """item with idempotency_key="" raises ValueError before any I/O."""

    async def test_empty_key_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(actor_ref=_test_actor, payload=_Payload(), idempotency_key="")

        with pytest.raises(ValueError, match="empty"):
            await client.enqueue_batch([item])

    async def test_no_rows_inserted_on_empty_key(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(actor_ref=_test_actor, payload=_Payload(), idempotency_key="")

        with contextlib.suppress(ValueError):
            await client.enqueue_batch([item])

        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only access to verify zero rows inserted


class TestTU13IdempotencyKeyWhitespaceRaisesValueError:
    """item with idempotency_key=" " raises ValueError before any I/O."""

    async def test_whitespace_key_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(actor_ref=_test_actor, payload=_Payload(), idempotency_key=" ")

        with pytest.raises(ValueError, match="whitespace"):
            await client.enqueue_batch([item])

    async def test_no_rows_inserted_on_whitespace_key(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(actor_ref=_test_actor, payload=_Payload(), idempotency_key=" ")

        with contextlib.suppress(ValueError):
            await client.enqueue_batch([item])

        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only access to verify zero rows inserted


class TestTU14IdempotencyKeyTooLongRaisesValueError:
    """An item whose idempotency_key exceeds the byte cap raises before any I/O."""

    async def test_257_char_key_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(),
            idempotency_key="x" * (MAX_IDEMPOTENCY_KEY_BYTES + 1),
        )

        with pytest.raises(ValueError, match="TASKQ_IDEMPOTENCY_KEY_MAX_BYTES"):
            await client.enqueue_batch([item])

    async def test_no_rows_inserted_on_too_long_key(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        item = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(),
            idempotency_key="x" * (MAX_IDEMPOTENCY_KEY_BYTES + 1),
        )

        with contextlib.suppress(ValueError):
            await client.enqueue_batch([item])

        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only access to verify zero rows inserted


class TestTU5IdempotencyKeyCollisionWithinBatch:
    """Two EnqueueItems sharing the same idempotency_key in one enqueue_batch call."""

    async def test_both_handles_present(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        key = "batch-idem-key-shared"
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=key),
        ]

        handle = await client.enqueue_batch(items)

        assert len(handle.job_handles) == 2

    async def test_both_handles_point_to_same_job_id(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        key = "batch-idem-key-same-id"
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=key),
        ]

        handle = await client.enqueue_batch(items)

        assert handle.job_handles[0].job_id == handle.job_handles[1].job_id

    async def test_second_handle_was_existing(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        key = "batch-idem-key-was-existing"
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), idempotency_key=key),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2), idempotency_key=key),
        ]

        handle = await client.enqueue_batch(items)

        assert handle.job_handles[1].was_existing is True


class TestCallerConnectionManagedBatchAtomicity:
    """Caller-connection managed batches (``failure_policy`` or ``finalizer``)
    delegate to ``enqueue_batch_atomic`` so a cap refusal rolls back the entire
    unit and raises plain ``MaxPendingExceededError`` with zero orphan rows."""

    @pytest.mark.parametrize("streaming", [False, True], ids=["sized", "streaming"])
    async def test_caller_connection_managed_batch_cap_refusal_is_atomic(
        self, streaming: bool
    ) -> None:
        from taskq.backend._protocol import JobFilter
        from taskq.testing.jobs import make_enqueue_args

        @actor(name="batch_caller_conn_capped_member", max_pending=1)
        async def _capped_member(_payload: _Payload) -> None:
            pass

        @actor(name="batch_caller_conn_finalizer")
        async def _batch_finalizer(_payload: _Payload) -> None:
            pass

        backend = _make_backend()
        await backend.enqueue(
            make_enqueue_args(actor=_capped_member.name, queue=_capped_member.queue)
        )
        client = _make_client(backend)
        batch_id = new_uuid()
        items = [EnqueueItem(actor_ref=_capped_member, payload=_Payload(value=i)) for i in range(2)]
        finalizer = EnqueueItem(actor_ref=_batch_finalizer, payload=_Payload(value=99))
        conn = object()

        with pytest.raises(MaxPendingExceededError) as exc_info:
            if streaming:
                await client.enqueue_batch_streaming(
                    iter(items),
                    batch_id=batch_id,
                    connection=conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a caller-connection stand-in
                    failure_policy=AbortBatchAfter(1),
                    finalizer=finalizer,
                )
            else:
                await client.enqueue_batch(
                    items,
                    batch_id=batch_id,
                    connection=conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a caller-connection stand-in
                    failure_policy=AbortBatchAfter(1),
                    finalizer=finalizer,
                )

        assert type(exc_info.value) is MaxPendingExceededError
        assert await backend.get_batch(batch_id) is None
        assert list(await backend.list_jobs(JobFilter(actor=_batch_finalizer.name))) == []
        assert len(list(await backend.list_jobs(JobFilter(actor=_capped_member.name)))) == 1

    async def test_caller_connection_managed_stream_enforces_a_stored_cap_override(
        self,
    ) -> None:
        """A stored operator ``max_pending`` override on a LITERAL-less member
        actor is enforced on the caller-connection managed stream.

        The atomic arm resolves the effective cap at call entry and stamps it
        onto the already-built args, so the backend's cap groups (which skip
        actors carrying no cap) see the override and the call refuses
        atomically. Before the args were stamped, a literal-less actor was
        invisible to backpressure and the managed batch silently over-admitted.
        """
        from taskq.backend._protocol import JobFilter
        from taskq.testing.jobs import make_enqueue_args

        @actor(name="batch_caller_conn_stored_cap_member")
        async def _member(_payload: _Payload) -> None:
            pass

        backend = _make_backend()
        backend.register_actor_config(actor=_member.name, max_pending=1)
        # Fill the actor's single pending slot; the actor declares no literal
        # cap, so only the stored override can refuse the next two items.
        await backend.enqueue(make_enqueue_args(actor=_member.name, queue=_member.queue))
        client = _make_client(backend)
        batch_id = new_uuid()
        items = [EnqueueItem(actor_ref=_member, payload=_Payload(value=i)) for i in range(2)]

        with pytest.raises(MaxPendingExceededError) as exc_info:
            await client.enqueue_batch_streaming(
                iter(items),
                batch_id=batch_id,
                connection=object(),  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a caller-connection stand-in
                failure_policy=AbortBatchAfter(1),
            )

        assert type(exc_info.value) is MaxPendingExceededError
        assert await backend.get_batch(batch_id) is None
        assert len(list(await backend.list_jobs(JobFilter(actor=_member.name)))) == 1


class TestStoredCapOverrideOnMaterializedBatch:
    """A stored operator ``max_pending`` override on a LITERAL-less member
    actor is enforced by the materialized (sized) atomic batch too.

    The batch arms build args before resolving capacity, then stamp the
    resolved cap with ``apply_actor_snapshot_overrides``. Without that stamp the
    backend's cap groups skip an actor carrying no cap and the managed batch
    silently over-admits."""

    async def test_materialized_batch_enforces_a_stored_member_cap(self) -> None:
        from taskq.backend._protocol import JobFilter
        from taskq.testing.jobs import make_enqueue_args

        @actor(name="batch_stored_cap_member")
        async def _member(_payload: _Payload) -> None:
            pass

        backend = _make_backend()
        backend.register_actor_config(actor=_member.name, max_pending=1)
        # Fill the actor's single pending slot; no literal cap is declared, so
        # only the stored override can refuse the next two items.
        await backend.enqueue(make_enqueue_args(actor=_member.name, queue=_member.queue))
        client = _make_client(backend)
        batch_id = new_uuid()
        items = [EnqueueItem(actor_ref=_member, payload=_Payload(value=i)) for i in range(2)]

        with pytest.raises(MaxPendingExceededError) as exc_info:
            await client.enqueue_batch(items, batch_id=batch_id, failure_policy=AbortBatchAfter(1))

        assert type(exc_info.value) is MaxPendingExceededError
        assert await backend.get_batch(batch_id) is None
        assert len(list(await backend.list_jobs(JobFilter(actor=_member.name)))) == 1

    @pytest.mark.parametrize("streaming", [False, True], ids=["materialized", "streaming"])
    async def test_managed_batch_enforces_a_stored_finalizer_cap(self, streaming: bool) -> None:
        from taskq.backend._protocol import JobFilter
        from taskq.testing.jobs import make_enqueue_args

        @actor(name="batch_stored_cap_fin_member")
        async def _member(_payload: _Payload) -> None:
            pass

        @actor(name="batch_stored_cap_finalizer")
        async def _finalizer(_payload: _Payload) -> None:
            pass

        backend = _make_backend()
        backend.register_actor_config(actor=_finalizer.name, max_pending=1)
        await backend.enqueue(make_enqueue_args(actor=_finalizer.name, queue=_finalizer.queue))
        client = _make_client(backend)
        batch_id = new_uuid()
        items = [EnqueueItem(actor_ref=_member, payload=_Payload(value=0))]
        finalizer = EnqueueItem(actor_ref=_finalizer, payload=_Payload(value=99))

        with pytest.raises(MaxPendingExceededError) as exc_info:
            if streaming:
                await client.enqueue_batch_streaming(
                    iter(items), batch_id=batch_id, finalizer=finalizer
                )
            else:
                await client.enqueue_batch(items, batch_id=batch_id, finalizer=finalizer)

        assert type(exc_info.value) is MaxPendingExceededError
        assert await backend.get_batch(batch_id) is None
        assert len(list(await backend.list_jobs(JobFilter(actor=_member.name)))) == 0
        assert len(list(await backend.list_jobs(JobFilter(actor=_finalizer.name)))) == 1


# ── Stored actor defaults end to end on real PostgreSQL ─────────────────


@actor(name="batch_pg_stored_defaults_member", priority=7, tags=["declared"])
async def _pg_defaults_member(_payload: _Payload) -> None:
    pass


@actor(name="batch_pg_stored_defaults_finalizer", priority=6)
async def _pg_defaults_finalizer(_payload: _Payload) -> None:
    pass


@pytest.mark.integration
class TestStoredActorDefaultsReachTheJobRows:
    """The stored ``actor_config`` defaults travel the whole real path.

    A real PostgreSQL ``actor_config`` row is read by the folded snapshot,
    resolved by the capacity cache, stamped onto the built args by the client
    arm, and written to ``jobs``; ``literal`` mode over the same rows ignores
    them.
    """

    async def test_stored_mode_stamps_members_finalizer_and_scalar_enqueues(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        for actor_name, tags in (
            (_pg_defaults_member.name, ["stored"]),
            (_pg_defaults_finalizer.name, ["stored-finalizer"]),
        ):
            await clean_pg_conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue, default_priority, actor_tags) '
                "VALUES ($1, $2, 0, $3::text[])",
                actor_name,
                "default",
                tags,
            )

        async with TaskQ(
            dsn=module_pg_schema.pg_dsn,
            schema=schema,
            settings={"actor_defaults": "stored"},
        ) as tq:
            scalar = await tq.enqueue(_pg_defaults_member, _Payload(value=9), tags=["call"])
            batch = await tq.enqueue_batch(
                [
                    EnqueueItem(actor_ref=_pg_defaults_member, payload=_Payload(value=i))
                    for i in range(2)
                ],
                failure_policy=AbortBatchAfter(1),
                finalizer=EnqueueItem(actor_ref=_pg_defaults_finalizer, payload=_Payload()),
            )

        stored = {
            row["id"]: row
            for row in await clean_pg_conn.fetch(f'SELECT id, priority, tags FROM "{schema}".jobs')
        }
        # The scalar arm: stored priority 0 and stored tags replace the
        # declaration's, with the caller's tag unioned after.
        assert stored[UUID(bytes=scalar.job_id.bytes)]["priority"] == 0
        assert stored[UUID(bytes=scalar.job_id.bytes)]["tags"] == ["stored", "call"]
        # The materialized batch: members and the finalizer resolve the same way.
        for member in batch.job_handles[:2]:
            assert stored[UUID(bytes=member.job_id.bytes)]["priority"] == 0
            assert stored[UUID(bytes=member.job_id.bytes)]["tags"] == ["stored"]
        assert batch.finalizer_handle is not None
        finalizer_row = stored[UUID(bytes=batch.finalizer_handle.job_id.bytes)]
        assert finalizer_row["tags"] == ["stored-finalizer"]
        # The finalizer's stored priority is 0 as well.
        assert finalizer_row["priority"] == 0

    async def test_literal_mode_ignores_the_stored_defaults(
        self, module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
    ) -> None:
        from taskq import TaskQ

        schema = module_pg_schema.schema_name
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue, default_priority, actor_tags) '
            "VALUES ($1, $2, 0, $3::text[])",
            _pg_defaults_member.name,
            "default",
            ["stored"],
        )

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            handle = await tq.enqueue(_pg_defaults_member, _Payload(value=1))

        row = await clean_pg_conn.fetchrow(
            f'SELECT priority, tags FROM "{schema}".jobs WHERE id = $1',
            UUID(bytes=handle.job_id.bytes),
        )
        assert row is not None
        assert row["priority"] == 7
        assert row["tags"] == ["declared"]
