"""Unit tests for enqueue_batch_streaming."""

from collections.abc import Iterable
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import actor
from taskq.batch import BatchHandle, EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._args import build_enqueue_args
from taskq.client._jobs import JobsClient
from taskq.exceptions import BatchMaxPendingExceededError, QueueRetiringError, UnknownQueueError
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from tests._actor_defaults import (
    SnapshotCountingBackend,
    stored_defaults_client,
    stored_defaults_settings,
)

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _Payload(BaseModel):
    value: int = 0


class _ResultA(BaseModel):
    a: int


class _ResultB(BaseModel):
    b: int


@actor(name="batch_streaming_test_actor")
async def _test_actor(_payload: _Payload) -> None:
    pass


@actor(name="batch_streaming_result_a_actor")
async def _result_a_actor(payload: _Payload) -> _ResultA:
    return _ResultA(a=payload.value)


@actor(name="batch_streaming_result_b_actor")
async def _result_b_actor(payload: _Payload) -> _ResultB:
    return _ResultB(b=payload.value)


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(start=_START))


def _make_client(backend: InMemoryBackend) -> JobsClient:
    return JobsClient(backend=backend, clock=FakeClock(start=_START))


def _make_item(value: int = 0) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=value))


def _items_gen(count: int) -> Iterable[EnqueueItem[None]]:
    return (_make_item(i) for i in range(count))


class TestStreamingBasic:
    async def test_large_iterable(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch_streaming(_items_gen(2500), chunk_size=1000)

        assert handle.size == 2500
        assert len(handle.job_handles) == 2500
        assert isinstance(handle.batch_id, UUID)

        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == str(handle.batch_id)

    async def test_small_iterable(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch_streaming(_items_gen(10))

        assert handle.size == 10
        assert len(handle.job_handles) == 10

    async def test_materialized_list_over_the_sized_cap(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        batch_id = UUID("12345678-1234-5678-1234-567812345678")
        items = [_make_item(i) for i in range(1200)]

        handle = await client.enqueue_batch_streaming(items, batch_id=batch_id)

        assert isinstance(handle, BatchHandle)
        assert handle.batch_id == batch_id
        assert handle.size == 1200
        assert len(handle.job_handles) == 1200
        assert handle.item_handles[0].row.payload["value"] == 0
        assert handle.item_handles[-1].row.payload["value"] == 1199
        assert handle.item_handles[0].row.metadata.get("batch_id") == str(batch_id)
        assert handle.item_handles[-1].row.metadata.get("batch_id") == str(batch_id)

    async def test_all_jobs_share_one_batch_id(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch_streaming(_items_gen(2500), chunk_size=1000)

        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == str(handle.batch_id)


class TestStreamingWithPolicy:
    async def test_with_failure_policy(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch_streaming(
            _items_gen(1500),
            chunk_size=1000,
            failure_policy=AbortBatchAfter(3),
        )

        batch_row = backend._batches.get(handle.batch_id)
        assert batch_row is not None
        assert batch_row.failure_threshold == 3
        assert batch_row.expected_size == 1500
        assert batch_row.status == "active"

    async def test_with_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        finalizer = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(value=-1),
        )

        handle = await client.enqueue_batch_streaming(
            _items_gen(10),
            finalizer=finalizer,
        )

        assert handle.finalizer_handle is not None
        assert handle.size == 10
        assert len(handle.job_handles) == 11

        fin_row = await backend.get(handle.finalizer_handle.job_id)
        assert fin_row is not None
        assert "batch_id" not in fin_row.metadata

    async def test_streaming_with_policy_and_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        finalizer = EnqueueItem(
            actor_ref=_test_actor,
            payload=_Payload(value=-1),
        )

        handle = await client.enqueue_batch_streaming(
            _items_gen(20),
            chunk_size=10,
            failure_policy=AbortBatchAfter(5),
            finalizer=finalizer,
        )

        # Batch row must have both finalizer_job_id and failure_threshold set.
        batch_row = backend._batches.get(handle.batch_id)
        assert batch_row is not None
        assert batch_row.failure_threshold == 5
        assert batch_row.finalizer_job_id is not None
        assert batch_row.expected_size == 20

        # Finalizer job must not have batch_id metadata.
        assert handle.finalizer_handle is not None
        fin_row = await backend.get(handle.finalizer_handle.job_id)
        assert fin_row is not None
        assert "batch_id" not in fin_row.metadata


class TestStreamingItemHandles:
    """``BatchHandle.item_handles`` on the streaming arm: items only, finalizer excluded."""

    async def test_mixed_actor_items_use_their_own_result_adapters(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        backend.register_stub(_result_a_actor, lambda payload, ctx: {"a": payload["value"]})
        backend.register_stub(_result_b_actor, lambda payload, ctx: {"b": payload["value"]})
        items = [
            EnqueueItem(actor_ref=_result_a_actor, payload=_Payload(value=1)),
            EnqueueItem(actor_ref=_result_b_actor, payload=_Payload(value=2)),
        ]
        handle = await client.enqueue_batch_streaming(iter(items), chunk_size=1)
        await backend.run_until_drained()

        first, second = handle.item_handles

        assert await first.wait(timeout=1.0) == _ResultA(a=1)
        assert await second.wait(timeout=1.0) == _ResultB(b=2)

    async def test_covers_every_streamed_item_without_a_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        handle = await client.enqueue_batch_streaming(_items_gen(10), chunk_size=4)

        assert len(handle.item_handles) == 10
        assert [h.job_id for h in handle.item_handles] == [h.job_id for h in handle.job_handles]

    async def test_excludes_the_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        finalizer = EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=-1))

        handle = await client.enqueue_batch_streaming(
            _items_gen(10), chunk_size=4, finalizer=finalizer
        )

        assert handle.finalizer_handle is not None
        assert len(handle.item_handles) == handle.size == 10
        assert [h.job_id for h in handle.item_handles] == [
            h.job_id for h in handle.job_handles[:10]
        ]


class TestStreamingValidation:
    async def test_empty_iterable_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="empty"):
            await client.enqueue_batch_streaming(iter([]))

    async def test_invalid_chunk_size_zero_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="chunk_size"):
            await client.enqueue_batch_streaming(_items_gen(5), chunk_size=0)

    async def test_invalid_chunk_size_too_large_raises(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="chunk_size"):
            await client.enqueue_batch_streaming(_items_gen(5), chunk_size=1001)


# ── No-connection path - per-chunk commits, typed refusal ──────────────


@actor(name="batch_streaming_partition_healthy")
async def _partition_healthy(_payload: _Payload) -> None:
    pass


@actor(name="batch_streaming_partition_capped", max_pending=1)
async def _partition_capped(_payload: _Payload) -> None:
    pass


async def test_no_conn_chunk_failure_commits_prefix_and_raises_typed_error() -> None:
    """PIN: with no caller connection each chunk is its own pool
    transaction, so a cap refusal on chunk N leaves chunks 1..N-1 (plus
    the refusing chunk's within-cap actors, under the per-actor
    partition) durably committed, and the call raises the typed batch
    error with STREAM-GLOBAL item indices - everything a caller needs to
    retry only the refused items instead of duplicating the prefix."""
    backend = _make_backend()
    client = _make_client(backend)
    # Fill the capped actor's single slot so its first stream item is
    # refused.
    await backend.enqueue(build_enqueue_args(_partition_capped, _Payload(value=99), max_pending=1))

    def _stream() -> Iterable[EnqueueItem[None]]:
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=0))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=1))
        yield EnqueueItem(actor_ref=_partition_capped, payload=_Payload(value=2))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=3))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=4))

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch_streaming(_stream(), chunk_size=2)

    err = exc_info.value
    # Stream-global: index 2 is the capped item's position in the caller's
    # stream, not its chunk-local position (0) in the failing chunk.
    assert err.refused_indices == {_partition_capped.name: [2]}
    # The committed prefix: chunk 1's two healthy items plus the failing
    # chunk's one healthy item.
    assert err.admitted_count == 3
    healthy_stored = sum(
        1 for row in backend._jobs.values() if row.actor == _partition_healthy.name
    )
    capped_stored = sum(1 for row in backend._jobs.values() if row.actor == _partition_capped.name)
    assert healthy_stored == 3
    # The capped actor admitted nothing past its single stored slot.
    assert capped_stored == 1


class TestStreamingItemQueueOverrides:
    async def test_plain_streaming_item_queue_pins_and_none_stays_unpinned(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), queue="gpu"),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=2)),
        ]

        handle = await client.enqueue_batch_streaming(items, chunk_size=1)

        rows = []
        for item_handle in handle.item_handles:
            row = await backend.get(item_handle.job_id)
            assert row is not None
            rows.append(row)
        rows.sort(key=lambda row: int(row.payload["value"]))  # type: ignore[arg-type]  # Why: payload values are test-controlled ints.
        assert [(row.queue, row.queue_override) for row in rows] == [
            ("gpu", "gpu"),
            (_test_actor.queue, None),
        ]

    async def test_atomic_streaming_finalizer_queue_is_a_durable_override(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        finalizer = EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=9), queue="final_gpu")

        handle = await client.enqueue_batch_streaming(
            [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), queue="gpu")],
            failure_policy=AbortBatchAfter(1),
            finalizer=finalizer,
            chunk_size=1,
        )

        member = await backend.get(handle.item_handles[0].job_id)
        assert member is not None
        assert (member.queue, member.queue_override) == ("gpu", "gpu")
        assert handle.finalizer_handle is not None
        finalizer_row = await backend.get(handle.finalizer_handle.job_id)
        assert finalizer_row is not None
        assert (finalizer_row.queue, finalizer_row.queue_override) == ("final_gpu", "final_gpu")

    @pytest.mark.parametrize(
        "location",
        ["plain-member", "atomic-member", "atomic-finalizer"],
        ids=["plain-member", "atomic-member", "atomic-finalizer"],
    )
    async def test_retiring_override_refused(self, location: str) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        await backend.set_queue_retiring("retiring", True)
        member_queue = "retiring" if location.endswith("member") else None
        finalizer = (
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=9), queue="retiring")
            if location == "atomic-finalizer"
            else None
        )
        with pytest.raises(QueueRetiringError) as exc_info:
            await client.enqueue_batch_streaming(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1), queue=member_queue)],
                failure_policy=(AbortBatchAfter(1) if location.startswith("atomic") else None),
                finalizer=finalizer,
                chunk_size=1,
            )

        assert exc_info.value.queue == "retiring"
        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: refusal writes no rows.
        assert backend._batches == {}  # type: ignore[reportPrivateUsage]  # Why: atomic refusal writes no batch row.

    @pytest.mark.parametrize("atomic", [False, True], ids=["plain", "atomic"])
    async def test_invalid_and_strict_item_queue_validation(self, atomic: bool) -> None:
        backend = _make_backend()
        plain_client = _make_client(backend)
        failure_policy = AbortBatchAfter(1) if atomic else None
        with pytest.raises(ValueError, match="invalid queue name"):
            await plain_client.enqueue_batch_streaming(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue="bad:queue")],
                failure_policy=failure_policy,
            )

        backend.register_actor_config(actor=_test_actor.name, queue="served_queue")
        strict_client = JobsClient(
            backend=backend,
            clock=FakeClock(start=_START),
            settings=TaskQSettings.load_from_dict({"TASKQ_QUEUES_STRICT": "true"}),
        )
        with pytest.raises(UnknownQueueError):
            await strict_client.enqueue_batch_streaming(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue="ghost_queue")],
                failure_policy=failure_policy,
            )

        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: refused input writes no rows.


@pytest.mark.integration
async def test_no_conn_chunk_failure_commits_prefix_on_pg(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The same pin against real Postgres: the no-connection path commits
    each chunk in its own pool transaction, so the committed prefix
    survives the failing chunk's refusal - the durability claim the
    in-memory mirror cannot prove by itself."""
    from taskq.client._jobs import JobsClient as _JobsClient

    from .test_rt_cron_harness import count_jobs, cron_settings, pool_backend

    schema = module_pg_schema.schema_name
    backend = pool_backend(cron_settings(schema), module_pg_pool)
    client = _JobsClient(backend)
    # Fill the capped actor's single slot.
    await backend.enqueue(build_enqueue_args(_partition_capped, _Payload(value=99), max_pending=1))

    def _stream() -> Iterable[EnqueueItem[None]]:
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=0))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=1))
        yield EnqueueItem(actor_ref=_partition_capped, payload=_Payload(value=2))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=3))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=4))

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch_streaming(_stream(), chunk_size=2)

    err = exc_info.value
    assert err.refused_indices == {_partition_capped.name: [2]}
    assert err.admitted_count == 3
    # Chunks 1..N-1 (and the failing chunk's within-cap actor) are
    # durably committed in their own transactions.
    assert await count_jobs(clean_pg_conn, schema, _partition_healthy.name) == 3
    assert await count_jobs(clean_pg_conn, schema, _partition_capped.name) == 1


@pytest.mark.integration
async def test_bare_conn_chunk_failure_commits_prefix_on_pg(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The same pin for a bare caller connection: each chunk commits in its
    own transaction, so the committed prefix and the refusing chunk's
    within-cap actor survive the refusal and the supplied connection is left
    outside a transaction."""
    from taskq.client._jobs import JobsClient as _JobsClient

    from .test_rt_cron_harness import count_jobs, cron_settings, pool_backend

    schema = module_pg_schema.schema_name
    backend = pool_backend(cron_settings(schema), module_pg_pool)
    client = _JobsClient(backend)
    # Fill the capped actor's single slot.
    await backend.enqueue(build_enqueue_args(_partition_capped, _Payload(value=99), max_pending=1))

    def _stream() -> Iterable[EnqueueItem[None]]:
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=0))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=1))
        yield EnqueueItem(actor_ref=_partition_capped, payload=_Payload(value=2))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=3))
        yield EnqueueItem(actor_ref=_partition_healthy, payload=_Payload(value=4))

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch_streaming(_stream(), chunk_size=2, connection=clean_pg_conn)

    err = exc_info.value
    assert err.refused_indices == {_partition_capped.name: [2]}
    assert err.admitted_count == 3
    # Read through a separate connection so only rows committed by the
    # streaming call are visible, never uncommitted rows on clean_pg_conn.
    async with module_pg_pool.acquire() as observer:
        assert await count_jobs(observer, schema, _partition_healthy.name) == 3
        assert await count_jobs(observer, schema, _partition_capped.name) == 1
    assert not clean_pg_conn.is_in_transaction()


# ── Actor-default resolution on both streaming arms ─────────────────────


@actor(name="batch_streaming_defaults_actor", priority=6, tags=["declared"])
async def _defaults_actor(_payload: _Payload) -> None:
    pass


def _stored_client(backend: InMemoryBackend) -> JobsClient:
    return stored_defaults_client(backend, FakeClock(start=_START))


def _defaults_item(value: int, *, tags: list[str] | None = None) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_defaults_actor, payload=_Payload(value=value), tags=tags)


@pytest.mark.parametrize("managed", [False, True], ids=["plain-chunked", "managed-atomic"])
async def test_streaming_arms_apply_declared_defaults(managed: bool) -> None:
    """``literal`` mode (the default) reaches both streaming arms: every streamed
    row carries the actor's declared priority and the union of its declared and
    per-item tags."""
    backend = _make_backend()
    client = _make_client(backend)

    handle = await client.enqueue_batch_streaming(
        (_defaults_item(i, tags=["item"]) for i in range(3)),
        chunk_size=2,
        **({"failure_policy": AbortBatchAfter(1)} if managed else {}),
    )

    assert [(h.row.priority, h.row.tags) for h in handle.item_handles] == [
        (6, ("declared", "item"))
    ] * 3


async def test_plain_stream_applies_stored_defaults_per_chunk() -> None:
    """The chunked (non-atomic) streaming arm resolves the stored snapshot for
    every chunk: stored priority and actor tags reach each written row."""
    backend = _make_backend()
    backend.register_actor_config(
        actor=_defaults_actor.name, default_priority=0, actor_tags=("stored",)
    )
    client = _stored_client(backend)

    handle = await client.enqueue_batch_streaming(
        (_defaults_item(i, tags=["item"]) for i in range(3)), chunk_size=2
    )

    assert handle.size == 3
    rows = list(backend._jobs.values())  # type: ignore[reportPrivateUsage]  # Why: the written rows are the observable output.
    assert [row.priority for row in rows] == [0, 0, 0]
    assert [row.tags for row in rows] == [("stored", "item")] * 3


async def test_plain_stream_refreshes_expired_defaults_between_chunks() -> None:
    """A slow stream must not carry an expired snapshot into later chunks.

    The actor stays the same across chunks, so per-actor cap memoization cannot
    be allowed to skip the cache's TTL check on the next chunk.
    """
    backend = SnapshotCountingBackend(FakeClock(start=_START))
    backend.register_actor_config(
        actor=_defaults_actor.name, default_priority=1, actor_tags=("first",)
    )
    client = JobsClient(
        backend=backend,
        clock=FakeClock(start=_START),
        settings=stored_defaults_settings(),
        capacity_cache_ttl=0,
    )

    def _stream() -> Iterable[EnqueueItem[None]]:
        yield _defaults_item(0)
        backend.register_actor_config(
            actor=_defaults_actor.name, default_priority=2, actor_tags=("second",)
        )
        yield _defaults_item(1)

    handle = await client.enqueue_batch_streaming(_stream(), chunk_size=1)

    assert [(member.row.priority, member.row.tags) for member in handle.item_handles] == [
        (1, ("first",)),
        (2, ("second",)),
    ]
    assert backend.snapshot_reads == 2


async def test_plain_stream_validates_a_chunk_before_resolving_it() -> None:
    """An invalid item in chunk 2 refuses before that chunk's snapshot read:
    chunk 1 has already been resolved and committed, and the reported index
    names the item's position in the caller's stream."""
    backend = SnapshotCountingBackend(FakeClock(start=_START))
    client = _stored_client(backend)

    def _stream() -> Iterable[EnqueueItem[None]]:
        yield _defaults_item(0)
        yield _defaults_item(1)
        yield _defaults_item(2, tags=["not a valid tag"])

    with pytest.raises(ValueError, match=r"item 2 tags: invalid tag"):
        await client.enqueue_batch_streaming(_stream(), chunk_size=2)

    # Only chunk 1's resolution read the snapshot; the invalid chunk failed
    # at validation, before its own resolution and write.
    assert backend.snapshot_reads == 1
    assert len(backend._jobs) == 2  # type: ignore[reportPrivateUsage]  # Why: chunk 1 is the committed prefix.


async def test_atomic_stream_applies_stored_defaults_and_its_finalizer() -> None:
    """The managed (atomic) streaming arm resolves lazily from the single
    pre-warmed snapshot: members and the finalizer carry the stored defaults."""
    backend = _make_backend()
    backend.register_actor_config(
        actor=_defaults_actor.name, default_priority=0, actor_tags=("stored",)
    )
    client = _stored_client(backend)
    finalizer = _defaults_item(-1, tags=["finalizer-call"])

    handle = await client.enqueue_batch_streaming(
        (_defaults_item(i, tags=["item"]) for i in range(3)),
        chunk_size=2,
        failure_policy=AbortBatchAfter(1),
        finalizer=finalizer,
    )

    assert handle.finalizer_handle is not None
    member_rows = [
        member.row
        for member in handle.item_handles
        if member.row.id != handle.finalizer_handle.job_id
    ]
    assert [(row.priority, row.tags) for row in member_rows] == [
        (0, ("stored", "item")),
        (0, ("stored", "item")),
        (0, ("stored", "item")),
    ]
    finalizer_row = await backend.get(handle.finalizer_handle.job_id)
    assert finalizer_row is not None
    assert (finalizer_row.priority, finalizer_row.tags) == (0, ("stored", "finalizer-call"))


async def test_atomic_stream_rolls_back_a_later_invalid_item_with_one_read() -> None:
    """The lazy atomic arm keeps its single entry pre-warm read even when a
    later item fails validation, and nothing is committed."""
    backend = SnapshotCountingBackend(FakeClock(start=_START))
    client = _stored_client(backend)

    def _stream() -> Iterable[EnqueueItem[None]]:
        yield _defaults_item(0)
        yield _defaults_item(1, tags=["not a valid tag"])

    with pytest.raises(ValueError, match=r"item 1 tags: invalid tag"):
        await client.enqueue_batch_streaming(
            _stream(), chunk_size=1, failure_policy=AbortBatchAfter(1)
        )

    assert backend.snapshot_reads == 1
    assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: the atomic unit rolled back.


@pytest.mark.parametrize("managed", [False, True], ids=["plain-chunked", "managed-atomic"])
async def test_streaming_explicit_priority_zero_wins_over_the_stored_default(
    managed: bool,
) -> None:
    """An explicit zero is not mistaken for an omitted priority on either
    streaming arm; only the item that omitted it inherits the stored default."""
    backend = _make_backend()
    backend.register_actor_config(actor=_defaults_actor.name, default_priority=9)
    client = _stored_client(backend)
    items = [
        _defaults_item(0),
        EnqueueItem(actor_ref=_defaults_actor, payload=_Payload(value=1), priority=0),
    ]

    handle = await client.enqueue_batch_streaming(
        iter(items),
        chunk_size=1,
        **({"failure_policy": AbortBatchAfter(1)} if managed else {}),
    )

    assert [member.row.priority for member in handle.item_handles] == [9, 0]
