"""Unit tests for modified enqueue_batch with failure_policy and finalizer."""

from collections.abc import Generator
from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import BaseModel

import taskq.obs as obs_mod
from taskq import actor
from taskq.batch import BatchHandle, EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._handle import JobHandle
from taskq.client._jobs import JobsClient
from taskq.exceptions import PayloadValidationError, QueueRetiringError, UnknownQueueError
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.otel import setup_tracer
from tests._actor_defaults import SnapshotCountingBackend, stored_defaults_client

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _Payload(BaseModel):
    value: int = 0


class _FinalizerPayload(BaseModel):
    batch_id_str: str = ""


class _NulStrPayload(BaseModel):
    text: str = ""


@actor(name="batch_policy_test_actor")
async def _test_actor(_payload: _Payload) -> None:
    pass


@actor(name="batch_finalizer_actor")
async def _finalizer_actor(_payload: _FinalizerPayload) -> None:
    pass


@actor(name="batch_nul_test_actor")
async def _nul_str_actor(_payload: _NulStrPayload) -> None:
    pass


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(start=_START))


def _make_client(backend: InMemoryBackend) -> JobsClient:
    return JobsClient(backend=backend, clock=FakeClock(start=_START))


def _make_item(value: int = 0) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=value))


def _make_finalizer(batch_id: UUID) -> EnqueueItem[None]:
    return EnqueueItem(
        actor_ref=_finalizer_actor,
        payload=_FinalizerPayload(batch_id_str=str(batch_id)),
    )


class TestBatchRowCreation:
    async def test_creates_batch_row_when_policy_set(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(5)]

        handle = await client.enqueue_batch(items, failure_policy=AbortBatchAfter(3))

        batch_row = backend._batches.get(handle.batch_id)
        assert batch_row is not None
        assert batch_row.failure_threshold == 3
        assert batch_row.expected_size == 5
        assert batch_row.status == "active"

    async def test_no_batch_row_when_policy_none(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(5)]

        handle = await client.enqueue_batch(items)

        assert handle.batch_id not in backend._batches

    async def test_originating_actor_is_none_for_direct_client(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items, failure_policy=AbortBatchAfter(2))

        batch_row = backend._batches.get(handle.batch_id)
        assert batch_row is not None
        assert batch_row.originating_actor is None

    async def test_batch_items_and_finalizer_inherit_or_override_trace_context(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Batch defaults are captured once; explicit item values take precedence."""
        backend = _make_backend()
        client = _make_client(backend)
        setup_tracer(monkeypatch)
        tracer = obs_mod.get_tracer()
        item_trace_id = "a" * 32
        item_span_id = "b" * 16
        finalizer_trace_id = "c" * 32
        finalizer_span_id = "d" * 16

        with tracer.start_as_current_span("request") as request_span:
            context = request_span.get_span_context()
            handle = await client.enqueue_batch(
                [
                    _make_item(1),
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(value=2),
                        trace_id=item_trace_id,
                        span_id=item_span_id,
                    ),
                ],
                finalizer=EnqueueItem(
                    actor_ref=_finalizer_actor,
                    payload=_FinalizerPayload(batch_id_str="trace-test"),
                    trace_id=finalizer_trace_id,
                    span_id=finalizer_span_id,
                ),
            )

        inherited = await backend.get(handle.job_handles[0].job_id)
        overridden = await backend.get(handle.job_handles[1].job_id)
        assert handle.finalizer_handle is not None
        finalizer = await backend.get(handle.finalizer_handle.job_id)
        assert inherited is not None
        assert overridden is not None
        assert finalizer is not None
        assert inherited.trace_id == format(context.trace_id, "032x")
        assert inherited.span_id == format(context.span_id, "016x")
        assert (overridden.trace_id, overridden.span_id) == (item_trace_id, item_span_id)
        assert (finalizer.trace_id, finalizer.span_id) == (
            finalizer_trace_id,
            finalizer_span_id,
        )

    async def test_streaming_batch_keeps_call_trace_context_across_chunks(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A generator's later span changes cannot change the batch's defaults."""
        backend = _make_backend()
        client = _make_client(backend)
        setup_tracer(monkeypatch)
        tracer = obs_mod.get_tracer()

        def items() -> Generator[EnqueueItem[None], None, None]:
            yield _make_item(1)
            with tracer.start_as_current_span("later-span"):
                yield _make_item(2)

        with tracer.start_as_current_span("request") as request_span:
            context = request_span.get_span_context()
            handle = await client.enqueue_batch_streaming(items(), chunk_size=1)

        rows = [await backend.get(item.job_id) for item in handle.job_handles]
        assert all(row is not None for row in rows)
        assert [(row.trace_id, row.span_id) for row in rows if row is not None] == [
            (format(context.trace_id, "032x"), format(context.span_id, "016x")),
            (format(context.trace_id, "032x"), format(context.span_id, "016x")),
        ]


class TestFinalizerEnqueue:
    async def test_finalizer_not_stamped_with_batch_id(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(
            items,
            finalizer=_make_finalizer(UUID(int=0)),
        )

        assert handle.finalizer_handle is not None
        fin_row = await backend.get(handle.finalizer_handle.job_id)
        assert fin_row is not None
        assert "batch_id" not in fin_row.metadata

    async def test_finalizer_handle_separate_from_children(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(4)]

        handle = await client.enqueue_batch(
            items,
            finalizer=_make_finalizer(UUID(int=0)),
        )

        assert handle.finalizer_handle is not None
        assert isinstance(handle.finalizer_handle, JobHandle)
        assert handle.size == 4
        assert len(handle.job_handles) == 5
        assert handle.job_handles[-1] is handle.finalizer_handle

    async def test_finalizer_job_id_on_batch_row(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(
            items,
            failure_policy=AbortBatchAfter(2),
            finalizer=_make_finalizer(UUID(int=0)),
        )

        batch_row = backend._batches.get(handle.batch_id)
        assert batch_row is not None
        assert batch_row.finalizer_job_id is not None
        assert handle.finalizer_handle is not None
        assert batch_row.finalizer_job_id == handle.finalizer_handle.job_id


class TestChildBatchIdMetadata:
    async def test_child_jobs_have_batch_id_in_metadata(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(
            items,
            failure_policy=AbortBatchAfter(2),
            finalizer=_make_finalizer(UUID(int=0)),
        )

        for i in range(3):
            h = handle.job_handles[i]
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == str(handle.batch_id)

    async def test_child_jobs_have_batch_id_without_policy_or_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(items)

        for h in handle.job_handles:
            row = await backend.get(h.job_id)
            assert row is not None
            assert row.metadata.get("batch_id") == str(handle.batch_id)


class TestBatchHandleWithFinalizer:
    async def test_handle_is_valid(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(
            items,
            finalizer=_make_finalizer(UUID(int=0)),
        )

        assert isinstance(handle, BatchHandle)
        assert handle.size == 3
        assert handle.finalizer_handle is not None
        assert handle.finalizer_handle.job_id is not None

    async def test_finalizer_without_policy_creates_batch_row(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(
            items,
            finalizer=_make_finalizer(UUID(int=0)),
        )

        # C3: finalizer-only batches create a batch row (failure_threshold=None)
        # for list_batches discoverability and finalizer_job_id auto-exclusion.
        batch_row = backend._batches.get(handle.batch_id)
        assert batch_row is not None
        assert batch_row.failure_threshold is None
        assert batch_row.finalizer_job_id is not None
        assert batch_row.expected_size == 3

    async def test_item_handles_exclude_the_finalizer(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [_make_item(i) for i in range(3)]

        handle = await client.enqueue_batch(
            items,
            finalizer=_make_finalizer(UUID(int=0)),
        )

        assert handle.finalizer_handle is not None
        assert len(handle.item_handles) == handle.size == 3
        assert [h.job_id for h in handle.item_handles] == [h.job_id for h in handle.job_handles[:3]]
        assert all(h.job_id != handle.finalizer_handle.job_id for h in handle.item_handles)


class TestNulPayloadAttribution:
    """A NUL riding in one item's payload (pydantic accepts NUL in str
    fields, so client-side validation cannot catch it) surfaces through
    ``JobsClient.enqueue_batch`` as the per-item-annotated
    ``PayloadValidationError`` - the same sanitized annotation contract the
    shared payload-validation boundary establishes for pydantic failures -
    with the whole batch refused atomically."""

    async def test_nul_in_one_item_names_it_through_client(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        # A str field pydantic happily validates (NUL is a legal codepoint
        # in a str) - so client-side validation cannot catch it; the
        # backend serialization layer must.
        items = [_make_item(i) for i in range(3)]
        items[1] = EnqueueItem(
            actor_ref=_nul_str_actor, payload=_NulStrPayload(text="bad\x00value")
        )

        with pytest.raises(PayloadValidationError) as exc_info:
            await client.enqueue_batch(items)

        msg = str(exc_info.value)
        assert "item 1" in msg
        assert "payload" in msg
        assert "batch_nul_test_actor" in msg
        assert exc_info.value.validation_errors[0]["loc"] == ("payload",)
        # All-or-nothing: the two clean items were not admitted.
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check


# ── Actor-default resolution on the materialized batch arm ─────────────


@actor(
    name="batch_defaults_member",
    priority=6,
    tags=["member-default", "shared"],
)
async def _defaults_member(_payload: _Payload) -> None:
    pass


@actor(
    name="batch_defaults_finalizer",
    priority=4,
    tags=["finalizer-default"],
)
async def _defaults_finalizer_actor(_payload: _FinalizerPayload) -> None:
    pass


def _defaults_items(count: int = 2) -> list[EnqueueItem[None]]:
    return [
        EnqueueItem(actor_ref=_defaults_member, payload=_Payload(value=i), tags=["item"])
        for i in range(count)
    ]


def _defaults_finalizer() -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_defaults_finalizer_actor, payload=_FinalizerPayload())


async def test_literal_mode_stamps_declared_defaults_on_members_and_finalizer() -> None:
    """``literal`` mode: every member and the managed batch's finalizer carry
    their actor's declared priority and the union of declared and per-item tags."""
    backend = _make_backend()
    client = _make_client(backend)

    handle = await client.enqueue_batch(
        _defaults_items(), failure_policy=AbortBatchAfter(1), finalizer=_defaults_finalizer()
    )

    for member in handle.job_handles[:2]:
        assert member.row.priority == 6
        assert member.row.tags == ("member-default", "shared", "item")
    assert handle.finalizer_handle is not None
    assert handle.finalizer_handle.row.priority == 4
    assert handle.finalizer_handle.row.tags == ("finalizer-default",)


async def test_stored_mode_stamps_stored_defaults_on_members_and_finalizer() -> None:
    """``stored`` mode reaches the materialized managed batch and its finalizer
    with the same rule as the scalar arm: stored non-NULL values win, and the
    stored tags replace the declared ones instead of merging behind them."""
    backend = _make_backend()
    backend.register_actor_config(
        actor=_defaults_member.name, default_priority=0, actor_tags=("stored-member",)
    )
    backend.register_actor_config(actor=_defaults_finalizer_actor.name, default_priority=2)
    client = stored_defaults_client(backend, FakeClock(start=_START))

    handle = await client.enqueue_batch(
        _defaults_items(), failure_policy=AbortBatchAfter(1), finalizer=_defaults_finalizer()
    )

    for member in handle.job_handles[:2]:
        assert member.row.priority == 0
        assert member.row.tags == ("stored-member", "item")
    assert handle.finalizer_handle is not None
    assert handle.finalizer_handle.row.priority == 2
    # Stored actor_tags is NULL, so the finalizer keeps its declared tags.
    assert handle.finalizer_handle.row.tags == ("finalizer-default",)


async def test_stored_mode_item_priority_wins_over_the_stored_default() -> None:
    """Call > stored on the batch arm too: an item's explicit ``priority=0``
    is not replaced by the stored default."""
    backend = _make_backend()
    backend.register_actor_config(actor=_defaults_member.name, default_priority=9)
    client = stored_defaults_client(backend, FakeClock(start=_START))
    items = [
        EnqueueItem(actor_ref=_defaults_member, payload=_Payload(), priority=0),
        EnqueueItem(actor_ref=_defaults_member, payload=_Payload()),
    ]

    handle = await client.enqueue_batch(items)

    assert [member.row.priority for member in handle.job_handles] == [0, 9]


async def test_stored_mode_invalid_item_refuses_before_any_snapshot_read() -> None:
    """The fail-at-the-door contract survives the resolution pass: an invalid
    item refuses with zero backend I/O, so a stored-mode client pays no
    ``actor_config`` read for input it never writes."""
    backend = SnapshotCountingBackend(FakeClock(start=_START))
    client = stored_defaults_client(backend, FakeClock(start=_START))
    items = [
        EnqueueItem(actor_ref=_defaults_member, payload=_Payload(value=0)),
        EnqueueItem(
            actor_ref=_defaults_member,
            payload=_Payload(value=1),
            tags=["not a valid tag"],
        ),
    ]

    with pytest.raises(ValueError, match="invalid tag"):
        await client.enqueue_batch(items)

    assert backend.snapshot_reads == 0
    assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: the batch must write nothing.


async def test_scope_without_key_refuses_batch_and_finalizer_before_any_write() -> None:
    """A non-empty ``idempotency_scope`` with ``idempotency_key=None`` would
    silently disable idempotency (the partial unique index only fires when a
    key is present), so the materialized batch arm refuses it, naming the
    failing item's coordinate, and so does the finalizer arm, both before
    any write."""
    backend = _make_backend()
    client = _make_client(backend)

    with pytest.raises(
        ValueError, match=r"idempotency_scope for item 1.*idempotency_key for item 1"
    ):
        await client.enqueue_batch(
            [
                EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=0)),
                EnqueueItem(
                    actor_ref=_test_actor,
                    payload=_Payload(value=1),
                    idempotency_scope="run-1",
                ),
            ]
        )
    with pytest.raises(ValueError, match=r"idempotency_scope.*idempotency_key"):
        await client.enqueue_batch(
            [EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=0))],
            finalizer=EnqueueItem(
                actor_ref=_finalizer_actor,
                payload=_FinalizerPayload(),
                idempotency_scope="run-1",
            ),
        )

    assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: the batch must write nothing.


async def test_scope_with_key_is_accepted_on_the_batch_arm() -> None:
    """The pairing refusal is not a blanket refusal: a scope with a key
    still enqueues."""
    backend = _make_backend()
    client = _make_client(backend)

    handle = await client.enqueue_batch(
        [
            EnqueueItem(
                actor_ref=_test_actor,
                payload=_Payload(value=0),
                idempotency_key="k",
                idempotency_scope="run-1",
            )
        ]
    )

    assert len(handle.job_handles) == 1


# ── Durable queue overrides on EnqueueItem ─────────────────────────────


class TestBatchItemQueueOverrides:
    async def test_item_queue_pins_and_none_stays_unpinned(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        items = [
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=0), queue="gpu"),
            EnqueueItem(actor_ref=_test_actor, payload=_Payload(value=1)),
        ]

        handle = await client.enqueue_batch(items, finalizer=_make_finalizer(UUID(int=0)))

        rows = [await backend.get(h.job_id) for h in handle.item_handles]
        assert rows[0] is not None and rows[1] is not None
        assert (rows[0].queue, rows[0].queue_override) == ("gpu", "gpu")
        assert (rows[1].queue, rows[1].queue_override) == (_test_actor.queue, None)
        assert handle.finalizer_handle is not None
        finalizer_row = await backend.get(handle.finalizer_handle.job_id)
        assert finalizer_row is not None
        assert finalizer_row.queue == _finalizer_actor.queue
        assert finalizer_row.queue_override is None

    async def test_finalizer_queue_is_a_durable_override(self) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        finalizer = EnqueueItem(
            actor_ref=_finalizer_actor,
            payload=_FinalizerPayload(),
            queue="final_gpu",
        )

        handle = await client.enqueue_batch([_make_item()], finalizer=finalizer)

        assert handle.finalizer_handle is not None
        row = await backend.get(handle.finalizer_handle.job_id)
        assert row is not None
        assert (row.queue, row.queue_override) == ("final_gpu", "final_gpu")

    @pytest.mark.parametrize("bad_queue", ["bad:queue", "bad\x00queue"])
    async def test_invalid_item_queue_is_refused_before_any_write(self, bad_queue: str) -> None:
        backend = _make_backend()
        client = _make_client(backend)

        with pytest.raises(ValueError, match="invalid queue name"):
            await client.enqueue_batch(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue=bad_queue)]
            )

        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: refused input writes no rows.

    async def test_item_queue_still_applies_strict_queue_validation(self) -> None:
        backend = _make_backend()
        backend.register_actor_config(actor=_test_actor.name, queue="served_queue")
        client = JobsClient(
            backend=backend,
            clock=FakeClock(start=_START),
            settings=TaskQSettings.load_from_dict({"TASKQ_QUEUES_STRICT": "true"}),
        )

        with pytest.raises(UnknownQueueError):
            await client.enqueue_batch(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue="ghost_queue")]
            )
        with pytest.raises(UnknownQueueError):
            await client.enqueue_batch(
                [EnqueueItem(actor_ref=_test_actor, payload=_Payload(), queue="served_queue")],
                finalizer=EnqueueItem(
                    actor_ref=_finalizer_actor,
                    payload=_FinalizerPayload(),
                    queue="ghost_queue",
                ),
            )

        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: strict refusal writes no rows.

    @pytest.mark.parametrize("target", ["member", "finalizer"], ids=["member", "finalizer"])
    async def test_retiring_override_refuses_whole_managed_batch(self, target: str) -> None:
        backend = _make_backend()
        client = _make_client(backend)
        await backend.set_queue_retiring("retiring", True)
        member_queue = "retiring" if target == "member" else None
        finalizer_queue = "retiring" if target == "finalizer" else None

        with pytest.raises(QueueRetiringError) as exc_info:
            await client.enqueue_batch(
                [
                    EnqueueItem(
                        actor_ref=_test_actor,
                        payload=_Payload(),
                        queue=member_queue,
                    )
                ],
                failure_policy=AbortBatchAfter(1),
                finalizer=EnqueueItem(
                    actor_ref=_finalizer_actor,
                    payload=_FinalizerPayload(),
                    queue=finalizer_queue,
                ),
            )

        assert exc_info.value.queue == "retiring"
        assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: atomic refusal writes no rows.
        assert backend._batches == {}  # type: ignore[reportPrivateUsage]  # Why: atomic refusal writes no batch row.
