"""Unit tests for SubJobEnqueuer and EnqueueItem.

Pure-Python tests against the in-memory backend. No PG required.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast
from uuid import UUID

import asyncpg
import pytest
import structlog
from pydantic import BaseModel, TypeAdapter

import taskq.obs as obs_mod
from taskq._ids import new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend._protocol import ActorSnapshot, BatchRow, EnqueueArgs, IdentityKey, JobId, JobRow
from taskq.batch import BatchHandle, EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._capacity import ActorCapacityCache
from taskq.client._enqueuer import (
    SubJobEnqueuer,
    _root_job_id_var,
    current_root_job_id,
    replay_pending_operations,
)
from taskq.client._handle import JobHandle
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.context import JobContext
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
    PartialBatchError,
    PayloadValidationError,
    SubEnqueueError,
)
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.otel import setup_tracer
from tests._actor_defaults import SnapshotCountingBackend

_SENTINEL_POOL = object()


class _Payload(BaseModel):
    value: str = "test"


class _OtherPayload(BaseModel):
    """A payload model none of these actors declare, for the refusal paths."""

    n: int = 0


class _Result(BaseModel):
    ok: bool = True


def _make_actor_ref(
    *,
    name: str = "child_actor",
    queue: str = "default",
    singleton: bool = False,
    unique_for: timedelta | None = None,
    max_pending: int | None = None,
) -> ActorRef[_Payload, _Result]:
    async def _handler(payload: _Payload) -> _Result:
        return _Result()

    return ActorRef(
        name=name,
        queue=queue,
        fn=_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=_Payload,
        result_adapter=TypeAdapter(_Result),
        retry=__import__("taskq.retry", fromlist=["RetryPolicy"]).RetryPolicy(),
        result_ttl=None,
        singleton=singleton,
        unique_for=unique_for,
        max_pending=max_pending,
    )


def _make_backend() -> InMemoryBackend:
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    return InMemoryBackend(clock=clock)


def test_injected_cache_does_not_bypass_actor_defaults_validation() -> None:
    backend = _make_backend()
    shared_cache = _make_enqueuer(backend=backend).capacity_cache

    with pytest.raises(ValueError, match="actor_defaults"):
        SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=_SENTINEL_POOL,  # type: ignore[arg-type]  # Why: no pool is used before constructor validation refuses.
            backend=backend,
            capacity_cache=shared_cache,
            actor_defaults=cast("Any", "bogus"),
        )


@pytest.mark.parametrize(
    ("cache_mode", "requested_mode"),
    [("literal", "stored"), ("stored", "literal")],
    ids=["stored-request-ignored", "literal-request-ignored"],
)
def test_injected_cache_rejects_actor_defaults_mismatch(
    cache_mode: Literal["literal", "stored"], requested_mode: Literal["literal", "stored"]
) -> None:
    backend = _make_backend()
    shared_cache = ActorCapacityCache(backend, actor_defaults=cache_mode)

    with pytest.raises(ValueError, match=r"actor_defaults.*capacity_cache"):
        SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=_SENTINEL_POOL,  # type: ignore[arg-type]  # Why: no pool is used before constructor validation refuses.
            backend=backend,
            capacity_cache=shared_cache,
            actor_defaults=requested_mode,
        )


def _make_enqueuer(
    *,
    loop_scope_resolved: dict[type, object] | None = None,
    worker_pool: object | None = None,
    allow_autonomous: bool = False,
    warn_on_autonomous_fallback: bool = True,
    backend: InMemoryBackend | None = None,
    clock: FakeClock | None = None,
) -> SubJobEnqueuer:
    if backend is None:
        backend = _make_backend()
    if clock is None:
        clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    return SubJobEnqueuer(
        loop_scope_resolved=loop_scope_resolved,
        worker_pool=worker_pool,  # type: ignore[arg-type] # Why: tests pass a plain object sentinel for worker_pool to satisfy the "pool is not None" guard; the autonomous path never calls pool.acquire()
        backend=backend,
        clock=clock,
        allow_autonomous=allow_autonomous,
        warn_on_autonomous_fallback=warn_on_autonomous_fallback,
    )


class _StubConn:
    """Minimal asyncpg.Connection stand-in for LOOP-scope resolved dict."""


# ── Sub-enqueue uses loop-scope conn when available ──────────────


async def test_loop_scope_conn_buffers_in_memory() -> None:
    """With a LOOP-scope conn on an in-memory backend, enqueue buffers."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue(ref, _Payload())

    assert enqueuer.pending_count == 1
    assert handle._row.id == enqueuer.pending_items[0].id
    assert handle._row.id not in backend._jobs


async def test_buffer_empty_until_flush() -> None:
    """Backend _jobs is empty until flush_buffer is called."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload())
    assert len(backend._jobs) == 0

    await enqueuer.flush_buffer()
    assert len(backend._jobs) == 1


# ── Sub-enqueue falls back to worker pool ────────────────────────


async def test_no_loop_scope_uses_autonomous_path() -> None:
    """Without LOOP-scope conn, enqueue goes autonomous (no buffer)."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue(ref, _Payload())

    assert len(backend._jobs) == 1
    assert enqueuer.pending_count == 0
    assert backend._jobs[handle._row.id] is not None


# ── Explicit connection= override ────────────────────────────────


async def test_explicit_connection_bypasses_the_buffer() -> None:
    """Explicit connection= bypasses buffer and inserts directly."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    explicit_conn = _StubConn()
    handle = await enqueuer.enqueue(ref, _Payload(), connection=explicit_conn)

    assert len(backend._jobs) == 1
    assert enqueuer.pending_count == 0
    assert backend._jobs[handle._row.id] is not None


# ── Per-100 periodic re-warn ─────────────────────────────────────


async def test_one_hundred_autonomous_enqueues_all_land() -> None:
    """100 autonomous enqueues all land in the backend."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    with structlog.testing.capture_logs() as logs:
        for _ in range(100):
            await enqueuer.enqueue(ref, _Payload())

    assert len(backend._jobs) == 100
    assert enqueuer._autonomous_enqueue_count == 100
    fallback_warnings = [
        entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"
    ]
    assert len(fallback_warnings) == 1
    assert fallback_warnings[0]["autonomous_enqueue_count"] == 100


async def test_per_100_autonomous_warning_fires_at_each_hundred_boundary() -> None:
    """With warnings left on, the recurring warning fires at 100 and 200."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    with structlog.testing.capture_logs() as logs:
        for _ in range(200):
            await enqueuer.enqueue(ref, _Payload())

    warning_boundaries = [
        (entry["autonomous_enqueue_count"], entry["log_level"])
        for entry in logs
        if entry["event"] == "sub_enqueue_autonomous_fallback"
    ]
    assert warning_boundaries == [(100, "warning"), (200, "warning")]


async def test_warning_suppressed_still_lands_writes_and_counts() -> None:
    """``warn_on_autonomous_fallback=False`` silences every per-100 warning
    while all writes land and the autonomous counter keeps accounting."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        warn_on_autonomous_fallback=False,
    )
    ref = _make_actor_ref()
    assert enqueuer.warn_on_autonomous_fallback is False

    with structlog.testing.capture_logs() as logs:
        for _ in range(205):
            await enqueuer.enqueue(ref, _Payload())

    assert len(backend._jobs) == 205
    assert enqueuer._autonomous_enqueue_count == 205
    assert [entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"] == []


async def test_warning_suppressed_plain_batch_writes_all_and_counts_them() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        warn_on_autonomous_fallback=False,
    )
    ref = _make_actor_ref()

    with structlog.testing.capture_logs() as logs:
        batch = await enqueuer.enqueue_batch([_item(ref, str(index)) for index in range(100)])

    assert len(batch.item_handles) == 100
    assert len(backend._jobs) == 100
    assert enqueuer._autonomous_enqueue_count == 100
    assert [entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"] == []


async def test_warning_suppressed_plain_batch_counts_only_admitted_members_on_failure() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        warn_on_autonomous_fallback=False,
    )
    ref = _make_actor_ref()
    original_enqueue = backend.enqueue
    call_count = 0

    async def _failing_enqueue(args: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 50:
            raise RuntimeError("synthetic item failure")
        return await original_enqueue(args)

    backend.enqueue = _failing_enqueue  # type: ignore[assignment] # Why: test injects a failing enqueue to exercise the partial-failure arm.

    with structlog.testing.capture_logs() as logs, pytest.raises(PartialBatchError) as exc_info:
        await enqueuer.enqueue_batch([_item(ref, str(index)) for index in range(100)])

    assert exc_info.value.succeeded_count == 99
    assert len(backend._jobs) == 99
    assert enqueuer._autonomous_enqueue_count == 99
    assert [entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"] == []


async def test_warning_suppressed_managed_batch_still_writes_and_counts() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        warn_on_autonomous_fallback=False,
    )
    ref = _make_actor_ref()

    with structlog.testing.capture_logs() as logs:
        batch = await enqueuer.enqueue_batch(
            [_item(ref, str(index)) for index in range(99)],
            failure_policy=AbortBatchAfter(2),
            finalizer=_finalizer_item(),
        )

    assert len(batch.job_handles) == 100
    assert enqueuer._autonomous_enqueue_count == 100
    assert await backend.get_batch(batch.batch_id) is not None
    for handle in batch.job_handles:
        assert await backend.get(handle.job_id) is not None
    assert [entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"] == []


async def test_warning_suppressed_loop_conn_still_uses_transactional_path() -> None:
    """Suppressing the warning never changes connection resolution: a
    LOOP-scope connection still buffers transactionally instead of writing
    through the autonomous arm."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()},
        backend=backend,
        warn_on_autonomous_fallback=False,
    )
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue(ref, _Payload())

    assert enqueuer.pending_count == 1
    assert handle.job_id not in backend._jobs
    assert enqueuer._autonomous_enqueue_count == 0
    await enqueuer.flush_buffer()
    assert await backend.get(handle.job_id) is not None


# ── Parent succeeds → buffer flushed; rows visible ──────────────


async def test_flush_makes_rows_visible() -> None:
    """Two enqueues via buffer; flush makes both rows visible."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"))
    await enqueuer.enqueue(ref, _Payload(value="b"))

    assert len(backend._jobs) == 0

    await enqueuer.flush_buffer()

    assert len(backend._jobs) == 2


# ── Parent raises Transient → discard_buffer ─────────────────────


async def test_discard_buffer_on_transient_failure() -> None:
    """discard_buffer on transient failure; rows not in _jobs."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"))
    await enqueuer.enqueue(ref, _Payload(value="b"))

    enqueuer.discard_buffer()

    assert len(backend._jobs) == 0
    assert enqueuer.pending_count == 0


# ── Parent raises Snooze → discard_buffer ────────────────────────


async def test_discard_buffer_on_snooze() -> None:
    """discard_buffer on Snooze; rows not in _jobs."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"))
    enqueuer.discard_buffer()

    assert len(backend._jobs) == 0


# ── Parent raises RetryAfter → discard_buffer ────────────────────


async def test_discard_buffer_on_retry_after() -> None:
    """discard_buffer on RetryAfter; rows not in _jobs."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"))
    enqueuer.discard_buffer()

    assert len(backend._jobs) == 0


# ── Idempotency_key dedup respected during flush ─────────────────


async def test_idempotency_key_dedup_during_flush() -> None:
    """Two items with the same idempotency_key; flush yields one row."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"), idempotency_key="key1")
    await enqueuer.enqueue(ref, _Payload(value="b"), idempotency_key="key1")

    await enqueuer.flush_buffer()

    assert len(backend._jobs) == 1


# ── enqueue() outside actor body raises RuntimeError ─────────────


@pytest.mark.parametrize(
    "warn_on_autonomous_fallback", [True, False], ids=["warning_enabled", "warning_disabled"]
)
async def test_outside_actor_body_raises(warn_on_autonomous_fallback: bool) -> None:
    """enqueue with worker_pool=None and no LOOP-scope conn raises RuntimeError,
    independently of the warning setting."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=None,
        backend=backend,
        clock=clock,
        warn_on_autonomous_fallback=warn_on_autonomous_fallback,
    )
    ref = _make_actor_ref()

    with pytest.raises(RuntimeError, match=r"ctx\.jobs is only available inside an actor body"):
        await enqueuer.enqueue(ref, _Payload())


async def test_allow_autonomous_enqueues_without_a_pool() -> None:
    """``allow_autonomous=True`` opens the autonomous arm for a backend that
    writes without a driver: the row lands with no pool in sight."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=None, allow_autonomous=True, backend=backend)
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue(ref, _Payload(value="a"))

    assert await backend.get(handle.job_id) is not None


async def test_allow_autonomous_enqueue_batch_without_a_pool() -> None:
    """The plain batch arm is autonomous under the flag too."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=None, allow_autonomous=True, backend=backend)
    ref = _make_actor_ref()

    batch = await enqueuer.enqueue_batch([_item(ref, "a"), _item(ref, "b")])

    for handle in batch.item_handles:
        assert await backend.get(handle.job_id) is not None


async def test_allow_autonomous_managed_batch_without_a_pool() -> None:
    """A batch carrying a failure policy and a finalizer is autonomous under
    the flag: the batch row, its members, and the finalizer are one unit."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=None, allow_autonomous=True, backend=backend)
    ref = _make_actor_ref()

    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a")],
        failure_policy=AbortBatchAfter(2),
        finalizer=_finalizer_item(),
    )

    assert await backend.get_batch(batch.batch_id) is not None
    for handle in batch.job_handles:
        assert await backend.get(handle.job_id) is not None


# ── Buffer handle id stability ──────────────────────────────────────────


async def test_buffer_handle_id_stable_after_flush() -> None:
    """Buffer-path handle id matches flushed row id."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue(ref, _Payload())
    buffered_id = handle._row.id

    await enqueuer.flush_buffer()

    assert buffered_id in backend._jobs
    flushed_row = backend._jobs[buffered_id]
    assert flushed_row.id == buffered_id


# ── flush_buffer logs per-item errors and continues ──────────────────────


async def test_flush_buffer_raises_sub_enqueue_error_on_failure() -> None:
    """Per-item flush failures are collected and re-raised as SubEnqueueError."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"))
    await enqueuer.enqueue(ref, _Payload(value="b"))

    original_enqueue = backend.enqueue
    call_count = 0

    async def _failing_enqueue(args: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("synthetic flush failure")
        return await original_enqueue(args)

    backend.enqueue = _failing_enqueue  # type: ignore[assignment] # Why: test injects a failing enqueue to exercise the SubEnqueueError path in flush_buffer

    with pytest.raises(SubEnqueueError) as exc_info:
        await enqueuer.flush_buffer()

    assert len(exc_info.value.failed_items) == 1
    assert len(backend._jobs) == 1
    assert enqueuer.pending_count == 0


async def test_flush_buffer_logs_renamed_error_fields_on_failure() -> None:
    """sub_enqueue_flush_error carries error_class/error_message - not the
    pre-rename ``message`` field."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="a"))

    async def _failing_enqueue(args: object) -> object:
        raise RuntimeError("pg down")

    backend.enqueue = _failing_enqueue  # type: ignore[assignment] # Why: test injects a failing enqueue to pin the sub_enqueue_flush_error log fields

    with structlog.testing.capture_logs() as captured, pytest.raises(SubEnqueueError):
        await enqueuer.flush_buffer()

    flush_errors = [e for e in captured if e.get("event") == "sub_enqueue_flush_error"]
    assert len(flush_errors) == 1
    entry = flush_errors[0]
    assert entry["error_class"] == "RuntimeError"
    assert entry["error_message"] == "pg down"
    assert "message" not in entry


# ── EnqueueItem dataclass ────────────────────────────────────────────────


def test_enqueue_item_frozen() -> None:
    """EnqueueItem is frozen."""
    from pydantic import ValidationError

    ref = _make_actor_ref()
    item = EnqueueItem(actor_ref=ref, payload=_Payload())
    with pytest.raises(ValidationError):
        item.priority = 99  # type: ignore[misc] # Why: assigning to frozen model to assert ValidationError


def test_enqueue_item_defaults() -> None:
    """EnqueueItem defaults match the spec."""
    ref = _make_actor_ref()
    item = EnqueueItem(actor_ref=ref, payload=_Payload())
    assert item.scheduled_at is None
    assert item.priority is None
    assert item.fairness_key is None
    assert item.metadata == {}


# ── enqueue_batch ─────────────────────────────────────────────────────────


async def test_enqueue_batch_returns_handles() -> None:
    """enqueue_batch returns one BatchHandle containing a handle per item."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
    ]
    batch = await enqueuer.enqueue_batch(items)

    assert len(batch.item_handles) == 2
    assert batch.size == 2
    assert batch.finalizer_handle is None
    assert len(backend._jobs) == 2


async def test_enqueue_batch_with_connection() -> None:
    """enqueue_batch threads connection= through to each item."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    explicit_conn = _StubConn()
    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
    ]
    handles = await enqueuer.enqueue_batch(items, connection=explicit_conn)

    assert len(handles.item_handles) == 2
    assert len(backend._jobs) == 2
    assert enqueuer.pending_count == 0


async def test_subjob_batch_inherits_and_overrides_trace_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()
    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()
    explicit_trace_id = "a" * 32
    explicit_span_id = "b" * 16

    with tracer.start_as_current_span("actor-request") as request_span:
        context = request_span.get_span_context()
        batch = await enqueuer.enqueue_batch(
            [
                _item(ref, "ambient"),
                EnqueueItem(
                    actor_ref=ref,
                    payload=_Payload(value="explicit"),
                    trace_id=explicit_trace_id,
                    span_id=explicit_span_id,
                ),
            ]
        )

    inherited = await backend.get(batch.item_handles[0].job_id)
    overridden = await backend.get(batch.item_handles[1].job_id)
    assert inherited is not None
    assert overridden is not None
    assert (inherited.trace_id, inherited.span_id) == (
        format(context.trace_id, "032x"),
        format(context.span_id, "016x"),
    )
    assert (overridden.trace_id, overridden.span_id) == (
        explicit_trace_id,
        explicit_span_id,
    )


# ── Autonomous counter increments correctly ──────────────────────────────


async def test_autonomous_count_increments() -> None:
    """Autonomous enqueue increments _autonomous_enqueue_count."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    assert enqueuer._autonomous_enqueue_count == 0
    await enqueuer.enqueue(ref, _Payload())
    assert enqueuer._autonomous_enqueue_count == 1
    await enqueuer.enqueue(ref, _Payload())
    assert enqueuer._autonomous_enqueue_count == 2


# ── Connection resolution priority ────────────────────────────────────────


async def test_explicit_connection_overrides_loop_scope() -> None:
    """Explicit connection= takes priority over LOOP-scope conn."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    explicit_conn = _StubConn()
    await enqueuer.enqueue(ref, _Payload(), connection=explicit_conn)

    assert enqueuer.pending_count == 0
    assert len(backend._jobs) == 1


async def test_loop_scope_overrides_autonomous() -> None:
    """LOOP-scope conn takes priority over autonomous fallback."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload())

    assert enqueuer.pending_count == 1
    assert len(backend._jobs) == 0


async def test_no_loop_scope_no_explicit_uses_autonomous() -> None:
    """No LOOP-scope conn and no explicit connection= falls back to autonomous."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload())

    assert enqueuer.pending_count == 0
    assert len(backend._jobs) == 1


# ── enqueue_batch atomicity ──────────────────────────────────────────────


async def test_enqueue_batch_loop_scope_buffers_all_items() -> None:
    """enqueue_batch with LOOP-scope conn on in-memory backend buffers all items atomically."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="c")),
    ]
    batch = await enqueuer.enqueue_batch(items)

    assert len(batch.item_handles) == 3
    assert enqueuer.pending_count == 3
    assert len(backend._jobs) == 0

    await enqueuer.flush_buffer()

    assert len(backend._jobs) == 3
    assert enqueuer.pending_count == 0


async def test_enqueue_batch_autonomous_partial_failure_raises() -> None:
    """enqueue_batch autonomous path raises PartialBatchError listing failed items."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    original_enqueue = backend.enqueue
    call_count = 0

    async def _failing_enqueue(args: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise RuntimeError("synthetic item failure")
        return await original_enqueue(args)

    backend.enqueue = _failing_enqueue  # type: ignore[assignment] # Why: test injects a failing enqueue to exercise PartialBatchError

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="c")),
    ]

    with pytest.raises(PartialBatchError) as exc_info:
        await enqueuer.enqueue_batch(items)

    err = exc_info.value
    assert err.succeeded_count == 2
    assert err.total == 3
    assert len(err.failed_items) == 1
    failed_indices = [i for i, _ in err.failed_items]
    assert failed_indices == [1]


async def test_enqueue_batch_no_pool_raises_runtime_error() -> None:
    """enqueue_batch with no pool and no LOOP-scope conn raises RuntimeError."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=None,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [EnqueueItem(actor_ref=ref, payload=_Payload())]

    with pytest.raises(RuntimeError, match=r"ctx\.jobs is only available inside an actor body"):
        await enqueuer.enqueue_batch(items)


async def test_managed_batch_outside_actor_body_raises() -> None:
    """The managed arm (failure policy and/or finalizer) is fail-closed on the
    same condition: no pool, no connection, no autonomy."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=None, backend=backend)
    ref = _make_actor_ref()

    with pytest.raises(RuntimeError, match=r"ctx\.jobs is only available inside an actor body"):
        await enqueuer.enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload())],
            failure_policy=AbortBatchAfter(2),
            finalizer=_finalizer_item(),
        )


# ── enqueue_batch batch_id injection ─────────────────────────────────────


async def test_enqueue_batch_injects_batch_id_autonomous() -> None:
    """enqueue_batch autonomous path injects batch_id into each item's metadata."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
    ]
    batch = await enqueuer.enqueue_batch(items)

    batch_ids: set[str] = set()
    for handle in batch.item_handles:
        meta = handle._row.metadata
        assert "batch_id" in meta
        batch_ids.add(str(meta["batch_id"]))

    assert len(batch_ids) == 1


async def test_enqueue_batch_injects_batch_id_connected() -> None:
    """enqueue_batch with explicit connection injects batch_id into each item's metadata."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    explicit_conn = _StubConn()
    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
    ]
    batch = await enqueuer.enqueue_batch(items, connection=explicit_conn)

    batch_ids: set[str] = set()
    for handle in batch.item_handles:
        meta = handle._row.metadata
        assert "batch_id" in meta
        batch_ids.add(str(meta["batch_id"]))

    assert len(batch_ids) == 1


async def test_enqueue_batch_injects_batch_id_buffered() -> None:
    """enqueue_batch LOOP-scope buffer path injects batch_id into flushed rows."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    stub_conn = _StubConn()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: stub_conn},
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a")),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b")),
    ]
    batch = await enqueuer.enqueue_batch(items)

    for handle in batch.item_handles:
        assert "batch_id" in handle._row.metadata

    await enqueuer.flush_buffer()

    for row in backend._jobs.values():
        assert "batch_id" in row.metadata

    flushed_batch_ids: set[str] = set()
    for row in backend._jobs.values():
        flushed_batch_ids.add(str(row.metadata["batch_id"]))
    assert len(flushed_batch_ids) == 1


# ── enqueue_batch forwards idempotency_key / identity_key ────────────────


async def test_enqueue_batch_forwards_idempotency_key() -> None:
    """enqueue_batch autonomous path forwards idempotency_key to each item."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a"), idempotency_key="key-a"),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b"), idempotency_key="key-b"),
    ]
    handles = await enqueuer.enqueue_batch(items)

    assert handles.item_handles[0]._row.idempotency_key is not None
    assert handles.item_handles[1]._row.idempotency_key is not None


async def test_enqueue_batch_forwards_identity_key() -> None:
    """enqueue_batch autonomous path forwards identity_key to each item."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer = _make_enqueuer(
        worker_pool=_SENTINEL_POOL,
        backend=backend,
        clock=clock,
    )
    ref = _make_actor_ref()

    items = [
        EnqueueItem(actor_ref=ref, payload=_Payload(value="a"), identity_key="id-a"),
        EnqueueItem(actor_ref=ref, payload=_Payload(value="b"), identity_key="id-b"),
    ]
    handles = await enqueuer.enqueue_batch(items)

    assert handles.item_handles[0]._row.identity_key is not None
    assert handles.item_handles[1]._row.identity_key is not None


def test_enqueue_item_has_idempotency_key_and_identity_key() -> None:
    """EnqueueItem dataclass exposes idempotency_key and identity_key fields."""
    ref = _make_actor_ref()
    item = EnqueueItem(
        actor_ref=ref,
        payload=_Payload(),
        idempotency_key="test-key",
        identity_key="test-identity",
    )
    assert item.idempotency_key == "test-key"
    assert item.identity_key == "test-identity"

    item_default = EnqueueItem(actor_ref=ref, payload=_Payload())
    assert item_default.idempotency_key is None
    assert item_default.identity_key is None


# ── enqueue_batch extras: failure_policy and finalizer ───────────────────


class _RealTransactionBackend(InMemoryBackend):
    """The mirror with transactional simulation off.

    Writes land inside the caller's transaction immediately, the shape
    :class:`~taskq.backend.postgres.PostgresBackend` has. The mirror cannot
    roll a savepoint back, so a test that needs the post-rollback state
    discards the rows the rollback would have discarded itself.
    """

    supports_transactional_simulation = False


def _item(ref: ActorRef[_Payload, _Result], value: str) -> EnqueueItem[_Result]:
    return EnqueueItem(actor_ref=ref, payload=_Payload(value=value))


def _finalizer_item() -> EnqueueItem[_Result]:
    return EnqueueItem(
        actor_ref=_make_actor_ref(name="batch_finalizer"),
        payload=_Payload(value="finalizer"),
    )


def _written_ids(batch: BatchHandle[_Result]) -> set[object]:
    """Every job the batch wrote: members, plus the finalizer when it has one."""
    return {handle.job_id for handle in batch.job_handles}


async def test_accepted_sub_jobs_stay_unpinned_across_scalar_and_batches() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    scalar = await enqueuer.enqueue(ref, _Payload(value="scalar"))
    plain = await enqueuer.enqueue_batch([_item(ref, "plain")])
    managed = await enqueuer.enqueue_batch(
        [_item(ref, "managed")],
        failure_policy=AbortBatchAfter(1),
        finalizer=_finalizer_item(),
    )

    ids = {scalar.job_id, *(h.job_id for h in plain.job_handles), *_written_ids(managed)}
    rows = [await backend.get(job_id) for job_id in ids]
    assert all(row is not None for row in rows)
    assert {row.queue_override for row in rows if row is not None} == {None}


async def test_buffered_and_replayed_sub_jobs_stay_unpinned() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="scalar"))
    await enqueuer.enqueue_batch([_item(ref, "plain")])
    await enqueuer.enqueue_batch(
        [_item(ref, "managed")],
        failure_policy=AbortBatchAfter(1),
        finalizer=_finalizer_item(),
    )

    assert {args.queue_override for args in enqueuer.pending_items} == {None}
    operations = enqueuer.drain_for_re_enqueue()
    replay_backend = _make_backend()
    assert await replay_pending_operations(replay_backend, operations) == []
    assert {row.queue_override for row in replay_backend._jobs.values()} == {None}  # type: ignore[reportPrivateUsage]  # Why: replay writes directly to the mirror's store; the mirrored rows expose the same field through the public API.


@pytest.mark.parametrize(
    "case",
    ["plain-member", "managed-member", "managed-finalizer"],
    ids=["plain-member", "managed-member", "managed-finalizer"],
)
@pytest.mark.parametrize("buffered", [False, True], ids=["autonomous", "buffered"])
async def test_enqueue_batch_rejects_item_queue_before_backend_io_or_buffer(
    case: str, buffered: bool
) -> None:
    managed = case != "plain-member"
    member_queue = "gpu" if case.endswith("member") else None
    finalizer_queue = "gpu" if case == "managed-finalizer" else None
    backend = SnapshotCountingBackend(FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()} if buffered else None,
        worker_pool=None if buffered else _SENTINEL_POOL,
        backend=backend,
    )
    ref = _make_actor_ref()
    member = EnqueueItem(actor_ref=ref, payload=_Payload(value="m"), queue=member_queue)
    finalizer = (
        EnqueueItem(
            actor_ref=_make_actor_ref(name="batch_finalizer"),
            payload=_Payload(value="finalizer"),
            queue=finalizer_queue,
        )
        if finalizer_queue is not None
        else None
    )

    with pytest.raises(ValueError, match=r"EnqueueItem\.queue is not supported"):
        await enqueuer.enqueue_batch(
            [member],
            failure_policy=AbortBatchAfter(1) if managed else None,
            finalizer=finalizer,
        )

    assert backend.snapshot_reads == 0
    assert backend._jobs == {}  # type: ignore[reportPrivateUsage]  # Why: refusal must write nothing.
    assert enqueuer.pending_count == 0
    assert enqueuer.drain_for_re_enqueue() == []


def _force_terminal(backend: InMemoryBackend, job_id: object) -> None:
    """Whitebox: move a stored row to a successful terminal state.

    Lets a deferred dedup hit land on a TERMINAL holder, the distinction
    ``JobHandle.deduplicated_onto_terminal`` reports after flush/replay.
    """
    row = backend._jobs[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: test-only forced terminal transition; the runner's own terminal write requires a claimed attempt.
    backend._jobs[job_id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: same forced transition.
        row, status="succeeded", finished_at=backend._clock.now()
    )


async def test_enqueue_batch_extras_autonomous_writes_row_members_and_finalizer() -> None:
    """The autonomous arm writes the batch row, its members and the
    finalizer as one unit and returns them as a ``BatchHandle``."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()
    batch_id = new_uuid()

    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a"), _item(ref, "b")],
        batch_id=batch_id,
        failure_policy=AbortBatchAfter(2),
        finalizer=_finalizer_item(),
    )

    assert batch.batch_id == batch_id
    assert batch.size == 2
    assert len(batch.item_handles) == 2
    assert batch.finalizer_handle is not None
    # The finalizer handle rides last in job_handles, its documented place.
    assert batch.job_handles[-1] is batch.finalizer_handle

    row = await backend.get_batch(batch_id)
    assert row is not None
    assert row.expected_size == 2
    assert row.failure_threshold == 2
    assert row.finalizer_job_id == batch.finalizer_handle.job_id

    for handle in batch.item_handles:
        assert backend._jobs[handle.job_id].metadata["batch_id"] == str(batch_id)
    # An unstamped finalizer: a stamped one would be counted as its own
    # batch's member and wait_for_batch would wait on it.
    assert "batch_id" not in backend._jobs[batch.finalizer_handle.job_id].metadata


async def test_autonomous_managed_batch_counts_toward_the_fallback_warning() -> None:
    """An autonomous managed batch's members and finalizer participate in the
    same per-100 warning as scalar and plain-batch sub-enqueues."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    with structlog.testing.capture_logs() as logs:
        batch = await enqueuer.enqueue_batch(
            [_item(ref, str(index)) for index in range(99)],
            failure_policy=AbortBatchAfter(2),
            finalizer=_finalizer_item(),
        )

    assert len(batch.job_handles) == 100
    fallback_warnings = [
        entry for entry in logs if entry["event"] == "sub_enqueue_autonomous_fallback"
    ]
    assert len(fallback_warnings) == 1
    assert fallback_warnings[0]["autonomous_enqueue_count"] == 100


async def test_enqueue_batch_finalizer_without_policy_creates_the_batch_row() -> None:
    """A finalizer alone selects the managed arm, with no failure threshold."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a"), _item(ref, "b")], finalizer=_finalizer_item()
    )

    assert batch.finalizer_handle is not None
    assert len(batch.item_handles) == 2
    row = await backend.get_batch(batch.batch_id)
    assert row is not None
    assert row.failure_threshold is None
    assert row.finalizer_job_id == batch.finalizer_handle.job_id
    for handle in batch.job_handles:
        assert await backend.get(handle.job_id) is not None


async def test_enqueue_batch_extras_on_a_caller_connection_writes_the_whole_unit() -> None:
    """An explicit ``connection=`` writes the atomic unit there and records
    nothing for a transaction lifecycle it does not own."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(backend=backend)
    ref = _make_actor_ref()

    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a")],
        connection=_StubConn(),
        failure_policy=AbortBatchAfter(3),
        finalizer=_finalizer_item(),
    )

    assert set(backend._jobs) == _written_ids(batch)
    assert len(backend._jobs) == 2
    assert await backend.get_batch(batch.batch_id) is not None
    assert enqueuer.pending_count == 0
    assert enqueuer.drain_for_re_enqueue() == []


async def test_enqueue_batch_caller_connection_cap_refusal_is_atomic() -> None:
    """A caller-connection managed batch refuses as one atomic unit: a cap
    violation raises plain ``MaxPendingExceededError`` with zero residue (no
    orphan finalizer, no ``batches`` row, no member past the seed), matching
    the client's managed-batch contract on the same backend and connection."""
    from taskq.backend._protocol import JobFilter
    from taskq.testing.jobs import make_enqueue_args

    backend = _make_backend()
    member = _make_actor_ref(name="caller_conn_capped_member", max_pending=1)
    finalizer = _make_actor_ref(name="caller_conn_finalizer")
    # Fill the member actor's single pending slot.
    await backend.enqueue(make_enqueue_args(actor=member.name, queue=member.queue))
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    batch_id = new_uuid()

    with pytest.raises(MaxPendingExceededError) as exc_info:
        await enqueuer.enqueue_batch(
            [_item(member, "a"), _item(member, "b")],
            batch_id=batch_id,
            connection=_StubConn(),  # type: ignore[arg-type]  # Why: the in-memory backend takes any connection stand-in
            failure_policy=AbortBatchAfter(1),
            finalizer=EnqueueItem(actor_ref=finalizer, payload=_Payload(value="fin")),
        )

    assert type(exc_info.value) is MaxPendingExceededError
    assert await backend.get_batch(batch_id) is None
    assert list(await backend.list_jobs(JobFilter(actor=finalizer.name))) == []
    assert len(list(await backend.list_jobs(JobFilter(actor=member.name)))) == 1


async def test_enqueue_batch_enforces_a_stored_member_cap_override() -> None:
    """A stored operator ``max_pending`` on a LITERAL-less member actor is
    resolved by ``_resolve_batch_caps`` and stamped onto the built args, so
    the managed sub-job batch enforces it instead of silently over-admitting
    (the backend's cap groups skip actors carrying no cap)."""
    from taskq.backend._protocol import JobFilter
    from taskq.testing.jobs import make_enqueue_args

    backend = _make_backend()
    member = _make_actor_ref(name="subjob_stored_cap_member")  # no literal cap
    backend.register_actor_config(actor=member.name, max_pending=1)
    # Fill the actor's single pending slot.
    await backend.enqueue(make_enqueue_args(actor=member.name, queue=member.queue))
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    batch_id = new_uuid()

    with pytest.raises(MaxPendingExceededError) as exc_info:
        await enqueuer.enqueue_batch(
            [_item(member, "a"), _item(member, "b")],
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(1),
        )

    assert type(exc_info.value) is MaxPendingExceededError
    assert await backend.get_batch(batch_id) is None
    assert len(list(await backend.list_jobs(JobFilter(actor=member.name)))) == 1


async def test_enqueue_batch_extras_in_a_simulated_transaction_defers_the_unit() -> None:
    """On a transaction-simulating backend the batch is buffered, not
    written, and the handles the actor receives are the ids it will write."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()
    batch_id = new_uuid()

    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a"), _item(ref, "b")],
        batch_id=batch_id,
        failure_policy=AbortBatchAfter(2),
        finalizer=_finalizer_item(),
    )

    assert backend._jobs == {}
    assert await backend.get_batch(batch_id) is None
    assert batch.finalizer_handle is not None
    assert enqueuer.pending_count == 3

    await enqueuer.flush_buffer()

    assert set(backend._jobs) == _written_ids(batch)
    assert await backend.get_batch(batch_id) is not None
    assert enqueuer.pending_count == 0


@pytest.mark.parametrize("holder_status", ["pending", "succeeded"])
@pytest.mark.parametrize("deduped_job", ["member", "finalizer"])
async def test_buffered_managed_batch_dedup_handles_reference_the_existing_job(
    deduped_job: Literal["member", "finalizer"],
    holder_status: Literal["pending", "succeeded"],
) -> None:
    """A deferred idempotency hit returns the stored job's handle, not a
    synthetic id that no row will carry after the successful flush, and the
    handle reports whether the hit landed on a TERMINAL holder
    (``deduplicated_onto_terminal``)."""
    backend = _make_backend()
    ref = _make_actor_ref()
    finalizer_ref = _make_actor_ref(name="batch_finalizer")
    autonomous = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    holder_ref = ref if deduped_job == "member" else finalizer_ref
    holder = await autonomous.enqueue(
        holder_ref, _Payload(value="holder"), idempotency_key="shared"
    )
    if holder_status == "succeeded":
        _force_terminal(backend, holder.job_id)
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )

    batch = await enqueuer.enqueue_batch(
        [
            EnqueueItem(
                actor_ref=ref,
                payload=_Payload(value="retry"),
                idempotency_key="shared" if deduped_job == "member" else None,
            )
        ],
        failure_policy=AbortBatchAfter(2),
        finalizer=(
            EnqueueItem(
                actor_ref=finalizer_ref,
                payload=_Payload(value="retry"),
                idempotency_key="shared",
            )
            if deduped_job == "finalizer"
            else None
        ),
    )
    handle = batch.item_handles[0] if deduped_job == "member" else batch.finalizer_handle
    assert handle is not None

    await enqueuer.flush_buffer()

    assert handle.job_id == holder.job_id
    assert handle.was_existing is True
    assert handle.deduplicated_onto_terminal is (holder_status == "succeeded")
    assert await backend.get(handle.job_id) is not None


@pytest.mark.parametrize("holder_status", ["pending", "succeeded"])
@pytest.mark.parametrize("lifecycle", ["flush", "replay"], ids=["flush", "rollback_replay"])
@pytest.mark.parametrize(
    "shape",
    ["scalar", "plain_batch", "managed_batch"],
    ids=["scalar", "plain_batch", "managed_batch"],
)
async def test_deferred_dedup_handles_reference_the_existing_job(
    lifecycle: Literal["flush", "replay"],
    shape: Literal["scalar", "plain_batch", "managed_batch"],
    holder_status: Literal["pending", "succeeded"],
) -> None:
    """Every deferred write reconciles its returned handle on an idempotency hit.

    A real-transaction replay can dedup onto a producer that commits after the
    actor savepoint rolls back, not only onto a row that existed at call time.
    When the holder is already terminal, the handle reports
    ``deduplicated_onto_terminal`` so the caller can tell "already done" from
    "deduped while still pending".
    """
    backend = (
        _make_backend()
        if lifecycle == "flush"
        else _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    )
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    autonomous = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()
    holder: JobHandle[_Result] | None = None
    if lifecycle == "flush":
        holder = await autonomous.enqueue(ref, _Payload(value="holder"), idempotency_key="shared")
        if holder_status == "succeeded":
            _force_terminal(backend, holder.job_id)

    if shape == "scalar":
        handle = await enqueuer.enqueue(ref, _Payload(value="retry"), idempotency_key="shared")
    else:
        batch = await enqueuer.enqueue_batch(
            [
                EnqueueItem(
                    actor_ref=ref,
                    payload=_Payload(value="retry"),
                    idempotency_key="shared",
                )
            ],
            failure_policy=AbortBatchAfter(1) if shape == "managed_batch" else None,
        )
        handle = batch.item_handles[0]

    if lifecycle == "replay":
        # Model the actor savepoint rollback, then a competing producer
        # committing the same key before the consumer replays the log.
        backend._jobs.clear()
        backend._batches.clear()
        backend._idempotency_index.clear()
        holder = await autonomous.enqueue(ref, _Payload(value="holder"), idempotency_key="shared")
        if holder_status == "succeeded":
            _force_terminal(backend, holder.job_id)
        assert await replay_pending_operations(backend, enqueuer.drain_for_re_enqueue()) == []
    else:
        await enqueuer.flush_buffer()

    assert holder is not None
    assert handle.job_id == holder.job_id
    assert handle.was_existing is True
    assert handle.deduplicated_onto_terminal is (holder_status == "succeeded")
    assert await backend.get(handle.job_id) is not None


async def test_enqueue_batch_extras_in_a_real_transaction_commits_without_replaying() -> None:
    """On a backend that does not simulate transactions the unit is written
    inside the parent's transaction, and the parent's commit only clears the
    replay log, it never writes the batch a second time."""
    backend = _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    scalar = await enqueuer.enqueue(ref, _Payload(value="scalar"))
    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a")], failure_policy=AbortBatchAfter(2), finalizer=_finalizer_item()
    )
    written = {scalar.job_id, *_written_ids(batch)}
    assert set(backend._jobs) == written

    await enqueuer.flush_buffer()

    assert set(backend._jobs) == written
    assert enqueuer.drain_for_re_enqueue() == []


async def test_re_enqueue_replay_writes_what_a_rolled_back_savepoint_discarded() -> None:
    """After a savepoint rollback the replay writes the interleaved scalars
    and managed batch again, batch row and finalizer included."""
    backend = _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    first = await enqueuer.enqueue(ref, _Payload(value="first"))
    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a"), _item(ref, "b")],
        failure_policy=AbortBatchAfter(2),
        finalizer=_finalizer_item(),
    )
    last = await enqueuer.enqueue(ref, _Payload(value="last"))
    expected = {first.job_id, last.job_id, *_written_ids(batch)}

    # The savepoint rollback discards the attempt's writes; the mirror has no
    # transactions to roll back, so the test discards them itself.
    backend._jobs.clear()
    backend._batches.clear()

    assert await replay_pending_operations(backend, enqueuer.drain_for_re_enqueue()) == []

    assert set(backend._jobs) == expected
    assert await backend.get_batch(batch.batch_id) is not None
    assert enqueuer.drain_for_re_enqueue() == []


# ── Plain sub-batches keep the bulk write on both transactional arms ────


def _record_bulk_writes(backend: InMemoryBackend) -> list[list[EnqueueArgs]]:
    """Record every bulk write's members while the real write still runs."""
    writes: list[list[EnqueueArgs]] = []
    original = backend.enqueue_batch

    async def _recording_enqueue_batch(
        args_list: list[EnqueueArgs],
        *,
        connection: object = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        writes.append(list(args_list))
        return await original(
            args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )

    backend.enqueue_batch = _recording_enqueue_batch  # type: ignore[method-assign]  # Why: the test observes the real write through the same method the production path calls.
    return writes


async def test_simulated_plain_batch_flushes_as_one_bulk_write_without_unique_for() -> None:
    """A buffered plain sub-batch flushes through one ``enqueue_batch`` call.

    ``unique_for`` is a scalar-enqueue preflight, so the bulk write leaves it
    unapplied: two members sharing an ``(actor, identity_key)`` inside the
    window both insert, exactly as the actor's call writes them inside a real
    transaction. Replaying the members one at a time through ``enqueue`` would
    have collapsed them onto a single row that the real call never produced.
    """
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref(unique_for=timedelta(minutes=15))
    batch = await enqueuer.enqueue_batch(
        [
            EnqueueItem(actor_ref=ref, payload=_Payload(value="a"), identity_key="acct_1"),
            EnqueueItem(actor_ref=ref, payload=_Payload(value="b"), identity_key="acct_1"),
        ]
    )
    writes = _record_bulk_writes(backend)

    await enqueuer.flush_buffer()

    assert [len(members) for members in writes] == [2]
    assert [args.id for args in writes[0]] == [handle.job_id for handle in batch.item_handles]
    assert len(backend._jobs) == 2
    assert all(handle.was_existing is False for handle in batch.item_handles)


async def test_rolled_back_plain_batch_replays_as_one_bulk_write_in_call_order() -> None:
    """After a savepoint rollback the plain sub-batch replays as the one bulk
    write the actor made, between the scalars it was called between."""
    backend = _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    first = await enqueuer.enqueue(ref, _Payload(value="first"))
    batch = await enqueuer.enqueue_batch([_item(ref, "a"), _item(ref, "b")])
    last = await enqueuer.enqueue(ref, _Payload(value="last"))
    member_ids = [handle.job_id for handle in batch.item_handles]

    # The savepoint rollback discards the attempt's writes; the mirror has no
    # transactions to roll back, so the test discards them itself.
    backend._jobs.clear()
    writes = _record_bulk_writes(backend)

    assert await replay_pending_operations(backend, enqueuer.drain_for_re_enqueue()) == []

    assert [len(members) for members in writes] == [2]
    # Insertion order is write order: the batch members landed between the
    # scalars the actor enqueued before and after it.
    assert list(backend._jobs) == [first.job_id, *member_ids, last.job_id]


async def test_flush_reports_every_plain_batch_member_when_the_bulk_write_fails() -> None:
    """A failed bulk write loses every member, but not the operations around it.

    The parent has already committed, so the flush must finish the remaining
    writes and report each lost batch member through ``SubEnqueueError`` rather
    than propagating the database error or discarding the whole buffer silently.
    """
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()
    before = await enqueuer.enqueue(ref, _Payload(value="before"))
    batch = await enqueuer.enqueue_batch([_item(ref, "a"), _item(ref, "b")])
    after = await enqueuer.enqueue(ref, _Payload(value="after"))

    async def _failing_bulk_write(args_list: list[EnqueueArgs]) -> list[JobRow]:
        raise RuntimeError("database unavailable")

    backend.enqueue_batch = _failing_bulk_write  # type: ignore[method-assign]  # Why: exercise the bulk-write failure at the backend boundary.

    with pytest.raises(SubEnqueueError) as exc_info:
        await enqueuer.flush_buffer()

    assert [args.id for args, _ in exc_info.value.failed_items] == [
        handle.job_id for handle in batch.item_handles
    ]
    assert all(
        isinstance(exc, RuntimeError) and str(exc) == "database unavailable"
        for _, exc in exc_info.value.failed_items
    )
    assert set(backend._jobs) == {before.job_id, after.job_id}


async def test_flush_reports_only_refused_members_and_reconciles_admitted_handles() -> None:
    """A partially admitted plain sub-batch reports just the refused members.

    The admitted members resolved onto holders a concurrent producer committed
    after the actor buffered them, so their handles must move to those rows, in
    admitted-member order. The refused members' handles stay synthetic, because
    no row carries them.
    """
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    autonomous = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    healthy = _make_actor_ref(name="plain_flush_healthy")
    capped = _make_actor_ref(name="plain_flush_capped", max_pending=1)
    capped_other = _make_actor_ref(name="plain_flush_capped_other", max_pending=1)
    batch = await enqueuer.enqueue_batch(
        [
            EnqueueItem(actor_ref=healthy, payload=_Payload(value="a"), idempotency_key="first"),
            _item(capped, "refused"),
            EnqueueItem(actor_ref=healthy, payload=_Payload(value="b"), idempotency_key="second"),
            _item(capped_other, "refused too"),
        ]
    )
    buffered_ids = [handle.job_id for handle in batch.item_handles]
    # A concurrent producer commits the holders the admitted members deduplicate
    # onto and fills each capped actor's only slot, all before the flush.
    first_holder = await autonomous.enqueue(
        healthy, _Payload(value="holder"), idempotency_key="first"
    )
    second_holder = await autonomous.enqueue(
        healthy, _Payload(value="holder"), idempotency_key="second"
    )
    await autonomous.enqueue(capped, _Payload(value="filler"))
    await autonomous.enqueue(capped_other, _Payload(value="filler"))

    with pytest.raises(SubEnqueueError) as exc_info:
        await enqueuer.flush_buffer()

    failed_items = exc_info.value.failed_items
    assert [args.id for args, _ in failed_items] == [buffered_ids[1], buffered_ids[3]]
    assert all(isinstance(exc, MaxPendingExceededError) for _, exc in failed_items)
    assert [exc.actor for _, exc in failed_items] == [capped.name, capped_other.name]  # type: ignore[attr-defined]  # Why: asserted as MaxPendingExceededError above.
    assert batch.item_handles[0].job_id == first_holder.job_id
    assert batch.item_handles[0].was_existing is True
    assert batch.item_handles[2].job_id == second_holder.job_id
    assert batch.item_handles[2].was_existing is True
    assert batch.item_handles[1].job_id == buffered_ids[1]
    assert batch.item_handles[3].job_id == buffered_ids[3]


class _UnreportedAdmissionBackend(_RealTransactionBackend):
    """A bulk backend that admits rows but does not report them.

    Models a backend implementation whose ``enqueue_batch`` partitions
    admission but leaves ``admitted_rows`` empty.
    """

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: object = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        raise BatchMaxPendingExceededError(
            refusals=[
                MaxPendingExceededError(actor=args_list[1].actor, current_count=1, max_pending=1)
            ],
            refused_indices={args_list[1].actor: [1]},
            admitted_count=1,
        )


async def test_replay_fails_loudly_when_a_bulk_backend_omits_the_admitted_rows() -> None:
    """A backend that admits rows without reporting them cannot be reconciled.

    Pointing the admitted members' handles at an empty result would leave them
    naming ids no row carries, so the replay refuses the contract violation
    loudly instead.
    """
    backend = _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()
    await enqueuer.enqueue_batch([_item(ref, "a"), _item(ref, "b")])
    operations = enqueuer.drain_for_re_enqueue()

    with pytest.raises(RuntimeError, match="admitted_rows"):
        await replay_pending_operations(
            _UnreportedAdmissionBackend(FakeClock(datetime(2025, 1, 1, tzinfo=UTC))), operations
        )


async def test_real_connection_cap_refusal_records_only_the_admitted_subset() -> None:
    """Inside a real transaction the cap refusal leaves only the admitted
    members to replay, and they replay as one bulk write: the refused members
    were never inserted on that connection."""
    backend = _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    healthy = _make_actor_ref(name="plain_replay_healthy")
    capped = _make_actor_ref(name="plain_replay_capped", max_pending=1)
    # Fill the capped actor's one-job budget so its items cannot be admitted.
    await backend.enqueue(make_enqueue_args(actor=capped.name, queue=capped.queue))

    with pytest.raises(PartialBatchError) as exc_info:
        await enqueuer.enqueue_batch(
            [_item(healthy, "a"), _item(capped, "refused"), _item(healthy, "b")]
        )

    assert [index for index, _ in exc_info.value.failed_items] == [1]
    assert exc_info.value.succeeded_count == 2
    operations = enqueuer.drain_for_re_enqueue()
    assert len(operations) == 1
    # The savepoint rollback discards this attempt's writes; the replay must
    # rewrite only the admitted members, as the bulk write they were inserted
    # by.
    backend._jobs.clear()
    writes = _record_bulk_writes(backend)

    assert await replay_pending_operations(backend, operations) == []

    assert [len(members) for members in writes] == [2]
    assert [args.payload["value"] for args in writes[0]] == ["a", "b"]
    assert {row.actor for row in backend._jobs.values()} == {healthy.name}
    assert len(backend._jobs) == 2


async def test_real_connection_all_refused_cap_replay_is_a_no_op() -> None:
    """An all-refused batch leaves an empty admitted subset to replay.

    The rollback log preserves that subset exactly, but replaying it must not
    call the bulk backend with an empty list, which violates its non-empty
    input contract. There are no jobs to write or failures to report.
    """
    backend = _RealTransactionBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    capped = _make_actor_ref(name="plain_replay_all_refused", max_pending=1)
    await backend.enqueue(make_enqueue_args(actor=capped.name, queue=capped.queue))

    with pytest.raises(PartialBatchError) as exc_info:
        await enqueuer.enqueue_batch([_item(capped, "a"), _item(capped, "b")])

    assert exc_info.value.succeeded_count == 0
    assert [index for index, _ in exc_info.value.failed_items] == [0, 1]
    operations = enqueuer.drain_for_re_enqueue()
    assert len(operations) == 1
    backend._jobs.clear()
    writes = _record_bulk_writes(backend)

    assert await replay_pending_operations(backend, operations) == []

    assert writes == []
    assert backend._jobs == {}


async def test_plain_batch_autonomous_arm_still_evaluates_unique_for() -> None:
    """The autonomous arm writes member by member and keeps the per-identity
    ``unique_for`` preflight, so two members inside the window collapse onto
    the stored holder. The bulk arms deliberately do not."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref(unique_for=timedelta(minutes=15))

    batch = await enqueuer.enqueue_batch(
        [
            EnqueueItem(actor_ref=ref, payload=_Payload(value="a"), identity_key="acct_1"),
            EnqueueItem(actor_ref=ref, payload=_Payload(value="b"), identity_key="acct_1"),
        ]
    )

    rows = list(backend._jobs.values())
    assert len(rows) == 1
    assert batch.item_handles[0].job_id == rows[0].id
    assert batch.item_handles[1].job_id == rows[0].id
    assert batch.item_handles[1].was_existing is True


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"unique_for": timedelta(0)}, "unique_for"),
        ({"unique_for": timedelta(seconds=-1)}, "unique_for"),
        ({"unique_for": 5.0}, "unique_for"),
        ({"unique_states": ()}, "unique_states"),
        ({"unique_states": "pending"}, "unique_states"),
        ({"unique_states": ["pending"]}, "unique_states"),
        ({"unique_states": ("bogus",)}, "unique_states"),
    ],
    ids=[
        "zero-window",
        "negative-window",
        "non-timedelta-window",
        "empty-states",
        "bare-string-states",
        "list-states",
        "unknown-state",
    ],
)
async def test_per_call_dedup_overrides_are_refused_before_any_write(
    overrides: dict[str, object], match: str
) -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    with pytest.raises(ValueError, match=match):
        await enqueuer.enqueue(ref, _Payload(), **overrides)  # type: ignore[arg-type]  # Why: the invalid runtime value is the boundary contract under test.

    assert backend._jobs == {}


async def test_actor_declared_invalid_unique_for_is_refused_before_any_write() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref(unique_for=timedelta(0))

    with pytest.raises(ValueError, match="unique_for"):
        await enqueuer.enqueue(ref, _Payload())

    assert backend._jobs == {}


async def test_valid_per_call_dedup_overrides_are_accepted() -> None:
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue(
        ref,
        _Payload(),
        identity_key=IdentityKey("valid-dedup"),
        unique_for=timedelta(minutes=1),
        unique_states=("pending", "running"),
    )

    assert handle.job_id in backend._jobs


async def test_pending_views_flatten_every_operation_kind_in_call_order() -> None:
    """``pending_count`` and ``pending_items`` expose every buffered job in
    call order: scalars, a plain sub-batch's members, and a managed batch's
    members followed by its finalizer."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    scalar = await enqueuer.enqueue(ref, _Payload(value="scalar"))
    plain = await enqueuer.enqueue_batch([_item(ref, "a"), _item(ref, "b")])
    batch = await enqueuer.enqueue_batch(
        [_item(ref, "c"), _item(ref, "d")],
        failure_policy=AbortBatchAfter(2),
        finalizer=_finalizer_item(),
    )
    last = await enqueuer.enqueue(ref, _Payload(value="last"))
    assert batch.finalizer_handle is not None

    assert enqueuer.pending_count == 7
    assert [args.id for args in enqueuer.pending_items] == [
        scalar.job_id,
        *(handle.job_id for handle in plain.item_handles),
        *(handle.job_id for handle in batch.item_handles),
        batch.finalizer_handle.job_id,
        last.job_id,
    ]


async def test_discard_buffer_clears_scalars_and_managed_batches_together() -> None:
    """A discarded buffer writes nothing, the managed batch included."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    await enqueuer.enqueue(ref, _Payload(value="scalar"))
    await enqueuer.enqueue_batch(
        [_item(ref, "a")], failure_policy=AbortBatchAfter(2), finalizer=_finalizer_item()
    )

    enqueuer.discard_buffer()

    assert enqueuer.pending_count == 0
    assert enqueuer.drain_for_re_enqueue() == []
    await enqueuer.flush_buffer()
    assert backend._jobs == {}


@pytest.mark.parametrize("managed", [False, True], ids=["plain", "managed"])
async def test_enqueue_batch_validates_each_payload_exactly_once(
    monkeypatch: pytest.MonkeyPatch, managed: bool
) -> None:
    """Plain and managed sub-job batches validate each member once, with no
    discarded pre-validation; a managed finalizer also validates exactly once."""
    calls: list[object] = []
    original = _Payload.model_validate

    def _counting_validate(cls: type[BaseModel], payload: object) -> object:
        calls.append(payload)
        return original.__func__(cls, payload)  # type: ignore[attr-defined]  # Why: rebind the original classmethod to the patched class.

    monkeypatch.setattr(_Payload, "model_validate", classmethod(_counting_validate))
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    handle = await enqueuer.enqueue_batch(
        [_item(ref, "a"), _item(ref, "b")],
        finalizer=_finalizer_item() if managed else None,
    )

    assert handle.size == 2
    assert len(calls) == (3 if managed else 2)


@pytest.mark.parametrize("mode", ["autonomous", "buffered"])
@pytest.mark.parametrize(
    ("invalid", "expected"),
    [("payload", PayloadValidationError), ("idempotency", ValueError)],
    ids=["payload", "idempotency"],
)
async def test_enqueue_batch_without_extras_validates_all_items_before_backend_io(
    mode: Literal["autonomous", "buffered"],
    invalid: Literal["payload", "idempotency"],
    expected: type[Exception],
) -> None:
    """The no-extras arms also reject the whole call before capacity or
    batch-membership reads, rather than writing valid siblings first. A
    malformed payload raises the sanitized ``PayloadValidationError`` the
    client's ``enqueue_batch`` documents; an idempotency-key abuse stays
    a plain ``ValueError``."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved=({asyncpg.Connection: _StubConn()} if mode == "buffered" else None),
        worker_pool=_SENTINEL_POOL if mode == "autonomous" else None,
        backend=backend,
    )
    ref = _make_actor_ref()
    bad_item = EnqueueItem(
        actor_ref=ref,
        payload=_OtherPayload() if invalid == "payload" else _Payload(),
        idempotency_key="" if invalid == "idempotency" else None,
    )
    capacity_reads = 0
    batch_reads = 0
    original_capacity_read = backend.get_actor_snapshots
    original_batch_read = backend.get_batch

    async def _counting_capacity_read() -> dict[str, ActorSnapshot]:
        nonlocal capacity_reads
        capacity_reads += 1
        return await original_capacity_read()

    async def _counting_batch_read(batch_id: UUID) -> BatchRow | None:
        nonlocal batch_reads
        batch_reads += 1
        return await original_batch_read(batch_id)

    object.__setattr__(backend, "get_actor_snapshots", _counting_capacity_read)
    backend.get_batch = _counting_batch_read  # type: ignore[method-assign]  # Why: the autonomous arm's membership lookup is also backend I/O.

    with pytest.raises(expected):
        await enqueuer.enqueue_batch([bad_item, _item(ref, "valid sibling")])

    assert capacity_reads == 0
    assert batch_reads == 0
    assert enqueuer.pending_count == 0
    assert backend._jobs == {}


@pytest.mark.parametrize(
    "invalid", ["item", "finalizer"], ids=["item_payload", "finalizer_payload"]
)
async def test_enqueue_batch_extras_validates_payloads_before_buffering_or_writing(
    invalid: Literal["item", "finalizer"],
) -> None:
    """A refused payload raises the sanitized ``PayloadValidationError``
    (the class the client's ``enqueue_batch`` documents, naming the actor)
    before capacity resolution can read the backend, and leaves no
    buffered or written batch behind."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()
    bad_payload = _OtherPayload()
    capacity_reads = 0
    original_capacity_read = backend.get_actor_snapshots

    async def _counting_capacity_read() -> dict[str, ActorSnapshot]:
        nonlocal capacity_reads
        capacity_reads += 1
        return await original_capacity_read()

    object.__setattr__(backend, "get_actor_snapshots", _counting_capacity_read)

    expected_actor = ref.name if invalid == "item" else "batch_finalizer"
    expected_index = 0 if invalid == "item" else 1
    with pytest.raises(
        PayloadValidationError, match=rf"for item {expected_index} \(actor={expected_actor!r}\)"
    ) as exc_info:
        await enqueuer.enqueue_batch(
            [
                EnqueueItem(actor_ref=ref, payload=bad_payload)
                if invalid == "item"
                else _item(ref, "a")
            ],
            failure_policy=AbortBatchAfter(2),
            finalizer=(
                EnqueueItem(actor_ref=_make_actor_ref(name="batch_finalizer"), payload=bad_payload)
                if invalid == "finalizer"
                else None
            ),
        )

    assert exc_info.value.item_index == expected_index

    # The message carries the actor and the model title, never the rejected
    # payload: pydantic's raw ValidationError text embeds the input value,
    # which the consumer would persist as the parent's error text.
    assert "input_value" not in str(exc_info.value)
    assert exc_info.value.validation_errors, "a payload failure must carry its error details"
    for entry in exc_info.value.validation_errors:
        assert "input" not in entry
        assert "url" not in entry

    assert capacity_reads == 0
    assert enqueuer.pending_count == 0
    assert backend._jobs == {}
    assert backend._batches == {}


async def test_scalar_enqueue_rejects_invalid_payload_with_sanitized_error() -> None:
    """Scalar ``SubJobEnqueuer.enqueue`` raises sanitized ``PayloadValidationError``
    rather than raw pydantic ``ValidationError``, keeping rejected input values out
    of error messages persisted by the worker."""

    class _ForeignSecretPayload(BaseModel):
        secret: str

    canary = "canary-scalar-subjob-secret"
    backend = _make_backend()
    enqueuer = _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend)
    ref = _make_actor_ref()

    with pytest.raises(PayloadValidationError, match=f"actor {ref.name!r}") as exc_info:
        await enqueuer.enqueue(ref, _ForeignSecretPayload(secret=canary))  # type: ignore[arg-type]  # Why: mismatched payload model exercises the validation boundary

    assert canary not in str(exc_info.value)
    assert "input_value" not in str(exc_info.value)
    assert exc_info.value.validation_errors
    for entry in exc_info.value.validation_errors:
        assert "input" not in entry
        assert "url" not in entry
        assert canary not in str(entry)
    assert backend._jobs == {}


@pytest.mark.parametrize(
    "invalid", ["item", "finalizer"], ids=["item_idempotency", "finalizer_idempotency"]
)
async def test_enqueue_batch_extras_rejects_invalid_idempotency_before_buffering(
    invalid: Literal["item", "finalizer"],
) -> None:
    """An empty idempotency key on any job refuses the whole call before
    capacity reads, buffering, or writes."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()
    capacity_reads = 0
    original_capacity_read = backend.get_actor_snapshots

    async def _counting_capacity_read() -> dict[str, ActorSnapshot]:
        nonlocal capacity_reads
        capacity_reads += 1
        return await original_capacity_read()

    object.__setattr__(backend, "get_actor_snapshots", _counting_capacity_read)

    with pytest.raises(ValueError, match=r"idempotency_key.*must not be empty"):
        await enqueuer.enqueue_batch(
            [
                EnqueueItem(actor_ref=ref, payload=_Payload(), idempotency_key="")
                if invalid == "item"
                else _item(ref, "a")
            ],
            failure_policy=AbortBatchAfter(2),
            finalizer=(
                EnqueueItem(
                    actor_ref=_make_actor_ref(name="batch_finalizer"),
                    payload=_Payload(),
                    idempotency_key="",
                )
                if invalid == "finalizer"
                else None
            ),
        )

    assert capacity_reads == 0
    assert enqueuer.pending_count == 0
    assert backend._jobs == {}
    assert backend._batches == {}


async def test_flush_buffer_reports_every_member_and_the_finalizer_of_a_failed_batch() -> None:
    """A managed batch that cannot be written reports each of its lost jobs
    (members, then the finalizer) through ``SubEnqueueError``, and does not
    block the buffered jobs around it."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(
        loop_scope_resolved={asyncpg.Connection: _StubConn()}, backend=backend
    )
    ref = _make_actor_ref()

    landed_before = await enqueuer.enqueue(ref, _Payload(value="before"))
    batch = await enqueuer.enqueue_batch(
        [_item(ref, "a"), _item(ref, "b")],
        failure_policy=AbortBatchAfter(2),
        finalizer=_finalizer_item(),
    )
    landed_after = await enqueuer.enqueue(ref, _Payload(value="after"))
    assert batch.finalizer_handle is not None
    lost_ids = [
        *(handle.job_id for handle in batch.item_handles),
        batch.finalizer_handle.job_id,
    ]

    async def _failing_batch_write(*args: object, **kwargs: object) -> object:
        raise RuntimeError("synthetic batch write failure")

    backend.enqueue_batch_atomic = _failing_batch_write  # type: ignore[method-assign] # Why: test injects a failing batch write to exercise the SubEnqueueError collection for a managed batch

    with structlog.testing.capture_logs() as captured, pytest.raises(SubEnqueueError) as exc_info:
        await enqueuer.flush_buffer()

    failed_items = exc_info.value.failed_items
    assert [args.id for args, _ in failed_items] == lost_ids
    assert all(isinstance(exc, RuntimeError) for _, exc in failed_items)
    assert set(backend._jobs) == {landed_before.job_id, landed_after.job_id}
    flush_errors = [e for e in captured if e.get("event") == "sub_enqueue_flush_error"]
    assert [e["job_id"] for e in flush_errors] == [str(job_id) for job_id in lost_ids]
    assert enqueuer.pending_count == 0


# ── Typed batch result deserialization ───────────────────────────────────


class _ResultAlpha(BaseModel):
    alpha: str


class _ResultBeta(BaseModel):
    beta: str


@actor(name="subjob_batch_alpha")
async def _alpha_actor(payload: _Payload) -> _ResultAlpha:
    return _ResultAlpha(alpha=payload.value)


@actor(name="subjob_batch_beta")
async def _beta_actor(payload: _Payload) -> _ResultBeta:
    return _ResultBeta(beta=payload.value)


@actor(name="subjob_batch_void")
async def _void_actor(_payload: _Payload) -> None:
    return None


type _EnqueuerMode = Literal["autonomous", "explicit_connection", "buffered"]


def _make_enqueuer_for_mode(
    mode: _EnqueuerMode,
    backend: InMemoryBackend,
    clock: FakeClock,
) -> tuple[SubJobEnqueuer, object | None]:
    if mode == "autonomous":
        return _make_enqueuer(worker_pool=_SENTINEL_POOL, backend=backend, clock=clock), None
    if mode == "explicit_connection":
        return _make_enqueuer(backend=backend, clock=clock), _StubConn()
    if mode == "buffered":
        return (
            _make_enqueuer(
                loop_scope_resolved={asyncpg.Connection: _StubConn()},
                backend=backend,
                clock=clock,
            ),
            None,
        )
    raise ValueError(f"Unknown enqueuer mode: {mode!r}")


@pytest.mark.parametrize("mode", ["autonomous", "explicit_connection", "buffered"])
async def test_enqueue_batch_single_actor_returns_typed_handles(mode: _EnqueuerMode) -> None:
    """Single-actor sub-job batches return a BatchHandle[R] deserializing each item."""
    backend = _make_backend()
    backend.register_stub(_alpha_actor, lambda payload, _ctx: {"alpha": payload["value"]})
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer, conn = _make_enqueuer_for_mode(mode, backend, clock)

    batch: BatchHandle[_ResultAlpha] = await enqueuer.enqueue_batch(
        (
            EnqueueItem(actor_ref=_alpha_actor, payload=_Payload(value="first")),
            EnqueueItem(actor_ref=_alpha_actor, payload=_Payload(value="second")),
        ),
        connection=conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a stub connection object on the connected path
    )
    if mode == "buffered":
        await enqueuer.flush_buffer()

    await backend.run_until_drained()

    assert isinstance(batch, BatchHandle)
    handles = batch.item_handles
    assert all(isinstance(handle, JobHandle) for handle in handles)
    assert await handles[0].wait(timeout=1.0) == _ResultAlpha(alpha="first")
    assert await handles[1].wait(timeout=1.0) == _ResultAlpha(alpha="second")


@pytest.mark.parametrize("mode", ["autonomous", "explicit_connection", "buffered"])
async def test_enqueue_batch_mixed_actors_preserve_per_item_result_adapters(
    mode: _EnqueuerMode,
) -> None:
    """Mixed-actor sub-job batches (including None-returning actors) decode each handle with its own adapter."""
    backend = _make_backend()
    backend.register_stub(_alpha_actor, lambda payload, _ctx: {"alpha": payload["value"]})
    backend.register_stub(_beta_actor, lambda payload, _ctx: {"beta": payload["value"]})
    backend.register_stub(_void_actor, lambda _payload, _ctx: None)
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer, conn = _make_enqueuer_for_mode(mode, backend, clock)

    items: list[EnqueueItem[_ResultAlpha | _ResultBeta | None]] = [
        EnqueueItem(actor_ref=_alpha_actor, payload=_Payload(value="a1")),
        EnqueueItem(actor_ref=_beta_actor, payload=_Payload(value="b2")),
        EnqueueItem(actor_ref=_void_actor, payload=_Payload(value="v3")),
    ]
    batch: BatchHandle[_ResultAlpha | _ResultBeta | None] = await enqueuer.enqueue_batch(
        items,
        connection=conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a stub connection object on the connected path
    )
    if mode == "buffered":
        await enqueuer.flush_buffer()

    await backend.run_until_drained()

    handles = batch.item_handles
    assert await handles[0].wait(timeout=1.0) == _ResultAlpha(alpha="a1")
    assert await handles[1].wait(timeout=1.0) == _ResultBeta(beta="b2")
    assert await handles[2].wait(timeout=1.0) is None


# ── Stored finalizer cap override ────────────────────────────────────────


@pytest.mark.parametrize("mode", ["autonomous", "explicit_connection"])
async def test_in_actor_managed_batch_enforces_stored_finalizer_cap(mode: _EnqueuerMode) -> None:
    """An operator-stored ``max_pending`` override on a literal-less finalizer
    actor refuses the in-actor managed batch and leaves zero new rows."""
    backend = _make_backend()
    member_ref = _make_actor_ref(name="in_actor_stored_cap_member")
    finalizer_ref = _make_actor_ref(name="in_actor_stored_cap_finalizer")
    backend.register_actor_config(actor=finalizer_ref.name, max_pending=1)
    await backend.enqueue(make_enqueue_args(actor=finalizer_ref.name, queue=finalizer_ref.queue))
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer, conn = _make_enqueuer_for_mode(mode, backend, clock)
    batch_id = new_uuid()

    with pytest.raises(MaxPendingExceededError) as exc_info:
        await enqueuer.enqueue_batch(
            [_item(member_ref, "m0")],
            batch_id=batch_id,
            connection=conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a stub connection object.
            finalizer=_item(finalizer_ref, "fin"),
        )

    assert type(exc_info.value) is MaxPendingExceededError
    assert await backend.get_batch(batch_id) is None
    assert sum(1 for r in backend._jobs.values() if r.actor == member_ref.name) == 0
    assert sum(1 for r in backend._jobs.values() if r.actor == finalizer_ref.name) == 1


# ── Explicit connection resolution for worker transaction connections ────


def test_resolve_connection_classifies_worker_transaction_conn_and_proxies() -> None:
    """Explicit ``connection=`` matching the worker's transaction connection
    (directly or via its unwrapped physical connection) stays transactional;
    a distinct caller connection stays non-transactional."""

    class _PhysicalConn:
        pass

    class _ProxyConn:
        def __init__(self, physical: _PhysicalConn) -> None:
            self._con = physical

    physical = _PhysicalConn()
    proxy_a = _ProxyConn(physical)
    proxy_b = _ProxyConn(physical)
    separate = _ProxyConn(_PhysicalConn())

    backend = _make_backend()
    bound_enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=backend,
        transaction_conn=proxy_a,  # type: ignore[arg-type]  # Why: minimal stand-in exercising _con unwrapping identity.
    )
    assert bound_enqueuer._resolve_connection(proxy_a) == (proxy_a, True)  # type: ignore[arg-type]
    assert bound_enqueuer._resolve_connection(physical) == (physical, True)  # type: ignore[arg-type]
    assert bound_enqueuer._resolve_connection(proxy_b) == (proxy_b, True)  # type: ignore[arg-type]
    assert bound_enqueuer._resolve_connection(separate) == (separate, False)  # type: ignore[arg-type]

    loop_enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: proxy_a},
        worker_pool=None,
        backend=backend,
    )
    assert loop_enqueuer._resolve_connection(proxy_a) == (proxy_a, True)  # type: ignore[arg-type]
    assert loop_enqueuer._resolve_connection(physical) == (physical, True)  # type: ignore[arg-type]
    assert loop_enqueuer._resolve_connection(separate) == (separate, False)  # type: ignore[arg-type]


# ── Materialized batch payload validation item_index ─────────────────────


@pytest.mark.parametrize("mode", ["autonomous", "explicit_connection", "buffered"])
@pytest.mark.parametrize("managed", [False, True], ids=["plain", "managed"])
async def test_enqueue_batch_payload_validation_reports_item_index(
    mode: _EnqueuerMode,
    managed: bool,
) -> None:
    """A malformed item at index 2 in a materialized in-actor batch reports
    ``item_index == 2`` across plain and managed arms."""
    backend = _make_backend()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    enqueuer, conn = _make_enqueuer_for_mode(mode, backend, clock)
    ref = _make_actor_ref()
    items = [
        _item(ref, "ok-0"),
        _item(ref, "ok-1"),
        EnqueueItem(actor_ref=ref, payload=_OtherPayload()),
    ]

    with pytest.raises(PayloadValidationError, match=r"for item 2") as exc_info:
        await enqueuer.enqueue_batch(
            items,
            connection=conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts a stub connection object.
            failure_policy=AbortBatchAfter(2) if managed else None,
        )

    assert exc_info.value.item_index == 2


# ── Configured idempotency_max_bytes parity ──────────────────────────────


@pytest.mark.parametrize(
    ("limit", "key_len", "should_accept"),
    [
        (64, 64, True),
        (64, 100, False),
        (1200, 1100, True),
        (1200, 1201, False),
    ],
    ids=["lowered_at_limit", "lowered_over_limit", "raised_under_limit", "raised_over_limit"],
)
async def test_sub_job_enqueuer_enforces_configured_idempotency_max_bytes(
    limit: int,
    key_len: int,
    should_accept: bool,
) -> None:
    """Lowered and raised ``idempotency_max_bytes`` bounds apply identically
    across scalar, plain-batch, managed-batch item, and finalizer arms."""
    backend = _make_backend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=cast("asyncpg.Pool", object()),
        backend=backend,
        idempotency_max_bytes=limit,
    )
    ref = _make_actor_ref()
    fin_ref = _make_actor_ref(name="idem_bound_finalizer")

    def _key(prefix: str) -> str:
        return prefix + "k" * (key_len - len(prefix))

    if should_accept:
        await enqueuer.enqueue(ref, _Payload(), idempotency_key=_key("s-"))
        await enqueuer.enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), idempotency_key=_key("p-"))]
        )
        await enqueuer.enqueue_batch(
            [EnqueueItem(actor_ref=ref, payload=_Payload(), idempotency_key=_key("m-"))],
            failure_policy=AbortBatchAfter(1),
            finalizer=EnqueueItem(
                actor_ref=fin_ref, payload=_Payload(), idempotency_key=_key("f-")
            ),
        )
    else:
        with pytest.raises(
            ValueError, match=f"idempotency_key must be at most {limit} UTF-8 bytes"
        ):
            await enqueuer.enqueue(ref, _Payload(), idempotency_key=_key("s-"))
        with pytest.raises(
            ValueError, match=f"idempotency_key for item 1 must be at most {limit} UTF-8 bytes"
        ):
            await enqueuer.enqueue_batch(
                [
                    EnqueueItem(actor_ref=ref, payload=_Payload()),
                    EnqueueItem(actor_ref=ref, payload=_Payload(), idempotency_key=_key("p-")),
                ]
            )
        with pytest.raises(
            ValueError, match=f"idempotency_key for item 1 must be at most {limit} UTF-8 bytes"
        ):
            await enqueuer.enqueue_batch(
                [
                    EnqueueItem(actor_ref=ref, payload=_Payload()),
                    EnqueueItem(actor_ref=ref, payload=_Payload(), idempotency_key=_key("m-")),
                ],
                failure_policy=AbortBatchAfter(1),
            )
        with pytest.raises(
            ValueError, match=f"idempotency_key for item 1 must be at most {limit} UTF-8 bytes"
        ):
            await enqueuer.enqueue_batch(
                [EnqueueItem(actor_ref=ref, payload=_Payload())],
                finalizer=EnqueueItem(
                    actor_ref=fin_ref, payload=_Payload(), idempotency_key=_key("f-")
                ),
            )
        with pytest.raises(
            ValueError, match=f"idempotency_scope for item 1 must be at most {limit} UTF-8 bytes"
        ):
            await enqueuer.enqueue_batch(
                [
                    EnqueueItem(actor_ref=ref, payload=_Payload()),
                    EnqueueItem(
                        actor_ref=ref,
                        payload=_Payload(),
                        idempotency_key="ok",
                        idempotency_scope=_key("sc-"),
                    ),
                ]
            )


# ── Idempotency scope/key pairing and deadline ordering refusals ─────


async def test_sub_job_enqueuer_refuses_scope_without_key_before_write() -> None:
    """A non-empty ``idempotency_scope`` with ``idempotency_key=None`` would
    silently disable idempotency (the partial unique index only fires when a
    key is present), so the scalar arm refuses it, naming both fields, and
    the batch arm names the failing item's coordinate, both before any
    write."""
    backend = _make_backend()
    enqueuer = _make_enqueuer(backend=backend, worker_pool=object())
    ref = _make_actor_ref()

    with pytest.raises(ValueError, match=r"idempotency_scope.*idempotency_key"):
        await enqueuer.enqueue(ref, _Payload(), idempotency_scope="run-1")
    with pytest.raises(
        ValueError, match=r"idempotency_scope for item 1.*idempotency_key for item 1"
    ):
        await enqueuer.enqueue_batch(
            [
                EnqueueItem(actor_ref=ref, payload=_Payload()),
                EnqueueItem(actor_ref=ref, payload=_Payload(), idempotency_scope="run-1"),
            ]
        )

    assert len(backend._jobs) == 0  # pyright: ignore[reportPrivateUsage]  # Why: the refusals are the enqueue boundary's, observable as zero rows.


@pytest.mark.parametrize(
    ("scheduled_at", "schedule_to_close"),
    [
        (datetime(2025, 1, 1, tzinfo=UTC), datetime(2024, 12, 31, 23, 59, tzinfo=UTC)),
        (datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 1, tzinfo=UTC)),
    ],
    ids=["before", "equal"],
)
async def test_sub_job_enqueuer_refuses_inverted_deadline_window(
    scheduled_at: datetime, schedule_to_close: datetime
) -> None:
    """A sub-job whose window ends at or before its schedule time can never
    execute; the shared builder refuses it before any write."""
    enqueuer = _make_enqueuer()
    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await enqueuer.enqueue(
            _make_actor_ref(),
            _Payload(),
            scheduled_at=scheduled_at,
            schedule_to_close=schedule_to_close,
        )


async def test_sub_job_enqueuer_accepts_valid_deadline_window_and_scope_pair() -> None:
    """The refusals above are not a blanket refusal: a window strictly after
    the schedule time (with the deprecation warning) and a scope with a key
    both enqueue."""
    enqueuer = _make_enqueuer(worker_pool=object())
    ref = _make_actor_ref()

    with pytest.warns(DeprecationWarning, match=r"schedule_to_close \(absolute datetime\)"):
        handle = await enqueuer.enqueue(
            ref,
            _Payload(),
            scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
            schedule_to_close=datetime(2025, 1, 1, 0, 1, tzinfo=UTC),
        )
    assert handle.job_id is not None

    scoped = await enqueuer.enqueue(ref, _Payload(), idempotency_key="k", idempotency_scope="run-1")
    assert scoped.job_id is not None


async def test_in_memory_runner_propagates_idempotency_max_bytes_to_ctx_jobs() -> None:
    """``InMemoryBackend(idempotency_max_bytes=...)`` flows into the actor's ``ctx.jobs``."""
    backend = InMemoryBackend(
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        idempotency_max_bytes=64,
    )
    child_ref = _make_actor_ref(name="runner_idem_child")
    caught: list[str] = []

    async def _parent_stub(_payload: object, ctx: Any) -> None:
        try:
            await ctx.jobs.enqueue(child_ref, _Payload(), idempotency_key="x" * 100)
        except ValueError as exc:
            caught.append(str(exc))

    backend.register_stub("runner_idem_parent", _parent_stub, payload_type=_Payload)
    await backend.enqueue(
        make_enqueue_args(
            actor="runner_idem_parent",
            queue="default",
            payload={"value": "go"},
            scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        )
    )
    await backend.run_until_drained()

    assert len(caught) == 1
    assert "at most 64 UTF-8 bytes" in caught[0]


async def test_consume_one_job_propagates_enqueue_settings_to_ctx_jobs() -> None:
    """``consume_one_job(settings=..., enqueuer=None)`` forwards enqueue
    settings into the constructed ``SubJobEnqueuer`` so an actor body gets the
    configured idempotency bound and actor-defaults mode."""
    from taskq.settings import WorkerSettings
    from taskq.worker._consumer import consume_one_job

    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="consumer_idem_child")
    parent_ref = _make_actor_ref(name="consumer_idem_parent")
    backend.register_actor_config(actor=parent_ref.name, queue=parent_ref.queue)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_IDEMPOTENCY_KEY_MAX_BYTES": "64",
            "TASKQ_ACTOR_DEFAULTS": "stored",
        }
    )

    enqueued = await backend.enqueue(
        make_enqueue_args(
            actor=parent_ref.name,
            queue=parent_ref.queue,
            payload={"value": "go"},
            scheduled_at=clock.now(),
        )
    )
    worker_id = new_uuid()
    dispatched = await backend.dispatch_batch(
        worker_id=worker_id,
        queues=[parent_ref.queue],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    assert len(dispatched) == 1 and dispatched[0].id == enqueued.id

    caught: list[str] = []
    observed_actor_defaults: list[str] = []

    async def _run_actor(_job: object, ctx: Any) -> _Result:
        observed_actor_defaults.append(ctx.jobs.actor_defaults)
        # 100 bytes passes the default 1024-byte ceiling, so only the lowered
        # 64-byte setting rejects it here.
        try:
            await ctx.jobs.enqueue(child_ref, _Payload(), idempotency_key="x" * 100)
        except ValueError as exc:
            caught.append(str(exc))
        return _Result()

    outcome = await consume_one_job(
        backend,
        dispatched[0],
        worker_id,
        run_actor=_run_actor,
        actor_config=parent_ref,
        payload_type=_Payload,
        clock=clock,
        enqueuer=None,
        settings=settings,
    )

    assert outcome == "succeeded"
    assert len(caught) == 1
    assert "at most 64 UTF-8 bytes" in caught[0]
    assert observed_actor_defaults == ["stored"]


# ── Root lineage through the running attempt ─────────────────────────
#
# The enqueue arms stamp what the attempt's ambient context says; these
# tests prove the attempt's context is derived from the claimed row alone,
# and that a root → child → grandchild chain keeps one root at any depth.


async def _consume_lineage_attempt(
    backend: InMemoryBackend,
    clock: FakeClock,
    *,
    parent_ref: ActorRef[_Payload, _Result],
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
    parent_id: JobId | None = None,
    metadata: dict[str, object] | None = None,
    expected_outcome: str = "succeeded",
) -> JobRow:
    """Claim and run one job whose row carries *parent_id* and *metadata*.

    The row is inserted directly so the test states the lineage under
    examination rather than producing it; the attempt itself runs through
    :func:`consume_one_job`, the production consumer that derives the
    actor's lineage and the ambient child context.
    """
    from taskq.worker._consumer import consume_one_job

    backend.register_actor_config(actor=parent_ref.name, queue=parent_ref.queue)
    args = make_enqueue_args(
        actor=parent_ref.name,
        queue=parent_ref.queue,
        payload={"value": "go"},
        scheduled_at=clock.now(),
        metadata=metadata,
    )
    await backend.enqueue(replace(args, parent_id=parent_id))
    worker_id = new_uuid()
    dispatched = await backend.dispatch_batch(
        worker_id=worker_id,
        queues=[parent_ref.queue],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    assert len(dispatched) == 1

    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=_SENTINEL_POOL,  # type: ignore[arg-type]  # Why: the autonomous-fallback gate only None-checks the pool; the in-memory backend has none to hand.
        backend=backend,
        clock=clock,
    )
    outcome = await consume_one_job(
        backend,
        dispatched[0],
        worker_id,
        run_actor=run_actor,
        actor_config=parent_ref,
        payload_type=_Payload,
        clock=clock,
        enqueuer=enqueuer,
    )
    assert outcome == expected_outcome
    return dispatched[0]


async def test_root_attempt_stamps_its_tree_root_on_every_child() -> None:
    """A root job is nobody's descendant, and its children descend from it."""
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="lineage_root_child")
    observed: dict[str, object] = {}
    written: dict[str, JobId] = {}

    async def _actor(_job: JobRow, ctx: JobContext[BaseModel]) -> _Result:
        observed["parent_id"] = ctx.parent_id
        observed["root_job_id"] = ctx.root_job_id
        written["scalar"] = (await ctx.jobs.enqueue(child_ref, _Payload())).job_id
        batch = await ctx.jobs.enqueue_batch(
            [EnqueueItem(actor_ref=child_ref, payload=_Payload())],
            finalizer=EnqueueItem(actor_ref=child_ref, payload=_Payload()),
        )
        written["member"] = batch.job_handles[0].job_id
        assert batch.finalizer_handle is not None
        written["finalizer"] = batch.finalizer_handle.job_id
        return _Result()

    root = await _consume_lineage_attempt(
        backend, clock, parent_ref=_make_actor_ref(name="lineage_root"), run_actor=_actor
    )

    assert observed["parent_id"] is None
    assert observed["root_job_id"] is None, "the root job is not its own descendant"
    assert set(written) == {"scalar", "member", "finalizer"}, (
        "the actor must have reached every child-creating arm the assertion covers"
    )
    for arm, job_id in written.items():
        row = await backend.get(job_id)
        assert row is not None, f"the {arm} arm wrote no row"
        assert row.parent_id == root.id
        assert row.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root.id)


async def test_descendant_attempt_children_inherit_the_same_root() -> None:
    """Grandchildren of a stamped root carry that root, not their parent."""
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="lineage_descendant_child")
    root_id, parent_id = new_uuid(), new_uuid()
    observed: dict[str, object] = {}
    written: list[JobId] = []

    async def _actor(_job: JobRow, ctx: JobContext[BaseModel]) -> _Result:
        observed["parent_id"] = ctx.parent_id
        observed["root_job_id"] = ctx.root_job_id
        written.append((await ctx.jobs.enqueue(child_ref, _Payload())).job_id)
        return _Result()

    job = await _consume_lineage_attempt(
        backend,
        clock,
        parent_ref=_make_actor_ref(name="lineage_descendant"),
        run_actor=_actor,
        parent_id=JobId(parent_id),
        metadata={ROOT_JOB_ID_METADATA_KEY: str(root_id)},
    )

    assert observed["parent_id"] == parent_id
    assert observed["root_job_id"] == root_id
    assert len(written) == 1, "the assertion below reads the child this attempt enqueued"
    child = await backend.get(written[0])
    assert child is not None
    assert child.parent_id == job.id, "the immediate parent must survive beside the root"
    assert child.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_id)


async def test_legacy_child_neither_guesses_nor_inherits_a_root() -> None:
    """A row with ``parent_id`` but no valid marker has an unknowable root.

    The immediate parent is never promoted to root, and an enclosing root
    context (a sibling attempt on the same loop, which is what the
    contextvar holds between attempts) must not be inherited: the attempt
    sets ``None`` explicitly, so its children stay out of a stranger's tree.
    """
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="lineage_legacy_child")
    parent_id, stranger_root = new_uuid(), new_uuid()
    observed: dict[str, object] = {}
    written: list[JobId] = []

    async def _actor(_job: JobRow, ctx: JobContext[BaseModel]) -> _Result:
        observed["parent_id"] = ctx.parent_id
        observed["root_job_id"] = ctx.root_job_id
        written.append((await ctx.jobs.enqueue(child_ref, _Payload())).job_id)
        return _Result()

    outer_token = _root_job_id_var.set(stranger_root)
    try:
        job = await _consume_lineage_attempt(
            backend,
            clock,
            parent_ref=_make_actor_ref(name="lineage_legacy"),
            run_actor=_actor,
            parent_id=JobId(parent_id),
        )
        # The attempt unwound its own token: the enclosing context is back.
        assert current_root_job_id() == stranger_root
    finally:
        _root_job_id_var.reset(outer_token)

    assert observed["parent_id"] == parent_id
    assert observed["root_job_id"] is None
    assert len(written) == 1, "the assertion below reads the child this attempt enqueued"
    child = await backend.get(written[0])
    assert child is not None
    assert child.parent_id == job.id
    assert ROOT_JOB_ID_METADATA_KEY not in child.metadata


async def test_three_level_fan_out_shares_one_root_and_immediate_parents() -> None:
    """root → child → grandchild: one root, each job's own parent."""
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="lineage_chain_child")
    grandchild_ref = _make_actor_ref(name="lineage_chain_grandchild")
    lineage_seen: dict[str, tuple[object, object]] = {}
    ids: dict[str, JobId] = {}

    async def _root_stub(_payload: object, ctx: Any) -> None:
        lineage_seen["root"] = (ctx.parent_id, ctx.root_job_id)
        ids["root"] = ctx.job_id
        ids["child"] = (await ctx.jobs.enqueue(child_ref, _Payload())).job_id

    async def _child_stub(_payload: object, ctx: Any) -> None:
        lineage_seen["child"] = (ctx.parent_id, ctx.root_job_id)
        ids["grandchild"] = (await ctx.jobs.enqueue(grandchild_ref, _Payload())).job_id

    async def _grandchild_stub(_payload: object, ctx: Any) -> None:
        lineage_seen["grandchild"] = (ctx.parent_id, ctx.root_job_id)

    root_ref = _make_actor_ref(name="lineage_chain_root")
    backend.register_stub(root_ref, _root_stub)
    backend.register_stub(child_ref, _child_stub)
    backend.register_stub(grandchild_ref, _grandchild_stub)

    await backend.enqueue(
        make_enqueue_args(
            actor=root_ref.name,
            queue=root_ref.queue,
            payload={"value": "go"},
            scheduled_at=clock.now(),
        )
    )
    await backend.run_until_drained()

    assert set(ids) == {"root", "child", "grandchild"}, "the drain must have run all three levels"
    root_row = await backend.get(ids["root"])
    child_row = await backend.get(ids["child"])
    grandchild_row = await backend.get(ids["grandchild"])
    assert root_row is not None
    assert child_row is not None
    assert grandchild_row is not None

    # Each actor's own view: the root has no ancestor, everyone below it
    # shares the root, and each reports its immediate parent.
    assert lineage_seen["root"] == (None, None)
    assert lineage_seen["child"] == (root_row.id, root_row.id)
    assert lineage_seen["grandchild"] == (child_row.id, root_row.id)

    # The durable rows agree, at every depth.
    assert child_row.parent_id == root_row.id
    assert child_row.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_row.id)
    assert grandchild_row.parent_id == child_row.id
    assert grandchild_row.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_row.id)


async def test_a_failed_attempt_leaves_no_root_in_the_ambient_context() -> None:
    """The attempt's root is unwound on the exception path too.

    The reset lives in the consumer's single ``finally``, so a raising (or
    cancelled) actor unwinds exactly as a returning one does. A leaked root
    would stamp every later enqueue on the same loop with a tree the enqueue
    has nothing to do with.
    """
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="lineage_raising_child")

    async def _actor(_job: JobRow, ctx: JobContext[BaseModel]) -> _Result:
        assert ctx.root_job_id is None
        # The children read the ambient var, not ctx: it must already carry
        # this attempt's root while the body runs.
        assert current_root_job_id() == ctx.job_id
        raise RuntimeError("actor body failed after the context was installed")

    await _consume_lineage_attempt(
        backend,
        clock,
        parent_ref=_make_actor_ref(name="lineage_raising"),
        run_actor=_actor,
        expected_outcome="scheduled",
    )

    assert current_root_job_id() is None
    handle = await SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=_SENTINEL_POOL,  # type: ignore[arg-type]  # Why: the autonomous-fallback gate only None-checks the pool; the in-memory backend has none to hand.
        backend=backend,
        clock=clock,
    ).enqueue(child_ref, _Payload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert ROOT_JOB_ID_METADATA_KEY not in row.metadata


async def test_a_cancelled_attempt_leaves_no_root_in_the_ambient_context() -> None:
    """Cancellation unwinds the attempt's root before later enqueues run."""
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    child_ref = _make_actor_ref(name="lineage_cancelled_child")

    async def _actor(_job: JobRow, ctx: JobContext[BaseModel]) -> _Result:
        assert current_root_job_id() == ctx.job_id
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await _consume_lineage_attempt(
            backend,
            clock,
            parent_ref=_make_actor_ref(name="lineage_cancelled"),
            run_actor=_actor,
        )

    assert current_root_job_id() is None
    handle = await SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=_SENTINEL_POOL,  # type: ignore[arg-type]  # Why: the autonomous-fallback gate only None-checks the pool; the in-memory backend has none to hand.
        backend=backend,
        clock=clock,
    ).enqueue(child_ref, _Payload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert ROOT_JOB_ID_METADATA_KEY not in row.metadata
