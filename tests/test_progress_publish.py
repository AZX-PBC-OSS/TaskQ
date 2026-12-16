"""Unit tests for progress publish and consumer-level state-change paths."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
import structlog
import structlog.testing
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import ConnLike, JobRow
from taskq.constants import progress_channel, progress_global_channel, progress_root_channel
from taskq.context import JobContext
from taskq.progress._buffer import _PendingPublish, _ProgressBuffer
from taskq.progress._publish import (
    _publish_event_channels,
    _publish_progress_event,
    _publish_progress_event_coalesced,
    _publish_state_change_event,
)
from taskq.retry import ActorConfigLike
from taskq.testing.in_memory import PassthroughPayload
from taskq.testing.otel import counter_data_points, counter_value, setup_meter
from tests._progress_context import make_progress_context

_JOB_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000001")
_SCHEMA_LABEL = "taskq_test"


def _make_redis_mock(*, raise_on_publish: Exception | None = None) -> AsyncMock:
    client = AsyncMock()
    if raise_on_publish is not None:
        client.publish.side_effect = raise_on_publish
    else:
        client.publish.return_value = 1
    return client


class _RecordingPipeline:
    """Pipeline double: records queued publish commands and execute round trips.

    Queuing is a local buffer append on a real pipeline - no await per
    command - and the round trip happens only at ``execute``, so both
    methods here are synchronous bar ``execute``.
    """

    def __init__(self, *, error: Exception | None = None) -> None:
        self.queued: list[tuple[str, str]] = []
        self.execute_count = 0
        self._error = error

    def publish(self, channel: str, payload: str) -> None:
        self.queued.append((channel, payload))

    async def execute(self) -> list[int]:
        self.execute_count += 1
        if self._error is not None:
            raise self._error
        return [1] * len(self.queued)

    async def __aenter__(self) -> "_RecordingPipeline":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _RecordingRedisClient:
    """Client double separating pipelined publishes from direct ones.

    ``pipelines`` / ``pipeline_kwargs`` record what the multi-channel path
    built; ``direct_publishes`` records single ``client.publish`` round
    trips - the sequential shape the multi-channel path must not use.
    ``execute_error`` wires a failing round trip for failure-path tests.
    """

    def __init__(self) -> None:
        self.pipelines: list[_RecordingPipeline] = []
        self.pipeline_kwargs: list[dict[str, object]] = []
        self.direct_publishes: list[tuple[str, str]] = []
        self.execute_error: Exception | None = None

    def pipeline(self, **kwargs: object) -> _RecordingPipeline:
        self.pipeline_kwargs.append(dict(kwargs))
        pipe = _RecordingPipeline(error=self.execute_error)
        self.pipelines.append(pipe)
        return pipe

    async def publish(self, channel: str, payload: str) -> int:
        self.direct_publishes.append((channel, payload))
        return 1


def _make_publish_args(
    redis_client: object = None,
    *,
    publish_global: bool = True,
) -> tuple[object, object, dict[UUID, _ProgressBuffer]]:
    """Return (redis_client, settings, progress_buffers) for _publish_state_change_event."""
    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": _SCHEMA_LABEL,
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "true" if publish_global else "false",
        }
    )
    buffers: dict[UUID, _ProgressBuffer] = {}
    return redis_client, s, buffers


# ── terminal flush before mark_succeeded drains the buffer ─────────


async def test_terminal_flush_before_mark_succeeded_drains_buffer() -> None:
    """Actor calls ctx.progress(step=1) then succeeds. After the job completes
    (in-memory backend), progress_seq >= 1 in the row and pending_seq_delta == 0
    (buffer was drained before mark_succeeded)."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime

    from taskq._ids import new_job_id, new_uuid
    from taskq.backend._protocol import EnqueueArgs
    from taskq.progress._flush import _flush_buffer_immediate
    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    job_id = new_job_id()
    worker_id = new_uuid()

    args = EnqueueArgs(
        id=job_id,
        actor="test_actor",
        queue="default",
        payload={},
        payload_schema_ver=1,
        max_attempts=3,
        retry_kind="fixed",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        priority=0,
        fairness_key=None,
        metadata={},
        identity_key=None,
        idempotency_key=None,
        trace_id=None,
        span_id=None,
    )
    await backend.enqueue(args)
    from datetime import timedelta as _td2

    assert (
        len(
            await backend.dispatch_batch(
                worker_id=worker_id, queues=["default"], limit=1, lock_lease=_td2(seconds=60)
            )
        )
        == 1
    )

    buf = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
    buffers = {job_id: buf}

    # Build a pool mock that returns progress_seq=1 after flush
    conn = AsyncMock()
    conn.fetchrow.return_value = {"progress_seq": 1}
    pool = MagicMock()

    @asynccontextmanager
    async def _acquire(
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature; the flush's checkout budget must reach the double.
    ) -> AsyncGenerator[AsyncMock, None]:
        yield conn

    pool.acquire = _acquire

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "taskq_test",
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
        }
    )

    ctx = make_progress_context(
        buffers, job_id, worker_id=worker_id, backend=backend, settings=settings
    )

    # Actor body: call ctx.progress then succeed
    await ctx.progress(step=1)
    assert buf.pending_seq_delta == 1
    assert buf.dirty is True

    # Pre-terminal flush (consumer does this before mark_succeeded)
    await _flush_buffer_immediate(pool, "taskq_test", job_id, worker_id, buffers)

    assert buf.pending_seq_delta == 0
    assert buf.dirty is False

    await backend.mark_succeeded(job_id, worker_id, None, progress_seq=1, attempt=1, claim_epoch=1)

    row = await backend.get(job_id)
    assert row is not None
    assert row.status == "succeeded"
    assert row.progress_seq >= 1


# ── ctx.progress() publishes to schema-scoped per-job channel ──────


async def test_ctx_progress_publishes_to_schema_scoped_channel() -> None:
    """Mock Redis; two ctx.progress() calls; redis.publish called exactly twice
    with the correct schema-scoped per-job channel."""
    from datetime import UTC, datetime

    from taskq.progress._buffer import _ProgressBuffer
    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    redis_client = _make_redis_mock()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "testschema",
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
        }
    )

    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    buffers = {_JOB_ID: buf}

    ctx = make_progress_context(
        buffers, _JOB_ID, backend=backend, settings=settings, redis_client=redis_client
    )

    await ctx.progress(step=1)
    await ctx.progress(step=2)

    assert redis_client.publish.await_count == 2
    expected_channel = progress_channel("testschema", _JOB_ID)
    for call in redis_client.publish.call_args_list:
        assert call[0][0] == expected_channel


class _CountingPublishRedis:
    """Client double counting single-channel publish round trips.

    Stands in for the non-global publish path (``progress_publish_global``
    off): one ``publish`` await per event, the round trip the coalescing
    gate is measured against.
    """

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel: str, payload: str) -> int:
        self.published.append((channel, payload))
        return 1


# ── ctx.progress() coalesces publishes while one is in flight ──────


async def test_rapid_progress_calls_coalesce_in_flight_publishes() -> None:
    """N rapid progress() calls publish at most twice; the last publish
    carries the final call's seq.

    Why: ctx.progress() fires at actor call rate and each uncoalesced
    publish is one Redis round trip. The in-flight gate keeps one publish
    per job in the air at a time; calls racing a running publish latch on
    the buffer and the running task re-publishes the latch. The final
    call must never be the dropped one: it reaches the channel either
    directly or through the latch."""
    from taskq.progress._buffer import _ProgressBuffer
    from taskq.settings import WorkerSettings

    redis_client = _CountingPublishRedis()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "testschema",
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
        }
    )
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    buffers = {_JOB_ID: buf}
    publish_tasks: set[asyncio.Task[None]] = set()

    ctx = make_progress_context(
        buffers,
        _JOB_ID,
        settings=settings,
        redis_client=redis_client,
        pending_publish_tasks=publish_tasks,
    )

    for i in range(10):
        await ctx.progress(step=i + 1)

    if publish_tasks:
        await asyncio.gather(*publish_tasks)

    assert len(redis_client.published) <= 2
    last_event = json.loads(redis_client.published[-1][1])
    assert last_event["seq"] == 10
    assert last_event["step"] == 10


async def test_progress_call_after_gate_releases_publishes_directly() -> None:
    """A call landing once the gate is free publishes immediately: the
    latch is a coalescing mechanism for racing calls, never a delay the
    next call has to wait behind."""
    from taskq.progress._buffer import _ProgressBuffer
    from taskq.settings import WorkerSettings

    redis_client = _CountingPublishRedis()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "testschema",
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
        }
    )
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    buffers = {_JOB_ID: buf}
    publish_tasks: set[asyncio.Task[None]] = set()

    ctx = make_progress_context(
        buffers,
        _JOB_ID,
        settings=settings,
        redis_client=redis_client,
        pending_publish_tasks=publish_tasks,
    )

    await ctx.progress(step=1)
    await asyncio.sleep(0)  # let the publish task run to completion
    assert buf.publish_in_flight is False
    await ctx.progress(step=2)
    await asyncio.gather(*publish_tasks)

    seqs = [json.loads(payload)["seq"] for _, payload in redis_client.published]
    assert seqs == [1, 2]


# ── OTel counter incremented with correct attributes on failure ─────


async def test_publish_failure_increments_otel_counter_with_labels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Redis publish raises ConnectionError. Assert OTel counter
    taskq.progress.publish_failures == 1 with 'channel' and 'error_type'
    attributes."""
    import taskq.obs._otel as otel_mod

    reader = setup_meter(monkeypatch)
    # Create counter from the already-patched test-scoped meter
    new_counter = otel_mod.get_meter().create_counter("taskq.progress.publish_failures")
    monkeypatch.setattr(otel_mod, "_progress_publish_failures", new_counter)
    otel_mod.set_otel_enabled(True)

    redis_client = _make_redis_mock(raise_on_publish=ConnectionError("redis down"))

    await _publish_event_channels(
        redis_client,
        [("per_job", progress_channel(_SCHEMA_LABEL, _JOB_ID))],
        '{"v": 1}',
        job_id=_JOB_ID,
        actor="my_actor",
        seq=1,
    )

    assert counter_value(reader, "taskq.progress.publish_failures") == 1
    points = counter_data_points(reader, "taskq.progress.publish_failures")
    assert len(points) == 1
    attrs = dict(points[0].attributes or {})  # type: ignore[arg-type] # Why: OTel AttributeValue union is complex; runtime is always str-keyed.
    assert "channel" in attrs
    assert "error_type" in attrs


# ── redis_client=None → no publish, buffer stays dirty ─────────────


async def test_ctx_progress_no_publish_when_redis_client_none() -> None:
    """When _redis_client is None, ctx.progress() does not attempt Redis publish
    and the buffer is still marked dirty."""
    from datetime import UTC, datetime

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    buffers = {_JOB_ID: buf}

    ctx = make_progress_context(buffers, _JOB_ID, backend=backend, settings=settings)

    await ctx.progress(step=1)

    assert buf.dirty is True
    assert buf.pending_seq_delta == 1


# ── progress_publish_global=True → both channels in one pipelined round trip ──


async def test_publish_progress_event_global_channel_when_enabled() -> None:
    """progress_publish_global=True (the default): the per-job and global
    publishes share one pipelined round trip - one pipeline, one execute,
    both channels queued - never two sequential client.publish awaits,
    which doubled every progress call's round trips and worst-case
    timeout budget."""
    client = _RecordingRedisClient()

    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": _SCHEMA_LABEL,
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "true",
        }
    )

    await _publish_progress_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        s,
        actor="my_actor",
        job_id=_JOB_ID,
        parent_id=None,
        root_job_id=None,
        step=None,
        percent=None,
        detail=None,
        data=None,
        seq=1,
    )

    assert len(client.pipelines) == 1, (
        f"expected exactly one pipeline for the dual-channel publish, got {len(client.pipelines)}"
    )
    assert client.pipelines[0].execute_count == 1, (
        "both channel publishes must go out in one execute round trip"
    )
    assert client.direct_publishes == [], (
        "the multi-channel path must not issue sequential direct publishes"
    )
    channels = {channel for channel, _payload in client.pipelines[0].queued}
    expected = {progress_channel(_SCHEMA_LABEL, _JOB_ID), progress_global_channel(_SCHEMA_LABEL)}
    assert channels == expected, f"expected both channels queued, got {channels}"
    payloads = {payload for _channel, payload in client.pipelines[0].queued}
    assert len(payloads) == 1, "both channels must carry the identical event payload"


async def test_publish_dual_channel_delivers_to_both_subscribers() -> None:
    """Behavioural delivery pin for the pipelined dual publish: real
    pub/sub subscribers on the per-job and global channels each receive
    the identical event payload - pipelining the two PUBLISH commands
    must not change what subscribers see."""
    fakeredis_mod = pytest.importorskip("fakeredis")
    fakeredis_aio = pytest.importorskip("fakeredis.aioredis")
    server = fakeredis_mod.FakeServer()
    publisher = fakeredis_aio.FakeRedis(server=server)
    subscriber = fakeredis_aio.FakeRedis(server=server)
    per_job = progress_channel(_SCHEMA_LABEL, _JOB_ID)
    global_channel = progress_global_channel(_SCHEMA_LABEL)

    pubsub = subscriber.pubsub()
    await pubsub.subscribe(per_job, global_channel)

    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": _SCHEMA_LABEL,
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "true",
        }
    )

    await _publish_progress_event(
        publisher,  # type: ignore[arg-type]  # Why: fakeredis satisfies the redis.asyncio.Redis runtime surface; the publish/pipeline seam is what is under test.
        s,
        actor="my_actor",
        job_id=_JOB_ID,
        parent_id=None,
        root_job_id=None,
        step=None,
        percent=None,
        detail=None,
        data=None,
        seq=1,
    )

    received: dict[bytes, bytes] = {}
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 2.0
    while len(received) < 2 and loop.time() < deadline:
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.05)
        if message is not None and message.get("type") == "message":
            received[message["channel"]] = message["data"]
    await pubsub.aclose()
    await publisher.aclose()
    await subscriber.aclose()

    assert set(received) == {per_job.encode(), global_channel.encode()}, (
        f"expected the event on both channels, got {set(received)}"
    )
    assert len(set(received.values())) == 1, "both channels must carry the identical payload"
    parsed = json.loads(next(iter(received.values())))
    assert parsed["kind"] == "progress"
    assert parsed["seq"] == 1


async def test_publish_dual_channel_pipeline_failure_counts_both_channels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed pipelined execute never raises and counts one delivery
    failure for EACH channel: one execute serves both, so both
    channel-level counters are true statements - and a hard Redis outage
    totals the same two increments the sequential shape produced."""
    import taskq.obs._otel as otel_mod

    reader = setup_meter(monkeypatch)
    new_counter = otel_mod.get_meter().create_counter("taskq.progress.publish_failures")
    monkeypatch.setattr(otel_mod, "_progress_publish_failures", new_counter)
    otel_mod.set_otel_enabled(True)

    client = _RecordingRedisClient()
    client.execute_error = ConnectionError("redis down")

    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": _SCHEMA_LABEL,
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "true",
        }
    )

    # Must not raise - the publish is fire-and-forget.
    await _publish_progress_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the failure path is exercised.
        s,
        actor="my_actor",
        job_id=_JOB_ID,
        parent_id=None,
        root_job_id=None,
        step=None,
        percent=None,
        detail=None,
        data=None,
        seq=1,
    )

    assert len(client.pipelines) == 1
    assert client.pipelines[0].execute_count == 1
    assert counter_value(reader, "taskq.progress.publish_failures") == 2
    points = counter_data_points(reader, "taskq.progress.publish_failures")
    labels = {str(p.attributes.get("channel")) for p in points if p.attributes is not None}
    assert labels == {"per_job", "global"}


async def test_state_change_event_dual_channel_single_pipeline_round_trip() -> None:
    """progress_publish_global=True state_change events take the same
    single pipelined round trip as progress events: both channels queued
    on one pipeline, one execute, no direct publishes."""
    client = _RecordingRedisClient()
    _rc, settings, buffers = _make_publish_args(redis_client=client, publish_global=True)

    await _publish_state_change_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        settings,
        _JOB_ID,
        "my_actor",
        buffers,
        parent_id=None,
        root_job_id=None,
        status="running",
        terminal=False,
    )

    assert len(client.pipelines) == 1
    assert client.pipelines[0].execute_count == 1
    assert client.direct_publishes == []
    channels = {channel for channel, _payload in client.pipelines[0].queued}
    expected = {progress_channel(_SCHEMA_LABEL, _JOB_ID), progress_global_channel(_SCHEMA_LABEL)}
    assert channels == expected
    payloads = {payload for _channel, payload in client.pipelines[0].queued}
    assert len(payloads) == 1
    parsed = json.loads(next(iter(payloads)))
    assert parsed["kind"] == "state_change"


# ── progress_publish_global=False → only per-job channel ──────────


async def test_publish_progress_event_no_global_when_disabled() -> None:
    redis_client = _make_redis_mock()

    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": _SCHEMA_LABEL,
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
        }
    )

    await _publish_progress_event(
        redis_client,
        s,
        actor="my_actor",
        job_id=_JOB_ID,
        parent_id=None,
        root_job_id=None,
        step=None,
        percent=None,
        detail=None,
        data=None,
        seq=1,
    )

    assert redis_client.publish.await_count == 1
    assert redis_client.publish.call_args[0][0] == progress_channel(_SCHEMA_LABEL, _JOB_ID)


# ── terminal transition emits terminal=True, kind=state_change ─────


async def test_terminal_transition_publishes_terminal_state_change() -> None:
    """Simulate mark_succeeded terminal transition via _publish_state_change_event.
    Final published event must have terminal=True, kind='state_change',
    status='succeeded'. Progress events (terminal=False) come first."""
    redis_client = _make_redis_mock()
    _rc, settings, buffers = _make_publish_args(redis_client=redis_client, publish_global=False)

    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=2, attempt=1)
    buffers[_JOB_ID] = buf

    await _publish_state_change_event(
        redis_client,
        settings,
        _JOB_ID,
        "my_actor",
        buffers,
        parent_id=None,
        root_job_id=None,
        status="succeeded",
        terminal=True,
    )

    payload_json = redis_client.publish.call_args[0][1]
    parsed = json.loads(payload_json)
    assert parsed["kind"] == "state_change"
    assert parsed["status"] == "succeeded"
    assert parsed["terminal"] is True


# ── state_change event for running has terminal=False ────────────


async def test_state_change_event_running_is_not_terminal() -> None:
    """_publish_state_change_event for status='running' must produce
    kind='state_change', status='running', terminal=False."""
    redis_client = _make_redis_mock()
    _rc, settings, buffers = _make_publish_args(redis_client=redis_client, publish_global=False)

    await _publish_state_change_event(
        redis_client,
        settings,
        _JOB_ID,
        "my_actor",
        buffers,
        parent_id=None,
        root_job_id=None,
        status="running",
        terminal=False,
    )

    payload_json = redis_client.publish.call_args[0][1]
    parsed = json.loads(payload_json)
    assert parsed["kind"] == "state_change"
    assert parsed["status"] == "running"
    assert parsed["terminal"] is False


# ── all mark_* methods produce state_change with correct status ───


@pytest.mark.parametrize(
    ("status", "terminal"),
    [
        ("running", False),
        ("succeeded", True),
        ("failed", True),
        ("cancelled", True),
        ("abandoned", True),
        ("snoozed", False),
    ],
)
async def test_state_change_event_for_all_mark_methods(status: str, terminal: bool) -> None:
    """Each mark_* transition publishes kind='state_change' with the correct
    status and terminal flag."""
    redis_client = _make_redis_mock()
    _rc, settings, buffers = _make_publish_args(redis_client=redis_client, publish_global=False)

    await _publish_state_change_event(
        redis_client,
        settings,
        _JOB_ID,
        "my_actor",
        buffers,
        parent_id=None,
        root_job_id=None,
        status=status,
        terminal=terminal,
    )

    payload_json = redis_client.publish.call_args[0][1]
    parsed = json.loads(payload_json)
    assert parsed["kind"] == "state_change"
    assert parsed["status"] == status


# ── ctx.progress() published event has kind=progress, status=running


async def test_ctx_progress_event_has_kind_progress_and_status_running() -> None:
    """The event published by ctx.progress() has kind='progress' and
    status='running'."""
    from datetime import UTC, datetime

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    captured: list[dict[str, object]] = []
    redis_client = AsyncMock()

    async def _capture(channel: str, payload: str) -> int:
        captured.append(json.loads(payload))
        return 1

    redis_client.publish.side_effect = _capture

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "taskq_test",
            "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
        }
    )
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    buffers = {_JOB_ID: buf}

    ctx = make_progress_context(
        buffers, _JOB_ID, backend=backend, settings=settings, redis_client=redis_client
    )

    await ctx.progress(step=1)

    assert len(captured) == 1
    assert captured[0]["kind"] == "progress"
    assert captured[0]["status"] == "running"
    assert captured[0]["terminal"] is False


# ── cancel discards buffer; no flush; terminal state_change published


async def test_cancel_discards_buffer_no_flush_terminal_state_change() -> None:
    """Job calls ctx.progress() twice, then is hard-cancelled.
    Assert: buffer is discarded (not flushed); a kind='state_change' terminal
    event with terminal=True, status='cancelled' is published; in-memory row
    has status='cancelled'."""
    from datetime import UTC, datetime

    from taskq._ids import new_job_id, new_uuid
    from taskq.backend._protocol import EnqueueArgs
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    job_id = new_job_id()
    worker_id = new_uuid()

    args = EnqueueArgs(
        id=job_id,
        actor="test_actor",
        queue="default",
        payload={},
        payload_schema_ver=1,
        max_attempts=3,
        retry_kind="fixed",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        priority=0,
        fairness_key=None,
        metadata={},
        identity_key=None,
        idempotency_key=None,
        trace_id=None,
        span_id=None,
    )
    await backend.enqueue(args)
    from datetime import timedelta as _td2

    jobs = await backend.dispatch_batch(
        worker_id=worker_id, queues=["default"], limit=1, lock_lease=_td2(seconds=60)
    )
    assert len(jobs) == 1

    redis_client = _make_redis_mock()
    buf = _ProgressBuffer(job_id=job_id, base_seq=0, attempt=1)
    buffers = {job_id: buf}

    # Simulate two ctx.progress() calls (no flush)
    buf.pending_seq_delta = 2
    buf.pending_state["step"] = 2
    buf.dirty = True

    # Cancel: pop buffer (discard, not flush), then mark_cancelled
    cancel_buf = buffers.pop(job_id)
    override_seq = cancel_buf.base_seq
    override_state = dict(cancel_buf.pending_state)

    await backend.mark_cancelled(job_id, worker_id, progress_seq=0, attempt=1, claim_epoch=1)

    row = await backend.get(job_id)
    assert row is not None
    assert row.status == "cancelled"

    # The in-memory backend did not receive the pending progress (buffer was discarded)
    # progress_seq=0 because we passed 0 (buffer was discarded, not flushed)
    assert row.progress_seq == 0

    # Publish terminal state_change event (what the consumer does after discard)
    _rc, settings, _bufs = _make_publish_args(redis_client=redis_client, publish_global=False)
    await _publish_state_change_event(
        redis_client,
        settings,
        job_id,
        "test_actor",
        None,
        parent_id=None,
        root_job_id=None,
        status="cancelled",
        terminal=True,
        _override_seq=override_seq,
        _override_pending_state=override_state,
    )

    payload_json = redis_client.publish.call_args[0][1]
    parsed = json.loads(payload_json)
    assert parsed["kind"] == "state_change"
    assert parsed["status"] == "cancelled"
    assert parsed["terminal"] is True


# ── state-change publish failure does not fail the job ────────────


async def test_state_change_publish_failure_does_not_fail_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Redis publish failure during state_change event must not propagate.
    publish_failures counter >= 1; publish is fire-and-forget."""
    import taskq.obs._otel as otel_mod

    reader = setup_meter(monkeypatch)
    new_counter = otel_mod.get_meter().create_counter("taskq.progress.publish_failures")
    monkeypatch.setattr(otel_mod, "_progress_publish_failures", new_counter)
    otel_mod.set_otel_enabled(True)

    redis_client = _make_redis_mock(raise_on_publish=ConnectionError("redis down"))
    _rc, settings, buffers = _make_publish_args(redis_client=redis_client, publish_global=False)

    # Must not raise
    await _publish_state_change_event(
        redis_client,
        settings,
        _JOB_ID,
        "my_actor",
        buffers,
        parent_id=None,
        root_job_id=None,
        status="running",
        terminal=False,
    )

    assert counter_value(reader, "taskq.progress.publish_failures") >= 1


# ── Regression: ProgressEvent construction error is fire-and-forget ────────


async def test_publish_progress_event_construction_error_is_fire_and_forget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If ProgressEvent construction fails, the error is caught and the
    OTel counter increments; the coroutine does not raise."""
    import taskq.obs._otel as otel_mod
    import taskq.progress._events as events_mod

    reader = setup_meter(monkeypatch)
    new_counter = otel_mod.get_meter().create_counter("taskq.progress.publish_failures")
    monkeypatch.setattr(otel_mod, "_progress_publish_failures", new_counter)
    otel_mod.set_otel_enabled(True)

    redis_client = _make_redis_mock()

    settings = MagicMock()
    settings.schema_name = _SCHEMA_LABEL
    settings.progress_publish_global = False

    def _failing_init(self: object, **kwargs: object) -> None:
        raise ValueError("simulated construction error")

    monkeypatch.setattr(events_mod.ProgressEvent, "__init__", _failing_init)

    await _publish_progress_event(
        redis_client,
        settings,
        "test_actor",
        _JOB_ID,
        parent_id=None,
        root_job_id=None,
        step=1,
        percent=50.0,
        detail=None,
        data=None,
        seq=1,
    )

    assert counter_value(reader, "taskq.progress.publish_failures") >= 1


# ── Regression: clean-buffer cancel path preserves base_seq (not 0) ──────


async def test_cancel_clean_buffer_consumes_one_past_base_seq() -> None:
    """When the buffer is clean (post-flush,
    base_seq=5, pending_seq_delta=0), the cancel path must read the head from
    base_seq (5), not 0, and the state-change write CONSUMES the next seq
    (6): the cancel event must strictly follow the progress event at 5, so a
    seq-cursor consumer never dedupes it away. _terminal_seq_and_state
    ensures both the head read and the consumption."""
    from taskq._ids import new_job_id, new_uuid
    from taskq.backend._protocol import EnqueueArgs
    from taskq.progress._buffer import _terminal_seq_and_state
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    job_id = new_job_id()
    worker_id = new_uuid()

    args = EnqueueArgs(
        id=job_id,
        actor="test_actor",
        queue="default",
        payload={},
        payload_schema_ver=1,
        max_attempts=3,
        retry_kind="fixed",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        priority=0,
        fairness_key=None,
        metadata={},
        identity_key=None,
        idempotency_key=None,
        trace_id=None,
        span_id=None,
    )
    await backend.enqueue(args)
    from datetime import timedelta as _td2

    jobs = await backend.dispatch_batch(
        worker_id=worker_id, queues=["default"], limit=1, lock_lease=_td2(seconds=60)
    )
    assert len(jobs) == 1

    redis_client = _make_redis_mock()
    # Simulate a buffer that has been flushed: base_seq=5, clean
    buf = _ProgressBuffer(job_id=job_id, base_seq=5, pending_seq_delta=0, dirty=False)
    buf.pending_state = {"step": 5}
    buffers = {job_id: buf}

    # Cancel: pop buffer (discard, not flush), compute seq via _terminal_seq_and_state
    cancel_buf = buffers.pop(job_id)
    cancel_seq, cancel_state = _terminal_seq_and_state(cancel_buf)

    # The critical assertion: cancel_seq must be 6 (head 5, consumed), not 0
    assert cancel_seq == 6
    assert cancel_state == {"step": 5}

    await backend.mark_cancelled(
        job_id, worker_id, progress_seq=cancel_seq, attempt=1, claim_epoch=1
    )

    row = await backend.get(job_id)
    assert row is not None
    assert row.status == "cancelled"
    assert row.progress_seq == 6

    # Publish terminal state_change event with the correct override values
    _rc, settings, _bufs = _make_publish_args(redis_client=redis_client, publish_global=False)
    await _publish_state_change_event(
        redis_client,
        settings,
        job_id,
        "test_actor",
        None,
        parent_id=None,
        root_job_id=None,
        status="cancelled",
        terminal=True,
        _override_seq=cancel_seq,
        _override_pending_state=cancel_state,
    )

    payload_json = redis_client.publish.call_args[0][1]
    parsed = json.loads(payload_json)
    assert parsed["kind"] == "state_change"
    assert parsed["status"] == "cancelled"
    assert parsed["terminal"] is True
    assert parsed["seq"] == 6


# ── Failure warning carries the job fields; success binds nothing ───


@pytest.fixture
def _fresh_publish_failure_window(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: fixture consumed by the test runner through usefixtures; pyright does not track fixture usage.
    """The failure WARNING is window-gated per channel across the process;
    start each test outside every window so its first failure emits."""
    from taskq.progress import _publish as publish_mod

    monkeypatch.setattr(publish_mod, "_publish_failure_warned", {})


@pytest.mark.usefixtures("_fresh_publish_failure_window")
async def test_progress_publish_failure_warning_carries_job_fields() -> None:
    import structlog

    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL, "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false"}
    )
    redis_client = _make_redis_mock(raise_on_publish=ConnectionError("redis down"))

    with structlog.testing.capture_logs() as captured:
        await _publish_progress_event(
            redis_client,
            s,
            actor="my_actor",
            job_id=_JOB_ID,
            parent_id=None,
            root_job_id=None,
            step=1,
            percent=None,
            detail=None,
            data=None,
            seq=7,
        )

    [warning] = [e for e in captured if e["event"] == "progress-publish-failure"]
    assert warning["log_level"] == "warning"
    assert warning["job_id"] == str(_JOB_ID)
    assert warning["actor"] == "my_actor"
    assert warning["seq"] == 7
    assert warning["channel"] == progress_channel(_SCHEMA_LABEL, _JOB_ID)
    assert warning["error_type"] == "ConnectionError"


@pytest.mark.usefixtures("_fresh_publish_failure_window")
async def test_state_change_publish_failure_warning_carries_job_fields() -> None:
    import structlog

    from taskq.settings import WorkerSettings

    s = WorkerSettings.load_from_dict(
        {"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL, "TASKQ_PROGRESS_PUBLISH_GLOBAL": "true"}
    )
    client = _RecordingRedisClient()
    client.execute_error = ConnectionError("redis down")
    buf = _ProgressBuffer(job_id=_JOB_ID, base_seq=3, attempt=1)
    buf.pending_state["step"] = 2

    with structlog.testing.capture_logs() as captured:
        await _publish_state_change_event(
            client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the failure path is exercised.
            s,
            _JOB_ID,
            "my_actor",
            {_JOB_ID: buf},
            parent_id=None,
            root_job_id=None,
            status="succeeded",
            terminal=True,
        )

    [warning] = [e for e in captured if e["event"] == "progress-publish-failure"]
    assert warning["log_level"] == "warning"
    assert warning["job_id"] == str(_JOB_ID)
    assert warning["actor"] == "my_actor"
    assert warning["seq"] == 3
    assert warning["status"] == "succeeded"
    assert warning["channels"] == [
        progress_channel(_SCHEMA_LABEL, _JOB_ID),
        progress_global_channel(_SCHEMA_LABEL),
    ]
    assert warning["error_type"] == "ConnectionError"


async def test_successful_publish_binds_no_logger(monkeypatch: pytest.MonkeyPatch) -> None:
    """The job fields are read only by the failure WARNING; a publish that
    succeeds must not pay to bind them onto a logger first."""
    from taskq.progress import _publish as publish_mod
    from taskq.settings import WorkerSettings

    binds: list[dict[str, object]] = []
    real_log = publish_mod._log  # type: ignore[reportPrivateUsage]  # Why: the spy wraps the module logger the publish path writes through.

    class _BindSpy:
        def bind(self, **fields: object) -> object:
            binds.append(fields)
            return real_log.bind(**fields)

        def __getattr__(self, name: str) -> object:
            return getattr(real_log, name)

    monkeypatch.setattr(publish_mod, "_log", _BindSpy())

    s = WorkerSettings.load_from_dict(
        {"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL, "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false"}
    )
    await _publish_progress_event(
        _make_redis_mock(),
        s,
        actor="my_actor",
        job_id=_JOB_ID,
        parent_id=None,
        root_job_id=None,
        step=1,
        percent=None,
        detail=None,
        data=None,
        seq=1,
    )
    await _publish_state_change_event(
        _make_redis_mock(),
        s,
        _JOB_ID,
        "my_actor",
        {_JOB_ID: _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)},
        parent_id=None,
        root_job_id=None,
        status="succeeded",
        terminal=True,
    )

    assert binds == []


# ── root-tree fan-out: a descendant also reaches its root's channel ─────

_PARENT_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000002")
_ROOT_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000003")


def _queued_channels(client: _RecordingRedisClient) -> list[list[str]]:
    """The channels of each pipelined round trip, in execute order."""
    return [[channel for channel, _payload in pipe.queued] for pipe in client.pipelines]


async def test_descendant_progress_event_reaches_the_root_tree_channel() -> None:
    """A descendant job's progress event fans out to its own channel and its
    root's tree channel in ONE pipelined round trip, carrying both lineage
    ids: a subscriber watching the root needs one subscription, and the
    publisher pays one shared round trip rather than one per channel."""
    client = _RecordingRedisClient()
    _rc, settings, _buffers = _make_publish_args(publish_global=False)

    await _publish_progress_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        settings,
        actor="child_actor",
        job_id=_JOB_ID,
        parent_id=_PARENT_ID,
        root_job_id=_ROOT_ID,
        step=1,
        percent=None,
        detail=None,
        data=None,
        seq=1,
    )

    assert _queued_channels(client) == [
        [progress_channel(_SCHEMA_LABEL, _JOB_ID), progress_root_channel(_SCHEMA_LABEL, _ROOT_ID)]
    ]
    assert client.pipelines[0].execute_count == 1
    assert client.direct_publishes == [], (
        "a two-channel publish must share one pipelined round trip, never "
        "one awaited publish per channel"
    )
    payloads = {payload for _channel, payload in client.pipelines[0].queued}
    assert len(payloads) == 1, "both channels must carry the identical event payload"
    parsed = json.loads(next(iter(payloads)))
    assert parsed["parent_id"] == str(_PARENT_ID)
    assert parsed["root_job_id"] == str(_ROOT_ID)


async def test_descendant_event_with_global_enabled_uses_one_round_trip() -> None:
    """Tree channel plus the optional schema-wide channel still leave in one
    execute: the fan-out is bounded by the channel vocabulary, not by how
    many channels happen to apply."""
    client = _RecordingRedisClient()
    _rc, settings, _buffers = _make_publish_args(publish_global=True)

    await _publish_progress_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        settings,
        actor="child_actor",
        job_id=_JOB_ID,
        parent_id=_PARENT_ID,
        root_job_id=_ROOT_ID,
        step=None,
        percent=10.0,
        detail=None,
        data=None,
        seq=2,
    )

    assert len(client.pipelines) == 1
    assert client.pipelines[0].execute_count == 1
    assert client.pipeline_kwargs == [{"transaction": False}]
    assert set(_queued_channels(client)[0]) == {
        progress_channel(_SCHEMA_LABEL, _JOB_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_global_channel(_SCHEMA_LABEL),
    }


async def test_coalesced_descendant_publish_keeps_lineage_on_the_latched_event() -> None:
    """The event drained from the coalescing latch carries the same lineage
    and tree destination as the publish that was already in flight."""
    client = _RecordingRedisClient()
    _rc, settings, _buffers = _make_publish_args(publish_global=False)
    buffer = _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    buffer.pending_publish = _PendingPublish(
        step=2,
        percent=100.0,
        detail=None,
        data=None,
        seq=2,
    )

    await _publish_progress_event_coalesced(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        settings,
        "child_actor",
        _JOB_ID,
        buffer,
        parent_id=_PARENT_ID,
        root_job_id=_ROOT_ID,
        step=1,
        percent=50.0,
        detail=None,
        data=None,
        seq=1,
    )

    assert len(client.pipelines) == 2
    assert buffer.pending_publish is None
    assert buffer.publish_in_flight is False
    for pipe in client.pipelines:
        assert [channel for channel, _payload in pipe.queued] == [
            progress_channel(_SCHEMA_LABEL, _JOB_ID),
            progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
        ]
        for _channel, payload in pipe.queued:
            event = json.loads(payload)
            assert event["parent_id"] == str(_PARENT_ID)
            assert event["root_job_id"] == str(_ROOT_ID)
    final_event = json.loads(client.pipelines[-1].queued[0][1])
    assert final_event["seq"] == 2
    assert final_event["step"] == 2


async def test_a_root_job_never_publishes_to_its_own_tree_channel() -> None:
    """The root is not a descendant of itself: its own events stay on the
    per-job channel, so the tree channel carries exactly the descendants a
    tree subscriber is waiting for."""
    client = _RecordingRedisClient()
    _rc, settings, _buffers = _make_publish_args(publish_global=False)

    await _publish_state_change_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        settings,
        _JOB_ID,
        "root_actor",
        {},
        parent_id=None,
        root_job_id=_JOB_ID,
        status="running",
        terminal=False,
    )

    assert client.pipelines == []
    assert [channel for channel, _payload in client.direct_publishes] == [
        progress_channel(_SCHEMA_LABEL, _JOB_ID)
    ]


async def test_legacy_child_publishes_parent_id_without_a_tree_channel() -> None:
    """A child whose root cannot be proven carries its immediate parent on
    the wire and publishes only to its own channel: guessing a root from
    ``parent_id`` would publish into a tree it may not belong to."""
    client = _RecordingRedisClient()
    _rc, settings, _buffers = _make_publish_args(publish_global=False)

    await _publish_state_change_event(
        client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the pipeline surface is exercised.
        settings,
        _JOB_ID,
        "legacy_actor",
        {},
        parent_id=_PARENT_ID,
        root_job_id=None,
        status="succeeded",
        terminal=True,
    )

    assert [channel for channel, _payload in client.direct_publishes] == [
        progress_channel(_SCHEMA_LABEL, _JOB_ID)
    ]
    payload = json.loads(client.direct_publishes[0][1])
    assert payload["parent_id"] == str(_PARENT_ID)
    assert "root_job_id" not in payload


@pytest.mark.usefixtures("_fresh_publish_failure_window")
async def test_pipelined_failure_counts_every_covered_channel_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One failed three-channel execute increments the counter once per
    covered channel under the bounded label vocabulary (never a root id) and
    emits a single window-gated WARNING naming all three channels."""
    import taskq.obs._otel as otel_mod

    reader = setup_meter(monkeypatch)
    new_counter = otel_mod.get_meter().create_counter("taskq.progress.publish_failures")
    monkeypatch.setattr(otel_mod, "_progress_publish_failures", new_counter)
    otel_mod.set_otel_enabled(True)

    client = _RecordingRedisClient()
    client.execute_error = ConnectionError("redis down")
    _rc, settings, _buffers = _make_publish_args(publish_global=True)

    with structlog.testing.capture_logs() as captured:
        await _publish_progress_event(
            client,  # type: ignore[arg-type]  # Why: pipeline-shape double standing in for redis.asyncio.Redis; only the failure path is exercised.
            settings,
            actor="child_actor",
            job_id=_JOB_ID,
            parent_id=_PARENT_ID,
            root_job_id=_ROOT_ID,
            step=None,
            percent=None,
            detail=None,
            data=None,
            seq=1,
        )

    assert counter_value(reader, "taskq.progress.publish_failures") == 3
    points = counter_data_points(reader, "taskq.progress.publish_failures")
    labels = {str(point.attributes.get("channel")) for point in points if point.attributes}
    assert labels == {"per_job", "root", "global"}

    warnings = [entry for entry in captured if entry["event"] == "progress-publish-failure"]
    assert len(warnings) == 1
    assert warnings[0]["log_level"] == "warning"
    assert warnings[0]["channels"] == [
        progress_channel(_SCHEMA_LABEL, _JOB_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_global_channel(_SCHEMA_LABEL),
    ]


async def test_descendant_event_reaches_a_real_tree_subscriber() -> None:
    """Behavioural delivery pin on a real Redis protocol implementation: a
    subscriber watching the root's tree channel receives the descendant's
    event with its lineage intact."""
    fakeredis_mod = pytest.importorskip("fakeredis")
    fakeredis_aio = pytest.importorskip("fakeredis.aioredis")
    server = fakeredis_mod.FakeServer()
    publisher = fakeredis_aio.FakeRedis(server=server)
    subscriber = fakeredis_aio.FakeRedis(server=server)
    tree_channel = progress_root_channel(_SCHEMA_LABEL, _ROOT_ID)

    pubsub = subscriber.pubsub()
    await pubsub.subscribe(tree_channel)

    try:
        _rc, settings, _buffers = _make_publish_args(publish_global=False)
        await _publish_progress_event(
            publisher,  # type: ignore[arg-type]  # Why: fakeredis satisfies the redis.asyncio.Redis runtime surface; the publish/pipeline seam is what is under test.
            settings,
            actor="child_actor",
            job_id=_JOB_ID,
            parent_id=_PARENT_ID,
            root_job_id=_ROOT_ID,
            step=3,
            percent=None,
            detail=None,
            data=None,
            seq=4,
        )

        received: list[bytes] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2.0
        while not received and loop.time() < deadline:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.05)
            if message is not None and message.get("type") == "message":
                received.append(message["data"])
    finally:
        await pubsub.aclose()
        await publisher.aclose()
        await subscriber.aclose()

    assert received, f"no event arrived on the root-tree channel {tree_channel!r}"
    parsed = json.loads(received[0])
    assert parsed["job_id"] == str(_JOB_ID)
    assert parsed["root_job_id"] == str(_ROOT_ID)
    assert parsed["step"] == 3


# ── worker wiring: the real consumer threads the row's lineage ──────────


class _ConsumerHarness:
    """One claimed job driven through ``consume_one_job`` with Redis wired."""

    def __init__(
        self,
        *,
        parent_id: UUID | None,
        root_job_id: UUID | None,
    ) -> None:
        from taskq.constants import ROOT_JOB_ID_METADATA_KEY
        from taskq.testing.jobs import make_job_row
        from tests._dispatch_admission import FakeWorkerDeps

        metadata = {ROOT_JOB_ID_METADATA_KEY: str(root_job_id)} if root_job_id is not None else {}
        self.job = replace(make_job_row(payload={}), parent_id=parent_id, metadata=metadata)
        self.redis_client = _RecordingRedisClient()
        self.deps = FakeWorkerDeps(
            settings_overrides={
                "TASKQ_SCHEMA_NAME": _SCHEMA_LABEL,
                "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false",
            }
        )
        self.deps.redis_client = self.redis_client

    async def run(
        self,
        actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
        *,
        actor_config: ActorConfigLike | None = None,
        transaction_conn: ConnLike | None = None,
    ) -> str:
        from taskq.testing.actor import FakeBackend, as_backend, default_actor_config
        from taskq.testing.clock import FakeClock
        from taskq.worker._consumer import consume_one_job

        outcome = await consume_one_job(
            as_backend(FakeBackend()),
            self.job,
            self.job.locked_by_worker or new_uuid(),
            deps=self.deps,  # type: ignore[arg-type]  # Why: FakeWorkerDeps carries the WorkerDeps fields the consumer reads.
            run_actor=actor,
            actor_config=actor_config if actor_config is not None else default_actor_config(),
            payload_type=PassthroughPayload,
            clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
            transaction_conn=transaction_conn,
            active_jobs=self.deps.active_jobs,
        )
        if self.deps.pending_publish_tasks:
            await asyncio.gather(*self.deps.pending_publish_tasks)
        return outcome

    def published(self) -> list[tuple[str, dict[str, object]]]:
        pairs = list(self.redis_client.direct_publishes)
        for pipe in self.redis_client.pipelines:
            pairs.extend(pipe.queued)
        return [(channel, json.loads(payload)) for channel, payload in pairs]


async def test_consumer_threads_descendant_lineage_through_running_progress_and_success() -> None:
    """The real consumer path is wired at both ends: a descendant's running
    transition, its actor's ``ctx.progress()`` calls, and its terminal
    transition all carry ``parent_id`` / ``root_job_id`` and reach the root
    tree channel."""
    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1, percent=50.0)
        return {"ok": True}

    outcome = await harness.run(actor)

    assert outcome == "succeeded"
    published = harness.published()
    kinds = {(event["kind"], event["status"]) for _channel, event in published}
    assert ("state_change", "running") in kinds
    assert ("progress", "running") in kinds
    assert ("state_change", "succeeded") in kinds
    for channel, event in published:
        assert event["parent_id"] == str(_PARENT_ID), channel
        assert event["root_job_id"] == str(_ROOT_ID), channel
    assert {channel for channel, _event in published} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }, "every event must reach both the job's own channel and its root's tree channel"


async def test_consumer_threads_lineage_through_a_retry_release() -> None:
    """The retry/requeue publish site carries the lineage too: a snoozed
    descendant's state-change event reaches the tree channel."""
    from taskq.exceptions import Snooze

    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> dict[str, object]:
        raise Snooze(timedelta(seconds=5))

    await harness.run(actor)

    released = [
        (channel, event)
        for channel, event in harness.published()
        if event["kind"] == "state_change" and event["status"] != "running"
    ]
    assert released, "the retry release published no state change"
    assert {event["status"] for _channel, event in released} == {"scheduled"}, (
        "the requeue event must carry the status the release wrote"
    )
    assert {channel for channel, _event in released} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }
    for _channel, event in released:
        assert event["parent_id"] == str(_PARENT_ID)
        assert event["root_job_id"] == str(_ROOT_ID)


async def test_consumer_threads_lineage_through_a_terminal_failure() -> None:
    """The exception-handler publish arm carries the descendant's lineage."""
    from taskq.retry import RetryPolicy
    from taskq.testing.actor import default_actor_config

    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)
    harness.job = replace(harness.job, max_attempts=1)

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> None:
        raise RuntimeError("terminal failure")

    outcome = await harness.run(
        actor,
        actor_config=replace(
            default_actor_config(),
            retry=RetryPolicy(kind="transient", max_attempts=1, jitter=0.0),
        ),
    )

    assert outcome == "failed"
    failed = [
        (channel, event)
        for channel, event in harness.published()
        if event["kind"] == "state_change" and event["status"] == "failed"
    ]
    assert {channel for channel, _event in failed} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }
    assert len(failed) == 2
    for _channel, event in failed:
        assert event["parent_id"] == str(_PARENT_ID)
        assert event["root_job_id"] == str(_ROOT_ID)
        assert event["terminal"] is True


async def test_failure_publish_uses_lineage_captured_before_actor_mutation() -> None:
    """Actor writes to the claimed row's mutable metadata must not redirect
    the failure event away from the tree named by the running transition."""
    from taskq.constants import ROOT_JOB_ID_METADATA_KEY
    from taskq.retry import RetryPolicy
    from taskq.testing.actor import default_actor_config

    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)
    harness.job = replace(harness.job, max_attempts=1)
    other_root = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000004")

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> None:
        running.metadata[ROOT_JOB_ID_METADATA_KEY] = str(other_root)
        raise RuntimeError("terminal failure")

    outcome = await harness.run(
        actor,
        actor_config=replace(
            default_actor_config(),
            retry=RetryPolicy(kind="transient", max_attempts=1, jitter=0.0),
        ),
    )

    assert outcome == "failed"
    failed = [
        (channel, event)
        for channel, event in harness.published()
        if event["kind"] == "state_change" and event["status"] == "failed"
    ]
    assert len(failed) == 2
    assert {channel for channel, _event in failed} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }
    for _channel, event in failed:
        assert event["parent_id"] == str(_PARENT_ID)
        assert event["root_job_id"] == str(_ROOT_ID)


async def test_consumer_threads_lineage_through_a_pre_dispatch_release() -> None:
    """A shutdown release before actor registration still reaches the
    descendant's tree, even though no running event or actor body exists."""
    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)
    harness.deps.shutdown_started_at = asyncio.get_running_loop().time()
    actor_called = False

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> None:
        nonlocal actor_called
        actor_called = True

    outcome = await harness.run(actor)

    assert outcome == "scheduled"
    assert actor_called is False
    released = [
        (channel, event)
        for channel, event in harness.published()
        if event["kind"] == "state_change" and event["status"] == "scheduled"
    ]
    assert {channel for channel, _event in released} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }
    assert len(released) == 2
    for _channel, event in released:
        assert event["parent_id"] == str(_PARENT_ID)
        assert event["root_job_id"] == str(_ROOT_ID)
        assert event["terminal"] is False


@pytest.mark.parametrize("shutdown", [False, True], ids=["cancelled", "interrupted"])
async def test_consumer_threads_lineage_through_cancellation_and_interruption(
    shutdown: bool,
) -> None:
    """Both cancellation arms publish with the attempt's lineage: an
    operator's terminal cancel and a shutdown's non-terminal interruption."""
    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> None:
        if shutdown:
            from taskq.context import CancelOrigin

            entry = harness.deps.active_jobs.get(running.id)
            assert entry is not None
            entry.cancel_origin = CancelOrigin.SHUTDOWN
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await harness.run(actor)

    expected_status = "pending" if shutdown else "cancelled"
    transitioned = [
        (channel, event)
        for channel, event in harness.published()
        if event["kind"] == "state_change" and event["status"] == expected_status
    ]
    assert {channel for channel, _event in transitioned} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }
    assert len(transitioned) == 2
    for _channel, event in transitioned:
        assert event["parent_id"] == str(_PARENT_ID)
        assert event["root_job_id"] == str(_ROOT_ID)
        assert event["terminal"] is not shutdown


@pytest.mark.parametrize("transactional", [False, True], ids=["autonomous", "transactional"])
async def test_success_publish_uses_lineage_captured_before_the_success_hook(
    transactional: bool,
) -> None:
    """A success hook receives the mutable row's metadata, but its writes
    must not move the terminal event to another tree after the attempt's
    running and progress events already used the claimed row's lineage."""
    from taskq.constants import ROOT_JOB_ID_METADATA_KEY
    from taskq.testing.actor import default_actor_config
    from tests.test_consumer_coverage import _FakeConnection

    harness = _ConsumerHarness(parent_id=_PARENT_ID, root_job_id=_ROOT_ID)
    other_root = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000004")

    def change_row_metadata(completed_job: JobRow, result: object) -> None:
        completed_job.metadata[ROOT_JOB_ID_METADATA_KEY] = str(other_root)

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    outcome = await harness.run(
        actor,
        actor_config=replace(default_actor_config(), on_success=change_row_metadata),
        transaction_conn=_FakeConnection() if transactional else None,
    )

    assert outcome == "succeeded"
    terminal = [
        (channel, event)
        for channel, event in harness.published()
        if event["kind"] == "state_change" and event["status"] == "succeeded"
    ]
    assert {channel for channel, _event in terminal} == {
        progress_channel(_SCHEMA_LABEL, harness.job.id),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    }
    assert len(terminal) == 2
    for _channel, event in terminal:
        assert event["parent_id"] == str(_PARENT_ID)
        assert event["root_job_id"] == str(_ROOT_ID)


async def test_consumer_publishes_nothing_extra_for_a_standalone_job() -> None:
    """A standalone job's events stay on its own channel and omit the
    lineage keys: the tree feature adds no publish and no byte to the
    standalone wire format."""
    harness = _ConsumerHarness(parent_id=None, root_job_id=None)

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1)
        return {"ok": True}

    outcome = await harness.run(actor)

    assert outcome == "succeeded"
    published = harness.published()
    assert published
    for channel, event in published:
        assert channel == progress_channel(_SCHEMA_LABEL, harness.job.id)
        assert "parent_id" not in event
        assert "root_job_id" not in event
    assert harness.redis_client.pipelines == [], (
        "a standalone job has one channel, so its event leaves as a single "
        "direct publish - no pipeline, no extra command"
    )
