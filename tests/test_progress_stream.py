"""Unit tests for JobHandle.progress_stream() and TaskQ.progress_stream().

Covers:
- InMemoryBackend raises NotImplementedError
- PG fallback path: yields progress and state_change events, stops on terminal
- Redis pub/sub path: yields events from channel, skips subscribe confirmations,
  discards malformed messages, stops on terminal
- Redis path snapshot replay: a live row's current state is the first event
- redis_event_stream's on_timeout failure budget: infra errors are retried
  inside a 30 s budget, non-infra errors propagate untouched
- the same failure budget on the decode_message leg (one shared run:
  either leg's infra failures spend it, either leg's success resets it)
- JobsClient lifecycle: _open_redis, close, the handle resolving its
  stream's Redis client through the client's live handle
- root-tree streaming (``include_children=True``): dual-channel subscribe before
  the first row read, descendant events at depth, authoritative Postgres
  termination, cross-root drop, per-job ``(seq, status)`` dedup, the fail-closed
  4096-job bound, and deterministic pubsub release on every exit
- the ``TaskQ.progress_stream`` entry point delegating to the same transport
"""

import asyncio
import contextlib
import dataclasses
import functools
import json
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import cast
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from pydantic import TypeAdapter

from taskq.backend._protocol import Backend, JobId, JobRow, JobStatus
from taskq.client._handle import JobHandle
from taskq.constants import progress_channel, progress_root_channel
from taskq.exceptions import ClientNotOpenError, ProgressTreeTooLargeError, StreamUnavailable
from taskq.progress._events import ProgressEvent
from taskq.progress._tree import (
    MAX_DRAINED_TREE_FRAMES,
    MAX_TRACKED_TREE_JOBS,
    RootTreeTracker,
    TreeEnvelopeVerdict,
)
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row

_RA = TypeAdapter(type(None))

_SCHEMA_LABEL = "taskq_test"
_JOB_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000001")
_ACTOR = "test_actor"

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _row(
    *,
    status: JobStatus = "running",
    progress_seq: int = 0,
    job_id: UUID = _JOB_ID,
) -> JobRow:
    row = make_job_row(
        status=status,
        progress_seq=progress_seq,
        actor=_ACTOR,
    )
    return dataclasses.replace(row, id=cast(JobId, job_id))


def _handle_from_backend(
    backend: Backend,
    *,
    row: JobRow | None = None,
    settings: TaskQSettings | None = None,
) -> JobHandle[None]:
    return JobHandle(
        backend=backend,
        row=row or _row(),
        result_adapter=_RA,
        was_existing=False,
        _settings=settings,
    )


def _handle_with_client(
    backend: Backend,
    *,
    row: JobRow | None = None,
    redis_client: object | None = None,
    settings: TaskQSettings | None = None,
) -> JobHandle[None]:
    from taskq.client._jobs import JobsClient

    client = JobsClient(backend, settings=settings)
    if redis_client is not None:
        client._adopt_redis_client(redis_client)  # pyright: ignore[reportPrivateUsage]  # Why: test-only injection of a mock Redis client via the owner seam.
    # Mirrors JobsClient's handle construction: no frozen Redis field, the
    # handle resolves the live client through the JobsClient it holds.
    return JobHandle(
        client=client,
        row=row or _row(),
        result_adapter=_RA,
        was_existing=False,
        _settings=settings,
    )


def _stub_backend(
    *,
    rows: list[JobRow],
) -> Backend:
    """Build a stub Backend where ``get`` returns successive rows.

    Each call to ``get`` pops from the front of *rows*. All other
    methods raise ``NotImplementedError`` - only ``get`` is needed
    for the PG fallback path.
    """
    remaining = list(rows)
    backend = AsyncMock(spec=Backend)

    async def _get(job_id: JobId) -> JobRow | None:
        if remaining:
            return remaining.pop(0)
        return None

    backend.get = _get
    return backend


# ── InMemoryBackend raises NotImplementedError ────────────────────────────


async def test_progress_stream_in_memory_raises() -> None:
    backend = InMemoryBackend(clock=FakeClock(_START))
    handle = _handle_from_backend(backend)

    with pytest.raises(NotImplementedError, match="progress_stream requires Redis"):
        async for _ in handle.progress_stream():
            pass


# ── PG fallback path ────────────────────────────────────────────────────


async def test_pg_fallback_yields_state_change_on_status_change() -> None:
    row_running = _row(status="running", progress_seq=0, job_id=_JOB_ID)
    row_succeeded = _row(status="succeeded", progress_seq=0, job_id=_JOB_ID)
    backend = _stub_backend(rows=[row_running, row_succeeded])
    handle = _handle_from_backend(backend, row=_row(status="pending", job_id=_JOB_ID))

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert [(event.status, event.seq, event.kind, event.terminal) for event in events] == [
        ("running", 0, "state_change", False),
        ("succeeded", 0, "state_change", True),
    ]


async def test_pg_fallback_yields_progress_on_seq_change() -> None:
    row_running_0 = _row(status="running", progress_seq=0, job_id=_JOB_ID)
    row_running_1 = _row(status="running", progress_seq=1, job_id=_JOB_ID)
    row_succeeded = _row(status="succeeded", progress_seq=2, job_id=_JOB_ID)
    backend = _stub_backend(rows=[row_running_0, row_running_1, row_succeeded])
    handle = _handle_from_backend(backend, row=_row(status="running", job_id=_JOB_ID))

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    # The snapshot already names (seq 0, running), so the opening fetch must
    # not replay it; the live tail starts at the next change.
    assert [(event.seq, event.kind, event.terminal) for event in events] == [
        (1, "progress", False),
        (2, "state_change", True),
    ]


async def test_pg_fallback_stops_on_terminal() -> None:
    row_succeeded = _row(status="succeeded", progress_seq=0, job_id=_JOB_ID)
    backend = _stub_backend(rows=[row_succeeded])
    handle = _handle_from_backend(backend, row=_row(status="succeeded", job_id=_JOB_ID))

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 1
    assert events[0].terminal is True
    assert events[0].status == "succeeded"
    assert events[0].kind == "state_change"


async def test_pg_fallback_keeps_a_snapshot_equal_nonzero_row_out_of_the_opening_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The opening replay rule applies to the Postgres fallback too: when the
    handle's snapshot already matches the live row's nonzero sequence and
    status, the opening read yields nothing and the live tail starts at the
    current row instead of emitting a duplicate opening event."""
    import taskq.client._transport as transport_mod

    monkeypatch.setattr(transport_mod, "PROGRESS_STREAM_PG_POLL_INTERVAL_SECS", 0.001)
    snapshot = _row(status="running", progress_seq=3, job_id=_JOB_ID)
    backend = _stub_backend(
        rows=[
            _row(status="running", progress_seq=3, job_id=_JOB_ID),
            _row(status="running", progress_seq=4, job_id=_JOB_ID),
            _row(status="succeeded", progress_seq=5, job_id=_JOB_ID),
        ]
    )
    handle = _handle_from_backend(backend, row=snapshot)

    async with asyncio.timeout(5):
        events = [event async for event in handle.progress_stream()]

    assert [(event.seq, event.kind, event.terminal) for event in events] == [
        (4, "progress", False),
        (5, "state_change", True),
    ]


async def test_pg_fallback_retries_a_transient_opening_read_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first row fetch shares the poll transport's failure budget.

    A transient opening outage must not escape before the retry loop, and the
    successful retry must still suppress a snapshot-equal opening duplicate.
    """
    import taskq.client._transport as transport_mod

    monkeypatch.setattr(transport_mod, "PROGRESS_STREAM_PG_POLL_INTERVAL_SECS", 0.001)
    monkeypatch.setattr(transport_mod, "POLL_INTERVAL_FLOOR_SECS", 0.001)
    snapshot = _row(status="running", progress_seq=3, job_id=_JOB_ID)
    backend = AsyncMock(spec=Backend)
    reads = 0

    async def _get(job_id: JobId) -> JobRow | None:
        nonlocal reads
        reads += 1
        if reads == 1:
            raise ConnectionError("transient opening outage")
        if reads == 2:
            return snapshot
        return _row(status="succeeded", progress_seq=4, job_id=_JOB_ID)

    backend.get = _get
    handle = _handle_from_backend(backend, row=snapshot)

    async with asyncio.timeout(5):
        events = [event async for event in handle.progress_stream()]

    assert reads == 3
    assert [(event.seq, event.status, event.terminal) for event in events] == [
        (4, "succeeded", True)
    ]


async def test_pg_fallback_returns_when_job_disappears() -> None:
    """A row that vanishes mid-stream ends the stream without a terminal
    event - and says so: the operator sees which job went missing rather
    than a stream that quietly stopped."""
    backend = _stub_backend(rows=[])
    handle = _handle_from_backend(backend, row=_row(status="running", job_id=_JOB_ID))

    events: list[ProgressEvent] = []
    with structlog.testing.capture_logs() as logs:
        async for event in handle.progress_stream():
            events.append(event)

    assert len(events) == 0
    entry = next(log for log in logs if log["event"] == "progress-stream-job-missing")
    assert entry["job_id"] == str(_JOB_ID)
    assert entry["log_level"] == "warning"


# ── Redis pub/sub path ──────────────────────────────────────────────────


def _make_pubsub_mock(messages: Sequence[dict[str, object] | None]) -> AsyncMock:
    pubsub = AsyncMock()
    _remaining = list(messages)

    async def _get_message(
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109
    ) -> dict[str, object] | None:
        if _remaining:
            return _remaining.pop(0)
        return None

    pubsub.get_message = _get_message
    pubsub.listen = AsyncMock()
    pubsub.subscribe = AsyncMock()
    pubsub.unsubscribe = AsyncMock()
    pubsub.__aenter__ = AsyncMock(return_value=pubsub)
    pubsub.__aexit__ = AsyncMock(return_value=False)
    return pubsub


def _progress_event_bytes(
    *,
    seq: int = 1,
    kind: str = "progress",
    status: str = "running",
    terminal: bool = False,
    step: int | None = None,
    percent: float | None = None,
    detail: str | None = None,
    job_id: UUID = _JOB_ID,
    root_job_id: UUID | None = None,
) -> bytes:
    event = ProgressEvent(
        kind=kind,  # type: ignore[arg-type] # Why: test-only construction with known-valid values
        job_id=job_id,
        root_job_id=root_job_id,
        actor=_ACTOR,
        ts=datetime.now(UTC),
        seq=seq,
        status=status,
        step=step,
        percent=percent,
        detail=detail,
        terminal=terminal,
    )
    return event.model_dump_json(exclude_none=True).encode("utf-8")


async def test_redis_yields_progress_events() -> None:
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(seq=2, kind="progress", status="running", step=1),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=3, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 3
    assert events[0].seq == 1
    assert events[0].kind == "progress"
    assert events[1].seq == 2
    assert events[1].step == 1
    assert events[2].kind == "state_change"
    assert events[2].terminal is True


async def test_redis_skips_subscribe_confirmation() -> None:
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 2


async def test_redis_discards_malformed_messages() -> None:
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {"type": "message", "data": b"not valid json"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    with structlog.testing.capture_logs() as logs:
        async for event in handle.progress_stream():
            events.append(event)

    assert len(events) == 2
    # Discarded, never silently: a publisher emitting garbage on the job's
    # channel is a defect an operator has to be able to see.
    entry = next(log for log in logs if log["event"] == "stream-event-deserialise-error")
    assert entry["job_id"] == str(_JOB_ID)
    assert entry["log_level"] == "warning"
    # The failing locations and their count are enough to trace a bad
    # publisher; the payload itself (pydantic's input_value) never
    # reaches the log, as it is the user's own progress data.
    assert entry["error_type"] == "ValidationError"
    assert entry["error_count"] >= 1
    assert isinstance(entry["locations"], list) and entry["locations"]
    assert "error" not in entry
    assert "input_value" not in repr(entry)


async def test_redis_deduplicates_by_seq() -> None:
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 2
    assert events[0].seq == 1
    assert events[1].seq == 2


async def test_redis_state_change_not_deduplicated_by_seq() -> None:
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="state_change", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 3
    assert events[0].kind == "progress"
    assert events[1].kind == "state_change"
    assert events[2].kind == "state_change"


async def test_redis_older_state_change_does_not_rewind_cursor() -> None:
    """An older ``state_change`` is delivered without lowering the dedup cursor."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {"type": "message", "data": _progress_event_bytes(seq=2)},
        {"type": "message", "data": _progress_event_bytes(seq=1, kind="state_change")},
        {"type": "message", "data": _progress_event_bytes(seq=2)},
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=9, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert [e.seq for e in events] == [2, 1, 9]
    assert events[1].kind == "state_change"
    assert events[-1].terminal is True


async def test_redis_behind_cursor_refetch_does_not_rewind_cursor() -> None:
    """A non-terminal safety-net refetch behind the cursor is suppressed without rewinding."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[_row(progress_seq=7), _row(progress_seq=5)])
    row = _row(status="running", progress_seq=6, job_id=_JOB_ID)

    messages: list[dict[str, object] | None] = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {"type": "message", "data": _progress_event_bytes(seq=7)},
        None,
        {"type": "message", "data": _progress_event_bytes(seq=6)},
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=9, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert [e.seq for e in events] == [7, 9]
    assert events[-1].terminal is True


# ── Redis path: the snapshot replay at subscribe ────────────────────────


async def test_redis_replays_running_row_snapshot_before_the_live_tail() -> None:
    """A re-attach to a LIVE job gets the row's current snapshot as the
    first event, then the live tail: a fresh consumer (a transport cut is
    routine) must not starve until the actor's next publish — minutes on
    a slow actor. The parity contract is ``TaskQ.stream``'s: the first
    event is the row as it stands when the stream is opened."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    # The snapshot read: running with three published ticks while the
    # consumer was away. The handle's row is what the consumer last
    # knew: running, nothing published yet.
    snapshot = _row(status="running", progress_seq=3, job_id=_JOB_ID)
    backend = _stub_backend(rows=[snapshot])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=4, kind="progress", status="running", step=1),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=5, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 3
    # The first event is the row's current snapshot, a plain progress
    # event, terminal False — then the live tail flows.
    assert (events[0].kind, events[0].seq, events[0].terminal) == ("progress", 3, False)
    assert events[0].status == "running"
    assert events[1].seq == 4
    assert events[1].step == 1
    assert events[2].kind == "state_change"
    assert events[2].terminal is True


async def test_redis_replays_snapshot_when_only_the_status_moved() -> None:
    """A job that moved pending → running while the consumer was away,
    before its first progress tick (``progress_seq == 0``), still
    replays: the status moved past the row the handle holds. The replay
    is labeled state_change — the status moved — matching the PG
    fallback's first event for the same transition."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    snapshot = _row(status="running", progress_seq=0, job_id=_JOB_ID)
    backend = _stub_backend(rows=[snapshot])
    row = _row(status="pending", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 3
    assert (events[0].kind, events[0].seq, events[0].status) == ("state_change", 0, "running")
    assert events[0].terminal is False
    assert events[2].terminal is True


async def test_redis_terminal_row_still_yields_and_returns() -> None:
    """An already-terminal job yields exactly its terminal event and
    returns — today's behavior, unchanged by the snapshot replay (the
    subscription is never opened)."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[_row(status="succeeded", progress_seq=3, job_id=_JOB_ID)])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    pubsub = _make_pubsub_mock([])  # never reached: the terminal return precedes the subscribe
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert len(events) == 1
    assert events[0].terminal is True
    assert events[0].status == "succeeded"
    assert events[0].kind == "state_change"


async def test_redis_no_duplicate_opening_event_when_snapshot_matches_nonzero_seq_and_status() -> (
    None
):
    """The opening replay rule's nonzero case: a handle whose snapshot already
    matches the current row's nonzero sequence and status receives no duplicate
    opening event, and the live tail starts at that current sequence."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    snapshot = _row(status="running", progress_seq=3, job_id=_JOB_ID)
    backend = _stub_backend(rows=[snapshot])
    row = _row(status="running", progress_seq=3, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=3, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(seq=4, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=5, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert [event.seq for event in events] == [4, 5]


async def test_redis_no_phantom_snapshot_for_a_contentless_row() -> None:
    """A non-terminal row with nothing to replay — ``progress_seq == 0``
    and no status change from the row the handle holds — yields nothing
    extra: the first event is the live tail, never a phantom duplicate
    of state the consumer already holds."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    snapshot = _row(status="running", progress_seq=0, job_id=_JOB_ID)
    backend = _stub_backend(rows=[snapshot])
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)

    messages = [
        {"type": "subscribe", "data": None, "channel": f"taskq:{_SCHEMA_LABEL}:progress:{_JOB_ID}"},
        {
            "type": "message",
            "data": _progress_event_bytes(seq=1, kind="progress", status="running"),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2, kind="state_change", status="succeeded", terminal=True
            ),
        },
    ]
    pubsub = _make_pubsub_mock(messages)

    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    handle = _handle_with_client(backend, row=row, redis_client=redis_client, settings=settings)

    events: list[ProgressEvent] = []
    async for event in handle.progress_stream():
        events.append(event)

    assert [event.seq for event in events] == [1, 2]


# ── JobsClient lifecycle ────────────────────────────────────────────────


async def test_jobs_client_close_no_redis() -> None:
    from taskq.client._jobs import JobsClient

    backend = InMemoryBackend(clock=FakeClock(_START))
    client = JobsClient(backend)
    await client.close()


async def test_jobs_client_open_redis_none_when_no_url() -> None:
    from taskq.client._jobs import JobsClient

    backend = InMemoryBackend(clock=FakeClock(_START))
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    client = JobsClient(backend, settings=settings)
    await client._open_redis(settings)

    assert client._redis_client is None
    await client.close()


async def test_enqueue_shaped_handle_stream_follows_its_clients_redis_rotation() -> None:
    """A JobsClient-built handle's stream follows the client's live Redis handle.

    The handle carries no construction-time Redis snapshot: after the first
    generation delivers an event, installing a replacement moves the existing
    stream onto that generation's terminal event.
    """
    from taskq.client._jobs import JobsClient

    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    backend = _stub_backend(rows=[_row(status="running", progress_seq=0)])
    client = JobsClient(backend, settings=settings)
    first_client = MagicMock(spec=["pubsub"])
    replacement_client = MagicMock(spec=["pubsub"])
    first_pubsub = _make_pubsub_mock([{"type": "message", "data": _progress_event_bytes(seq=1)}])
    replacement_pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2, kind="state_change", status="succeeded", terminal=True
                ),
            }
        ]
    )
    first_client.pubsub.return_value = first_pubsub
    replacement_client.pubsub.return_value = replacement_pubsub
    client._redis_client = first_client  # type: ignore[assignment] # Why: test-only injection of the opening generation
    handle = JobHandle(
        client=client,
        row=_row(status="running", progress_seq=0),
        result_adapter=_RA,
        was_existing=False,
        _settings=settings,
    )
    read_first = first_pubsub.get_message

    async def _rotate_after_first_message(**kwargs: object) -> object:
        message = await read_first(**kwargs)
        if message is not None:
            client._redis_client = replacement_client  # pyright: ignore[reportPrivateUsage]  # Why: the same field _adopt_redis_client writes on rotation.
        return message

    first_pubsub.get_message = _rotate_after_first_message
    try:
        events = [event async for event in handle.progress_stream()]

        assert [event.seq for event in events] == [1, 2]
        assert events[-1].terminal is True
        assert first_pubsub.unsubscribe.await_count == 0  # type: ignore[union-attr] # Why: a retired pubsub is closed without re-dialing UNSUBSCRIBE.
        first_pubsub.aclose.assert_awaited_once()
        replacement_pubsub.subscribe.assert_awaited_once()
        replacement_pubsub.unsubscribe.assert_awaited_once()
        replacement_pubsub.aclose.assert_awaited_once()
    finally:
        await client.close()


# ── Bounded pubsub close in redis_event_stream ───────────────────────


class _HungPubSub:
    """Fake redis PubSub whose aclose() hangs on a gate (dead broker).

    get_message always returns None (poll timeout), so the stream only
    terminates via the caller's terminal ``on_timeout`` event - after which
    the finally's pubsub close is what wedges unguarded.
    """

    def __init__(self) -> None:
        self.aclose_calls = 0
        self.unsubscribed = False
        self._aclose_wait = asyncio.Event()  # never set - aclose() hangs forever

    async def subscribe(self, channel: str) -> None:
        pass

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message signature.
    ) -> None:
        return None

    async def unsubscribe(self, channel: str) -> None:
        self.unsubscribed = True

    async def aclose(self) -> None:
        self.aclose_calls += 1
        await self._aclose_wait.wait()


async def test_transport_bounds_hung_pubsub_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """redis_event_stream's finally: a hung pubsub aclose() (dead broker) is
    bounded - the stream logs ``redis-teardown-close-timeout``
    (label=client-transport) and completes instead of wedging the stream
    finalizer. Docker-free fake pubsub driven through the REAL
    redis_event_stream."""
    import taskq.client._transport as transport_mod
    from taskq.client._transport import redis_event_stream

    # Why raising=False: unguarded the module has no CLOSE_TIMEOUT_SECS seam,
    # so the red state must demonstrate the finalizer wedge (outer timeout),
    # not an AttributeError from the shrink.
    monkeypatch.setattr(transport_mod, "CLOSE_TIMEOUT_SECS", 0.05, raising=False)
    pubsub = _HungPubSub()
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    terminal_event = ProgressEvent(
        kind="state_change",
        job_id=_JOB_ID,
        actor=_ACTOR,
        ts=datetime.now(UTC),
        seq=1,
        status="succeeded",
        terminal=True,
    )

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        return terminal_event

    # Why the outer timeout: unguarded, the finally awaited pubsub.aclose()
    # unbounded, so the red state wedges here instead of failing fast.
    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            async for _ in redis_event_stream(
                lambda: redis_client,
                "chan",
                0.01,
                _decode,
                _on_timeout,
                job_id=cast(JobId, _JOB_ID),
            ):
                pass

    assert pubsub.unsubscribed is True  # suppress kept on unsubscribe
    assert pubsub.aclose_calls == 1
    timeout_events = [e for e in captured if e.get("event") == "redis-teardown-close-timeout"]
    assert len(timeout_events) == 1, f"expected 1 redis timeout event, got {captured!r}"
    assert timeout_events[0].get("label") == "client-transport", (
        f"expected label=client-transport on the timeout event, got {timeout_events[0]!r}"
    )


class _WedgedPubSub:
    """A broker double that stops answering on one selected operation."""

    def __init__(self, wedged_operation: str) -> None:
        self.wedged_operation = wedged_operation
        self.aclose_calls = 0

    async def subscribe(self, *channels: str) -> None:
        if self.wedged_operation == "subscribe":
            await asyncio.Event().wait()

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py's signature.
    ) -> None:
        if self.wedged_operation == "read":
            await asyncio.Event().wait()
        return None

    async def unsubscribe(self, *channels: str) -> None:
        if self.wedged_operation == "unsubscribe":
            await asyncio.Event().wait()

    async def aclose(self) -> None:
        self.aclose_calls += 1


@pytest.mark.parametrize(
    "wedged_operation", ["subscribe", "read", "unsubscribe"], ids=lambda operation: operation
)
async def test_transport_bounds_a_wedged_pubsub_operation(
    monkeypatch: pytest.MonkeyPatch, wedged_operation: str
) -> None:
    """Subscribe, read, and unsubscribe all fail or finish within their bound.

    redis-py can re-enter connection establishment inside each operation. A
    broker that accepts no further replies must not pin a stream before
    admission, during a read, or inside its final cleanup.
    """
    import taskq.client._transport as transport_mod
    from taskq.client._transport import redis_event_stream

    monkeypatch.setattr(transport_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    pubsub = _WedgedPubSub(wedged_operation)
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        return _terminal_event()

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(0.5):
            if wedged_operation in ("subscribe", "read"):
                with pytest.raises(TimeoutError):
                    async for _ in redis_event_stream(
                        lambda: redis_client,
                        "chan",
                        0.01,
                        _decode,
                        _on_timeout,
                        job_id=cast(JobId, _JOB_ID),
                    ):
                        pass
            else:
                async for _ in redis_event_stream(
                    lambda: redis_client,
                    "chan",
                    0.01,
                    _decode,
                    _on_timeout,
                    job_id=cast(JobId, _JOB_ID),
                ):
                    pass

    assert pubsub.aclose_calls == 1
    timeout = next(
        (entry for entry in captured if entry.get("event") == "stream-pubsub-timeout"),
        None,
    )
    assert timeout is not None, captured
    assert timeout["operation"] == wedged_operation
    assert timeout["log_level"] == "warning"


async def test_transport_surfaces_its_errors_without_the_redis_driver_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The broker loop's own error reaches the caller with no driver present.

    The transport's rotation classifier lazily imports redis-py; these
    mock-based transport tests must keep serving a local checkout without
    the ``[redis]`` extra, and an absent driver must answer "not a redis
    error" - never replace the error being classified (here the read
    bound's ``TimeoutError``) with the import's own failure.
    """
    import sys

    import taskq.client._transport as transport_mod
    from taskq.client._transport import redis_event_stream

    # Simulate the redis-less checkout the way the classifier sees it: its
    # lazy import resolves fresh, so drop the cached driver and pin the
    # parent to the import system's "do not resolve" sentinel. monkeypatch
    # restores both when the test ends.
    monkeypatch.delitem(sys.modules, "redis.exceptions", raising=False)
    monkeypatch.setitem(sys.modules, "redis", None)
    monkeypatch.setattr(transport_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    pubsub = _WedgedPubSub("read")
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        return _terminal_event()

    async with asyncio.timeout(1):
        with pytest.raises(TimeoutError):
            async for _ in redis_event_stream(
                lambda: redis_client,
                "chan",
                0.01,
                _decode,
                _on_timeout,
                job_id=cast(JobId, _JOB_ID),
            ):
                pass

    assert pubsub.aclose_calls == 1


# ── Rotation following in redis_event_stream ────────────────────────────


class _RetiringPubSub:
    """A pubsub double whose broker dies on cue with the real driver error.

    Delivers the queued messages, then raises redis-py's ``ConnectionError``
    on every later read - the shape of a credential rotation draining the
    client whose pool this pubsub's connection came from. *on_retired* runs
    just before the raise, so the test can install the replacement
    generation the way a published rotation does.
    """

    def __init__(
        self,
        messages: Sequence[dict[str, object] | None],
        error: Exception,
        on_retired: Callable[[], None],
    ) -> None:
        self._remaining = list(messages)
        self._error = error
        self._on_retired = on_retired
        self.unsubscribed = False
        self.aclose_calls = 0

    async def subscribe(self, *channels: str) -> None:
        pass

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message signature.
    ) -> object:
        if self._remaining:
            return self._remaining.pop(0)
        self._on_retired()
        raise self._error

    async def unsubscribe(self, *channels: str) -> None:
        self.unsubscribed = True

    async def aclose(self) -> None:
        self.aclose_calls += 1


@pytest.mark.parametrize(
    "rotation_timing",
    ["mid_read_error", "between_reads"],
    ids=lambda timing: timing,
)
async def test_transport_resubscribes_when_a_rotation_retires_the_client(
    rotation_timing: str,
) -> None:
    """A credential rotation that retires the subscribed client is followed,
    not fatal: the transport resolves the replacement generation, releases
    the retired pubsub, resubscribes, and keeps delivering - whether the
    retirement surfaced as a driver ``ConnectionError`` mid-read or landed
    silently between reads, where redis-py would otherwise reconnect the
    retired pubsub's next command through the retired client's pool. The
    dedup state lives in the caller's decode closure, so the resubscribe
    cannot double-deliver an event the retired generation already produced.
    """
    from taskq.client._transport import redis_event_stream

    pytest.importorskip("redis.exceptions", reason="the [redis] extra")
    from redis.exceptions import ConnectionError as RedisConnectionError

    retired_client = MagicMock(spec=["pubsub"])
    replacement_client = MagicMock(spec=["pubsub"])
    live: list[MagicMock] = []

    def _resolve() -> MagicMock:
        return live[-1]

    def _rotate() -> None:
        if live[-1] is not replacement_client:
            live.append(replacement_client)

    # "mid_read_error" flips the generation inside the failing read, the
    # shape of the close landing while the read is parked on the socket;
    # "between_reads" flips it after the retired generation delivered a
    # message, the shape of the close landing between two reads, where no
    # error ever surfaces and only the read-check can catch it.
    retired_pubsub = _RetiringPubSub(
        [{"type": "message", "data": _progress_event_bytes(seq=1)}],
        RedisConnectionError("Connection closed by server."),
        on_retired=_rotate if rotation_timing == "mid_read_error" else (lambda: None),
    )
    retired_client.pubsub.return_value = retired_pubsub
    live.append(retired_client)
    # The replacement generation repeats the retired one's last event (a
    # redelivery on the channel) before the terminal write; the shared dedup
    # state must drop the repeat.
    replacement_pubsub = _make_pubsub_mock(
        [
            {"type": "message", "data": _progress_event_bytes(seq=1)},
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2, kind="state_change", status="succeeded", terminal=True
                ),
            },
        ]
    )
    replacement_client.pubsub.return_value = replacement_pubsub

    last_seq = -1

    async def _decode(raw: str) -> ProgressEvent | None:
        nonlocal last_seq
        if rotation_timing == "between_reads":
            _rotate()
        event = ProgressEvent.model_validate_json(raw)
        if event.kind == "progress" and event.seq <= last_seq:
            return None
        last_seq = event.seq
        return event

    with structlog.testing.capture_logs() as captured:
        events = [
            event
            async for event in redis_event_stream(
                _resolve,
                "chan",
                0.01,
                _decode,
                None,
                job_id=cast(JobId, _JOB_ID),
            )
        ]

    assert [event.seq for event in events] == [1, 2]
    assert events[-1].terminal is True
    # Both generations' pubsubs are released, each exactly once. The retired
    # one is closed without an UNSUBSCRIBE first: its connection is dead, and
    # the command would only make redis-py reconnect the retired client's
    # pool and resubscribe on it before the close disconnects it again.
    assert retired_pubsub.unsubscribed is False
    assert retired_pubsub.aclose_calls == 1
    replacement_pubsub.subscribe.assert_awaited_once()
    replacement_pubsub.unsubscribe.assert_awaited_once()
    replacement_pubsub.aclose.assert_awaited_once()
    followed = [entry for entry in captured if entry["event"] == "stream-redis-rotation-followed"]
    assert len(followed) == 1, captured


async def test_transport_skips_unsubscribe_when_rotation_lands_after_the_terminal_frame() -> None:
    """Final teardown re-checks the owner after the terminal event reaches its consumer."""
    from taskq.client._transport import redis_event_stream

    retired_client = MagicMock(spec=["pubsub"])
    replacement_client = MagicMock(spec=["pubsub"])
    retired_pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="state_change", status="succeeded", terminal=True
                ),
            }
        ]
    )
    retired_client.pubsub.return_value = retired_pubsub
    live = [retired_client]

    async def _decode(raw: str) -> ProgressEvent:
        return ProgressEvent.model_validate_json(raw)

    stream = redis_event_stream(
        lambda: live[-1],
        "chan",
        0.01,
        _decode,
        None,
        job_id=cast(JobId, _JOB_ID),
    )
    async with contextlib.aclosing(stream):
        event = await anext(stream)
        assert event.terminal is True

        # The owner publishes a replacement and retires the opening generation
        # while the consumer handles the terminal event, before the finally runs.
        live.append(replacement_client)
        with pytest.raises(StopAsyncIteration):
            await anext(stream)

    assert retired_pubsub.unsubscribe.await_count == 0  # type: ignore[union-attr]  # Why: UNSUBSCRIBE would re-dial the retired pool.
    retired_pubsub.aclose.assert_awaited_once()
    replacement_client.pubsub.assert_not_called()


async def test_transport_re_resolves_after_retired_pubsub_close() -> None:
    """A second rotation during the first pubsub's close is followed too.

    Closing a retired pubsub yields to the event loop. The generation captured
    before that await may itself be retired when the close returns, so the next
    subscription must resolve the live handle again rather than reopening it.
    """
    from taskq.client._transport import redis_event_stream

    first_client = MagicMock(spec=["pubsub"])
    second_client = MagicMock(spec=["pubsub"])
    third_client = MagicMock(spec=["pubsub"])
    live = [first_client]
    first_pubsub = _make_pubsub_mock([{"type": "message", "data": _progress_event_bytes(seq=1)}])
    first_client.pubsub.return_value = first_pubsub

    async def _rotate_during_close() -> None:
        live.append(third_client)

    first_pubsub.aclose.side_effect = _rotate_during_close
    second_client.pubsub.side_effect = AssertionError(
        "a replacement retired during the previous pubsub's close must not be reopened"
    )
    third_pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2, kind="state_change", status="succeeded", terminal=True
                ),
            }
        ]
    )
    third_client.pubsub.return_value = third_pubsub

    async def _decode(raw: str) -> ProgressEvent | None:
        if live[-1] is first_client:
            live.append(second_client)
        return ProgressEvent.model_validate_json(raw)

    events = [
        event
        async for event in redis_event_stream(
            lambda: live[-1],
            "chan",
            0.01,
            _decode,
            None,
            job_id=cast(JobId, _JOB_ID),
        )
    ]

    assert [event.seq for event in events] == [1, 2]
    assert events[-1].terminal is True
    first_pubsub.aclose.assert_awaited_once()
    second_client.pubsub.assert_not_called()
    third_pubsub.subscribe.assert_awaited_once()
    third_pubsub.unsubscribe.assert_awaited_once()
    third_pubsub.aclose.assert_awaited_once()


async def test_transport_does_not_resubscribe_after_owner_closes_during_retired_close() -> None:
    """An owner close during retired teardown must not reopen the captured replacement."""
    from taskq.client._transport import redis_event_stream

    first_client = MagicMock(spec=["pubsub"])
    replacement_client = MagicMock(spec=["pubsub"])
    live: list[MagicMock | None] = [first_client]
    first_pubsub = _make_pubsub_mock([{"type": "message", "data": _progress_event_bytes(seq=1)}])
    first_client.pubsub.return_value = first_pubsub

    async def _close_owner_during_retired_close() -> None:
        live.append(None)

    first_pubsub.aclose.side_effect = _close_owner_during_retired_close
    replacement_client.pubsub.side_effect = AssertionError(
        "a closed owner's last replacement must not be subscribed"
    )

    async def _decode(raw: str) -> ProgressEvent:
        if live[-1] is first_client:
            live.append(replacement_client)
        return ProgressEvent.model_validate_json(raw)

    with pytest.raises(ClientNotOpenError, match="closed"):
        async for _ in redis_event_stream(
            lambda: live[-1],
            "chan",
            0.01,
            _decode,
            None,
            job_id=cast(JobId, _JOB_ID),
        ):
            pass

    first_pubsub.aclose.assert_awaited_once()
    replacement_client.pubsub.assert_not_called()


async def test_transport_does_not_read_after_owner_closes_between_reads() -> None:
    """An owner close between reads ends before redis-py can reconnect the old pool."""
    from taskq.client._transport import redis_event_stream

    client = MagicMock(spec=["pubsub"])
    live: list[MagicMock | None] = [client]
    pubsub = _make_pubsub_mock([{"type": "message", "data": _progress_event_bytes(seq=1)}])
    client.pubsub.return_value = pubsub
    reads = 0
    read_message = pubsub.get_message

    async def _counted_read(**kwargs: object) -> object:
        nonlocal reads
        reads += 1
        if reads > 1:
            raise AssertionError("a closed owner's pubsub was read")
        return await read_message(**kwargs)

    pubsub.get_message = _counted_read

    async def _decode(raw: str) -> ProgressEvent:
        live.append(None)
        return ProgressEvent.model_validate_json(raw)

    with pytest.raises(ClientNotOpenError, match="closed"):
        async for _ in redis_event_stream(
            lambda: live[-1],
            "chan",
            0.01,
            _decode,
            None,
            job_id=cast(JobId, _JOB_ID),
        ):
            pass

    assert reads == 1
    pubsub.unsubscribe.assert_not_called()
    pubsub.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    "after_error",
    ["same_generation", "no_client"],
    ids=lambda case: case,
)
async def test_transport_propagates_a_connection_error_without_a_replacement(
    after_error: str,
) -> None:
    """A broker ``ConnectionError`` with no replacement generation is a real
    outage, not a rotation: the resolver hands back the same client (or none,
    an owner that closed), and the driver error propagates untouched - the
    documented raw-error contract for a broker that is genuinely down. A closed
    owner is still closed without an ``UNSUBSCRIBE`` that would re-dial it."""
    from taskq.client._transport import redis_event_stream

    pytest.importorskip("redis.exceptions", reason="the [redis] extra")
    from redis.exceptions import ConnectionError as RedisConnectionError

    state = {"retired": False}

    def _retired() -> None:
        state["retired"] = True

    retired_pubsub = _RetiringPubSub(
        [],
        RedisConnectionError("Connection closed by server."),
        on_retired=_retired,
    )
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = retired_pubsub

    def _resolve() -> object:
        if state["retired"] and after_error == "no_client":
            return None
        return redis_client

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(RedisConnectionError),
    ):
        async for _ in redis_event_stream(
            _resolve,
            "chan",
            0.01,
            _decode,
            None,
            job_id=cast(JobId, _JOB_ID),
        ):
            pytest.fail("a dead broker yields no events")

    assert retired_pubsub.unsubscribed is (after_error == "same_generation")
    assert retired_pubsub.aclose_calls == 1
    assert not [entry for entry in captured if entry["event"] == "stream-redis-rotation-followed"]


async def test_transport_close_drain_propagates_a_live_generation_error() -> None:
    """A drain failure on the generation still owned by the client is a real outage."""
    from taskq.client._transport import redis_event_stream

    pytest.importorskip("redis.exceptions", reason="the [redis] extra")
    from redis.exceptions import ConnectionError as RedisConnectionError

    broker_error = RedisConnectionError("Connection closed by server.")
    pubsub = _RetiringPubSub(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="state_change", status="succeeded", terminal=True
                ),
            }
        ],
        broker_error,
        on_retired=lambda: None,
    )
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub

    async def _decode(raw: str) -> ProgressEvent:
        return ProgressEvent.model_validate_json(raw)

    stream = redis_event_stream(
        lambda: redis_client,
        "chan",
        0.01,
        _decode,
        None,
        job_id=cast(JobId, _JOB_ID),
        drain_limit=1,
    )
    assert (await anext(stream)).terminal is True
    with pytest.raises(RedisConnectionError) as raised:
        await anext(stream)

    assert raised.value is broker_error
    assert pubsub.unsubscribed is True
    assert pubsub.aclose_calls == 1


@pytest.mark.parametrize(
    "close_window",
    ["during_opening_read", "after_opening_yield"],
    ids=lambda case: case,
)
async def test_progress_stream_raises_client_not_open_if_owner_closes_before_subscribe(
    close_window: str,
) -> None:
    """Closing the owning ``JobsClient`` between transport selection and the
    Redis subscription raises ``ClientNotOpenError`` rather than bare
    ``RuntimeError`` (or ``AttributeError``), without opening a pubsub."""
    from taskq.client._jobs import JobsClient

    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    opening_row = _row(
        status="running",
        progress_seq=0 if close_window == "during_opening_read" else 1,
        job_id=_JOB_ID,
    )
    backend = AsyncMock(spec=Backend)
    redis_client = MagicMock(spec=["pubsub"])
    client = JobsClient(backend, settings=settings)
    client._adopt_redis_client(redis_client)  # pyright: ignore[reportPrivateUsage]  # Why: test-only adoption of a Redis stub onto the owning JobsClient.

    async def _get(job_id: JobId) -> JobRow | None:
        if close_window == "during_opening_read":
            await client.close()
        return opening_row

    backend.get = _get
    handle = JobHandle(
        client=client,
        row=_row(status="running", progress_seq=0, job_id=_JOB_ID),
        result_adapter=_RA,
        was_existing=False,
        _settings=settings,
    )

    try:
        async with contextlib.aclosing(handle.progress_stream()) as stream:
            if close_window == "after_opening_yield":
                opening = await anext(stream)
                assert opening.seq == 1
                assert opening.terminal is False
                await client.close()
            with pytest.raises(ClientNotOpenError, match="closed before its subscription"):
                await anext(stream)
    finally:
        await client.close()

    redis_client.pubsub.assert_not_called()


# ── The on_timeout failure budget in redis_event_stream ───────────────


class _SilentPubSub:
    """Fake redis PubSub whose channel never speaks (every get_message
    times out), with a benign aclose - the stream lives entirely on its
    on_timeout callback, the shape of a silent phase."""

    def __init__(self) -> None:
        self.unsubscribed = False

    async def subscribe(self, channel: str) -> None:
        pass

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message signature.
    ) -> None:
        # Yield to the loop the way a real socket read does; a bare
        # ``return None`` would busy-spin the loop.
        await asyncio.sleep(0.01)
        return None

    async def unsubscribe(self, channel: str) -> None:
        self.unsubscribed = True

    async def aclose(self) -> None:
        pass


def _silent_redis_client() -> MagicMock:
    pubsub = _SilentPubSub()
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub
    return redis_client


def _terminal_event() -> ProgressEvent:
    return ProgressEvent(
        kind="state_change",
        job_id=_JOB_ID,
        actor=_ACTOR,
        ts=datetime.now(UTC),
        seq=1,
        status="succeeded",
        terminal=True,
    )


async def test_progress_stream_survives_a_transient_blip_on_the_timeout_refetch() -> None:
    """One transient DB blip during a silent phase does not kill the
    stream: the on-timeout re-read fails once (warned), the next one
    succeeds and the terminal event still ends the stream.

    An unguarded ``await on_timeout()`` would propagate a single
    pool/connection error straight into the consumer's ``async for`` —
    the stream would die mid-run on a blip that clears in seconds.
    """
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})
    row = _row(status="running", progress_seq=0, job_id=_JOB_ID)
    backend = AsyncMock(spec=Backend)

    calls: list[int] = []

    async def _get(job_id: JobId) -> JobRow | None:
        calls.append(1)
        if len(calls) == 1:
            return row  # the snapshot read: running, nothing to replay
        if len(calls) == 2:
            raise asyncpg.InterfaceError("connection closed")  # the blip
        return _row(status="succeeded", progress_seq=1, job_id=_JOB_ID)  # the DB is back

    backend.get = _get
    handle = _handle_with_client(
        backend, row=row, redis_client=_silent_redis_client(), settings=settings
    )

    events: list[ProgressEvent] = []
    with structlog.testing.capture_logs() as captured:
        async for event in handle.progress_stream():
            events.append(event)

    assert len(events) == 1
    assert events[0].terminal is True
    assert events[0].status == "succeeded"
    warnings = [e for e in captured if e["event"] == "stream-poll-error"]
    assert len(warnings) == 1
    assert warnings[0]["error_type"] == "InterfaceError"
    assert warnings[0]["log_level"] == "warning"


async def test_redis_on_timeout_infra_error_within_budget_keeps_the_stream_alive() -> None:
    """An infra error out of on_timeout inside the failure budget is
    warned once and retried on the next poll timeout - the stream
    continues to its terminal event."""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0])
    calls: list[int] = []

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        calls.append(1)
        if len(calls) == 1:
            raise asyncpg.InterfaceError("connection closed")
        return _terminal_event()

    redis_client = _silent_redis_client()
    with structlog.testing.capture_logs() as captured:
        events = [
            event
            async for event in redis_event_stream(
                lambda: redis_client,
                "chan",
                0.01,
                _decode,
                _on_timeout,
                job_id=cast(JobId, _JOB_ID),
                clock=lambda: next(readings),
            )
        ]

    assert len(events) == 1
    assert events[0].terminal is True
    failures = [e for e in captured if e["event"] == "stream-poll-error"]
    assert len(failures) == 1
    assert failures[0]["error_type"] == "InterfaceError"
    assert failures[0]["log_level"] == "warning"


async def test_redis_on_timeout_infra_errors_past_the_budget_raise_stream_unavailable() -> None:
    """Consecutive infra failures spanning the budget end the stream with
    StreamUnavailable - the documented degradation signal - after one
    warning per failure, the PG poll transport's exact contract."""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0, 12.0, 24.0, 31.0])

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        raise asyncpg.InterfaceError("connection closed")

    redis_client = _silent_redis_client()
    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(StreamUnavailable) as info,
    ):
        async for _ in redis_event_stream(
            lambda: redis_client,
            "chan",
            0.01,
            _decode,
            _on_timeout,
            job_id=cast(JobId, _JOB_ID),
            clock=lambda: next(readings),
        ):
            pytest.fail("no event can be produced by a refetch that always fails")

    exc = info.value
    assert exc.job_id == _JOB_ID
    assert exc.consecutive_failures == 4
    assert exc.elapsed == 31.0
    assert isinstance(exc.__cause__, asyncpg.InterfaceError)
    assert "InterfaceError" in str(exc)
    assert [e["event"] for e in captured] == ["stream-poll-error"] * 3 + ["stream-poll-abandoned"]
    abandoned = captured[-1]
    assert abandoned["job_id"] == str(_JOB_ID)
    assert abandoned["consecutive_failures"] == 4
    assert abandoned["elapsed_secs"] == 31.0
    assert abandoned["channel"] == "chan"
    assert "channels" not in abandoned
    # The message text (server errors can quote data) never reaches the log.
    assert "error" not in abandoned


async def test_redis_on_timeout_key_error_propagates_untouched() -> None:
    """A KeyError out of on_timeout is not an infra error and is never
    budgeted: it propagates immediately - TaskQ.stream's _refetch
    deliberately raises it for a vanished row (its vanished-row
    contract, pinned at test_taskq_client.py)."""
    from taskq.client._transport import redis_event_stream

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        raise KeyError(_JOB_ID)

    redis_client = _silent_redis_client()
    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(KeyError),
    ):
        async for _ in redis_event_stream(
            lambda: redis_client,
            "chan",
            0.01,
            _decode,
            _on_timeout,
            job_id=cast(JobId, _JOB_ID),
        ):
            pytest.fail("no event can be produced by a refetch that always fails")

    assert not [
        e for e in captured if e["event"] in ("stream-poll-error", "stream-poll-abandoned")
    ], "a KeyError is a contract signal, not an infra failure - it must not be budgeted"


async def test_redis_on_timeout_successful_read_resets_the_failure_run() -> None:
    """A successful on_timeout read ends the failure run: two runs each
    shorter than the budget never add up to it, even when their total
    does. (Without the reset, the second run's clock reading - 100 s
    after the first failure - would abandon the stream.)"""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0, 100.0])
    calls: list[int] = []

    async def _decode(raw: str) -> ProgressEvent | None:
        return None

    async def _on_timeout() -> ProgressEvent | None:
        calls.append(1)
        if len(calls) == 1:
            raise OSError("reset")
        if len(calls) == 2:
            return None  # a healthy re-read: the row is unchanged
        if len(calls) == 3:
            raise OSError("again")
        return _terminal_event()

    redis_client = _silent_redis_client()
    with structlog.testing.capture_logs() as captured:
        events = [
            event
            async for event in redis_event_stream(
                lambda: redis_client,
                "chan",
                0.01,
                _decode,
                _on_timeout,
                job_id=cast(JobId, _JOB_ID),
                clock=lambda: next(readings),
            )
        ]

    assert len(events) == 1
    assert events[0].terminal is True
    failures = [e for e in captured if e["event"] == "stream-poll-error"]
    assert len(failures) == 2
    assert not [e for e in captured if e["event"] == "stream-poll-abandoned"]


# ── The decode_message failure budget in redis_event_stream ────────────
#
# ``TaskQ.stream``'s decode callback re-reads the row through the backend
# (``decode → _refetch → backend.get``), so it fails with the same class
# of infra errors the on_timeout re-read fails with. The budget is the
# stream's, not a leg's: failures on either leg spend the same run, a
# success on either leg resets it, and a non-infra error (KeyError, the
# vanished-row contract) propagates untouched from either.


def _message_client(messages: list[dict[str, object]]) -> MagicMock:
    """A redis client whose pubsub delivers *messages*, then goes silent."""
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = _make_pubsub_mock(messages)
    return redis_client


def _message(data: bytes) -> dict[str, object]:
    return {"type": "message", "data": data}


async def test_redis_decode_infra_error_within_budget_keeps_the_stream_alive() -> None:
    """An infra error out of decode_message inside the failure budget is
    warned once and the stream continues to the next message - the
    on_timeout leg's exact contract, on the message leg."""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0])
    calls: list[int] = []

    async def _decode(raw: str) -> ProgressEvent | None:
        calls.append(1)
        if len(calls) == 1:
            raise asyncpg.InterfaceError("connection closed")
        return _terminal_event()

    client = _message_client(
        [_message(b"{"), _message(_terminal_event().model_dump_json().encode())]
    )

    with structlog.testing.capture_logs() as captured:
        events = [
            event
            async for event in redis_event_stream(
                lambda: client,
                "chan",
                0.01,
                _decode,
                None,
                job_id=cast(JobId, _JOB_ID),
                clock=lambda: next(readings),
            )
        ]

    assert len(events) == 1
    assert events[0].terminal is True
    failures = [e for e in captured if e["event"] == "stream-poll-error"]
    assert len(failures) == 1
    assert failures[0]["error_type"] == "InterfaceError"
    assert failures[0]["log_level"] == "warning"


async def test_redis_decode_infra_errors_past_the_budget_raise_stream_unavailable() -> None:
    """Consecutive decode_message failures spanning the budget end the
    stream with StreamUnavailable - the documented degradation signal -
    after one warning per failure. Unbudgeted, a decode leg that reads
    through the backend dies on its first pool blip: the raw
    InterfaceError propagates into the consumer's ``async for`` and the
    30 s survive-and-retry the refetch leg enjoys never happens."""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0, 12.0, 24.0, 31.0])

    async def _decode(raw: str) -> ProgressEvent | None:
        raise asyncpg.InterfaceError("connection closed")

    client = _message_client([_message(b"{")] * 4)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(StreamUnavailable) as info,
    ):
        async for _ in redis_event_stream(
            lambda: client,
            "chan",
            0.01,
            _decode,
            None,
            job_id=cast(JobId, _JOB_ID),
            clock=lambda: next(readings),
        ):
            pytest.fail("no event can be produced by a decode that always fails")

    exc = info.value
    assert exc.job_id == _JOB_ID
    assert exc.consecutive_failures == 4
    assert exc.elapsed == 31.0
    assert isinstance(exc.__cause__, asyncpg.InterfaceError)
    assert "InterfaceError" in str(exc)
    assert [e["event"] for e in captured] == ["stream-poll-error"] * 3 + ["stream-poll-abandoned"]
    abandoned = captured[-1]
    assert abandoned["job_id"] == str(_JOB_ID)
    assert abandoned["consecutive_failures"] == 4
    assert abandoned["elapsed_secs"] == 31.0
    assert abandoned["channel"] == "chan"
    assert "channels" not in abandoned
    # The message text (server errors can quote data) never reaches the log.
    assert "error" not in abandoned


async def test_redis_decode_key_error_propagates_untouched() -> None:
    """A KeyError out of decode_message is not an infra error and is
    never budgeted: it propagates immediately - ``TaskQ.stream``'s decode
    re-reads the row through _refetch, whose vanished-row contract
    deliberately raises it."""
    from taskq.client._transport import redis_event_stream

    async def _decode(raw: str) -> ProgressEvent | None:
        raise KeyError(_JOB_ID)

    client = _message_client([_message(b"{")])

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(KeyError),
    ):
        async for _ in redis_event_stream(
            lambda: client,
            "chan",
            0.01,
            _decode,
            None,
            job_id=cast(JobId, _JOB_ID),
        ):
            pytest.fail("no event can be produced by a decode that always fails")

    assert not [
        e for e in captured if e["event"] in ("stream-poll-error", "stream-poll-abandoned")
    ], "a KeyError is a contract signal, not an infra failure - it must not be budgeted"


async def test_redis_decode_success_resets_the_failure_run() -> None:
    """A decoded message ends the failure run: two runs each shorter than
    the budget never add up to it, even when their total does. (Without
    the reset, the second run's clock reading - 100 s after the first
    failure - would abandon the stream.)"""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0, 100.0])
    calls: list[int] = []

    async def _decode(raw: str) -> ProgressEvent | None:
        calls.append(1)
        if len(calls) == 1:
            raise OSError("reset")
        if len(calls) == 2:
            return None  # a healthy read of a message that is not one of ours
        if len(calls) == 3:
            raise OSError("again")
        return _terminal_event()

    client = _message_client([_message(b"{")] * 4)

    with structlog.testing.capture_logs() as captured:
        events = [
            event
            async for event in redis_event_stream(
                lambda: client,
                "chan",
                0.01,
                _decode,
                None,
                job_id=cast(JobId, _JOB_ID),
                clock=lambda: next(readings),
            )
        ]

    assert len(events) == 1
    assert events[0].terminal is True
    failures = [e for e in captured if e["event"] == "stream-poll-error"]
    assert len(failures) == 2
    assert not [e for e in captured if e["event"] == "stream-poll-abandoned"]


async def test_redis_message_and_timeout_legs_share_one_failure_budget() -> None:
    """Failures alternate across the two legs and still exhaust the one
    budget: a decode failure and an on_timeout failure are the same
    stream's failures against the same backing store, so neither leg's
    failures can hide from the budget the other leg is spending."""
    from taskq.client._transport import redis_event_stream

    readings = iter([0.0, 12.0, 24.0, 31.0])

    async def _decode(raw: str) -> ProgressEvent | None:
        raise asyncpg.InterfaceError("decode leg down")

    async def _on_timeout() -> ProgressEvent | None:
        raise asyncpg.InterfaceError("timeout leg down")

    client = _message_client([_message(b"{")] * 2)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(StreamUnavailable) as info,
    ):
        async for _ in redis_event_stream(
            lambda: client,
            "chan",
            0.01,
            _decode,
            _on_timeout,
            job_id=cast(JobId, _JOB_ID),
            clock=lambda: next(readings),
        ):
            pytest.fail("no event can be produced by a transport that always fails")

    exc = info.value
    assert exc.consecutive_failures == 4
    assert exc.elapsed == 31.0
    assert [e["event"] for e in captured] == ["stream-poll-error"] * 3 + ["stream-poll-abandoned"]
    assert [e["operation"] for e in captured] == ["decode", "decode", "reconcile", "reconcile"]


# ── Root-tree streaming (include_children=True) ────────────────────────────
#
# A tree stream reads two channels on ONE pubsub connection - the root's own
# per-job channel and the tree channel every descendant publishes to - and ends
# on Postgres' authoritative descendant check rather than on the first terminal
# event, so a root that finishes before its children keeps streaming.

_ROOT_ID = UUID("0195f0a0-0000-7000-8000-000000000001")
_CHILD_ID = UUID("0195f0a0-0000-7000-8000-000000000002")
_GRANDCHILD_ID = UUID("0195f0a0-0000-7000-8000-000000000003")
_FOREIGN_ID = UUID("0195f0a0-0000-7000-8000-000000000009")


def _row_for(
    row_id: UUID = _ROOT_ID,
    *,
    status: JobStatus = "running",
    progress_seq: int = 0,
) -> JobRow:
    """The module's row factory, seeded with a tree test's job id."""
    return _row(job_id=row_id, status=status, progress_seq=progress_seq)


def _tree_backend(
    *,
    root_rows: Sequence[JobRow],
    active_descendants: Sequence[bool] = (),
) -> Backend:
    """A Backend whose ``get`` replays *root_rows* (the last one repeating)
    and whose descendant check consumes *active_descendants* (``False`` once
    the answers run out, i.e. the tree has come to rest)."""
    backend = AsyncMock(spec=Backend)
    remaining = list(root_rows)

    async def _get(job_id: JobId) -> JobRow | None:
        if not remaining:
            return None
        if len(remaining) > 1:
            return remaining.pop(0)
        return remaining[0]

    backend.get = _get
    answers = list(active_descendants)

    async def _has_active_descendants(root_job_id: JobId) -> bool:
        return answers.pop(0) if answers else False

    backend.has_active_descendants = AsyncMock(side_effect=_has_active_descendants)
    return backend


def _tree_redis_client(pubsub: AsyncMock) -> MagicMock:
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub
    return redis_client


def _tree_settings() -> TaskQSettings:
    return TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": _SCHEMA_LABEL})


def _tree_handle(
    backend: Backend,
    *,
    pubsub: AsyncMock,
    root_row: JobRow | None = None,
) -> JobHandle[None]:
    return _handle_with_client(
        backend,
        row=root_row or _row_for(),
        redis_client=_tree_redis_client(pubsub),
        settings=_tree_settings(),
    )


def _subscribed_channels(pubsub: AsyncMock) -> tuple[str, ...]:
    return cast("tuple[str, ...]", pubsub.subscribe.await_args.args)  # type: ignore[union-attr] # Why: subscribe is awaited exactly once on every path these tests drive.


def _unsubscribed_channels(pubsub: AsyncMock) -> tuple[str, ...]:
    return cast("tuple[str, ...]", pubsub.unsubscribe.await_args.args)  # type: ignore[union-attr] # Why: the finally awaits unsubscribe exactly once.


async def test_tree_stream_subscribes_both_channels_before_reading_the_root() -> None:
    """Both channels are subscribed on one connection before the first row
    read, so an event published in between is queued rather than lost."""
    order: list[tuple[str, object]] = []
    backend = _tree_backend(root_rows=[_row_for()])
    original_get = backend.get

    async def _get(job_id: JobId) -> JobRow | None:
        order.append(("get", job_id))
        return await original_get(job_id)

    backend.get = _get

    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(seq=1, job_id=_CHILD_ID, root_job_id=_ROOT_ID),
            }
        ]
    )

    async def _subscribe(*channels: str) -> None:
        order.append(("subscribe", channels))

    pubsub.subscribe = _subscribe
    handle = _tree_handle(backend, pubsub=pubsub)

    events: list[ProgressEvent] = []
    async with asyncio.timeout(10):
        async with contextlib.aclosing(handle.progress_stream(include_children=True)) as feed:
            async for event in feed:
                events.append(event)
                break

    assert order[0] == (
        "subscribe",
        (progress_channel(_SCHEMA_LABEL, _ROOT_ID), progress_root_channel(_SCHEMA_LABEL, _ROOT_ID)),
    )
    assert order[1] == ("get", _ROOT_ID)
    assert [event.job_id for event in events] == [_CHILD_ID]


@pytest.mark.parametrize("seq", [0, 4])
async def test_tree_stream_skips_a_root_snapshot_equal_to_the_handle_row(seq: int) -> None:
    """The tree transport applies the same opening replay rule at zero and
    nonzero sequences: a root row equal to the handle's snapshot emits no
    duplicate opening event, while the tracker is still seeded at the current
    cursor so the live tail suppresses repeats at or behind it."""
    root_row = _row_for(status="running", progress_seq=seq)
    backend = _tree_backend(root_rows=[root_row], active_descendants=[False])
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=seq, kind="progress", status="running", job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=seq + 1,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub, root_row=root_row)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.seq, event.terminal) for event in events] == [
        (_ROOT_ID, seq + 1, True)
    ]


async def test_tree_stream_replays_root_when_only_its_status_moved() -> None:
    backend = _tree_backend(
        root_rows=[_row_for(status="running", progress_seq=0)],
        active_descendants=[False],
    )
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            }
        ]
    )
    handle = _tree_handle(
        backend,
        pubsub=pubsub,
        root_row=_row_for(status="pending", progress_seq=0),
    )

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.status, event.seq, event.kind, event.terminal) for event in events] == [
        ("running", 0, "state_change", False),
        ("succeeded", 1, "state_change", True),
    ]


async def test_tree_stream_delivers_root_and_descendants_at_any_depth() -> None:
    """Root, child and grandchild events all arrive on one stream, and it ends
    only once the root and every descendant are terminal."""
    backend = _tree_backend(
        root_rows=[_row_for()],
        # Consulted after the root's terminal event (children still live), after
        # the grandchild's terminal event (the child is still live), and after
        # the child's terminal event - which empties the tree.
        active_descendants=[True, True, False],
    )
    pubsub = _make_pubsub_mock(
        [
            {"type": "message", "data": _progress_event_bytes(seq=1, job_id=_ROOT_ID)},
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="progress", job_id=_GRANDCHILD_ID, root_job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_GRANDCHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=4,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.seq, event.terminal) for event in events] == [
        (_ROOT_ID, 1, False),
        (_CHILD_ID, 1, False),
        (_GRANDCHILD_ID, 1, False),
        (_ROOT_ID, 2, True),
        (_GRANDCHILD_ID, 3, True),
        (_CHILD_ID, 4, True),
    ]
    # Three ancestry checks, never one per event: the running-descendant events
    # above cost no database read at all.
    assert backend.has_active_descendants.await_count == 3  # type: ignore[union-attr] # Why: the check is an AsyncMock on the stub backend.
    assert _subscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )


async def test_tree_stream_keeps_streaming_when_the_root_is_already_terminal() -> None:
    """A root that is terminal at connect yields its terminal snapshot first and
    then waits for its live descendants instead of closing."""
    backend = _tree_backend(
        root_rows=[_row_for(status="succeeded", progress_seq=4)],
        active_descendants=[True, False],
    )
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=5, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=6,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub, root_row=_row_for(status="running"))

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.status, event.terminal) for event in events] == [
        (_ROOT_ID, "succeeded", True),
        (_CHILD_ID, "running", False),
        (_CHILD_ID, "succeeded", True),
    ]
    assert events[0].kind == "state_change"


async def test_tree_stream_closes_at_connect_when_a_terminal_root_has_no_live_descendants() -> None:
    """An already-finished tree yields the root's terminal snapshot and returns
    without consuming a single channel message."""
    backend = _tree_backend(
        root_rows=[_row_for(status="failed", progress_seq=2)], active_descendants=[False]
    )
    pubsub = _make_pubsub_mock([])
    terminal_row = _row_for(status="failed", progress_seq=2)
    handle = _tree_handle(backend, pubsub=pubsub, root_row=terminal_row)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.kind, event.status, event.terminal) for event in events] == [
        (_ROOT_ID, "state_change", "failed", True)
    ]
    assert _unsubscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_delivers_a_queued_descendant_terminal_before_closing() -> None:
    """A terminal root must not close ahead of a descendant's queued terminal.

    The descendant has already committed, so the authoritative liveness read
    answers False even though its published frame is still behind the root's.
    """
    backend = _tree_backend(root_rows=[_row_for()], active_descendants=[False])
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.terminal) for event in events] == [
        (_ROOT_ID, True),
        (_CHILD_ID, True),
    ]


async def test_tree_stream_delivers_a_queued_descendant_frame_when_drained_at_connect() -> None:
    """An already-terminal tree drains frames queued during subscribe-then-read.

    Subscribe confirmations ahead of the queued publish are stepped past, a
    repeat of the root's snapshot is deduplicated, and the descendant's terminal
    frame is delivered non-blockingly before closing.
    """
    backend = _tree_backend(
        root_rows=[_row_for(status="succeeded", progress_seq=2)],
        active_descendants=[False],
    )
    timeouts: list[float] = []
    queued: list[dict[str, object]] = [
        {"type": "subscribe", "channel": progress_channel(_SCHEMA_LABEL, _ROOT_ID), "data": 1},
        {
            "type": "subscribe",
            "channel": progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
            "data": 2,
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2,
                kind="state_change",
                status="succeeded",
                terminal=True,
                job_id=_ROOT_ID,
            ),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=3,
                kind="state_change",
                status="succeeded",
                terminal=True,
                job_id=_CHILD_ID,
                root_job_id=_ROOT_ID,
            ),
        },
    ]
    pubsub = _make_pubsub_mock([])

    async def _recording_get_message(
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109
    ) -> dict[str, object] | None:
        timeouts.append(timeout)
        if queued:
            return queued.pop(0)
        return None

    pubsub.get_message = _recording_get_message
    handle = _tree_handle(
        backend,
        pubsub=pubsub,
        root_row=_row_for(status="succeeded", progress_seq=2),
    )

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.terminal) for event in events] == [
        (_ROOT_ID, True),
        (_CHILD_ID, True),
    ]
    assert timeouts and all(t == 0.0 for t in timeouts)
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_delivers_a_queued_descendant_frame_when_reconciliation_drains() -> None:
    """A reconciliation that proves rest still drains already-queued descendant frames."""
    backend = _tree_backend(
        root_rows=[_row_for(progress_seq=0), _row_for(status="succeeded", progress_seq=2)],
        active_descendants=[True, False],
    )
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
            None,
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.terminal) for event in events] == [
        (_ROOT_ID, True),
        (_CHILD_ID, True),
    ]
    assert backend.has_active_descendants.await_count == 2  # type: ignore[union-attr] # Why: the check is an AsyncMock on the stub backend.
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_bounds_close_drain_against_a_continuously_speaking_channel() -> None:
    """A channel that never goes quiet cannot starve closure of a drained tree."""
    backend = _tree_backend(root_rows=[_row_for()], active_descendants=[False])
    pubsub = _make_pubsub_mock([])
    reads = 0

    async def _always_speaking(
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109
    ) -> dict[str, object]:
        nonlocal reads
        reads += 1
        if reads == 1:
            return {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            }
        return {
            "type": "message",
            "data": _progress_event_bytes(
                seq=reads,
                kind="progress",
                status="running",
                job_id=_CHILD_ID,
                root_job_id=_ROOT_ID,
            ),
        }

    pubsub.get_message = _always_speaking
    handle = _tree_handle(backend, pubsub=pubsub)

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            events = [event async for event in handle.progress_stream(include_children=True)]

    assert len(events) == 1 + MAX_DRAINED_TREE_FRAMES
    assert events[0].job_id == _ROOT_ID
    assert reads == 1 + MAX_DRAINED_TREE_FRAMES
    warnings = [entry for entry in logs if entry["event"] == "stream-close-drain-limit-reached"]
    assert len(warnings) == 1
    assert warnings[0]["drain_limit"] == MAX_DRAINED_TREE_FRAMES
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


@pytest.mark.parametrize(
    "rotation_timing",
    ["before_drain_read", "during_drain_read", "owner_close_before_drain"],
    ids=lambda timing: timing,
)
async def test_tree_stream_close_drain_ends_on_the_generation_that_ended(
    rotation_timing: str,
) -> None:
    """A tree that has already ended drains its queued tail and stops there.

    The drain ships frames queued behind the terminal event, so a rotation that
    lands while it runs must end the stream: following the replacement
    resubscribes, replays the root's opening event from the generation that now
    owns it, and holds a subscription the stream will never read; reading on the
    retired pubsub instead would let redis-py reconnect through the pool the
    rotation retired. ``before_drain_read`` lands the rotation while the consumer
    holds the terminal frame, before it asks for the drain; ``during_drain_read``
    lands it as the drain read's own driver error. ``owner_close_before_drain``
    removes the client entirely in that first window.
    """
    pytest.importorskip("redis.exceptions", reason="the [redis] extra")
    from redis.exceptions import ConnectionError as RedisConnectionError

    backend = _tree_backend(
        root_rows=[_row_for(), _row_for(status="succeeded", progress_seq=3)],
        active_descendants=[False],
    )
    replacement_client = MagicMock(spec=["pubsub"])
    replacement_pubsub = _make_pubsub_mock([])
    replacement_client.pubsub.return_value = replacement_pubsub
    retired_pubsub = _RetiringPubSub(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2, kind="state_change", status="succeeded", terminal=True, job_id=_ROOT_ID
                ),
            }
        ],
        RedisConnectionError("Connection closed by server."),
        # The rotation is turned by the read wrapper below, not by this hook.
        on_retired=lambda: None,
    )
    handle = _tree_handle(backend, pubsub=retired_pubsub)
    owner = handle._client  # pyright: ignore[reportPrivateUsage]  # Why: the handle streams through the JobsClient it holds; the test rotates that owner.
    assert owner is not None

    def _rotate() -> None:
        owner._redis_client = (  # pyright: ignore[reportPrivateUsage]  # Why: the same field _adopt_redis_client writes on rotation.
            None if rotation_timing == "owner_close_before_drain" else replacement_client
        )

    reads = 0
    read_retired_pubsub = retired_pubsub.get_message

    async def _counted_read(**kwargs: object) -> object:
        nonlocal reads
        reads += 1
        if rotation_timing == "during_drain_read" and reads == 2:
            # The second read is the drain's first, and the rotation lands while
            # it is parked on the socket: the close retires the pool and the
            # read answers with the driver error.
            _rotate()
        message = await read_retired_pubsub(**kwargs)
        if rotation_timing != "during_drain_read" and reads == 1:
            # The owner changes while the consumer holds the terminal frame,
            # before it asks for the drain.
            _rotate()
        return message

    retired_pubsub.get_message = _counted_read  # Why: the wrapper counts the retired generation's reads and lands the rotation.

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.terminal) for event in events] == [(_ROOT_ID, True)]
    # The stream had already ended, so the rotation has no tail to follow and
    # no reason to open a subscription on the replacement.
    replacement_client.pubsub.assert_not_called()
    assert reads == (2 if rotation_timing == "during_drain_read" else 1)
    # The retired generation is released without UNSUBSCRIBE, which would only
    # re-dial the pool the rotation retired.
    assert retired_pubsub.unsubscribed is False
    assert retired_pubsub.aclose_calls == 1
    stopped = [entry for entry in logs if entry["event"] == "stream-close-drain-generation-retired"]
    assert len(stopped) == 1, logs
    assert ("error_type" in stopped[0]) is (rotation_timing == "during_drain_read")


@pytest.mark.parametrize("closed_shape", ["returns_none", "raises"])
async def test_tree_stream_close_drain_treats_closed_owner_as_retired(closed_shape: str) -> None:
    """A closed owner during the at-rest drain ends the stream rather than raising.

    ``TaskQ.progress_stream`` supplies ``lambda: client.redis_client``, which
    raises ``ClientNotOpenError`` after close (unlike ``JobHandle.progress_stream``
    whose accessor returns ``None``). Both closed-owner shapes must be treated
    as retirement during close-time drain, ending iteration cleanly and closing
    the pub/sub without issuing ``UNSUBSCRIBE``.
    """
    from taskq.client._transport import redis_event_stream

    client = MagicMock(spec=["pubsub"])
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(seq=1, status="succeeded", terminal=True),
            }
        ]
    )
    client.pubsub.return_value = pubsub
    owner_open = True

    def _resolve() -> object:
        if not owner_open:
            if closed_shape == "raises":
                raise ClientNotOpenError("TaskQ client is closed")
            return None
        return client

    async def _decode(raw: str) -> ProgressEvent:
        return ProgressEvent.model_validate_json(raw)

    stream = redis_event_stream(
        _resolve,
        "chan",
        0.01,
        _decode,
        None,
        job_id=cast(JobId, _JOB_ID),
        drain_limit=1,
    )
    async with contextlib.aclosing(stream):
        event = await anext(stream)
        assert event.terminal is True

        owner_open = False
        with pytest.raises(StopAsyncIteration):
            await anext(stream)

    pubsub.unsubscribe.assert_not_called()  # type: ignore[union-attr]  # Why: retired close must never re-dial a closed owner's pool.
    pubsub.aclose.assert_awaited_once()  # type: ignore[union-attr]  # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_fails_closed_when_close_drain_exceeds_tracked_job_bound() -> None:
    """Close-time drain enforces the same 4096-job fail-closed cap as the live loop."""
    backend = _tree_backend(
        root_rows=[_row_for(status="succeeded", progress_seq=2)],
        active_descendants=[False],
    )
    flood = [
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=1,
                kind="progress",
                job_id=UUID(int=index + 1),
                root_job_id=_ROOT_ID,
            ),
        }
        for index in range(MAX_TRACKED_TREE_JOBS)
    ]
    pubsub = _make_pubsub_mock(flood)
    handle = _tree_handle(
        backend,
        pubsub=pubsub,
        root_row=_row_for(status="succeeded", progress_seq=2),
    )

    delivered = 0
    with pytest.raises(ProgressTreeTooLargeError) as info:
        async with asyncio.timeout(30):
            async for _ in handle.progress_stream(include_children=True):
                delivered += 1

    # Root opening snapshot + (MAX_TRACKED_TREE_JOBS - 1) distinct descendants.
    assert delivered == MAX_TRACKED_TREE_JOBS
    assert info.value.root_job_id == _ROOT_ID
    assert info.value.limit == MAX_TRACKED_TREE_JOBS
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_reconciliation_closes_a_tree_whose_terminal_message_was_dropped() -> (
    None
):
    """A descendant terminal message that Redis dropped still ends the stream:
    the poll-timeout reconciliation re-reads the root and asks Postgres whether
    any descendant is live, and closes without re-delivering the root event."""
    backend = _tree_backend(
        # Opening read: still running with nothing to replay. Every later
        # reconciliation sees the terminal root (whose event the channel already
        # delivered).
        root_rows=[_row_for(progress_seq=0), _row_for(status="succeeded", progress_seq=2)],
        active_descendants=[True, False],
    )
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            }
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    # The root's terminal event is delivered exactly once, by the channel; the
    # reconciliation that proves the tree at rest adds nothing to the wire.
    assert [(event.job_id, event.terminal) for event in events] == [(_ROOT_ID, True)]
    assert backend.has_active_descendants.await_count == 2  # type: ignore[union-attr] # Why: the check is an AsyncMock on the stub backend.


async def test_tree_stream_retries_a_transient_descendant_liveness_failure() -> None:
    """A database blip while checking a terminal tree does not kill the stream.

    The terminal event is delivered once, the failed liveness read is warned
    about, and the next reconciliation gets the authoritative answer.
    """
    backend = _tree_backend(root_rows=[_row_for(), _row_for(status="succeeded", progress_seq=2)])
    liveness_calls = 0

    async def _has_active_descendants(root_job_id: JobId) -> bool:
        nonlocal liveness_calls
        liveness_calls += 1
        if liveness_calls == 1:
            raise asyncpg.InterfaceError("connection closed")
        return False

    backend.has_active_descendants = AsyncMock(side_effect=_has_active_descendants)
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            }
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.terminal) for event in events] == [(_ROOT_ID, True)]
    assert liveness_calls == 2
    failures = [entry for entry in logs if entry["event"] == "stream-poll-error"]
    assert len(failures) == 1
    assert failures[0]["error_type"] == "InterfaceError"
    assert failures[0]["operation"] == "liveness"
    assert _unsubscribed_channels(pubsub) == _subscribed_channels(pubsub)
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_attributes_reconcile_and_liveness_failures_on_shared_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reconciliation and descendant-liveness failures carry distinct ``operation``
    attribution while still sharing the stream's single failure budget."""
    from taskq.client import _transport

    readings = iter([0.0, 12.0, 24.0, 31.0])
    real_redis_event_stream = _transport.redis_event_stream
    monkeypatch.setattr(
        _transport,
        "redis_event_stream",
        functools.partial(real_redis_event_stream, clock=lambda: next(readings)),
    )

    backend = AsyncMock(spec=Backend)
    get_calls = 0

    async def _get(job_id: JobId) -> JobRow | None:
        nonlocal get_calls
        get_calls += 1
        if get_calls == 1:
            return _row_for(status="running", progress_seq=0)
        if get_calls == 2:
            raise asyncpg.InterfaceError("root read blip")
        return _row_for(status="succeeded", progress_seq=2)

    backend.get = _get
    backend.has_active_descendants = AsyncMock(
        side_effect=asyncpg.InterfaceError("liveness index unavailable")
    )
    pubsub = _make_pubsub_mock([None, None, None, None])
    handle = _tree_handle(backend, pubsub=pubsub)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(StreamUnavailable) as info,
    ):
        async with asyncio.timeout(10):
            async for _ in handle.progress_stream(include_children=True):
                pass

    assert info.value.consecutive_failures == 4
    poll_logs = [
        entry for entry in logs if entry["event"] in ("stream-poll-error", "stream-poll-abandoned")
    ]
    assert [entry["event"] for entry in poll_logs] == [
        "stream-poll-error",
        "stream-poll-error",
        "stream-poll-error",
        "stream-poll-abandoned",
    ]
    assert [entry["operation"] for entry in poll_logs] == [
        "reconcile",
        "liveness",
        "liveness",
        "liveness",
    ]
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_drops_non_canonical_wire_id_envelopes() -> None:
    """Non-canonical UUID renderings on the wire (uppercase, hyphenless) are
    dropped as foreign events rather than coerced into lineage."""
    backend = _tree_backend(root_rows=[_row_for()], active_descendants=[False])

    def _raw_envelope(*, job_id: str, seq: int, root_job_id: str | None = None) -> bytes:
        payload: dict[str, object] = {
            "v": 1,
            "kind": "progress",
            "job_id": job_id,
            "actor": _ACTOR,
            "ts": datetime.now(UTC).isoformat(),
            "seq": seq,
            "status": "running",
            "terminal": False,
        }
        if root_job_id is not None:
            payload["root_job_id"] = root_job_id
        return json.dumps(payload).encode()

    pubsub = _make_pubsub_mock(
        [
            # Uppercase root_job_id on a descendant.
            {
                "type": "message",
                "data": _raw_envelope(
                    job_id=str(_CHILD_ID), seq=1, root_job_id=str(_ROOT_ID).upper()
                ),
            },
            # Hyphenless root_job_id on a descendant.
            {
                "type": "message",
                "data": _raw_envelope(job_id=str(_CHILD_ID), seq=2, root_job_id=_ROOT_ID.hex),
            },
            # Uppercase job_id on a descendant carrying canonical root_job_id.
            {
                "type": "message",
                "data": _raw_envelope(
                    job_id=str(_CHILD_ID).upper(), seq=3, root_job_id=str(_ROOT_ID)
                ),
            },
            # Uppercase job_id on the root itself.
            {
                "type": "message",
                "data": _raw_envelope(job_id=str(_ROOT_ID).upper(), seq=1),
            },
            # Canonical descendant and canonical root terminal still deliver.
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.seq, event.terminal) for event in events] == [
        (_CHILD_ID, 1, False),
        (_ROOT_ID, 2, True),
    ]
    foreign = [entry for entry in logs if entry["event"] == "progress-stream-foreign-event"]
    assert len(foreign) == 4
    assert foreign[0]["envelope_root_id"] == str(_ROOT_ID).upper()
    assert foreign[1]["envelope_root_id"] == _ROOT_ID.hex
    assert foreign[2]["job_id"] == str(_CHILD_ID).upper()
    assert foreign[3]["job_id"] == str(_ROOT_ID).upper()


async def test_tree_stream_drops_a_cross_root_envelope_and_never_delivers_it() -> None:
    """An envelope naming another tree is dropped - visibly - and the stream
    carries on with its own events."""
    backend = _tree_backend(root_rows=[_row_for()], active_descendants=[False])
    pubsub = _make_pubsub_mock(
        [
            {"type": "message", "data": _progress_event_bytes(seq=1, job_id=_FOREIGN_ID)},
            {
                "type": "message",
                "data": _progress_event_bytes(seq=9, job_id=_FOREIGN_ID, root_job_id=_FOREIGN_ID),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.seq) for event in events] == [(_ROOT_ID, 2)]
    foreign = [entry for entry in logs if entry["event"] == "progress-stream-foreign-event"]
    assert len(foreign) == 2
    assert foreign[0]["root_job_id"] == str(_ROOT_ID)
    assert foreign[0]["job_id"] == str(_FOREIGN_ID)
    assert foreign[0]["log_level"] == "warning"


async def test_tree_stream_delivers_a_status_change_at_an_unchanged_seq() -> None:
    """A transition that does not advance ``seq`` (a snooze, a retry) is still
    delivered; only a repeat of the same ``(seq, status)`` pair is suppressed."""
    backend = _tree_backend(root_rows=[_row_for()], active_descendants=[False])
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3,
                    kind="progress",
                    status="running",
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3,
                    kind="progress",
                    status="running",
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3,
                    kind="state_change",
                    status="scheduled",
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="progress",
                    status="running",
                    job_id=_CHILD_ID,
                    root_job_id=_ROOT_ID,
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=4,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
        ]
    )
    handle = _tree_handle(backend, pubsub=pubsub)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.seq, event.status) for event in events] == [
        (_CHILD_ID, 3, "running"),
        (_CHILD_ID, 3, "scheduled"),
        (_ROOT_ID, 4, "succeeded"),
    ]


async def test_tree_stream_fails_closed_past_the_tracked_job_bound_and_releases_the_pubsub() -> (
    None
):
    """A tree wider than the bound raises instead of evicting an earlier job,
    and the Redis subscription is released on the way out."""
    backend = _tree_backend(root_rows=[_row_for()])
    messages = [
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=1,
                kind="progress",
                job_id=UUID(int=index + 1),
                root_job_id=_ROOT_ID,
            ),
        }
        # The root is itself a tracked job, so the bound is one descendant short
        # of this count.
        for index in range(MAX_TRACKED_TREE_JOBS)
    ]
    pubsub = _make_pubsub_mock(messages)
    handle = _tree_handle(backend, pubsub=pubsub)

    delivered = 0
    with pytest.raises(ProgressTreeTooLargeError) as info:
        async with asyncio.timeout(30):
            async for _ in handle.progress_stream(include_children=True):
                delivered += 1

    assert delivered == MAX_TRACKED_TREE_JOBS - 1
    assert info.value.root_job_id == _ROOT_ID
    assert info.value.limit == MAX_TRACKED_TREE_JOBS
    assert info.value.tracked == MAX_TRACKED_TREE_JOBS
    assert _unsubscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_releases_the_pubsub_on_a_caller_break() -> None:
    """A consumer that breaks early releases both channels and the connection,
    every time: repeated open/close leaves nothing subscribed."""
    backend = _tree_backend(root_rows=[_row_for()])
    for _ in range(3):
        pubsub = _make_pubsub_mock(
            [
                {
                    "type": "message",
                    "data": _progress_event_bytes(
                        seq=1, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
                    ),
                }
            ]
        )
        handle = _tree_handle(backend, pubsub=pubsub)
        async with asyncio.timeout(10):
            async with contextlib.aclosing(handle.progress_stream(include_children=True)) as feed:
                async for _ in feed:
                    break
        assert _unsubscribed_channels(pubsub) == (
            progress_channel(_SCHEMA_LABEL, _ROOT_ID),
            progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
        )
        assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_refuses_a_descendant_that_is_not_the_tree_root() -> None:
    """A descendant's events go to its ROOT's tree channel, so a stream opened on
    a sub-job would carry that job alone and end when it finished - a subtree
    watch that quietly is not one. It fails at the door instead."""
    child_row = dataclasses.replace(_row_for(_CHILD_ID), metadata={"root_job_id": str(_ROOT_ID)})
    backend = _tree_backend(root_rows=[child_row])
    pubsub = _make_pubsub_mock([])
    handle = _handle_with_client(
        backend,
        row=_row_for(_CHILD_ID),
        redis_client=_tree_redis_client(pubsub),
        settings=_tree_settings(),
    )

    with pytest.raises(ValueError, match=f"descendant of root {_ROOT_ID}"):
        async with asyncio.timeout(10):
            async for _ in handle.progress_stream(include_children=True):
                pytest.fail("a sub-job cannot stream a tree")

    assert _unsubscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _CHILD_ID),
        progress_root_channel(_SCHEMA_LABEL, _CHILD_ID),
    )


@pytest.mark.parametrize(
    "metadata",
    [{}, {"root_job_id": str(_ROOT_ID).upper()}],
    ids=["no-marker", "non-canonical-marker"],
)
async def test_tree_stream_refuses_a_parent_linked_row_without_a_canonical_root_marker(
    metadata: dict[str, object],
) -> None:
    """A parent-linked legacy child has an unknowable root and is refused rather
    than accepted as a tree root, releasing its subscription cleanly."""
    legacy_child = dataclasses.replace(
        _row_for(_CHILD_ID),
        parent_id=cast(JobId, _ROOT_ID),
        metadata=metadata,
    )
    backend = _tree_backend(root_rows=[legacy_child])
    pubsub = _make_pubsub_mock([])
    handle = _handle_with_client(
        backend,
        row=legacy_child,
        redis_client=_tree_redis_client(pubsub),
        settings=_tree_settings(),
    )

    with pytest.raises(ValueError, match="root cannot be determined"):
        async with asyncio.timeout(10):
            async for _ in handle.progress_stream(include_children=True):
                pytest.fail("a parent-linked marker-less row cannot stream as a tree root")

    assert _unsubscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _CHILD_ID),
        progress_root_channel(_SCHEMA_LABEL, _CHILD_ID),
    )
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_tree_stream_allows_a_parentless_legacy_root_without_a_root_marker() -> None:
    """A parentless row with no root_job_id marker is a valid root and streams normally."""
    legacy_root = dataclasses.replace(
        _row_for(_ROOT_ID, status="succeeded", progress_seq=2),
        parent_id=None,
        metadata={},
    )
    backend = _tree_backend(root_rows=[legacy_root], active_descendants=[False])
    pubsub = _make_pubsub_mock([])
    handle = _tree_handle(backend, pubsub=pubsub, root_row=legacy_root)

    async with asyncio.timeout(10):
        events = [event async for event in handle.progress_stream(include_children=True)]

    assert [(event.job_id, event.status, event.terminal) for event in events] == [
        (_ROOT_ID, "succeeded", True)
    ]


async def test_row_synthesised_events_carry_descendant_lineage_across_redis_and_pg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opening snapshots and Postgres polling events carry the same parent_id and
    root_job_id as live published events, while standalone rows omit both."""
    from taskq.client import _transport

    monkeypatch.setattr(_transport, "PROGRESS_STREAM_PG_POLL_INTERVAL_SECS", 0)
    descendant_row = dataclasses.replace(
        _row_for(_CHILD_ID, status="succeeded", progress_seq=3),
        parent_id=cast(JobId, _ROOT_ID),
        metadata={"root_job_id": str(_ROOT_ID)},
    )
    legacy_child_row = dataclasses.replace(
        _row_for(_CHILD_ID, status="succeeded", progress_seq=3),
        parent_id=cast(JobId, _ROOT_ID),
        metadata={},
    )
    standalone_row = dataclasses.replace(
        _row_for(_ROOT_ID, status="succeeded", progress_seq=1),
        parent_id=None,
        metadata={},
    )

    # Redis opening snapshot for a stamped descendant carries both lineage fields.
    redis_backend = _stub_backend(rows=[descendant_row])
    pubsub = _make_pubsub_mock([])
    redis_handle = _handle_with_client(
        redis_backend,
        row=descendant_row,
        redis_client=_tree_redis_client(pubsub),
        settings=_tree_settings(),
    )
    redis_events = [event async for event in redis_handle.progress_stream()]
    assert len(redis_events) == 1
    assert (redis_events[0].parent_id, redis_events[0].root_job_id) == (_ROOT_ID, _ROOT_ID)

    # Postgres polling fallback carries the identical lineage fields.
    pg_backend = _stub_backend(rows=[descendant_row])
    pg_handle = _handle_from_backend(pg_backend, row=descendant_row)
    pg_events = [event async for event in pg_handle.progress_stream()]
    assert len(pg_events) == 1
    assert (pg_events[0].parent_id, pg_events[0].root_job_id) == (_ROOT_ID, _ROOT_ID)

    # A legacy child preserves parent_id without guessing root_job_id.
    legacy_events = [
        event
        async for event in _handle_from_backend(
            _stub_backend(rows=[legacy_child_row]), row=legacy_child_row
        ).progress_stream()
    ]
    assert len(legacy_events) == 1
    assert (legacy_events[0].parent_id, legacy_events[0].root_job_id) == (_ROOT_ID, None)

    # A standalone row keeps both fields None and omits them on exclude_none JSON.
    standalone_events = [
        event
        async for event in _handle_from_backend(
            _stub_backend(rows=[standalone_row]), row=standalone_row
        ).progress_stream()
    ]
    assert len(standalone_events) == 1
    assert (standalone_events[0].parent_id, standalone_events[0].root_job_id) == (None, None)
    dumped = json.loads(standalone_events[0].model_dump_json(exclude_none=True))
    assert "parent_id" not in dumped
    assert "root_job_id" not in dumped


async def test_tree_stream_raises_key_error_and_releases_the_pubsub_when_the_root_is_gone() -> None:
    """A root row in neither tier cannot be proven at rest, so the stream says
    so instead of waiting on a tree it cannot observe."""
    backend = _tree_backend(root_rows=[])
    pubsub = _make_pubsub_mock([])
    handle = _tree_handle(backend, pubsub=pubsub)

    with pytest.raises(KeyError):
        async with asyncio.timeout(10):
            async for _ in handle.progress_stream(include_children=True):
                pytest.fail("a missing root row cannot produce an event")

    assert _unsubscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )


class _ParkedPubSub:
    """A pubsub whose channels never speak, with the subscription's open moment
    observable: ``ready`` fires once both channels are subscribed, so a test can
    act on a live stream without sleeping."""

    def __init__(self) -> None:
        self.subscribed: tuple[str, ...] = ()
        self.unsubscribed: list[tuple[str, ...]] = []
        self.aclose_calls = 0
        self.ready = asyncio.Event()
        self._released = asyncio.Event()  # never set: the broker stays silent

    async def subscribe(self, *channels: str) -> None:
        self.subscribed = channels
        self.ready.set()

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message's signature.
    ) -> None:
        await self._released.wait()
        return None

    async def unsubscribe(self, *channels: str) -> None:
        self.unsubscribed.append(channels)

    async def aclose(self) -> None:
        self.aclose_calls += 1


async def test_tree_stream_releases_the_pubsub_when_the_consumer_is_cancelled() -> None:
    """Cancellation is one of the stream's four exits: the subscription is
    released while the stream is parked on a silent channel."""
    backend = _tree_backend(root_rows=[_row_for()])
    pubsub = _ParkedPubSub()
    redis_client = MagicMock(spec=["pubsub"])
    redis_client.pubsub.return_value = pubsub
    handle = _handle_with_client(
        backend, row=_row_for(), redis_client=redis_client, settings=_tree_settings()
    )

    async def _consume() -> None:
        async for _ in handle.progress_stream(include_children=True):
            pass

    task = asyncio.create_task(_consume())
    async with asyncio.timeout(10):
        await pubsub.ready.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert pubsub.subscribed == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )
    assert pubsub.unsubscribed == [pubsub.subscribed]
    assert pubsub.aclose_calls == 1


async def test_tree_stream_without_redis_raises_and_queries_nothing() -> None:
    """Tree mode has no Postgres poll fallback, so it refuses up front rather
    than issuing a descendant query per poll."""
    backend = AsyncMock(spec=Backend)
    handle = _handle_from_backend(backend, row=_row_for(), settings=_tree_settings())

    with pytest.raises(NotImplementedError, match="requires the Redis transport"):
        async for _ in handle.progress_stream(include_children=True):
            pytest.fail("a stream without Redis cannot yield a tree event")

    assert backend.get.await_count == 0
    assert backend.has_active_descendants.await_count == 0


async def test_tree_stream_against_the_in_memory_backend_raises() -> None:
    """The capability gate fires before the Redis gate: a backend with no
    pub/sub is refused even when a Redis client was handed in."""
    backend = InMemoryBackend(clock=FakeClock(_START))
    pubsub = _make_pubsub_mock([])
    handle = _handle_with_client(
        backend, row=_row_for(), redis_client=_tree_redis_client(pubsub), settings=_tree_settings()
    )

    with pytest.raises(NotImplementedError, match="in-memory backend"):
        async for _ in handle.progress_stream(include_children=True):
            pytest.fail("the in-memory backend has no pub/sub to stream")

    assert pubsub.subscribe.await_count == 0  # type: ignore[union-attr] # Why: refused before any subscription.


async def test_tree_admission_drops_a_cross_root_envelope_without_counting_it() -> None:
    """A stranger's envelope costs the tree's tracked-jobs budget nothing, so a
    noisy neighbour can never trip the fail-closed bound."""
    tracker = RootTreeTracker(_ROOT_ID)
    for index in range(1, MAX_TRACKED_TREE_JOBS + 1):
        assert (
            tracker.admit(job_id=UUID(int=index), root_job_id=_ROOT_ID, seq=1, status="running")
            is TreeEnvelopeVerdict.DELIVER
        )
    for _ in range(50):
        assert (
            tracker.admit(job_id=_FOREIGN_ID, root_job_id=_FOREIGN_ID, seq=1, status="running")
            is TreeEnvelopeVerdict.NOT_IN_TREE
        )
    # The tree is exactly full: one more descendant fails closed, which proves
    # the fifty strangers cost the budget nothing.
    with pytest.raises(ProgressTreeTooLargeError):
        tracker.admit(job_id=UUID(int=999_999), root_job_id=_ROOT_ID, seq=1, status="running")


async def test_tree_admission_never_evicts_an_earlier_job_at_the_bound() -> None:
    """At the bound the tracker fails closed and keeps what it already knows:
    evicting the first job would re-deliver its events."""
    tracker = RootTreeTracker(_ROOT_ID)
    first = UUID(int=1)
    assert (
        tracker.admit(job_id=first, root_job_id=_ROOT_ID, seq=4, status="running")
        is TreeEnvelopeVerdict.DELIVER
    )
    for index in range(2, MAX_TRACKED_TREE_JOBS + 1):
        assert (
            tracker.admit(job_id=UUID(int=index), root_job_id=_ROOT_ID, seq=1, status="running")
            is TreeEnvelopeVerdict.DELIVER
        )

    with pytest.raises(ProgressTreeTooLargeError) as info:
        tracker.admit(
            job_id=UUID(int=MAX_TRACKED_TREE_JOBS + 1),
            root_job_id=_ROOT_ID,
            seq=1,
            status="running",
        )

    assert info.value.limit == MAX_TRACKED_TREE_JOBS
    assert info.value.tracked == MAX_TRACKED_TREE_JOBS
    assert (
        tracker.admit(job_id=first, root_job_id=_ROOT_ID, seq=4, status="running")
        is TreeEnvelopeVerdict.DUPLICATE
    )


async def test_tree_admission_accepts_a_legacy_childs_absent_root_only_for_the_root() -> None:
    """A legacy child (parent_id, no root marker) is not in any tree: its
    envelope is dropped rather than guessed into the root's."""
    tracker = RootTreeTracker(_ROOT_ID)
    child = UUID(int=7)
    assert (
        tracker.admit(job_id=child, root_job_id=None, seq=1, status="running")
        is TreeEnvelopeVerdict.NOT_IN_TREE
    )
    assert (
        tracker.admit(job_id=child, root_job_id=str(_ROOT_ID), seq=1, status="running")
        is TreeEnvelopeVerdict.DELIVER
    )


# ── TaskQ.progress_stream: the same transport behind the facade ─────────────


def _taskq_for(backend: Backend, *, redis_client: object | None) -> object:
    from taskq.client._jobs import JobsClient
    from taskq.client._taskq import TaskQ

    client = JobsClient(backend, settings=_tree_settings())
    if redis_client is not None:
        client._redis_client = redis_client  # type: ignore[assignment] # Why: test-only injection of the fake Redis client.
    taskq = TaskQ.__new__(TaskQ)
    taskq._client = client
    taskq._schema = _SCHEMA_LABEL
    taskq._poll_timeout = 30.0
    return taskq


async def test_taskq_progress_stream_unknown_job_raises_key_error() -> None:
    """Tree mode subscribes before its root read, then releases that
    subscription when the read reports that neither tier has the root."""
    from taskq.client._taskq import TaskQ

    order: list[str] = []
    backend = _tree_backend(root_rows=[])
    original_get = backend.get

    async def _get(job_id: JobId) -> JobRow | None:
        order.append("get")
        return await original_get(job_id)

    backend.get = _get
    pubsub = _make_pubsub_mock([])

    async def _subscribe(*channels: str) -> None:
        order.append("subscribe")

    pubsub.subscribe = _subscribe
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    with pytest.raises(KeyError):
        async for _ in taskq.progress_stream(cast(JobId, _ROOT_ID), include_children=True):
            pytest.fail("an unknown job has no progress to stream")

    assert order == ["subscribe", "get"]
    assert _unsubscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )
    assert pubsub.aclose.await_count == 1  # type: ignore[union-attr] # Why: the transport always closes the pubsub it opened.


async def test_taskq_progress_stream_requires_an_open_client() -> None:
    from taskq.client._taskq import TaskQ

    taskq = TaskQ(dsn="postgresql://user:pw@host/db")
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        async for _ in taskq.progress_stream(cast(JobId, _ROOT_ID)):
            pytest.fail("a closed client cannot stream")


async def test_taskq_progress_stream_raises_when_a_pg_row_disappears(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The facade keeps TaskQ.stream's vanished-row contract on PG polling."""
    from taskq.client import _transport
    from taskq.client._taskq import TaskQ

    monkeypatch.setattr(_transport, "PROGRESS_STREAM_PG_POLL_INTERVAL_SECS", 0)
    # One opening snapshot read, then removal on the first poll.
    backend = _stub_backend(rows=[_row_for()])
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=None))
    events: list[ProgressEvent] = []

    with pytest.raises(KeyError) as info:
        async with asyncio.timeout(2):
            async for event in taskq.progress_stream(cast(JobId, _ROOT_ID)):
                events.append(event)

    assert info.value.args == (_ROOT_ID,)
    assert len(events) == 1


@pytest.mark.parametrize(
    "reads_before_removal",
    [0, 1],
    ids=["missing-at-open", "after-opening-snapshot"],
)
async def test_taskq_progress_stream_raises_when_a_redis_row_disappears(
    monkeypatch: pytest.MonkeyPatch,
    reads_before_removal: int,
) -> None:
    """Removal cannot strand the facade's Redis stream or miss an absent id."""
    from taskq.client import _transport
    from taskq.client._taskq import TaskQ

    monkeypatch.setattr(_transport, "PROGRESS_STREAM_POLL_TIMEOUT_SECS", 0)
    backend = _stub_backend(rows=[_row_for() for _ in range(reads_before_removal)])
    pubsub = _make_pubsub_mock([])
    read_message = pubsub.get_message

    async def _read_after_yielding(**kwargs: object) -> dict[str, object] | None:
        # A silent real broker yields to the event loop; an immediately-returning
        # double would starve the test's outer failure timeout instead.
        await asyncio.sleep(0)
        return await read_message(**kwargs)

    pubsub.get_message = _read_after_yielding
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))
    events: list[ProgressEvent] = []

    with pytest.raises(KeyError) as info:
        async with asyncio.timeout(2):
            async for event in taskq.progress_stream(cast(JobId, _ROOT_ID)):
                events.append(event)

    assert info.value.args == (_ROOT_ID,)
    assert len(events) == reads_before_removal
    assert pubsub.aclose.await_count == reads_before_removal  # type: ignore[union-attr] # Why: the pubsub close is the observable resource release.


async def test_taskq_progress_stream_tree_follows_a_rotated_redis_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tree stream moved onto a replacement Redis client re-runs its
    opening read on the resubscribe - deduplicated by the tracker, so no
    event double-delivers - and ends on the replacement's live wire,
    exactly as it would have on the generation it opened on.

    The rotation lands during the first poll-timeout reconciliation, the
    shape of ``reload_credentials`` publishing a replacement handle between
    two reads: no broker error ever surfaces, so only the transport's
    read-leading generation check can follow it.
    """
    from taskq.client import _transport
    from taskq.client._taskq import TaskQ

    monkeypatch.setattr(_transport, "PROGRESS_STREAM_POLL_TIMEOUT_SECS", 0.01)
    backend = _tree_backend(root_rows=[_row_for(_ROOT_ID, status="running", progress_seq=1)])
    original_get = backend.get

    retired_pubsub = _make_pubsub_mock([])  # silent: the stream parks on it
    replacement_pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2, kind="state_change", status="succeeded", terminal=True, job_id=_ROOT_ID
                ),
            }
        ]
    )
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(retired_pubsub)))
    replacement_client = _tree_redis_client(replacement_pubsub)

    get_calls = 0

    async def _get_rotating(job_id: JobId) -> JobRow | None:
        nonlocal get_calls
        get_calls += 1
        if get_calls == 2:
            # The first reconciliation read: the owner publishes the
            # replacement generation here, the way reload_credentials
            # adopts it before draining the retired client.
            owner_client = taskq._client
            assert owner_client is not None  # _taskq_for publishes the JobsClient it built
            owner_client._redis_client = replacement_client  # pyright: ignore[reportPrivateUsage]  # Why: the same field _adopt_redis_client writes on a rotation; the stream must follow it.
        return await original_get(job_id)

    backend.get = _get_rotating

    # The outer timeout is the regression signal: without the read-leading
    # generation check the stream would park on the retired, silent pubsub
    # forever, never seeing the replacement's terminal envelope.
    async with asyncio.timeout(10):
        events = [
            event
            async for event in taskq.progress_stream(cast(JobId, _ROOT_ID), include_children=True)
        ]

    assert [(event.status, event.seq, event.terminal) for event in events] == [
        ("running", 1, False),
        ("succeeded", 2, True),
    ]
    # The retired generation's pubsub is released without an UNSUBSCRIBE (a
    # command would only reconnect its dead pool) and never read again.
    retired_pubsub.subscribe.assert_awaited_once()
    assert retired_pubsub.unsubscribe.await_count == 0  # type: ignore[union-attr] # Why: the retired generation's unsubscribe is deliberately skipped.
    retired_pubsub.aclose.assert_awaited_once()
    # The replacement carries both channels and gets the normal polite exit.
    replacement_pubsub.subscribe.assert_awaited_once()
    assert _subscribed_channels(replacement_pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )
    replacement_pubsub.unsubscribe.assert_awaited_once()
    replacement_pubsub.aclose.assert_awaited_once()


async def test_taskq_progress_stream_single_job_redis_performs_one_opening_read() -> None:
    """Single-job Redis mode reads the job row exactly once on open for both
    existing and missing ids."""
    from taskq.client._taskq import TaskQ

    # Existing live job: one opening read before yielding snapshot and subscribing.
    existing_calls = 0
    existing_backend = AsyncMock(spec=Backend)

    async def _get_existing(job_id: JobId) -> JobRow | None:
        nonlocal existing_calls
        existing_calls += 1
        return _row_for(job_id, status="running", progress_seq=2)

    existing_backend.get = _get_existing
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=3, kind="state_change", status="succeeded", terminal=True, job_id=_ROOT_ID
                ),
            }
        ]
    )
    taskq = cast(TaskQ, _taskq_for(existing_backend, redis_client=_tree_redis_client(pubsub)))
    events = [event async for event in taskq.progress_stream(cast(JobId, _ROOT_ID))]
    assert [event.seq for event in events] == [2, 3]
    assert existing_calls == 1

    # Missing job: prompt KeyError on a single read with zero pubsub subscriptions.
    missing_calls = 0
    missing_backend = AsyncMock(spec=Backend)

    async def _get_missing(job_id: JobId) -> JobRow | None:
        nonlocal missing_calls
        missing_calls += 1
        return None

    missing_backend.get = _get_missing
    missing_pubsub = _make_pubsub_mock([])
    missing_taskq = cast(
        TaskQ, _taskq_for(missing_backend, redis_client=_tree_redis_client(missing_pubsub))
    )
    with pytest.raises(KeyError) as info:
        async for _ in missing_taskq.progress_stream(cast(JobId, _ROOT_ID)):
            pytest.fail("missing job cannot yield")

    assert info.value.args == (_ROOT_ID,)
    assert missing_calls == 1
    assert missing_pubsub.subscribe.await_count == 0  # type: ignore[union-attr] # Why: missing single-job check fails before subscribing.


@pytest.mark.parametrize(
    "raw_root_id",
    [str(_ROOT_ID).upper(), _ROOT_ID.hex],
    ids=["uppercase", "hyphenless"],
)
async def test_taskq_progress_stream_normalizes_non_canonical_uuid_strings(
    raw_root_id: str,
) -> None:
    """Uppercase or hyphenless UUID strings passed to the facade are narrowed
    once to canonical lowercase UUIDs for channels, tracker, and liveness."""
    from taskq.client._taskq import TaskQ

    seen_get_ids: list[JobId] = []
    seen_liveness_ids: list[JobId] = []
    backend = _tree_backend(
        root_rows=[_row_for(_ROOT_ID, status="running", progress_seq=1)],
        active_descendants=[False],
    )
    original_get = backend.get

    async def _recording_get(job_id: JobId) -> JobRow | None:
        seen_get_ids.append(job_id)
        return await original_get(job_id)

    async def _recording_liveness(root_job_id: JobId) -> bool:
        seen_liveness_ids.append(root_job_id)
        return False

    backend.get = _recording_get
    backend.has_active_descendants = AsyncMock(side_effect=_recording_liveness)
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
        ]
    )
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    async with asyncio.timeout(10):
        events = [
            event
            async for event in taskq.progress_stream(
                cast(JobId, raw_root_id), include_children=True
            )
        ]

    assert [(event.job_id, event.seq, event.terminal) for event in events] == [
        (_ROOT_ID, 1, False),
        (_CHILD_ID, 1, False),
        (_ROOT_ID, 2, True),
    ]
    assert _subscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )
    assert seen_get_ids == [_ROOT_ID]
    assert seen_liveness_ids == [_ROOT_ID]


async def test_taskq_progress_stream_rejects_invalid_uuid_string() -> None:
    """An unparseable job id string fails fast with ValueError before any I/O."""
    from taskq.client._taskq import TaskQ

    backend = AsyncMock(spec=Backend)
    pubsub = _make_pubsub_mock([])
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    with pytest.raises(ValueError):
        async for _ in taskq.progress_stream(cast(JobId, "not-a-uuid"), include_children=True):
            pytest.fail("invalid job id cannot stream")

    assert backend.get.await_count == 0
    assert pubsub.subscribe.await_count == 0  # type: ignore[union-attr] # Why: invalid id fails before subscribing.


async def test_taskq_progress_stream_streams_the_root_tree() -> None:
    """The facade reaches the same dual-channel tree transport the handle uses."""
    from taskq.client._taskq import TaskQ

    backend = _tree_backend(root_rows=[_row_for()], active_descendants=[False])
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=1, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
                ),
            },
            {
                "type": "message",
                "data": _progress_event_bytes(
                    seq=2,
                    kind="state_change",
                    status="succeeded",
                    terminal=True,
                    job_id=_ROOT_ID,
                ),
            },
        ]
    )
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    async with asyncio.timeout(10):
        events = [
            event
            async for event in taskq.progress_stream(cast(JobId, _ROOT_ID), include_children=True)
        ]

    assert [(event.job_id, event.seq) for event in events] == [
        (_ROOT_ID, 0),
        (_CHILD_ID, 1),
        (_ROOT_ID, 2),
    ]
    assert events[0].kind == "state_change"
    assert _subscribed_channels(pubsub) == (
        progress_channel(_SCHEMA_LABEL, _ROOT_ID),
        progress_root_channel(_SCHEMA_LABEL, _ROOT_ID),
    )


async def test_taskq_progress_stream_opens_with_the_row_even_when_it_carries_nothing() -> None:
    """A caller holding only a job id gets the row as the first event, the same
    contract ``TaskQ.stream`` keeps - it has no prior state to dedup against."""
    from taskq.client._taskq import TaskQ

    backend = _tree_backend(root_rows=[_row_for(status="pending", progress_seq=0)])
    pubsub = _make_pubsub_mock([])
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    events: list[ProgressEvent] = []
    async with asyncio.timeout(10):
        async with contextlib.aclosing(taskq.progress_stream(cast(JobId, _ROOT_ID))) as feed:
            async for event in feed:
                events.append(event)
                break

    assert [(event.job_id, event.status, event.seq, event.kind) for event in events] == [
        (_ROOT_ID, "pending", 0, "state_change")
    ]


async def test_taskq_progress_stream_replays_the_live_row_before_the_tail() -> None:
    """A single-job stream opens with the row as it stands - the same snapshot
    contract ``TaskQ.stream`` documents."""
    from taskq.client._taskq import TaskQ

    backend = _tree_backend(root_rows=[_row_for(progress_seq=3)])
    pubsub = _make_pubsub_mock(
        [
            {
                "type": "message",
                "data": _progress_event_bytes(seq=4, kind="progress", job_id=_ROOT_ID),
            }
        ]
    )
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    events: list[ProgressEvent] = []
    async with asyncio.timeout(10):
        async with contextlib.aclosing(taskq.progress_stream(cast(JobId, _ROOT_ID))) as feed:
            async for event in feed:
                events.append(event)
                if len(events) == 2:
                    break

    assert [event.seq for event in events] == [3, 4]
    assert _subscribed_channels(pubsub) == (progress_channel(_SCHEMA_LABEL, _ROOT_ID),)


async def test_tree_stream_skips_subscribe_control_acks_without_premature_close() -> None:
    """Subscribe control acks sitting ahead of live child events must not look
    like a poll timeout and trigger premature liveness reconciliation.

    Models redis-py's actual get_message semantics: passing
    ignore_subscribe_messages=True returns None immediately on each control ack,
    which would run on_timeout -> has_active_descendants while the child's
    published frames are still arriving behind the acks.
    """
    from taskq.client._taskq import TaskQ

    backend = _tree_backend(
        root_rows=[_row_for(_ROOT_ID, status="succeeded", progress_seq=1)],
        active_descendants=[True, False],
    )
    queue: list[dict[str, object] | None] = [
        {"type": "subscribe", "channel": b"root", "data": 1},
        {"type": "subscribe", "channel": b"root:tree", "data": 2},
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=1, kind="progress", job_id=_CHILD_ID, root_job_id=_ROOT_ID
            ),
        },
        {
            "type": "message",
            "data": _progress_event_bytes(
                seq=2,
                kind="state_change",
                status="succeeded",
                terminal=True,
                job_id=_CHILD_ID,
                root_job_id=_ROOT_ID,
            ),
        },
    ]
    pubsub = _make_pubsub_mock([])

    async def _redis_py_get_message(
        *,
        ignore_subscribe_messages: bool = False,
        timeout: float = 0.0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message(timeout=...) signature.
    ) -> dict[str, object] | None:
        if not queue:
            return None
        # Non-blocking drain (timeout=0.0) models frames still in flight over
        # the broker socket when a premature close drains immediately.
        if timeout == 0.0 and queue[0] is not None and queue[0].get("type") == "message":
            return None
        msg = queue.pop(0)
        if ignore_subscribe_messages and msg is not None and msg.get("type") == "subscribe":
            return None
        return msg

    pubsub.get_message = _redis_py_get_message
    taskq = cast(TaskQ, _taskq_for(backend, redis_client=_tree_redis_client(pubsub)))

    async with asyncio.timeout(5):
        events = [
            event
            async for event in taskq.progress_stream(cast(JobId, _ROOT_ID), include_children=True)
        ]

    child_events = [event for event in events if event.job_id == _CHILD_ID]
    assert any(event.kind == "progress" for event in child_events)
    assert child_events[-1].status == "succeeded"
    assert child_events[-1].terminal is True
