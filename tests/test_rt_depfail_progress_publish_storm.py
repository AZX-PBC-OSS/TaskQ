"""Progress-publish failure emission and task lifetime under Redis death.

The bounded-never-raise contract of the publish helpers is pinned elsewhere
(tests/test_progress_publish.py). This file covers the two sides of a
sustained Redis death: the failure-emission VOLUME - one WARNING per publish
attempt forever is a log storm - and the fire-and-forget publish task's
lifetime, every round trip is bounded by ``_PUBLISH_TIMEOUT_S`` even against
a black-holed Redis, so the pending task set drains instead of parking.
"""

import asyncio
from datetime import UTC, datetime
from time import monotonic
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
import structlog
import structlog.testing

import taskq.progress._publish as publish_mod
from taskq._ids import new_job_id, new_uuid
from taskq.constants import progress_channel, progress_global_channel
from taskq.progress._buffer import _ProgressBuffer
from taskq.progress._publish import _publish_event_channels
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from tests._progress_context import make_progress_context

_JOB_ID = new_job_id()
_ATTEMPTS = 25


class _DeadPipeline:
    """Pipeline double whose execute round trip fails like a dead Redis."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    def publish(self, channel: str, payload: str) -> None:
        return None

    async def execute(self) -> list[int]:
        raise self._error

    async def __aenter__(self) -> "_DeadPipeline":
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


class _HangingPipeline:
    """Pipeline whose execute reply never arrives."""

    def __init__(self) -> None:
        self.execute_started = asyncio.Event()
        self.closed = asyncio.Event()

    def publish(self, channel: str, payload: str) -> None:
        return None

    async def execute(self) -> list[int]:
        self.execute_started.set()
        await asyncio.sleep(3600)
        return []

    async def __aenter__(self) -> "_HangingPipeline":
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.closed.set()


class _HangingPipelineRedisClient:
    def __init__(self) -> None:
        self.pipe = _HangingPipeline()
        self.pipeline_kwargs: dict[str, object] = {}

    def pipeline(self, **kwargs: object) -> _HangingPipeline:
        self.pipeline_kwargs = dict(kwargs)
        return self.pipe


class _DeadRedisClient:
    """Client double whose every publish round trip raises immediately -
    the sustained-outage shape with no timeout wait to slow the test."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    async def publish(self, channel: str, payload: str) -> int:
        raise self._error

    def pipeline(self, **kwargs: object) -> _DeadPipeline:
        return _DeadPipeline(self._error)


def _settings() -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"TASKQ_SCHEMA_NAME": "taskq_rt", "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false"}
    )


async def _tick_single_channel_publishes(client: object) -> None:
    """One sustained-outage window against the single-channel path: every
    progress tick attempts a publish and every round trip fails."""
    channels = [("per_job", progress_channel("taskq_rt", _JOB_ID))]
    for seq in range(_ATTEMPTS):
        await _publish_event_channels(
            client,  # type: ignore[arg-type]  # Why: duck-typed double standing in for redis.asyncio.Redis at the publish seam
            channels,
            '{"v": 1}',
            job_id=_JOB_ID,
            actor="rt_actor",
            seq=seq,
        )


async def _tick_pipelined_publishes(client: object) -> None:
    """The same sustained window against the pipelined path."""
    channels = [
        ("per_job", progress_channel("taskq_rt", _JOB_ID)),
        ("global", progress_global_channel("taskq_rt")),
    ]
    for seq in range(_ATTEMPTS):
        await _publish_event_channels(
            client,  # type: ignore[arg-type]  # Why: duck-typed double standing in for redis.asyncio.Redis at the pipeline seam
            channels,
            '{"v": 1}',
            job_id=_JOB_ID,
            actor="rt_actor",
            seq=seq,
        )


@pytest.mark.parametrize("path", ["single", "pipelined"])
async def test_publish_failure_log_emission_is_bounded_under_sustained_outage(
    path: str,
) -> None:
    """Under sustained Redis death the failure WARNING must be rate-limited:
    the first failure reports the outage, subsequent failures inside a
    window are counted (the OTel counter aggregates every attempt) but must
    not emit one warning line per publish attempt forever - the same
    window-gated emission the registry applies to heal failures
    (``_keyed_reservation_heal_failure_logged``)."""
    error = ConnectionError("redis dead")
    client = _DeadRedisClient(error)

    with structlog.testing.capture_logs() as captured:
        if path == "single":
            await _tick_single_channel_publishes(client)
        else:
            await _tick_pipelined_publishes(client)

    failure_warnings = [
        e
        for e in captured
        if e.get("event") == "progress-publish-failure" and e.get("log_level") == "warning"
    ]
    assert len(failure_warnings) <= 2, (
        "sustained Redis death must not emit one progress-publish-failure "
        f"warning per publish attempt forever ({_ATTEMPTS} back-to-back failed "
        f"attempts emitted {len(failure_warnings)} warning lines). The outage "
        "must be reported once and remain observable through the counter, "
        "mirroring the registry's window-gated heal-failure emission."
    )


async def test_pipelined_publish_timeout_closes_the_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A black-holed pipelined execute obeys the same round-trip bound as a
    direct publish, and timeout unwinds the pipeline instead of retaining it."""
    client = _HangingPipelineRedisClient()
    monkeypatch.setattr(publish_mod, "_PUBLISH_TIMEOUT_S", 0.05)
    channels = [
        ("per_job", progress_channel("taskq_rt", _JOB_ID)),
        ("global", progress_global_channel("taskq_rt")),
    ]

    with structlog.testing.capture_logs():
        async with asyncio.timeout(1.0):
            await _publish_event_channels(
                client,  # type: ignore[arg-type]  # Why: duck-typed double standing in for redis.asyncio.Redis at the pipeline seam
                channels,
                '{"v": 1}',
                job_id=_JOB_ID,
                actor="rt_actor",
                seq=1,
            )

    assert client.pipe.execute_started.is_set()
    assert client.pipe.closed.is_set()
    assert client.pipeline_kwargs == {"transaction": False}


async def test_publish_task_lifetime_bounded_under_hanging_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A black-holed Redis (publish accepted, no reply, no FIN) must not park
    the fire-and-forget progress publish task: every round trip is bounded by
    ``_PUBLISH_TIMEOUT_S``, so the spawned task completes and drains out of
    ``_pending_publish_tasks`` within the bound."""

    async def _hanging_publish(channel: str, payload: str) -> int:
        await asyncio.sleep(3600)
        return 1

    client = AsyncMock()
    client.publish.side_effect = _hanging_publish
    monkeypatch.setattr(publish_mod, "_PUBLISH_TIMEOUT_S", 0.2)

    clock = FakeClock(datetime(2026, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    buffers: dict[UUID, _ProgressBuffer] = {
        _JOB_ID: _ProgressBuffer(job_id=_JOB_ID, base_seq=0, attempt=1)
    }
    pending: set[asyncio.Task[None]] = set()

    ctx = make_progress_context(
        buffers,
        _JOB_ID,
        worker_id=new_uuid(),
        backend=backend,
        settings=_settings(),
        redis_client=client,
        pending_publish_tasks=pending,
    )

    t0 = monotonic()
    await ctx.progress(step=1)
    assert len(pending) == 1, "ctx.progress must spawn the publish task fire-and-forget"

    await wait_for_condition(
        lambda: not pending,
        timeout=5.0,
        description=(
            "the black-holed publish task never drained from pending_publish_tasks "
            "within the round-trip bound"
        ),
    )
    elapsed = monotonic() - t0
    assert not pending, (
        "a black-holed Redis must not park the fire-and-forget progress publish "
        "task - the round trip is bounded by _PUBLISH_TIMEOUT_S and the task must "
        f"drain from pending_publish_tasks within that bound; still pending after "
        f"{elapsed:.2f}s"
    )
    assert elapsed < 1.0, (
        # Derived bound: the publish task's own bound is the monkeypatched
        # _PUBLISH_TIMEOUT_S=0.2; the drain-wait above polls until it lands,
        # so elapsed is that bound plus poll granularity. 1.0 s is 5x the
        # bound - scheduling slack only; the unbounded shape never drained.
        "the publish task must complete within the bound plus scheduling slack, "
        "not anywhere near the unbounded hang it was given"
    )
