"""A retry the deadline refuses is a terminal failure and is reported as one.

``decide_after_failure`` can answer Retry while the row's
``schedule_to_close`` lies before the next dispatch: the retry write then
lands the row ``failed`` with ``DeadlineExceeded`` (the backend's deadline
arm, in SQL and in the in-memory twin). That is as terminal as an
exhausted budget - the ``job-failed`` ERROR line, the ``on_retry_exhausted``
hook and the ``ErrorReporter`` are exactly the signals an operator has for
a dead job, and every terminal failure emits each of them once.

The same holds for the other deferral shapes the write can terminalise:
an actor-requested snooze, a reservation denial and a RetryAfter all
reach the same deadline (or budget) arm of their write, and the
consumer reports each one through the shared terminal-failure report
with the same required fields.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
import structlog.testing
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from structlog.typing import EventDict

import taskq.obs as obs_mod
from taskq._ids import new_job_id
from taskq.backend._protocol import EnqueueArgs, JobRow
from taskq.exceptions import ReservationUnavailable, RetryAfter, Snooze
from taskq.retry import RetryKind, RetryPolicy
from taskq.testing.actor import EmptyPayload, StubActorConfig
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.otel import (
    ListSpanExporter,
    counter_data_points,
    setup_meter,
    setup_tracer,
)
from taskq.worker._consumer import consume_one_job

_START = datetime(2026, 1, 1, tzinfo=UTC)
_ACTOR = "deadline_actor"


class _ActorBoomError(RuntimeError):
    pass


class _Recorder:
    """Records the hook and the reporter, the way an alerting adapter would."""

    def __init__(self) -> None:
        self.exhausted: list[tuple[JobRow, BaseException]] = []
        self.reported: list[tuple[JobRow, BaseException]] = []

    async def on_retry_exhausted(self, job: JobRow, exc: BaseException) -> None:
        self.exhausted.append((job, exc))

    async def report(self, job: JobRow, exception: BaseException) -> None:
        self.reported.append((job, exception))


async def _running_job(
    backend: InMemoryBackend,
    *,
    schedule_to_close: datetime | None = None,
    start_to_close: timedelta | None = None,
    max_attempts: int = 5,
    retry_kind: RetryKind = "transient",
) -> tuple[JobRow, UUID]:
    backend.register_actor_config(actor=_ACTOR)
    args = EnqueueArgs(
        id=new_job_id(),
        actor=_ACTOR,
        queue="default",
        payload={},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=_START,
        schedule_to_close=schedule_to_close,
        start_to_close=start_to_close,
    )
    await backend.enqueue(args)
    worker_id = backend._worker_id  # type: ignore[reportPrivateUsage]  # Why: test-only; the runner's own dispatch uses the same worker id.
    dispatched = await backend.dispatch_batch(
        worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert len(dispatched) == 1
    return dispatched[0], worker_id


async def _running_job_under_a_deadline(
    backend: InMemoryBackend, *, deadline: timedelta
) -> tuple[JobRow, UUID]:
    return await _running_job(backend, schedule_to_close=_START + deadline)


async def _raising_actor(job_row: object, ctx: object) -> object:
    raise _ActorBoomError("actor failed")


def _events(captured: list[EventDict], name: str) -> list[EventDict]:
    return [e for e in captured if e.get("event") == name]


def _consumer_state_changes(captured: list[EventDict], to_state: str) -> list[EventDict]:
    """The consumer's own ``state-change`` announcements, at INFO level.

    The backend twin logs the same transition at DEBUG beside the
    consumer's announcement; only the consumer's carries the reporting
    contract fields (``retryable`` and friends).
    """
    return [
        e
        for e in captured
        if e.get("event") == "state-change"
        and e.get("to_state") == to_state
        and e.get("log_level") == "info"
    ]


def _assert_terminal_span(exporter: ListSpanExporter, error_class: str) -> None:
    (event,) = exporter.events_on("test-span", "lifecycle.failed")
    assert event.attributes is not None
    assert event.attributes["from_state"] == "running"
    assert event.attributes["to_state"] == "failed"
    assert event.attributes["error_class"] == error_class


def _timeout_points(reader: InMemoryMetricReader) -> list[tuple[int, dict[str, object]]]:
    return [
        (int(point.value), dict(point.attributes or {}))
        for point in counter_data_points(reader, "taskq.jobs.timeouts")
    ]


async def _consume(
    backend: InMemoryBackend, job: JobRow, worker_id: UUID, recorder: _Recorder
) -> tuple[str, list[EventDict]]:
    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_raising_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(base=timedelta(minutes=5), jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )
    return outcome, captured


async def test_a_retry_refused_by_the_deadline_is_reported_as_a_terminal_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The retry decision says Retry; the row's deadline says no. The job
    ends ``failed`` with ``DeadlineExceeded``, and every terminal-failure
    signal fires exactly once for it, with the terminal classification on
    the state change and ``retryable=False``: there is no retry after the
    write refused one."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))
    job, worker_id = await _running_job_under_a_deadline(backend, deadline=timedelta(minutes=1))
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"):
        outcome, captured = await _consume(backend, job, worker_id, recorder)

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "DeadlineExceeded", (
        "fixture broken: the retry write must be the one the deadline refuses"
    )

    failed = _events(captured, "job-failed")
    assert len(failed) == 1, (
        f"exactly one job-failed line per terminal failure; got {len(failed)} - the "
        "deadline arm of the retry branch terminates the job without reporting it"
    )
    assert failed[0]["log_level"] == "error"
    assert failed[0]["cause"] == "DeadlineExceeded"
    assert failed[0]["error_class"] == _ActorBoomError.__name__

    assert [(r.id, r.status, type(exc)) for r, exc in recorder.exhausted] == [
        (job.id, "failed", _ActorBoomError)
    ], "on_retry_exhausted must fire once with the final row"
    assert [(r.id, r.status, type(exc)) for r, exc in recorder.reported] == [
        (job.id, "failed", _ActorBoomError)
    ], "the ErrorReporter must see the terminal failure"

    # The consumer's own state-change announcement carries the terminal
    # classification and the locked retryable=False; the backend twin
    # logs its own row transition beside it at DEBUG.
    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["from_state"] == "running"
    assert state_change["cause"] == "DeadlineExceeded"
    assert state_change["retryable"] is False
    transitions = {
        (e["from_state"], e["to_state"]) for e in captured if e.get("kind") == "state_change"
    }
    assert transitions == {("running", "failed")}, (
        "the announced transition must be the one the row took"
    )

    failed_events = exporter.events_on("test-span", "lifecycle.failed")
    assert len(failed_events) == 1, "exactly one lifecycle.failed span event per terminal failure"
    attrs = failed_events[0].attributes
    assert attrs is not None
    # The span names the deadline class when the write refused a retry:
    # that refusal, not the actor's exception, is what ended the job. The
    # concrete exception class still rides ``job-failed``.
    assert attrs["error_class"] == "DeadlineExceeded"


async def test_a_retry_the_deadline_allows_stays_a_retry() -> None:
    """The same shape with room before the deadline: scheduled, and none
    of the terminal-failure signals fire."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))
    job, worker_id = await _running_job_under_a_deadline(backend, deadline=timedelta(hours=1))
    recorder = _Recorder()

    outcome, captured = await _consume(backend, job, worker_id, recorder)

    assert outcome == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.status == "scheduled"
    assert _events(captured, "job-failed") == []
    assert recorder.exhausted == [] and recorder.reported == []
    transitions = {
        (e["from_state"], e["to_state"]) for e in captured if e.get("kind") == "state_change"
    }
    assert transitions == {("running", "scheduled")}


async def test_a_snooze_past_the_deadline_reports_the_terminal_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An actor snooze the row's ``schedule_to_close`` cannot honour lands
    the job ``failed``: the report carries the deferral counter on
    ``job-failed`` only, no error text (the failure is synthesized, not
    raised by actor code), and the terminal classification on both logs."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))

    async def snoozing_actor(job_row: object, ctx: object) -> object:
        raise Snooze(timedelta(minutes=10))

    job, worker_id = await _running_job(
        backend, schedule_to_close=_START + timedelta(minutes=1), retry_kind="indefinite"
    )
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    metric_reader = setup_meter(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"), structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=snoozing_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(kind="indefinite", jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "DeadlineExceeded"

    (failed,) = _events(captured, "job-failed")
    assert failed["log_level"] == "error"
    assert failed["cause"] == "DeadlineExceeded"
    assert failed["error_class"] == "DeadlineExceeded"
    assert failed["snooze_count"] == row.snooze_count
    assert "error_message" not in failed and "error_traceback" not in failed

    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["cause"] == "DeadlineExceeded"
    assert state_change["retryable"] is False
    assert "snooze_count" not in state_change, "the deferral counter rides job-failed only"

    assert [(r.id, r.status, type(exc)) for r, exc in recorder.exhausted] == [
        (job.id, "failed", TimeoutError)
    ]
    assert [(r.id, r.status, type(exc)) for r, exc in recorder.reported] == [
        (job.id, "failed", TimeoutError)
    ]
    _assert_terminal_span(exporter, "DeadlineExceeded")
    assert _timeout_points(metric_reader) == [(1, {"actor": _ACTOR, "kind": "schedule_to_close"})]


async def test_a_reservation_denial_past_the_deadline_names_the_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job starved out by a full reservation bucket until its
    ``schedule_to_close`` passes dies ``failed`` with the denying bucket
    named on both the state change and ``job-failed``."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))

    async def denied_actor(job_row: object, ctx: object) -> object:
        raise ReservationUnavailable("shard-a", timedelta(minutes=10))

    job, worker_id = await _running_job(
        backend, schedule_to_close=_START + timedelta(milliseconds=500), retry_kind="indefinite"
    )
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    metric_reader = setup_meter(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"), structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=denied_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(kind="indefinite", jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "DeadlineExceeded"

    (failed,) = _events(captured, "job-failed")
    assert failed["log_level"] == "error"
    assert failed["cause"] == "DeadlineExceeded"
    assert failed["error_class"] == "DeadlineExceeded"
    assert failed["bucket_name"] == "shard-a"
    assert "error_message" not in failed and "error_traceback" not in failed

    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["cause"] == "DeadlineExceeded"
    assert state_change["retryable"] is False
    assert state_change["bucket_name"] == "shard-a"

    assert [(r.id, r.status, type(exc)) for r, exc in recorder.exhausted] == [
        (job.id, "failed", TimeoutError)
    ]
    assert [(r.id, r.status, type(exc)) for r, exc in recorder.reported] == [
        (job.id, "failed", TimeoutError)
    ]
    _assert_terminal_span(exporter, "DeadlineExceeded")
    assert _timeout_points(metric_reader) == [(1, {"actor": _ACTOR, "kind": "schedule_to_close"})]


@pytest.mark.parametrize("consume_budget", [True, False], ids=["consuming", "non_consuming"])
async def test_a_retry_after_past_the_deadline_reports_the_budget_and_cause(
    monkeypatch: pytest.MonkeyPatch, consume_budget: bool
) -> None:
    """A RetryAfter the row's ``schedule_to_close`` cannot honour lands the
    job ``failed`` with ``DeadlineExceeded``, preserves either budget flag on
    both logs, and emits the terminal classification on both."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))

    async def deferring_actor(job_row: object, ctx: object) -> object:
        raise RetryAfter(timedelta(minutes=10), consume_budget=consume_budget)

    job, worker_id = await _running_job(backend, schedule_to_close=_START + timedelta(minutes=1))
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    metric_reader = setup_meter(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"), structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=deferring_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(base=timedelta(minutes=5), jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "DeadlineExceeded"

    (failed,) = _events(captured, "job-failed")
    assert failed["log_level"] == "error"
    assert failed["cause"] == "DeadlineExceeded"
    assert failed["error_class"] == "DeadlineExceeded"
    assert failed["consume_budget"] is consume_budget
    assert "error_message" not in failed and "error_traceback" not in failed

    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["cause"] == "DeadlineExceeded"
    assert state_change["retryable"] is False
    assert state_change["consume_budget"] is consume_budget

    assert [(r.id, r.status, type(exc)) for r, exc in recorder.exhausted] == [
        (job.id, "failed", TimeoutError)
    ]
    assert [(r.id, r.status, type(exc)) for r, exc in recorder.reported] == [
        (job.id, "failed", TimeoutError)
    ]
    _assert_terminal_span(exporter, "DeadlineExceeded")
    assert _timeout_points(metric_reader) == [(1, {"actor": _ACTOR, "kind": "schedule_to_close"})]


async def test_a_retry_after_exhausting_the_budget_reports_max_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A consuming RetryAfter on a job already at its attempt ceiling dies
    ``failed`` with ``MaxAttemptsExceeded`` on both logs, the budget flag
    on both, and the same once-only hook and reporter signals."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))

    async def deferring_actor(job_row: object, ctx: object) -> object:
        raise RetryAfter(timedelta(seconds=0), consume_budget=True)

    job, worker_id = await _running_job(
        backend, schedule_to_close=_START + timedelta(hours=1), max_attempts=1
    )
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    metric_reader = setup_meter(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"), structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=deferring_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(base=timedelta(minutes=5), jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "MaxAttemptsExceeded"

    (failed,) = _events(captured, "job-failed")
    assert failed["log_level"] == "error"
    assert failed["cause"] == "MaxAttemptsExceeded"
    assert failed["error_class"] == "MaxAttemptsExceeded"
    assert failed["consume_budget"] is True
    assert "error_message" not in failed and "error_traceback" not in failed

    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["cause"] == "MaxAttemptsExceeded"
    assert state_change["retryable"] is False
    assert state_change["consume_budget"] is True

    assert [(r.id, r.status, type(exc)) for r, exc in recorder.exhausted] == [
        (job.id, "failed", RuntimeError)
    ]
    assert [(r.id, r.status, type(exc)) for r, exc in recorder.reported] == [
        (job.id, "failed", RuntimeError)
    ]
    _assert_terminal_span(exporter, "MaxAttemptsExceeded")
    assert _timeout_points(metric_reader) == []


async def test_a_start_to_close_timeout_refused_by_the_deadline_is_reported_as_terminal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The machinery's ``start_to_close`` deadline cancels the actor, the
    retry decision says Retry, and the row's ``schedule_to_close`` refuses
    the write: the job dies ``failed`` with the deadline classification on
    both logs, the concrete ``TimeoutError`` class preserved on
    ``job-failed``, and each terminal signal emitted exactly once."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))

    async def blocked_actor(job_row: object, ctx: object) -> object:
        await asyncio.Event().wait()

    job, worker_id = await _running_job(
        backend,
        schedule_to_close=_START + timedelta(seconds=1),
        start_to_close=timedelta(milliseconds=100),
    )
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"), structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=blocked_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(base=timedelta(minutes=5), jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "DeadlineExceeded", (
        "fixture broken: the retry write must be the one the deadline refuses"
    )

    (failed,) = _events(captured, "job-failed")
    assert failed["log_level"] == "error"
    assert failed["cause"] == "DeadlineExceeded"
    assert failed["error_class"] == "TimeoutError"
    assert "error_message" in failed and "error_traceback" in failed

    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["from_state"] == "running"
    assert state_change["cause"] == "DeadlineExceeded"
    assert state_change["retryable"] is False

    failed_events = exporter.events_on("test-span", "lifecycle.failed")
    assert len(failed_events) == 1, "exactly one lifecycle.failed span event per terminal failure"
    attrs = failed_events[0].attributes
    assert attrs is not None
    assert attrs["error_class"] == "DeadlineExceeded"

    assert [(r.id, r.status) for r, _ in recorder.exhausted] == [(job.id, "failed")]
    assert all(isinstance(exc, TimeoutError) for _, exc in recorder.exhausted), (
        "the hook sees the exception that ended the attempt, the machinery's timeout"
    )
    assert [(r.id, r.status) for r, _ in recorder.reported] == [(job.id, "failed")]
    assert all(isinstance(exc, TimeoutError) for _, exc in recorder.reported)


async def test_a_start_to_close_timeout_exhausting_the_attempts_reports_the_timeout_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The machinery's ``start_to_close`` deadline cancels the actor on its
    last attempt: the Fail decision, not the write's deadline arm, ends the
    job. Every signal names the public ``TimeoutError`` class; the private
    marker that routed the expiry never reaches the audit trail."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))

    async def blocked_actor(job_row: object, ctx: object) -> object:
        await asyncio.Event().wait()

    job, worker_id = await _running_job(
        backend,
        schedule_to_close=_START + timedelta(hours=1),
        start_to_close=timedelta(milliseconds=100),
        max_attempts=1,
    )
    recorder = _Recorder()
    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    with tracer.start_as_current_span("test-span"), structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=blocked_actor,
            actor_config=StubActorConfig(
                retry=RetryPolicy(base=timedelta(minutes=5), jitter=0.0),
                on_retry_exhausted=recorder.on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            error_reporter=recorder,
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed" and row.error_class == "TimeoutError", (
        "fixture broken: the Fail decision must end the job, not the deadline arm"
    )

    (failed,) = _events(captured, "job-failed")
    assert failed["log_level"] == "error"
    assert failed["error_class"] == "TimeoutError"
    assert failed["cause"] == "TimeoutError"
    assert "error_message" in failed and "error_traceback" in failed

    (state_change,) = _consumer_state_changes(captured, "failed")
    assert state_change["from_state"] == "running"
    assert state_change["cause"] == "TimeoutError"
    assert state_change["retryable"] is False

    _assert_terminal_span(exporter, "TimeoutError")
    assert [(r.id, r.status) for r, _ in recorder.exhausted] == [(job.id, "failed")]
    assert [(r.id, r.status) for r, _ in recorder.reported] == [(job.id, "failed")]
