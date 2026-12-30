"""A terminal write that hits a transient infrastructure error is retried.

A sub-second Postgres blip during the one statement that records a job's
outcome must not cost the fleet a full at-least-once re-execution (or,
before the lease is disowned, a stranded row). The consumer retries the
pool-path terminal writes a bounded number of times with backoff, and only then
reports the write as failed. Fence outcomes are not retried: a write that
matched nothing is an answer, not an outage.

A write can also commit and lose its acknowledgement (the socket dies after
the server processed the statement). Its retry then fences out against the
moved row, and the read-back predicates in ``taskq.worker._terminal_ack_recovery``
recognise the committed outcome so the success-side work of a job that
actually landed is not skipped.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any
from uuid import UUID

import pytest
import structlog.testing
from structlog.typing import EventDict

from taskq._ids import new_job_id, new_uuid
from taskq._json import sanitize_surrogates
from taskq.backend._protocol import (
    CancelPhase,
    EnqueueArgs,
    ErrorInfo,
    JobId,
    JobRow,
    RetryKind,
    SnoozeOutcome,
)
from taskq.backend._sql_fragments import DEADLINE_EXCEEDED_MESSAGE
from taskq.constants import (
    CANCEL_ORIGIN_COOPERATIVE,
    CANCEL_ORIGIN_FORCED,
    CANCEL_ORIGIN_UNREQUESTED,
)
from taskq.exceptions import ReservationUnavailable, RetryAfter, Snooze
from taskq.retry import RetryPolicy, safe_mark_failed_or_retry
from taskq.settings import WorkerSettings
from taskq.testing.actor import EmptyPayload, StubActorConfig
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row
from taskq.worker._consumer import consume_one_job
from taskq.worker._handlers import AttemptOutcome, _terminal_write_with_retry
from taskq.worker._terminal_ack_recovery import (
    AckRecovery,
    cancelled_ack_recovery,
    failed_ack_recovery,
    interrupted_ack_recovery,
    retry_ack_recovery,
    retry_after_ack_recovery,
    snoozed_ack_recovery,
    succeeded_ack_recovery,
)
from taskq.worker.shutdown import ShutdownPhase
from tests._state_change_redis import RecordingStateChangeRedis

_START = datetime(2026, 1, 1, tzinfo=UTC)
_ACTOR = "blip_actor"
_WRITE_WORKER = new_uuid()


class _BlippingBackend(InMemoryBackend):
    """In-memory twin whose terminal writes fail with an infra error the
    first *failures* times they are called, then behave normally - the
    connection-reset-then-recovered shape of a Postgres hiccup."""

    def __init__(self, *, failures: int, clock: FakeClock) -> None:
        super().__init__(clock=clock)
        self._failures_left = failures
        self.write_calls = 0

    def _maybe_blip(self) -> None:
        self.write_calls += 1
        if self._failures_left > 0:
            self._failures_left -= 1
            raise OSError("connection reset by peer")

    async def mark_failed_or_retry(
        self,
        job_id: JobId,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow:
        self._maybe_blip()
        return await super().mark_failed_or_retry(
            job_id,
            worker_id,
            error_info,
            retry_delay,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def mark_succeeded(
        self,
        job_id: JobId,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        self._maybe_blip()
        return await super().mark_succeeded(
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            fallback_result_ttl,
            result_bytes=result_bytes,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )


async def _running_job(
    backend: InMemoryBackend,
    *,
    retry_kind: RetryKind = "non_retryable",
    max_attempts: int = 1,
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
    )
    await backend.enqueue(args)
    worker_id = backend._worker_id  # type: ignore[reportPrivateUsage]  # Why: test-only; the runner's own dispatch uses the same worker id.
    dispatched = await backend.dispatch_batch(
        worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert len(dispatched) == 1
    return dispatched[0], worker_id


async def _failing_actor(job_row: object, ctx: object) -> object:
    raise ValueError("actor failed")


async def _succeeding_actor(job_row: object, ctx: object) -> object:
    return {"ok": True}


async def _consume(
    backend: InMemoryBackend, job: JobRow, worker_id: UUID, *, actor: object
) -> tuple[AttemptOutcome, list[EventDict]]:
    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=actor,  # type: ignore[arg-type]  # Why: the test actors take (job_row, ctx) positionally, the consumer's run_actor contract.
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0)),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
        )
    return outcome, captured


def _events(captured: list[EventDict], name: str) -> list[EventDict]:
    return [e for e in captured if e.get("event") == name]


async def test_failure_write_lands_after_two_blips() -> None:
    """Two infra failures then success: the job ends failed, the write
    landed, and each retry is visible as one WARNING with its attempt."""
    backend = _BlippingBackend(failures=2, clock=FakeClock(start=_START))
    job, worker_id = await _running_job(backend)

    outcome, captured = await _consume(backend, job, worker_id, actor=_failing_actor)

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed", (
        f"the terminal write never landed (row is {row.status!r}) - a transient "
        "infra error on the write must be retried, not abandoned"
    )
    assert backend.write_calls == 3
    assert _events(captured, "terminal-write-failed") == []
    retries = _events(captured, "terminal-write-retry")
    assert [e["attempt"] for e in retries] == [1, 2]
    assert all(e["log_level"] == "warning" for e in retries)
    assert all(e["infra_error_class"] == "OSError" for e in retries)


async def test_success_write_lands_after_two_blips() -> None:
    """The autonomous success write is retried the same way: the actor's
    result is recorded once and no failure is painted on a job that
    succeeded."""
    backend = _BlippingBackend(failures=2, clock=FakeClock(start=_START))
    job, worker_id = await _running_job(backend)

    outcome, captured = await _consume(backend, job, worker_id, actor=_succeeding_actor)

    assert outcome == "succeeded"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "succeeded"
    assert backend.write_calls == 3
    assert _events(captured, "terminal-write-failed") == []
    assert [e["attempt"] for e in _events(captured, "terminal-write-retry")] == [1, 2]


async def test_write_that_keeps_failing_is_reported_after_the_budget() -> None:
    """Four failures exhaust the attempt budget: the write is reported as
    failed exactly once (the existing terminal-write-failed contract), the
    row stays running for lease reclaim, and no fifth attempt is made. The
    third wait (800 ms) is the one that turns a blip of a few hundred
    milliseconds into a landed write instead of an at-least-once re-run."""
    backend = _BlippingBackend(failures=10, clock=FakeClock(start=_START))
    job, worker_id = await _running_job(backend)

    outcome, captured = await _consume(backend, job, worker_id, actor=_failing_actor)

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "running"
    assert backend.write_calls == 4
    retries = _events(captured, "terminal-write-retry")
    assert [e["attempt"] for e in retries] == [1, 2, 3]
    # The event records the computed wait truncated to an int:
    # base * uniform(1 - _TERMINAL_WRITE_JITTER, 1 + _TERMINAL_WRITE_JITTER),
    # so the shipped band is [0.75*base, 1.25*base] and the int() truncation
    # shaves up to a millisecond off the low edge (a 0.75 draw on the 50 ms
    # base records 37, 0.5 ms below the naive rel=0.25 floor; CI rolled
    # exactly that twice). approx(rel=0.25, abs=1) was the wrong tool for
    # that edge: its tolerance is max(rel*expected, abs), so with expected=50
    # the abs=1 never applies and the truncated 37 flaked the run. So assert
    # the band the recorder can actually produce instead of approximating
    # against the untruncated base: each wait lies in its own rung's band
    # with the truncated floor included, [37, 62], [150, 250] and
    # [600, 1000] here. The bands are disjoint, so a flattened or shifted
    # ladder still fails; the only slack is the shipped band itself plus the
    # single truncated millisecond at each low edge.
    from taskq.worker._handlers import _TERMINAL_WRITE_BACKOFF, _TERMINAL_WRITE_JITTER

    for event, base in zip(retries, _TERMINAL_WRITE_BACKOFF, strict=True):
        base_ms = base.total_seconds() * 1000
        band_floor = int(base_ms * (1 - _TERMINAL_WRITE_JITTER))
        band_ceiling = base_ms * (1 + _TERMINAL_WRITE_JITTER)
        assert band_floor <= event["retry_in_ms"] <= band_ceiling, (
            f"retry {event['attempt']} waited {event['retry_in_ms']} ms, outside the "
            f"band [{band_floor}, {band_ceiling}] that the {base_ms:.0f} ms rung's "
            "jitter spread plus int truncation can produce"
        )
    failed = _events(captured, "terminal-write-failed")
    assert len(failed) == 1
    assert failed[0]["infra_error_class"] == "OSError"
    assert failed[0]["job_error_class"] == "ValueError"


async def test_slow_failures_are_bounded_by_wall_time_not_only_by_attempts() -> None:
    """Each attempt against a black-holed Postgres costs a full statement
    timeout, so counting attempts alone would hold a consumer slot for
    attempts times the timeout. The budget is wall time from the first attempt: a
    retry whose wait would end past it is not made, and the exhausted
    budget is reported the same way."""
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import (
        _TERMINAL_WRITE_BUDGET,
        _terminal_write_with_retry,
    )

    now = 0.0
    attempt_cost = _TERMINAL_WRITE_BUDGET.total_seconds() * 0.6

    def monotonic() -> float:
        return now

    calls = 0

    async def slow_failing_write() -> bool:
        nonlocal now, calls
        calls += 1
        now += attempt_cost
        raise TimeoutError("statement timed out")

    with structlog.testing.capture_logs() as captured, pytest.raises(TimeoutError):
        await _terminal_write_with_retry(
            slow_failing_write,
            log=structlog.get_logger("test"),
            job=make_job_row(),
            write_name="mark_succeeded",
            monotonic=monotonic,
        )

    # Attempt 1 ends at 0.6 of the budget; the 50 ms wait fits, attempt 2 ends
    # at 1.2 of the budget, and no wait fits after that.
    assert calls == 2
    retries = _events(captured, "terminal-write-retry")
    assert [e["attempt"] for e in retries] == [1]
    exhausted = _events(captured, "terminal-write-retry-budget-exhausted")
    assert len(exhausted) == 1
    assert exhausted[0]["attempt"] == 2
    assert exhausted[0]["budget_ms"] == int(_TERMINAL_WRITE_BUDGET.total_seconds() * 1000)


# ── What the retry never touches: fences and defects ────────────────────


async def test_a_fence_outcome_is_an_answer_not_an_outage() -> None:
    """A write that matched nothing reports that once; re-issuing it could
    only match nothing again (or, worse, land on a row a newer attempt now
    owns)."""
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _terminal_write_with_retry

    calls = 0

    async def fenced_write() -> bool:
        nonlocal calls
        calls += 1
        return False

    with structlog.testing.capture_logs() as captured:
        landed = await _terminal_write_with_retry(
            fenced_write,
            log=structlog.get_logger("test"),
            job=make_job_row(),
            write_name="mark_succeeded",
        )

    assert landed is False
    assert calls == 1
    assert _events(captured, "terminal-write-retry") == []


async def test_a_defect_in_the_write_stays_loud_on_the_first_raise() -> None:
    """Only the infrastructure family is retried: anything else is a
    programming error whose first raise is the signal."""
    from taskq.testing.jobs import make_job_row
    from taskq.worker._handlers import _terminal_write_with_retry

    calls = 0

    async def broken_write() -> bool:
        nonlocal calls
        calls += 1
        raise TypeError("unencodable result")

    with pytest.raises(TypeError):
        await _terminal_write_with_retry(
            broken_write,
            log=structlog.get_logger("test"),
            job=make_job_row(),
            write_name="mark_succeeded",
        )

    assert calls == 1


# ── The cancel path retries too ─────────────────────────────────────────


class _ConsumerDeps:
    """The WorkerDeps fields consume_one_job's cancel handler reads.

    ``shutdown_phase`` mirrors the production field's default: a worker
    not shutting down is ``ShutdownPhase.NONE``, and the handler's
    missed-stamp guard reads it on every cancellation, so the fake must
    carry the faithful value rather than omit the attribute.
    """

    def __init__(self) -> None:
        self.shutdown_phase: ShutdownPhase = ShutdownPhase.NONE
        self.disowned_jobs: set[UUID] = set()
        self.progress_buffers: dict[UUID, object] = {}
        self.redis_client: RecordingStateChangeRedis | None = None
        self.worker_pool = None
        self.settings: WorkerSettings | None = None


async def _cancelled_consume(
    backend: InMemoryBackend,
    job: JobRow,
    worker_id: UUID,
    deps: _ConsumerDeps,
    *,
    actor_config: StubActorConfig | None = None,
) -> list[EventDict]:
    """Run the consumer with a cooperative actor and cancel it once the
    actor is inside its body; returns the captured log events."""
    from typing import cast

    from taskq.worker.cancel import ActiveJobRegistry
    from taskq.worker.deps import WorkerDeps

    actor_entered = asyncio.Event()

    async def blocking_actor(_job: object, ctx: Any) -> object:
        actor_entered.set()
        await ctx.cancel_event.wait()

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(
            consume_one_job(
                backend,
                job,
                worker_id,
                deps=cast(WorkerDeps, deps),
                run_actor=blocking_actor,
                actor_config=actor_config or StubActorConfig(retry=RetryPolicy(jitter=0.0)),
                payload_type=EmptyPayload,
                clock=FakeClock(start=_START),
                active_jobs=ActiveJobRegistry(),
            )
        )
        await asyncio.wait_for(actor_entered.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    return captured


class _BlippingCancelBackend(_BlippingBackend):
    async def mark_cancelled(
        self,
        job_id: JobId,
        worker_id: UUID,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        self._maybe_blip()
        return await super().mark_cancelled(
            job_id,
            worker_id,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )


async def test_cancel_write_lands_after_two_blips() -> None:
    """An operator cancel's terminal write is a state write like any
    other: a blip is retried inside the cancellation handler, the row
    ends cancelled, nothing is disowned, and the cancellation still
    propagates."""
    backend = _BlippingCancelBackend(failures=2, clock=FakeClock(start=_START))
    job, worker_id = await _running_job(backend)
    deps = _ConsumerDeps()

    captured = await _cancelled_consume(backend, job, worker_id, deps)

    row = await backend.get(job.id)
    assert row is not None and row.status == "cancelled"
    assert backend.write_calls == 3
    assert [e["attempt"] for e in _events(captured, "terminal-write-retry")] == [1, 2]
    assert _events(captured, "terminal-write-failed") == []
    assert deps.disowned_jobs == set()


async def test_cancel_write_that_keeps_failing_is_disowned_after_the_budget() -> None:
    backend = _BlippingCancelBackend(failures=10, clock=FakeClock(start=_START))
    job, worker_id = await _running_job(backend)
    deps = _ConsumerDeps()

    captured = await _cancelled_consume(backend, job, worker_id, deps)

    row = await backend.get(job.id)
    assert row is not None and row.status == "running"
    assert backend.write_calls == 4
    assert len(_events(captured, "terminal-write-failed")) == 1
    assert deps.disowned_jobs == {job.id}


async def test_a_second_cancel_during_a_cancel_write_retry_wait_disowns_the_job() -> None:
    """A forced escalation (or the shutdown's FORCING phase) cancels the
    task again while the handler is waiting to retry: no write is in
    flight and the row is still this worker's, so it is disowned before
    the cancellation propagates - a retry the escalation cut short must
    not leave the lease renewed for a row nothing will move."""
    from typing import cast

    from taskq.worker.cancel import ActiveJobRegistry
    from taskq.worker.deps import WorkerDeps

    backend = _BlippingCancelBackend(failures=10, clock=FakeClock(start=_START))
    job, worker_id = await _running_job(backend)
    deps = _ConsumerDeps()
    actor_entered = asyncio.Event()
    first_blip = asyncio.Event()

    async def blocking_actor(_job: object, ctx: Any) -> object:
        actor_entered.set()
        await ctx.cancel_event.wait()

    original_blip = backend._maybe_blip  # pyright: ignore[reportPrivateUsage]  # Why: the test signals on the first failed write to time the second cancel into the retry wait.

    def _blip_and_signal() -> None:
        first_blip.set()
        original_blip()

    backend._maybe_blip = _blip_and_signal  # type: ignore[method-assign]  # Why: as above.

    task = asyncio.create_task(
        consume_one_job(
            backend,
            job,
            worker_id,
            deps=cast(WorkerDeps, deps),
            run_actor=blocking_actor,
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0)),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            active_jobs=ActiveJobRegistry(),
        )
    )
    await asyncio.wait_for(actor_entered.wait(), timeout=5.0)
    task.cancel()
    await asyncio.wait_for(first_blip.wait(), timeout=5.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert backend.write_calls == 1, "the second cancel must cut the retry short"
    assert deps.disowned_jobs == {job.id}


# ── The lost acknowledgement: a commit the worker never heard ──────────


class _LostAckBackend(InMemoryBackend):
    """In-memory twin that can commit a terminal write and lose its acknowledgement.

    ``lost_write`` names the one statement whose first successful call applies
    and then raises the connection error: the server committed, the client
    never saw the acknowledgement. ``blips`` spends that many leading calls on
    infrastructure errors that never reach the row, the shape of a connection
    that died before the statement ran. ``read_back_failures`` fails that many
    ``get`` calls, so a test can drive the read-back's own error path.
    """

    def __init__(
        self,
        *,
        clock: FakeClock,
        lost_write: str,
        blips: int = 0,
        read_back_failures: int = 0,
    ) -> None:
        super().__init__(clock=clock)
        self._lost_write = lost_write
        self._blips_left = blips
        self._read_back_failures_left = read_back_failures
        self._ack_lost = False
        self.write_calls = 0
        self.read_back_calls = 0

    async def get(self, job_id: JobId) -> JobRow | None:
        self.read_back_calls += 1
        if self._read_back_failures_left > 0:
            self._read_back_failures_left -= 1
            raise OSError("connection reset by peer")
        return await super().get(job_id)

    async def _write[T](self, name: str, write: Callable[[], Awaitable[T]]) -> T:
        self.write_calls += 1
        if self._blips_left > 0:
            self._blips_left -= 1
            raise OSError("connection reset by peer")
        result = await write()
        if name == self._lost_write and not self._ack_lost:
            self._ack_lost = True
            raise OSError("connection reset by peer (after COMMIT)")
        return result

    async def mark_succeeded(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write("mark_succeeded", partial(super().mark_succeeded, *args, **kwargs))

    async def mark_failed_or_retry(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write(
            "mark_failed_or_retry", partial(super().mark_failed_or_retry, *args, **kwargs)
        )

    async def mark_cancelled(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write("mark_cancelled", partial(super().mark_cancelled, *args, **kwargs))

    async def mark_snoozed(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write("mark_snoozed", partial(super().mark_snoozed, *args, **kwargs))

    async def mark_retry_after(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write(
            "mark_retry_after", partial(super().mark_retry_after, *args, **kwargs)
        )

    async def mark_interrupted(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write(
            "mark_interrupted", partial(super().mark_interrupted, *args, **kwargs)
        )


def _plant(backend: InMemoryBackend, job: JobRow) -> JobRow:
    """Make *job* the row the twin serves, the state a claim leaves behind."""
    backend._jobs[job.id] = job  # pyright: ignore[reportPrivateUsage]  # Why: test-only planting of the state a race leaves; the established pattern for manufacturing an unreachable-by-API row.
    return job


def _running(attempt: int = 1, **overrides: Any) -> JobRow:
    """A claimed, running row for the planted-row write tests."""
    row = make_job_row(
        actor=_ACTOR, status="running", attempt=attempt, locked_by_worker=_WRITE_WORKER
    )
    return replace(row, **overrides) if overrides else row


def _settings() -> WorkerSettings:
    return WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})


async def _terminal_write[T](
    backend: InMemoryBackend,
    job: JobRow,
    write_name: str,
    write: Callable[[], Awaitable[T]],
    ack: AckRecovery[T],
) -> tuple[T, list[EventDict]]:
    """Run one production terminal write with its recovery pair, capturing logs."""
    with structlog.testing.capture_logs() as captured:
        result = await _terminal_write_with_retry(
            write,
            log=structlog.get_logger("test"),
            job=job,
            write_name=write_name,
            is_fence_miss=ack.is_fence_miss,
            recover_committed=ack.recover_committed,
        )
    return result, captured


def _ack_lost_events(captured: list[EventDict]) -> list[EventDict]:
    return _events(captured, "terminal-write-ack-lost-recovered")


def _infra_failure_once[T](write: Callable[[], Awaitable[T]]) -> Callable[[], Awaitable[T]]:
    """Fail the first call before its statement runs, then delegate normally."""
    calls = 0

    async def attempt() -> T:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("connection reset before the statement ran")
        return await write()

    return attempt


# ── The full consumer path: recovered success, and the honest noop ─────


async def test_committed_success_write_with_a_lost_ack_runs_the_success_path_once() -> None:
    """The server committed the success write; only the acknowledgement died.

    The retry fences out against the now-succeeded row, and the read-back
    recognises the commit, so the consumer runs ``on_success`` and publishes
    the terminal state change exactly once and reports ``"succeeded"``, with
    no duplicate attempt or event row from the retry.
    """
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded")
    job, worker_id = await _running_job(backend)
    succeeded_hooks: list[object] = []
    succeeded_hook_rows: list[JobRow] = []
    redis_client = RecordingStateChangeRedis()

    async def _on_success(job_row: JobRow, result: object) -> None:
        succeeded_hook_rows.append(job_row)
        succeeded_hooks.append(result)

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_succeeding_actor,  # type: ignore[arg-type]  # Why: the test actors take (job_row, ctx) positionally, the consumer's run_actor contract.
            actor_config=StubActorConfig(
                retry=RetryPolicy(jitter=0.0),
                on_success=_on_success,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            redis_client=redis_client,  # pyright: ignore[reportArgumentType]  # Why: the parameter is typed redis.asyncio.Redis; RecordingStateChangeRedis supplies the pipeline()/publish() surface the publisher uses.
            settings=_settings(),
        )

    assert outcome == "succeeded"
    row = await backend.get(job.id)
    assert row is not None and row.status == "succeeded"
    assert backend.write_calls == 2, "the retry must re-issue the write exactly once"
    assert succeeded_hooks == [{"ok": True}], (
        "a success write the server committed but whose acknowledgement was lost "
        "never ran on_success, so a hook with external side effects skipped a job "
        "that genuinely succeeded"
    )
    assert len(succeeded_hook_rows) == 1
    hook_row = succeeded_hook_rows[0]
    assert hook_row.status == "succeeded"
    assert hook_row.finished_at is not None
    assert hook_row.locked_by_worker is None
    assert hook_row.lock_expires_at is None
    assert hook_row.result == {"ok": True}
    terminal_publishes = [
        (channel, payload)
        for channel, payload in redis_client.published
        if '"status":"succeeded"' in payload and '"terminal":true' in payload
    ]
    assert terminal_publishes, "the committed success never reached the terminal publish"
    assert len({payload for _, payload in terminal_publishes}) == 1, (
        f"expected one terminal succeeded event, saw {terminal_publishes}"
    )
    assert len(terminal_publishes) == len({channel for channel, _ in terminal_publishes}), (
        "the terminal event was published to a channel more than once"
    )
    recovered = _ack_lost_events(captured)
    assert [e["log_level"] for e in recovered] == ["warning"]
    assert recovered[0]["attempt"] == 2
    assert _events(captured, "terminal-write-failed") == []
    assert len(await backend.get_attempts(job.id)) == 1, "the retry double-wrote the attempt row"
    state_changes = [
        event
        for event in await backend.get_events(job.id)
        if event.kind == "state_change" and event.detail.get("to_state") == "succeeded"
    ]
    assert len(state_changes) == 1, "the retry double-wrote the state-change event"


async def test_a_lost_ack_on_a_terminal_failure_runs_the_failure_hooks_once() -> None:
    """The recovered terminal failure reports itself exactly once.

    The failure write committed and lost its ack, so the retry fences out and
    the read-back answers the failed row: the ``job-failed`` ERROR, the
    ``on_retry_exhausted`` hook and the attempt row each happen once, and the
    consumer reports ``"failed"`` rather than ``"noop"``.
    """
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_failed_or_retry")
    job, worker_id = await _running_job(backend)
    exhausted: list[BaseException] = []

    async def _on_retry_exhausted(job_row: JobRow, exc: BaseException) -> None:
        exhausted.append(exc)

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_failing_actor,  # type: ignore[arg-type]  # Why: the test actors take (job_row, ctx) positionally, the consumer's run_actor contract.
            actor_config=StubActorConfig(
                retry=RetryPolicy(jitter=0.0),
                on_retry_exhausted=_on_retry_exhausted,
            ),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
        )

    assert outcome == "failed"
    row = await backend.get(job.id)
    assert row is not None and row.status == "failed"
    assert len(exhausted) == 1
    assert all(isinstance(exc, ValueError) for exc in exhausted)
    assert [e["log_level"] for e in _events(captured, "job-failed")] == ["error"]
    assert len(_ack_lost_events(captured)) == 1
    assert len(await backend.get_attempts(job.id)) == 1


async def test_a_lost_ack_on_cancellation_runs_the_cancel_path_once() -> None:
    """A recovered cancel invokes its hook and terminal publication exactly once."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_cancelled")
    job, worker_id = await _running_job(backend)
    redis_client = RecordingStateChangeRedis()
    deps = _ConsumerDeps()
    deps.redis_client = redis_client
    deps.settings = _settings()
    cancelled_hooks: list[JobRow] = []

    async def on_cancel(job_row: JobRow) -> None:
        cancelled_hooks.append(job_row)

    captured = await _cancelled_consume(
        backend,
        job,
        worker_id,
        deps,
        actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0), on_cancel=on_cancel),
    )

    row = await backend.get(job.id)
    assert row is not None and row.status == "cancelled"
    assert len(cancelled_hooks) == 1
    hook_row = cancelled_hooks[0]
    assert hook_row.id == job.id
    assert hook_row.status == "cancelled"
    assert hook_row.finished_at is not None
    assert hook_row.locked_by_worker is None
    assert hook_row.lock_expires_at is None
    assert hook_row.error_class == CANCEL_ORIGIN_UNREQUESTED
    assert backend.write_calls == 2
    assert len(_ack_lost_events(captured)) == 1
    terminal_publishes = [
        (channel, payload)
        for channel, payload in redis_client.published
        if '"status":"cancelled"' in payload and '"terminal":true' in payload
    ]
    assert len(terminal_publishes) == 2, "the terminal event is published to its two channels"
    assert len({payload for _, payload in terminal_publishes}) == 1
    assert len(await backend.get_attempts(job.id)) == 1


async def test_a_lost_ack_on_snooze_handler_recovers_through_consume_one_job() -> None:
    """``_handle_snooze`` recovers a committed snooze whose ack was lost."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_snoozed")
    job, worker_id = await _running_job(backend)

    async def snoozing_actor(_job: object, _ctx: Any) -> object:
        raise Snooze(timedelta(seconds=30))

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=snoozing_actor,  # type: ignore[arg-type]  # Why: test actor takes (job_row, ctx) positionally.
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0)),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
        )

    assert outcome == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.status == "scheduled"
    assert row.snooze_count == 1
    assert backend.write_calls == 2
    assert len(_ack_lost_events(captured)) == 1
    assert any(e.get("event") == "state-change" and e.get("cause") == "Snooze" for e in captured)


@pytest.mark.parametrize(
    ("delay", "expected_status"),
    [(timedelta(seconds=5), "scheduled"), (timedelta(0), "pending")],
    ids=["delayed", "immediate"],
)
async def test_a_lost_ack_on_retry_after_handler_recovers_through_consume_one_job(
    delay: timedelta,
    expected_status: str,
) -> None:
    """``_handle_retry_after`` recovers both delayed and zero-delay consuming retries."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after")
    job, worker_id = await _running_job(backend, retry_kind="transient", max_attempts=3)

    async def retry_after_actor(_job: object, _ctx: Any) -> object:
        raise RetryAfter(delay, consume_budget=True)

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=retry_after_actor,  # type: ignore[arg-type]  # Why: test actor takes (job_row, ctx) positionally.
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0)),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
        )

    assert outcome == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.status == expected_status
    assert backend.write_calls == 2
    assert len(_ack_lost_events(captured)) == 1
    assert any(
        e.get("event") == "state-change" and e.get("cause") == "RetryAfter" for e in captured
    )


async def test_a_lost_ack_on_reservation_denied_handler_recovers_through_consume_one_job() -> None:
    """``_handle_reservation_class_denied`` recovers a committed denial deferral."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_snoozed")
    job, worker_id = await _running_job(backend)

    async def denied_actor(_job: object, _ctx: Any) -> object:
        raise ReservationUnavailable("bucket_a", timedelta(seconds=15))

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=denied_actor,  # type: ignore[arg-type]  # Why: test actor takes (job_row, ctx) positionally.
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0)),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
        )

    assert outcome == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.status == "scheduled"
    assert row.rate_limit_blocked_count == 1
    assert backend.write_calls == 2
    assert len(_ack_lost_events(captured)) == 1
    assert any(
        e.get("event") == "state-change" and e.get("cause") == "ReservationUnavailable"
        for e in captured
    )


async def test_a_lost_ack_on_consumer_shutdown_release_recovers_without_cancelling() -> None:
    """``consume_one_job`` recovers a shutdown ``mark_interrupted`` and does not fall through."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_interrupted")
    job, worker_id = await _running_job(backend)
    redis_client = RecordingStateChangeRedis()
    deps = _ConsumerDeps()
    deps.shutdown_phase = ShutdownPhase.CANCELLING
    deps.redis_client = redis_client
    deps.settings = _settings()

    captured = await _cancelled_consume(backend, job, worker_id, deps)

    row = await backend.get(job.id)
    assert row is not None and row.status == "pending"
    assert row.interrupt_count == 1
    assert backend.write_calls == 2, "recovered release must not fall through to mark_cancelled"
    assert len(_ack_lost_events(captured)) == 1
    assert any(
        e.get("event") == "state-change" and e.get("reason") == "interrupted" for e in captured
    )
    interrupted_publishes = [
        payload for _, payload in redis_client.published if '"status":"pending"' in payload
    ]
    assert interrupted_publishes, "recovered shutdown release must still publish its state change"


async def test_a_lost_ack_on_the_final_attempt_runs_the_success_hook() -> None:
    """Recovery with no retry left still reaches the consumer's success hook."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded", blips=3)
    job, worker_id = await _running_job(backend)
    succeeded_hooks: list[object] = []
    succeeded_hook_rows: list[JobRow] = []

    async def on_success(job_row: JobRow, result: object) -> None:
        succeeded_hook_rows.append(job_row)
        succeeded_hooks.append(result)

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_succeeding_actor,  # type: ignore[arg-type]  # Why: the test actor takes (job_row, ctx) positionally, the consumer's run_actor contract.
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0), on_success=on_success),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
        )

    assert outcome == "succeeded"
    assert succeeded_hooks == [{"ok": True}]
    assert len(succeeded_hook_rows) == 1
    hook_row = succeeded_hook_rows[0]
    assert hook_row.status == "succeeded"
    assert hook_row.finished_at is not None
    assert hook_row.locked_by_worker is None
    assert hook_row.lock_expires_at is None
    assert hook_row.result == {"ok": True}
    assert backend.write_calls == 4
    assert [event["attempt"] for event in _ack_lost_events(captured)] == [4]
    assert len(await backend.get_attempts(job.id)) == 1


async def test_a_row_a_newer_claim_owns_is_still_a_noop() -> None:
    """A write that never landed, on a row another claim took, stays a noop.

    The first attempt dies before the statement runs; a peer reclaims the row
    and succeeds under a newer claim epoch. The retry fences out and the
    read-back refuses the peer's row, so no hook runs and nothing terminal is
    announced for this attempt.
    """
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded", blips=1)
    stale = _running()
    peer = _plant(
        backend,
        replace(
            stale,
            status="succeeded",
            claim_epoch=stale.claim_epoch + 1,
            locked_by_worker=None,
            finished_at=_START,
        ),
    )
    assert peer.claim_epoch != stale.claim_epoch
    succeeded_hooks: list[object] = []
    redis_client = RecordingStateChangeRedis()

    async def _on_success(job_row: JobRow, result: object) -> None:
        succeeded_hooks.append(result)

    with structlog.testing.capture_logs() as captured:
        outcome = await consume_one_job(
            backend,
            stale,
            _WRITE_WORKER,
            run_actor=_succeeding_actor,  # type: ignore[arg-type]  # Why: as above.
            actor_config=StubActorConfig(retry=RetryPolicy(jitter=0.0), on_success=_on_success),
            payload_type=EmptyPayload,
            clock=FakeClock(start=_START),
            redis_client=redis_client,  # pyright: ignore[reportArgumentType]  # Why: as above.
            settings=_settings(),
        )

    assert outcome == "noop"
    assert succeeded_hooks == []
    terminal_publishes = [
        payload for _, payload in redis_client.published if '"terminal":true' in payload
    ]
    assert terminal_publishes == []
    assert _ack_lost_events(captured) == []


async def test_the_claim_epoch_keeps_a_saturated_attempt_a_noop() -> None:
    """The claim epoch, not the displayed attempt, is what fences a stale write.

    At the smallint ceiling the attempt counter stops advancing, so a reclaim
    hands the stale handler and the live one the same attempt number. The
    row's newer ``claim_epoch`` is the only evidence the row is not ours, and
    the read-back must refuse it rather than credit a peer's success to this
    attempt.
    """
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded", blips=1)
    stale = _running(attempt=32767)
    _plant(
        backend,
        replace(
            stale,
            status="succeeded",
            claim_epoch=stale.claim_epoch + 1,
            locked_by_worker=None,
            finished_at=_START,
        ),
    )

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_succeeded",
        lambda: backend.mark_succeeded(
            stale.id,
            _WRITE_WORKER,
            attempt=stale.attempt,
            claim_epoch=stale.claim_epoch,
        ),
        succeeded_ack_recovery(backend, stale),
    )

    assert result is None
    assert _ack_lost_events(captured) == []


# ── Attempt 1 and the budget: where the read-back must not run ─────────


async def test_a_first_attempt_fence_miss_never_reads_the_row_back() -> None:
    """A first-attempt fence miss means the row moved before we ever wrote it.

    There is nothing to recover, and the read-back is a round trip this path
    must not pay.
    """
    reads = 0

    async def read_back() -> bool:
        nonlocal reads
        reads += 1
        return True

    async def fenced_write() -> bool:
        return False

    result = await _terminal_write_with_retry(
        fenced_write,
        log=structlog.get_logger("test"),
        job=make_job_row(),
        write_name="mark_succeeded",
        is_fence_miss=lambda landed: landed is False,
        recover_committed=read_back,
    )

    assert result is False
    assert reads == 0


async def test_an_ordinary_successful_write_never_reads_the_row_back() -> None:
    """A write whose first acknowledgement arrives needs no recovery read."""
    reads = 0

    async def read_back() -> bool:
        nonlocal reads
        reads += 1
        return True

    async def successful_write() -> bool:
        return True

    result = await _terminal_write_with_retry(
        successful_write,
        log=structlog.get_logger("test"),
        job=make_job_row(),
        write_name="mark_succeeded",
        is_fence_miss=lambda landed: landed is False,
        recover_committed=read_back,
    )

    assert result is True
    assert reads == 0


async def test_a_spent_budget_skips_the_read_back_rather_than_overrunning_it() -> None:
    """The acknowledgement check is bounded by the budget, not added to it.

    With no wall time left, the check is skipped: the write's failure is
    reported exactly as it was before the check existed, and the window the
    release-park lease floor reserved is never exceeded.
    """
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded", blips=2)
    job = _plant(backend, _running())
    clock = iter([0.0, 0.0, 60.0, 60.0])

    def monotonic() -> float:
        return next(clock, 60.0)

    with pytest.raises(OSError):
        await _terminal_write_with_retry(
            lambda: backend.mark_succeeded(
                job.id,
                _WRITE_WORKER,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            ),
            log=structlog.get_logger("test"),
            job=job,
            write_name="mark_succeeded",
            monotonic=monotonic,
            is_fence_miss=lambda row: row is None,
            recover_committed=succeeded_ack_recovery(backend, job).recover_committed,
        )

    assert backend.read_back_calls == 0
    row = await backend.get(job.id)
    assert row is not None and row.status == "running"


async def test_an_exhausted_budget_reads_back_the_committed_write() -> None:
    """The last attempt commits and loses its ack: the final check recovers it.

    Three attempts die on the connection and the fourth commits; no retry is
    left, so the bounded read-back is the only evidence the write landed, and
    it answers with the committed outcome instead of a failure.
    """
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded", blips=3)
    job = _plant(backend, _running())

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_succeeded",
        lambda: backend.mark_succeeded(
            job.id,
            _WRITE_WORKER,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        succeeded_ack_recovery(backend, job),
    )

    assert result is not None and result.status == "succeeded", (
        "the read-back answers with the committed row the write would have returned"
    )
    row = await backend.get(job.id)
    assert row is not None and row.status == "succeeded"
    assert backend.write_calls == 4
    assert [e["attempt"] for e in _ack_lost_events(captured)] == [4]
    assert _events(captured, "terminal-write-ack-check-failed") == []


async def test_wall_time_exhaustion_reads_back_the_committed_write() -> None:
    """A retry rejected on wall time still uses the positive remainder to recover."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_succeeded", blips=1)
    job = _plant(backend, _running())
    clock = iter([0.0, 0.0, 4.9, 4.9])

    def monotonic() -> float:
        return next(clock, 4.9)

    with structlog.testing.capture_logs() as captured:
        result = await _terminal_write_with_retry(
            lambda: backend.mark_succeeded(
                job.id,
                _WRITE_WORKER,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            ),
            log=structlog.get_logger("test"),
            job=job,
            write_name="mark_succeeded",
            monotonic=monotonic,
            is_fence_miss=lambda row: row is None,
            recover_committed=succeeded_ack_recovery(backend, job).recover_committed,
        )

    assert result is not None and result.status == "succeeded", (
        "the recovered check answers with the committed row the write would have returned"
    )
    assert backend.read_back_calls == 1
    assert [event["attempt"] for event in _ack_lost_events(captured)] == [2]
    assert len(_events(captured, "terminal-write-retry-budget-exhausted")) == 1


async def test_a_failed_final_check_reports_the_original_error() -> None:
    """A read-back that cannot run leaves the write's failure standing.

    The check's own infrastructure error is reported as its own WARNING with
    the exception class only, and the caller receives the write's original
    error, so the existing ``terminal-write-failed`` and disown path owns the
    outcome with the real cause attached.
    """
    backend = _LostAckBackend(
        clock=FakeClock(start=_START),
        lost_write="mark_succeeded",
        blips=4,
        read_back_failures=1,
    )
    job = _plant(backend, _running())
    ack = succeeded_ack_recovery(backend, job)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(OSError, match=r"connection reset by peer$") as raised,
    ):
        await _terminal_write_with_retry(
            lambda: backend.mark_succeeded(
                job.id,
                _WRITE_WORKER,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            ),
            log=structlog.get_logger("test"),
            job=job,
            write_name="mark_succeeded",
            is_fence_miss=ack.is_fence_miss,
            recover_committed=ack.recover_committed,
        )

    assert "after COMMIT" not in str(raised.value), (
        "the check's own error replaced the write's original error"
    )
    assert backend.read_back_calls == 1
    checks = _events(captured, "terminal-write-ack-check-failed")
    assert [e["log_level"] for e in checks] == ["warning"]
    assert checks[0]["infra_error_class"] == "OSError"
    assert "infra_error_message" not in checks[0], (
        "the check reports the exception class only; the write's own failure line "
        "already carries the message and traceback"
    )


async def test_a_timed_out_final_check_reports_the_original_error() -> None:
    """The final read cannot outlive its small remaining budget or hide the write error."""
    job = make_job_row()
    write_error = OSError("connection reset by peer")
    clock = iter([0.0, 4.98, 4.98])

    def monotonic() -> float:
        return next(clock, 4.98)

    async def failed_write() -> bool:
        raise write_error

    async def slow_read_back() -> bool:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    with structlog.testing.capture_logs() as captured, pytest.raises(OSError) as raised:
        await _terminal_write_with_retry(
            failed_write,
            log=structlog.get_logger("test"),
            job=job,
            write_name="mark_succeeded",
            monotonic=monotonic,
            is_fence_miss=lambda landed: landed is False,
            recover_committed=slow_read_back,
        )

    assert raised.value is write_error
    checks = _events(captured, "terminal-write-ack-check-failed")
    assert [event["infra_error_class"] for event in checks] == ["TimeoutError"]
    assert "infra_error_message" not in checks[0]


async def test_a_hung_retry_fence_miss_read_back_is_bounded_by_the_terminal_write_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A parked read-back after a retry fence miss times out within the remaining budget."""
    from taskq.worker import _handlers

    monkeypatch.setattr(
        _handlers,
        "_TERMINAL_WRITE_BACKOFF",
        (timedelta(0), timedelta(0), timedelta(0)),
    )
    job = make_job_row()
    write_calls = 0
    read_calls = 0
    # started=0.0, attempt-1 budget check=0.0, attempt-2 fence-miss read-back
    # remaining=0.02s, post-timeout budget check=5.01s (exhausted), final-check
    # remaining=-0.01s (skipped).
    clock = iter([0.0, 0.0, 4.98, 5.01, 5.01])

    def monotonic() -> float:
        return next(clock, 5.01)

    async def write() -> bool:
        nonlocal write_calls
        write_calls += 1
        if write_calls == 1:
            raise OSError("connection reset by peer (after COMMIT)")
        return False

    async def hung_read_back() -> bool | None:
        nonlocal read_calls
        read_calls += 1
        await asyncio.Event().wait()
        return None

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            _terminal_write_with_retry(
                write,
                log=structlog.get_logger("test"),
                job=job,
                write_name="mark_succeeded",
                monotonic=monotonic,
                is_fence_miss=lambda landed: landed is False,
                recover_committed=hung_read_back,
            ),
            timeout=2.0,
        )

    assert write_calls == 2
    assert read_calls == 1


async def test_a_retry_fence_miss_with_no_budget_left_fails_closed_instead_of_noop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the wall-time budget is already spent, a retry fence miss raises instead of
    returning a silent noop or starting an unbounded read-back."""
    from taskq.worker import _handlers

    monkeypatch.setattr(
        _handlers,
        "_TERMINAL_WRITE_BACKOFF",
        (timedelta(0), timedelta(0), timedelta(0)),
    )
    job = make_job_row()
    write_calls = 0
    read_calls = 0
    clock = iter([0.0, 0.0, 6.0, 6.0, 6.0])

    def monotonic() -> float:
        return next(clock, 6.0)

    async def write() -> bool:
        nonlocal write_calls
        write_calls += 1
        if write_calls == 1:
            raise OSError("connection reset by peer (after COMMIT)")
        return False

    async def read_back() -> bool | None:
        nonlocal read_calls
        read_calls += 1
        return True

    with pytest.raises(TimeoutError):
        await _terminal_write_with_retry(
            write,
            log=structlog.get_logger("test"),
            job=job,
            write_name="mark_succeeded",
            monotonic=monotonic,
            is_fence_miss=lambda landed: landed is False,
            recover_committed=read_back,
        )

    assert write_calls == 2
    assert read_calls == 0


async def test_a_lost_ack_is_recovered_after_a_read_back_error() -> None:
    """A read-back that fails during the retries re-enters the retry loop.

    The read-back's infrastructure error is never downgraded to the fence-miss
    answer: the write is retried again, and the successful check on the next
    attempt recovers the committed outcome.
    """
    backend = _LostAckBackend(
        clock=FakeClock(start=_START),
        lost_write="mark_succeeded",
        read_back_failures=1,
    )
    job = _plant(backend, _running())

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_succeeded",
        lambda: backend.mark_succeeded(
            job.id,
            _WRITE_WORKER,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        succeeded_ack_recovery(backend, job),
    )

    assert result is not None and result.status == "succeeded", (
        "the recovered check answers with the committed row the write would have returned"
    )
    assert backend.read_back_calls == 2
    assert [e["attempt"] for e in _ack_lost_events(captured)] == [3]
    assert [e["attempt"] for e in _events(captured, "terminal-write-retry")] == [1, 2]


# ── Every retried family recovers its committed outcome ────────────────


def _error_info() -> ErrorInfo:
    return ErrorInfo(
        error_class="ValueError",
        error_message="actor failed",
        error_traceback="Traceback (most recent call last): ... ValueError: actor failed",
    )


def _terminal_failure_write(
    backend: InMemoryBackend, job: JobRow, error_info: ErrorInfo
) -> Callable[[], Awaitable[JobRow | None]]:
    return partial(
        safe_mark_failed_or_retry,
        backend,
        job.id,
        _WRITE_WORKER,
        error_info,
        None,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
    )


def _retry_write(
    backend: InMemoryBackend, job: JobRow, error_info: ErrorInfo, delay: timedelta
) -> Callable[[], Awaitable[JobRow | None]]:
    return partial(
        safe_mark_failed_or_retry,
        backend,
        job.id,
        _WRITE_WORKER,
        error_info,
        delay,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
    )


async def test_a_lost_ack_on_the_terminal_failure_write_recovers_the_failed_row() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_failed_or_retry")
    job = _plant(backend, _running())
    error_info = _error_info()

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_failed_or_retry",
        _terminal_failure_write(backend, job, error_info),
        failed_ack_recovery(backend, job, error_info),
    )

    assert result is not None
    assert result.status == "failed"
    assert result.error_class == "ValueError"
    assert backend.write_calls == 2
    assert [e["log_level"] for e in _ack_lost_events(captured)] == ["warning"]
    assert len(await backend.get_attempts(job.id)) == 1


async def test_a_lost_ack_on_the_retry_write_recovers_the_scheduled_row() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_failed_or_retry")
    job = _plant(backend, _running())
    error_info = _error_info()

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_failed_or_retry",
        _retry_write(backend, job, error_info, timedelta(seconds=5)),
        retry_ack_recovery(backend, job, error_info),
    )

    assert result is not None
    assert result.status == "scheduled"
    assert result.error_class == "ValueError"
    assert len(_ack_lost_events(captured)) == 1


async def test_an_archived_success_row_still_proves_the_write_committed() -> None:
    """Pruning the hot row does not erase the evidence of a lost success ack."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    job = _plant(backend, _running())
    await backend.mark_succeeded(
        job.id,
        _WRITE_WORKER,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
    )
    clock.advance(timedelta(seconds=1))
    backend.archive_terminal_jobs(timedelta(0), timedelta(days=1))
    archived = await backend.get(job.id)
    assert archived is not None and archived.archived

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_succeeded",
        _infra_failure_once(
            partial(
                backend.mark_succeeded,
                job.id,
                _WRITE_WORKER,
                attempt=job.attempt,
                claim_epoch=job.claim_epoch,
            )
        ),
        succeeded_ack_recovery(backend, job),
    )

    assert result is not None and result.status == "succeeded", (
        "the archived terminal row still answers as this write's committed row"
    )
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_the_retry_deadline_arm_recovers_the_failed_row() -> None:
    """The retry the backend's deadline refused committed, and the read-back
    recognises it by the deadline message only ``mark_retry`` writes."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_failed_or_retry")
    job = _plant(backend, _running(schedule_to_close=_START))
    error_info = _error_info()

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_failed_or_retry",
        _retry_write(backend, job, error_info, timedelta(seconds=5)),
        retry_ack_recovery(backend, job, error_info),
    )

    assert result is not None
    assert result.status == "failed"
    assert result.error_class == "DeadlineExceeded"
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_the_cancel_write_recovers_the_cancelled_row() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_cancelled")
    job = _plant(backend, _running())

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_cancelled",
        partial(
            backend.mark_cancelled,
            job.id,
            _WRITE_WORKER,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        cancelled_ack_recovery(backend, job),
    )

    assert result is not None and result.status == "cancelled", (
        "the read-back answers with the cancelled row the write would have returned"
    )
    row = await backend.get(job.id)
    assert row is not None and row.status == "cancelled"
    assert len(_ack_lost_events(captured)) == 1


@pytest.mark.parametrize(
    ("cancel_phase", "expected_origin"),
    [
        (CancelPhase.COOPERATIVE, CANCEL_ORIGIN_COOPERATIVE),
        (CancelPhase.FORCED, CANCEL_ORIGIN_FORCED),
    ],
    ids=["cooperative", "forced"],
)
async def test_a_lost_ack_on_an_operator_requested_cancel_recovers_the_cancelled_row(
    cancel_phase: CancelPhase, expected_origin: str
) -> None:
    """An operator's cancel request that arrived mid-execution is the row's
    own evidence, not the dispatch-time snapshot's: the committed cancel
    carries the cooperative or the forced origin, and the read-back recovers
    both, not only the worker runtime's own unrequested cancel."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_cancelled")
    job = _plant(backend, _running(cancel_requested_at=_START, cancel_phase=cancel_phase))

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_cancelled",
        partial(
            backend.mark_cancelled,
            job.id,
            _WRITE_WORKER,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        cancelled_ack_recovery(backend, job),
    )

    assert result is not None and result.error_class == expected_origin, (
        "the read-back answers with the cancelled row the write would have returned"
    )
    row = await backend.get(job.id)
    assert row is not None and row.error_class == expected_origin
    assert len(_ack_lost_events(captured)) == 1


@pytest.mark.parametrize(
    "outcome", ["snoozed", "reservation_denied", "rate_limit_denied", "released"]
)
async def test_a_lost_ack_on_a_deferral_recovers_the_scheduled_row(
    outcome: SnoozeOutcome,
) -> None:
    """The three-way counter match separates each committed deferral from
    every other writer of a ``scheduled`` row."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_snoozed")
    job = _plant(backend, _running())

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_snoozed",
        partial(
            backend.mark_snoozed,
            job.id,
            _WRITE_WORKER,
            timedelta(seconds=30),
            outcome=outcome,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        snoozed_ack_recovery(backend, job, outcome=outcome),
    )

    assert result == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.status == "scheduled"
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_a_denied_deferrals_deadline_recovers_the_failure() -> None:
    """A denied job that ran out of road fails on its deadline. The denial
    counter it bumps is unique to this statement, so the read-back can claim
    the failure where a plain snooze's identical row shape stays ambiguous."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_snoozed")
    job = _plant(backend, _running(schedule_to_close=_START))

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_snoozed",
        partial(
            backend.mark_snoozed,
            job.id,
            _WRITE_WORKER,
            timedelta(seconds=30),
            outcome="reservation_denied",
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        snoozed_ack_recovery(backend, job, outcome="reservation_denied"),
    )

    assert result == "failed"
    row = await backend.get(job.id)
    assert row is not None and row.status == "failed"
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_a_consuming_retry_after_recovers_the_retry() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after")
    job = _plant(backend, _running())
    delay = timedelta(seconds=5)

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            job.id,
            _WRITE_WORKER,
            delay,
            consume_budget=True,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        retry_after_ack_recovery(backend, job, consume_budget=True, delay=delay),
    )

    assert result == "scheduled"
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_a_zero_delay_consuming_retry_after_recovers_the_pending_row() -> None:
    """A zero-delay consuming ``RetryAfter`` commits ``status='pending'`` and still recovers."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after")
    job, worker_id = await _running_job(backend, retry_kind="transient", max_attempts=3)
    delay = timedelta(0)

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            job.id,
            worker_id,
            delay,
            consume_budget=True,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        retry_after_ack_recovery(backend, job, consume_budget=True, delay=delay),
    )

    assert result == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.status == "pending"
    assert row.last_heartbeat_at is None
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_a_non_consuming_retry_after_recovers_the_deferral() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after")
    job = _plant(backend, _running())
    delay = timedelta(seconds=5)

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            job.id,
            _WRITE_WORKER,
            delay,
            consume_budget=False,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        retry_after_ack_recovery(backend, job, consume_budget=False, delay=delay),
    )

    assert result == "scheduled"
    row = await backend.get(job.id)
    assert row is not None and row.snooze_count == job.snooze_count + 1
    assert len(_ack_lost_events(captured)) == 1


async def test_a_lost_ack_on_the_retry_budget_exhaustion_recovers_the_failure() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after")
    job = _plant(backend, _running(attempt=3, max_attempts=3, retry_kind="transient"))
    delay = timedelta(seconds=5)

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            job.id,
            _WRITE_WORKER,
            delay,
            consume_budget=True,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        retry_after_ack_recovery(backend, job, consume_budget=True, delay=delay),
    )

    assert result == "failed:MaxAttemptsExceeded"
    row = await backend.get(job.id)
    assert row is not None and row.error_class == "MaxAttemptsExceeded"
    assert len(_ack_lost_events(captured)) == 1


@pytest.mark.parametrize("hold", [timedelta(0), timedelta(seconds=30)], ids=["immediate", "held"])
async def test_a_lost_ack_on_an_interruption_recovers_the_release(hold: timedelta) -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_interrupted")
    job = _plant(backend, _running())

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_interrupted",
        partial(
            backend.mark_interrupted,
            job.id,
            _WRITE_WORKER,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            hold=hold,
        ),
        interrupted_ack_recovery(backend, job),
    )

    assert result == ("pending" if hold == timedelta(0) else "scheduled")
    row = await backend.get(job.id)
    assert row is not None and row.interrupt_count == job.interrupt_count + 1
    assert len(_ack_lost_events(captured)) == 1


# ── Where the read-back must stay a fence miss ─────────────────────────


async def test_a_sweep_deadline_row_is_never_credited_to_the_actor_failure() -> None:
    """A ``failed`` row stamped with the sweep's deadline text is not ours.

    The reclaim sweep and the shutdown release stamp ``DeadlineExceeded``
    with the shared deadline message and no traceback. Even when the actor's
    own error text would compare equal, the read-back refuses that signature
    outright, so a deadline nobody raised is never reported as the actor's
    failure.
    """
    backend = _LostAckBackend(
        clock=FakeClock(start=_START), lost_write="mark_failed_or_retry", blips=1
    )
    stale = _running()
    sweep_row = _plant(
        backend,
        replace(
            stale,
            status="failed",
            finished_at=_START,
            locked_by_worker=None,
            error_class="DeadlineExceeded",
            error_message=DEADLINE_EXCEEDED_MESSAGE,
            error_traceback=None,
        ),
    )
    assert sweep_row.error_class == "DeadlineExceeded"
    error_info = ErrorInfo(
        error_class="DeadlineExceeded",
        error_message=DEADLINE_EXCEEDED_MESSAGE,
        error_traceback=None,
    )

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_failed_or_retry",
        _terminal_failure_write(backend, stale, error_info),
        failed_ack_recovery(backend, stale, error_info),
    )

    assert result is None
    assert _ack_lost_events(captured) == []


async def test_a_sweep_re_pended_row_is_not_this_writes_retry() -> None:
    """``mark_retry`` floors its delay, so it never lands ``pending``; a
    ``pending`` row is the reclaim sweep's shape and stays a noop."""
    backend = _LostAckBackend(
        clock=FakeClock(start=_START), lost_write="mark_failed_or_retry", blips=1
    )
    stale = _running()
    _plant(
        backend,
        replace(
            stale,
            status="pending",
            locked_by_worker=None,
            error_class="WorkerCrashed",
            finished_at=None,
        ),
    )
    error_info = _error_info()

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_failed_or_retry",
        _retry_write(backend, stale, error_info, timedelta(seconds=5)),
        retry_ack_recovery(backend, stale, error_info),
    )

    assert result is None
    assert _ack_lost_events(captured) == []


async def test_an_interruption_is_not_this_writes_retry() -> None:
    """A shutdown release can resemble a retry, except for its interrupt bump.

    The original retry failed before committing, then the shutdown writer
    released the same claim behind a hold. The row keeps the actor's prior
    error class, so the interrupt counter is what prevents the stale retry
    from claiming that release as its own outcome.
    """
    backend = InMemoryBackend(clock=FakeClock(start=_START))
    stale = _plant(backend, _running(error_class="ValueError"))
    await backend.mark_interrupted(
        stale.id,
        _WRITE_WORKER,
        attempt=stale.attempt,
        claim_epoch=stale.claim_epoch,
        hold=timedelta(seconds=30),
    )
    error_info = _error_info()

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_failed_or_retry",
        _infra_failure_once(_retry_write(backend, stale, error_info, timedelta(seconds=5))),
        retry_ack_recovery(backend, stale, error_info),
    )

    assert result is None
    assert _ack_lost_events(captured) == []


async def test_an_interruption_is_not_this_writes_consuming_retry_after() -> None:
    """A held shutdown release is not proof that RetryAfter scheduled the row."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))
    stale = _plant(backend, _running())
    await backend.mark_interrupted(
        stale.id,
        _WRITE_WORKER,
        attempt=stale.attempt,
        claim_epoch=stale.claim_epoch,
        hold=timedelta(seconds=30),
    )
    delay = timedelta(seconds=5)

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_retry_after",
        _infra_failure_once(
            partial(
                backend.mark_retry_after,
                stale.id,
                _WRITE_WORKER,
                delay,
                consume_budget=True,
                attempt=stale.attempt,
                claim_epoch=stale.claim_epoch,
            )
        ),
        retry_after_ack_recovery(backend, stale, consume_budget=True, delay=delay),
    )

    assert result == "noop"
    assert _ack_lost_events(captured) == []


async def test_a_sweep_re_pended_row_is_not_this_writes_consuming_retry_after() -> None:
    """A consuming retry keeps its attempt epoch, and so does the reclaim
    sweep's re-pend of this very claim, so a ``pending`` row cannot prove
    which writer moved it for a positive delay: the outcome stays a noop
    rather than crediting a reclaimed row as this attempt's retry."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after", blips=1)
    stale = _running()
    _plant(
        backend,
        replace(
            stale,
            status="pending",
            locked_by_worker=None,
            error_class="WorkerCrashed",
            finished_at=None,
        ),
    )
    delay = timedelta(seconds=5)

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            stale.id,
            _WRITE_WORKER,
            delay,
            consume_budget=True,
            attempt=stale.attempt,
            claim_epoch=stale.claim_epoch,
        ),
        retry_after_ack_recovery(backend, stale, consume_budget=True, delay=delay),
    )

    assert result == "noop"
    assert _ack_lost_events(captured) == []


async def test_a_sweep_re_pended_row_is_not_this_writes_zero_delay_consuming_retry_after() -> None:
    """Even for a zero-delay consuming retry, a reclaim-sweep ``pending`` row
    stays a noop: the sweep leaves ``last_heartbeat_at`` set and records a
    ``crashed`` attempt rather than a ``RetryAfter`` attempt."""
    clock = FakeClock(start=_START)
    backend = _LostAckBackend(clock=clock, lost_write="mark_retry_after", blips=1)
    stale, worker_id = await _running_job(backend, retry_kind="transient", max_attempts=3)
    clock.advance(timedelta(seconds=120))
    reclaimed = await backend.reclaim_expired_locks(
        cancel_grace=timedelta(seconds=5),
        cleanup_grace=timedelta(seconds=5),
    )
    assert reclaimed == 1
    re_pended = await backend.get(stale.id)
    assert re_pended is not None and re_pended.status == "pending"

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            stale.id,
            worker_id,
            timedelta(0),
            consume_budget=True,
            attempt=stale.attempt,
            claim_epoch=stale.claim_epoch,
        ),
        retry_after_ack_recovery(backend, stale, consume_budget=True, delay=timedelta(0)),
    )

    assert result == "noop"
    assert _ack_lost_events(captured) == []


async def test_a_sweep_cancelled_row_is_not_this_writes_cancel() -> None:
    """A cancel the sweep wrote carries no cancel-origin marker, so the
    read-back refuses to announce it as this attempt's cancellation."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_cancelled", blips=1)
    stale = _running()
    _plant(
        backend,
        replace(
            stale,
            status="cancelled",
            locked_by_worker=None,
            finished_at=_START,
            error_class=None,
        ),
    )

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_cancelled",
        partial(
            backend.mark_cancelled,
            stale.id,
            _WRITE_WORKER,
            attempt=stale.attempt,
            claim_epoch=stale.claim_epoch,
        ),
        cancelled_ack_recovery(backend, stale),
    )

    assert result is None
    assert _ack_lost_events(captured) == []


async def test_a_plain_snoozes_deadline_failure_stays_a_noop() -> None:
    """The plain-snooze deadline row is byte-identical to the sweep's and the
    shutdown release's, so the read-back fails closed rather than guess."""
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_snoozed")
    job = _plant(backend, _running(schedule_to_close=_START))

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_snoozed",
        partial(
            backend.mark_snoozed,
            job.id,
            _WRITE_WORKER,
            timedelta(seconds=30),
            outcome="snoozed",
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        snoozed_ack_recovery(backend, job, outcome="snoozed"),
    )

    assert result == "noop"
    row = await backend.get(job.id)
    assert row is not None and row.status == "failed"
    assert _ack_lost_events(captured) == []


async def test_a_retry_afters_deadline_failure_stays_a_noop() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_retry_after")
    job = _plant(backend, _running(schedule_to_close=_START))
    delay = timedelta(seconds=30)

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_retry_after",
        partial(
            backend.mark_retry_after,
            job.id,
            _WRITE_WORKER,
            delay,
            consume_budget=True,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        retry_after_ack_recovery(backend, job, consume_budget=True, delay=delay),
    )

    assert result == "noop"
    row = await backend.get(job.id)
    assert row is not None and row.status == "failed"
    assert _ack_lost_events(captured) == []


async def test_an_interruptions_deadline_failure_stays_a_noop() -> None:
    backend = _LostAckBackend(clock=FakeClock(start=_START), lost_write="mark_interrupted")
    job = _plant(backend, _running(schedule_to_close=_START))

    result, captured = await _terminal_write(
        backend,
        job,
        "mark_interrupted",
        partial(
            backend.mark_interrupted,
            job.id,
            _WRITE_WORKER,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            hold=timedelta(seconds=30),
        ),
        interrupted_ack_recovery(backend, job),
    )

    assert result == "noop"
    row = await backend.get(job.id)
    assert row is not None and row.status == "failed"
    assert _ack_lost_events(captured) == []


@pytest.mark.parametrize(
    "escaped_on_store", [False, True], ids=["stored-verbatim", "stored-escaped"]
)
async def test_an_unencodable_error_message_still_recovers(escaped_on_store: bool) -> None:
    """Postgres escapes unencodable error text before binding it while the
    in-memory twin stores it verbatim; the read-back accepts either spelling,
    so an actor's own message survives both backends."""
    written = "bad name: \udcff"
    stored = sanitize_surrogates(written) if escaped_on_store else written
    backend = _LostAckBackend(
        clock=FakeClock(start=_START), lost_write="mark_failed_or_retry", blips=1
    )
    stale = _running()
    _plant(
        backend,
        replace(
            stale,
            status="failed",
            finished_at=_START,
            locked_by_worker=None,
            error_class="ValueError",
            error_message=stored,
            error_traceback=None,
        ),
    )
    error_info = ErrorInfo(error_class="ValueError", error_message=written, error_traceback=None)

    result, captured = await _terminal_write(
        backend,
        stale,
        "mark_failed_or_retry",
        _terminal_failure_write(backend, stale, error_info),
        failed_ack_recovery(backend, stale, error_info),
    )

    assert result is not None and result.status == "failed"
    assert len(_ack_lost_events(captured)) == 1
