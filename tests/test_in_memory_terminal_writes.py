"""Tests for InMemoryBackend terminal-write side effects.

Covers job_attempts written inside terminal methods (not by
external callers), job_events writes, cancel_phase
preservation on mark_cancelled, cancel-slate reset on
transient retry, mark_abandoned cancel_phase=2
guard, write_cancel_request / write_cancel_escalation
event rows, and WorkerOwnershipMismatch from mark_failed_or_retry.
"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from pydantic import BaseModel, TypeAdapter

from taskq._ids import new_job_id, new_uuid
from taskq.actor import actor
from taskq.actor_config import ActorConfig
from taskq.backend._protocol import CancelPhase, EnqueueArgs, ErrorInfo, JobId, RetryKind
from taskq.client import JobHandle, JobsClient
from taskq.exceptions import ResultUnavailable, WorkerOwnershipMismatch
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

# ── Helpers ────────────────────────────────────────────────────────────

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _make_backend(
    cancellation_grace: timedelta = timedelta(seconds=30),
    cleanup_grace: timedelta = timedelta(seconds=30),
) -> InMemoryBackend:
    return InMemoryBackend(
        clock=FakeClock(_START),
        cancellation_grace_period=cancellation_grace,
        cleanup_grace_period=cleanup_grace,
    )


async def _enqueue_and_dispatch(
    backend: InMemoryBackend,
    actor: str = "test_actor",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
    schedule_to_close: datetime | None = None,
) -> tuple[JobId, UUID]:
    """Enqueue a job and dispatch it, returning (job_id, worker_id)."""
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    if actor not in backend._actor_configs_meta:  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend.register_actor_config(actor=actor)
    args = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload={"key": "value"},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=_START,
        schedule_to_close=schedule_to_close,
    )
    await backend.enqueue(args)
    worker_id = backend._worker_id  # type: ignore[reportPrivateUsage]  # Why: test-only private access
    dispatched = await backend.dispatch_batch(
        worker_id,
        [queue],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    assert len(dispatched) == 1
    return dispatched[0].id, worker_id


def _set_cancel_phase(backend: InMemoryBackend, job_id: JobId, phase: int) -> None:
    row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
    backend._jobs[job_id] = replace(row, cancel_phase=phase)  # type: ignore[reportPrivateUsage]  # Why: test-only private access


def _set_cancel_state(backend: InMemoryBackend, job_id: JobId, phase: CancelPhase) -> None:
    """Stamp a full in-flight cancel onto the row: phase + requested-at.

    write_cancel_request sets both columns together, so retry-arm tests
    must exercise the pair, not the phase alone.
    """
    row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
    backend._jobs[job_id] = replace(  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        row, cancel_phase=phase, cancel_requested_at=_START
    )


# ── terminal write idempotency + single attempt/event ──────────


class TestTerminalWriteIdempotency:
    """enqueue → dispatch → mark_succeeded returns its row; second call
    returns None; exactly one AttemptRow and one EventRow.
    """

    async def test_mark_succeeded_single_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        r1 = await backend.mark_succeeded(
            job_id, wid, result={"ok": True}, attempt=1, claim_epoch=1
        )
        assert r1 is not None and r1.status == "succeeded"

        r2 = await backend.mark_succeeded(job_id, wid, result=None, attempt=1, claim_epoch=1)
        assert r2 is None

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "succeeded"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["from_state"] == "running"
        assert state_changes[0].detail["to_state"] == "succeeded"

    async def test_mark_failed_or_retry_terminal_single_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=1)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        result = await backend.mark_failed_or_retry(
            job_id, wid, error_info, None, attempt=1, claim_epoch=1
        )
        assert result.status == "failed"

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"
        assert attempts[0].error_class == "ValueError"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["to_state"] == "failed"
        assert state_changes[0].detail["error_class"] == "ValueError"

    async def test_mark_cancelled_single_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        r1 = await backend.mark_cancelled(job_id, wid, attempt=1, claim_epoch=1)
        assert r1 is not None and r1.status == "cancelled"

        r2 = await backend.mark_cancelled(job_id, wid, attempt=1, claim_epoch=1)
        assert r2 is None

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "cancelled"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["to_state"] == "cancelled"


# ── ownership mismatch ─────────────────────────────────────────


class TestOwnershipMismatch:
    """dispatch with worker_A; call mark_succeeded with worker_B → None.
    mark_failed_or_retry with wrong worker raises WorkerOwnershipMismatch.
    """

    async def test_row_returning_wrong_worker_returns_none(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        wrong_worker = new_uuid()

        assert (
            await backend.mark_succeeded(job_id, wrong_worker, None, attempt=1, claim_epoch=1)
            is None
        )
        assert await backend.mark_cancelled(job_id, wrong_worker, attempt=1, claim_epoch=1) is None

        assert (
            await backend.mark_snoozed(
                job_id, wrong_worker, timedelta(seconds=30), attempt=1, claim_epoch=1
            )
            == "noop"
        )

    async def test_mark_failed_or_retry_wrong_worker_raises(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        wrong_worker = new_uuid()

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                job_id, wrong_worker, error_info, None, attempt=1, claim_epoch=1
            )

    async def test_mark_failed_or_retry_already_terminal_raises(self) -> None:
        """Already-terminal raises WorkerOwnershipMismatch (PG rowcount=0)."""
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        await backend.mark_succeeded(job_id, wid, None, attempt=1, claim_epoch=1)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch) as exc_info:
            await backend.mark_failed_or_retry(
                job_id, wid, error_info, None, attempt=1, claim_epoch=1
            )
        assert exc_info.value.job_id == job_id
        assert exc_info.value.expected == wid
        # The succeeded row cleared its lock holder (PG's mark_succeeded
        # set clause), so the diagnostic reads actual=None - exactly the
        # owner PG's _select_owner would report for a terminal row.
        assert exc_info.value.actual is None


# ── mark_failed_or_retry on terminal states raises ────────────


class TestMarkFailedOrRetryOnTerminalStatesRaises:
    """mark_failed_or_retry raises WorkerOwnershipMismatch on every
    terminal status (succeeded, failed, cancelled, crashed, abandoned).
    """

    @pytest.mark.parametrize(
        "terminal_status", ["succeeded", "failed", "cancelled", "crashed", "abandoned"]
    )
    async def test_terminal_status_raises(self, terminal_status: str) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend._jobs[job_id] = replace(  # type: ignore[reportPrivateUsage]  # Why: test-only private access
            row,
            status=terminal_status,
            locked_by_worker=None,
            lock_expires_at=None,
            finished_at=_START,
        )

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch) as exc_info:
            await backend.mark_failed_or_retry(job_id, wid, error_info, None)
        assert exc_info.value.job_id == job_id
        assert exc_info.value.expected == wid
        assert exc_info.value.actual is None


# ── every terminal/snooze writes exactly one AttemptRow ────────


class TestSingleAttemptRowPerTransition:
    """every terminal/snooze transition writes exactly one AttemptRow
    and the appropriate EventRow(s).  write_cancel_request on running writes
    no AttemptRow, exactly one EventRow with kind='cancel_request'.
    """

    async def test_mark_succeeded_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        await backend.mark_succeeded(job_id, wid, None, attempt=1, claim_epoch=1)

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "succeeded"

        events = await backend.get_events(job_id)
        assert len(events) == 1
        assert events[0].kind == "state_change"

    async def test_mark_failed_terminal_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=1)
        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        await backend.mark_failed_or_retry(job_id, wid, error_info, None, attempt=1, claim_epoch=1)

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"

        events = await backend.get_events(job_id)
        assert len(events) == 1
        assert events[0].kind == "state_change"

    async def test_mark_failed_retry_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3)
        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="transient",
            error_traceback=None,
        )
        await backend.mark_failed_or_retry(
            job_id,
            wid,
            error_info,
            retry_delay=timedelta(seconds=10),
            attempt=1,
            claim_epoch=1,
        )

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"

        events = await backend.get_events(job_id)
        assert len(events) == 1
        assert events[0].kind == "state_change"
        assert events[0].detail["to_state"] == "scheduled"

    async def test_mark_cancelled_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        await backend.mark_cancelled(job_id, wid, attempt=1, claim_epoch=1)

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "cancelled"

        events = await backend.get_events(job_id)
        assert len(events) == 1
        assert events[0].kind == "state_change"

    async def test_mark_snoozed_attempt_and_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        await backend.mark_snoozed(job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1)

        # A snooze is a deferral, not an execution: no attempt row and no
        # event row - the row's snooze_count is its whole durable record.
        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 0

        events = await backend.get_events(job_id)
        assert len(events) == 0

    async def test_write_cancel_request_running_no_attempt_one_event(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        await backend.write_cancel_request(job_id, "test reason")

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 0

        events = await backend.get_events(job_id)
        assert len(events) == 1
        cancel_events = [e for e in events if e.kind == "cancel_request"]
        assert len(cancel_events) == 1
        assert cancel_events[0].detail["reason"] == "test reason"


# ── mark_snoozed idempotency and metadata merge ───────────────


class TestMarkSnoozedIdempotencyAndMetadataMerge:
    """mark_snoozed idempotency, metadata merge, AttemptRow outcome."""

    async def test_first_call_true_second_false(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        delay = timedelta(seconds=30)
        r1 = await backend.mark_snoozed(job_id, wid, delay, attempt=1, claim_epoch=1)
        assert r1 == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.locked_by_worker is None

        r2 = await backend.mark_snoozed(job_id, wid, delay, attempt=1, claim_epoch=1)
        assert r2 == "noop"

    async def test_metadata_update_merges(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        delay = timedelta(seconds=30)
        await backend.mark_snoozed(
            job_id,
            wid,
            delay,
            metadata_update={"a": 1},
            attempt=1,
            claim_epoch=1,
        )

        row = await backend.get(job_id)
        assert row is not None
        assert row.metadata["a"] == 1

    async def test_metadata_update_none_preserves_existing(self) -> None:
        """metadata_update=None preserves existing metadata (COALESCE behaviour)."""
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        delay = timedelta(seconds=30)
        await backend.mark_snoozed(
            job_id,
            wid,
            delay,
            metadata_update={"existing": 42},
            attempt=1,
            claim_epoch=1,
        )

        # Snooze again won't work (already scheduled), but test the
        # metadata_update=None path with a fresh job
        job_id2, wid2 = await _enqueue_and_dispatch(backend)
        # Set some metadata on the row first
        row = backend._jobs[job_id2]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend._jobs[job_id2] = replace(row, metadata={"pre": "existing"})  # type: ignore[reportPrivateUsage]  # Why: test-only private access

        await backend.mark_snoozed(
            job_id2, wid2, delay, metadata_update=None, attempt=1, claim_epoch=1
        )
        row2 = await backend.get(job_id2)
        assert row2 is not None
        assert row2.metadata == {"pre": "existing"}

    async def test_snoozed_attempt_outcome(self) -> None:
        """A plain snooze counts itself on the row's snooze counter and
        writes no attempt row (a deferral is not an execution)."""
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        delay = timedelta(seconds=30)
        await backend.mark_snoozed(job_id, wid, delay, attempt=1, claim_epoch=1)

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 0

        row = await backend.get(job_id)
        assert row is not None
        assert row.snooze_count == 1
        assert row.rate_limit_blocked_count == 0


# ── mark_abandoned idempotency with cancel_phase=2 guard ──────


class TestMarkAbandonedCancelPhaseGuard:
    """mark_abandoned idempotency with cancel_phase=2 guard."""

    async def test_cancel_phase2_succeeds(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        _set_cancel_phase(backend, job_id, 2)

        r1 = await backend.mark_abandoned(job_id)
        assert r1 is True

        r2 = await backend.mark_abandoned(job_id)
        assert r2 is False  # status now 'abandoned'

    async def test_cancel_phase1_fails(self) -> None:
        """cancel_phase=1 on a running row → predicate miss."""
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        _set_cancel_phase(backend, job_id, 1)

        result = await backend.mark_abandoned(job_id)
        assert result is False

    async def test_cancel_phase0_fails(self) -> None:
        """cancel_phase=0 on a running row → predicate miss."""
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        # cancel_phase is already 0 by default

        result = await backend.mark_abandoned(job_id)
        assert result is False

    async def test_abandoned_attempt_outcome_is_cancelled(self) -> None:
        """Abandoned writes outcome='cancelled', not 'abandoned'."""
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        _set_cancel_phase(backend, job_id, 2)

        await backend.mark_abandoned(job_id)

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "cancelled"

    async def test_abandoned_event_row(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        _set_cancel_phase(backend, job_id, 2)

        await backend.mark_abandoned(job_id)

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["from_state"] == "running"
        assert state_changes[0].detail["to_state"] == "abandoned"

    async def test_abandon_counts_on_the_abandoned_series(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An applied abandon is the only producer of taskq.jobs.abandoned -
        the series TaskQAbandonedJobs pages on - labelled by the row's
        actor; a predicate miss records nothing."""
        from taskq.testing.otel import counter_data_points, setup_meter

        reader = setup_meter(monkeypatch)
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)

        assert await backend.mark_abandoned(job_id) is False  # cancel_phase 0: miss
        assert counter_data_points(reader, "taskq.jobs.abandoned") == []

        _set_cancel_phase(backend, job_id, 2)
        assert await backend.mark_abandoned(job_id) is True

        points = counter_data_points(reader, "taskq.jobs.abandoned")
        row = await backend.get(job_id)
        assert row is not None
        assert [(p.value, dict(p.attributes or {})) for p in points] == [(1, {"actor": row.actor})]


# ── attempt-epoch fencing (same worker, later attempt) ─────────────────


def _bump_to_attempt(backend: InMemoryBackend, job_id: JobId, attempt: int) -> None:
    """Move a running, worker-owned row to a later attempt epoch.

    The same-worker reclaim/redispatch shape: the row stays ``running``
    and owned by the same worker, but the attempt epoch advanced (sweep
    re-pended it, dispatch re-claimed it at attempt + 1). A handler
    suspended since the earlier epoch must not be able to terminalise
    the new one.
    """
    row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
    backend._jobs[job_id] = replace(  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        row,
        attempt=attempt,
        # A real reclaim + redispatch also advances the claim epoch (the
        # twin's claim bumps it every claim); the simulated redispatch
        # must move both or the fence under test is not the shipped one.
        claim_epoch=row.claim_epoch + 1,
    )


class TestAttemptEpochFencing:
    """A terminal write fenced on the attempt epoch no-ops a stale attempt.

    The worker fence (``status='running' and locked_by_worker=$n``) cannot
    distinguish attempt N's stale handler from attempt N+1's live one on
    the same worker after a reclaim/redispatch; the attempt conjunct is
    the second, deeper fence. A write that fences on the current attempt
    epoch (``attempt == $attempt``) guards against a stale handler's
    terminal write landing on a row it no longer owns after the same worker
    reclaimed and redispatched it. Every write that cannot present the
    row's CURRENT attempt - a stale epoch, or no epoch at all - must
    no-op through the same machinery as the worker fence.
    """

    async def test_mark_succeeded_stale_attempt_no_ops(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        assert await backend.mark_succeeded(job_id, wid, None, attempt=1, claim_epoch=1) is None, (
            "a stale attempt's success write must not terminate the redispatched attempt"
        )
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "running" and row.attempt == 2

    async def test_mark_succeeded_without_attempt_no_ops(self) -> None:
        """A write that cannot present any attempt epoch must not land.

        This is the adversarial review pin's exact shape
        (``mark_succeeded(job_id, worker_id, None)``): a caller with no
        attempt-identity snapshot is indistinguishable from the stale
        handler and must be fenced out, never allowed to terminate a row
        whose epoch it cannot prove.
        """
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        assert await backend.mark_succeeded(job_id, wid, None) is None
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "running"

    async def test_mark_succeeded_live_attempt_lands(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        landed = await backend.mark_succeeded(job_id, wid, None, attempt=2, claim_epoch=2)
        assert landed is not None and landed.status == "succeeded"
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "succeeded"

    async def test_mark_cancelled_stale_attempt_no_ops(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        assert await backend.mark_cancelled(job_id, wid, attempt=1, claim_epoch=1) is None
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "running"

    async def test_mark_cancelled_without_attempt_no_ops(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        assert await backend.mark_cancelled(job_id, wid) is None

    async def test_mark_cancelled_live_attempt_lands(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        assert await backend.mark_cancelled(job_id, wid, attempt=2, claim_epoch=2) is not None

    async def test_mark_snoozed_stale_attempt_no_ops(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "noop"
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "running"

    async def test_mark_snoozed_without_attempt_no_ops(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        result = await backend.mark_snoozed(job_id, wid, timedelta(seconds=30))
        assert result == "noop"

    async def test_mark_snoozed_live_attempt_lands(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=2, claim_epoch=2
        )
        assert result == "scheduled"

    async def test_mark_retry_after_stale_attempt_no_ops(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), attempt=1, claim_epoch=1
        )
        assert result == "noop"
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "running"

    async def test_mark_retry_after_live_attempt_lands(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=False, attempt=2, claim_epoch=2
        )
        assert result == "scheduled"

    async def test_mark_failed_or_retry_stale_attempt_raises_mismatch(self) -> None:
        """The failure family mirrors PG: a fenced-out write raises
        ``WorkerOwnershipMismatch`` (rowcount 0 → the same raise the worker
        fence produces), which ``safe_mark_failed_or_retry`` converts to
        the None the handler treats as a no-op."""
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _bump_to_attempt(backend, job_id, 2)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                job_id, wid, error_info, None, attempt=1, claim_epoch=1
            )
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "running"

    async def test_mark_failed_or_retry_without_attempt_raises_mismatch(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(job_id, wid, error_info, None)

    async def test_mark_failed_or_retry_live_attempt_lands(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3)
        _bump_to_attempt(backend, job_id, 2)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="transient",
            error_traceback=None,
        )
        result = await backend.mark_failed_or_retry(
            job_id, wid, error_info, timedelta(seconds=10), attempt=2, claim_epoch=2
        )
        assert result.status == "scheduled"


# ── wrong worker_id handling across all terminal methods ───────


class TestWrongWorkerIdHandling:
    """every fenced terminal write answers its fence outcome (not raise)
       when called on a running row with the wrong worker_id, EXCEPT
    mark_failed_or_retry which raises WorkerOwnershipMismatch per
    """

    async def test_mark_succeeded_wrong_worker_none(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        assert (
            await backend.mark_succeeded(job_id, new_uuid(), None, attempt=1, claim_epoch=1) is None
        )

    async def test_mark_cancelled_wrong_worker_none(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        assert await backend.mark_cancelled(job_id, new_uuid(), attempt=1, claim_epoch=1) is None

    async def test_mark_snoozed_wrong_worker_false(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        assert (
            await backend.mark_snoozed(
                job_id, new_uuid(), timedelta(seconds=30), attempt=1, claim_epoch=1
            )
            == "noop"
        )

    async def test_mark_failed_or_retry_wrong_worker_raises(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)
        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                job_id, new_uuid(), error_info, None, attempt=1, claim_epoch=1
            )


# ── mark_cancelled preserves cancel_phase ─────────────────────


class TestMarkCancelledPreservesCancelPhase:
    """mark_cancelled on a running row with cancel_phase=1
    leaves cancel_phase=1 on the cancelled row.  Same with cancel_phase=2.
    """

    async def test_cancel_phase_preserved_on_mark_cancelled_phase1(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _set_cancel_phase(backend, job_id, 1)

        await backend.mark_cancelled(job_id, wid, attempt=1, claim_epoch=1)
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "cancelled"
        assert row.cancel_phase == 1

    async def test_cancel_phase_preserved_on_mark_cancelled_phase2(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        _set_cancel_phase(backend, job_id, 2)

        await backend.mark_cancelled(job_id, wid, attempt=1, claim_epoch=1)
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "cancelled"
        assert row.cancel_phase == 2


# ── PayloadValidationError through mark_failed_or_retry ────────


class TestPayloadValidationErrorThroughMarkFailedOrRetry:
    """PayloadValidationError path through mark_failed_or_retry.
    Verifies the write surface - the non-retryable classifier.
    """

    async def test_payload_validation_error_terminal_failure(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=1)

        raw_payload = {"bad": "data"}
        error_info = ErrorInfo(
            error_class="PayloadValidationError",
            error_message=str(raw_payload),
            error_traceback=None,
        )
        result = await backend.mark_failed_or_retry(
            job_id, wid, error_info, None, attempt=1, claim_epoch=1
        )

        assert result.status == "failed"
        assert result.error_class == "PayloadValidationError"
        assert str(raw_payload) in (result.error_message or "")

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"
        assert attempts[0].error_class == "PayloadValidationError"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["to_state"] == "failed"
        assert state_changes[0].detail["error_class"] == "PayloadValidationError"


# ── write_cancel_request on pending/scheduled ──────────────────


class TestWriteCancelRequestOnPendingScheduled:
    """write_cancel_request on a pending job: status becomes
    'cancelled', finished_at is set, no AttemptRow, two EventRows
    (one state_change, one cancel_request).  Same for scheduled.
    """

    async def test_pending_cancel_no_attempt_two_events(self) -> None:
        backend = _make_backend()
        args = EnqueueArgs(
            id=new_job_id(),
            actor="a",
            queue="q",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        )
        row = await backend.enqueue(args)
        assert row.status == "pending"

        result = await backend.write_cancel_request(row.id, "user request")
        assert result is True

        updated = await backend.get(row.id)
        assert updated is not None
        assert updated.status == "cancelled"
        assert updated.finished_at is not None

        attempts = await backend.get_attempts(row.id)
        assert len(attempts) == 0

        events = await backend.get_events(row.id)
        assert len(events) == 2
        kinds = [e.kind for e in events]
        assert "state_change" in kinds
        assert "cancel_request" in kinds

        state_event = next(e for e in events if e.kind == "state_change")
        assert state_event.detail["from_state"] == "pending"
        assert state_event.detail["to_state"] == "cancelled"

        cancel_event = next(e for e in events if e.kind == "cancel_request")
        assert cancel_event.detail["reason"] == "user request"

    async def test_scheduled_cancel_no_attempt_two_events(self) -> None:
        backend = _make_backend()
        future = _START + timedelta(hours=1)
        args = EnqueueArgs(
            id=new_job_id(),
            actor="a",
            queue="q",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=future,
        )
        row = await backend.enqueue(args)
        assert row.status == "scheduled"

        result = await backend.write_cancel_request(row.id, None)
        assert result is True

        updated = await backend.get(row.id)
        assert updated is not None
        assert updated.status == "cancelled"

        attempts = await backend.get_attempts(row.id)
        assert len(attempts) == 0

        events = await backend.get_events(row.id)
        assert len(events) == 2
        kinds = [e.kind for e in events]
        assert "state_change" in kinds
        assert "cancel_request" in kinds


# ── write_cancel_request on running ────────────────────────────


class TestWriteCancelRequestOnRunning:
    """write_cancel_request on a running job:
    cancel_requested_at set, cancel_phase==1, one EventRow (cancel_request).
    Second call returns False, no duplicate EventRow.
    """

    async def test_running_cancel_sets_phase1(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)

        r1 = await backend.write_cancel_request(job_id, "please stop")
        assert r1 is True

        row = await backend.get(job_id)
        assert row is not None
        assert row.cancel_requested_at is not None
        assert row.cancel_phase == 1
        assert row.status == "running"

        events = await backend.get_events(job_id)
        assert len(events) == 1
        cancel_events = [e for e in events if e.kind == "cancel_request"]
        assert len(cancel_events) == 1
        assert cancel_events[0].detail["reason"] == "please stop"

    async def test_second_cancel_returns_false_no_duplicate_event(self) -> None:
        backend = _make_backend()
        job_id, _wid = await _enqueue_and_dispatch(backend)

        await backend.write_cancel_request(job_id, None)
        r2 = await backend.write_cancel_request(job_id, None)
        assert r2 is False

        events = await backend.get_events(job_id)
        assert len(events) == 1  # the cancel_request alone (no duplicate)


# ── write_cancel_escalation events ────────────────────────────


class TestWriteCancelEscalationEvents:
    """write_cancel_escalation(phase=1) raises ValueError.
    write_cancel_escalation(phase=2) after setting cancel_phase=1
    returns True; cancel_phase is now 2; one EventRow written with
    cancel_phase_from=1, cancel_phase_to=2.
    """

    async def test_phase1_raises_valueerror(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        with pytest.raises(ValueError, match="phase=2"):
            await backend.write_cancel_escalation(job_id, wid, 1)  # type: ignore[arg-type]  # Why: Literal[2] not narrowed from int literal by pyright

    async def test_phase2_writes_event(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        # Set cancel_phase=1 first
        await backend.write_cancel_request(job_id, None)

        r = await backend.write_cancel_escalation(job_id, wid, 2)  # type: ignore[arg-type]  # Why: Literal[2] not narrowed from int literal by pyright
        assert r is True

        row = await backend.get(job_id)
        assert row is not None
        assert row.cancel_phase == 2

        events = await backend.get_events(job_id)
        # write_cancel_request wrote one, write_cancel_escalation wrote one
        assert len(events) == 2

        escalation_events = [
            e for e in events if e.kind == "state_change" and "cancel_phase_from" in e.detail
        ]
        assert len(escalation_events) == 1
        assert escalation_events[0].detail["cancel_phase_from"] == 1
        assert escalation_events[0].detail["cancel_phase_to"] == 2
        assert escalation_events[0].detail["from_state"] == "running"
        assert escalation_events[0].detail["to_state"] == "running"

    async def test_phase2_requires_phase1_precondition(self) -> None:
        """write_cancel_escalation(phase=2) on a cancel_phase=0 row is a no-op.

        The SQL WHERE clause requires cancel_phase=1. cancel_phase=0 means
        no cancel request has been issued yet - escalating directly to phase=2
        would skip the cooperative grace window. The predicate MUST reject this.
        """
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)
        # cancel_phase is 0 at dispatch - no write_cancel_request call

        r = await backend.write_cancel_escalation(job_id, wid, 2)  # type: ignore[arg-type]  # Why: Literal[2] not narrowed from int literal by pyright
        assert r is False  # predicate miss: cancel_phase != 1

        row = await backend.get(job_id)
        assert row is not None
        assert row.cancel_phase == 0  # unchanged


# ── Branch B: cancel slate reset on transient retry ────────────────────


class TestCancelSlateResetOnRetry:
    """Branch B (transient retry) refuses a row carrying an in-flight
    cancel: the retry write fences on ``cancel_phase = 0``, so a
    phase-carrying row matches no arm and the write raises
    WorkerOwnershipMismatch instead of rescheduling. The row stays
    running and the cancel ladder terminalises it on schedule, which
    supersedes the older reset-on-retry contract (c06ba0e): resetting the
    slate let a retryable failure erase an acknowledged operator cancel
    and re-run the actor; refusing the write cannot.

    The reset behaviour itself still exists, on the arms that legitimately
    re-pend a row whose cancel was never in flight: the crash-reclaim
    sweep (_SWEEP_1_SQL), isolate_self, and the release arms all clear
    both columns under their own fences ("the next dispatch doesn't
    immediately re-cancel the retried job").
    """

    async def test_cancel_phase1_refuses_retry(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3)
        _set_cancel_state(backend, job_id, CancelPhase.COOPERATIVE)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="transient",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                job_id,
                wid,
                error_info,
                retry_delay=timedelta(seconds=10),
                attempt=1,
                claim_epoch=1,
            )

        persisted = await backend.get(job_id)
        assert persisted is not None
        assert persisted.status == "running"
        assert persisted.cancel_phase == CancelPhase.COOPERATIVE
        assert persisted.cancel_requested_at is not None

    async def test_cancel_phase2_refuses_retry(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3)
        _set_cancel_state(backend, job_id, CancelPhase.FORCED)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="transient",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                job_id,
                wid,
                error_info,
                retry_delay=timedelta(seconds=10),
                attempt=1,
                claim_epoch=1,
            )

        persisted = await backend.get(job_id)
        assert persisted is not None
        assert persisted.status == "running"
        assert persisted.cancel_phase == CancelPhase.FORCED
        assert persisted.cancel_requested_at is not None


# ── progress_seq / progress_state plumb-through ───────────────────────


class TestProgressFieldsOnTerminalWrites:
    """progress_seq and progress_state are applied to the row on
    terminal writes.
    """

    async def test_mark_succeeded_applies_progress(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        await backend.mark_succeeded(
            job_id,
            wid,
            result={"ok": True},
            progress_seq=5,
            progress_state={"pct": 100},
            attempt=1,
            claim_epoch=1,
        )

        row = await backend.get(job_id)
        assert row is not None
        assert row.progress_seq == 5
        assert row.progress_state == {"pct": 100}

    async def test_mark_failed_applies_progress(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=1)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        await backend.mark_failed_or_retry(
            job_id,
            wid,
            error_info,
            None,
            progress_seq=3,
            progress_state={"step": "failed"},
            attempt=1,
            claim_epoch=1,
        )

        row = await backend.get(job_id)
        assert row is not None
        assert row.progress_seq == 3
        assert row.progress_state == {"step": "failed"}

    async def test_progress_state_none_preserves_existing(self) -> None:
        """progress_state=None preserves the existing row value."""
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        # Set some progress_state first
        row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend._jobs[job_id] = replace(row, progress_state={"existing": True})  # type: ignore[reportPrivateUsage]  # Why: test-only private access

        await backend.mark_succeeded(
            job_id,
            wid,
            None,
            progress_seq=1,
            progress_state=None,
            attempt=1,
            claim_epoch=1,
        )

        updated = await backend.get(job_id)
        assert updated is not None
        assert updated.progress_state == {"existing": True}


# ── Regression: tick_cancel_polling escalation must write EventRow ────


class TestTickCancelPollingEscalationEvent:
    """Regression: tick_cancel_polling phase-2 escalation must delegate to
    write_cancel_escalation so an EventRow is written.  Previously the
    escalation wrote directly to _jobs, skipping the event log.
    """

    async def test_escalation_via_tick_writes_event_row(self) -> None:
        backend = _make_backend(
            cancellation_grace=timedelta(seconds=10),
            cleanup_grace=timedelta(seconds=10),
        )
        job_id, _wid = await _enqueue_and_dispatch(backend)

        # Request cancellation → cancel_phase=1
        await backend.write_cancel_request(job_id, "test")

        # Register cancel event so tick_cancel_polling can observe
        import asyncio

        cancel_event = asyncio.Event()
        backend.register_cancel_event(job_id, cancel_event)

        # First tick: observe cancel_phase=1, record _cancel_observed_at
        await backend.tick_cancel_polling()

        # Advance clock past cancellation grace period
        backend.advance_clock_to(_START + timedelta(seconds=15))

        # Second tick: escalate to phase 2
        await backend.tick_cancel_polling()

        # Verify cancel_phase is now 2
        row = await backend.get(job_id)
        assert row is not None
        assert row.cancel_phase == 2

        # Verify the escalation EventRow was written
        events = await backend.get_events(job_id)
        escalation_events = [
            e
            for e in events
            if e.kind == "state_change"
            and e.detail.get("cancel_phase_from") == 1
            and e.detail.get("cancel_phase_to") == 2
        ]
        assert len(escalation_events) == 1
        assert escalation_events[0].detail["from_state"] == "running"
        assert escalation_events[0].detail["to_state"] == "running"

    async def test_abandonment_via_tick_writes_attempt_and_event(self) -> None:
        """tick_cancel_polling → mark_abandoned path writes both AttemptRow
        and EventRow (already covered by mark_abandoned tests, but this
        verifies the tick-driven path end-to-end).
        """
        backend = _make_backend(
            cancellation_grace=timedelta(seconds=10),
            cleanup_grace=timedelta(seconds=10),
        )
        job_id, _wid = await _enqueue_and_dispatch(backend)

        # Request cancellation → cancel_phase=1
        await backend.write_cancel_request(job_id, "test")

        import asyncio

        cancel_event = asyncio.Event()
        backend.register_cancel_event(job_id, cancel_event)

        # Observe cancel_phase=1
        await backend.tick_cancel_polling()

        # Advance past cancellation grace → escalate to phase 2
        backend.advance_clock_to(_START + timedelta(seconds=15))
        await backend.tick_cancel_polling()

        # Advance past both grace periods → mark abandoned
        backend.advance_clock_to(_START + timedelta(seconds=25))
        await backend.tick_cancel_polling()

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "abandoned"

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "cancelled"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        # Two events: cancel_escalation (running→running) and abandonment (running→abandoned)
        to_states = [e.detail["to_state"] for e in state_changes]
        assert "running" in to_states  # escalation
        assert "abandoned" in to_states  # abandonment


# ── G-1: mark_snoozed leaves attempt untouched ─────────────────────────


class TestSnoozeRefundsAttempt:
    """A snooze refunds the claim's attempt increment (floored at 0), so
    an actor-requested deferral never spends retry budget; dispatch is
    what increments, and only real executions leave the increment
    standing.
    """

    async def test_in_memory_snooze_refunds_attempt(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        row = await backend.get(job_id)
        assert row is not None
        assert row.attempt == 1

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.attempt == 0


# ── G-6: mark_snoozed clears last_heartbeat_at ──────────────────────────


class TestSnoozeClearsLastHeartbeatAt:
    """G-6: mark_snoozed clears last_heartbeat_at on both arms (
    §6.2 lines 1517-1521).
    """

    async def test_in_memory_snooze_clears_last_heartbeat_at(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        row = await backend.get(job_id)
        assert row is not None
        assert row.last_heartbeat_at is not None

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.last_heartbeat_at is None


# ── : snooze-past-deadline guard ────────────────────────────────────


class TestSnoozePastDeadline:
    """when schedule_to_close is set and the snooze delay would
    exceed it, the row transitions to failed instead of scheduled.
    """

    async def test_in_memory_snooze_past_deadline_fails(self) -> None:
        backend = _make_backend()
        deadline = _START + timedelta(seconds=5)
        job_id, wid = await _enqueue_and_dispatch(
            backend,
            schedule_to_close=deadline,
        )

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "failed"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "failed"
        assert row.error_class == "DeadlineExceeded"
        assert row.error_message == "schedule_to_close reached before next dispatch"
        assert row.locked_by_worker is None
        assert row.lock_expires_at is None
        assert row.last_heartbeat_at is None

    async def test_in_memory_snooze_within_deadline_succeeds(self) -> None:
        backend = _make_backend()
        deadline = _START + timedelta(seconds=30)
        job_id, wid = await _enqueue_and_dispatch(
            backend,
            schedule_to_close=deadline,
        )

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=5), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"

    async def test_in_memory_snooze_no_deadline_succeeds(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        result = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

    async def test_snooze_past_deadline_consumer_side_attempt_shape(self) -> None:
        backend = _make_backend()
        deadline = _START + timedelta(seconds=5)
        job_id, wid = await _enqueue_and_dispatch(
            backend,
            schedule_to_close=deadline,
        )

        await backend.mark_snoozed(job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1)

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"
        assert attempts[0].error_class == "DeadlineExceeded"
        assert attempts[0].error_message == "schedule_to_close reached before next dispatch"
        assert attempts[0].started_at is not None
        assert attempts[0].worker_id is not None
        assert attempts[0].worker_id == wid

    async def test_in_memory_snooze_past_deadline_event_row(self) -> None:
        backend = _make_backend()
        deadline = _START + timedelta(seconds=5)
        job_id, wid = await _enqueue_and_dispatch(
            backend,
            schedule_to_close=deadline,
        )

        await backend.mark_snoozed(job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1)

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["from_state"] == "running"
        assert state_changes[0].detail["to_state"] == "failed"
        assert state_changes[0].detail["error_class"] == "DeadlineExceeded"


# ── G-5: mark_snoozed outcome parameter ─────────────────────────────────


class TestSnoozeOutcomeParameter:
    """mark_snoozed accepts an outcome parameter (default "snoozed").

    The denial handler passes outcome="reservation_denied" /
    "rate_limit_denied". A denial is admission backpressure - "come back
    later" - so its whole durable record is the aggregated counter on the
    job row: no attempt row, no event row.
    """

    async def test_in_memory_snooze_outcome_reservation_denied(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        result = await backend.mark_snoozed(
            job_id,
            wid,
            timedelta(seconds=30),
            metadata_update={"awaiting": "reservation:gpu_pool"},
            outcome="reservation_denied",
            attempt=1,
            claim_epoch=1,
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.metadata.get("awaiting") == "reservation:gpu_pool"

        # No attempt row for a denial; the outcome-keyed counter on the
        # row is the denial's whole durable record.
        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 0
        assert row.rate_limit_blocked_count == 1
        assert row.snooze_count == 0

    async def test_in_memory_snooze_outcome_released_leaves_counters_untouched(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        result = await backend.mark_snoozed(
            job_id,
            wid,
            timedelta(seconds=5),
            metadata_update={"released_reason": "isolate-pool-saturated"},
            outcome="released",
            attempt=1,
            claim_epoch=1,
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.attempt == 0
        assert row.snooze_count == 0
        assert row.rate_limit_blocked_count == 0
        assert row.metadata.get("released_reason") == "isolate-pool-saturated"


# ── admission denials carry 429 semantics ───────────────────────────────


class TestDenialNeverConsumesRetryBudget:
    """An admission denial is "come back later", not a failed attempt.

    A rate-limit or reservation denial means the job never ran: no actor
    code executed, nothing failed. Charging it a retry attempt lets a
    queue or rate-limit misconfiguration kill work that never got
    a slot - a job with a retry budget of three dies after three
    denials, having done nothing wrong. So a denial refunds the claim's
    attempt increment exactly like an actor-requested deferral, and the
    job is rescheduled indefinitely until capacity frees or its
    schedule-to-close deadline expires. Contention stays diagnosable
    through the aggregated denial counter on the row.
    """

    @pytest.mark.parametrize("outcome", ["reservation_denied", "rate_limit_denied"])
    async def test_in_memory_denial_refunds_claim_attempt(self, outcome: str) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3)

        row = await backend.get(job_id)
        assert row is not None
        assert row.attempt == 1

        result = await backend.mark_snoozed(
            job_id,
            wid,
            timedelta(seconds=30),
            outcome=outcome,  # type: ignore[arg-type]  # Why: parametrized SnoozeOutcome literal
            attempt=1,
            claim_epoch=1,
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.attempt == 0, "a denial must not spend the job's retry budget"
        assert row.rate_limit_blocked_count == 1
        assert row.snooze_count == 0

    @pytest.mark.parametrize("outcome", ["reservation_denied", "rate_limit_denied"])
    async def test_in_memory_denial_at_budget_ceiling_reschedules(self, outcome: str) -> None:
        """A denial never terminally fails a job by itself.

        Even for a job already sitting at its retry ceiling with no
        schedule-to-close deadline, a denial reschedules. Terminal
        failure on this path belongs to the deadline, never to the
        admission gate.
        """
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3, retry_kind="transient")

        row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend._jobs[job_id] = replace(row, attempt=3, claim_epoch=3)  # type: ignore[reportPrivateUsage]  # Why: test-only private access

        result = await backend.mark_snoozed(
            job_id,
            wid,
            timedelta(seconds=30),
            outcome=outcome,  # type: ignore[arg-type]  # Why: parametrized SnoozeOutcome literal
            attempt=3,
            claim_epoch=3,
        )
        assert result == "scheduled", "a denial must never produce a terminal failure"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.error_class is None
        assert row.rate_limit_blocked_count == 1

        # No per-denial bookkeeping rows: the counter is the record.
        assert len(await backend.get_attempts(job_id)) == 0
        events = await backend.get_events(job_id)
        assert [e for e in events if e.kind == "state_change"] == events[:1]

    async def test_in_memory_repeated_denials_never_exhaust_budget(self) -> None:
        """Indefinite denial is the point: contention must not kill work.

        Denied far more times than the job's retry ceiling allows, the
        job stays reschedulable and the denial counter - the operator's
        only view of the bottleneck - keeps rising.
        """
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3, retry_kind="transient")

        for expected in range(1, 8):
            row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
            backend._jobs[job_id] = replace(
                row,
                status="running",
                locked_by_worker=wid,
                lock_expires_at=_START + timedelta(seconds=60),
                attempt=row.attempt + 1,
                # Each simulated cycle is a reclaim + redispatch, so the
                # claim epoch advances with the attempt (twin's claim).
                claim_epoch=row.claim_epoch + 1,
            )
            current = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
            result = await backend.mark_snoozed(
                job_id,
                wid,
                timedelta(seconds=30),
                outcome="rate_limit_denied",
                attempt=current.attempt,
                claim_epoch=current.claim_epoch,
            )
            assert result == "scheduled", f"denial {expected} terminalised the job"

            row = await backend.get(job_id)
            assert row is not None
            assert row.status == "scheduled"
            assert row.rate_limit_blocked_count == expected

        assert len(await backend.get_attempts(job_id)) == 0


# ── Idempotent noop on second mark_snoozed call ─────────────────────────


class TestSnoozeIdempotentNoop:
    """Second mark_snoozed call on an already-moved row returns "noop"."""

    async def test_in_memory_snooze_idempotent_returns_noop(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        result1 = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result1 == "scheduled"

        result2 = await backend.mark_snoozed(
            job_id, wid, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result2 == "noop"

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 0


# ── mark_retry_after ───────────────────────────────────────────────────


class TestMarkRetryAfterConsumeTrueIncrements:
    """consume_budget=True with budget remaining: attempt unchanged
    (dispatch CTE is the sole increment point), status='scheduled',
    attempt-row outcome='snoozed', error_class='RetryAfter'.
    Returns "scheduled".
    """

    async def test_in_memory_mark_retry_after_consume_true_increments(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        row = await backend.get(job_id)
        assert row is not None
        assert row.attempt == 1

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.attempt == 1
        assert row.scheduled_at == _START + timedelta(seconds=10)
        assert row.locked_by_worker is None
        assert row.lock_expires_at is None
        assert row.last_heartbeat_at is None

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "snoozed"
        assert attempts[0].error_class == "RetryAfter"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["from_state"] == "running"
        assert state_changes[0].detail["to_state"] == "scheduled"


class TestMarkRetryAfterConsumeFalsePreserves:
    """consume_budget=False: the claim's attempt increment is refunded
    (floored at 0), status='scheduled', no attempt/event rows (a
    non-consuming deferral is not an execution), snooze_count
    incremented.  Returns "scheduled".
    """

    async def test_in_memory_mark_retry_after_consume_false_preserves(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        row = await backend.get(job_id)
        assert row is not None
        assert row.attempt == 1

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=False, attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.attempt == 0
        assert row.scheduled_at == _START + timedelta(seconds=10)
        assert row.snooze_count == 1
        assert row.rate_limit_blocked_count == 0

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 0

        events = await backend.get_events(job_id)
        assert len(events) == 0  # the deferral writes no row of any kind


class TestMarkRetryAfterMaxAttemptsFails:
    """With max_attempts=3, retry_kind='transient', attempt=3:
    mark_retry_after(consume_budget=True) → 'failed:MaxAttemptsExceeded',
    error_class='MaxAttemptsExceeded'.
    """

    async def test_in_memory_mark_retry_after_max_attempts_fails(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3, retry_kind="transient")

        row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend._jobs[job_id] = replace(row, attempt=3, claim_epoch=3)  # type: ignore[reportPrivateUsage]  # Why: test-only private access

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=True, attempt=3, claim_epoch=3
        )
        assert result == "failed:MaxAttemptsExceeded"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "failed"
        assert row.error_class == "MaxAttemptsExceeded"
        assert row.error_message == "retry budget exhausted"
        assert row.attempt == 3
        assert row.last_heartbeat_at is None
        assert row.locked_by_worker is None
        assert row.lock_expires_at is None

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"
        assert attempts[0].error_class == "MaxAttemptsExceeded"
        assert attempts[0].error_message == "retry budget exhausted"

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["from_state"] == "running"
        assert state_changes[0].detail["to_state"] == "failed"
        assert state_changes[0].detail["error_class"] == "MaxAttemptsExceeded"


class TestMarkRetryAfterIndefiniteTierIgnoresMaxAttempts:
    """With retry_kind='indefinite', even when attempt + 1 > max_attempts,
    the row goes to 'scheduled', not 'failed'.
    """

    async def test_in_memory_mark_retry_after_indefinite_tier_ignores_max_attempts(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend, max_attempts=3, retry_kind="indefinite")

        row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        backend._jobs[job_id] = replace(row, attempt=5, claim_epoch=5)  # type: ignore[reportPrivateUsage]  # Why: test-only private access

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=True, attempt=5, claim_epoch=5
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.attempt == 5


class TestMarkRetryAfterPastDeadlineFails:
    """schedule_to_close = now() + 5s, delay=30s → 'failed:DeadlineExceeded',
    error_class='DeadlineExceeded'.
    """

    async def test_retry_after_past_deadline_consumer_side_fails(self) -> None:
        backend = _make_backend()
        deadline = _START + timedelta(seconds=5)
        job_id, wid = await _enqueue_and_dispatch(backend, schedule_to_close=deadline)

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=30), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result == "failed:DeadlineExceeded"

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "failed"
        assert row.error_class == "DeadlineExceeded"
        assert row.error_message == "schedule_to_close reached before next dispatch"
        assert row.last_heartbeat_at is None
        assert row.locked_by_worker is None
        assert row.lock_expires_at is None

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1
        assert attempts[0].outcome == "failed"
        assert attempts[0].error_class == "DeadlineExceeded"
        assert attempts[0].error_message == "schedule_to_close reached before next dispatch"
        assert attempts[0].started_at is not None
        assert attempts[0].worker_id is not None
        assert attempts[0].worker_id == wid

        events = await backend.get_events(job_id)
        state_changes = [e for e in events if e.kind == "state_change"]
        assert len(state_changes) == 1
        assert state_changes[0].detail["from_state"] == "running"
        assert state_changes[0].detail["to_state"] == "failed"
        assert state_changes[0].detail["error_class"] == "DeadlineExceeded"


class TestMarkRetryAfterIdempotentNoop:
    """Second call returns "noop", no second attempt row."""

    async def test_in_memory_mark_retry_after_idempotent_noop(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        result1 = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result1 == "scheduled"

        result2 = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result2 == "noop"

        attempts = await backend.get_attempts(job_id)
        assert len(attempts) == 1


class TestMarkRetryAfterClearsLastHeartbeat:
    """last_heartbeat_at is cleared on every transition."""

    async def test_in_memory_mark_retry_after_clears_last_heartbeat(self) -> None:
        backend = _make_backend()
        job_id, wid = await _enqueue_and_dispatch(backend)

        row = await backend.get(job_id)
        assert row is not None
        assert row.last_heartbeat_at is not None

        result = await backend.mark_retry_after(
            job_id, wid, timedelta(seconds=10), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        row = await backend.get(job_id)
        assert row is not None
        assert row.last_heartbeat_at is None


class TestMarkSucceededResultExpiryFallback:
    """result_expires_at resolution at completion: stored override →
    worker-supplied fallback (the @actor literal) → enqueue-time value,
    each applied from the COMPLETION timestamp, never re-pinned to the
    enqueue one.
    """

    async def _enqueue_with_ttl_and_age(
        self,
        backend: InMemoryBackend,
        clock: FakeClock,
        ttl: timedelta,
        queue_wait: timedelta,
    ) -> tuple[JobId, UUID]:
        """Enqueue with a literal TTL, then age the clock as if the job
        sat in the queue past its TTL before completing."""
        args = EnqueueArgs(
            id=new_job_id(),
            actor="test_actor",
            queue="default",
            payload={"key": "value"},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
            result_ttl=ttl,
        )
        await backend.enqueue(args)
        worker_id = backend._worker_id  # type: ignore[reportPrivateUsage]  # Why: test-only private access
        dispatched = await backend.dispatch_batch(
            worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
        )
        assert len(dispatched) == 1
        clock.advance(queue_wait)
        return dispatched[0].id, worker_id

    async def test_cleared_stored_ttl_falls_back_to_literal_at_completion(self) -> None:
        """The reported bug: stored result_ttl cleared to NULL, job sat in
        the queue longer than its TTL - the result must not complete
        already expired. The worker's fallback literal is applied from
        the completion timestamp, so the result outlives the sweep."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        # Row exists with result_ttl NULL - the operator's cleared override.
        backend.register_actor_configs(
            [ActorConfig(actor="test_actor", max_concurrent=None, queue="default")]
        )

        ttl = timedelta(seconds=5)
        job_id, wid = await self._enqueue_with_ttl_and_age(
            backend, clock, ttl, queue_wait=timedelta(seconds=45)
        )

        ok = await backend.mark_succeeded(
            job_id, wid, {"ok": True}, fallback_result_ttl=ttl, attempt=1, claim_epoch=1
        )
        assert ok is not None

        row = await backend.get(job_id)
        assert row is not None
        assert row.result == {"ok": True}
        # Completion happened at _START + 45s; expiry must be completion+5s,
        # a future timestamp - not the enqueue-pinned _START+5s (40s past).
        assert row.result_expires_at == clock.now() + ttl

    async def test_stored_ttl_wins_over_fallback_at_completion(self) -> None:
        """Operator override beats the worker's fallback literal."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor_configs(
            [
                ActorConfig(
                    actor="test_actor",
                    max_concurrent=None,
                    queue="default",
                    result_ttl=300.0,
                )
            ]
        )

        ttl = timedelta(seconds=5)
        job_id, wid = await self._enqueue_with_ttl_and_age(
            backend, clock, ttl, queue_wait=timedelta(seconds=45)
        )

        ok = await backend.mark_succeeded(
            job_id, wid, {"ok": True}, fallback_result_ttl=ttl, attempt=1, claim_epoch=1
        )
        assert ok is not None

        row = await backend.get(job_id)
        assert row is not None
        assert row.result_expires_at == clock.now() + timedelta(seconds=300)

    async def test_no_stored_no_fallback_keeps_enqueue_pinned_value(self) -> None:
        """Third COALESCE arm: neither a stored override nor a fallback
        literal (e.g. a completing worker that predates the literal) -
        the enqueue-time value is all there is to keep."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor_configs(
            [ActorConfig(actor="test_actor", max_concurrent=None, queue="default")]
        )

        ttl = timedelta(seconds=5)
        job_id, wid = await self._enqueue_with_ttl_and_age(
            backend, clock, ttl, queue_wait=timedelta(seconds=45)
        )

        ok = await backend.mark_succeeded(job_id, wid, {"ok": True}, attempt=1, claim_epoch=1)
        assert ok is not None

        # The pinned expiry is already 40s in the past at completion, so
        # the public get() read reports the post-sweep view (result gone -
        # pinned by TestGetExpiredResults below). This test pins the write:
        # what mark_succeeded kept in storage, read directly.
        stored = backend._jobs[job_id]  # type: ignore[reportPrivateUsage]  # Why: test-only private access to pin the stored write; the public get() path now applies read-side result expiry
        assert stored.result_expires_at == _START + ttl

    async def test_run_until_drained_wires_stub_result_ttl_as_fallback(self) -> None:
        """Wiring pin: ``register_stub(result_ttl=...)`` must reach the
        terminal write as ``fallback_result_ttl`` through
        ``run_until_drained`` → ``consume_one_job`` → ``mark_succeeded``.

        Every other test in this class calls ``mark_succeeded`` directly,
        so a dropped kwarg anywhere in the dispatch/runner chain would
        silently restore the complete-already-expired bug with a green
        suite. This job sits 45s in the queue past its 5s TTL: only the
        fallback applied from the completion timestamp saves the result.
        """
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        ttl = timedelta(seconds=5)

        def stub(payload: object, ctx: object) -> dict[str, object]:
            return {"ok": True}

        backend.register_stub("ttl_stub_actor", stub, result_ttl=ttl)

        args = EnqueueArgs(
            id=new_job_id(),
            actor="ttl_stub_actor",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
            result_ttl=ttl,
        )
        await backend.enqueue(args)
        clock.advance(timedelta(seconds=45))

        await backend.run_until_drained()

        row = await backend.get(args.id)
        assert row is not None
        assert row.status == "succeeded"
        assert row.result == {"ok": True}
        # Completion happened at _START + 45s; the stub's literal applied
        # from completion - not the enqueue-pinned _START + 5s (40s past).
        assert row.result_expires_at == clock.now() + ttl

    async def test_register_actor_applies_declared_result_ttl_at_completion(self) -> None:
        """``register_actor`` projects the actor's declared ``result_ttl`` into
        stored config so completion stamps ``result_expires_at`` without needing
        a separate fallback literal."""
        from taskq.actor import actor

        class _Payload(BaseModel):
            value: int = 1

        @actor(
            name="registered_ttl_actor",
            queue="default",
            result_ttl=timedelta(days=7),
        )
        async def registered_ttl_actor(payload: _Payload) -> None:
            return None

        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor(registered_ttl_actor)

        args = EnqueueArgs(
            id=new_job_id(),
            actor="registered_ttl_actor",
            queue="default",
            payload={"value": 1},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
        )
        row = await backend.enqueue(args)
        worker_id = new_uuid()
        claimed = await backend.dispatch_batch(
            worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
        )
        assert [job.id for job in claimed] == [row.id]

        ok = await backend.mark_succeeded(row.id, worker_id, {"ok": True}, attempt=1, claim_epoch=1)
        assert ok is not None

        done = await backend.get(row.id)
        assert done is not None
        assert done.result_expires_at == _START + timedelta(days=7)


class _TtlPayload(BaseModel):
    """Payload model for the ``ActorRef`` result-TTL inheritance tests."""


@actor(result_ttl=timedelta(seconds=5))
async def declared_ttl_actor(payload: _TtlPayload) -> None: ...


@actor
async def undeclared_ttl_actor(payload: _TtlPayload) -> None: ...


def _succeeding_stub(payload: object, ctx: object) -> dict[str, object]:
    return {"ok": True}


class TestRegisterStubActorRefResultTtl:
    """``register_stub(ActorRef, ...)`` owns only the worker-side arm of the
    terminal write's result-TTL COALESCE.

    Postgres resolves ``result_expires_at`` at completion from the stored
    ``actor_config.result_ttl`` first, then the worker's declared
    ``@actor(result_ttl=...)`` literal, then the enqueue-pinned value. A
    stub registered from an ``ActorRef`` inherits the ref's literal for
    that middle arm and never overwrites an existing stored actor_config
    row, so pre-registered rows keep winning and registration order stays
    irrelevant. On a fresh backend with no stored row yet, the first
    ``register_stub(ActorRef, ...)`` call seeds ``actor_config`` from the
    ref (including a non-None ``ref.result_ttl``), so that
    registration-seeded stored arm takes precedence over stub-level
    ``result_ttl`` overrides or suppression.
    """

    async def _drain_aged_job(
        self,
        backend: InMemoryBackend,
        clock: FakeClock,
        *,
        actor_name: str,
        queue_wait: timedelta = timedelta(seconds=45),
    ) -> JobId:
        """Enqueue a job with a 5s pinned expiry, age it past that, drain."""
        args = EnqueueArgs(
            id=new_job_id(),
            actor=actor_name,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
            result_ttl=timedelta(seconds=5),
        )
        await backend.enqueue(args)
        clock.advance(queue_wait)
        await backend.run_until_drained()
        return args.id

    def _backend_with_null_stored_ttl(self, actor_name: str) -> tuple[InMemoryBackend, FakeClock]:
        """A backend whose stored actor config declares no result TTL."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor_configs(
            [ActorConfig(actor=actor_name, max_concurrent=None, queue="default")]
        )
        return backend, clock

    async def test_omitted_result_ttl_inherits_the_ref_declared_fallback(self) -> None:
        """Omitted ``result_ttl`` inherits the ref's declared 5s, applied
        from the completion timestamp rather than the enqueue one."""
        backend, clock = self._backend_with_null_stored_ttl(declared_ttl_actor.name)
        backend.register_stub(declared_ttl_actor, _succeeding_stub)

        job_id = await self._drain_aged_job(backend, clock, actor_name=declared_ttl_actor.name)

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "succeeded"
        assert row.result == {"ok": True}
        assert row.result_expires_at == _START + timedelta(seconds=50), (
            "the inherited fallback applies from the completion stamp, not the enqueue pin"
        )

    async def test_explicit_none_suppresses_the_inherited_fallback(self) -> None:
        """An explicit ``result_ttl=None`` suppresses the worker-side
        fallback, leaving the enqueue-pinned expiry to stand - already in
        the past at completion, so the result reads back expired."""
        backend, clock = self._backend_with_null_stored_ttl(declared_ttl_actor.name)
        backend.register_stub(declared_ttl_actor, _succeeding_stub, result_ttl=None)

        job_id = await self._drain_aged_job(backend, clock, actor_name=declared_ttl_actor.name)

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "succeeded"
        assert row.result is None
        assert row.result_expires_at == _START + timedelta(seconds=5)

    async def test_explicit_timedelta_overrides_the_inherited_fallback(self) -> None:
        """An explicit ``result_ttl`` replaces the ref's 5s with its own 20s,
        applied from completion."""
        backend, clock = self._backend_with_null_stored_ttl(declared_ttl_actor.name)
        backend.register_stub(
            declared_ttl_actor, _succeeding_stub, result_ttl=timedelta(seconds=20)
        )

        job_id = await self._drain_aged_job(backend, clock, actor_name=declared_ttl_actor.name)

        row = await backend.get(job_id)
        assert row is not None
        assert row.result == {"ok": True}
        assert row.result_expires_at == _START + timedelta(seconds=65)

    async def test_stored_ttl_beats_an_explicit_stub_fallback(self) -> None:
        """The operator-owned stored TTL wins over a stub's explicit
        fallback, which only ever fills the worker-side arm."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor_configs(
            [
                ActorConfig(
                    actor=declared_ttl_actor.name,
                    max_concurrent=None,
                    queue="default",
                    result_ttl=300.0,
                )
            ]
        )
        backend.register_stub(
            declared_ttl_actor, _succeeding_stub, result_ttl=timedelta(seconds=10)
        )

        job_id = await self._drain_aged_job(backend, clock, actor_name=declared_ttl_actor.name)

        row = await backend.get(job_id)
        assert row is not None
        assert row.result_expires_at == _START + timedelta(seconds=345)

    async def test_stored_ttl_beats_an_explicit_none_fallback(self) -> None:
        """Suppressing the stub's fallback cannot suppress the stored TTL."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor_configs(
            [
                ActorConfig(
                    actor=declared_ttl_actor.name,
                    max_concurrent=None,
                    queue="default",
                    result_ttl=300.0,
                )
            ]
        )
        backend.register_stub(declared_ttl_actor, _succeeding_stub, result_ttl=None)

        job_id = await self._drain_aged_job(backend, clock, actor_name=declared_ttl_actor.name)

        row = await backend.get(job_id)
        assert row is not None
        assert row.result_expires_at == _START + timedelta(seconds=345)

    async def test_reregistration_matches_a_single_explicit_call(self) -> None:
        """Re-registering replaces the stub's policy wholesale: an inherited
        round followed by an explicit ``None`` round leaves the same state a
        single ``None`` registration produces, with no leaked fallback."""
        reregistered, reregistered_clock = self._backend_with_null_stored_ttl(
            declared_ttl_actor.name
        )
        reregistered.register_stub(declared_ttl_actor, _succeeding_stub)
        reregistered.register_stub(declared_ttl_actor, _succeeding_stub, result_ttl=None)
        reregistered_job = await self._drain_aged_job(
            reregistered, reregistered_clock, actor_name=declared_ttl_actor.name
        )

        single, single_clock = self._backend_with_null_stored_ttl(declared_ttl_actor.name)
        single.register_stub(declared_ttl_actor, _succeeding_stub, result_ttl=None)
        single_job = await self._drain_aged_job(
            single, single_clock, actor_name=declared_ttl_actor.name
        )

        reregistered_row = await reregistered.get(reregistered_job)
        single_row = await single.get(single_job)
        assert reregistered_row is not None
        assert single_row is not None
        assert reregistered_row.result_expires_at == single_row.result_expires_at
        assert reregistered_row.result is None

    async def test_registration_order_with_register_actor_is_irrelevant(self) -> None:
        """``register_actor`` and ``register_stub`` can run in either order:
        the stub never rewrites stored configuration, so the stored NULL TTL
        and the stub's 20s fallback resolve to the same expiry either way."""
        actor_name = undeclared_ttl_actor.name

        config_first, config_first_clock = self._backend_with_null_stored_ttl(actor_name)
        config_first.register_actor(undeclared_ttl_actor)
        config_first.register_stub(
            undeclared_ttl_actor, _succeeding_stub, result_ttl=timedelta(seconds=20)
        )
        config_first_job = await self._drain_aged_job(
            config_first, config_first_clock, actor_name=actor_name
        )

        stub_first, stub_first_clock = self._backend_with_null_stored_ttl(actor_name)
        stub_first.register_stub(
            undeclared_ttl_actor, _succeeding_stub, result_ttl=timedelta(seconds=20)
        )
        stub_first.register_actor(undeclared_ttl_actor)
        stub_first_job = await self._drain_aged_job(
            stub_first, stub_first_clock, actor_name=actor_name
        )

        config_first_row = await config_first.get(config_first_job)
        stub_first_row = await stub_first.get(stub_first_job)
        assert config_first_row is not None
        assert stub_first_row is not None
        assert config_first_row.result_expires_at == _START + timedelta(seconds=65)
        assert stub_first_row.result_expires_at == config_first_row.result_expires_at

    @pytest.mark.parametrize(
        ("pass_result_ttl", "stub_result_ttl"),
        [
            (False, None),
            (True, None),
            (True, timedelta(seconds=20)),
        ],
        ids=["omitted", "explicit_none", "explicit_timedelta"],
    )
    async def test_fresh_backend_registration_seeds_stored_ttl_from_ref(
        self,
        pass_result_ttl: bool,
        stub_result_ttl: timedelta | None,
    ) -> None:
        """On a fresh backend, the first ``register_stub(ActorRef, ...)``
        seeds the missing stored ``actor_config`` row from ``ref.result_ttl``,
        so that registration-seeded stored arm (5s) wins over omitted,
        ``None``, or explicit stub-level ``result_ttl`` fallbacks."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        if pass_result_ttl:
            backend.register_stub(declared_ttl_actor, _succeeding_stub, result_ttl=stub_result_ttl)
        else:
            backend.register_stub(declared_ttl_actor, _succeeding_stub)

        job_id = await self._drain_aged_job(backend, clock, actor_name=declared_ttl_actor.name)

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "succeeded"
        assert row.result == {"ok": True}
        assert row.result_expires_at == _START + timedelta(seconds=50), (
            "first registration from the ref seeds the stored 5s TTL arm"
        )


class _ProbeResult(BaseModel):
    """Result model for the wait()-expiry tests (non-None R)."""

    ok: bool = True


class TestGetExpiredResults:
    """Read-side result TTL: ``get`` / ``JobHandle.wait`` honor the clock.

    PostgresBackend nulls an expired result via the leader's
    ``sweep_expired_results`` (``_SWEEP_RESULT_TTL_SQL``); until that sweep
    fires, a read can still observe the result. The in-memory backend has no
    leader loop, so ``get`` applies the sweep's predicate directly against
    the injected Clock - a read past ``result_expires_at`` returns the exact
    post-sweep row shape (``result`` / ``result_size_bytes`` nulled, the
    expiry stamp KEPT in the past: it is the loss receipt
    ``ResultUnavailable.reason='result_ttl_expired'`` reads, the same stamp
    the PG sweep leaves in place) while every other column, terminal
    status included, is untouched.

    Write-side resolution (stored row → fallback literal → enqueue pin) is
    pinned by ``TestMarkSucceededResultExpiryFallback``; these tests pin the
    read side end-to-end through ``run_until_drained`` so a stub's
    ``result_ttl`` flows exactly the way a real worker's literal would.
    """

    async def _complete_ttl_job(
        self,
        backend: InMemoryBackend,
        clock: FakeClock,
        *,
        actor: str = "ttl_read_actor",
        stub_result_ttl: timedelta | None = timedelta(seconds=60),
        enqueue_result_ttl: timedelta | None = None,
    ) -> JobId:
        """Register a succeeding stub, enqueue, and drain.

        Leaves the clock parked at the job's completion time, so callers
        control expiry purely by advancing the clock afterwards.
        """
        backend.register_stub(
            actor,
            lambda payload, ctx: {"ok": True},
            result_ttl=stub_result_ttl,
        )
        args = EnqueueArgs(
            id=new_job_id(),
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
            result_ttl=enqueue_result_ttl,
        )
        await backend.enqueue(args)
        await backend.run_until_drained()
        return args.id

    async def test_result_present_before_expiry(self) -> None:
        """Before the clock passes result_expires_at, get returns the live
        result with its expiry metadata intact."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        job_id = await self._complete_ttl_job(backend, clock)

        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "succeeded"
        assert row.result == {"ok": True}
        assert row.result_size_bytes is not None
        assert row.result_expires_at == _START + timedelta(seconds=60)

    async def test_result_expired_after_clock_passes_expiry(self) -> None:
        """Past result_expires_at, get reports the post-sweep row shape:
        result and result_size_bytes nulled, the expiry stamp kept in the
        past - the loss receipt the client's
        ResultUnavailable.reason='result_ttl_expired' reads, never erased
        into an indistinguishable from never-stored state."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        job_id = await self._complete_ttl_job(backend, clock)

        clock.advance(timedelta(seconds=61))
        row = await backend.get(job_id)
        assert row is not None
        assert row.result is None
        assert row.result_size_bytes is None
        assert row.result_expires_at == _START + timedelta(seconds=60)

    async def test_expired_read_does_not_revive_or_mutate_terminal_state(
        self,
    ) -> None:
        """Expiry drops only the result columns: the terminal status and
        finished_at survive, and repeated reads are stable."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        job_id = await self._complete_ttl_job(backend, clock)
        completed_at = clock.now()

        clock.advance(timedelta(seconds=120))
        first = await backend.get(job_id)
        assert first is not None
        assert first.status == "succeeded"
        assert first.finished_at == completed_at

        second = await backend.get(job_id)
        assert second is not None
        assert second.status == "succeeded"
        assert second.result is None

    async def test_expiry_boundary_is_strictly_less_than(self) -> None:
        """At exactly result_expires_at the result is still available -
        the sweep predicate is ``result_expires_at < now``, matching
        ``_SWEEP_RESULT_TTL_SQL``; one second past it, the result is gone."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        job_id = await self._complete_ttl_job(backend, clock)

        clock.move_to(_START + timedelta(seconds=60))
        at_boundary = await backend.get(job_id)
        assert at_boundary is not None
        assert at_boundary.result == {"ok": True}

        clock.advance(timedelta(seconds=1))
        past_boundary = await backend.get(job_id)
        assert past_boundary is not None
        assert past_boundary.result is None

    async def test_stored_actor_config_ttl_drives_expiry(self) -> None:
        """End-to-end precedence on the read side: the stored actor_config
        row's result_ttl (10s) drives expiry even when the stub's literal
        (300s) would have kept the result alive far longer."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_actor_configs(
            [
                ActorConfig(
                    actor="stored_ttl_read_actor",
                    max_concurrent=None,
                    queue="default",
                    result_ttl=10.0,
                )
            ]
        )
        job_id = await self._complete_ttl_job(
            backend,
            clock,
            actor="stored_ttl_read_actor",
            stub_result_ttl=timedelta(seconds=300),
        )

        clock.advance(timedelta(seconds=11))
        row = await backend.get(job_id)
        assert row is not None
        assert row.result is None

    async def test_enqueue_pinned_ttl_in_past_at_completion_reads_expired(
        self,
    ) -> None:
        """Third COALESCE arm on the read side: with neither a stored
        override nor a worker literal, the enqueue-pinned expiry is kept -
        a completion that lands after it reads back already expired, the
        same state the PG sweep would leave behind."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        # Advance the clock so the job completes 45s after enqueue while
        # carrying a 5s enqueue-pinned expiry.
        backend.register_stub("enqueue_pinned_actor", lambda payload, ctx: {"ok": True})
        args = EnqueueArgs(
            id=new_job_id(),
            actor="enqueue_pinned_actor",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
            result_ttl=timedelta(seconds=5),
        )
        await backend.enqueue(args)
        clock.advance(timedelta(seconds=45))
        await backend.run_until_drained()

        row = await backend.get(args.id)
        assert row is not None
        assert row.status == "succeeded"
        assert row.result is None
        assert row.result_expires_at == _START + timedelta(seconds=5), (
            "the past expiry stamp is kept on the post-sweep view: the loss "
            "receipt ResultUnavailable.reason reads, never erased"
        )

    async def test_wait_returns_value_before_expiry_and_raises_after(self) -> None:
        """The downstream-facing contract: JobHandle.wait returns R before
        expiry and raises ResultUnavailable once the clock has passed it -
        previously untestable in-memory: get never expired results until the
        mirror carried the expiry."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        client = JobsClient(backend)
        job_id = await self._complete_ttl_job(backend, clock)
        row = await backend.get(job_id)
        assert row is not None
        handle: JobHandle[_ProbeResult] = JobHandle(
            client=client,
            row=row,
            result_adapter=TypeAdapter(_ProbeResult),
            was_existing=False,
        )

        value = await handle.wait(timeout=1.0)
        assert value == _ProbeResult(ok=True)

        clock.advance(timedelta(seconds=61))
        with pytest.raises(ResultUnavailable):
            await handle.wait(timeout=1.0)

    async def test_row_without_ttl_is_never_expired_by_reads(self) -> None:
        """Ported from the superseded sweep-based suite: a job with no
        ``result_expires_at`` at all keeps its result on every read,
        however far the clock advances - the predicate's
        ``result_expires_at is not None`` half."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        job_id = await self._complete_ttl_job(backend, clock, stub_result_ttl=None)

        clock.advance(timedelta(hours=24))
        row = await backend.get(job_id)
        assert row is not None
        assert row.result == {"ok": True}
        assert row.result_size_bytes is not None
        assert row.result_expires_at is None

    async def test_none_result_with_passed_ttl_keeps_stale_expiry_on_reads(self) -> None:
        """Ported from the superseded sweep-based suite: a row whose result
        is already ``None`` but whose TTL has passed must not have its
        stale ``result_expires_at`` cleared by a read - the predicate's
        ``result is not None`` half, pinning that expiry alone never
        matches (PG's ``and result IS not NULL``)."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_stub(
            "null_result_read_actor",
            lambda payload, ctx: None,
            result_ttl=timedelta(seconds=60),
        )
        args = EnqueueArgs(
            id=new_job_id(),
            actor="null_result_read_actor",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
        )
        await backend.enqueue(args)
        await backend.run_until_drained()

        stored = backend._jobs[args.id]  # pyright: ignore[reportPrivateUsage]  # Why: test-only private access pinning the stored write - the public get() path would apply the read-side view.
        assert stored.result is None
        assert stored.result_expires_at == _START + timedelta(seconds=60)

        clock.advance(timedelta(seconds=120))
        row = await backend.get(args.id)
        assert row is not None
        assert row.result is None
        assert row.result_expires_at == _START + timedelta(seconds=60), (
            "the stale expiry must survive reads: expiry alone never matches"
        )

    async def test_expired_read_appends_no_events_and_never_touches_wake(self) -> None:
        """Adversarial review F11 pin: an expired read is side-effect-free. The PG
        sweep is a bare UPDATE - no ``job_events`` row, no NOTIFY - and a
        read must be stricter still: evaluating the view may never write.
        ``get`` past expiry appends nothing to the event log and pings
        neither a wake nor a cancel-wake subscriber, so a read cannot
        fabricate dispatch work or cancel polling."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        job_id = await self._complete_ttl_job(backend, clock)
        events_before = len(backend._events)  # pyright: ignore[reportPrivateUsage]  # Why: test-only private access - the global event count is the side-effect oracle; per-job get_events would miss another job's row.

        async with (
            backend.subscribe_wake() as wake_event,
            backend.subscribe_cancel_wake() as cancel_wake_event,
        ):
            clock.advance(timedelta(seconds=61))
            for _ in range(3):
                row = await backend.get(job_id)
                assert row is not None
                assert row.result is None

            assert len(backend._events) == events_before, (  # pyright: ignore[reportPrivateUsage]  # Why: same oracle as above.
                "an expired read must not append job_events rows"
            )
            assert not wake_event.is_set(), "an expired read must not ping wake subscribers"
            assert not cancel_wake_event.is_set(), (
                "an expired read must not ping cancel-wake subscribers"
            )


# ── read isolation: every get() returns a copy ─────────────────────────


class TestGetReturnsIsolatedRowCopies:
    """Every ``get`` read returns a copy whose dict-typed fields are
    copied, so a caller mutating a freshly-read row cannot corrupt the
    backend's stored state.

    Adversarial review finding reported during the result-TTL work and
    deliberately left unfixed there: ``JobRow`` is frozen, but its dict
    fields (``payload``, ``progress_state``, ``result``, ``metadata``)
    are shared by reference - and only the expired branch of the read
    path produced a copy. Every non-expired read handed back the live
    stored row, so ``row.result["injected"] = True`` silently rewrote
    storage, and every later read (and the runner's internal paths) saw
    the corruption.
    """

    async def _enqueue_and_succeed(
        self,
        backend: InMemoryBackend,
        *,
        result_ttl: timedelta | None = None,
    ) -> JobId:
        """Enqueue a job carrying dict payload/metadata, dispatch it, and
        succeed it with a dict result and progress_state."""
        # Register the actor so dispatch_batch finds it (mirrors PG's
        # actor_config requirement - candidates come FROM the registry).
        if "read_isolation_actor" not in backend._actor_configs_meta:  # type: ignore[reportPrivateUsage]  # Why: test-only private access
            backend.register_actor_config(actor="read_isolation_actor")
        args = EnqueueArgs(
            id=new_job_id(),
            actor="read_isolation_actor",
            queue="default",
            payload={"payload_key": "v"},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            result_ttl=result_ttl,
            metadata={"meta_key": "v"},
        )
        await backend.enqueue(args)
        worker_id = backend._worker_id  # pyright: ignore[reportPrivateUsage]  # Why: test-only private access
        dispatched = await backend.dispatch_batch(
            worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
        )
        assert len(dispatched) == 1
        ok = await backend.mark_succeeded(
            dispatched[0].id,
            worker_id,
            result={"ok": True},
            progress_seq=2,
            progress_state={"pct": 100},
            attempt=1,
            claim_epoch=1,
        )
        assert ok is not None
        return dispatched[0].id

    async def test_mutating_non_expired_read_leaves_stored_state_intact(self) -> None:
        """The defect branch: a fresh (non-expired) read must never hand
        back the live stored row — handing it back, mutating its dict fields
        rewrites storage - the next read sees the injected keys."""
        backend = _make_backend()
        job_id = await self._enqueue_and_succeed(backend)

        read = await backend.get(job_id)
        assert read is not None
        assert read.result is not None
        read.result["injected"] = True
        read.progress_state["injected"] = True
        read.metadata["injected"] = True
        read.payload["injected"] = True

        fresh = await backend.get(job_id)
        assert fresh is not None
        assert fresh.result == {"ok": True}
        assert fresh.progress_state == {"pct": 100}
        assert fresh.metadata == {"meta_key": "v"}
        assert fresh.payload == {"payload_key": "v"}

        stored = backend._jobs[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: pin the stored row directly - the public read is the code under test
        assert stored.result == {"ok": True}
        assert stored.progress_state == {"pct": 100}
        assert stored.metadata == {"meta_key": "v"}
        assert stored.payload == {"payload_key": "v"}

    async def test_expired_read_view_composes_with_the_row_copy(self) -> None:
        """The expired branch keeps its post-sweep shape (result columns
        nulled, every other column intact) and its remaining dict fields
        are copies too - the old ``replace`` view copied only the row
        shell, leaving ``payload``/``progress_state``/``metadata``
        aliased to storage."""
        backend = _make_backend()
        job_id = await self._enqueue_and_succeed(backend, result_ttl=timedelta(seconds=60))

        backend.advance_clock_to(_START + timedelta(seconds=61))
        expired = await backend.get(job_id)
        assert expired is not None
        assert expired.status == "succeeded"
        assert expired.result is None
        assert expired.result_size_bytes is None
        assert expired.result_expires_at == _START + timedelta(seconds=60), (
            "the expired view keeps the past stamp: it is the loss receipt "
            "ResultUnavailable.reason reads, never erased"
        )

        expired.progress_state["injected"] = True
        expired.metadata["injected"] = True
        expired.payload["injected"] = True

        stored = backend._jobs[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: pin the stored row directly - the expired view must never become a write
        assert stored.result == {"ok": True}
        assert stored.result_expires_at == _START + timedelta(seconds=60)
        assert stored.progress_state == {"pct": 100}
        assert stored.metadata == {"meta_key": "v"}
        assert stored.payload == {"payload_key": "v"}
