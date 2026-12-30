"""Unit tests for taskq.testing.actor - FakeBackend and stub config helpers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import AttemptRow, ErrorInfo, JobFilter
from taskq.testing.actor import (
    EmptyPayload,
    FakeBackend,
    as_backend,
    default_actor_config,
)


def test_default_actor_config_returns_transient_policy() -> None:
    config = default_actor_config()
    assert config.retry.kind == "transient"
    assert config.retry.max_attempts == 3
    assert config.retry.jitter == 0.0
    assert config.non_retryable_exceptions == ()
    assert config.on_retry_exhausted is None
    assert config.on_retry_exhausted_timeout == 3.0


def test_empty_payload_is_a_pydantic_model_with_no_fields() -> None:
    payload = EmptyPayload()
    assert payload.model_dump() == {}


async def test_fake_backend_heartbeat_jobs_returns_zero() -> None:
    backend = FakeBackend()
    result = await backend.heartbeat_jobs(new_uuid(), timedelta(seconds=30))
    assert result == 0


async def test_fake_backend_extend_reservation_leases_returns_zero() -> None:
    backend = FakeBackend()
    result = await backend.extend_reservation_leases(new_uuid(), timedelta(seconds=30))
    assert result == 0


async def test_fake_backend_write_cancel_escalation_returns_false() -> None:
    backend = FakeBackend()
    result = await backend.write_cancel_escalation(new_job_id(), new_uuid(), 2)
    assert result is False


async def test_fake_backend_mark_abandoned_returns_false() -> None:
    backend = FakeBackend()
    result = await backend.mark_abandoned(new_job_id())
    assert result is False


async def test_fake_backend_write_attempt_is_a_noop() -> None:
    backend = FakeBackend()
    attempt = AttemptRow(
        job_id=new_job_id(),
        attempt=1,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        finished_at=None,
        outcome="succeeded",
        error_class=None,
        error_message=None,
        error_traceback=None,
        duration_ms=None,
        worker_id=None,
        metadata={},
    )
    assert await backend.write_attempt(attempt) is None


async def test_fake_backend_get_attempts_returns_empty_list() -> None:
    backend = FakeBackend()
    assert await backend.get_attempts(new_job_id()) == []


async def test_fake_backend_get_events_returns_empty_list() -> None:
    backend = FakeBackend()
    assert await backend.get_events(new_job_id()) == []


async def test_fake_backend_write_cancel_request_returns_false() -> None:
    backend = FakeBackend()
    assert await backend.write_cancel_request(new_job_id(), "reason") is False


async def test_fake_backend_poll_cancel_flags_returns_empty_list() -> None:
    backend = FakeBackend()
    assert await backend.poll_cancel_flags(new_uuid()) == []


async def test_fake_backend_scheduled_to_pending_returns_zero() -> None:
    backend = FakeBackend()
    assert await backend.scheduled_to_pending() == 0


async def test_fake_backend_deadline_sweep_returns_zero() -> None:
    backend = FakeBackend()
    assert await backend.deadline_sweep() == 0


async def test_fake_backend_reclaim_expired_locks_returns_zero() -> None:
    backend = FakeBackend()
    result = await backend.reclaim_expired_locks(timedelta(seconds=30), timedelta(seconds=60))
    assert result == 0


async def test_fake_backend_get_returns_none() -> None:
    backend = FakeBackend()
    assert await backend.get(new_job_id()) is None


async def test_fake_backend_list_jobs_returns_empty_list() -> None:
    backend = FakeBackend()
    result = await backend.list_jobs(JobFilter())
    assert result == []


@pytest.mark.parametrize(
    "method_name",
    ["get_schedule_by_name", "delete_schedule_by_name"],
)
async def test_fake_backend_by_name_schedule_operations_fail_clearly(
    method_name: str,
) -> None:
    """Unsupported schedule reads and deletes never mimic an absent row."""
    backend = FakeBackend()

    with pytest.raises(NotImplementedError):
        await getattr(backend, method_name)("actor_a", "nightly")


async def test_fake_backend_count_pending_jobs_returns_empty_dict() -> None:
    backend = FakeBackend()
    assert await backend.count_pending_jobs(["actor_a"]) == {}


async def test_fake_backend_queue_summary_returns_empty_fleet() -> None:
    backend = FakeBackend()
    summary = await backend.queue_summary()
    assert summary.pending_jobs == 0
    assert summary.scheduled_jobs == 0
    assert summary.running_jobs == 0
    assert summary.oldest_due_age_seconds is None
    assert summary.expired_lease_jobs == 0
    assert summary.queues == ()
    assert summary.truncated is False


async def test_fake_backend_list_workers_returns_empty_fleet() -> None:
    backend = FakeBackend()
    summary = await backend.list_workers(liveness_seconds=15)
    assert summary.workers == ()
    assert summary.active_count == 0
    assert summary.stale_count == 0
    assert summary.has_live_leader is False
    assert summary.liveness_window_seconds == 15
    assert summary.truncated is False


async def test_fake_backend_dead_letter_summary_returns_empty_queue() -> None:
    backend = FakeBackend()
    summary = await backend.dead_letter_summary(sample_cap=25)
    assert summary.installed is True
    assert summary.open_count == 0
    assert summary.truncated is False
    assert summary.sample_cap == 25
    assert summary.oldest_open_age_seconds is None


async def test_fake_backend_mark_succeeded_records_call_and_returns_the_terminal_row() -> None:
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()
    result = await backend.mark_succeeded(job_id, worker_id, {"ok": True})
    assert result is not None
    assert result.id == job_id
    assert result.status == "succeeded"
    assert result.finished_at is not None
    assert backend.mark_succeeded_calls == [(job_id, worker_id, {"ok": True}, None)]


async def test_fake_backend_mark_succeeded_with_conn_delegates_to_mark_succeeded() -> None:
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()
    result = await backend.mark_succeeded_with_conn(object(), job_id, worker_id, {"ok": True})
    assert result is not None and result.status == "succeeded"
    assert backend.mark_succeeded_calls == [(job_id, worker_id, {"ok": True}, None)]


async def test_fake_backend_mark_failed_or_retry_records_call_and_returns_job_row() -> None:
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()
    error = ErrorInfo(error_class="ValueError", error_message="boom", error_traceback=None)
    row = await backend.mark_failed_or_retry(job_id, worker_id, error, None)
    assert row.id is not None
    assert backend.mark_failed_or_retry_calls == [
        {
            "job_id": job_id,
            "worker_id": worker_id,
            "error_info": error,
            "retry_delay": None,
        }
    ]


async def test_fake_backend_mark_cancelled_records_call_and_returns_the_terminal_row() -> None:
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()
    result = await backend.mark_cancelled(job_id, worker_id, progress_seq=5)
    assert result is not None
    assert result.id == job_id
    assert result.status == "cancelled"
    assert result.finished_at is not None
    assert backend.mark_cancelled_calls == [
        {
            "job_id": job_id,
            "worker_id": worker_id,
            "progress_seq": 5,
            "progress_state": None,
        }
    ]


# ── the double models the terminal-write fence ─────────────────────
#
# Real Postgres and the in-memory twin fence every terminal write on
# ``(status='running', locked_by_worker, attempt)``: once a write has moved
# the row out of ``running``, every later terminal write for that job
# matches nothing and reports ``None``. The double must model the same
# fence, or a test asserting on a cancel/success race can pass vacuously
# against a backend that lets both writes land.


async def test_fake_backend_cancel_after_succeeded_is_fenced_out() -> None:
    """A mark_cancelled arriving after the row succeeded reports None.

    The race shape: the success write landed, then a stale handler's
    cancel write arrives for the same job. The real backend's fencing
    UPDATE matches no row (the job is no longer 'running') and returns
    None; the double must say the same, or a consumer test asserting the
    stale path's behaviour cannot tell the writes apart.
    """
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()

    assert await backend.mark_succeeded(job_id, worker_id, {"ok": True}) is not None
    assert await backend.mark_cancelled(job_id, worker_id) is None


async def test_fake_backend_succeed_after_cancelled_is_fenced_out() -> None:
    """The mirror race: a success write after the cancel landed is stale."""
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()

    assert await backend.mark_cancelled(job_id, worker_id) is not None
    assert await backend.mark_succeeded(job_id, worker_id, {"ok": True}) is None


async def test_fake_backend_second_terminal_write_same_worker_is_fenced_out() -> None:
    """Same worker, same attempt, second write: the row is already terminal.

    Even the write that landed cannot be repeated - the real fence's
    ``status='running'`` conjunct rejects it, so the double's does too.
    """
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()

    assert await backend.mark_succeeded(job_id, worker_id, {"ok": True}) is not None
    assert await backend.mark_succeeded(job_id, worker_id, {"ok": True}) is None


async def test_fake_backend_fenced_out_write_still_records_the_call() -> None:
    """Fencing changes the return, not the recording - assertions on the
    call log keep working for the stale write exactly as for the landed
    one."""
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()

    await backend.mark_succeeded(job_id, worker_id, {"ok": True})
    fenced = await backend.mark_cancelled(job_id, worker_id)

    assert fenced is None
    assert len(backend.mark_succeeded_calls) == 1
    assert len(backend.mark_cancelled_calls) == 1


async def test_fake_backend_terminal_fence_is_per_job() -> None:
    """One job's terminal write must not fence another job's."""
    backend = FakeBackend()
    worker_id = new_uuid()
    job_a = new_job_id()
    job_b = new_job_id()

    assert await backend.mark_succeeded(job_a, worker_id, None) is not None
    assert await backend.mark_cancelled(job_b, worker_id) is not None


async def test_fake_backend_mark_succeeded_with_conn_shares_the_fence() -> None:
    """The transactional variant delegates to mark_succeeded, so it lands
    and fences through the same per-job record."""
    backend = FakeBackend()
    job_id = new_job_id()
    worker_id = new_uuid()

    assert await backend.mark_succeeded_with_conn(object(), job_id, worker_id, None) is not None
    assert await backend.mark_succeeded(job_id, worker_id, None) is None


async def test_fake_backend_mark_snoozed_uses_configured_return_value() -> None:
    backend = FakeBackend(mark_snoozed_return="failed")
    job_id = new_job_id()
    worker_id = new_uuid()
    result = await backend.mark_snoozed(job_id, worker_id, timedelta(seconds=10))
    assert result == "failed"
    assert backend.mark_snoozed_calls[0]["outcome"] == "snoozed"


async def test_fake_backend_mark_retry_after_uses_configured_return_value() -> None:
    backend = FakeBackend(mark_retry_after_return="failed:MaxAttemptsExceeded")
    job_id = new_job_id()
    worker_id = new_uuid()
    result = await backend.mark_retry_after(job_id, worker_id, timedelta(seconds=10))
    assert result == "failed:MaxAttemptsExceeded"
    assert backend.mark_retry_after_calls[0]["consume_budget"] is True


def test_as_backend_returns_same_object_cast_to_backend_protocol() -> None:
    fb = FakeBackend()
    backend = as_backend(fb)
    assert backend is fb
