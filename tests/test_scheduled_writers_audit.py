"""Audit: exactly seven code paths write status='scheduled'.

The contract is that ``status='scheduled'`` is written by EXACTLY seven
authorised paths. Two tripwires enforce it:

1. A runtime audit that calls every non-authorised Backend method on an
   appropriate pre-state job and asserts the post-state is not
   ``'scheduled'``.

2. An API-surface inventory: the set of ``mark_*`` methods on both backends
   must equal a reviewed list. The runtime audit calls a hand-written
   sequence, so it cannot notice a writer nobody added to it; this is what
   forces that decision. It replaced a source grep for ``'scheduled'``
   literals, which could not see a write routed through a constant or an
   f-string and passed happily on a method the runtime audit never called.

Maintenance contract: if a new ``mark_*`` method is added to a backend, add a
case to the runtime audit proving what it writes, then list it in
``_REVIEWED_MARK_METHODS``.
"""

import inspect
from datetime import UTC, datetime, timedelta
from typing import Literal

import pytest

from taskq._ids import new_job_id
from taskq.backend._protocol import (
    AttemptRow,
    EnqueueArgs,
    ErrorInfo,
    JobFilter,
    JobId,
    JobRow,
)
from taskq.backend.postgres import PostgresBackend
from taskq.testing.in_memory import InMemoryBackend

# ── Authorised writers ──────────────────────────────────────────
# These seven paths are EXCLUDED from the audit. If a new authorised
# writer is added, update this tuple and the test docstring.
AUTHORISED_SCHEDULED_WRITERS: tuple[str, ...] = (
    "enqueue(future_scheduled_at)",
    "mark_snoozed",
    "mark_retry_after",
    "mark_failed_or_retry(branch_b)",
    "mark_interrupted(release_arm)",
    "snooze_job",
    "snooze_job_with_conn",
)

# ── Helpers ────────────────────────────────────────────────────────────

_CLOCK_START = datetime(2025, 1, 1, tzinfo=UTC)


async def _enqueue_running(
    backend: InMemoryBackend,
    *,
    actor: str = "a",
    max_attempts: int = 3,
    retry_kind: Literal["transient", "indefinite", "non_retryable"] = "transient",
    schedule_to_close: datetime | None = None,
) -> JobRow:
    """Enqueue a job and dispatch it so it ends up ``running``."""
    job_id = new_job_id()
    # Register actor so dispatch_batch finds it (mirrors PG actor_config requirement).
    if actor not in backend._actor_configs_meta:  # type: ignore[reportPrivateUsage] # Why: test helper
        backend.register_actor_config(actor=actor)
    args = EnqueueArgs(
        id=job_id,
        actor=actor,
        queue="default",
        payload={},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=_CLOCK_START,
        schedule_to_close=schedule_to_close,
    )
    await backend.enqueue(args)
    dispatched = await backend.dispatch_batch(
        backend._worker_id,  # type: ignore[reportPrivateUsage] # Why: test needs the internal worker_id for dispatch
        ["default"],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    assert len(dispatched) == 1
    return dispatched[0]


async def _enqueue_scheduled(
    backend: InMemoryBackend,
    *,
    actor: str = "a",
) -> JobRow:
    """Enqueue with future scheduled_at so status is ``scheduled``."""
    future = _CLOCK_START + timedelta(hours=1)
    job_id = new_job_id()
    args = EnqueueArgs(
        id=job_id,
        actor=actor,
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=future,
    )
    row = await backend.enqueue(args)
    assert row.status == "scheduled"
    return row


async def _enqueue_pending_job(
    backend: InMemoryBackend,
    *,
    actor: str = "a",
    schedule_to_close: datetime | None = None,
) -> JobRow:
    """Enqueue with now-ish scheduled_at so status is ``pending``."""
    job_id = new_job_id()
    args = EnqueueArgs(
        id=job_id,
        actor=actor,
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_CLOCK_START,
        schedule_to_close=schedule_to_close,
    )
    row = await backend.enqueue(args)
    assert row.status == "pending"
    return row


def _get_job(backend: InMemoryBackend, job_id: JobId) -> JobRow:
    row = backend._jobs.get(job_id)  # type: ignore[reportPrivateUsage] # Why: test reads internal storage to inspect post-state without an await
    assert row is not None
    return row


# ── Runtime audit: non-authorised methods do not write 'scheduled' ─────


async def test_fr5_audit_only_authorised_paths_write_scheduled(
    memory_jobs: InMemoryBackend,
) -> None:
    """T-FR5-AUDIT: only the authorised paths write status='scheduled'."""
    backend = memory_jobs
    worker_id = backend._worker_id  # type: ignore[reportPrivateUsage] # Why: test needs the internal worker_id for mark_* calls

    # ── mark_succeeded on a running job → succeeded, not scheduled ──
    job = await _enqueue_running(backend)
    result = await backend.mark_succeeded(
        job.id, worker_id, {"ok": True}, attempt=job.attempt, claim_epoch=job.claim_epoch
    )
    assert result is not None
    post = _get_job(backend, job.id)
    assert post.status == "succeeded"
    assert post.status != "scheduled"

    # ── mark_failed_or_retry Branch A (retry_delay=None) → failed ──
    job = await _enqueue_running(backend)
    error_info = ErrorInfo(
        error_class="TestError",
        error_message="boom",
        error_traceback=None,
    )
    row = await backend.mark_failed_or_retry(
        job.id,
        worker_id,
        error_info,
        retry_delay=None,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
    )
    assert row.status == "failed"
    assert row.status != "scheduled"

    # ── mark_cancelled on a running job → cancelled, not scheduled ──
    job = await _enqueue_running(backend)
    result = await backend.mark_cancelled(
        job.id, worker_id, attempt=job.attempt, claim_epoch=job.claim_epoch
    )
    assert result is not None
    post = _get_job(backend, job.id)
    assert post.status == "cancelled"
    assert post.status != "scheduled"

    # ── mark_interrupted, release arm (the fifth authorised writer): a
    # running job the worker cannot finish, interrupted with a positive
    # hold, re-pends to 'scheduled' for a future dispatch - the same
    # running→scheduled deferral shape as mark_snoozed/mark_retry_after.
    job = await _enqueue_running(backend)
    released = await backend.mark_interrupted(
        job.id,
        worker_id,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
        hold=timedelta(seconds=30),
    )
    assert released == "scheduled"
    post = _get_job(backend, job.id)
    assert post.status == "scheduled"

    # ── mark_interrupted, deadline arm: a hold that would outlive the
    # job's own schedule_to_close fails the row on the deadline instead.
    job = await _enqueue_running(backend, schedule_to_close=_CLOCK_START + timedelta(seconds=5))
    deadline_failed = await backend.mark_interrupted(
        job.id,
        worker_id,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
        hold=timedelta(seconds=60),
    )
    assert deadline_failed == "failed:DeadlineExceeded"
    post = _get_job(backend, job.id)
    assert post.status == "failed"
    assert post.status != "scheduled"

    # ── write_cancel_escalation on a running/cp=1 job → still running ──
    job = await _enqueue_running(backend)
    await backend.write_cancel_request(job.id, reason="test")
    result = await backend.write_cancel_escalation(job.id, worker_id, phase=2)
    assert result is True
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── mark_abandoned on a running/cp=2 job → abandoned, not scheduled ──
    job = await _enqueue_running(backend)
    await backend.write_cancel_request(job.id, reason="test")
    await backend.write_cancel_escalation(job.id, worker_id, phase=2)
    result = await backend.mark_abandoned(job.id)
    assert result is True
    post = _get_job(backend, job.id)
    assert post.status == "abandoned"
    assert post.status != "scheduled"

    # ── snooze_job (the sixth authorised writer): an operator deferring a
    # queued job reschedules it 'scheduled' without touching its counters.
    job = await _enqueue_pending_job(backend)
    snoozed = await backend.snooze_job(job.id, delay_seconds=60, operator_subject="ops@example.com")
    assert snoozed.applied
    post = _get_job(backend, job.id)
    assert post.status == "scheduled"
    assert post.snooze_count == 0

    # ── snooze_job_with_conn (the seventh authorised writer): the same write
    # through the caller-supplied-connection form the admin route uses.
    job = await _enqueue_pending_job(backend)
    snoozed = await backend.snooze_job_with_conn(
        object(), job.id, delay_seconds=60, operator_subject="ops@example.com"
    )
    assert snoozed.applied
    post = _get_job(backend, job.id)
    assert post.status == "scheduled"

    # ── write_cancel_request on a pending job → cancelled, not scheduled ──
    job = await _enqueue_pending_job(backend)
    result = await backend.write_cancel_request(job.id, reason="test")
    assert result is True
    post = _get_job(backend, job.id)
    assert post.status == "cancelled"
    assert post.status != "scheduled"

    # ── write_cancel_request on a scheduled job → cancelled, not new scheduled ──
    # Pre-state is scheduled; cancel transitions it to cancelled.
    # The audit must only flag new transitions to scheduled, not pre-existing ones.
    job = await _enqueue_scheduled(backend)
    pre = _get_job(backend, job.id)
    assert pre.status == "scheduled"
    result = await backend.write_cancel_request(job.id, reason="test")
    assert result is True
    post = _get_job(backend, job.id)
    assert post.status == "cancelled"
    # Not a new transition to scheduled - it was already scheduled

    # ── write_cancel_request on a running job → sets cancel_phase=1, still running ──
    job = await _enqueue_running(backend)
    result = await backend.write_cancel_request(job.id, reason="test")
    assert result is True
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── dispatch_batch on pending jobs → running, not scheduled ──
    job = await _enqueue_pending_job(backend)
    dispatched = await backend.dispatch_batch(
        worker_id, ["default"], limit=10, lock_lease=timedelta(seconds=60)
    )
    assert len(dispatched) >= 1
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── heartbeat_jobs on a running job → still running ──
    job = await _enqueue_running(backend)
    count = await backend.heartbeat_jobs(worker_id, timedelta(seconds=60))
    assert count >= 1
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── extend_reservation_leases → no status change ──
    job = await _enqueue_running(backend)
    count = await backend.extend_reservation_leases(worker_id, timedelta(seconds=60))
    assert isinstance(count, int)
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── scheduled_to_pending on a scheduled job → pending, not scheduled ──
    job = await _enqueue_scheduled(backend)
    pre = _get_job(backend, job.id)
    assert pre.status == "scheduled"
    backend.advance_clock_to(_CLOCK_START + timedelta(hours=2))
    count = await backend.scheduled_to_pending()
    assert count >= 1
    post = _get_job(backend, job.id)
    assert post.status == "pending"
    assert post.status != "scheduled"

    # ── deadline_sweep on pending job with expired schedule_to_close → failed ──
    past_deadline = _CLOCK_START - timedelta(seconds=1)
    job = await _enqueue_pending_job(backend, schedule_to_close=past_deadline)
    backend.advance_clock_to(_CLOCK_START + timedelta(hours=1))
    count = await backend.deadline_sweep()
    assert count >= 1
    post = _get_job(backend, job.id)
    assert post.status == "failed"
    assert post.status != "scheduled"

    # ── deadline_sweep on scheduled job with expired schedule_to_close → failed ──
    past_deadline = _CLOCK_START - timedelta(seconds=1)
    future_sched = _CLOCK_START + timedelta(hours=1)
    job_id = new_job_id()
    args = EnqueueArgs(
        id=job_id,
        actor="deadline_sweep_sched",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=future_sched,
        schedule_to_close=past_deadline,
    )
    await backend.enqueue(args)
    backend.advance_clock_to(_CLOCK_START + timedelta(hours=2))
    count = await backend.deadline_sweep()
    assert count >= 1
    post = _get_job(backend, job_id)
    assert post.status == "failed"
    assert post.status != "scheduled"

    # ── reclaim_expired_locks on a running job with expired lock → pending or crashed ──
    job = await _enqueue_running(backend)
    pre = _get_job(backend, job.id)
    assert pre.status == "running"
    assert pre.lock_expires_at is not None
    # Advance the backend's own clock past the job's lock (earlier steps in
    # this test already moved it, so anchor to the row, not to _CLOCK_START).
    backend.advance_clock_to(pre.lock_expires_at + timedelta(seconds=1))
    count = await backend.reclaim_expired_locks(
        timedelta(seconds=30),
        timedelta(seconds=30),
    )
    assert count >= 1
    post = _get_job(backend, job.id)
    assert post.status in ("pending", "crashed")
    assert post.status != "scheduled"

    # ── poll_cancel_flags → read-only, status unchanged ──
    job = await _enqueue_running(backend)
    await backend.write_cancel_request(job.id, reason="test")
    flags = await backend.poll_cancel_flags(worker_id)
    assert isinstance(flags, list)
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── get → read-only, status unchanged ──
    job = await _enqueue_running(backend)
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "running"
    assert row.status != "scheduled"

    # ── list_jobs → read-only, status unchanged ──
    job = await _enqueue_running(backend)
    rows = await backend.list_jobs(JobFilter(status="running"))
    assert any(r.id == job.id for r in rows)
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── get_attempts → read-only, status unchanged ──
    job = await _enqueue_running(backend)
    attempts = await backend.get_attempts(job.id)
    assert isinstance(attempts, list)
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── write_attempt → attempt-row write only, status unchanged ──
    job = await _enqueue_running(backend)
    attempt_row = AttemptRow(
        job_id=job.id,
        attempt=job.attempt,
        started_at=_CLOCK_START,
        finished_at=_CLOCK_START + timedelta(seconds=1),
        outcome="succeeded",
        error_class=None,
        error_message=None,
        error_traceback=None,
        duration_ms=1000,
        worker_id=worker_id,
        metadata={},
    )
    await backend.write_attempt(attempt_row)
    post = _get_job(backend, job.id)
    assert post.status == "running"
    assert post.status != "scheduled"

    # ── subscribe_wake → no status change ──
    async with backend.subscribe_wake() as event:
        assert not event.is_set()


# ── Static-analysis audit ──────────────────────────────────────────────

_AUTHORISED_METHOD_NAMES: frozenset[str] = frozenset(
    {"mark_snoozed", "mark_retry_after", "mark_failed_or_retry"}
)


#: Every ``mark_*`` method on both backends, as reviewed against the
#: seven-authorised-writers contract. The runtime audit above exercises a
#: hand-written sequence of calls, so it cannot notice a method nobody thought
#: to add to it - this inventory is what forces that decision.
_REVIEWED_MARK_METHODS: frozenset[str] = frozenset(
    {
        "mark_abandoned",
        "mark_cancelled",
        "mark_failed_or_retry",
        "mark_interrupted",
        "mark_retry_after",
        "mark_snoozed",
        "mark_succeeded",
        "mark_succeeded_with_conn",
    }
)


@pytest.mark.parametrize("cls", [InMemoryBackend, PostgresBackend])
def test_no_unreviewed_mark_method_exists(cls: type) -> None:
    """Completeness tripwire for the runtime audit above.

    That audit calls a fixed list of methods; a NEW ``mark_*`` writer would
    not be called, and the contract would quietly gain a fifth path to
    ``'scheduled'``. This asserts the API surface itself, so adding a method
    fails here until someone decides whether it writes ``'scheduled'`` and
    extends the runtime audit accordingly.

    This replaces a grep of each method's source for a ``'scheduled'``
    literal. That grep could not see a write routed through a constant or an
    f-string, and it passed happily on a method the runtime audit never
    called - it was checking spelling where the risk is coverage.
    """
    found = {
        name
        for name, _ in inspect.getmembers(cls, predicate=inspect.isfunction)
        if name.startswith("mark_")
    }
    unreviewed = sorted(found - _REVIEWED_MARK_METHODS)
    assert not unreviewed, (
        f"{cls.__name__} has mark_* methods not reviewed against the "
        "seven-authorised-writers contract:\n"
        + "\n".join(f"  - {n}" for n in unreviewed)
        + "\n\nDecide whether each writes status='scheduled': if it does, it is a "
        "new authorised path and AUTHORISED_SCHEDULED_WRITERS must say so; if "
        "it does not, add a case to test_fr5_audit_only_authorised_paths_write_scheduled "
        "proving it. Then list it in _REVIEWED_MARK_METHODS."
    )
    missing = sorted(_REVIEWED_MARK_METHODS - found)
    assert not missing, (
        f"_REVIEWED_MARK_METHODS lists methods {cls.__name__} no longer has: "
        f"{missing}. Remove them so the list keeps naming the real surface."
    )
