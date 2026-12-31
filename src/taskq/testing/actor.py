from __future__ import annotations

import asyncio
from collections.abc import Collection
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from uuid import UUID

from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import (
    BACKEND_PROTOCOL_VERSION,
    AttemptRow,
    Backend,
    CancelFlag,
    CancelPhase,
    DenialReason,
    EnqueueArgs,
    ErrorInfo,
    EventRow,
    JobFilter,
    JobRow,
    QueueSummary,
    ScheduleCreateArgs,
    ScheduleDisabledBy,
    ScheduleRecord,
    ScheduleUpdateArgs,
    SnoozeOutcome,
    WorkerFleetSummary,
)
from taskq.constants import (
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    validate_acquire_timeout,
)
from taskq.dlq import DeadLetterSummary
from taskq.retry import OnCancel, OnRetryExhausted, OnSuccess, RetryClassifierHook, RetryPolicy

__all__ = [
    "EmptyPayload",
    "FakeBackend",
    "StubActorConfig",
    "as_backend",
    "default_actor_config",
]


@dataclass(frozen=True, slots=True)
class StubActorConfig:
    retry: RetryPolicy
    non_retryable_exceptions: tuple[type[Exception], ...] = ()
    retry_classifier: RetryClassifierHook | None = None
    on_retry_exhausted: OnRetryExhausted | None = None
    on_retry_exhausted_timeout: float = 3.0
    on_success: OnSuccess | None = None
    on_success_timeout: float = 3.0
    on_cancel: OnCancel | None = None
    on_cancel_timeout: float = 3.0


def default_actor_config() -> StubActorConfig:
    return StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))


class EmptyPayload(BaseModel):
    pass


def _make_job_row() -> JobRow:
    return JobRow(
        id=new_job_id(),
        actor="test_actor",
        queue="default",
        identity_key=None,
        fairness_key=None,
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        scheduled_at=datetime(2026, 1, 1, tzinfo=UTC),
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        finished_at=None,
        last_heartbeat_at=None,
        locked_by_worker=new_uuid(),
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=CancelPhase.NONE,
        error_class=None,
        error_message=None,
        error_traceback=None,
        progress_state={},
        progress_seq=0,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=None,
        span_id=None,
        metadata={},
        tags=(),
    )


class FakeBackend:
    """Minimal backend recording method calls for assertions.

    The terminal writes model the real backends' fencing, not just the
    happy path: Postgres and the in-memory twin both fence on
    ``(status='running', locked_by_worker, attempt)``, so once one
    terminal write has moved a job row out of ``running`` every later
    terminal write for that job matches nothing and reports ``None``.
    The double keeps the terminal-state half of that contract, the first
    ``mark_succeeded``/``mark_cancelled`` for a job id lands, any
    subsequent one returns ``None``, so a test exercising a
    cancel/success race cannot pass vacuously against a backend that let
    both writes land. The worker/attempt conjuncts are subsumed by
    first-writer-wins: the landing write IS the holder's, and on the real
    backends a repeated write fails the status conjunct even from the
    same worker and attempt.
    """

    # Bound to the canonical constant (not a literal) so the fake can
    # never drift behind a protocol bump (a hardcoded 2 survives a
    # list_jobs contract change unnoticed).
    BACKEND_PROTOCOL_VERSION: int = BACKEND_PROTOCOL_VERSION
    supports_transactional_simulation: bool = False

    def __init__(
        self,
        *,
        mark_snoozed_return: Literal["scheduled", "failed", "noop"] = "scheduled",
        mark_retry_after_return: Literal[
            "scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"
        ] = "scheduled",
        mark_interrupted_return: Literal[
            "pending", "scheduled", "failed:DeadlineExceeded", "noop"
        ] = "pending",
    ) -> None:
        self.mark_succeeded_calls: list[
            tuple[UUID, UUID, dict[str, object] | None, bytes | None]
        ] = []
        self.mark_cancelled_calls: list[dict[str, object]] = []
        self.mark_snoozed_calls: list[dict[str, object]] = []
        self.mark_retry_after_calls: list[dict[str, object]] = []
        self.mark_interrupted_calls: list[dict[str, object]] = []
        self.mark_failed_or_retry_calls: list[dict[str, object]] = []
        # The fence's terminal-state half: job ids a terminal write
        # already moved out of 'running', mapped to the outcome that won.
        self._terminal_outcomes: dict[UUID, str] = {}
        self._mark_snoozed_return: Literal["scheduled", "failed", "noop"] = mark_snoozed_return
        self._mark_retry_after_return: Literal[
            "scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"
        ] = mark_retry_after_return
        self._mark_interrupted_return: Literal[
            "pending", "scheduled", "failed:DeadlineExceeded", "noop"
        ] = mark_interrupted_return

    def _land_terminal_write(self, job_id: UUID, outcome: str) -> bool:
        """The double's fence: the first terminal write for *job_id* lands
        (``True``); every later one is fenced out (``False``), the way the
        real backends' ``status='running'`` conjunct matches nothing once
        the row has gone terminal."""
        if job_id in self._terminal_outcomes:
            return False
        self._terminal_outcomes[job_id] = outcome
        return True

    def _terminal_row(self, job_id: UUID, outcome: Literal["succeeded", "cancelled"]) -> JobRow:
        """The row a landed terminal write reports.

        The real backends return the row the write itself produced (PG's
        ``RETURNING``, the in-memory twin's stored row); the minimal
        double holds no rows, so it answers with the same terminal shape
        for the id whose write just landed.
        """
        return replace(
            _make_job_row(),
            id=job_id,
            status=outcome,
            finished_at=datetime(2026, 1, 1, tzinfo=UTC),
            locked_by_worker=None,
            lock_expires_at=None,
        )

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        if acquire_timeout is not None:
            validate_acquire_timeout(acquire_timeout)
        raise NotImplementedError

    async def enqueue_with_conn(self, conn: object, args: EnqueueArgs) -> JobRow:
        raise NotImplementedError

    async def dispatch_batch(
        self, worker_id: UUID, queues: list[str], limit: int, lock_lease: timedelta
    ) -> list[JobRow]:
        raise NotImplementedError

    async def dispatch_budgeted(
        self,
        worker_id: UUID,
        *,
        capacity: int,
        budgets: object,
        state: object,
        candidate_queues: object,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        raise NotImplementedError

    async def heartbeat_jobs(self, worker_id: UUID, lock_lease: timedelta) -> int:
        return 0

    async def extend_reservation_leases(self, worker_id: UUID, lock_lease: timedelta) -> int:
        return 0

    async def mark_succeeded(
        self,
        job_id: UUID,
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
        self.mark_succeeded_calls.append((job_id, worker_id, result, result_bytes))
        if self._land_terminal_write(job_id, "succeeded"):
            return self._terminal_row(job_id, "succeeded")
        return None

    async def mark_succeeded_with_conn(
        self,
        conn: object,
        job_id: UUID,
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
        return await self.mark_succeeded(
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

    async def mark_failed_or_retry(
        self,
        job_id: UUID,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow:
        self.mark_failed_or_retry_calls.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "error_info": error_info,
                "retry_delay": retry_delay,
            }
        )
        return _make_job_row()

    async def mark_cancelled(
        self,
        job_id: UUID,
        worker_id: UUID,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        self.mark_cancelled_calls.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "progress_seq": progress_seq,
                "progress_state": progress_state,
            }
        )
        if self._land_terminal_write(job_id, "cancelled"):
            return self._terminal_row(job_id, "cancelled")
        return None

    async def write_cancel_escalation(
        self, job_id: UUID, worker_id: UUID, phase: Literal[2]
    ) -> bool:
        return False

    async def mark_abandoned(
        self,
        job_id: UUID,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
    ) -> bool:
        return False

    async def mark_snoozed(
        self,
        job_id: UUID,
        worker_id: UUID,
        delay: timedelta,
        *,
        metadata_update: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        outcome: SnoozeOutcome = "snoozed",
        attempt: int | None = None,
        claim_epoch: int | None = None,
        denial_reason: DenialReason = "capacity",
    ) -> Literal["scheduled", "failed", "noop"]:
        self.mark_snoozed_calls.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "delay": delay,
                "metadata_update": metadata_update,
                "progress_seq": progress_seq,
                "progress_state": progress_state,
                "outcome": outcome,
                "denial_reason": denial_reason,
            }
        )
        return self._mark_snoozed_return

    async def mark_retry_after(
        self,
        job_id: UUID,
        worker_id: UUID,
        delay: timedelta,
        *,
        consume_budget: bool = True,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"]:
        self.mark_retry_after_calls.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "delay": delay,
                "consume_budget": consume_budget,
                "progress_seq": progress_seq,
                "progress_state": progress_state,
            }
        )
        return self._mark_retry_after_return

    async def mark_interrupted(
        self,
        job_id: UUID,
        worker_id: UUID,
        *,
        attempt: int,
        hold: timedelta,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["pending", "scheduled", "failed:DeadlineExceeded", "noop"]:
        self.mark_interrupted_calls.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "hold": hold,
                "progress_seq": progress_seq,
                "progress_state": progress_state,
            }
        )
        return self._mark_interrupted_return

    async def write_attempt(self, attempt: AttemptRow) -> None:
        pass

    async def get_attempts(self, job_id: UUID) -> list[AttemptRow]:
        return []

    async def get_events(self, job_id: UUID) -> list[EventRow]:
        return []

    async def write_cancel_request(self, job_id: UUID, reason: str | None) -> bool:
        return False

    async def poll_cancel_flags(self, worker_id: UUID) -> list[CancelFlag]:
        return []

    async def scheduled_to_pending(self) -> int:
        return 0

    async def deadline_sweep(self) -> int:
        return 0

    async def reclaim_expired_locks(self, cancel_grace: timedelta, cleanup_grace: timedelta) -> int:
        return 0

    async def get(self, job_id: UUID) -> JobRow | None:
        return None

    async def list_jobs(self, filters: JobFilter) -> list[JobRow]:
        return []

    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        return {}

    async def count_active_jobs(self, queues: list[str]) -> int:
        return 0

    async def get_actor_max_pending(self) -> dict[str, int | None]:
        return {}

    async def has_active_descendants(
        self,
        root_job_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; the fake has no statement to bound.
    ) -> bool:
        """No descendants: the fake holds no jobs."""
        return False

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; the fake has no statement to bound.
    ) -> QueueSummary:
        """The empty-fleet snapshot: the fake holds no jobs."""
        return QueueSummary(
            captured_at=datetime.now(UTC),
            pending_jobs=0,
            scheduled_jobs=0,
            running_jobs=0,
            oldest_due_age_seconds=None,
            expired_lease_jobs=0,
            queues=(),
            truncated=False,
        )

    async def list_workers(
        self,
        *,
        liveness_seconds: int = 30,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; the fake has no statement to bound.
    ) -> WorkerFleetSummary:
        """The empty-fleet snapshot: the fake registers no workers."""
        return WorkerFleetSummary(
            captured_at=datetime.now(UTC),
            workers=(),
            active_count=0,
            stale_count=0,
            has_live_leader=False,
            liveness_window_seconds=liveness_seconds,
            truncated=False,
        )

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; the fake has no statement to bound.
    ) -> DeadLetterSummary:
        """The empty-queue snapshot: the fake models a migrated backend holding
        no dead letters."""
        return DeadLetterSummary(
            installed=True,
            open_count=0,
            truncated=False,
            sample_cap=sample_cap,
            oldest_open_age_seconds=None,
        )

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: object = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        raise NotImplementedError

    def subscribe_wake(self) -> AbstractAsyncContextManager[asyncio.Event]:
        raise NotImplementedError

    async def create_schedule(self, args: ScheduleCreateArgs) -> object:
        raise NotImplementedError

    async def converge_schedule(self, args: ScheduleCreateArgs) -> object:
        raise NotImplementedError

    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> list[ScheduleRecord]:
        raise NotImplementedError

    async def update_schedule(self, schedule_id: UUID, args: ScheduleUpdateArgs) -> object:
        raise NotImplementedError

    async def delete_schedule(self, schedule_id: UUID) -> None:
        raise NotImplementedError

    async def get_schedule_by_name(self, actor: str, name: str = "") -> object:
        raise NotImplementedError

    async def delete_schedule_by_name(self, actor: str, name: str = "") -> bool:
        raise NotImplementedError

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        raise NotImplementedError

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        raise NotImplementedError

    async def prune_orphan_schedules(
        self,
        declared: Collection[tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        raise NotImplementedError


def as_backend(fb: FakeBackend) -> Backend:
    return cast(Backend, fb)
