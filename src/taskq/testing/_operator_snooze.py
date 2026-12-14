"""Operator snooze for InMemoryBackend: the twin of the PostgreSQL statement.

The production verb is one guarded statement (``_sql_templates.snooze_job``):
it locks the row, classifies every eligibility condition, reschedules when the
verdict is clear, and appends the ``admin_snooze`` ``state_change`` event. This
module mirrors that verb on the mirror's store, in the same refusal precedence,
so a test that drives an operator deferral sees the same answer the production
backend gives.

The mirror models vanilla jobs only: ``JobRow`` carries no ``step_key`` and no
``deps_pending`` counter, so no row reachable here can be workflow-owned or in
join-wait. Those two refusals (``workflow``, ``deps_pending``) are therefore
unreachable by construction rather than skipped, and are exercised against
``PostgresBackend`` in the real-database tests. ``stale_state`` is the
PostgreSQL statement's catch-all for a statement-level guard no diagnostic can
name; with one store write and no concurrent writer inside the call, it cannot
arise here either.
"""

from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING

from taskq._json import sanitize_nul_str, sanitize_surrogates
from taskq.backend._protocol import (
    OperatorSnoozeResult,
    validate_operator_snooze_delay,
)
from taskq.backend._sql_fragments import ADMIN_SNOOZE_EVENT_REASON
from taskq.constants import MIN_DEFERRAL_INTERVAL

if TYPE_CHECKING:
    from taskq.backend._protocol import JobId
    from taskq.testing.in_memory import InMemoryBackend


async def snooze_job(
    self: "InMemoryBackend",
    job_id: "JobId",
    *,
    delay_seconds: int,
    operator_subject: str,
    operator_reason: str | None = None,
) -> OperatorSnoozeResult:
    """Defer one queued job, in the PostgreSQL statement's refusal precedence."""
    validate_operator_snooze_delay(delay_seconds)
    row = self._jobs.get(job_id)
    if row is None:
        return OperatorSnoozeResult(refusal="not_found")
    if row.status == "running":
        # An attempt is live: deferring it would race that attempt's own
        # terminal write, so the refusal is the same one production gives.
        return OperatorSnoozeResult(refusal="running")
    if row.status not in ("pending", "scheduled"):
        return OperatorSnoozeResult(refusal="terminal")
    if row.cancel_phase != 0 or row.cancel_requested_at is not None:
        # Operator intent to cancel outranks operator intent to defer; the
        # reschedule would launder the in-flight request.
        return OperatorSnoozeResult(refusal="cancelling")

    now = self._clock.now()
    # The non-consuming deferral floor, the same one the SQL arm's
    # GREATEST applies: the validated delay is already at or above it, and
    # reading the shared constant keeps the two backends on one bound if it
    # ever moves.
    effective_delay = max(timedelta(seconds=delay_seconds), MIN_DEFERRAL_INTERVAL)
    candidate_at = now + effective_delay
    if row.schedule_to_close is not None and candidate_at > row.schedule_to_close:
        return OperatorSnoozeResult(refusal="deadline")
    if row.status == "scheduled" and row.scheduled_at >= candidate_at:
        # Monotonic: the deferral only ever moves a job later, so this one
        # writes nothing and reports where the job already sits.
        return OperatorSnoozeResult(refusal="already_deferred_later", scheduled_at=row.scheduled_at)

    previous_status = row.status
    # Only the schedule moves: snooze_count (the actor-visible record of an
    # actor's own Snooze) and assignment_routed (a producer-placed pending row
    # still routes by its queue label) are not this verb's state to rewrite.
    self._jobs[job_id] = replace(row, status="scheduled", scheduled_at=candidate_at)

    # The reason's shape law, identical to the PostgreSQL statement's: a lone
    # surrogate or a NUL is stored in its visible escaped form, so the two
    # backends hand out the same event detail for the same input.
    sanitized_reason = (
        sanitize_nul_str(sanitize_surrogates(operator_reason))
        if operator_reason is not None
        else None
    )
    self._append_state_change_event(
        job_id=job_id,
        from_state=previous_status,
        to_state="scheduled",
        now=now,
        reason=ADMIN_SNOOZE_EVENT_REASON,
        requested_delay_seconds=delay_seconds,
        effective_delay_seconds=int(effective_delay.total_seconds()),
        # JSON-native, matching the PostgreSQL statement's jsonb shape: a raw
        # datetime round-trips only on this backend and would diverge a
        # consumer reading the same event from either backend.
        scheduled_at=candidate_at.isoformat(),
        operator_reason=sanitized_reason,
        principal_subject=operator_subject,
    )
    return OperatorSnoozeResult(scheduled_at=candidate_at)


async def snooze_job_with_conn(
    self: "InMemoryBackend",
    conn: object,
    job_id: "JobId",
    *,
    delay_seconds: int,
    operator_subject: str,
    operator_reason: str | None = None,
) -> OperatorSnoozeResult:
    """Caller-supplied-connection form: the mirror has no transactions to join.

    *conn* is deliberately unused (the same shape ``_enqueue_with_conn`` takes):
    this backend's writes are in-memory store mutations, so there is nothing to
    enlist a driver connection in.
    """
    return await snooze_job(
        self,
        job_id,
        delay_seconds=delay_seconds,
        operator_subject=operator_subject,
        operator_reason=operator_reason,
    )
