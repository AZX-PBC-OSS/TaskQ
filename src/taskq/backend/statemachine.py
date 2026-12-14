"""Canonical encoding of the job state machine.

Provides ``VALID_TRANSITIONS``, ``TERMINAL_STATUSES``, and
``assert_valid_transition``, the application-level fast-path check
that catches obvious bugs before they reach the SQL WHERE clause.
The SQL clause remains the authoritative serialization gate.
"""

from taskq.backend._protocol import JobId, JobStatus
from taskq.exceptions import IllegalStateTransition

__all__ = [
    "ACTIVE_STATUSES",
    "TERMINAL_STATUSES",
    "VALID_TRANSITIONS",
    "JobStatus",
    "assert_valid_transition",
]

TERMINAL_STATUSES: frozenset[JobStatus] = frozenset(
    {"succeeded", "failed", "cancelled", "crashed", "abandoned"}
)

VALID_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    "pending": frozenset(
        {"running", "cancelled", "failed", "scheduled"}
    ),  # failed only via deadline-exceeded sweep; scheduled only via the
    # operator snooze (an operator deferring a queued job)
    "scheduled": frozenset(
        {"pending", "cancelled", "failed", "scheduled"}
    ),  # failed only via deadline-exceeded sweep; scheduled only via the
    # operator snooze (a monotonic re-delay of an already-scheduled job)
    "running": frozenset(
        {"succeeded", "failed", "cancelled", "crashed", "abandoned", "scheduled", "pending"}
    ),  # pending only via the lease-expiry and heartbeat-timeout sweep
    "succeeded": frozenset(),
    "failed": frozenset(),
    "cancelled": frozenset(),
    "crashed": frozenset(),
    "abandoned": frozenset(),
}

ACTIVE_STATUSES: frozenset[JobStatus] = frozenset(VALID_TRANSITIONS) - TERMINAL_STATUSES
"""Non-terminal job statuses, the complement of :data:`TERMINAL_STATUSES`
over the full :data:`JobStatus` set.

'Active' here means 'not yet finished': it includes pending, scheduled,
and running jobs, not just executing jobs. This captures all jobs that
may still transition to other states or be cancelled.

Derived from ``VALID_TRANSITIONS`` keys so that adding a new non-terminal
state to the state machine automatically includes it here without a
second edit.  Used by ``JobFilter(unfinished=True)``.
"""


def assert_valid_transition(
    from_status: JobStatus,
    to_status: JobStatus,
    job_id: JobId,
) -> None:
    """Raise :class:`~taskq.exceptions.IllegalStateTransition` if the
    transition is not in ``VALID_TRANSITIONS``.

    Parameter order: ``(from_status, to_status, job_id)``.
    """
    if to_status not in VALID_TRANSITIONS[from_status]:
        raise IllegalStateTransition(job_id, from_status, to_status)
