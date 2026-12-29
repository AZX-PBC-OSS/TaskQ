"""Driver-free value types and lock identity for queue retirement.

The operator surface in :mod:`taskq.worker.queue_ops` and the in-memory
parity helpers under :mod:`taskq.testing` both return and consume the value
types below. They live in this small driver-free module so the testing
package can import them without pulling ``asyncpg`` through the operator
surface's backend imports.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from taskq.backend._protocol import (
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy would drift from the reservation-namespace ban it encodes.
)
from taskq.constants import validate_positive
from taskq.exceptions import QueueRetiringError

__all__ = [
    "QUEUE_RETIREMENT_BLOCKER_CAP",
    "QUEUE_RETIREMENT_LOCK_SQL",
    "OverrideRetargetResult",
    "QueueRetirementStatus",
    "normalize_status_queue_filter",
    "queue_retirement_lock_key",
    "queue_retiring_error_from",
    "validate_retarget_arguments",
]

QUEUE_RETIREMENT_BLOCKER_CAP: Final[int] = 1000
"""Default per-category row cap for a bounded queue-retirement status read.

Each blocker category stops counting at ``cap + 1`` rows, which is enough to
prove that a category is non-empty (and therefore that the queue is not safe
to stop consuming) without scanning an arbitrarily deep backlog. The reported
category value is clamped to ``cap`` and flagged ``capped``; a reported
``blocking == 0`` remains exact because the probe reads one row past the cap.
"""

QUEUE_RETIREMENT_LOCK_SQL: Final[str] = (
    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))"
)
"""Transaction-scoped advisory lock serializing placement and queue lifecycle.

Retirement writes and ``move_actor_queue``'s final assignment flip take the
lock exclusively; the jobs placement-fence trigger takes its shared twin on
the same key. An accepted but uncommitted placement therefore finishes before
retirement can mark the queue, and a placement that arrives after retirement
waits and then reads the committed fence. The queue row may not exist yet, so
an advisory lock keyed by schema and queue name is the serialization point all
flows can always take. Operator locks are held only for the short
preflight/flip transaction, never across a backlog drain.
"""


def queue_retirement_lock_key(schema: str, queue: str) -> str:
    """The advisory-lock key for one schema's queue lifecycle."""
    return f"taskq:queue_retirement:{schema}:{queue}"


def normalize_status_queue_filter(queues: Sequence[str] | None) -> list[str] | None:
    """Validate and deduplicate the optional queue filter of a status read."""
    if queues is None:
        return None
    if isinstance(queues, (str, bytes)):
        msg = "queues must be a sequence of queue names, not a single string"
        raise ValueError(msg)
    names = list(dict.fromkeys(queues))
    for name in names:
        _validate_queue_name(name)
    return names


def queue_retiring_error_from(
    exc: BaseException, *, queue: str | None = None
) -> QueueRetiringError | None:
    """Translate a placement-fence check violation into QueueRetiringError.

    The trigger's constraint name is the only signal read; server message text
    is never parsed. Callers that know the target queue pass it so the typed
    error attributes it; otherwise the bounded trigger message is carried.
    """
    if getattr(exc, "constraint_name", None) != QueueRetiringError.constraint_name:
        return None
    if queue is not None:
        return QueueRetiringError(queue)
    return QueueRetiringError(message=str(getattr(exc, "message", exc)))


def validate_retarget_arguments(
    *,
    from_queue: str,
    to_queue: str | None,
    clear: bool,
    batch_size: int,
    statement_timeout_ms: int,
) -> None:
    """Validate an override-retarget request before any database work."""
    _validate_queue_name(from_queue)
    if not isinstance(clear, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: public operator boundary; an untyped truthy value must not silently select clear mode.
        msg = "clear must be a boolean"
        raise ValueError(msg)
    if clear and to_queue is not None:
        msg = "pass either to_queue or clear=True, not both"
        raise ValueError(msg)
    if not clear and to_queue is None:
        msg = "pass to_queue or clear=True"
        raise ValueError(msg)
    if to_queue is not None:
        _validate_queue_name(to_queue)
        if to_queue == from_queue:
            msg = (
                f"from_queue and to_queue are both {from_queue!r}; "
                "retargeting a queue onto itself is a no-op"
            )
            raise ValueError(msg)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)


@dataclass(frozen=True, slots=True)
class QueueRetirementStatus:
    """Bounded retirement-readiness report for one queue.

    Every count category is independently capped at ``queue_retirement``'s
    ``cap``. ``blocking`` sums the disjoint blocker classes: actor
    assignments, every hot override row (pending/scheduled, running, and
    operator-retryable terminal), non-override producer strays, and
    pending/scheduled non-override assignment-routed rows whose actor still
    routes to this queue. ``active_routed_rows`` is the wider live-routing total (all
    pending/scheduled/running rows whose shared effective routing target is
    this queue, overrides included) for operator context and is not added to
    ``blocking`` a second time.
    """

    queue: str
    retiring_at: datetime | None
    actor_assignments: int
    override_pending_scheduled: int
    override_running: int
    override_terminal_retryable: int
    producer_pending_scheduled: int
    assignment_pending_scheduled: int
    assignment_running: int
    active_routed_rows: int
    capped: bool = False

    @property
    def override_rows(self) -> int:
        """Every hot override row pinned to this queue, in any status."""
        return (
            self.override_pending_scheduled
            + self.override_running
            + self.override_terminal_retryable
        )

    @property
    def blocking(self) -> int:
        """Blocker rows and actor assignments still preventing consumer stop."""
        return (
            self.actor_assignments
            + self.override_pending_scheduled
            + self.override_running
            + self.override_terminal_retryable
            + self.producer_pending_scheduled
            + self.assignment_pending_scheduled
        )

    @property
    def safe_to_stop_consumers(self) -> bool:
        """True only when the bounded proof found zero blockers."""
        return self.blocking == 0


@dataclass(frozen=True, slots=True)
class OverrideRetargetResult:
    """Outcome of one bounded ``retarget_queue_overrides`` run.

    ``taken`` counts the rows matched by every processed batch window,
    ``retargeted`` counts the rows actually updated (an EPQ-dropped row is
    taken but not retargeted), ``remaining`` counts rows still carrying the
    source override after the run (clamped to the blocker cap), and ``batches``
    counts the non-empty batch windows that committed.
    """

    from_queue: str
    to_queue: str | None
    cleared: bool
    taken: int
    retargeted: int
    remaining: int
    batches: int
