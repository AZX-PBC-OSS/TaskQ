"""Bulk cancel implementation for InMemoryBackend.

Module-level function following the same pattern as ``testing/_reads.py``,
``testing/_terminal.py``, etc.
"""

from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING
from uuid import UUID

from taskq.backend._protocol import BulkCancelResult, CancelPhase, JobFilter, JobRow
from taskq.constants import CANCEL_ORIGIN_PENDING, validate_positive

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = ["_cancel_where"]

#: The two write arms, in the order PostgreSQL runs them (pending/scheduled
#: first, then running). The mirror must select in that order too: a capped
#: call writes a prefix of it, so a different order would cancel a different
#: set than PG under the same cap. A status neither arm writes (a terminal row
#: the filter matched) sorts last; the loop leaves it untouched either way.
_WRITE_ARM = {"pending": 0, "scheduled": 0, "running": 1}
_UNWRITTEN_ARM = 2


def _write_order(row: JobRow) -> tuple[int, UUID]:
    """The drain's selection key: arm, then id ascending within the arm."""
    return (_WRITE_ARM.get(row.status, _UNWRITTEN_ARM), row.id)


async def _cancel_where(
    self: "InMemoryBackend",
    filter: JobFilter,
    reason: str | None,
    *,
    max_affected: int | None = None,
) -> BulkCancelResult:
    from taskq.testing._reads import _list_jobs

    if max_affected is not None:
        validate_positive("max_affected", max_affected)
    # Sanitize the filter: cancel_where ignores limit, cursor, and order_by.
    # Use a very large limit instead of None because JobFilter.limit is typed
    # as int (not int | None) with a __post_init__ guard against negatives.
    # cursor=None disables keyset slicing; order_by=None drops the caller's
    # paging order, which cancel does not owe (JobFilter.order_by docstring).
    sanitized = dc_replace(filter, limit=2**31, cursor=None, order_by=None)
    rows = await _list_jobs(self, sanitized)
    # The PG drain returns ``array_agg(id ORDER BY id)`` per arm and runs the
    # pending/scheduled arm to completion before the running arm, so this
    # order is the write order, not a display preference: ``cancelled_ids``
    # is UUID-ascending inside each arm, and the cooperative arm follows the
    # direct arm. No JobSortField orders that way (``ordering_for``'s default
    # orders priority first), so the order is imposed here.
    rows.sort(key=_write_order)

    cancelled_ids: list[UUID] = []
    cancel_requested_ids: list[UUID] = []

    for row in rows:
        if max_affected is not None and len(cancelled_ids) + len(cancel_requested_ids) >= (
            max_affected
        ):
            # The cap bounds the write: the remaining matching rows stay
            # untouched for a later call, exactly as the PG drain leaves them.
            break
        if row.status in ("pending", "scheduled"):
            now = self._clock.now()
            self._jobs[row.id] = dc_replace(
                row,
                status="cancelled",
                finished_at=now,
                # Twin of the PG drain's cancelled CTE: the bulk path stamps
                # the same before-start origin marker the single-job
                # write_cancel_request path stamps, on the row only.
                error_class=CANCEL_ORIGIN_PENDING,
            )
            self._append_state_change_event(
                job_id=row.id,
                from_state=row.status,
                to_state="cancelled",
                now=now,
            )
            self._append_cancel_request_event(row.id, now, reason)
            cancelled_ids.append(row.id)

        elif row.status == "running" and row.cancel_phase == CancelPhase.NONE:
            now = self._clock.now()
            self._jobs[row.id] = dc_replace(
                row,
                cancel_requested_at=now,
                cancel_phase=CancelPhase.COOPERATIVE,
            )
            self._append_cancel_request_event(row.id, now, reason)
            for event in self._cancel_wake_subscribers:
                event.set()
            cancel_requested_ids.append(row.id)

    total_affected = len(cancelled_ids) + len(cancel_requested_ids)
    return BulkCancelResult(
        cancelled_directly=len(cancelled_ids),
        cancel_requested=len(cancel_requested_ids),
        cancelled_ids=tuple(cancelled_ids),
        cancel_requested_ids=tuple(cancel_requested_ids),
        cap_reached=max_affected is not None and total_affected == max_affected,
    )
