"""The queue triage verdicts every operator-facing fleet view shares.

One pure, driver-free function decides what a queue's live state MEANS, so the
uncapped ``/insights`` imbalance table, the ``/api/fleet`` snapshot, and the
``taskq insights balance`` CLI cannot disagree about the same queue. The facts
come from the insights reads, never a second source of truth: the caller passes
the row's own values and gets back fault labels in triage order.

Precedence is deliberate:

* A paused queue earns exactly ``paused``. Pausing is intentional operator
  state: claims stop while running jobs finish and cron keeps producing onto
  the queue, so a rising depth is expected, not starvation.
* Otherwise the faults collect in the order an operator acts on them:
  ``promotion-stalled`` first, then ``unservable``, then ``over-capacity``.
* An empty list is healthy and renders no alarm at all.
"""

from __future__ import annotations

from datetime import datetime
from typing import Final

__all__ = [
    "OVER_CAPACITY",
    "PAUSED",
    "PROMOTION_STALLED",
    "PROMOTION_STALL_AGE_S",
    "UNSERVABLE",
    "queue_verdicts",
]

PAUSED: Final[str] = "paused"
PROMOTION_STALLED: Final[str] = "promotion-stalled"
UNSERVABLE: Final[str] = "unservable"
OVER_CAPACITY: Final[str] = "over-capacity"

#: How old the oldest due-but-unpromoted ``scheduled`` row has to be before
#: ``promotion-stalled`` fires, matching the promotion runbook's alarm.
#: ``fetch_queue_imbalance`` and ``fetch_queue_status_counts`` already filter
#: this population to ``scheduled_at <= statement_timestamp()``, so a
#: future-armed row never reads as a stall; only a row whose promotion the
#: sweep has not run yet can age past this bound.
PROMOTION_STALL_AGE_S: Final[float] = 300.0


def queue_verdicts(
    *,
    paused_at: datetime | None,
    due_pending_count: int,
    due_scheduled_count: int,
    oldest_due_scheduled_age_s: float | None,
    live_workers: int,
    routed_actor_count: int,
    uncapped_actor_count: int,
    actor_capacity: int | None,
    utilization: float | None,
) -> list[str]:
    """The queue's fault labels, in triage order; empty when healthy.

    The facts are the reads' own columns: ``due_pending_count`` is the
    claimable-now pending population (``fetch_queue_status_counts`` names it
    so, ``fetch_queue_imbalance`` reports it as ``depth``),
    ``oldest_due_scheduled_age_s`` is measured against the database clock, and
    the capacity trio is the actor-derived view (``actor_capacity`` NULL means
    no routed actor carries a cap, ``uncapped_actor_count`` says whether those
    actors are uncapped by design).

    Unservable is the shape where due work exists and nothing can take it:
    no live worker subscribed, no actor routing to the queue at all, or every
    routed actor capped at zero. With a live worker, an uncapped actor is NOT
    unservable, it is unbounded: the queue has capacity, it simply has no ceiling, which is why
    the pre-helper ``utilization is None`` reading false-alarmed live uncapped
    fleets.
    """
    if paused_at is not None:
        return [PAUSED]
    verdicts: list[str] = []
    if (
        due_scheduled_count > 0
        and oldest_due_scheduled_age_s is not None
        and oldest_due_scheduled_age_s > PROMOTION_STALL_AGE_S
    ):
        verdicts.append(PROMOTION_STALLED)
    if due_pending_count > 0 and (
        live_workers == 0
        or routed_actor_count == 0
        or (uncapped_actor_count == 0 and actor_capacity == 0)
    ):
        verdicts.append(UNSERVABLE)
    if utilization is not None and utilization > 1.0:
        verdicts.append(OVER_CAPACITY)
    return verdicts
