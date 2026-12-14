"""Unit tests for InMemoryBackend.cancel_where (bulk cancel)."""

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import CancelPhase, JobFilter
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.types import BulkCancelResult

_NOW = datetime(2026, 1, 1, tzinfo=UTC)


async def test_cancel_where_pending_jobs() -> None:
    """cancel_where moves pending jobs straight to 'cancelled'."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    for _ in range(3):
        await backend.enqueue(make_enqueue_args(tags=("tenant-acme", "run-001"), scheduled_at=_NOW))
    for _ in range(2):
        await backend.enqueue(make_enqueue_args(tags=("tenant-other",), scheduled_at=_NOW))

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="offboard",
    )

    assert result.cancelled_directly == 3
    assert result.cancel_requested == 0
    assert result.total_affected == 3
    assert len(result.cancelled_ids) == 3

    remaining = await backend.list_jobs(JobFilter(tags=("tenant-other",)))
    assert len(remaining) == 2
    assert all(r.status == "pending" for r in remaining)


async def test_cancel_where_running_jobs_cooperative() -> None:
    """cancel_where sets cancel_phase=1 for running jobs (cooperative)."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row = await backend.enqueue(args)
    backend._jobs[row.id] = replace(
        backend._jobs[row.id], status="running", locked_by_worker=new_uuid()
    )

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="offboard",
    )

    assert result.cancelled_directly == 0
    assert result.cancel_requested == 1
    assert len(result.cancel_requested_ids) == 1

    updated = await backend.get(row.id)
    assert updated is not None
    assert updated.status == "running"
    assert updated.cancel_phase == CancelPhase.COOPERATIVE


async def test_cancel_where_mixed_statuses() -> None:
    """cancel_where handles both pending and running in one call."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    for _ in range(2):
        await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))

    args3 = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row3 = await backend.enqueue(args3)
    backend._jobs[row3.id] = replace(
        backend._jobs[row3.id], status="running", locked_by_worker=new_uuid()
    )

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="offboard",
    )

    assert result.cancelled_directly == 2
    assert result.cancel_requested == 1
    assert result.total_affected == 3


async def test_cancel_where_no_matches_returns_zero() -> None:
    """cancel_where with a filter matching nothing returns zero counts."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))

    result = await backend.cancel_where(
        JobFilter(tags=("nonexistent",)),
        reason="offboard",
    )

    assert result.cancelled_directly == 0
    assert result.cancel_requested == 0
    assert result.total_affected == 0


async def test_cancel_where_already_cancelled_not_affected() -> None:
    """Already-terminal jobs are not re-cancelled."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row = await backend.enqueue(args)
    backend._jobs[row.id] = replace(backend._jobs[row.id], status="cancelled", finished_at=_NOW)

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="offboard",
    )

    assert result.total_affected == 0


async def test_cancel_where_filter_by_batch_id() -> None:
    """cancel_where works with batch_id filter."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    bid = new_uuid()
    for _ in range(3):
        args = make_enqueue_args(
            tags=("tenant-acme",),
            scheduled_at=_NOW,
            metadata={"batch_id": str(bid)},
        )
        await backend.enqueue(args)
    await backend.enqueue(
        make_enqueue_args(scheduled_at=_NOW, metadata={"batch_id": str(new_uuid())})
    )

    result = await backend.cancel_where(
        JobFilter(batch_id=bid),
        reason="batch abort",
    )

    assert result.cancelled_directly == 3


async def test_cancel_where_filter_by_queue_and_actor() -> None:
    """cancel_where works with queue and actor filters."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    await backend.enqueue(make_enqueue_args(queue="default", actor="worker-a", scheduled_at=_NOW))
    await backend.enqueue(make_enqueue_args(queue="default", actor="worker-b", scheduled_at=_NOW))
    await backend.enqueue(make_enqueue_args(queue="priority", actor="worker-a", scheduled_at=_NOW))

    result = await backend.cancel_where(
        JobFilter(queue="default", actor="worker-a"),
        reason="abort",
    )

    assert result.cancelled_directly == 1


async def test_cancel_where_active_filter() -> None:
    """cancel_where with unfinished=True targets only non-terminal jobs."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    await backend.enqueue(make_enqueue_args(scheduled_at=_NOW))
    await backend.enqueue(make_enqueue_args(scheduled_at=_NOW))
    args3 = make_enqueue_args(scheduled_at=_NOW)
    row3 = await backend.enqueue(args3)
    backend._jobs[row3.id] = replace(backend._jobs[row3.id], status="succeeded", finished_at=_NOW)

    result = await backend.cancel_where(
        JobFilter(unfinished=True),
        reason="drain",
    )

    assert result.cancelled_directly == 2


async def test_cancel_where_cap_bounds_the_write_and_reports_it() -> None:
    """``max_affected`` bounds the write, ``cap_reached`` says so, and the rows
    past the cap stay cancellable for the next call."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    for _ in range(3):
        await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))

    first = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)), reason="offboard", max_affected=2
    )

    assert first.cancelled_directly == 2
    assert first.total_affected == 2
    assert first.cap_reached is True
    remaining = await backend.list_jobs(JobFilter(tags=("tenant-acme",), status="pending"))
    assert len(remaining) == 1, "the row past the cap is left for a re-run"

    second = await backend.cancel_where(JobFilter(tags=("tenant-acme",)), reason="offboard")

    assert second.cancelled_directly == 1
    assert second.cap_reached is False, "an uncapped call never reports a reached cap"


async def test_cancel_where_cap_above_the_match_set_is_not_a_reached_cap() -> None:
    """A cap the match set never reaches is not a reached cap."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)), reason="offboard", max_affected=10
    )

    assert result.cancelled_directly == 1
    assert result.cap_reached is False


async def test_cancel_where_cap_spends_on_pending_scheduled_before_running() -> None:
    """Under a cap the mirror selects in PostgreSQL's arm order.

    The PostgreSQL drain finishes the pending/scheduled arm before it stamps any
    running row, so a one-row allowance cancels the queued job and leaves the
    running one alone. Selection order is therefore part of the cap's contract,
    not a display preference: a mirror that ordered by anything else (the list's
    default priority-first ordering or plain id order, say) would cancel a
    different job under the same cap. The claimed row is enqueued FIRST so plain
    id order points at it, and the assertion still expects the pending one.
    """
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    claimed = await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))
    queued = await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))
    backend._jobs[claimed.id] = replace(
        backend._jobs[claimed.id], status="running", locked_by_worker=new_uuid()
    )

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)), reason="offboard", max_affected=1
    )

    assert result.cancelled_ids == (queued.id,), "the pending row owns the allowance first"
    assert result.cancel_requested == 0
    assert result.cap_reached is True
    running_row = await backend.get(claimed.id)
    assert running_row is not None
    assert running_row.status == "running"
    assert running_row.cancel_phase == CancelPhase.NONE


async def test_cancel_where_rejects_a_non_positive_cap() -> None:
    """A cap is a positive count; zero or negative is a caller bug."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    row = await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))

    for bad in (0, -1):
        with pytest.raises(ValueError, match="max_affected"):
            await backend.cancel_where(
                JobFilter(tags=("tenant-acme",)), reason=None, max_affected=bad
            )

    unchanged = await backend.get(row.id)
    assert unchanged is not None and unchanged.status == "pending"


async def test_cancel_where_ignores_filter_limit() -> None:
    """cancel_where cancels ALL matching jobs even when filter.limit is small.

    Guards against the H3 bug: _list_jobs applies filters.limit (default
    100). If _cancel_where reuses _list_jobs without sanitizing the filter,
    a caller passing JobFilter(limit=5, tags=...) would cancel only 5 jobs.
    """
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    for _ in range(11):
        await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",), limit=5),
        reason="offboard",
    )

    assert result.cancelled_directly == 11
    assert result.total_affected == 11


async def test_cancel_where_already_cooperative_cancel_not_recounted() -> None:
    """A running job already in cooperative cancel (cancel_phase=1) is
    not double-counted by a subsequent cancel_where call."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row = await backend.enqueue(args)
    worker_id = new_uuid()
    backend._jobs[row.id] = replace(
        backend._jobs[row.id],
        status="running",
        locked_by_worker=worker_id,
        cancel_phase=CancelPhase.COOPERATIVE,
        cancel_requested_at=_NOW,
    )

    result = await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="offboard",
    )

    assert result.cancel_requested == 0
    assert result.total_affected == 0


async def test_cancel_where_events_inserted() -> None:
    """cancel_where inserts state_change + cancel_request events for
    pending jobs, matching single-job write_cancel_request semantics."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row = await backend.enqueue(args)

    await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="test",
    )

    events = await backend.get_events(row.id)
    kinds = [e.kind for e in events]
    assert "state_change" in kinds
    assert "cancel_request" in kinds
    sc = [e for e in events if e.kind == "state_change"]
    assert sc[0].detail["from_state"] in ("pending", "scheduled")
    assert sc[0].detail["to_state"] == "cancelled"


async def test_cancel_where_running_event_only_cancel_request() -> None:
    """Running jobs get only cancel_request (no state_change)."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row = await backend.enqueue(args)
    backend._jobs[row.id] = replace(
        backend._jobs[row.id], status="running", locked_by_worker=new_uuid()
    )

    await backend.cancel_where(
        JobFilter(tags=("tenant-acme",)),
        reason="test",
    )

    events = await backend.get_events(row.id)
    kinds = [e.kind for e in events]
    assert "cancel_request" in kinds
    assert "state_change" not in kinds


async def test_cancel_where_wakes_cancel_subscribers() -> None:
    """cancel_where sets cancel wake events for running jobs."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    args = make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW)
    row = await backend.enqueue(args)
    backend._jobs[row.id] = replace(
        backend._jobs[row.id], status="running", locked_by_worker=new_uuid()
    )

    async with backend.subscribe_cancel_wake() as event:
        assert not event.is_set()
        await backend.cancel_where(
            JobFilter(tags=("tenant-acme",)),
            reason="test",
        )
        assert event.is_set()


async def test_cancel_where_returns_bulk_cancel_result_type() -> None:
    """cancel_where returns a BulkCancelResult instance."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    await backend.enqueue(make_enqueue_args(tags=("x",), scheduled_at=_NOW))

    result = await backend.cancel_where(JobFilter(tags=("x",)), reason=None)

    assert isinstance(result, BulkCancelResult)


async def test_bulk_cancel_marks_origin_consistently_with_single_job_cancel() -> None:
    """A job cancelled by a bulk filter carries the same cancel-origin
    marker on its row as the same job cancelled one at a time.

    Bulk cancel is how an operator offboards a tenant or aborts a bad
    deploy, and it is exactly the moment monitoring needs to say *why*
    thousands of rows went terminal. If the bulk path writes a different
    marker from the single-job path - or none at all - a cancelled-jobs
    dashboard splits into two populations that mean the same thing, and
    the bulk one is the population with no explanation attached.
    """
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    single = await backend.enqueue(make_enqueue_args(tags=("single",), scheduled_at=_NOW))
    bulk = await backend.enqueue(make_enqueue_args(tags=("bulk",), scheduled_at=_NOW))

    await backend.write_cancel_request(single.id, "offboard")
    await backend.cancel_where(JobFilter(tags=("bulk",)), reason="offboard")

    single_row = await backend.get(single.id)
    bulk_row = await backend.get(bulk.id)
    assert single_row is not None
    assert bulk_row is not None
    assert single_row.status == bulk_row.status == "cancelled"

    assert bulk_row.error_class is not None, (
        "a bulk-cancelled job row carries no cancel-origin marker, so a "
        "mass cancellation is indistinguishable on the row from any other "
        "terminal cancel"
    )
    assert bulk_row.error_class == single_row.error_class, (
        "the bulk-cancel and single-job cancel paths stamp different "
        f"cancel-origin markers ({bulk_row.error_class!r} vs "
        f"{single_row.error_class!r}); the same outcome must read the same "
        "way whichever path produced it"
    )


async def test_bulk_cancelled_job_leaves_terminal_timeline_entry() -> None:
    """Every job a bulk cancel terminates keeps a terminal-cancel entry on
    its event timeline.

    The bulk path writes its events in bounded batches rather than one per
    call, which is the shape most likely to lose a transition under
    batching. No cancelled job may end with a timeline that never shows it
    ending.
    """
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    rows = [
        await backend.enqueue(make_enqueue_args(tags=("tenant-acme",), scheduled_at=_NOW))
        for _ in range(3)
    ]

    await backend.cancel_where(JobFilter(tags=("tenant-acme",)), reason="offboard")

    for row in rows:
        updated = await backend.get(row.id)
        assert updated is not None
        assert updated.status == "cancelled"
        events = await backend.get_events(row.id)
        terminal = [
            e
            for e in events
            if e.kind == "state_change" and (e.detail or {}).get("to_state") == "cancelled"
        ]
        assert terminal, (
            "a bulk-cancelled job left no terminal-cancel entry on its event "
            f"timeline; kinds were {[e.kind for e in events]}"
        )
