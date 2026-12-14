"""Operator snooze on the in-memory backend: the twin's semantics and event shape.

The production verb is one guarded PostgreSQL statement; this module pins the
mirror's half of that contract (refusal precedence, the monotonic deferral, the
counters it must not touch, and the ``admin_snooze`` event it appends) plus the
delay window both backends enforce at the Python boundary. The real-database
half, including the refusals only PostgreSQL can represent (``workflow``,
``deps_pending``) and the three-write rollback, lives in
``tests/test_operator_snooze_pg.py``.
"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from taskq._ids import new_job_id
from taskq.backend._protocol import (
    OPERATOR_SNOOZE_REFUSAL_VALUES,
    EnqueueArgs,
    JobRow,
    OperatorSnoozeResult,
    validate_operator_snooze_delay,
)
from taskq.backend._sql_fragments import ADMIN_SNOOZE_EVENT_REASON
from taskq.constants import ADMIN_SNOOZE_MAX_SECONDS, MIN_DEFERRAL_INTERVAL
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _args(
    *,
    scheduled_at: datetime = _START,
    schedule_to_close: datetime | None = None,
) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor="test_actor",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=scheduled_at,
        schedule_to_close=schedule_to_close,
    )


async def _pending(memory_jobs: InMemoryBackend, **kwargs: object) -> EnqueueArgs:
    args = _args(**kwargs)  # pyright: ignore[reportArgumentType]  # Why: the kwargs are this helper's own narrow pass-through.
    row = await memory_jobs.enqueue(args)
    assert row.status == "pending"
    return args


async def _scheduled(
    memory_jobs: InMemoryBackend, *, delay_seconds: int = 3600, **kwargs: object
) -> EnqueueArgs:
    args = _args(scheduled_at=_START + timedelta(seconds=delay_seconds), **kwargs)  # pyright: ignore[reportArgumentType]  # Why: pass-through as above.
    row = await memory_jobs.enqueue(args)
    assert row.status == "scheduled"
    return args


def _stored(backend: InMemoryBackend, args: EnqueueArgs) -> JobRow:
    row = backend._jobs.get(args.id)  # pyright: ignore[reportPrivateUsage]  # Why: the post-state read every in-memory backend suite uses; no await needed.
    assert row is not None
    return row


# ── The applied deferral ───────────────────────────────────────────────


async def test_a_pending_job_is_deferred_onto_a_timer(memory_jobs: InMemoryBackend) -> None:
    args = await _pending(memory_jobs)

    outcome = await memory_jobs.snooze_job(
        args.id,
        delay_seconds=600,
        operator_subject="ops@example.com",
        operator_reason="waiting on upstream",
    )

    assert outcome.applied
    assert outcome.refusal is None
    assert outcome.scheduled_at == _START + timedelta(seconds=600)
    row = _stored(memory_jobs, args)
    assert row.status == "scheduled"
    assert row.scheduled_at == outcome.scheduled_at


async def test_an_already_scheduled_job_is_re_delayed_later(
    memory_jobs: InMemoryBackend,
) -> None:
    """The deferral is monotonic in the other direction too: a scheduled job
    may be pushed further out, and the earlier instant never comes back."""
    args = await _scheduled(memory_jobs, delay_seconds=60)

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=7200, operator_subject="ops@example.com"
    )

    assert outcome.applied
    row = _stored(memory_jobs, args)
    assert row.status == "scheduled"
    assert row.scheduled_at == _START + timedelta(seconds=7200)


async def test_a_scheduled_job_already_later_is_refused_without_a_write(
    memory_jobs: InMemoryBackend,
) -> None:
    """A deferral only ever moves a job later: asking for an earlier instant is
    refused and the response names where the job already sits, so the operator
    re-reads the truth instead of believing the job moved."""
    args = await _scheduled(memory_jobs, delay_seconds=3600)
    before = _stored(memory_jobs, args)

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=60, operator_subject="ops@example.com"
    )

    assert not outcome.applied
    assert outcome.refusal == "already_deferred_later"
    assert outcome.scheduled_at == before.scheduled_at
    assert _stored(memory_jobs, args) == before
    assert [e for e in memory_jobs._events if e.job_id == args.id] == []  # pyright: ignore[reportPrivateUsage]  # Why: "wrote nothing" is only observable on the store the twin keeps.


async def test_the_deferral_never_touches_the_actor_visible_counters(
    memory_jobs: InMemoryBackend,
) -> None:
    """``snooze_count`` is the actor's own business record and
    ``assignment_routed`` is the producer's placement: an operator deferral
    changes the schedule and nothing else."""
    args = await _pending(memory_jobs)
    original = _stored(memory_jobs, args)
    memory_jobs._jobs[args.id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: seed the counters this verb must leave alone.
        original, snooze_count=4, assignment_routed=False
    )

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=30, operator_subject="ops@example.com"
    )

    assert outcome.applied
    after = _stored(memory_jobs, args)
    assert after.snooze_count == 4
    assert after.assignment_routed is False


# ── Refusals ───────────────────────────────────────────────────────────


async def test_a_missing_job_is_not_found(memory_jobs: InMemoryBackend) -> None:
    outcome = await memory_jobs.snooze_job(
        new_job_id(), delay_seconds=60, operator_subject="ops@example.com"
    )
    assert outcome.refusal == "not_found"


async def test_a_finished_job_is_terminal(memory_jobs: InMemoryBackend) -> None:
    args = await _pending(memory_jobs)
    assert await memory_jobs.write_cancel_request(args.id, "offboard")

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=60, operator_subject="ops@example.com"
    )
    assert outcome.refusal == "terminal"


async def test_a_running_job_is_refused(memory_jobs: InMemoryBackend) -> None:
    """A live attempt defers through the actor's own ``Snooze``: re-scheduling
    the row underneath it would race that attempt's terminal write."""
    args = await _pending(memory_jobs)
    worker_id = memory_jobs._worker_id  # pyright: ignore[reportPrivateUsage]  # Why: the dispatch helper's own claim identity.
    claimed = await memory_jobs.dispatch_batch(
        worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [r.id for r in claimed] == [args.id]

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=60, operator_subject="ops@example.com"
    )
    assert outcome.refusal == "running"
    assert _stored(memory_jobs, args).status == "running"


async def test_a_deferral_past_the_deadline_is_refused(memory_jobs: InMemoryBackend) -> None:
    """A deferral that would land past ``schedule_to_close`` is refused up
    front: the next deadline sweep would fail the row, so reporting success
    would be a success the sweep undoes minutes later."""
    args = await _pending(memory_jobs, schedule_to_close=_START + timedelta(seconds=30))
    before = _stored(memory_jobs, args)

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=600, operator_subject="ops@example.com"
    )

    assert outcome.refusal == "deadline"
    assert _stored(memory_jobs, args) == before


async def test_a_cancel_in_flight_outranks_the_deferral(memory_jobs: InMemoryBackend) -> None:
    """A queued row carrying an in-flight cancel request is legal input (a
    hand-written operator UPDATE can leave one) and must not be deferred: the
    reschedule would launder the request nobody has read yet."""
    args = await _pending(memory_jobs)
    row = _stored(memory_jobs, args)
    memory_jobs._jobs[args.id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: seed the in-flight cancel state the verb must refuse.
        row, cancel_phase=1, cancel_requested_at=_START
    )

    outcome = await memory_jobs.snooze_job(
        args.id, delay_seconds=60, operator_subject="ops@example.com"
    )

    assert outcome.refusal == "cancelling"
    assert _stored(memory_jobs, args).scheduled_at == row.scheduled_at


# ── The lifecycle event ────────────────────────────────────────────────


async def test_the_deferral_appends_the_admin_snooze_state_change_event(
    memory_jobs: InMemoryBackend,
) -> None:
    """The row's own event log names the deferral: who asked, for how long, and
    until when. That event is what the lifecycle feed and the job page read,
    so its keys are the contract."""
    args = await _pending(memory_jobs)

    outcome = await memory_jobs.snooze_job(
        args.id,
        delay_seconds=900,
        operator_subject="ops@example.com",
        operator_reason="maintenance window",
    )

    events = [e for e in memory_jobs._events if e.job_id == args.id]  # pyright: ignore[reportPrivateUsage]  # Why: the appended ledger row is the observable under test.
    assert len(events) == 1
    event = events[0]
    assert event.kind == "state_change"
    scheduled_at = outcome.scheduled_at
    assert scheduled_at is not None
    assert event.detail == {
        "from_state": "pending",
        "to_state": "scheduled",
        "reason": ADMIN_SNOOZE_EVENT_REASON,
        "requested_delay_seconds": 900,
        "effective_delay_seconds": 900,
        "scheduled_at": scheduled_at.isoformat(),
        "operator_reason": "maintenance window",
        "principal_subject": "ops@example.com",
    }


async def test_a_reason_with_a_nul_is_recorded_in_its_visible_escape(
    memory_jobs: InMemoryBackend,
) -> None:
    """The reason reaches a jsonb detail document, and PostgreSQL rejects a NUL
    there: the twin stores the same visible escape the production statement
    writes, so a poisoned free-text field can neither abort the write nor
    change the two backends' event shape."""
    args = await _pending(memory_jobs)

    await memory_jobs.snooze_job(
        args.id,
        delay_seconds=60,
        operator_subject="ops@example.com",
        operator_reason="bad\x00reason",
    )

    event = next(e for e in memory_jobs._events if e.job_id == args.id)  # pyright: ignore[reportPrivateUsage]  # Why: as above.
    assert event.detail["operator_reason"] == "bad\\x00reason"


async def test_a_deferral_without_a_reason_records_an_explicit_null(
    memory_jobs: InMemoryBackend,
) -> None:
    """No reason is recorded as an explicit null rather than a missing key, so
    both backends hand out the same detail document for the same input."""
    args = await _pending(memory_jobs)

    await memory_jobs.snooze_job(args.id, delay_seconds=60, operator_subject="ops@example.com")

    event = next(e for e in memory_jobs._events if e.job_id == args.id)  # pyright: ignore[reportPrivateUsage]  # Why: as above.
    assert "operator_reason" in event.detail
    assert event.detail["operator_reason"] is None


# ── The connection-passing form ────────────────────────────────────────


async def test_the_connection_form_delegates_to_the_same_write(
    memory_jobs: InMemoryBackend,
) -> None:
    """The mirror has no transaction to enlist, so the caller-supplied
    connection is acknowledged and ignored: both forms reach one implementation
    and produce one answer."""
    args = await _pending(memory_jobs)

    outcome = await memory_jobs.snooze_job_with_conn(
        object(), args.id, delay_seconds=120, operator_subject="ops@example.com"
    )

    assert outcome.applied
    assert outcome.scheduled_at == _START + timedelta(seconds=120)
    assert _stored(memory_jobs, args).status == "scheduled"


# ── The delay window, enforced at the Python boundary ──────────────────


@pytest.mark.parametrize(
    "delay_seconds",
    [
        0,
        -1,
        int(MIN_DEFERRAL_INTERVAL.total_seconds()) - 2,
        ADMIN_SNOOZE_MAX_SECONDS + 1,
    ],
    ids=["zero", "negative", "below-floor", "above-ceiling"],
)
def test_a_delay_outside_the_window_raises(delay_seconds: int) -> None:
    with pytest.raises(ValueError, match="operator snooze delay"):
        validate_operator_snooze_delay(delay_seconds)


@pytest.mark.parametrize(
    "delay_seconds",
    [int(MIN_DEFERRAL_INTERVAL.total_seconds()), ADMIN_SNOOZE_MAX_SECONDS],
    ids=["floor", "ceiling"],
)
def test_both_window_boundaries_are_accepted(delay_seconds: int) -> None:
    validate_operator_snooze_delay(delay_seconds)


async def test_an_out_of_window_delay_raises_before_any_state_is_read(
    memory_jobs: InMemoryBackend,
) -> None:
    """A direct backend caller gets the same loud refusal the HTTP boundary
    gives, whatever the job's state: no silent clamp, no no-op."""
    args = await _pending(memory_jobs)
    before = _stored(memory_jobs, args)

    with pytest.raises(ValueError):
        await memory_jobs.snooze_job(args.id, delay_seconds=0, operator_subject="ops@example.com")

    assert _stored(memory_jobs, args) == before


@pytest.mark.parametrize(
    "delay_seconds",
    [
        pytest.param(True, id="boolean"),
        pytest.param(1.5, id="fractional"),
        pytest.param("60", id="text"),
    ],
)
async def test_a_non_integer_delay_is_rejected_before_any_state_is_read(
    memory_jobs: InMemoryBackend, delay_seconds: object
) -> None:
    """The direct backend boundary accepts integer seconds only.

    A boolean must not become one second, a float must not defer for a
    fractional duration PostgreSQL cannot bind to its integer parameter, and
    text must fail with the same domain error as every other invalid delay.
    """
    args = await _pending(memory_jobs)
    before = _stored(memory_jobs, args)

    with pytest.raises(ValueError, match="operator snooze delay must be an int"):
        await memory_jobs.snooze_job(
            args.id,
            delay_seconds=delay_seconds,  # pyright: ignore[reportArgumentType]  # Why: the runtime boundary must reject values the static signature excludes.
            operator_subject="ops@example.com",
        )

    assert _stored(memory_jobs, args) == before


# ── The result carrier ─────────────────────────────────────────────────


def test_applied_is_derived_from_the_refusal() -> None:
    """One source of truth: a result cannot claim both an applied write and a
    refusal, and the refusal set is the closed set the protocol documents."""
    assert OperatorSnoozeResult().applied
    assert not OperatorSnoozeResult(refusal="deadline").applied
    assert "already_deferred_later" in OPERATOR_SNOOZE_REFUSAL_VALUES
    assert len(OPERATOR_SNOOZE_REFUSAL_VALUES) == 9
