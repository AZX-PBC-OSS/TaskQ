"""InMemoryBackend must not alias stored state at any seam.

PostgresBackend materialises a fresh ``JobRow`` from the SQL record on every
read, so no caller-held object can ever reach stored state. InMemoryBackend
must honour the same contract - otherwise a test that mutates a row it
obtained (or a dict it handed in) silently corrupts the backend, and code
that is correct against PG fails only under the real engine. ``JobRow`` is
frozen, but its ``payload`` / ``progress_state`` / ``result`` / ``metadata``
fields are plain dicts shared by reference.

``get`` already isolates (``_read_copy``). These tests pin the same
isolation guarantee at every other read seam and at every write seam that
accepts a caller-owned dict: mutating the object a caller holds must never
change what a later ``get`` (or ``get_archived``) returns.
"""

from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime, timedelta

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import (
    EVENT_KIND_DECISION,
    BatchFilter,
    BatchFound,
    BatchRow,
    EnqueueArgs,
    ErrorInfo,
    IdentityKey,
    JobFilter,
    JobId,
    ScheduleCreateArgs,
    ScheduleUpdateArgs,
)
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.dlq import DeadLetterEntry, DeadLetterFilter
from taskq.exceptions import BatchMaxPendingExceededError
from taskq.testing._runner import archive_terminal_jobs
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _make_backend() -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(_START))
    # Register the fixture actor: dispatch_batch's candidates come FROM
    # the actor_config registry (mirrors PG's per_actor_capacity CTE).
    backend.register_actor_config(actor="test_actor")
    return backend


def _args(
    *,
    payload: dict[str, object] | None = None,
    metadata: dict[str, object] | None = None,
    actor: str = "test_actor",
    queue: str = "default",
    identity_key: str | None = None,
    unique_for: timedelta | None = None,
) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload=payload if payload is not None else {"key": "value"},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        identity_key=IdentityKey(identity_key) if identity_key is not None else None,
        unique_for=unique_for,
        metadata=metadata if metadata is not None else {},
    )


async def _stored_payload(backend: InMemoryBackend, job_id: JobId) -> dict[str, object]:
    """Read the stored payload back through ``get`` - the one seam already
    guaranteed to isolate, so it reflects storage rather than the alias."""
    fresh = await backend.get(job_id)
    assert fresh is not None
    return fresh.payload


async def test_enqueue_returned_row_does_not_alias_storage() -> None:
    backend = _make_backend()

    returned = await backend.enqueue(_args())
    returned.payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, returned.id)


async def test_enqueue_does_not_store_caller_payload_by_reference() -> None:
    backend = _make_backend()
    payload: dict[str, object] = {"key": "value"}

    row = await backend.enqueue(_args(payload=payload))
    payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, row.id)


async def test_enqueue_does_not_store_caller_metadata_by_reference() -> None:
    backend = _make_backend()
    metadata: dict[str, object] = {"origin": "test"}

    row = await backend.enqueue(_args(metadata=metadata))
    metadata["injected"] = True

    fresh = await backend.get(row.id)
    assert fresh is not None
    assert "injected" not in fresh.metadata


async def test_unique_for_dedup_returned_row_does_not_alias_storage() -> None:
    backend = _make_backend()
    first = await backend.enqueue(
        _args(identity_key="same-identity", unique_for=timedelta(minutes=5))
    )

    deduped = await backend.enqueue(
        _args(identity_key="same-identity", unique_for=timedelta(minutes=5))
    )
    assert deduped.id == first.id  # dedup hit, not a second row
    deduped.payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, first.id)


async def test_queue_summary_result_is_immutable_and_isolated() -> None:
    backend = _make_backend()
    await backend.enqueue(_args(queue="alpha"))

    summary = await backend.queue_summary()
    assert isinstance(summary.queues, tuple)
    assert summary.queues[0].queue == "alpha"
    assert summary.queues[0].pending == 1

    with pytest.raises(FrozenInstanceError):
        summary.pending_jobs = 99  # type: ignore[misc]  # Why: deliberately mutating a frozen dataclass to test immutability.
    with pytest.raises(FrozenInstanceError):
        summary.queues[0].pending = 99  # type: ignore[misc]  # Why: deliberately mutating a frozen dataclass to test immutability.
    again = await backend.queue_summary()
    assert again is not summary
    assert again.queues[0].pending == 1


async def test_has_active_descendants_reads_stored_lineage_not_read_copies() -> None:
    """The descendant read answers from storage: mutating the metadata of a
    row a caller already read cannot make the tree look at rest."""
    backend = _make_backend()
    root_job_id = new_job_id()
    row = await backend.enqueue(_args(metadata={ROOT_JOB_ID_METADATA_KEY: str(root_job_id)}))
    assert await backend.has_active_descendants(root_job_id) is True

    row.metadata.pop(ROOT_JOB_ID_METADATA_KEY)

    assert await backend.has_active_descendants(root_job_id) is True


async def test_batch_cap_refusal_admitted_rows_do_not_alias_storage() -> None:
    """Rows carried by a partial-admission error are read copies too."""
    backend = _make_backend()
    await backend.enqueue(replace(_args(actor="capped_actor"), max_pending=1))
    admitted = _args()

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch([admitted, replace(_args(actor="capped_actor"), max_pending=1)])

    (returned,) = exc_info.value.admitted_rows
    assert returned.id == admitted.id
    returned.payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, admitted.id)


async def test_list_jobs_rows_do_not_alias_storage() -> None:
    backend = _make_backend()
    row = await backend.enqueue(_args())

    listed = await backend.list_jobs(JobFilter())
    assert len(listed) == 1
    listed[0].payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, row.id)


async def test_dispatch_batch_rows_do_not_alias_storage() -> None:
    backend = _make_backend()
    row = await backend.enqueue(_args())

    claimed = await backend.dispatch_batch(new_uuid(), ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    claimed[0].payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, row.id)


async def test_dispatch_budgeted_rows_do_not_alias_storage() -> None:
    from taskq.queue_capacity import (
        BudgetedDispatchState,
        QueueCapacityBudgets,
        QueueCapacityPolicy,
    )

    backend = _make_backend()
    row = await backend.enqueue(_args())

    policy = QueueCapacityPolicy.from_values(
        queues=["default"],
        max_concurrency=4,
        reserved={"default": 2},
        weights={},
    )
    assert policy is not None
    budgets = QueueCapacityBudgets.from_occupancy(policy, {})
    state = BudgetedDispatchState()

    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=4,
        budgets=budgets,
        state=state,
        candidate_queues=None,
        lock_lease=timedelta(seconds=60),
    )
    assert len(claimed) == 1
    claimed[0].payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, row.id)


async def test_claim_routing_queue_projection_stays_claim_scoped() -> None:
    """The claim-time routing queue is a projection on the returned row, never
    stored: ``get`` and ``list_jobs`` read the row back with the historical
    label and no routing projection.

    A stored projection would make a pending re-pended row read back as
    routed before any claim, and would carry one claim's routing into every
    later reader.
    """
    label_queue = "retired_queue"
    target_queue = "assigned_queue"
    backend = _make_backend()
    backend.register_actor_config(actor="test_actor", queue=label_queue)
    row = await backend.enqueue(_args(queue=label_queue))
    worker_id = new_uuid()

    claimed = await backend.dispatch_batch(worker_id, [label_queue], 10, timedelta(seconds=60))
    assert [claimed_row.id for claimed_row in claimed] == [row.id]

    # The actor moves, and its running row is handed back through the
    # production re-pend seam: it keeps the label and routes by the target.
    backend.register_actor_config(actor="test_actor", queue=target_queue)
    outcome = await backend.mark_retry_after(
        row.id,
        worker_id,
        timedelta(0),
        attempt=claimed[0].attempt,
        claim_epoch=claimed[0].claim_epoch,
    )
    assert outcome == "scheduled"

    reclaimed = await backend.dispatch_batch(new_uuid(), [target_queue], 10, timedelta(seconds=60))
    assert [reclaimed_row.id for reclaimed_row in reclaimed] == [row.id]
    assert reclaimed[0].queue == label_queue
    assert reclaimed[0].claimed_routing_queue == target_queue

    fresh = await backend.get(row.id)
    assert fresh is not None
    assert fresh.queue == label_queue
    assert fresh.claimed_routing_queue is None, (
        "get() is not a claim-scoped read: it must not return the routing "
        "projection a claim stamped on its own copy"
    )

    listed = await backend.list_jobs(JobFilter(actor="test_actor"))
    assert [listed_row.id for listed_row in listed] == [row.id]
    assert listed[0].queue == label_queue
    assert listed[0].claimed_routing_queue is None


async def test_mark_succeeded_result_and_returned_row_do_not_alias_storage() -> None:
    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1

    result: dict[str, object] = {"value": 1}
    returned = await backend.mark_succeeded(row.id, worker_id, result, attempt=1, claim_epoch=1)
    result["injected_caller"] = True
    assert returned is not None and returned.result is not None
    returned.result["injected_returned"] = True

    fresh = await backend.get(row.id)
    assert fresh is not None
    assert fresh.result == {"value": 1}


async def test_mark_cancelled_returned_row_does_not_alias_storage() -> None:
    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1

    returned = await backend.mark_cancelled(row.id, worker_id, attempt=1, claim_epoch=1)
    assert returned is not None
    returned.payload["injected"] = True

    fresh = await backend.get(row.id)
    assert fresh is not None
    assert "injected" not in fresh.payload


async def test_list_result_from_result_bytes_does_not_alias_storage() -> None:
    """``mark_succeeded(result_bytes=...)`` accepts any single JSON value,
    so a stored result can be a mutable list, not only a dict. The read
    isolation contract holds for that shape too: mutating the list a
    caller got from ``get`` must never reach storage (the archive seam
    shares the same copy helper, so one site pins the mechanism)."""
    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_succeeded(
        row.id, worker_id, result_bytes=b"[1, 2]", attempt=1, claim_epoch=1
    )

    first = await backend.get(row.id)
    assert first is not None
    assert first.result == [1, 2]
    first.result.append(3)  # type: ignore[union-attr]  # Why: the runtime value is the list the test just stored; the field's dict-typed annotation predates the result_bytes shape.

    reread = await backend.get(row.id)
    assert reread is not None
    assert reread.result == [1, 2], (
        "a caller-held list result reached storage - the read copy must "
        "sever mutable results of every JSON shape, not only dicts"
    )


async def test_get_archived_row_does_not_alias_storage() -> None:
    clock = FakeClock(_START)
    backend = InMemoryBackend(clock=clock)
    # Register the fixture actor (dispatch candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_succeeded(row.id, worker_id, {"value": 1}, attempt=1, claim_epoch=1)

    clock.advance(timedelta(days=1))
    archive_terminal_jobs(
        backend, retention=timedelta(hours=1), archive_retention=timedelta(days=7)
    )

    archived = await backend.get_archived(row.id)
    assert archived is not None
    archived.row.payload["injected"] = True

    reread = await backend.get_archived(row.id)
    assert reread is not None
    assert "injected" not in reread.row.payload


async def test_get_events_rows_do_not_alias_storage() -> None:
    """The event seams hold the same contract: ``EventRow.detail`` is a
    plain dict on a frozen shell, and PG materialises a fresh row per
    read, so mutating an event read back must never corrupt ``_events``."""
    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_succeeded(row.id, worker_id, {"value": 1}, attempt=1, claim_epoch=1)

    events = await backend.get_events(row.id)
    assert events, "expected at least one state-change event"
    events[0].detail["injected"] = True

    reread = await backend.get_events(row.id)
    assert all("injected" not in e.detail for e in reread)


async def test_append_decision_event_does_not_alias_storage() -> None:
    """The decision write seam isolates in both directions: the caller's
    envelope mapping is JSONB-materialized on write, and the event row read
    back owns its detail tree."""
    backend = _make_backend()
    row = await backend.enqueue(_args())
    inner: dict[str, object] = {"value": 1}
    data: dict[str, object] = {"nested": inner}
    envelope: dict[str, object] = {
        "version": 1,
        "origin": "actor",
        "name": "choose_route",
        "outcome": "primary",
        "data": data,
    }

    event_id = await backend.append_decision_event(row.id, envelope)
    assert isinstance(event_id, int)

    envelope["name"] = "mutated"
    inner["value"] = 999

    events = await backend.get_events(row.id)
    decision = next(e for e in events if e.kind == EVENT_KIND_DECISION)
    assert decision.detail["name"] == "choose_route"
    assert decision.detail["data"] == {"nested": {"value": 1}}

    decision.detail["injected"] = True
    reread = await backend.get_events(row.id)
    decision_reread = next(e for e in reread if e.kind == EVENT_KIND_DECISION)
    assert "injected" not in decision_reread.detail


async def test_read_job_lineage_reads_return_detached_snapshots() -> None:
    """The raw lineage helpers hand out snapshot rows, not live views: a later
    job transition or new child cannot change a result already returned."""
    backend = _make_backend()
    root = await backend.enqueue(_args())
    child = await backend.enqueue(replace(_args(), parent_id=root.id))

    ancestors = await backend.read_job_lineage_ancestors(child.id, max_edges=8)
    children = await backend.read_job_lineage_children(root.id, after=None, limit=10)
    descendants = await backend.read_job_lineage_descendants(root.id, max_depth=4, node_budget=10)
    assert [row.job_id for row in ancestors] == [child.id, root.id]
    assert [row.job_id for row in children] == [child.id]
    assert [row.job_id for row in descendants.descendants] == [child.id]

    await backend.enqueue(replace(_args(), parent_id=root.id))
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    claimed_child = next(row for row in claimed if row.id == child.id)
    await backend.mark_succeeded(
        child.id,
        worker_id,
        {"ok": True},
        attempt=claimed_child.attempt,
        claim_epoch=claimed_child.claim_epoch,
    )

    assert len(await backend.read_job_lineage_children(root.id, after=None, limit=10)) == 2
    assert ancestors[0].status == "pending"
    assert children[0].status == "pending"
    assert descendants.descendants[0].status == "pending"


async def test_read_job_decisions_rows_do_not_alias_storage() -> None:
    """The raw decision page returns copied event rows; mutating a nested
    detail tree cannot reach the stored event log."""
    backend = _make_backend()
    row = await backend.enqueue(_args())
    envelope: dict[str, object] = {
        "version": 1,
        "origin": "actor",
        "name": "choose_route",
        "outcome": "primary",
        "data": {"nested": {"value": 1}},
    }
    await backend.append_decision_event(row.id, envelope)

    page = await backend.read_job_decisions(row.id, after=None, limit=10)
    assert len(page.events) == 1
    detail = page.events[0].detail
    data = detail["data"]
    assert isinstance(data, dict)
    nested = data["nested"]
    assert isinstance(nested, dict)
    nested["value"] = 999
    detail["injected"] = True

    reread = await backend.read_job_decisions(row.id, after=None, limit=10)
    reread_detail = reread.events[0].detail
    assert "injected" not in reread_detail
    assert reread_detail["data"] == {"nested": {"value": 1}}


async def test_poll_reclaim_events_rows_do_not_alias_storage() -> None:
    """The reclaim-poll seam holds the same contract as ``get_events``:
    the crash-reclaim watcher (``TaskQ.watch_reclaims``) consumes these
    rows, and a returned event aliasing ``_events`` would let watcher-side
    mutation corrupt the stored event log - PG materialises a fresh row
    per poll."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(clock=clock)
    # Register the fixture actor (dispatch candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1

    # Let the lock expire and reclaim it - the sweep appends the
    # lock_expired state-change event the poll seam returns.
    clock.advance(timedelta(seconds=120))
    reclaimed = await backend.reclaim_expired_locks(timedelta(minutes=5), timedelta(minutes=5))
    assert reclaimed == 1

    events = await backend.poll_reclaim_events(0)
    assert events, "expected the lock_expired reclaim event"
    events[0].detail["injected"] = True

    reread = await backend.poll_reclaim_events(0)
    assert all("injected" not in e.detail for e in reread)


async def test_poll_job_events_rows_do_not_alias_storage() -> None:
    """The general lifecycle page holds the same contract as the reclaim
    poll: every ``EventRow`` it hands out owns its ``detail`` tree, so
    top-level or nested consumer mutation cannot corrupt the stored log."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(clock=clock)
    backend.register_actor_config(actor="test_actor")
    await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1

    clock.advance(timedelta(seconds=120))
    reclaimed = await backend.reclaim_expired_locks(timedelta(minutes=5), timedelta(minutes=5))
    assert reclaimed == 1

    stored_event = backend._events[0]  # pyright: ignore[reportPrivateUsage]  # Why: seed a nested JSON value at the storage boundary.
    stored_event.detail["nested"] = {"injected": False}

    page = await backend.poll_job_events(0)
    assert page.events, "expected the lifecycle event the reclaim wrote"
    page.events[0].detail["injected"] = True
    nested = page.events[0].detail["nested"]
    assert isinstance(nested, dict)
    nested["injected"] = True

    reread = await backend.poll_job_events(0)
    assert all("injected" not in event.detail for event in reread.events)
    assert all(event.detail["nested"] == {"injected": False} for event in reread.events)


async def test_get_attempts_rows_do_not_alias_storage() -> None:
    """``AttemptRow.metadata`` is a plain dict on a frozen shell; the
    attempts seam must isolate it like every other read."""
    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_succeeded(row.id, worker_id, {"value": 1}, attempt=1, claim_epoch=1)

    attempts = await backend.get_attempts(row.id)
    assert attempts, "expected the success attempt to be recorded"
    attempts[0].metadata["injected"] = True

    reread = await backend.get_attempts(row.id)
    assert all("injected" not in a.metadata for a in reread)


async def test_write_attempt_does_not_store_caller_row_by_reference() -> None:
    """The write side of the same contract: a caller-held AttemptRow
    stored by reference would let later caller mutation reach storage
    (PG serialises the row at INSERT time)."""
    from taskq.backend._protocol import AttemptRow

    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1

    attempt = AttemptRow(
        job_id=row.id,
        attempt=1,
        started_at=_START,
        finished_at=_START,
        outcome="succeeded",
        error_class=None,
        error_message=None,
        error_traceback=None,
        duration_ms=1,
        worker_id=worker_id,
        metadata={"origin": "test"},
    )
    await backend.write_attempt(attempt)
    attempt.metadata["injected"] = True

    reread = await backend.get_attempts(row.id)
    assert all("injected" not in a.metadata for a in reread)


async def test_mark_failed_or_retry_returned_row_does_not_alias_storage() -> None:
    """``mark_failed_or_retry`` returns a JobRow - the stored row, not a
    copy, would alias storage exactly like the read seams."""
    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1

    returned = await backend.mark_failed_or_retry(
        row.id,
        worker_id,
        ErrorInfo(error_class="TestError", error_message="boom", error_traceback=None),
        None,
        attempt=1,
        claim_epoch=1,
    )
    returned.payload["injected"] = True

    fresh = await backend.get(row.id)
    assert fresh is not None
    assert "injected" not in fresh.payload


@pytest.mark.parametrize("with_conn", [False, True], ids=["autonomous", "caller-connection"])
async def test_operator_snooze_result_and_event_are_isolated(with_conn: bool) -> None:
    """Both new snooze seams return frozen results and isolated event rows."""
    backend = _make_backend()
    row = await backend.enqueue(_args())

    if with_conn:
        outcome = await backend.snooze_job_with_conn(
            object(), row.id, delay_seconds=60, operator_subject="ops@example.com"
        )
    else:
        outcome = await backend.snooze_job(
            row.id, delay_seconds=60, operator_subject="ops@example.com"
        )

    assert outcome.applied
    with pytest.raises(FrozenInstanceError):
        outcome.refusal = "terminal"  # type: ignore[misc]  # Why: prove the result carrier is frozen.
    with pytest.raises(FrozenInstanceError):
        outcome.scheduled_at = None  # type: ignore[misc]  # Why: prove the result carrier is frozen.

    events = await backend.get_events(row.id)
    assert len(events) == 1
    events[0].detail["injected"] = True

    reread = await backend.get_events(row.id)
    assert len(reread) == 1
    assert "injected" not in reread[0].detail


def _schedule_args(metadata: dict[str, object]) -> ScheduleCreateArgs:
    return ScheduleCreateArgs(
        actor="sched_actor",
        cron_expr="*/5 * * * *",
        timezone="UTC",
        next_fire_at=_START,
        metadata=metadata,
    )


async def test_create_schedule_does_not_alias_storage() -> None:
    """Both directions of the create seam: the caller's metadata dict must
    not be stored by reference, and the returned record must not be the
    stored object (PG serialises at INSERT and materialises per read)."""
    backend = _make_backend()
    caller_metadata: dict[str, object] = {"origin": "test"}

    returned = await backend.create_schedule(_schedule_args(caller_metadata))
    caller_metadata["injected"] = True
    returned.metadata["injected"] = True

    listed = await backend.list_schedules(actor="sched_actor")
    assert len(listed) == 1
    assert "injected" not in listed[0].metadata


async def test_converge_schedule_does_not_alias_storage() -> None:
    """Both insert and conflict-update paths of converge_schedule isolate stored metadata."""
    backend = _make_backend()
    insert_payload: dict[str, object] = {"tenant": "alpha"}
    insert_meta: dict[str, object] = {"static_payload": insert_payload, "keep": {"v": 1}}

    inserted = await backend.converge_schedule(_schedule_args(insert_meta))
    assert inserted.created is True
    insert_payload["tenant"] = "mutated"
    insert_meta["injected"] = True
    inserted.schedule.metadata["injected"] = True
    assert isinstance(inserted.schedule.metadata["static_payload"], dict)
    inserted.schedule.metadata["static_payload"]["tenant"] = "mutated_return"

    after_insert = await backend.list_schedules(actor="sched_actor")
    assert after_insert[0].metadata == {"static_payload": {"tenant": "alpha"}, "keep": {"v": 1}}

    update_payload: dict[str, object] = {"tenant": "beta"}
    update_meta: dict[str, object] = {"static_payload": update_payload}
    converged = await backend.converge_schedule(_schedule_args(update_meta))
    assert converged.created is False
    update_payload["tenant"] = "mutated_after_converge"
    converged.schedule.metadata["injected_converge"] = True
    assert isinstance(converged.schedule.metadata["static_payload"], dict)
    converged.schedule.metadata["static_payload"]["tenant"] = "mutated_converge_return"

    after_converge = await backend.list_schedules(actor="sched_actor")
    assert after_converge[0].metadata == {"static_payload": {"tenant": "beta"}, "keep": {"v": 1}}


async def test_list_schedules_rows_do_not_alias_storage() -> None:
    backend = _make_backend()
    await backend.create_schedule(_schedule_args({"origin": "test"}))

    listed = await backend.list_schedules()
    listed[0].metadata["injected"] = True

    reread = await backend.list_schedules()
    assert "injected" not in reread[0].metadata


async def test_get_schedule_by_name_does_not_alias_storage() -> None:
    """The by-key read hands out a detached record: mutating its metadata (and
    the nested dict inside it) must never reach stored state."""
    backend = _make_backend()
    await backend.create_schedule(_schedule_args({"nested": {"origin": "initial"}}))

    fetched = await backend.get_schedule_by_name("sched_actor")
    assert fetched is not None
    fetched.metadata["injected"] = True
    nested = fetched.metadata["nested"]
    assert isinstance(nested, dict)
    nested["origin"] = "mutated_return"

    reread = await backend.get_schedule_by_name("sched_actor")
    assert reread is not None
    assert reread.metadata == {"nested": {"origin": "initial"}}


async def test_update_schedule_does_not_alias_storage() -> None:
    """Both directions of the update seam: caller metadata copied in,
    stored record copied out."""
    backend = _make_backend()
    created = await backend.create_schedule(_schedule_args({"origin": "test"}))
    caller_metadata: dict[str, object] = {"update": True}

    returned = await backend.update_schedule(
        created.id, ScheduleUpdateArgs(metadata=caller_metadata)
    )
    caller_metadata["injected"] = True
    returned.metadata["injected"] = True

    reread = await backend.list_schedules(actor="sched_actor")
    assert "injected" not in reread[0].metadata


async def test_get_batch_row_does_not_alias_storage() -> None:
    backend = _make_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=2,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor=None,
    )

    fetched = await backend.get_batch(batch_id)
    assert fetched is not None
    fetched.metadata["injected"] = True

    reread = await backend.get_batch(batch_id)
    assert reread is not None
    assert "injected" not in reread.metadata


async def test_lookup_batch_found_row_does_not_alias_storage() -> None:
    backend = _make_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=2,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor=None,
    )

    found = await backend.lookup_batch(batch_id)
    assert isinstance(found, BatchFound)
    found.row.metadata["injected"] = True

    reread = await backend.lookup_batch(batch_id)
    assert isinstance(reread, BatchFound)
    assert "injected" not in reread.row.metadata


async def test_list_batches_rows_do_not_alias_storage() -> None:
    backend = _make_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=2,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor=None,
    )

    listed = await backend.list_batches(BatchFilter())
    assert listed
    listed[0][0].metadata["injected"] = True

    reread = await backend.list_batches(BatchFilter())
    assert "injected" not in reread[0][0].metadata


async def test_batch_row_nested_metadata_does_not_alias_storage() -> None:
    """Mutating a nested container inside ``BatchRow.metadata`` returned by
    ``get_batch``/``list_batches`` must never leak into stored batches.

    No production writer populates nested batch metadata (``create_batch``
    stores ``{}`` on the twin and the PG batch SQL never writes the
    column), so the twin's batch store is seeded directly - the same
    fixture technique the parity suite uses - to pin the copy contract the
    column's shape needs the day a writer appears."""
    backend = _make_backend()
    batch_id = new_uuid()
    backend._batches[batch_id] = BatchRow(  # pyright: ignore[reportPrivateUsage]  # Why: no production writer seeds nested batch metadata; the store is the only seam that can.
        id=batch_id,
        queue="default",
        status="active",
        expected_size=2,
        consecutive_failures=0,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor=None,
        created_at=_START,
        completed_at=None,
        metadata={"nested": {"origin": "initial"}},
    )

    fetched = await backend.get_batch(batch_id)
    assert fetched is not None
    assert isinstance(fetched.metadata["nested"], dict)
    fetched.metadata["nested"]["origin"] = "mutated"
    listed = await backend.list_batches(BatchFilter())
    assert listed
    assert isinstance(listed[0][0].metadata["nested"], dict)
    listed[0][0].metadata["nested"]["origin"] = "mutated"

    reread = await backend.get_batch(batch_id)
    assert reread is not None
    assert reread.metadata == {"nested": {"origin": "initial"}}


async def _failed_job_dead_letter(backend: InMemoryBackend) -> DeadLetterEntry:
    """Drive a real terminal failure so the capture seam creates the entry."""
    job = await backend.enqueue(_args())
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_failed_or_retry(
        job.id,
        worker_id,
        ErrorInfo(error_class="TestError", error_message="boom", error_traceback=None),
        None,
        attempt=1,
        claim_epoch=1,
    )
    page = await backend.list_dead_letters(DeadLetterFilter(), limit=10)
    assert len(page.entries) == 1
    return page.entries[0]


async def test_get_dead_letter_row_does_not_alias_storage() -> None:
    """``get_dead_letter`` returns a frozen episode; no caller mutation may
    reach the stored entry a later read sees."""
    backend = _make_backend()
    entry = await _failed_job_dead_letter(backend)
    dead_letter_id = entry.dead_letter_id

    fetched = await backend.get_dead_letter(dead_letter_id)
    assert fetched is not None
    with pytest.raises(FrozenInstanceError):
        fetched.state = "discarded"  # type: ignore[misc]  # Why: the mutation attempt is the assertion.

    reread = await backend.get_dead_letter(dead_letter_id)
    assert reread is not None
    assert reread.state == "open"


async def test_list_dead_letters_rows_do_not_alias_storage() -> None:
    """The page's entry list is freshly built per call: clearing it cannot
    empty the backend's queue."""
    backend = _make_backend()
    entry = await _failed_job_dead_letter(backend)
    assert entry.state == "open"

    page = await backend.list_dead_letters(DeadLetterFilter(), limit=10)
    page.entries.clear()

    reread = await backend.list_dead_letters(DeadLetterFilter(), limit=10)
    assert len(reread.entries) == 1


async def test_dead_letter_summary_result_is_immutable_and_isolated() -> None:
    """``dead_letter_summary`` hands out a frozen, scalar-only snapshot that is
    freshly built per read: no caller can reach or mutate stored episodes."""
    backend = _make_backend()
    await _failed_job_dead_letter(backend)

    summary = await backend.dead_letter_summary()
    assert (summary.open_count, summary.truncated) == (1, False)

    with pytest.raises(FrozenInstanceError):
        summary.open_count = 99  # type: ignore[misc]  # Why: deliberately mutating a frozen dataclass to test immutability.
    again = await backend.dead_letter_summary()
    assert again is not summary
    assert again.open_count == 1

    page = await backend.list_dead_letters(DeadLetterFilter())
    await backend.discard_dead_letters(
        [entry.dead_letter_id for entry in page.entries], reason="done"
    )
    assert (await backend.dead_letter_summary()).open_count == 0
    assert summary.open_count == 1


async def test_job_row_nested_json_fields_do_not_alias_storage() -> None:
    """PostgreSQL materialises a fresh JSON tree per read, so mutating a
    nested container inside ``payload``, ``metadata``, ``progress_state``, or
    ``result`` on a returned ``JobRow`` must never corrupt stored state."""
    backend = _make_backend()
    row = await backend.enqueue(
        _args(
            payload={"nested": {"value": 1}},
            metadata={"nested": {"tag": "initial"}},
        )
    )
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_succeeded(
        row.id,
        worker_id,
        {"nested": {"items": [1, 2]}},
        progress_seq=1,
        progress_state={"nested": {"step": 1}},
        attempt=1,
        claim_epoch=1,
    )

    first = await backend.get(row.id)
    assert first is not None
    assert isinstance(first.payload["nested"], dict)
    assert isinstance(first.metadata["nested"], dict)
    assert isinstance(first.progress_state["nested"], dict)
    assert first.result is not None and isinstance(first.result["nested"], dict)

    first.payload["nested"]["value"] = 999
    first.metadata["nested"]["tag"] = "mutated"
    first.progress_state["nested"]["step"] = 999
    first.result["nested"]["items"].append(999)

    reread = await backend.get(row.id)
    assert reread is not None
    assert reread.payload == {"nested": {"value": 1}}
    assert reread.metadata == {"nested": {"tag": "initial"}}
    assert reread.progress_state == {"nested": {"step": 1}}
    assert reread.result == {"nested": {"items": [1, 2]}}


async def test_attempt_row_nested_metadata_does_not_alias_storage() -> None:
    """Mutating a nested container inside ``AttemptRow.metadata`` returned by
    ``get_attempts`` must never leak into stored attempts."""
    from taskq.backend._protocol import AttemptRow

    backend = _make_backend()
    row = await backend.enqueue(_args())
    worker_id = new_uuid()
    await backend.write_attempt(
        AttemptRow(
            job_id=row.id,
            attempt=1,
            started_at=_START,
            finished_at=_START,
            outcome="succeeded",
            error_class=None,
            error_message=None,
            error_traceback=None,
            duration_ms=1,
            worker_id=worker_id,
            metadata={"nested": {"origin": "initial"}},
        )
    )

    attempts = await backend.get_attempts(row.id)
    assert len(attempts) == 1
    assert isinstance(attempts[0].metadata["nested"], dict)
    attempts[0].metadata["nested"]["origin"] = "mutated"

    reread = await backend.get_attempts(row.id)
    assert reread[0].metadata == {"nested": {"origin": "initial"}}


async def test_schedule_record_nested_metadata_does_not_alias_storage() -> None:
    """Mutating a nested container inside ``ScheduleRecord.metadata`` returned
    by ``list_schedules`` must never leak into stored schedules."""
    backend = _make_backend()
    await backend.create_schedule(_schedule_args({"nested": {"origin": "initial"}}))

    listed = await backend.list_schedules(actor="sched_actor")
    assert len(listed) == 1
    assert isinstance(listed[0].metadata["nested"], dict)
    listed[0].metadata["nested"]["origin"] = "mutated"

    reread = await backend.list_schedules(actor="sched_actor")
    assert reread[0].metadata == {"nested": {"origin": "initial"}}


async def test_register_actor_nested_metadata_does_not_alias_storage() -> None:
    """``register_actor`` stores full actor config and JSONB-materializes nested
    metadata so mutating the ``ActorRef`` afterwards never aliases stored
    backend state, while keeping stub registration separate."""
    from pydantic import BaseModel

    from taskq.actor import actor

    class SamplePayload(BaseModel):
        value: int = 1

    nested_meta: dict[str, object] = {"routing": {"tier": "gold"}, "labels": ["a"]}

    @actor(
        name="isolated_actor",
        queue="priority",
        max_concurrent=2,
        max_pending=5,
        metadata=nested_meta,
    )
    async def isolated_actor(payload: SamplePayload) -> None:
        return None

    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_actor(isolated_actor)

    # Mutate both top-level and nested containers on the ActorRef after registration.
    assert isinstance(isolated_actor.metadata["routing"], dict)
    assert isinstance(isolated_actor.metadata["labels"], list)
    isolated_actor.metadata["routing"]["tier"] = "mutated"
    isolated_actor.metadata["labels"].append("mutated")
    isolated_actor.metadata["injected"] = True

    stored = backend._actor_configs_meta["isolated_actor"]  # pyright: ignore[reportPrivateUsage]  # Why: actor_config metadata has no public read seam yet; inspecting the stored ActorConfig verifies JSONB-materialized isolation directly.
    assert stored.queue == "priority"
    assert stored.max_concurrent == 2
    assert stored.max_pending == 5
    assert stored.metadata == {"routing": {"tier": "gold"}, "labels": ["a"]}
    assert await backend.get_actor_queues() == {"isolated_actor": "priority"}
    assert await backend.get_actor_max_pending() == {"isolated_actor": 5}

    # Execution stubs remain separate: draining without register_stub still fails loudly.
    await backend.enqueue(_args(actor="isolated_actor", queue="priority"))
    with pytest.raises(RuntimeError, match="no stub"):
        await backend.run_until_drained()


def test_register_actor_metadata_matches_jsonb_materialization() -> None:
    """``register_actor`` materializes actor metadata through PostgreSQL's
    ``jsonb`` encoder so tuples normalize to lists and values PostgreSQL
    refuses (unencodable types, NUL bytes) fail at registration time."""
    from pydantic import BaseModel

    from taskq._json import NUL_JSONB_ERROR
    from taskq.actor import actor
    from taskq.exceptions import UnencodableValue

    class MetaPayload(BaseModel):
        value: int = 1

    @actor(
        name="tuple_meta_actor",
        metadata={"tags": ("alpha", "beta"), "nested": {"ports": (80, 443)}},
    )
    async def tuple_meta_actor(payload: MetaPayload) -> None:
        return None

    @actor(
        name="unencodable_meta_actor",
        metadata={"labels": {"not", "json"}},
    )
    async def unencodable_meta_actor(payload: MetaPayload) -> None:
        return None

    @actor(
        name="nul_meta_actor",
        metadata={"note": "bad\x00byte"},
    )
    async def nul_meta_actor(payload: MetaPayload) -> None:
        return None

    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_actor(tuple_meta_actor)

    stored = backend._actor_configs_meta["tuple_meta_actor"]  # pyright: ignore[reportPrivateUsage]  # Why: actor_config metadata has no public read seam yet; inspecting the stored ActorConfig verifies JSONB normalization directly.
    assert stored.metadata == {"tags": ["alpha", "beta"], "nested": {"ports": [80, 443]}}
    assert isinstance(stored.metadata["tags"], list)
    assert isinstance(stored.metadata["nested"], dict)
    assert isinstance(stored.metadata["nested"]["ports"], list)

    with pytest.raises(UnencodableValue):
        backend.register_actor(unencodable_meta_actor)
    assert "unencodable_meta_actor" not in backend._actor_configs_meta  # pyright: ignore[reportPrivateUsage]  # Why: verifies rejected registration leaves storage untouched.

    with pytest.raises(ValueError, match=r"NUL character \(U\+0000\)") as exc_info:
        backend.register_actor(nul_meta_actor)
    assert str(exc_info.value) == NUL_JSONB_ERROR
    assert "nul_meta_actor" not in backend._actor_configs_meta  # pyright: ignore[reportPrivateUsage]  # Why: verifies rejected registration leaves storage untouched.


async def test_register_actors_nested_metadata_does_not_alias_storage() -> None:
    """``register_actors`` accepts any iterable of ``ActorRef`` instances,
    registers every actor's routing/capacity config, and JSONB-materializes
    nested metadata for each."""
    from pydantic import BaseModel

    from taskq.actor import actor

    class BatchPayload(BaseModel):
        value: int = 1

    @actor(
        name="batch_actor_one",
        queue="alpha",
        max_concurrent=1,
        max_pending=3,
        metadata={"nested": {"slot": 1}},
    )
    async def actor_one(payload: BatchPayload) -> None:
        return None

    @actor(
        name="batch_actor_two",
        queue="beta",
        max_concurrent=4,
        max_pending=8,
        metadata={"nested": {"slot": 2}},
    )
    async def actor_two(payload: BatchPayload) -> None:
        return None

    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_actors(ref for ref in (actor_one, actor_two))

    assert isinstance(actor_one.metadata["nested"], dict)
    assert isinstance(actor_two.metadata["nested"], dict)
    actor_one.metadata["nested"]["slot"] = 99
    actor_two.metadata["nested"]["slot"] = 99

    assert await backend.get_actor_queues() == {
        "batch_actor_one": "alpha",
        "batch_actor_two": "beta",
    }
    assert await backend.get_actor_max_pending() == {
        "batch_actor_one": 3,
        "batch_actor_two": 8,
    }
    stored_one = backend._actor_configs_meta["batch_actor_one"]  # pyright: ignore[reportPrivateUsage]  # Why: actor_config metadata has no public read seam yet; inspecting the stored ActorConfig verifies concurrency cap and JSONB-materialized isolation directly.
    stored_two = backend._actor_configs_meta["batch_actor_two"]  # pyright: ignore[reportPrivateUsage]  # Why: actor_config metadata has no public read seam yet; inspecting the stored ActorConfig verifies concurrency cap and JSONB-materialized isolation directly.
    assert stored_one.max_concurrent == 1
    assert stored_one.metadata == {"nested": {"slot": 1}}
    assert stored_two.max_concurrent == 4
    assert stored_two.metadata == {"nested": {"slot": 2}}


async def test_get_actor_snapshots_are_immutable_and_do_not_alias_storage() -> None:
    """``get_actor_snapshots`` hands out immutable snapshots with tuple tags,
    fresh mappings, and no alias into the registered actor configuration."""
    from taskq.backend._protocol import ActorSnapshot

    backend = InMemoryBackend(clock=FakeClock(_START))
    caller_tags = ["tenant:acme", "ci"]
    backend.register_actor_config(
        actor="snapshot_actor",
        queue="priority",
        max_pending=5,
        default_priority=7,
        actor_tags=caller_tags,
    )

    first = await backend.get_actor_snapshots()
    snapshot = first["snapshot_actor"]
    assert isinstance(snapshot, ActorSnapshot)
    assert snapshot == ActorSnapshot(
        queue="priority",
        max_pending=5,
        default_priority=7,
        actor_tags=("tenant:acme", "ci"),
    )
    assert isinstance(snapshot.actor_tags, tuple)

    caller_tags.append("mutated")
    first.clear()

    fresh = await backend.get_actor_snapshots()
    assert fresh == {
        "snapshot_actor": ActorSnapshot(
            queue="priority",
            max_pending=5,
            default_priority=7,
            actor_tags=("tenant:acme", "ci"),
        )
    }
    with pytest.raises(FrozenInstanceError):
        fresh["snapshot_actor"].queue = "changed"  # type: ignore[misc]  # Why: frozen dataclass writes must raise at runtime.


async def test_register_stub_actor_ref_jsonb_materializes_nested_metadata() -> None:
    """Stub-only registration via an ``ActorRef`` seeds actor config through the
    same JSONB metadata materialization as ``register_actor``, preventing
    post-registration mutation aliasing and rejecting unencodable metadata
    without leaving partial stub state."""
    from pydantic import BaseModel

    from taskq.actor import actor
    from taskq.exceptions import UnencodableValue

    class StubMetaPayload(BaseModel):
        value: int = 1

    @actor(
        name="stub_isolated_actor",
        queue="priority",
        max_concurrent=2,
        max_pending=4,
        metadata={"tags": ("alpha",), "nested": {"tier": "gold"}},
    )
    async def stub_isolated_actor(payload: StubMetaPayload) -> None:
        return None

    @actor(
        name="stub_unencodable_actor",
        metadata={"bad": {"not", "json"}},
    )
    async def stub_unencodable_actor(payload: StubMetaPayload) -> None:
        return None

    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_stub(stub_isolated_actor, lambda payload, ctx: None)

    assert isinstance(stub_isolated_actor.metadata["nested"], dict)
    stub_isolated_actor.metadata["nested"]["tier"] = "mutated"
    stub_isolated_actor.metadata["injected"] = True

    stored = backend._actor_configs_meta["stub_isolated_actor"]  # pyright: ignore[reportPrivateUsage]  # Why: actor_config metadata has no public read seam yet; inspecting the stored ActorConfig verifies JSONB-materialized isolation directly.
    assert stored.queue == "priority"
    assert stored.max_concurrent == 2
    assert stored.max_pending == 4
    assert stored.metadata == {"tags": ["alpha"], "nested": {"tier": "gold"}}
    assert isinstance(stored.metadata["tags"], list)

    with pytest.raises(UnencodableValue):
        backend.register_stub(stub_unencodable_actor, lambda payload, ctx: None)
    assert "stub_unencodable_actor" not in backend._actor_configs_meta  # pyright: ignore[reportPrivateUsage]  # Why: verifies rejected registration leaves actor-config storage untouched.
    assert "stub_unencodable_actor" not in backend._actor_stubs  # pyright: ignore[reportPrivateUsage]  # Why: verifies rejected registration leaves stub registry untouched.
    assert "stub_unencodable_actor" not in backend._actor_configs  # pyright: ignore[reportPrivateUsage]  # Why: verifies rejected registration leaves execution-policy storage untouched too.
