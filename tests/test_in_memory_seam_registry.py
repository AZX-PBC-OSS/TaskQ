"""InMemoryBackend seam registry: a NEW public method fails here until its
aliasing contract is classified.

The class this file guards: a seam of ``InMemoryBackend`` that hands out (or
stores) an object aliasing stored state. ``PostgresBackend`` materialises a
fresh row from the SQL record on every read and serialises caller dicts on
every write, so no caller-held object can ever reach stored state; the mirror
must honour the same contract or a test passes over code that would corrupt
on PG. Every seam of the current surface is either pinned by a behavioural
isolation test (named below), probed below, or registered with the reason no
stored state can escape. Those tests guard their seam. This file guards the
*surface*: it walks every public member of ``InMemoryBackend``, so a new
method - the next ``get_events``, the next batch-read seam - fails the
completeness check on arrival, before anyone has to remember the invariant.

The registry pairs behavioural pins for known sites with a walked surface
that catches the next one.

What to do when the completeness check fails on a method you added:

* If it returns a row type or accepts a caller-held mutable object, add a
  behavioural isolation test (the shape lives in
  ``tests/test_in_memory_read_isolation.py``) and register the pin here -
  or write the probe in this file alongside ``get`` and the batch variants.
* If no stored state can escape (scalar/derived return, no caller-held
  mutable argument), register it in ``_NO_STORED_STATE_ESCAPES`` with the
  reason. The annotation tripwire will check the return half of that claim.
* If it deliberately cannot answer at all (a seam whose store this backend
  does not keep, so it raises instead of answering), register it in
  ``_FAIL_CLEAR_NO_STORED_STATE`` with the message it raises.
* If it is test wiring whose sharing is the point, register it in
  ``_WIRING_SHARED_BY_DESIGN``. That sentence is the review.
"""

import inspect
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from importlib import import_module
from uuid import UUID

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs, JobId
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)

#: Return-annotation names that mean "hands out row objects". A method whose
#: annotation names one of these can never sit in _NO_STORED_STATE_ESCAPES.
_ROW_TYPE_NAMES = (
    "ActorSnapshot",
    "JobRow",
    "AttemptRow",
    "EventBatch",
    "EventRow",
    "ScheduleConvergenceResult",
    "ScheduleRecord",
    "BatchRow",
    "_ArchivedJobRow",
    "DeadLetterEntry",
    "DeadLetterPage",
    "DeadLetterSummary",
    "QueueSummary",
    "WorkerFleetSummary",
    "WorkerInfo",
)

#: Seams pinned by a named behavioural test: method name -> (test module,
#: test function). Most pins drive the method itself; the entries commented as
#: routing through a shared helper pin the *mechanism* the method delegates to,
#: at the sibling consumer that exercises it.
_PINNED_BY_TEST: dict[str, tuple[str, str]] = {
    "enqueue": (
        "tests.test_in_memory_read_isolation",
        "test_enqueue_returned_row_does_not_alias_storage",
    ),
    "list_jobs": (
        "tests.test_in_memory_read_isolation",
        "test_list_jobs_rows_do_not_alias_storage",
    ),
    "dispatch_batch": (
        "tests.test_in_memory_read_isolation",
        "test_dispatch_batch_rows_do_not_alias_storage",
    ),
    "dispatch_budgeted": (
        "tests.test_in_memory_read_isolation",
        "test_dispatch_budgeted_rows_do_not_alias_storage",
    ),
    "get_archived": (
        "tests.test_in_memory_read_isolation",
        "test_get_archived_row_does_not_alias_storage",
    ),
    "get_events": (
        "tests.test_in_memory_read_isolation",
        "test_get_events_rows_do_not_alias_storage",
    ),
    "append_decision_event": (
        "tests.test_in_memory_read_isolation",
        "test_append_decision_event_does_not_alias_storage",
    ),
    "read_job_decisions": (
        "tests.test_in_memory_read_isolation",
        "test_read_job_decisions_rows_do_not_alias_storage",
    ),
    "read_job_lineage_ancestors": (
        "tests.test_in_memory_read_isolation",
        "test_read_job_lineage_reads_return_detached_snapshots",
    ),
    "read_job_lineage_children": (
        "tests.test_in_memory_read_isolation",
        "test_read_job_lineage_reads_return_detached_snapshots",
    ),
    "read_job_lineage_descendants": (
        "tests.test_in_memory_read_isolation",
        "test_read_job_lineage_reads_return_detached_snapshots",
    ),
    "poll_reclaim_events": (
        "tests.test_in_memory_read_isolation",
        "test_poll_reclaim_events_rows_do_not_alias_storage",
    ),
    "poll_job_events": (
        "tests.test_in_memory_read_isolation",
        "test_poll_job_events_rows_do_not_alias_storage",
    ),
    "get_attempts": (
        "tests.test_in_memory_read_isolation",
        "test_get_attempts_rows_do_not_alias_storage",
    ),
    "write_attempt": (
        "tests.test_in_memory_read_isolation",
        "test_write_attempt_does_not_store_caller_row_by_reference",
    ),
    "mark_failed_or_retry": (
        "tests.test_in_memory_read_isolation",
        "test_mark_failed_or_retry_returned_row_does_not_alias_storage",
    ),
    "mark_cancelled": (
        "tests.test_in_memory_read_isolation",
        "test_mark_cancelled_returned_row_does_not_alias_storage",
    ),
    "create_schedule": (
        "tests.test_in_memory_read_isolation",
        "test_create_schedule_does_not_alias_storage",
    ),
    "converge_schedule": (
        "tests.test_in_memory_read_isolation",
        "test_converge_schedule_does_not_alias_storage",
    ),
    "list_schedules": (
        "tests.test_in_memory_read_isolation",
        "test_list_schedules_rows_do_not_alias_storage",
    ),
    "get_schedule_by_name": (
        "tests.test_in_memory_read_isolation",
        "test_get_schedule_by_name_does_not_alias_storage",
    ),
    "update_schedule": (
        "tests.test_in_memory_read_isolation",
        "test_update_schedule_does_not_alias_storage",
    ),
    "get_batch": (
        "tests.test_in_memory_read_isolation",
        "test_get_batch_row_does_not_alias_storage",
    ),
    "lookup_batch": (
        "tests.test_in_memory_read_isolation",
        "test_lookup_batch_found_row_does_not_alias_storage",
    ),
    "list_batches": (
        "tests.test_in_memory_read_isolation",
        "test_list_batches_rows_do_not_alias_storage",
    ),
    "get_dead_letter": (
        "tests.test_in_memory_read_isolation",
        "test_get_dead_letter_row_does_not_alias_storage",
    ),
    "list_dead_letters": (
        "tests.test_in_memory_read_isolation",
        "test_list_dead_letters_rows_do_not_alias_storage",
    ),
    "mark_succeeded": (
        "tests.test_in_memory_read_isolation",
        "test_mark_succeeded_result_and_returned_row_do_not_alias_storage",
    ),
    "queue_summary": (
        "tests.test_in_memory_read_isolation",
        "test_queue_summary_result_is_immutable_and_isolated",
    ),
    "dead_letter_summary": (
        "tests.test_in_memory_read_isolation",
        "test_dead_letter_summary_result_is_immutable_and_isolated",
    ),
    "mark_snoozed": (
        "tests.test_json_non_str_keys",
        "test_in_memory_snooze_metadata_update_stores_pg_jsonb_round_trip_values",
    ),
    "register_actor": (
        "tests.test_in_memory_read_isolation",
        "test_register_actor_nested_metadata_does_not_alias_storage",
    ),
    "register_actors": (
        "tests.test_in_memory_read_isolation",
        "test_register_actors_nested_metadata_does_not_alias_storage",
    ),
    "get_actor_snapshots": (
        "tests.test_in_memory_read_isolation",
        "test_get_actor_snapshots_are_immutable_and_do_not_alias_storage",
    ),
    # Shared-mechanism pins: the method routes its caller-held dicts through
    # a helper the named test pins at a sibling consumer.
    "mark_succeeded_with_conn": (  # delegates to _mark_succeeded
        "tests.test_in_memory_read_isolation",
        "test_mark_succeeded_result_and_returned_row_do_not_alias_storage",
    ),
    "mark_retry_after": (  # progress_state flows through _merge_progress
        "tests.test_terminal_result_serialization",
        "test_in_memory_progress_state_with_nul_raises_value_error",
    ),
    "mark_interrupted": (  # progress_state flows through _merge_progress
        "tests.test_terminal_result_serialization",
        "test_in_memory_progress_state_with_nul_raises_value_error",
    ),
}

#: Seams probed behaviourally in this file (below). ``get`` is the read-back
#: seam every isolation test asserts through; the batch/with_conn variants
#: delegate to the pinned ``_enqueue`` builder, and the probes below keep
#: that delegation honest - a re-implementation that stops copying fails a
#: probe here, not nothing.
_PROBED_IN_THIS_FILE = {
    "get",
    "enqueue_with_conn",
    "enqueue_batch",
    "enqueue_batch_fast",
    "enqueue_batch_atomic",
}

#: Methods no stored state can escape through: scalar or freshly-derived
#: return, no caller-held mutable argument. The annotation tripwire below
#: re-checks the return half of each claim - a method edited to return a
#: row type fails there until reclassified.
_NO_STORED_STATE_ESCAPES: dict[str, str] = {
    "abort_batch": "returns a count",
    "archive_terminal_jobs": "returns PruneResult - freshly built counts",
    "cancel_where": "returns BulkCancelResult - frozen, counts only",
    "list_cancel_candidates": (
        "returns a tuple of UUID scalars - freshly built, no row objects and "
        "no caller-held mutable argument"
    ),
    "complete_batch": "returns None; scalar arguments",
    "count_active_jobs": "returns a count",
    "count_batch_non_terminal": "returns a count",
    "count_pending_jobs": "returns a freshly aggregated dict of counts",
    "count_pending_jobs_by_queue": "returns a freshly aggregated dict of counts",
    "count_pending_children_by_queue": "returns a freshly aggregated dict of counts",
    "create_batch": "returns None; builds its own metadata dict, scalar arguments",
    "deadline_sweep": "returns a count",
    "delete_schedule": "returns None",
    "delete_schedule_by_name": "returns bool",
    "disable_schedules_for_actors": "returns a count; scalar string-collection input",
    "event_prune_watermark": (
        "returns a scalar int watermark - a count of events pruned through, "
        "no caller-held mutable argument"
    ),
    "expire_archived_jobs": "returns ArchiveExpiryResult - freshly built counts",
    "extend_reservation_leases": "returns a count",
    "get_actor_max_pending": "returns a freshly built dict of scalars",
    "get_actor_queues": "returns a freshly built dict of scalars",
    "has_active_descendants": (
        "returns bool - the existence of a live descendant row, never the row "
        "itself; scalar UUID argument"
    ),
    "latest_event_id": (
        "returns a scalar int watermark - the visibility-delay-anchored "
        "newest event id or the prune horizon, no caller-held mutable argument"
    ),
    "heartbeat_jobs": "returns a count",
    "increment_batch_failures": "returns a tuple of scalars",
    "mark_abandoned": "returns bool",
    "poll_cancel_flags": "returns CancelFlag - frozen, scalar fields only",
    "prune_old_batches": "returns a count",
    "prune_orphan_schedules": "returns a count; scalar string-collection inputs",
    "prune_closed_dead_letters": "returns a count",
    "redrive_dead_letter": (
        "returns RedriveOutcome - frozen scalars; the clone is built inside the backend"
    ),
    "redrive_dead_letters": ("returns RedriveBatchResult - frozen tuple of scalar outcomes"),
    "discard_dead_letters": (
        "returns DiscardBatchResult - frozen tuple of ids; mutations apply to stored entries, not to the caller's target"
    ),
    "reclaim_expired_locks": "returns a count",
    "recover_auto_disabled_schedules": "returns a count; scalar string-collection inputs",
    "reset_batch_failures": "returns a count",
    "snooze_job": "returns OperatorSnoozeResult - frozen, scalar fields only",
    "snooze_job_with_conn": (
        "returns OperatorSnoozeResult - frozen, scalar fields only; the "
        "caller-supplied connection is never stored"
    ),
    "retry_job": "returns bool",
    "scheduled_to_pending": "returns a count",
    "set_queue_mode": "returns None; scalar arguments",
    "set_queue_max_concurrent": "returns None; scalar arguments",
    "set_queue_max_concurrent_per_key": "returns None; scalar arguments",
    "set_queue_paused": "returns None; scalar arguments",
    "set_queue_retiring": "returns None; scalar arguments",
    "retiring_queues": (
        "returns a fresh set of queue names derived from the retirement set - "
        "strings, never stored objects, so mutating it cannot reach storage"
    ),
    "paused_queues": (
        "returns a fresh set of queue names derived from the pause set - "
        "strings, never stored objects, so mutating it cannot reach storage"
    ),
    "queue_retirement_status": (
        "returns a freshly built frozen QueueRetirementStatus of scalar counts - "
        "no stored object escapes and no caller-held mutable is kept"
    ),
    "queue_retirement_statuses": (
        "returns a freshly built dict of frozen QueueRetirementStatus value objects - "
        "scalars copied out of the store, never stored rows or caller-held mutables"
    ),
    "retarget_queue_overrides": (
        "returns a freshly built frozen OverrideRetargetResult of scalar counts - "
        "the updated rows are internal copies, no caller-held object is stored"
    ),
    "write_cancel_escalation": "returns bool; scalar arguments",
    "write_cancel_request": "returns bool; builds its own event detail",
    "worker_id": (
        "returns the backend's immutable worker UUID - a plain value, the "
        "same identity every dispatch claims under, no stored mutable state"
    ),
}

#: Seams that deliberately cannot answer: the store the seam reads does not
#: exist on this backend, so the method raises rather than fabricating a
#: plausible empty result. Nothing can escape because nothing is returned.
_FAIL_CLEAR_NO_STORED_STATE: dict[str, str] = {
    "list_workers": (
        "raises NotImplementedError('list_workers requires a Postgres-backed "
        "worker registry'): this backend keeps no worker registry, so it has "
        "no fleet to hand out"
    ),
}

#: Caller-held data stored by reference, but unreachable from any read seam.
#: If a read seam is ever added for this state, it must copy - and the method
#: moves to a pinned bucket at that moment.
_STORED_CALLER_DATA_NO_READ_SEAM: dict[str, str] = {
    "register_actor_config": (
        "the caller's metadata dict is stored by reference, but nothing reads "
        "it back (stored for future use) - a read seam added later must copy"
    ),
    "register_actor_configs": "same storage path as register_actor_config",
}

#: Test wiring whose sharing with the backend is the contract, not a defect.
_WIRING_SHARED_BY_DESIGN: dict[str, str] = {
    "subscribe_wake": "returns the subscriber event handle the backend sets - sharing is the mechanism",
    "subscribe_cancel_wake": "same subscriber-event contract as subscribe_wake",
    "subscribe_leader_wake": "same subscriber-event contract as subscribe_wake",
    "subscribe_wf_emit_capacity": "same subscriber-event contract as subscribe_wake",
    "subscribe_queue_control_wake": "same subscriber-event contract as subscribe_wake",
    "register_cancel_event": "registers the caller's event for the backend to set - sharing is the point",
    "register_stub": "installs a caller-owned stub double - the stub must be the object the caller holds",
    "slot_table": "test-only handle exposing the internal slot table deliberately",
    "advance_clock_to": "drives the FakeClock; no state returned",
    "run_until_drained": "test driver; no state returned",
    "tick_cancel_polling": "test driver; no state returned",
}


def _public_members() -> dict[str, object]:
    return {
        name: value
        for name, value in inspect.getmembers(InMemoryBackend)
        if not name.startswith("_") and (inspect.isfunction(value) or isinstance(value, property))
    }


def _classified() -> dict[str, object]:
    """The union of every bucket's keys - only the names matter."""
    out: dict[str, object] = {}
    for bucket in (
        _PINNED_BY_TEST,
        _NO_STORED_STATE_ESCAPES,
        _FAIL_CLEAR_NO_STORED_STATE,
        _STORED_CALLER_DATA_NO_READ_SEAM,
        _WIRING_SHARED_BY_DESIGN,
    ):
        out.update(bucket)
    out.update(dict.fromkeys(_PROBED_IN_THIS_FILE, "probed in this file"))
    return out


def test_every_public_member_is_classified_exactly_once() -> None:
    """The surface walk: a new public method on InMemoryBackend fails here
    until someone writes its classification - the sentence is the review."""
    members = set(_public_members())
    classified = _classified()
    unclassified = members - set(classified)
    stale = set(classified) - members
    assert not unclassified, (
        f"public InMemoryBackend members with no aliasing classification: {sorted(unclassified)}. "
        "Classify each into a bucket of tests/test_in_memory_seam_registry.py - "
        "if it returns rows or accepts caller-held mutables, that means adding "
        "an isolation test, not just a registry line."
    )
    assert not stale, (
        f"registry entries for members that no longer exist: {sorted(stale)}. "
        "Remove the entry when the method goes; the entry is a claim about the surface."
    )


def test_no_stored_state_bucket_annotations_name_no_row_type() -> None:
    """Tripwire on the exempt bucket: a method reclassified by an edit that
    makes it return a row type fails here until it is re-registered with a
    real isolation pin."""
    members = _public_members()
    for name in _NO_STORED_STATE_ESCAPES:
        member = members[name]
        # Properties carry their getter, not the annotation itself.
        accessor = member.fget if isinstance(member, property) else member
        assert inspect.isfunction(accessor), f"{name}: expected a method or property"
        annotation = str(inspect.signature(accessor).return_annotation)
        for row_type in _ROW_TYPE_NAMES:
            assert row_type not in annotation, (
                f"{name} is registered as 'no stored state escapes' but its return "
                f"annotation is {annotation!r}, which names {row_type}. The edit "
                "changed the contract; the registration must move to a pinned bucket "
                "with a real isolation test."
            )


def test_every_pinned_seam_names_an_existing_test() -> None:
    """Every pinned entry names a test that exists, so a deleted or renamed
    pin fails here rather than silently decoupling from the seam it guards."""
    for method, (module_name, test_name) in _PINNED_BY_TEST.items():
        module = import_module(module_name)
        test_fn: Callable[..., object] | None = getattr(module, test_name, None)
        assert test_fn is not None, (
            f"{method} is registered as pinned by {module_name}::{test_name}, "
            "which does not exist. Re-pin the seam or fix the registry entry."
        )


# ── Behavioural probes for the seams this file owns ─────────────────────


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(_START))


def _args(payload: dict[str, object]) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor="test_actor",
        queue="default",
        payload=payload,
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        metadata={},
    )


async def _stored_payload(backend: InMemoryBackend, job_id: JobId) -> dict[str, object]:
    fresh = await backend.get(job_id)
    assert fresh is not None
    return fresh.payload


async def test_get_returned_row_does_not_alias_storage() -> None:
    """get is the seam every isolation test asserts through; pin it directly
    so a regression in _read_copy fails here with get's own name on it."""
    backend = _make_backend()
    args = _args({"key": "value"})
    await backend.enqueue(args)

    first = await backend.get(args.id)
    assert first is not None
    first.payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, args.id)


async def test_enqueue_with_conn_matches_enqueue_isolation() -> None:
    """enqueue_with_conn delegates to the pinned _enqueue builder; the probe
    keeps the delegation honest at the behaviour level, not the call graph."""
    backend = _make_backend()
    payload: dict[str, object] = {"key": "value"}
    args = _args(payload)
    returned = await backend.enqueue_with_conn(None, args)

    payload["injected_caller"] = True
    returned.payload["injected_returned"] = True

    stored = await _stored_payload(backend, args.id)
    assert "injected_caller" not in stored
    assert "injected_returned" not in stored


async def test_enqueue_batch_returned_rows_do_not_alias_storage() -> None:
    backend = _make_backend()
    payload: dict[str, object] = {"key": "value"}
    args = _args(payload)
    rows = await backend.enqueue_batch([args])

    payload["injected_caller"] = True
    rows[0].payload["injected_returned"] = True

    stored = await _stored_payload(backend, args.id)
    assert "injected_caller" not in stored
    assert "injected_returned" not in stored


async def test_enqueue_batch_fast_does_not_store_caller_payload_by_reference() -> None:
    backend = _make_backend()
    payload: dict[str, object] = {"key": "value"}
    args = _args(payload)
    count = await backend.enqueue_batch_fast([args])
    assert count == 1

    payload["injected"] = True

    assert "injected" not in await _stored_payload(backend, args.id)


async def test_enqueue_batch_atomic_returned_rows_do_not_alias_storage() -> None:
    backend = _make_backend()
    payload: dict[str, object] = {"key": "value"}
    args = _args(payload)
    rows = await backend.enqueue_batch_atomic(
        [args],
        batch_id=new_uuid(),
        batch_row=None,
        finalizer_args=None,
    )

    payload["injected_caller"] = True
    rows[0].payload["injected_returned"] = True

    stored = await _stored_payload(backend, args.id)
    assert "injected_caller" not in stored
    assert "injected_returned" not in stored


async def test_worker_id_property_is_readonly_and_stamps_dispatched_locks() -> None:
    """The public ``worker_id`` seam: a row claimed through the real
    dispatch path locks to exactly that identity, and the property is
    read-only - the identity is fixed for the backend's lifetime, like a
    real worker's."""
    backend = _make_backend()
    assert isinstance(backend.worker_id, UUID)

    args = _args({"key": "value"})
    # Dispatch candidates come from the actor registry ("no actors
    # registered" must never read as "no filter"), so the claim only
    # sees the job once its actor's config row exists.
    backend.register_actor_config(actor=args.actor, queue=args.queue)
    await backend.enqueue(args)
    dispatched = await backend.dispatch_batch(
        backend.worker_id,
        [args.queue],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    assert len(dispatched) == 1
    assert dispatched[0].locked_by_worker == backend.worker_id

    with pytest.raises(AttributeError):
        backend.worker_id = new_uuid()  # type: ignore[misc]  # Why: the pinned contract is that the write raises.
