"""Unit tests for taskq.testing.jobs helper builders."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

import taskq.testing
import taskq.testing.jobs
from taskq.backend._protocol import DEFAULT_UNIQUE_STATES, CancelPhase, JobId
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import (
    enqueue_and_dispatch_memory,
    error_info,
    make_enqueue_args,
    make_job_row,
)

_START = datetime(2025, 1, 1, tzinfo=UTC)

_PINNED_JOB_ID = UUID("aaaaaaaa-bbbb-cccc-dddd-000000000001")
_PINNED_WORKER_ID = UUID("11111111-2222-3333-4444-555555555555")
_PINNED_HEARTBEAT = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


def test_make_job_row_cancel_phase_none_defaults_to_none_phase() -> None:
    row = make_job_row(cancel_phase=None)
    assert row.cancel_phase is CancelPhase.NONE


def test_make_job_row_cancel_phase_enum_instance_passthrough() -> None:
    row = make_job_row(cancel_phase=CancelPhase.FORCED)
    assert row.cancel_phase is CancelPhase.FORCED


def test_make_job_row_cancel_phase_int_coerced_to_enum() -> None:
    row = make_job_row(cancel_phase=2)
    assert row.cancel_phase is CancelPhase(2)
    assert isinstance(row.cancel_phase, CancelPhase)


def test_make_job_row_running_status_sets_locked_by_and_started_at() -> None:
    row = make_job_row(status="running")
    another_row = make_job_row(status="running")
    assert row.locked_by_worker is not None
    assert row.locked_by_worker == another_row.locked_by_worker
    assert row.started_at is not None


def test_make_job_row_non_running_status_leaves_lock_and_start_unset() -> None:
    row = make_job_row(status="pending")
    assert row.locked_by_worker is None
    assert row.started_at is None


def test_make_job_row_job_id_uuid_pinned_verbatim() -> None:
    row = make_job_row(job_id=_PINNED_JOB_ID)
    assert row.id == _PINNED_JOB_ID
    assert isinstance(row.id, UUID)


def test_make_job_row_job_id_newtype_instance_accepted() -> None:
    row = make_job_row(job_id=JobId(_PINNED_JOB_ID))
    assert row.id == _PINNED_JOB_ID
    assert isinstance(row.id, UUID)


def test_make_job_row_omitted_or_none_job_id_mints_fresh_ids() -> None:
    first = make_job_row()
    second = make_job_row(job_id=None)
    assert first.id != second.id
    assert isinstance(first.id, UUID)
    assert isinstance(second.id, UUID)
    assert first.id.version == 7
    assert second.id.version == 7


def test_make_job_row_running_locked_by_worker_none_unlocks_row() -> None:
    row = make_job_row(status="running", locked_by_worker=None)
    assert row.locked_by_worker is None


def test_make_job_row_explicit_worker_lock_preserved_on_running_status() -> None:
    row = make_job_row(status="running", locked_by_worker=_PINNED_WORKER_ID)
    assert row.locked_by_worker == _PINNED_WORKER_ID


def test_make_job_row_explicit_worker_lock_preserved_on_non_running_status() -> None:
    row = make_job_row(status="succeeded", locked_by_worker=_PINNED_WORKER_ID)
    assert row.locked_by_worker == _PINNED_WORKER_ID


def test_make_job_row_last_heartbeat_at_passthrough_and_default() -> None:
    assert make_job_row(last_heartbeat_at=_PINNED_HEARTBEAT).last_heartbeat_at == _PINNED_HEARTBEAT
    assert make_job_row().last_heartbeat_at is None


def test_make_job_row_sentinel_stays_out_of_public_exports() -> None:
    for module in (taskq.testing.jobs, taskq.testing):
        assert "_UNSET" not in module.__all__
        assert "_UnsetType" not in module.__all__


def test_make_enqueue_args_defaults() -> None:
    args = make_enqueue_args()
    assert args.actor == "test_actor"
    assert args.payload == {"value": 1}
    assert args.idempotency_key is None
    assert args.identity_key is None
    assert args.unique_for is None
    assert args.unique_states == DEFAULT_UNIQUE_STATES


def test_make_enqueue_args_preserves_explicit_empty_payload() -> None:
    args = make_enqueue_args(payload={})
    assert args.payload == {}
    assert make_enqueue_args(payload=None).payload == {"value": 1}


def test_make_enqueue_args_unique_for_and_unique_states_overrides() -> None:
    args = make_enqueue_args(
        identity_key="invoice-42",
        unique_for=timedelta(minutes=5),
        unique_states=("pending", "running"),
    )
    assert args.identity_key == "invoice-42"
    assert args.unique_for == timedelta(minutes=5)
    assert args.unique_states == ("pending", "running")


def test_error_info_defaults() -> None:
    info = error_info()
    assert info.error_class == "ValueError"
    assert info.error_message == "boom"
    assert info.error_traceback is None


def test_error_info_custom_values() -> None:
    info = error_info(error_class="TypeError", error_message="oops")
    assert info.error_class == "TypeError"
    assert info.error_message == "oops"
    assert info.error_traceback is None


async def test_enqueue_and_dispatch_memory_returns_the_backend_worker_id() -> None:
    """The returned worker id is the backend's public identity, and the
    dispatched row locks to exactly that identity."""
    backend = InMemoryBackend(clock=FakeClock(start=_START))
    # Dispatch candidates come from the actor registry ("no actors
    # registered" must never read as "no filter"), so the helper's default
    # actor needs its config row before the claim can see the job.
    backend.register_actor_config(actor="test_actor", queue="default")
    job_id, worker_id = await enqueue_and_dispatch_memory(backend)

    assert worker_id == backend.worker_id
    row = await backend.get(job_id)
    assert row is not None
    assert row.locked_by_worker == backend.worker_id
