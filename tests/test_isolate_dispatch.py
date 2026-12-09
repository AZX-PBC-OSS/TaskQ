"""Dispatch, consumer, saturation, and redaction tests for isolated sync actors."""

from __future__ import annotations

import asyncio
import contextlib
import os
from datetime import timedelta
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID

import pytest
import structlog.testing
from pydantic import BaseModel, TypeAdapter

from taskq import (
    IsolatedResultValidationError,
    JobsClient,
    ReservationUnavailable,
)
from taskq._ids import new_job_id, new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import JobRow
from taskq.backend.clock import SystemClock
from taskq.testing import InMemoryBackend
from taskq.testing.assertions import wait_for_condition
from taskq.worker._consumer import consume_one_job
from taskq.worker._isolate import (
    IsolatedPoolSaturatedError,
    IsolatedPoolUnavailableError,
)
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import WorkerDeps
from taskq.worker.dispatch import dispatch_one_job
from tests._isolate_actors import (
    ComputeInput,
    ComputeOutput,
    ControlInput,
    ExtensibleInput,
    OversizedInput,
    OversizedOutput,
    ParityModelOutput,
    PersistedHookOutput,
    SpinInput,
    aliased_extra_payload_isolated,
    attempt_aware_classifier_isolated,
    cancelled_in_body_isolated,
    composed_invalid_return_classifier_isolated,
    composed_raising_classifier_isolated,
    compute_isolated,
    control_and_error_isolated,
    extensible_payload_isolated,
    invalid_return_classifier_isolated,
    masked_and_excluded_isolated,
    negative_delay_classifier_isolated,
    non_retryable_taskq_error_isolated,
    oversized_result_isolated,
    parity_dict_isolated,
    parity_list_isolated,
    parity_model_isolated,
    parity_scalar_isolated,
    raising_classifier_isolated,
    side_effect_only_isolated,
    spin_gil_isolated,
    wrong_shape_isolated,
)
from tests._isolate_helpers import (
    dispatch_harness as _dispatch_harness,
)
from tests._isolate_helpers import (
    isolate_settings as _settings,
)
from tests._isolate_helpers import (
    make_isolated_job as _make_job,
)
from tests._isolate_helpers import (
    open_isolated_pool as _open_pool,
)
from tests.conftest import _FakePool


async def test_dispatch_one_job_fails_closed_when_isolated_pool_is_none() -> None:
    slot_pool_acquired = False

    class _SentinelSlotPool:
        async def acquire(self, timeout: float | None = None) -> object:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
            nonlocal slot_pool_acquired
            del timeout
            slot_pool_acquired = True
            raise AssertionError("slot_pool must not be acquired for isolate=True actors")

    async with _dispatch_harness(
        settings=_settings(TASKQ_MAX_CONCURRENCY="2"),
        isolated_pool=None,
        slot_pool=_SentinelSlotPool(),
    ) as harness:
        with pytest.raises(RuntimeError, match=r"deps\.isolated_pool is None"):
            await harness.run(compute_isolated, {"value": 5})
    assert slot_pool_acquired is False


async def test_successful_isolated_dispatch_skips_slot_pool_acquisition() -> None:
    """A successful ``@actor(isolate=True)`` dispatch completes autonomously
    and never acquires a connection from ``deps.slot_pool``."""
    acquire_calls = 0

    class _RecordingSlotPool:
        async def acquire(self, timeout: float | None = None) -> object:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
            nonlocal acquire_calls
            del timeout
            acquire_calls += 1
            raise AssertionError("slot_pool must not be acquired for isolate=True actors")

    async with (
        _open_pool(
            [compute_isolated],
            TASKQ_MAX_CONCURRENCY="2",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(
            settings=pool._settings,
            isolated_pool=pool,
            slot_pool=_RecordingSlotPool(),
        ) as harness,
    ):
        outcome, row = await harness.run(compute_isolated, {"value": 21, "label": "autonomous"})

    assert outcome == "succeeded"
    assert row.status == "succeeded"
    assert row.result is not None
    assert row.result["result"] == 42
    assert row.result["label"] == "autonomous"
    assert row.result["pid"] != os.getpid()
    assert acquire_calls == 0


async def test_unrecoverable_pre_send_releases_job_refunding_attempt() -> None:
    backend = InMemoryBackend(clock=SystemClock())
    worker_id = new_uuid()
    job = _make_job(
        compute_isolated.name, {"value": 3}, worker_id=worker_id, attempt=1, max_attempts=3
    )
    backend._jobs[job.id] = job

    async def _fail_presend(_job: JobRow, _ctx: Any) -> object:
        raise IsolatedPoolUnavailableError("spawn permanently failed")

    with structlog.testing.capture_logs() as logs:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_fail_presend,
            actor_config=compute_isolated.config,
            payload_type=compute_isolated.payload_type,
            clock=SystemClock(),
        )
    assert outcome == "scheduled"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "scheduled"
    assert row.attempt == 0, "unstarted infrastructure release must refund attempt"
    assert row.snooze_count == 0, "pool unavailability release must not increment snooze_count"
    assert row.rate_limit_blocked_count == 0
    assert row.metadata.get("released_reason") == "isolate-pool-unavailable"
    assert any(e.get("event") == "isolate-pool-unavailable-release" for e in logs)


async def test_pool_saturation_releases_job_distinct_from_unavailability_without_snooze_count() -> (
    None
):
    """Normal pool saturation emits distinct saturation telemetry and
    ``released_reason="isolate-pool-saturated"`` while refunding the attempt
    and leaving both ``snooze_count`` and ``rate_limit_blocked_count`` at 0."""
    backend = InMemoryBackend(clock=SystemClock())
    worker_id = new_uuid()
    job = _make_job(
        compute_isolated.name, {"value": 3}, worker_id=worker_id, attempt=1, max_attempts=3
    )
    backend._jobs[job.id] = job

    async def _saturated(_job: JobRow, _ctx: Any) -> object:
        raise IsolatedPoolSaturatedError("all 1 isolated worker slot(s) remained busy for 30.0s")

    with structlog.testing.capture_logs() as logs:
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_saturated,
            actor_config=compute_isolated.config,
            payload_type=compute_isolated.payload_type,
            clock=SystemClock(),
        )
    assert outcome == "scheduled"
    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "scheduled"
    assert row.attempt == 0
    assert row.snooze_count == 0
    assert row.rate_limit_blocked_count == 0
    assert row.metadata.get("released_reason") == "isolate-pool-saturated"
    assert any(e.get("event") == "isolate-pool-saturated-release" for e in logs)
    assert not any(e.get("event") == "isolate-pool-unavailable-release" for e in logs)


@pytest.mark.parametrize("max_attempts", [3, 1], ids=["retryable_policy", "single_attempt_policy"])
async def test_saturated_pool_with_short_start_to_close_releases_without_burning_attempt_or_error_span(
    max_attempts: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pre-execution slot acquisition runs outside ``start_to_close`` so a job
    with a short execution deadline (even ``max_attempts=1``) waiting on a
    saturated real pool releases cleanly, refunds its attempt, avoids
    ``job_timeout``, and leaves the attempt span non-ERROR with zero exception
    events."""
    from opentelemetry.trace import StatusCode

    from taskq.obs import set_otel_enabled
    from taskq.testing.otel import setup_tracer

    provider, exporter = setup_tracer(monkeypatch)
    try:
        marker = tmp_path / f"holder-{max_attempts}.started"
        async with (
            _open_pool(
                [spin_gil_isolated, compute_isolated],
                TASKQ_MAX_CONCURRENCY="2",
                TASKQ_ISOLATE_POOL_SIZE="1",
                TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
            ) as pool,
            _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
        ):
            pool._startup_timeout = 0.35
            holder_task = asyncio.create_task(
                pool.execute(
                    actor_name=spin_gil_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=SpinInput(
                        duration_seconds=1.0,
                        marker_file=str(marker),
                    ).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            )
            try:
                await wait_for_condition(
                    marker.exists,
                    timeout=5.0,
                    description="holder job to occupy isolated slot 0",
                )
                with structlog.testing.capture_logs() as logs:
                    outcome, row = await harness.run(
                        compute_isolated,
                        ComputeInput(value=2).model_dump(mode="json"),
                        attempt=1,
                        max_attempts=max_attempts,
                        start_to_close=timedelta(seconds=0.1),
                    )
            finally:
                await holder_task

        events = [str(entry.get("event")) for entry in logs]
        assert "job_timeout" not in events
        assert "isolate-pool-saturated-release" in events
        assert outcome == "scheduled"
        assert row.status == "scheduled"
        assert row.attempt == 0
        assert row.snooze_count == 0
        assert row.rate_limit_blocked_count == 0
        assert row.metadata.get("released_reason") == "isolate-pool-saturated"

        attempt_span = exporter.span_named("attempt.1")
        assert attempt_span is not None
        assert attempt_span.status.status_code != StatusCode.ERROR
        assert not [ev for ev in attempt_span.events if ev.name == "exception"]
        assert attempt_span.attributes is not None
        assert attempt_span.attributes.get("taskq.attempt.outcome") == "released"
        assert attempt_span.attributes.get("taskq.release_reason") == "isolate-pool-saturated"
    finally:
        set_otel_enabled(False)
        provider.shutdown()


async def test_slot_wait_exceeding_start_to_close_does_not_consume_actor_execution_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a job waits longer than its own ``start_to_close`` for a busy
    isolated slot to free up (within ``isolate_startup_timeout``), the slot wait
    is not charged against ``start_to_close`` and the job executes and succeeds."""
    import taskq.worker._isolate as isolate_mod

    recorded_waits: list[float] = []
    real_record = isolate_mod.record_isolate_slot_wait

    def _capture_wait(seconds: float) -> None:
        recorded_waits.append(seconds)
        real_record(seconds)

    monkeypatch.setattr(isolate_mod, "record_isolate_slot_wait", _capture_wait)

    start_to_close_s = 0.15
    marker = tmp_path / "budget-holder.started"
    async with (
        _open_pool(
            [spin_gil_isolated, compute_isolated],
            TASKQ_MAX_CONCURRENCY="2",
            TASKQ_ISOLATE_POOL_SIZE="1",
            TASKQ_ISOLATE_STARTUP_TIMEOUT="5.0",
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        holder_task = asyncio.create_task(
            pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(
                    duration_seconds=0.5,
                    marker_file=str(marker),
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        try:
            await wait_for_condition(
                marker.exists,
                timeout=5.0,
                description="holder job to start occupying isolated slot 0",
            )
            waits_before_waiting_job = len(recorded_waits)
            outcome, row = await harness.run(
                compute_isolated,
                ComputeInput(value=21, label="after-wait").model_dump(mode="json"),
                attempt=1,
                max_attempts=1,
                start_to_close=timedelta(seconds=start_to_close_s),
            )
        finally:
            await holder_task

        waiting_job_waits = recorded_waits[waits_before_waiting_job:]
        assert len(waiting_job_waits) == 1
        assert waiting_job_waits[0] > start_to_close_s, (
            f"expected observed slot wait ({waiting_job_waits[0]:.3f}s) to exceed "
            f"start_to_close ({start_to_close_s:.3f}s)"
        )
        assert outcome == "succeeded"
        assert row.status == "succeeded"
        assert row.result is not None
        assert row.result["result"] == 42
        assert row.result["label"] == "after-wait"


async def test_unavailable_pool_release_keeps_attempt_span_non_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pre-start ``IsolatedPoolUnavailableError`` release leaves the attempt
    span non-ERROR with zero exception events while recording release metadata."""
    from opentelemetry.trace import StatusCode

    from taskq.obs import set_otel_enabled
    from taskq.testing.otel import setup_tracer

    provider, exporter = setup_tracer(monkeypatch)
    try:
        backend = InMemoryBackend(clock=SystemClock())
        worker_id = new_uuid()
        job = _make_job(
            compute_isolated.name, {"value": 3}, worker_id=worker_id, attempt=1, max_attempts=3
        )
        backend._jobs[job.id] = job

        async def _unavail(_job: JobRow, _ctx: Any) -> object:
            raise IsolatedPoolUnavailableError("pool closed before send")

        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            run_actor=_unavail,
            actor_config=compute_isolated.config,
            payload_type=compute_isolated.payload_type,
            clock=SystemClock(),
        )
        assert outcome == "scheduled"
        attempt_span = exporter.span_named("attempt.1")
        assert attempt_span is not None
        assert attempt_span.status.status_code != StatusCode.ERROR
        assert not [ev for ev in attempt_span.events if ev.name == "exception"]
        assert attempt_span.attributes is not None
        assert attempt_span.attributes.get("taskq.attempt.outcome") == "released"
        assert attempt_span.attributes.get("taskq.release_reason") == "isolate-pool-unavailable"
    finally:
        set_otel_enabled(False)
        provider.shutdown()


async def test_non_retryable_exception_and_credential_scrubbing() -> None:
    async with (
        _open_pool(
            [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        secret_uri = "postgresql://user:TopSecret987@db.example.com:5432/app"
        outcome, row = await harness.run(
            control_and_error_isolated,
            ControlInput(action="non_retryable", secret_text=secret_uri).model_dump(mode="json"),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "CustomNonRetryableError"
        assert row.error_class != "IsolatedActorError"
        assert row.error_message is not None and "domain refusal" in row.error_message
        assert "postgresql://user:***@db.example.com:5432/app" in row.error_message
        assert row.error_traceback is not None and "CustomNonRetryableError" in row.error_traceback
        assert "postgresql://user:***@db.example.com:5432/app" in row.error_traceback
        assert "TopSecret987" not in row.error_message
        assert "TopSecret987" not in row.error_traceback


async def test_retry_classifier_attribute_inspection_overrides() -> None:
    async with (
        _open_pool(
            [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        outcome_429, row_429 = await harness.run(
            control_and_error_isolated,
            ControlInput(action="api_status", status_code=429, retry_after_seconds=12.0).model_dump(
                mode="json"
            ),
        )
        assert outcome_429 == "scheduled"
        assert row_429.status == "scheduled"
        assert row_429.error_class == "ApiStatusError"

        outcome_404, row_404 = await harness.run(
            control_and_error_isolated,
            ControlInput(action="api_status", status_code=404).model_dump(mode="json"),
        )
        assert outcome_404 == "failed"
        assert row_404.status == "failed"
        assert row_404.error_class == "ApiStatusError"


@pytest.mark.parametrize(
    ("control_input", "check_field", "expected_value"),
    [
        (ControlInput(action="snooze", delay_seconds=7.0), "snooze_count", 1),
        (
            ControlInput(action="retry_after", delay_seconds=9.0, consume_budget=False),
            "attempt",
            0,
        ),
        (
            ControlInput(
                action="reservation",
                bucket_name="ext-api",
                delay_seconds=4.0,
                source="rate_limit",
            ),
            "awaiting",
            "reservation:ext-api",
        ),
    ],
    ids=["snooze", "retry_after_no_budget", "reservation_unavailable"],
)
async def test_control_signals_across_ipc(
    control_input: ControlInput,
    check_field: str,
    expected_value: object,
) -> None:
    async with _open_pool(
        [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        if control_input.action == "reservation":
            with pytest.raises(ReservationUnavailable) as res_exc:
                await pool.execute(
                    actor_name=control_and_error_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=control_input.model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            assert res_exc.value.bucket_name == "ext-api"
            assert res_exc.value.retry_after == timedelta(seconds=4.0)
            assert res_exc.value.source == "rate_limit"

        async with _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness:
            outcome, row = await harness.run(
                control_and_error_isolated, control_input.model_dump(mode="json")
            )
        assert outcome == "scheduled"
        if check_field == "awaiting":
            assert row.metadata.get("awaiting") == expected_value
        else:
            assert getattr(row, check_field) == expected_value


async def test_system_exit_preserves_child_pid_and_records_exit_code() -> None:
    async with (
        _open_pool(
            [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        _outcome, row = await harness.run(
            control_and_error_isolated,
            ControlInput(action="system_exit", exit_code=42).model_dump(mode="json"),
        )
        assert row.error_class == "SystemExit"
        assert pool.slot_pids()[0] == child_pid, "SystemExit must not kill the worker child"


async def test_pydantic_validation_error_redacts_input_and_url() -> None:
    async with (
        _open_pool(
            [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        secret_input = "not-an-int-secret-payload-value-XYZ999"
        outcome, row = await harness.run(
            control_and_error_isolated,
            ControlInput(action="pydantic_validation", secret_text=secret_input).model_dump(
                mode="json"
            ),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "ValidationError"
        assert row.error_message is not None and "ComputeInput" in row.error_message
        assert "value" in row.error_message
        assert row.error_traceback is not None and "ValidationError" in row.error_traceback
        assert secret_input not in row.error_message
        assert secret_input not in row.error_traceback
        assert "errors.pydantic.dev" not in row.error_message
        assert "errors.pydantic.dev" not in row.error_traceback


async def test_oversized_result_fails_in_child_as_non_retryable() -> None:
    async with (
        _open_pool(
            [oversized_result_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
            TASKQ_RESULT_MAX_BYTES="2048",
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        outcome, row = await harness.run(
            oversized_result_isolated,
            OversizedInput(size_bytes=4096).model_dump(mode="json"),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "ResultTooLarge"


async def test_on_success_receives_persisted_json_model_including_masked_and_excluded_fields() -> (
    None
):
    """For ``@actor(isolate=True)``, ``on_success`` receives the model
    reconstructed from persisted JSON (masked SecretStr, default for excluded
    fields) rather than the child's live Python object."""
    async with (
        _open_pool(
            [masked_and_excluded_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        received: list[object] = []
        original_on_success = masked_and_excluded_isolated.on_success
        masked_and_excluded_isolated.on_success = lambda _row, res: received.append(res)
        try:
            outcome, row = await harness.run(
                masked_and_excluded_isolated, {"value": 1, "label": "hook"}
            )
        finally:
            masked_and_excluded_isolated.on_success = original_on_success

        assert outcome == "succeeded"
        assert row.status == "succeeded"
        assert len(received) == 1
        assert isinstance(received[0], PersistedHookOutput)
        assert received[0].label == "hook"
        # Persisted JSON masked the SecretStr and dropped the excluded field.
        assert received[0].token.get_secret_value() == "**********"
        assert received[0].internal_note == "default-note"


async def test_null_result_isolated_actor_end_to_end() -> None:
    """``-> None`` isolated actor stores ``result=None`` and passes ``None`` to ``on_success``."""
    async with (
        _open_pool(
            [side_effect_only_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        received: list[object] = []
        original_on_success = side_effect_only_isolated.on_success
        side_effect_only_isolated.on_success = lambda _row, res: received.append(res)
        try:
            outcome, row = await harness.run(
                side_effect_only_isolated, {"value": 5, "label": "void"}
            )
        finally:
            side_effect_only_isolated.on_success = original_on_success

        assert outcome == "succeeded"
        assert row.status == "succeeded"
        assert row.result is None
        assert received == [None]


async def test_actor_raised_cancelled_error_preserves_cancellation_semantics() -> None:
    """Actor-raised ``asyncio.CancelledError`` crosses IPC as raw cancellation
    (not ``IsolatedActorError``), lands in the consumer's cancel handler, and
    returns the healthy child slot untouched."""
    async with (
        _open_pool(
            [cancelled_in_body_isolated, compute_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        job = _make_job(
            cancelled_in_body_isolated.name,
            {"value": 1, "label": "stop"},
            worker_id=harness.worker_id,
            attempt=1,
            max_attempts=3,
        )
        harness.backend._jobs[job.id] = job

        with pytest.raises(asyncio.CancelledError, match="abandoned:stop"):
            await dispatch_one_job(
                backend=harness.backend,
                deps=harness.deps,
                job=job,
                worker_id=harness.worker_id,
                registry=harness.registry,
                process_scope=harness.process_scope,
                thread_scope=harness.thread_scope,
                loop_scope=harness.loop_scope,
                actor_ref=cast("ActorRef[BaseModel, BaseModel | None]", cancelled_in_body_isolated),
                actor_config=cancelled_in_body_isolated.config,
                clock=SystemClock(),
                enqueuer=harness.enqueuer,
            )

        row = await harness.backend.get(job.id)
        assert row is not None
        assert row.status == "cancelled"
        assert pool.slot_state_counts()["idle"] == 1
        assert pool.slot_pids()[0] == child_pid

        # Next job reuses the exact same healthy child process.
        ok_outcome, ok_row = await harness.run(compute_isolated, {"value": 4, "label": "after"})
        assert ok_outcome == "succeeded"
        assert ComputeOutput.model_validate(ok_row.result).pid == child_pid


async def test_child_retry_classifier_warnings_propagate_to_parent_logger() -> None:
    """Child-side ``retry_classifier`` hook exceptions and invalid return types
    emit ``retry-classifier-hook-failed`` / ``retry-classifier-hook-invalid-return``
    on the parent worker's logger while falling back to static RetryPolicy."""
    async with (
        _open_pool(
            [raising_classifier_isolated, invalid_return_classifier_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        with structlog.testing.capture_logs() as logs_raise:
            outcome_raise, row_raise = await harness.run(raising_classifier_isolated, {"value": 1})
        assert outcome_raise == "scheduled"
        assert row_raise.status == "scheduled"
        failed_events = [e for e in logs_raise if e.get("event") == "retry-classifier-hook-failed"]
        assert len(failed_events) == 1
        assert failed_events[0]["hook"] == "retry_classifier"
        assert "classifier hook crashed" in str(failed_events[0]["error"])

        with structlog.testing.capture_logs() as logs_invalid:
            outcome_invalid, row_invalid = await harness.run(
                invalid_return_classifier_isolated, {"value": 2}
            )
        assert outcome_invalid == "scheduled"
        assert row_invalid.status == "scheduled"
        invalid_events = [
            e for e in logs_invalid if e.get("event") == "retry-classifier-hook-invalid-return"
        ]
        assert len(invalid_events) == 1
        assert invalid_events[0]["hook"] == "retry_classifier"
        assert invalid_events[0]["return_type"] == "str"


async def test_composed_child_retry_classifier_warnings_propagate_classifier_index_and_fallthrough() -> (
    None
):
    """Composed ``retry_classifier`` chains inside an isolated child forward
    inner raising and invalid-return warnings (including ``classifier_index``)
    to the parent logger while letting later classifiers in the composition
    still decide the retry override."""
    async with (
        _open_pool(
            [
                composed_raising_classifier_isolated,
                composed_invalid_return_classifier_isolated,
            ],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        with structlog.testing.capture_logs() as logs_raise:
            outcome_raise, row_raise = await harness.run(
                composed_raising_classifier_isolated, {"value": 1}
            )
        assert outcome_raise == "scheduled"
        assert row_raise.status == "scheduled"
        assert row_raise.error_class == "RuntimeError"
        failed_events = [e for e in logs_raise if e.get("event") == "retry-classifier-hook-failed"]
        assert len(failed_events) == 1
        assert failed_events[0]["hook"] == "retry_classifier"
        assert failed_events[0]["classifier_index"] == 0
        assert "classifier hook crashed" in str(failed_events[0]["error"])
        # Confirm classifier index 1's 7s override delay took effect (vs static 1s base).
        assert (row_raise.scheduled_at - row_raise.created_at) >= timedelta(seconds=5)

        with structlog.testing.capture_logs() as logs_invalid:
            outcome_invalid, row_invalid = await harness.run(
                composed_invalid_return_classifier_isolated, {"value": 2}
            )
        assert outcome_invalid == "scheduled"
        assert row_invalid.status == "scheduled"
        assert row_invalid.error_class == "RuntimeError"
        invalid_events = [
            e for e in logs_invalid if e.get("event") == "retry-classifier-hook-invalid-return"
        ]
        assert len(invalid_events) == 1
        assert invalid_events[0]["hook"] == "retry_classifier"
        assert invalid_events[0]["classifier_index"] == 1
        assert invalid_events[0]["return_type"] == "str"
        # Confirm classifier index 2's 7s override delay took effect (vs static 1s base).
        assert (row_invalid.scheduled_at - row_invalid.created_at) >= timedelta(seconds=5)


async def test_non_retryable_taskq_error_does_not_misclassify_isolated_carrier() -> None:
    """Configuring ``non_retryable_exceptions=(TaskQError,)`` on an isolated
    actor must not match the parent's ``IsolatedActorError`` carrier (itself a
    ``TaskQError`` subclass): an ordinary retryable ``RuntimeError`` retries on
    attempt 1 and always records ``error_class == 'RuntimeError'``, never
    ``'IsolatedActorError'``."""
    async with (
        _open_pool(
            [non_retryable_taskq_error_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness,
    ):
        outcome_retry, row_retry = await harness.run(
            non_retryable_taskq_error_isolated,
            {"value": 1},
            attempt=1,
            max_attempts=3,
        )
        assert outcome_retry == "scheduled"
        assert row_retry.status == "scheduled"
        assert row_retry.error_class == "RuntimeError"
        assert row_retry.error_class != "IsolatedActorError"

        outcome_exhausted, row_exhausted = await harness.run(
            non_retryable_taskq_error_isolated,
            {"value": 2},
            attempt=3,
            max_attempts=3,
        )
        assert outcome_exhausted == "failed"
        assert row_exhausted.status == "failed"
        assert row_exhausted.error_class == "RuntimeError"
        assert row_exhausted.error_class != "IsolatedActorError"


async def test_in_memory_backend_runs_registered_stub_for_isolated_actor() -> None:
    backend = InMemoryBackend(clock=SystemClock())
    client = JobsClient(backend)
    backend.register_stub(
        compute_isolated,
        lambda payload, _ctx: compute_isolated(ComputeInput.model_validate(payload)),
    )
    handle = await client.enqueue(compute_isolated, ComputeInput(value=7, label="mem"))
    await backend.run_until_drained()
    result = await handle.wait()
    assert isinstance(result, ComputeOutput)
    assert result.result == 14
    assert result.pid == os.getpid(), "registered InMemoryBackend stub runs inline in-process"


class _StrictRoundTripOutput(BaseModel):
    result: int
    pid: int
    label: str
    audit_token: str


async def test_result_adapter_failure_preserves_slot_and_classifies_truthfully() -> None:
    """A ``result_adapter`` validation failure must return the healthy slot to
    idle, classify non-retryably as ``IsolatedResultValidationError`` (never
    ``PayloadValidationError`` or ``IsolatedProcessCrashedError``), and allow
    the next job to execute immediately on the same healthy child."""
    async with _open_pool(
        [compute_isolated, wrong_shape_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        # 1. Direct pool call with strict non-round-tripping adapter.
        with pytest.raises(IsolatedResultValidationError) as exc_info:
            await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=2).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=TypeAdapter(_StrictRoundTripOutput),
            )
        assert exc_info.value.actor == compute_isolated.name
        assert pool.slot_state_counts()["busy"] == 0
        assert pool.slot_state_counts()["idle"] == 1
        assert pool.slot_pids()[0] == child_pid

        # 2. End-to-end dispatch with wrong-shaped return and on_success registered.
        async with _dispatch_harness(settings=pool._settings, isolated_pool=pool) as harness:
            original_on_success = wrong_shape_isolated.on_success
            wrong_shape_isolated.on_success = lambda _row, _res: None
            try:
                outcome, row = await harness.run(wrong_shape_isolated, {"value": 1})
            finally:
                wrong_shape_isolated.on_success = original_on_success

        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "IsolatedResultValidationError"
        assert row.error_class != "PayloadValidationError"
        assert row.error_class != "IsolatedProcessCrashedError"
        assert pool.slot_state_counts()["busy"] == 0
        assert pool.slot_pids()[0] == child_pid

        # 3. Pool serves subsequent work immediately without blocking.
        follow_up = await asyncio.wait_for(
            pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=8).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            ),
            timeout=10.0,
        )
        assert isinstance(follow_up.typed_result, ComputeOutput)
        assert follow_up.typed_result.result == 16
        assert follow_up.typed_result.pid == child_pid


async def test_dispatch_forwards_stored_json_payload_without_model_dump_roundtrip() -> None:
    """Production dispatch forwards ``job_row.payload`` directly rather than
    re-dumping ``ctx_arg.payload``, preserving extra fields enqueued via
    ``JobsClient.enqueue`` as well as stored aliased JSON keys that a default
    ``model_dump_json(by_alias=False)`` round-trip would break."""
    async with (
        _open_pool(
            [extensible_payload_isolated, aliased_extra_payload_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness,
    ):
        # 1. Production-reachable path via JobsClient.enqueue() with extra="allow".
        harness.backend.register_actor(extensible_payload_isolated)
        client = JobsClient(harness.backend)
        handle = await client.enqueue(
            extensible_payload_isolated,
            ExtensibleInput.model_validate({"item": "widget", "region": "eu-west"}),
        )
        enqueued_row = await harness.backend.get(handle.job_id)
        assert enqueued_row is not None
        claimed_rows = await harness.backend.dispatch_batch(
            harness.worker_id, ["default"], 1, timedelta(seconds=60)
        )
        assert len(claimed_rows) == 1
        ext_outcome = await dispatch_one_job(
            backend=harness.backend,
            deps=harness.deps,
            job=claimed_rows[0],
            worker_id=harness.worker_id,
            registry=harness.registry,
            process_scope=harness.process_scope,
            thread_scope=harness.thread_scope,
            loop_scope=harness.loop_scope,
            actor_ref=cast("ActorRef[BaseModel, BaseModel | None]", extensible_payload_isolated),
            actor_config=extensible_payload_isolated.config,
            clock=SystemClock(),
            enqueuer=harness.enqueuer,
        )
        ext_row = await harness.backend.get(handle.job_id)
        assert ext_row is not None
        assert ext_outcome == "succeeded"
        assert ext_row.status == "succeeded"
        assert ext_row.result is not None
        assert ext_row.result["item"] == "widget"
        assert ext_row.result["extra"] == {"region": "eu-west"}
        assert ext_row.result["pid"] != os.getpid()

        # 2. Stored aliased JSON row (where default model_dump_json(by_alias=False)
        #    would emit "tenant_id" and fail child-side validation for alias "tenantId").
        alias_outcome, alias_row = await harness.run(
            aliased_extra_payload_isolated,
            {"tenantId": "acme-corp", "note": "ok", "source": "webhook"},
        )
        assert alias_outcome == "succeeded"
        assert alias_row.status == "succeeded"
        assert alias_row.result is not None
        assert alias_row.result["tenant_id"] == "acme-corp"
        assert alias_row.result["extra"] == {"source": "webhook"}
        assert alias_row.result["pid"] != os.getpid()


async def test_isolate_pool_unavailable_release_honours_deadline_arm_and_signals() -> None:
    """When ``mark_snoozed`` terminalises an ``IsolatedPoolUnavailableError`` release
    because the deferral crosses ``schedule_to_close``, the consumer emits all
    terminal-failure signals and reports ``"failed"`` (never ``"scheduled"``)."""
    backend = InMemoryBackend(clock=SystemClock())
    worker_id = new_uuid()
    now = SystemClock().now()
    job = JobRow(
        id=new_job_id(),
        actor=compute_isolated.name,
        queue="default",
        status="running",
        payload={"value": 3},
        payload_schema_ver=1,
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=now,
        created_at=now,
        started_at=now,
        schedule_to_close=now + timedelta(seconds=1),
        locked_by_worker=worker_id,
        claim_epoch=1,
    )
    backend._jobs[job.id] = job

    exhausted: list[tuple[JobRow, BaseException]] = []
    reported: list[tuple[JobRow, BaseException]] = []
    timeouts: list[tuple[str, str]] = []

    class _RecordingReporter:
        def report(self, row: JobRow, exc: BaseException) -> None:
            reported.append((row, exc))

    original_hook = compute_isolated.on_retry_exhausted
    compute_isolated.on_retry_exhausted = lambda r, e: exhausted.append((r, e))
    try:

        async def _fail_presend(_job: JobRow, _ctx: Any) -> object:
            raise IsolatedPoolUnavailableError("no isolated slot available")

        with (
            structlog.testing.capture_logs() as logs,
            patch(
                "taskq.worker._handlers.record_job_timeout",
                side_effect=lambda actor_name, *, kind: timeouts.append((actor_name, kind)),
            ),
        ):
            outcome = await consume_one_job(
                backend,
                job,
                worker_id,
                run_actor=_fail_presend,
                actor_config=compute_isolated.config,
                payload_type=compute_isolated.payload_type,
                clock=SystemClock(),
                error_reporter=_RecordingReporter(),
            )
    finally:
        compute_isolated.on_retry_exhausted = original_hook

    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed"
    assert row.error_class == "DeadlineExceeded"
    assert outcome == "failed"
    assert len(exhausted) == 1
    assert len(reported) == 1
    assert timeouts == [(compute_isolated.name, "schedule_to_close")]
    assert any(e.get("event") == "job-failed" for e in logs)


async def test_isolate_pool_unavailable_release_write_failure_returns_noop_and_disowns() -> None:
    """A failed release write (``mark_snoozed`` raising) disowns the job and
    returns ``"noop"`` instead of falsely reporting ``"scheduled"``."""
    backend = InMemoryBackend(clock=SystemClock())
    worker_id = new_uuid()
    job = _make_job(compute_isolated.name, {"value": 3}, worker_id=worker_id)
    backend._jobs[job.id] = job
    disowned: set[UUID] = set()
    fake_pool = _FakePool()
    deps = WorkerDeps(
        settings=_settings(),
        dispatcher_pool=cast("Any", fake_pool),
        heartbeat_pool=cast("Any", fake_pool),
        worker_pool=cast("Any", fake_pool),
        notify_conn=None,
        leader_conn=None,
        disowned_jobs=disowned,
    )

    async def _fail_write(*_a: Any, **_kw: Any) -> str:
        raise OSError("connection lost")

    async def _fail_presend(_job: JobRow, _ctx: Any) -> object:
        raise IsolatedPoolUnavailableError("no isolated slot available")

    with patch.object(backend, "mark_snoozed", side_effect=_fail_write):
        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            deps=deps,
            run_actor=_fail_presend,
            actor_config=compute_isolated.config,
            payload_type=compute_isolated.payload_type,
            clock=SystemClock(),
        )

    assert outcome == "noop"
    assert job.id in disowned


async def test_negative_retry_override_delay_warns_and_falls_back_without_crashing_child() -> None:
    """A child ``retry_classifier`` returning a ``model_construct``'d
    ``RetryOverride`` with a negative delay is rejected cleanly by the shared
    shape guard: parent logs ``retry-classifier-hook-invalid-return``, falls
    back to static ``RetryPolicy``, and keeps the child process healthy."""
    async with (
        _open_pool(
            [negative_delay_classifier_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness,
    ):
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        with structlog.testing.capture_logs() as logs:
            outcome, row = await harness.run(negative_delay_classifier_isolated, {"value": 1})

        assert outcome == "scheduled"
        assert row.status == "scheduled"
        assert row.error_class == "RuntimeError"
        assert pool.slot_pids()[0] == child_pid
        assert pool.slot_generations()[0] == 1
        invalid_events = [
            e for e in logs if e.get("event") == "retry-classifier-hook-invalid-return"
        ]
        assert len(invalid_events) == 1
        assert "delay must be >= 0" in str(invalid_events[0]["detail"])


async def test_builtin_non_retryable_exception_in_child_fails_immediately() -> None:
    """Built-in non-retryable exceptions (shared from ``BUILTIN_NON_RETRYABLE_EXCEPTIONS``)
    raised in an isolated child fail terminally on attempt 1 without retrying."""
    async with _open_pool(
        [control_and_error_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        async with _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness:
            outcome, row = await harness.run(
                control_and_error_isolated,
                ControlInput(action="rate_limit_cost", secret_text="negative").model_dump(
                    mode="json"
                ),
                attempt=1,
                max_attempts=5,
            )

        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "RateLimitCostError"


async def test_retry_classifier_receives_exact_job_attempt_across_ipc() -> None:
    """``job_row.attempt`` is forwarded truthfully to the child's ``retry_classifier``."""
    async with (
        _open_pool(
            [attempt_aware_classifier_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness,
    ):
        outcome_1, row_1 = await harness.run(
            attempt_aware_classifier_isolated, {"value": 1}, attempt=1, max_attempts=5
        )
        assert outcome_1 == "scheduled"
        assert row_1.status == "scheduled"

        outcome_2, row_2 = await harness.run(
            attempt_aware_classifier_isolated, {"value": 1}, attempt=2, max_attempts=5
        )
        assert outcome_2 == "failed"
        assert row_2.status == "failed"


async def test_dispatch_cancellation_registers_reap_task_on_ctx_and_tracked_handles(
    tmp_path: Path,
) -> None:
    """Cancelling an in-flight isolated dispatch attaches the kill-and-reap
    task to both ``ctx._sync_actor_task`` and the tracked-actor handle registry."""
    async with _open_pool(
        [spin_gil_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="0.2",
    ) as pool:
        marker = tmp_path / "dispatch_cancel.pid"
        active_jobs = ActiveJobRegistry()
        registered_handles: list[asyncio.Task[object]] = []
        observed_ctx_task: list[asyncio.Task[object] | None] = []

        from taskq.worker._watchdog import register_tracked_actor_handle as real_register

        def _spy_register(task: asyncio.Task[object]) -> None:
            registered_handles.append(task)
            real_register(task)

        async with _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness:
            job = _make_job(
                spin_gil_isolated.name,
                SpinInput(
                    duration_seconds=30.0, ignore_sigterm=True, marker_file=str(marker)
                ).model_dump(mode="json"),
                worker_id=harness.worker_id,
            )
            harness.backend._jobs[job.id] = job

            with patch("taskq.worker.dispatch.register_tracked_actor_handle", _spy_register):
                dispatch_task = asyncio.create_task(
                    dispatch_one_job(
                        backend=harness.backend,
                        deps=harness.deps,
                        job=job,
                        worker_id=harness.worker_id,
                        registry=harness.registry,
                        process_scope=harness.process_scope,
                        thread_scope=harness.thread_scope,
                        loop_scope=harness.loop_scope,
                        actor_ref=cast("ActorRef[BaseModel, BaseModel | None]", spin_gil_isolated),
                        actor_config=spin_gil_isolated.config,
                        clock=SystemClock(),
                        active_jobs=active_jobs,
                        enqueuer=harness.enqueuer,
                    )
                )
                try:
                    await wait_for_condition(
                        marker.exists, timeout=5.0, description="child to start spin"
                    )
                    entry = active_jobs.get(job.id)
                    assert entry is not None
                    dispatch_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await dispatch_task
                    observed_ctx_task.append(entry.ctx._sync_actor_task)
                finally:
                    if not dispatch_task.done():
                        dispatch_task.cancel()
                        with contextlib.suppress(BaseException):
                            await dispatch_task

        assert len(registered_handles) == 1, "reap task must register in tracked actor handles"
        assert observed_ctx_task == [registered_handles[0]], (
            "ctx._sync_actor_task must receive the exact registered reap task"
        )
        assert registered_handles[0].done()


async def test_persisted_result_encoding_matches_byte_for_byte_across_inprocess_and_isolated() -> (
    None
):
    """In-process ``_encode_result`` and isolated child encoding share one
    implementation and emit byte-identical output for ``BaseModel``, ``dict``,
    non-dict/non-model scalar/list (``None``), and exact-size results."""
    from taskq.worker._consumer import _encode_result

    async with _open_pool(
        [
            parity_model_isolated,
            parity_dict_isolated,
            parity_scalar_isolated,
            parity_list_isolated,
            oversized_result_isolated,
        ],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        cap = pool._settings.result_max_bytes

        # 1. BaseModel
        model_in = ComputeInput(value=7, label="parity")
        expected_model = _encode_result(
            ParityModelOutput(count=7, tags=["parity", "iso"], nested={"a": 7, "b": 8}), cap
        )
        iso_model = await pool.execute(
            actor_name=parity_model_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=model_in.model_dump_json(),
            result_max_bytes=cap,
        )
        assert iso_model.result_bytes == expected_model

        # 2. Raw dict
        expected_dict = _encode_result({"label": "parity", "value": 7, "items": [1, 2, 3]}, cap)
        iso_dict = await pool.execute(
            actor_name=parity_dict_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=model_in.model_dump_json(),
            result_max_bytes=cap,
        )
        assert iso_dict.result_bytes == expected_dict

        # 3. Non-dict / non-model scalar and list both encode to None
        assert _encode_result(21, cap) is None
        iso_scalar = await pool.execute(
            actor_name=parity_scalar_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=model_in.model_dump_json(),
            result_max_bytes=cap,
        )
        assert iso_scalar.result_bytes is None

        assert _encode_result([7, 8], cap) is None
        iso_list = await pool.execute(
            actor_name=parity_list_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=model_in.model_dump_json(),
            result_max_bytes=cap,
        )
        assert iso_list.result_bytes is None

        # 4. Exact-cap size result matches byte-for-byte
        exact_payload = OversizedInput(size_bytes=128)
        expected_exact = _encode_result(OversizedOutput(blob="A" * 128), 1024)
        assert expected_exact is not None
        iso_exact = await pool.execute(
            actor_name=oversized_result_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=exact_payload.model_dump_json(),
            result_max_bytes=len(expected_exact),
        )
        assert iso_exact.result_bytes == expected_exact
