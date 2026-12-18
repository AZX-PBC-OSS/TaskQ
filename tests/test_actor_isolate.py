"""Real-process pool lifecycle, IPC, and watchdog tests for isolated sync actors."""

from __future__ import annotations

import asyncio
import contextlib
import math
import os
import signal
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import patch

import pytest
import structlog.testing
from opentelemetry.metrics import CallbackOptions

from taskq import (
    IsolatedActorError,
    IsolatedPayloadTooLargeError,
    IsolatedProcessCrashedError,
    ReservationUnavailable,
)
from taskq._forkguard import install_fork_guard, take_parent_fork_event
from taskq._ids import new_job_id
from taskq._json import dumps as _json_dumps
from taskq.backend._protocol import JobRow
from taskq.obs._otel import _observe_isolate_pool_slots
from taskq.retry import Fail, JobRetryState, Retry, decide_after_failure
from taskq.testing.assertions import wait_for_condition
from taskq.worker._isolate import (
    FRAME_HEADER_STRUCT,
    IsolatedActorSpec,
    IsolatedPoolSaturatedError,
    IsolatedPoolUnavailableError,
    IsolatedProcessPool,
    _ProtocolViolationError,
    verify_isolated_actors_resolvable,
)
from taskq.worker._isolate_child import (
    MAX_HEADER_FRAME_BYTES,
    MAX_INBOUND_FRAME_BYTES,
    _bound_error_frame,
    actor_declaration_fingerprint,
    resolve_isolated_actor_ref,
)
from taskq.worker._result_encoding import encode_result
from taskq.worker._watchdog import (
    LoopLagWatchdog,
    LoopLiveness,
    _isolated_pgids,
    kill_all_isolated_pgids,
    unregister_isolated_pgid,
)
from tests._isolate_actors import (
    ComputeInput,
    ComputeOutput,
    ControlInput,
    DescendantHelperInput,
    FloodInput,
    ForkDescendantInput,
    LargeErrorInput,
    MemoryFootprintInput,
    MemoryFootprintOutput,
    OversizedInput,
    OversizedOutput,
    RowsInput,
    RowsOutput,
    SpinInput,
    SpinOutput,
    SurrogateInput,
    batch_payload_isolated,
    cancelled_with_surrogate,
    compute_isolated,
    control_and_error_isolated,
    crash_with_deny_classifier,
    escape_dense_result_isolated,
    flood_streams_isolated,
    fork_descendant_and_die_isolated,
    large_cancelled_isolated,
    large_error_isolated,
    large_reservation_isolated,
    large_system_exit_isolated,
    memory_footprint_isolated,
    oversized_result_isolated,
    quote_dense_result_isolated,
    reservation_unavailable_with_surrogate,
    spawn_descendant_and_sleep_isolated,
    spin_gil_isolated,
    system_exit_with_surrogate,
)
from tests._isolate_helpers import (
    ISOLATE_TEST_DSN as _DSN,
)
from tests._isolate_helpers import (
    dispatch_harness as _dispatch_harness,
)
from tests._isolate_helpers import (
    isolate_settings as _settings,
)
from tests._isolate_helpers import (
    isolate_subprocess_env as _isolate_subprocess_env,
)
from tests._isolate_helpers import (
    open_fd_count as _open_fd_count,
)
from tests._isolate_helpers import (
    open_isolated_pool as _open_pool,
)
from tests._isolate_helpers import (
    pid_is_gone as _pid_is_gone,
)


@pytest.mark.load_sensitive  # Why: asserts real wall-clock 250ms loop-lag budget and >=20 sibling ticks over 1.5s; CI runs load_sensitive serially.
async def test_sustained_gil_spin_keeps_parent_loop_and_watchdog_healthy() -> None:
    install_fork_guard()
    take_parent_fork_event()

    async with _open_pool(
        [spin_gil_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    ) as pool:
        liveness = LoopLiveness()
        liveness.tick("heartbeat", period=0.2)
        lag_warnings: list[float] = []
        watchdog = LoopLagWatchdog(
            asyncio.get_running_loop(),
            liveness,
            budget=1.0,
            warn_budget=0.25,
            startup_grace=0.0,
            poll_interval=0.05,
            enabled=True,
        )
        orig_warn = watchdog._warn

        def _capture_warn(lag: float) -> None:
            lag_warnings.append(lag)
            orig_warn(lag)

        watchdog._warn = _capture_warn  # type: ignore[method-assign]
        watchdog.start()

        sibling_ticks = 0
        heartbeat_ticks = 0
        done = asyncio.Event()

        async def _sibling_loop() -> None:
            nonlocal sibling_ticks
            while not done.is_set():
                sibling_ticks += 1
                await asyncio.sleep(0.02)

        async def _heartbeat_loop() -> None:
            nonlocal heartbeat_ticks
            while not done.is_set():
                liveness.tick("heartbeat", period=0.2)
                heartbeat_ticks += 1
                await asyncio.sleep(0.1)

        sibling_task = asyncio.create_task(_sibling_loop())
        hb_task = asyncio.create_task(_heartbeat_loop())
        try:
            res = await pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(duration_seconds=1.5).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=spin_gil_isolated.result_adapter,
            )
            done.set()
            await asyncio.gather(sibling_task, hb_task)
        finally:
            done.set()
            watchdog.stop()

    assert res.result_bytes is not None
    out = spin_gil_isolated.result_adapter.validate_json(res.result_bytes)
    assert out is not None
    assert out.pid != os.getpid()
    assert out.iterations > 0
    assert lag_warnings == [], f"unexpected event-loop lag warnings: {lag_warnings}"
    assert sibling_ticks >= 20, f"parent event loop stalled (only {sibling_ticks} sibling ticks)"
    assert heartbeat_ticks >= 5
    assert take_parent_fork_event() is None


@pytest.mark.load_sensitive  # Why: uses 350ms start_to_close and 150ms kill grace across real child processes; CI runs load_sensitive serially.
async def test_two_slot_start_to_close_kills_offender_and_preserves_sibling(
    tmp_path: Path,
) -> None:
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_KILL_GRACE="0.15",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    )
    specs = verify_isolated_actors_resolvable(
        {spin_gil_isolated.name: spin_gil_isolated, compute_isolated.name: compute_isolated}
    )
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()

    initial_pids = set(pool.slot_pids().values())
    assert len(initial_pids) == 2 and None not in initial_pids

    marker_a = tmp_path / "job_a.pid"
    task_a: asyncio.Task[tuple[str, JobRow]] | None = None
    try:
        async with _dispatch_harness(settings=settings, isolated_pool=pool) as harness:
            task_a = asyncio.create_task(
                harness.run(
                    spin_gil_isolated,
                    SpinInput(
                        duration_seconds=30.0, ignore_sigterm=True, marker_file=str(marker_a)
                    ).model_dump(mode="json"),
                    start_to_close=timedelta(milliseconds=350),
                )
            )
            await wait_for_condition(
                marker_a.exists, timeout=5.0, description="Job A to start in child"
            )
            killed_pid = int(marker_a.read_text(encoding="utf-8").strip())
            assert killed_pid in initial_pids

            outcome_b, row_b = await harness.run(
                compute_isolated, {"value": 21, "label": "sibling"}
            )
            assert outcome_b == "succeeded"
            assert row_b.status == "succeeded"
            out_b = ComputeOutput.model_validate(row_b.result)
            assert out_b.result == 42
            assert out_b.pid in initial_pids and out_b.pid != killed_pid

            outcome_a, _row_a = await task_a
            assert outcome_a == "scheduled"
            assert _pid_is_gone(killed_pid), f"killed child PID {killed_pid} was not reaped"

            await wait_for_condition(
                lambda: all(p is not None for p in pool.slot_pids().values()),
                timeout=10.0,
                description="replacement slot respawn",
            )
            new_pids = set(pool.slot_pids().values())
            assert out_b.pid in new_pids, "sibling slot PID should remain untouched"
            assert killed_pid not in new_pids
            assert len(new_pids) == 2

            res_c = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=9, label="after-kill").model_dump_json(),
                result_max_bytes=settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res_c.typed_result, ComputeOutput)
            assert res_c.typed_result.result == 18
    finally:
        if task_a is not None and not task_a.done():
            task_a.cancel()
            with contextlib.suppress(BaseException):
                await task_a
        await pool.close()


async def test_forced_cancellation_escalates_sigterm_to_sigkill_and_reaps(tmp_path: Path) -> None:
    async with _open_pool(
        [spin_gil_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_KILL_GRACE="0.15",
    ) as pool:
        marker = tmp_path / "cancel_target.pid"
        reap_tasks: list[asyncio.Task[object]] = []
        task: asyncio.Task[Any] | None = None
        try:
            task = asyncio.create_task(
                pool.execute(
                    actor_name=spin_gil_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=SpinInput(
                        duration_seconds=30.0, ignore_sigterm=True, marker_file=str(marker)
                    ).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                    on_reap_task=reap_tasks.append,
                )
            )
            await wait_for_condition(
                marker.exists, timeout=5.0, description="child to trap SIGTERM"
            )
            target_pid = int(marker.read_text(encoding="utf-8").strip())

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert len(reap_tasks) == 1
            assert reap_tasks[0].done(), "reap task must finish before execute() unwinds"
            assert _pid_is_gone(target_pid), f"cancelled child PID {target_pid} was not reaped"
        finally:
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task


async def test_cancel_while_drain_paused_kills_child_and_prevents_fence_mismatch(
    tmp_path: Path,
) -> None:
    """Deterministic paused-drain cancellation kills/replaces the slot generation
    so the subsequent dispatch runs on a clean child with no fence mismatch."""

    class _PausedDrainWriter:
        def __init__(self, real: Any, paused: asyncio.Event, release: asyncio.Event) -> None:
            self._real = real
            self._paused = paused
            self._release = release

        def __getattr__(self, name: str) -> Any:
            return getattr(self._real, name)

        def write(self, data: bytes) -> None:
            self._real.write(data)

        async def drain(self) -> None:
            await self._real.drain()
            self._paused.set()
            await self._release.wait()

    async with _open_pool(
        [spin_gil_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="0.15",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    ) as pool:
        slot = pool._slots[0]
        assert slot.writer is not None
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        paused = asyncio.Event()
        release = asyncio.Event()
        slot.writer = cast("Any", _PausedDrainWriter(slot.writer, paused, release))

        marker = tmp_path / "abandoned.pid"
        task = asyncio.create_task(
            pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(
                    duration_seconds=2.0, marker_file=str(marker)
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        try:
            await asyncio.wait_for(paused.wait(), timeout=5.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert _pid_is_gone(child_pid), "child must be killed and reaped on post-write cancel"

            release.set()
            next_res = await asyncio.wait_for(
                pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ComputeInput(value=3).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                    result_adapter=compute_isolated.result_adapter,
                ),
                timeout=10.0,
            )
            assert isinstance(next_res.typed_result, ComputeOutput)
            assert next_res.typed_result.result == 6
            assert next_res.typed_result.pid != child_pid
        finally:
            release.set()
            if not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task


async def test_mid_flight_sigkill_logs_scrubbed_stderr_and_bypasses_retry_classifier() -> None:
    async with _open_pool(
        [crash_with_deny_classifier, compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    ) as pool:
        secret_token = "postgresql://admin:SuperSecretPass123@db.internal:5432/prod"
        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(IsolatedProcessCrashedError) as exc_info,
        ):
            await pool.execute(
                actor_name=crash_with_deny_classifier.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ControlInput(
                    action="sigkill", secret_text=secret_token
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )

        crash_exc = exc_info.value
        assert crash_exc.returncode == -signal.SIGKILL
        assert crash_exc.signal_name == "SIGKILL"
        assert "SuperSecretPass123" not in crash_exc.stderr_tail
        assert "crash stderr token" in crash_exc.stderr_tail

        crash_logs = [e for e in logs if e.get("event") == "isolated-worker-crashed"]
        assert len(crash_logs) == 1
        assert crash_logs[0]["signal"] == "SIGKILL"
        assert crash_logs[0]["returncode"] == -signal.SIGKILL
        assert "SuperSecretPass123" not in str(crash_logs[0]["stderr_tail"])

        transient_state = JobRetryState(
            attempt=1,
            max_attempts=3,
            retry_kind="transient",
            schedule_to_close=None,
            start_to_close=None,
        )
        decision_transient = decide_after_failure(
            crash_with_deny_classifier.config, crash_exc, transient_state
        )
        assert isinstance(decision_transient, Retry)

        non_retryable_state = JobRetryState(
            attempt=1,
            max_attempts=3,
            retry_kind="non_retryable",
            schedule_to_close=None,
            start_to_close=None,
        )
        decision_non_retryable = decide_after_failure(
            crash_with_deny_classifier.config, crash_exc, non_retryable_state
        )
        assert isinstance(decision_non_retryable, Fail)
        assert decision_non_retryable.error_class == "IsolatedProcessCrashedError"

        await wait_for_condition(
            lambda: all(p is not None for p in pool.slot_pids().values()),
            timeout=10.0,
            description="crashed slot to respawn",
        )
        ok_res = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=11).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(ok_res.typed_result, ComputeOutput)
        assert ok_res.typed_result.result == 22


async def test_pre_send_dead_slot_recovers_transparently_and_emits_crash_signal() -> None:
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        old_pid = pool.slot_pids()[0]
        assert old_pid is not None
        os.kill(old_pid, signal.SIGKILL)
        proc = pool._slots[0].proc
        assert proc is not None
        await proc.wait()

        recorded_signals: list[str] = []
        with (
            structlog.testing.capture_logs() as logs,
            patch(
                "taskq.worker._isolate.record_isolate_process_crash",
                side_effect=lambda *, signal: recorded_signals.append(signal),
            ),
        ):
            res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=15).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )

        assert isinstance(res.typed_result, ComputeOutput)
        assert res.typed_result.result == 30
        assert res.typed_result.pid != old_pid
        assert recorded_signals == ["SIGKILL"]
        crash_logs = [e for e in logs if e.get("event") == "isolated-worker-crashed"]
        assert len(crash_logs) == 1
        assert crash_logs[0]["reason"] == "dead_before_send"
        assert crash_logs[0]["returncode"] == -signal.SIGKILL
        assert crash_logs[0]["signal"] == "SIGKILL"


async def test_in_flight_child_death_detected_when_descendant_spawned_with_close_fds_false(
    tmp_path: Path,
) -> None:
    """IPC pipe FDs are marked non-inheritable immediately on child startup, so
    a descendant spawned with ``close_fds=False`` cannot hold the response pipe
    open and suppress EOF if the child is SIGKILLed mid-flight."""
    marker = tmp_path / "helper.started"
    async with _open_pool(
        [spawn_descendant_and_sleep_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        attempt = asyncio.create_task(
            pool.execute(
                actor_name=spawn_descendant_and_sleep_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=DescendantHelperInput(marker_path=str(marker)).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        try:
            await wait_for_condition(
                marker.exists,
                timeout=10.0,
                description="isolated child to spawn descendant helper",
            )
            os.kill(child_pid, signal.SIGKILL)
            with pytest.raises(IsolatedProcessCrashedError):
                await asyncio.wait_for(attempt, timeout=10.0)
        finally:
            if not attempt.done():
                attempt.cancel()
                with contextlib.suppress(BaseException):
                    await attempt


@pytest.mark.parametrize(
    ("cap_bytes", "quote_rows", "escape_chars"),
    [
        (65_536, 7_000, 30_000),
        (1_048_576, 102_100, 400_000),
    ],
    ids=["default_64kib_cap", "raised_1mib_cap"],
)
async def test_quote_and_escape_dense_results_under_cap_succeed(
    cap_bytes: int,
    quote_rows: int,
    escape_chars: int,
) -> None:
    """Results under ``result_max_bytes`` succeed even when dense with JSON
    quotes/escapes because result bytes travel as a raw binary attachment."""
    expected_quote_len = len(_json_dumps({"rows": [f"r{i}" for i in range(quote_rows)]}))
    assert expected_quote_len <= cap_bytes
    expected_escape_len = len(OversizedOutput(blob='"' * escape_chars).model_dump_json().encode())
    assert expected_escape_len <= cap_bytes

    async with _open_pool(
        [quote_dense_result_isolated, escape_dense_result_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_RESULT_MAX_BYTES=str(cap_bytes),
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    ) as pool:
        quote_res = await pool.execute(
            actor_name=quote_dense_result_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=RowsInput(rows=quote_rows).model_dump_json(),
            result_max_bytes=cap_bytes,
            result_adapter=quote_dense_result_isolated.result_adapter,
        )
        assert quote_res.result_bytes is not None
        assert len(quote_res.result_bytes) == expected_quote_len
        assert isinstance(quote_res.typed_result, RowsOutput)
        assert len(quote_res.typed_result.rows) == quote_rows

        escape_res = await pool.execute(
            actor_name=escape_dense_result_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=OversizedInput(size_bytes=escape_chars).model_dump_json(),
            result_max_bytes=cap_bytes,
            result_adapter=escape_dense_result_isolated.result_adapter,
        )
        assert escape_res.result_bytes is not None
        assert len(escape_res.result_bytes) == expected_escape_len
        assert isinstance(escape_res.typed_result, OversizedOutput)
        assert len(escape_res.typed_result.blob) == escape_chars


async def test_acquire_slot_times_out_cleanly_even_if_slot_started_busy() -> None:
    """Every acquire attempt enforces one bounded deadline, distinguishing
    normal healthy-slot saturation (``IsolatedPoolSaturatedError``) from
    broken/respawning unavailability (``IsolatedPoolUnavailableError``)."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    ) as pool:
        # 1. Healthy busy slot -> normal pool saturation.
        busy_slot = await pool._acquire_slot()
        assert busy_slot.state == "busy"
        pool._startup_timeout = 0.25

        wait_samples: list[float] = []
        with (
            structlog.testing.capture_logs() as logs,
            patch(
                "taskq.worker._isolate.record_isolate_slot_wait",
                side_effect=wait_samples.append,
            ),
        ):
            waiter = asyncio.create_task(pool._acquire_slot())
            with pytest.raises(IsolatedPoolSaturatedError, match="remained busy"):
                await asyncio.wait_for(waiter, timeout=2.0)

        assert len(wait_samples) == 1
        assert wait_samples[0] >= 0.2
        timeout_logs = [e for e in logs if e.get("event") == "isolated-slot-acquire-timeout"]
        assert len(timeout_logs) == 1
        assert timeout_logs[0]["reason"] == "saturated"

        # 2. Broken/respawning slot -> pool unavailability.
        async def _broken_spawn(_slot: Any) -> None:
            raise RuntimeError("spawn broken")

        pool._spawn_slot_locked = _broken_spawn  # type: ignore[method-assign]
        pool._schedule_respawn(busy_slot, with_backoff=False)
        with structlog.testing.capture_logs() as unavail_logs:
            waiter_unavail = asyncio.create_task(pool._acquire_slot())
            with pytest.raises(IsolatedPoolUnavailableError, match="no healthy isolated worker"):
                await asyncio.wait_for(waiter_unavail, timeout=2.0)

        unavail_timeout_logs = [
            e for e in unavail_logs if e.get("event") == "isolated-slot-acquire-timeout"
        ]
        assert len(unavail_timeout_logs) == 1
        assert unavail_timeout_logs[0]["reason"] == "unavailable"


async def test_persistent_respawn_failures_escalate_to_error_log() -> None:
    """Repeated respawn failures increment consecutive_failures and escalate from
    warning to error log level once the threshold is reached."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    ) as pool:
        slot = await pool._acquire_slot()

        async def _always_fail_spawn(_slot: Any) -> None:
            raise RuntimeError("spawn broken")

        pool._spawn_slot_locked = _always_fail_spawn  # type: ignore[method-assign]
        with structlog.testing.capture_logs() as logs:
            pool._schedule_respawn(slot, with_backoff=False)
            await wait_for_condition(
                lambda: slot.consecutive_failures >= 3,
                timeout=5.0,
                description="respawn loop to reach error escalation threshold",
            )

        escalated = [
            e
            for e in logs
            if e.get("event") == "isolated-worker-respawn-failed" and e.get("log_level") == "error"
        ]
        assert escalated, "persistent respawn failures must escalate to error log level"


async def test_respawn_reaps_existing_child_and_unregisters_old_pgid() -> None:
    """Scheduling respawn on a slot that still holds a live child reaps the old
    generation and unregisters its pgid before spawning the replacement."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        slot = await pool._acquire_slot()
        old_pid = slot.proc.pid if slot.proc is not None else None
        old_pgid = slot.pgid
        assert old_pid is not None and old_pgid is not None
        assert old_pgid in _isolated_pgids

        pool._schedule_respawn(slot, with_backoff=False)
        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != old_pid,
            timeout=10.0,
            description="respawn to replace live child",
        )
        assert _pid_is_gone(old_pid)
        assert old_pgid not in _isolated_pgids
        assert slot.pgid is not None and slot.pgid in _isolated_pgids


async def test_close_inspects_per_slot_failures_and_emits_degraded_event() -> None:
    """If closing one slot raises, sibling slots still close cleanly, the failed
    slot is logged with cause, and ``isolated-pool-close-degraded`` is emitted."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    ) as pool:
        pid0 = pool.slot_pids()[0]
        pid1 = pool.slot_pids()[1]
        assert pid0 is not None and pid1 is not None

        orig_terminate = pool._terminate_slot_locked

        async def _flaky_terminate(slot: Any, **kwargs: Any) -> int | None:
            rc = await orig_terminate(slot, **kwargs)
            if slot.slot_id == 0:
                raise OSError("synthetic teardown failure postgresql://u:SecretClosePass@h/db")
            return rc

        pool._terminate_slot_locked = _flaky_terminate  # type: ignore[method-assign]
        with structlog.testing.capture_logs() as logs:
            await pool.close()

        assert _pid_is_gone(pid0)
        assert _pid_is_gone(pid1)
        slot_fail_logs = [e for e in logs if e.get("event") == "isolated-pool-slot-close-failed"]
        assert len(slot_fail_logs) == 1
        assert slot_fail_logs[0]["slot_id"] == 0
        assert slot_fail_logs[0]["error_type"] == "OSError"
        assert "SecretClosePass" not in str(slot_fail_logs[0]["error"])
        degraded_logs = [e for e in logs if e.get("event") == "isolated-pool-close-degraded"]
        assert len(degraded_logs) == 1
        assert degraded_logs[0]["failed_slots"] == [0]
        assert not [e for e in logs if e.get("event") == "isolated-pool-closed"]


@pytest.mark.load_sensitive  # Why: asserts close() cuts off a 5s stalled slot within a 0.6s synthetic close envelope; CI runs load_sensitive serially.
async def test_close_timeout_fallback_reaps_all_slots_concurrently() -> None:
    """When ``close_budget`` expires, forced-kill reaping runs concurrently
    across all slots within a single bounded step."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_KILL_GRACE="0.1",
    ) as pool:
        pids = [p for p in pool.slot_pids().values() if p is not None]
        assert len(pids) == 2

        async def _slow_terminate(_slot: Any, **_kwargs: Any) -> int | None:
            await asyncio.sleep(5.0)
            return None

        pool._terminate_slot_locked = _slow_terminate  # type: ignore[method-assign]
        with (
            patch("taskq.worker._isolate.isolated_pool_close_timeout", return_value=0.6),
            structlog.testing.capture_logs() as logs,
        ):
            t0 = time.monotonic()
            await pool.close()
            elapsed = time.monotonic() - t0

        assert elapsed < 2.5, (
            f"fallback cleanup must cut off the 5s stalled slot inside the close envelope: {elapsed:.2f}s"
        )
        for pid in pids:
            assert _pid_is_gone(pid)
        assert any(e.get("event") == "isolated-pool-close-timeout-force-killing" for e in logs)


async def test_pool_slots_gauge_reports_live_counts_and_clears_on_close() -> None:
    opts = CallbackOptions()
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    ) as pool:
        obs_open = {
            obs.attributes["state"]: obs.value
            for obs in _observe_isolate_pool_slots(opts)
            if obs.attributes is not None
        }
        assert obs_open["idle"] == 2
        assert obs_open["busy"] == 0

        slot = await pool._acquire_slot()
        obs_busy = {
            obs.attributes["state"]: obs.value
            for obs in _observe_isolate_pool_slots(opts)
            if obs.attributes is not None
        }
        assert obs_busy["idle"] == 1
        assert obs_busy["busy"] == 1
        pool._release_unstarted_slot(slot)

    assert list(_observe_isolate_pool_slots(opts)) == []


async def test_max_tasks_per_child_recycling_replaces_pid() -> None:
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="2",
    ) as pool:
        pid1 = pool.slot_pids()[0]
        assert pid1 is not None
        for i in range(2):
            res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=i).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.pid == pid1

        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != pid1,
            timeout=10.0,
            description="slot to recycle after max_tasks_per_child",
        )
        pid2 = pool.slot_pids()[0]
        assert pid2 is not None and pid2 != pid1
        assert _pid_is_gone(pid1)
        assert pool.slot_generations()[0] == 2


async def test_max_memory_mb_recycling_replaces_pid() -> None:
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="1000",
        TASKQ_ISOLATE_MAX_MEMORY_MB="1",
    ) as pool:
        pid1 = pool.slot_pids()[0]
        assert pid1 is not None
        await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=1).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
        )
        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != pid1,
            timeout=10.0,
            description="slot to recycle after exceeding max_memory_mb",
        )
        assert _pid_is_gone(pid1)


async def test_stdout_stderr_flood_never_deadlocks_and_stays_bounded() -> None:
    async with _open_pool(
        [flood_streams_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        res = await asyncio.wait_for(
            pool.execute(
                actor_name=flood_streams_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=FloodInput(bytes_per_stream=256 * 1024).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=flood_streams_isolated.result_adapter,
            ),
            timeout=10.0,
        )
        assert res.result_bytes is not None
        out = flood_streams_isolated.result_adapter.validate_json(res.result_bytes)
        assert out is not None and out.written == 256 * 1024
        assert len(pool._slots[0].stderr_ring.tail_text()) <= 8192


async def test_fence_mismatch_and_oversized_frame_fail_closed() -> None:
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        # 1. Fence mismatch: inject a response with wrong request_id.
        slot = pool._slots[0]
        old_pid = slot.proc.pid if slot.proc is not None else None
        assert old_pid is not None

        async def _forged_read(
            _s: Any, *, max_result_bytes: int | None = None
        ) -> tuple[dict[str, object], bytes | None]:
            del max_result_bytes
            return (
                {
                    "op": "ok",
                    "slot_id": _s.slot_id,
                    "generation": _s.generation,
                    "request_id": "forged-request-id",
                    "result_len": None,
                },
                None,
            )

        orig_read = pool._read_frame
        pool._read_frame = _forged_read  # type: ignore[method-assign]
        try:
            with pytest.raises(IsolatedProcessCrashedError) as exc_info:
                await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ComputeInput(value=1).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            assert exc_info.value.reason == "fence_mismatch"
            assert _pid_is_gone(old_pid)
        finally:
            pool._read_frame = orig_read  # type: ignore[method-assign]

        await wait_for_condition(
            lambda: (
                pool.slot_pids()[0] is not None
                and pool.slot_pids()[0] != old_pid
                and pool._slots[0].state == "idle"
                and pool.slot_state_counts().get("idle", 0) >= 1
            ),
            timeout=10.0,
            description="replacement slot idle after fence violation",
        )

        # 2. Oversized inbound header frame fails closed BEFORE reading body.
        oversized_reader = asyncio.StreamReader()
        oversized_reader.feed_data(FRAME_HEADER_STRUCT.pack(pool._max_header_frame_bytes + 1))
        slot = pool._slots[0]
        pid_before_cap = slot.proc.pid if slot.proc is not None else None
        assert pid_before_cap is not None
        slot.reader = oversized_reader
        with pytest.raises(IsolatedProcessCrashedError) as cap_exc:
            await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=2).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert cap_exc.value.reason == "frame_too_large"
        assert _pid_is_gone(pid_before_cap)

        await wait_for_condition(
            lambda: (
                pool.slot_pids()[0] is not None
                and pool.slot_pids()[0] != pid_before_cap
                and pool._slots[0].state == "idle"
                and pool.slot_state_counts().get("idle", 0) >= 1
            ),
            timeout=10.0,
            description="replacement slot idle after header-cap violation",
        )

        # 3. Oversized inbound result attachment (result_len = cap + 1) fails
        #    closed BEFORE attempting to read the attachment bytes.
        result_cap = pool._settings.result_max_bytes
        slot = pool._slots[0]
        pid_before_result_cap = slot.proc.pid if slot.proc is not None else None
        assert pid_before_result_cap is not None
        header_body = _json_dumps(
            {
                "op": "ok",
                "slot_id": slot.slot_id,
                "generation": slot.generation,
                "request_id": "ignored-before-fence",
                "result_len": result_cap + 1,
            }
        )
        oversized_result_reader = asyncio.StreamReader()
        oversized_result_reader.feed_data(FRAME_HEADER_STRUCT.pack(len(header_body)) + header_body)
        slot.reader = oversized_result_reader
        with pytest.raises(IsolatedProcessCrashedError) as result_cap_exc:
            await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=3).model_dump_json(),
                result_max_bytes=result_cap,
            )
        assert result_cap_exc.value.reason == "frame_too_large"
        assert _pid_is_gone(pid_before_result_cap)


async def test_zero_orphan_pids_and_zero_fd_leaks_across_open_close_cycles() -> None:
    # Warm up once to stabilize interpreter caches, then measure FD baseline.
    async with _open_pool(
        [compute_isolated], TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="2"
    ):
        pass

    baseline_fds = _open_fd_count()
    for _ in range(3):
        pids: list[int] = []
        async with _open_pool(
            [compute_isolated], TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="2"
        ) as pool:
            pids = [p for p in pool.slot_pids().values() if p is not None]
            assert len(pids) == 2
            res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=4).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.result == 8
        for pid in pids:
            assert _pid_is_gone(pid), f"child PID {pid} survived pool.close()"

    if baseline_fds >= 0:
        after_fds = _open_fd_count()
        assert after_fds <= baseline_fds + 2, (
            f"FD leak detected across open/close cycles: before={baseline_fds}, after={after_fds}"
        )


async def test_kill_all_isolated_pgids_terminates_live_children() -> None:
    async with _open_pool(
        [compute_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        pid = pool.slot_pids()[0]
        assert pid is not None
        kill_all_isolated_pgids()
        proc = pool._slots[0].proc
        assert proc is not None
        rc = await asyncio.wait_for(proc.wait(), timeout=5.0)
        assert rc == -signal.SIGKILL
        assert _pid_is_gone(pid)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="Linux-only PR_SET_PDEATHSIG kernel feature",
)
def test_linux_pdeathsig_kills_child_when_parent_sigkilled(tmp_path: Path) -> None:
    child_pid_file = tmp_path / "child.pid"
    parent_script = f"""
import asyncio, os
from taskq.settings import WorkerSettings
from taskq.worker._isolate import IsolatedProcessPool, verify_isolated_actors_resolvable
from tests._isolate_actors import compute_isolated

async def main() -> None:
    s = WorkerSettings.load_from_dict({{
        "TASKQ_PG_DSN": "{_DSN}",
        "TASKQ_MAX_CONCURRENCY": "1",
        "TASKQ_ISOLATE_POOL_SIZE": "1",
    }})
    specs = verify_isolated_actors_resolvable({{compute_isolated.name: compute_isolated}})
    pool = IsolatedProcessPool(specs=specs, settings=s)
    await pool.open()
    pid = pool.slot_pids()[0]
    with open({str(child_pid_file)!r}, "w", encoding="utf-8") as fh:
        fh.write(str(pid))
    await asyncio.Event().wait()

asyncio.run(main())
"""
    parent = subprocess.Popen(  # noqa: S603  # Why: fixed literal argv invoking current Python interpreter for Linux PDEATHSIG test.
        [sys.executable, "-c", parent_script],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env=_isolate_subprocess_env(),
    )
    try:
        deadline = time.monotonic() + 15.0
        while not child_pid_file.exists() and time.monotonic() < deadline:
            assert parent.poll() is None, "parent exited unexpectedly"
            time.sleep(0.05)
        assert child_pid_file.exists(), "child PID file never written"
        child_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
        assert not _pid_is_gone(child_pid)

        parent.kill()
        parent.wait(timeout=5.0)

        reap_deadline = time.monotonic() + 5.0
        while not _pid_is_gone(child_pid) and time.monotonic() < reap_deadline:
            time.sleep(0.05)
        assert _pid_is_gone(child_pid), f"child PID {child_pid} survived parent SIGKILL"
    finally:
        with contextlib.suppress(OSError):
            parent.kill()
        with contextlib.suppress(Exception):
            parent.wait(timeout=2.0)


async def test_large_actor_error_frame_is_bounded_and_preserves_child() -> None:
    """A 600 KiB newline-dense actor error (which expands > 1 MiB under JSON
    escaping) is bounded inside the shared header frame cap so the child stays
    alive and both pool execution and dispatch record the real ``ValueError``."""
    async with _open_pool(
        [large_error_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        payload_dict = LargeErrorInput(message="\n" * 600_000).model_dump(mode="json")

        with pytest.raises(IsolatedActorError) as exc_info:
            await pool.execute(
                actor_name=large_error_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=_json_dumps(payload_dict).decode("utf-8"),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert exc_info.value.remote_error_class == "ValueError"
        assert "... [truncated]" in exc_info.value.remote_error_traceback
        assert pool.slot_pids()[0] == child_pid, "bounded error frame must not kill healthy child"

        async with _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness:
            outcome, row = await harness.run(large_error_isolated, payload_dict)

        assert outcome == "scheduled"
        assert row.status == "scheduled"
        assert row.error_class == "ValueError"
        assert pool.slot_pids()[0] == child_pid


async def test_oversized_system_exit_code_is_bounded_and_preserves_child() -> None:
    """A >1 MiB string ``SystemExit.code`` is bounded by ``_bound_error_frame``
    inside ``MAX_HEADER_FRAME_BYTES`` and delivered as ``IsolatedActorError``
    without crashing or respawning the healthy child process."""
    huge_code = "Q" * 3_000_000
    bounded = _bound_error_frame(
        {
            "op": "error",
            "slot_id": 0,
            "generation": 1,
            "request_id": "req-1",
            "error_class": "SystemExit",
            "fail_error_class": "SystemExit",
            "error_message": huge_code,
            "error_traceback": huge_code,
            "is_non_retryable": False,
            "override_kind": None,
            "override_delay_seconds": None,
            "classifier_warnings": None,
            "is_system_exit": True,
            "exit_code": huge_code,
            "rss_bytes": 1024,
        }
    )
    assert len(_json_dumps(bounded)) <= MAX_HEADER_FRAME_BYTES
    assert isinstance(bounded["exit_code"], str)
    assert "... [truncated]" in bounded["exit_code"]

    async with _open_pool(
        [large_system_exit_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        with pytest.raises(IsolatedActorError) as exc_info:
            await pool.execute(
                actor_name=large_system_exit_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=LargeErrorInput(message=huge_code).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert exc_info.value.remote_error_class == "SystemExit"
        assert exc_info.value.is_system_exit is True
        assert isinstance(exc_info.value.exit_code, str)
        assert "... [truncated]" in exc_info.value.exit_code
        assert pool.slot_pids()[0] == child_pid

        follow_up = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=5).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(follow_up.typed_result, ComputeOutput)
        assert follow_up.typed_result.pid == child_pid


async def test_oversized_inbound_request_frame_fails_non_retryably_without_crashing_child() -> None:
    """Parent enforces the shared 64 MiB inbound request frame cap BEFORE
    writing to the pipe, failing the job non-retryably as
    ``IsolatedPayloadTooLargeError`` with zero child crashes or respawns."""
    assert MAX_INBOUND_FRAME_BYTES == 64 * 1024 * 1024

    async with (
        _open_pool(
            [compute_isolated],
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
        ) as pool,
        _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness,
    ):
        assert pool._max_inbound_frame_bytes == MAX_INBOUND_FRAME_BYTES
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        # Lower only the instance cap seam so the test exercises the exact
        # pre-write enforcement path without allocating 68 MiB in memory.
        pool._max_inbound_frame_bytes = 2048
        with pytest.raises(IsolatedPayloadTooLargeError) as direct_exc:
            await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=1, label="X" * 4096).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert direct_exc.value.limit_bytes == 2048
        assert direct_exc.value.actual_bytes > 2048
        assert direct_exc.value.actor == compute_isolated.name
        assert pool.slot_pids()[0] == child_pid
        assert pool.slot_state_counts()["idle"] == 1

        crashes: list[str] = []
        with (
            structlog.testing.capture_logs() as logs,
            patch(
                "taskq.worker._isolate.record_isolate_process_crash",
                side_effect=lambda *, signal: crashes.append(signal),
            ),
        ):
            outcome, row = await harness.run(
                compute_isolated,
                {"value": 1, "label": "X" * 4096},
                attempt=1,
                max_attempts=5,
            )

        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "IsolatedPayloadTooLargeError"
        assert row.attempt == 1
        assert crashes == []
        assert not any(
            e.get("event") in ("isolated-worker-crashed", "isolate-pool-unavailable-release")
            for e in logs
        )
        assert pool.slot_pids()[0] == child_pid
        assert pool.slot_generations()[0] == 1
        assert pool.slot_state_counts()["idle"] == 1

        # Next normal job succeeds immediately on the untouched child.
        ok_outcome, ok_row = await harness.run(compute_isolated, {"value": 6, "label": "ok"})
        assert ok_outcome == "succeeded"
        assert ComputeOutput.model_validate(ok_row.result).pid == child_pid


async def test_oversized_child_validation_error_stays_non_retryable_actor_error() -> None:
    """An oversized child-side ``PayloadValidationError`` (20,000 invalid batch
    items) is bounded inside the header frame cap and surfaces as a non-retryable
    ``IsolatedActorError`` without killing the child process."""
    malformed_json = _json_dumps({"items": [{"id": "x", "name": 1} for _ in range(20_000)]}).decode(
        "utf-8"
    )
    async with _open_pool(
        [batch_payload_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        with pytest.raises(IsolatedActorError) as exc_info:
            await pool.execute(
                actor_name=batch_payload_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=malformed_json,
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert exc_info.value.remote_error_class == "PayloadValidationError"
        assert exc_info.value.is_non_retryable is True
        assert "... [truncated]" in exc_info.value.remote_error_traceback
        assert pool.slot_pids()[0] == child_pid


async def test_crash_stderr_tail_excludes_prior_successful_task_output() -> None:
    """Clearing ``stderr_ring`` on return to idle and before each task
    guarantees output from an earlier task is never misattributed to a later crash."""
    async with _open_pool(
        [control_and_error_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        # Task 1 writes distinctive stderr output and succeeds.
        res = await pool.execute(
            actor_name=control_and_error_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ControlInput(
                action="write_stderr", secret_text="PRIOR_TASK_STDERR_MARKER_111"
            ).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
        )
        assert res.result_bytes is not None
        # Slot returned cleanly to idle: prior task's stderr must not linger.
        await asyncio.sleep(0.05)
        assert "PRIOR_TASK_STDERR_MARKER_111" not in pool._slots[0].stderr_ring.tail_text()

        # Task 2 crashes with its own stderr marker; Task 1's output must be absent.
        with pytest.raises(IsolatedProcessCrashedError) as exc_info:
            await pool.execute(
                actor_name=control_and_error_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ControlInput(
                    action="sigkill", secret_text="CURRENT_CRASH_MARKER_222"
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )

        assert "CURRENT_CRASH_MARKER_222" in exc_info.value.stderr_tail
        assert "PRIOR_TASK_STDERR_MARKER_111" not in exc_info.value.stderr_tail


async def test_presend_crash_diagnostic_excludes_prior_successful_task_stderr() -> None:
    """When Task A writes to stderr and succeeds, and the idle child is killed
    before Task B begins, Task B's pre-send crash diagnostic through
    ``acquire_slot_for_execution`` must not attribute Task A's stderr."""
    async with _open_pool(
        [control_and_error_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        res_a = await pool.execute(
            actor_name=control_and_error_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ControlInput(
                action="write_stderr", secret_text="TASK_A_IDLE_KILL_MARKER_999"
            ).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
        )
        assert res_a.result_bytes is not None

        # Kill the idle child after Task A completed cleanly.
        slot = pool._slots[0]
        assert slot.proc is not None
        old_pid = slot.proc.pid
        os.kill(old_pid, signal.SIGKILL)
        await slot.proc.wait()

        # Task B acquires the slot through acquire_slot_for_execution; pre-send
        # crash recovery logs isolated-worker-crashed and respawns a clean child.
        job_b_id = new_job_id()
        with structlog.testing.capture_logs() as logs:
            async with pool.acquire_slot_for_execution(
                job_id=job_b_id,
                actor_name=compute_isolated.name,
            ) as lease:
                res_b = await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=job_b_id,
                    attempt=1,
                    payload_json=ComputeInput(value=5, label="task-b").model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                    result_adapter=compute_isolated.result_adapter,
                    _lease=lease,
                )

        assert isinstance(res_b.typed_result, ComputeOutput)
        assert res_b.typed_result.result == 10
        assert res_b.typed_result.pid != old_pid
        crash_logs = [e for e in logs if e.get("event") == "isolated-worker-crashed"]
        assert len(crash_logs) == 1
        assert crash_logs[0]["reason"] == "dead_before_send"
        assert "TASK_A_IDLE_KILL_MARKER_999" not in str(crash_logs[0].get("stderr_tail", ""))


async def test_max_memory_mb_uses_current_rss_not_peak_for_transient_allocations() -> None:
    """Memory recycling evaluates current RSS (not monotonic peak ``ru_maxrss``):
    a transient allocation freed before return does not recycle the child, while
    a retained allocation exceeding the threshold does."""
    # Measure the child's baseline current RSS first.
    async with _open_pool(
        [memory_footprint_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as baseline_pool:
        base_res = await baseline_pool.execute(
            actor_name=memory_footprint_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=MemoryFootprintInput(mode="baseline").model_dump_json(),
            result_max_bytes=baseline_pool._settings.result_max_bytes,
            result_adapter=memory_footprint_isolated.result_adapter,
        )
        assert isinstance(base_res.typed_result, MemoryFootprintOutput)
        baseline_mb = math.ceil(base_res.typed_result.rss_bytes / (1024 * 1024))

    threshold_mb = baseline_mb + 24
    async with _open_pool(
        [memory_footprint_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="1000",
        TASKQ_ISOLATE_MAX_MEMORY_MB=str(threshold_mb),
    ) as pool:
        pid1 = pool.slot_pids()[0]
        assert pid1 is not None

        # Transient 40 MiB mmap exceeds threshold during execution, then unmaps before return.
        transient_res = await pool.execute(
            actor_name=memory_footprint_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=MemoryFootprintInput(mode="transient", size_mb=40).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=memory_footprint_isolated.result_adapter,
        )
        assert isinstance(transient_res.typed_result, MemoryFootprintOutput)
        assert transient_res.typed_result.pid == pid1

        # Next task must reuse the exact same child (no spurious peak-RSS recycle).
        followup_res = await pool.execute(
            actor_name=memory_footprint_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=MemoryFootprintInput(mode="baseline").model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=memory_footprint_isolated.result_adapter,
        )
        assert isinstance(followup_res.typed_result, MemoryFootprintOutput)
        assert followup_res.typed_result.pid == pid1

        # Retained 40 MiB mmap keeps current RSS above threshold -> triggers recycle.
        retain_res = await pool.execute(
            actor_name=memory_footprint_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=MemoryFootprintInput(mode="retain", size_mb=40).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=memory_footprint_isolated.result_adapter,
        )
        assert isinstance(retain_res.typed_result, MemoryFootprintOutput)
        assert retain_res.typed_result.pid == pid1

        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != pid1,
            timeout=10.0,
            description="slot to recycle after retained RSS exceeds threshold",
        )
        assert _pid_is_gone(pid1)


async def test_real_presend_recovery_failure_refunds_attempt_and_accounts_failures() -> None:
    """An unrecoverable failure in ``IsolatedProcessPool._prepare_slot_and_send``
    increments ``consecutive_failures``, schedules background respawn, and
    refunds the job's attempt through real production dispatch."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        slot = pool._slots[0]
        assert slot.proc is not None
        os.kill(slot.proc.pid, signal.SIGKILL)
        await slot.proc.wait()

        async def _broken_spawn(_s: Any) -> None:
            raise RuntimeError("interpreter spawn failed")

        pool._spawn_slot_locked = _broken_spawn  # type: ignore[method-assign]
        async with _dispatch_harness(
            settings=pool._settings, isolated_pool=pool, bootstrapped=True
        ) as harness:
            outcome, row = await harness.run(
                compute_isolated, {"value": 3}, attempt=1, max_attempts=3
            )

        assert outcome == "scheduled"
        assert row.status == "scheduled"
        assert row.attempt == 0, "unstarted pre-send failure must refund attempt"
        assert row.snooze_count == 0
        assert row.metadata.get("released_reason") == "isolate-pool-unavailable"
        assert slot.consecutive_failures >= 1
        assert slot.state == "respawning"


async def test_presend_second_dead_before_send_arm_increments_consecutive_failures() -> None:
    """Even when a replacement child dies again before the second send attempt,
    the consolidated pre-send failure helper increments ``consecutive_failures``."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        slot = pool._slots[0]
        assert slot.proc is not None

        orig_write = pool._write_frame

        async def _write_broken_and_kill_next(
            s: Any,
            payload: dict[str, object],
            *,
            attachment: bytes | None = None,
            send_state: Any = None,
        ) -> None:
            if payload.get("op") == "exec":
                raise BrokenPipeError("broken request pipe")
            await orig_write(s, payload, attachment=attachment, send_state=send_state)

        orig_spawn = pool._spawn_slot_locked

        async def _spawn_then_die(s: Any) -> None:
            await orig_spawn(s)
            assert s.proc is not None
            os.kill(s.proc.pid, signal.SIGKILL)
            await s.proc.wait()

        pool._write_frame = _write_broken_and_kill_next  # type: ignore[method-assign]
        pool._spawn_slot_locked = _spawn_then_die  # type: ignore[method-assign]
        try:
            with pytest.raises(IsolatedPoolUnavailableError, match="failed pre-send recovery"):
                await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ComputeInput(value=1).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            assert slot.consecutive_failures >= 1
        finally:
            pool._write_frame = orig_write  # type: ignore[method-assign]
            pool._spawn_slot_locked = orig_spawn  # type: ignore[method-assign]


async def test_cancel_before_delivery_releases_healthy_slot_without_reap_task() -> None:
    """Cancelling ``execute()`` before ``send_state.in_flight`` flips to ``True``
    returns the healthy child slot directly to ``idle`` without spawning a
    kill/reap task or killing the child."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        healthy_pid = pool.slot_pids()[0]
        assert healthy_pid is not None

        paused_before_write = asyncio.Event()
        orig_write = pool._write_frame

        async def _pause_before_send(
            s: Any,
            payload: dict[str, object],
            *,
            attachment: bytes | None = None,
            send_state: Any = None,
        ) -> None:
            paused_before_write.set()
            await asyncio.Event().wait()
            await orig_write(s, payload, attachment=attachment, send_state=send_state)

        pool._write_frame = _pause_before_send  # type: ignore[method-assign]
        reap_tasks: list[asyncio.Task[object]] = []
        task = asyncio.create_task(
            pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=7).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                on_reap_task=reap_tasks.append,
            )
        )
        try:
            await asyncio.wait_for(paused_before_write.wait(), timeout=5.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            pool._write_frame = orig_write  # type: ignore[method-assign]

        assert reap_tasks == [], "pre-delivery cancel must not create a kill/reap task"
        assert not _pid_is_gone(healthy_pid), "healthy unstarted child must stay alive"
        assert pool.slot_state_counts()["idle"] == 1

        res = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=6).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(res.typed_result, ComputeOutput)
        assert res.typed_result.result == 12
        assert res.typed_result.pid == healthy_pid


def test_declaration_fingerprint_ignores_enqueue_time_metadata() -> None:
    """A clone may vary ``priority`` and ``tags`` without tripping boot verification.

    The child resolves the handler by module and qualname and compares the
    declaration fingerprint; enqueue-time metadata is not part of the
    declaration the child executes.
    """
    clone = compute_isolated.with_options(priority=9, tags=["alpha", "tenant:acme"])

    assert clone.priority == 9
    assert clone.tags == ("alpha", "tenant:acme")
    assert actor_declaration_fingerprint(clone) == actor_declaration_fingerprint(compute_isolated)


def test_declaration_fingerprint_distinguishes_declarations() -> None:
    """The exclusion above is specific: different declarations still differ."""
    assert actor_declaration_fingerprint(compute_isolated) != actor_declaration_fingerprint(
        spin_gil_isolated
    )


async def test_declaration_fingerprint_mismatch_and_child_init_error_fail_closed() -> None:
    """Both direct resolution and the real child ``init`` handshake fail closed
    on a declaration fingerprint mismatch, leaving zero orphan processes."""
    with pytest.raises(ValueError, match="declaration fingerprint mismatch for"):
        resolve_isolated_actor_ref(
            name=compute_isolated.name,
            module_name=compute_isolated.fn.__module__,
            qualname=compute_isolated.fn.__qualname__,
            expected_fingerprint="0" * 64,
        )

    tampered_spec = IsolatedActorSpec(
        name=compute_isolated.name,
        module=compute_isolated.fn.__module__,
        qualname=compute_isolated.fn.__qualname__,
        fingerprint="0" * 64,
    )
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    pool = IsolatedProcessPool(specs=[tampered_spec], settings=settings)
    with pytest.raises(ExceptionGroup) as exc_group:
        await pool.open()
    flat = exc_group.value.exceptions
    assert any(
        "init failed" in str(e) and "declaration fingerprint mismatch" in str(e) for e in flat
    )
    assert pool.closed is True
    assert all(pid is None for pid in pool.slot_pids().values())


async def test_close_honours_non_default_kill_grace_and_reaps_sigterm_ignoring_child(
    tmp_path: Path,
) -> None:
    """``close()`` honours non-default ``isolate_kill_grace`` beyond 5s (never
    truncated to ``CLOSE_TIMEOUT_SECS``), waits out the configured grace before
    escalating to ``SIGKILL``, and reaps the child."""
    from taskq._close import ISOLATE_CLOSE_HEADROOM_SECS, isolated_pool_close_timeout

    assert isolated_pool_close_timeout(6.0) == 6.0 + ISOLATE_CLOSE_HEADROOM_SECS
    assert isolated_pool_close_timeout(10.0) == 10.0 + ISOLATE_CLOSE_HEADROOM_SECS

    # Verify close() passes the full configured grace (> 5s) to _terminate_slot_locked
    # and never truncates its budget at 5s.
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="6.0",
    ) as pool:
        seen_graces: list[float | None] = []
        orig_terminate = pool._terminate_slot_locked

        async def _capture_terminate(slot: Any, **kwargs: Any) -> int | None:
            seen_graces.append(kwargs.get("grace"))
            return await orig_terminate(slot, **kwargs)

        pool._terminate_slot_locked = _capture_terminate  # type: ignore[method-assign]
        await pool.close()
        assert seen_graces == [6.0]

    # Real SIGTERM-ignoring child spinning for 30s: close() waits out kill_grace
    # (0.4s), escalates to SIGKILL, and reaps the child without waiting out the spin.
    marker = tmp_path / "close_grace.pid"
    async with _open_pool(
        [spin_gil_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="0.4",
    ) as pool:
        exec_task = asyncio.create_task(
            pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(
                    duration_seconds=30.0, ignore_sigterm=True, marker_file=str(marker)
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        try:
            await wait_for_condition(
                marker.exists, timeout=5.0, description="child to ignore SIGTERM"
            )
            child_pid = int(marker.read_text(encoding="utf-8").strip())
            t0 = time.monotonic()
            await asyncio.wait_for(pool.close(), timeout=15.0)
            elapsed = time.monotonic() - t0
            assert elapsed >= 0.35
            assert _pid_is_gone(child_pid)
        finally:
            if not exec_task.done():
                exec_task.cancel()
            with contextlib.suppress(BaseException):
                await exec_task


async def test_surrogate_in_control_and_error_fields_survives_ipc() -> None:
    """Lone surrogates in ``SystemExit`` exit_code, ``CancelledError`` message,
    and ``ReservationUnavailable`` bucket_name are escaped cleanly before IPC
    encoding so the truthful outcome crosses the pipe and the warm child stays alive."""
    async with _open_pool(
        [
            system_exit_with_surrogate,
            cancelled_with_surrogate,
            reservation_unavailable_with_surrogate,
        ],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        with pytest.raises(IsolatedActorError) as sys_exc:
            await pool.execute(
                actor_name=system_exit_with_surrogate.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SurrogateInput().model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert sys_exc.value.is_system_exit is True
        assert sys_exc.value.exit_code == r"unexpected file \udcff.csv"
        assert pool.slot_pids()[0] == child_pid

        with pytest.raises(asyncio.CancelledError) as cancel_exc:
            await pool.execute(
                actor_name=cancelled_with_surrogate.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SurrogateInput().model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert str(cancel_exc.value) == r"aborted \udcff.csv"
        assert pool.slot_pids()[0] == child_pid

        with pytest.raises(ReservationUnavailable) as res_exc:
            await pool.execute(
                actor_name=reservation_unavailable_with_surrogate.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SurrogateInput().model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert res_exc.value.bucket_name == r"bucket-\udcff"
        assert res_exc.value.reason == "key_capacity", (
            "a denial's reason must cross the pipe: re-deriving the default would "
            "report a worker guardrail as ordinary capacity contention"
        )
        assert pool.slot_pids()[0] == child_pid


@pytest.mark.parametrize("die_mode", ["exit", "sigkill"])
async def test_fork_only_descendant_holding_pipe_fds_does_not_hang_on_child_death(
    tmp_path: Path,
    die_mode: Literal["exit", "sigkill"],
) -> None:
    """When an isolated worker forks a descendant without exec (which inherits
    pipe FDs despite ``FD_CLOEXEC``) and then dies, the parent detects child
    exit via ``proc.wait()``, kills the process group, and recovers the slot."""
    pid_file = tmp_path / f"fork_descendant_{die_mode}.pid"
    async with _open_pool(
        [fork_descendant_and_die_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        old_pid = pool.slot_pids()[0]
        assert old_pid is not None
        with pytest.raises(IsolatedProcessCrashedError):
            await asyncio.wait_for(
                pool.execute(
                    actor_name=fork_descendant_and_die_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ForkDescendantInput(
                        descendant_pid_file=str(pid_file),
                        sleep_seconds=30.0,
                        die_mode=die_mode,
                    ).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                ),
                timeout=10.0,
            )

        assert pid_file.exists(), "forked descendant never recorded its PID"
        descendant_pid = int(pid_file.read_text(encoding="utf-8").strip())
        await wait_for_condition(
            lambda: _pid_is_gone(descendant_pid),
            timeout=5.0,
            description="fork-only descendant in process group to be killed",
        )
        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != old_pid,
            timeout=10.0,
            description="replacement child after fork-only crash",
        )
        recovered = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=9, label="recovered").model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(recovered.typed_result, ComputeOutput)
        assert recovered.typed_result.result == 18


async def test_pool_close_cancelled_mid_teardown_is_resumable_and_cleans_all_slots() -> None:
    """Cancelling ``IsolatedProcessPool.close()`` mid-teardown must NOT mark the
    pool closed prematurely; a subsequent ``close()`` resumes, reaps every
    remaining child process and FD, and then marks the pool closed."""
    # Warm interpreter caches before measuring FDs.
    async with _open_pool(
        [compute_isolated], TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="2"
    ):
        pass
    baseline_fds = _open_fd_count()

    settings = _settings(TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="2")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    pids = [p for p in pool.slot_pids().values() if p is not None]
    assert len(pids) == 2

    entered = asyncio.Event()
    orig_terminate = pool._terminate_slot_locked
    first_call = True

    async def _pause_on_first(slot: Any, **kwargs: Any) -> int | None:
        nonlocal first_call
        if first_call and slot.slot_id == 0:
            first_call = False
            entered.set()
            await asyncio.sleep(30.0)
        return await orig_terminate(slot, **kwargs)

    pool._terminate_slot_locked = _pause_on_first  # type: ignore[method-assign]
    close_task = asyncio.create_task(pool.close())
    await asyncio.wait_for(entered.wait(), timeout=5.0)
    close_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close_task

    assert pool.closed is False, "interrupted close() must remain resumable until all slots clean"

    # Second close() resumes and cleans up every remaining slot deterministically.
    await pool.close()
    assert pool.closed is True
    for pid in pids:
        assert _pid_is_gone(pid), f"child PID {pid} survived resumed close()"
    # Third close() is an idempotent no-op.
    await pool.close()
    assert pool.closed is True
    assert _open_fd_count() <= baseline_fds + 2


async def test_ipc_exact_cap_boundaries_accept_cap_and_reject_cap_plus_one() -> None:
    """All four independent IPC size-cap comparisons accept ``cap`` bytes and
    reject ``cap + 1`` bytes:
    1. Parent outbound request frame (``_write_frame``)
    2. Parent inbound header frame (``_read_frame``)
    3. Child result encoding (``encode_result`` / ``_encode_isolated_result``)
    4. Parent result attachment admission (``_read_frame`` ``result_len``)
    """
    async with _open_pool(
        [compute_isolated, oversized_result_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        slot = pool._slots[0]
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        # 1. Parent outbound request frame (_write_frame): cap accepts, cap + 1 rejects
        payload_json = ComputeInput(value=5, label="exact-outbound").model_dump_json()
        payload_bytes = payload_json.encode("utf-8")
        sample_exec = {
            "op": "exec",
            "slot_id": slot.slot_id,
            "generation": slot.generation,
            "request_id": "00000000-0000-0000-0000-000000000000",
            "actor": compute_isolated.name,
            "job_id": "00000000-0000-0000-0000-000000000000",
            "attempt": 1,
            "payload_len": len(payload_bytes),
            "result_max_bytes": 1024,
        }
        exact_req_len = len(_json_dumps(sample_exec)) + len(payload_bytes)
        orig_in_cap = pool._max_inbound_frame_bytes
        try:
            pool._max_inbound_frame_bytes = exact_req_len
            ok_res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=payload_json,
                result_max_bytes=1024,
            )
            assert ok_res.result_bytes is not None

            pool._max_inbound_frame_bytes = exact_req_len - 1
            with pytest.raises(IsolatedPayloadTooLargeError) as req_exc:
                await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=payload_json,
                    result_max_bytes=1024,
                )
            assert req_exc.value.actual_bytes == exact_req_len
            assert req_exc.value.limit_bytes == exact_req_len - 1
            assert pool.slot_pids()[0] == child_pid
        finally:
            pool._max_inbound_frame_bytes = orig_in_cap

        # 3. Child result encoding (encode_result): cap accepts, cap + 1 rejects
        exact_result_bytes = encode_result(OversizedOutput(blob="A" * 64), 1024)
        assert exact_result_bytes is not None
        exact_result_cap = len(exact_result_bytes)
        res_ok = await pool.execute(
            actor_name=oversized_result_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=OversizedInput(size_bytes=64).model_dump_json(),
            result_max_bytes=exact_result_cap,
        )
        assert res_ok.result_bytes == exact_result_bytes

        with pytest.raises(IsolatedActorError) as res_too_large:
            await pool.execute(
                actor_name=oversized_result_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=OversizedInput(size_bytes=64).model_dump_json(),
                result_max_bytes=exact_result_cap - 1,
            )
        assert res_too_large.value.remote_error_class == "ResultTooLarge"
        assert res_too_large.value.is_non_retryable is True
        assert pool.slot_pids()[0] == child_pid

        # 2. Parent inbound header frame (_read_frame): cap accepts, cap + 1 rejects
        header_body = _json_dumps(
            {
                "op": "ok",
                "slot_id": slot.slot_id,
                "generation": slot.generation,
                "request_id": "req-exact-header",
                "result_len": None,
                "rss_bytes": 1024,
            }
        )
        header_cap = len(header_body)
        orig_reader = slot.reader
        orig_hdr_cap = pool._max_header_frame_bytes
        try:
            pool._max_header_frame_bytes = header_cap
            exact_hdr_reader = asyncio.StreamReader()
            exact_hdr_reader.feed_data(FRAME_HEADER_STRUCT.pack(header_cap) + header_body)
            slot.reader = exact_hdr_reader
            parsed_msg, parsed_attach = await pool._read_frame(slot)
            assert parsed_msg["request_id"] == "req-exact-header"
            assert parsed_attach is None

            pool._max_header_frame_bytes = header_cap - 1
            over_hdr_reader = asyncio.StreamReader()
            over_hdr_reader.feed_data(FRAME_HEADER_STRUCT.pack(header_cap))
            slot.reader = over_hdr_reader
            with pytest.raises(_ProtocolViolationError) as hdr_exc:
                await pool._read_frame(slot)
            assert hdr_exc.value.reason == "frame_too_large"
        finally:
            pool._max_header_frame_bytes = orig_hdr_cap
            slot.reader = orig_reader

        # 4. Parent result attachment admission (_read_frame result_len): cap accepts, cap + 1 rejects
        attachment = b'{"exact":true}'
        attach_cap = len(attachment)
        try:
            ok_attach_header = _json_dumps(
                {
                    "op": "ok",
                    "slot_id": slot.slot_id,
                    "generation": slot.generation,
                    "request_id": "req-exact-attach",
                    "result_len": attach_cap,
                }
            )
            exact_attach_reader = asyncio.StreamReader()
            exact_attach_reader.feed_data(
                FRAME_HEADER_STRUCT.pack(len(ok_attach_header)) + ok_attach_header + attachment
            )
            slot.reader = exact_attach_reader
            parsed_msg2, parsed_attach2 = await pool._read_frame(slot, max_result_bytes=attach_cap)
            assert parsed_msg2["request_id"] == "req-exact-attach"
            assert parsed_attach2 == attachment

            over_attach_header = _json_dumps(
                {
                    "op": "ok",
                    "slot_id": slot.slot_id,
                    "generation": slot.generation,
                    "request_id": "req-over-attach",
                    "result_len": attach_cap + 1,
                }
            )
            over_attach_reader = asyncio.StreamReader()
            over_attach_reader.feed_data(
                FRAME_HEADER_STRUCT.pack(len(over_attach_header)) + over_attach_header
            )
            slot.reader = over_attach_reader
            with pytest.raises(_ProtocolViolationError) as attach_exc:
                await pool._read_frame(slot, max_result_bytes=attach_cap)
            assert attach_exc.value.reason == "frame_too_large"
        finally:
            slot.reader = orig_reader


@pytest.mark.parametrize(
    ("ignore_sigterm", "expect_escalated"),
    [(False, False), (True, True)],
    ids=["clean_sigterm", "escalated_sigkill"],
)
async def test_cancelled_slot_kill_logs_scrubbed_stderr_and_signal_escalation(
    ignore_sigterm: bool,
    expect_escalated: bool,
    tmp_path: Path,
) -> None:
    """Cancelling an in-flight isolated slot emits anomaly-registered
    ``isolate-slot-killed`` warning with slot/pid/generation/reason, truthful
    ``signal_escalated`` status, and credential-scrubbed bounded ``stderr_tail``."""
    marker = tmp_path / f"kill-{ignore_sigterm}.started"
    secret_uri = "postgresql://user:KillPathSecret456@db.example.com:5432/app"
    async with _open_pool(
        [spin_gil_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="0.3",
    ) as pool:
        orig_pid = pool.slot_pids()[0]
        orig_gen = pool.slot_generations()[0]
        assert orig_pid is not None
        job_id = new_job_id()
        with structlog.testing.capture_logs() as logs:
            exec_task = asyncio.create_task(
                pool.execute(
                    actor_name=spin_gil_isolated.name,
                    job_id=job_id,
                    attempt=1,
                    payload_json=SpinInput(
                        duration_seconds=10.0,
                        ignore_sigterm=ignore_sigterm,
                        marker_file=str(marker),
                        stderr_message=f"worker stderr context {secret_uri}",
                    ).model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            )
            await wait_for_condition(
                marker.exists,
                timeout=5.0,
                description="isolated child to start spinning and flush stderr",
            )
            exec_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await exec_task

        assert _pid_is_gone(orig_pid)
        kill_logs = [e for e in logs if e.get("event") == "isolate-slot-killed"]
        assert len(kill_logs) == 1
        entry = kill_logs[0]
        assert entry.get("log_level") == "warning"
        assert entry["slot_id"] == 0
        assert entry["pid"] == orig_pid
        assert entry["generation"] == orig_gen
        assert entry["reason"] == "cancelled"
        assert entry["signal_escalated"] is expect_escalated
        assert entry["job_id"] == str(job_id)
        assert entry["actor"] == spin_gil_isolated.name
        stderr_tail = str(entry.get("stderr_tail", ""))
        assert "postgresql://user:***@db.example.com:5432/app" in stderr_tail
        assert "KillPathSecret456" not in stderr_tail


async def test_oversized_cancelled_and_reservation_frames_are_bounded_and_preserve_child() -> None:
    """Real child processes raising >1 MiB ``CancelledError`` messages or >1 MiB
    ``ReservationUnavailable.bucket_name`` bound header frames below
    ``MAX_HEADER_FRAME_BYTES`` and keep the healthy child PID alive."""
    huge_text = "Q" * (MAX_HEADER_FRAME_BYTES + 262_144)
    async with _open_pool(
        [large_cancelled_isolated, large_reservation_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        with pytest.raises(asyncio.CancelledError) as cancel_exc:
            await pool.execute(
                actor_name=large_cancelled_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=LargeErrorInput(message=huge_text).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        cancel_msg = str(cancel_exc.value)
        assert cancel_msg.endswith("... [truncated]")
        assert len(cancel_msg.encode("utf-8")) < MAX_HEADER_FRAME_BYTES
        assert pool.slot_pids()[0] == child_pid, "bounded CancelledError must keep child alive"

        with pytest.raises(ReservationUnavailable) as res_exc:
            await pool.execute(
                actor_name=large_reservation_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=LargeErrorInput(message=huge_text).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        assert res_exc.value.bucket_name.endswith("... [truncated]")
        assert len(res_exc.value.bucket_name.encode("utf-8")) < MAX_HEADER_FRAME_BYTES
        assert res_exc.value.source == "reservation"
        assert pool.slot_pids()[0] == child_pid, (
            "bounded ReservationUnavailable must keep child alive"
        )

        # Follow-up work still executes cleanly on the same child PID.
        res = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=9, label="still-healthy").model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
        )
        assert res.result_bytes is not None
        out = ComputeOutput.model_validate_json(res.result_bytes)
        assert out.result == 18
        assert out.pid == child_pid


async def test_parked_waiter_handoff_on_single_slot_pool(tmp_path: Path) -> None:
    """When slot 0 is held by a running job, a second ``execute()`` parks on the
    pool queue, wakes up as soon as job 1 finishes, runs on slot 0, completes
    cleanly, and leaves slot 0 idle."""
    marker = tmp_path / "handoff-slot0.started"
    async with _open_pool(
        [spin_gil_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="10.0",
    ) as pool:
        slot0_pid = pool.slot_pids()[0]
        assert slot0_pid is not None

        first_task = asyncio.create_task(
            pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(
                    duration_seconds=0.35,
                    marker_file=str(marker),
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        await wait_for_condition(
            marker.exists,
            timeout=5.0,
            description="first job to occupy slot 0",
        )
        assert pool.slot_state_counts()["busy"] == 1
        assert pool.slot_state_counts()["idle"] == 0

        second_task = asyncio.create_task(
            pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=21, label="handoff").model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        # Let second_task enter _acquire_slot() and park on _idle_slots.get().
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not second_task.done()
        assert pool.slot_state_counts()["busy"] == 1

        first_res, second_res = await asyncio.gather(first_task, second_task)
        assert first_res.result_bytes is not None
        assert second_res.result_bytes is not None
        spin_out = SpinOutput.model_validate_json(first_res.result_bytes)
        comp_out = ComputeOutput.model_validate_json(second_res.result_bytes)
        assert spin_out.pid == slot0_pid
        assert comp_out.pid == slot0_pid
        assert comp_out.result == 42
        assert comp_out.label == "handoff"
        assert pool.slot_state_counts()["idle"] == 1
        assert pool.slot_state_counts()["busy"] == 0


async def test_multi_slot_concurrent_execution_distinct_pids_no_cross_wiring(
    tmp_path: Path,
) -> None:
    """A 2-slot pool runs two concurrent isolated jobs simultaneously on two
    distinct child PIDs without cross-wiring results, returning both slots idle."""
    marker_a = tmp_path / "slot-a.started"
    marker_b = tmp_path / "slot-b.started"
    async with _open_pool(
        [spin_gil_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="10.0",
    ) as pool:
        pool_pids = set(pool.slot_pids().values())
        assert len(pool_pids) == 2 and None not in pool_pids

        task_a = asyncio.create_task(
            pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(
                    duration_seconds=0.35,
                    marker_file=str(marker_a),
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        task_b = asyncio.create_task(
            pool.execute(
                actor_name=spin_gil_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=SpinInput(
                    duration_seconds=0.35,
                    marker_file=str(marker_b),
                ).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        await wait_for_condition(
            lambda: marker_a.exists() and marker_b.exists(),
            timeout=5.0,
            description="both isolated jobs running simultaneously across 2 slots",
        )
        assert pool.slot_state_counts()["busy"] == 2
        assert pool.slot_state_counts()["idle"] == 0

        pid_a_marker = int(marker_a.read_text(encoding="utf-8").strip())
        pid_b_marker = int(marker_b.read_text(encoding="utf-8").strip())
        assert pid_a_marker != pid_b_marker
        assert {pid_a_marker, pid_b_marker} == pool_pids

        res_a, res_b = await asyncio.gather(task_a, task_b)
        assert res_a.result_bytes is not None and res_b.result_bytes is not None
        out_a = SpinOutput.model_validate_json(res_a.result_bytes)
        out_b = SpinOutput.model_validate_json(res_b.result_bytes)
        assert out_a.pid == pid_a_marker
        assert out_b.pid == pid_b_marker
        assert pool.slot_state_counts()["idle"] == 2
        assert pool.slot_state_counts()["busy"] == 0


async def test_degraded_close_reuses_single_deadline_and_avoids_duplicate_degraded_logs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a slot cannot be reaped within the single pool-level close envelope,
    a second ``close()`` call (e.g. from ``AsyncExitStack`` after a tail step)
    returns promptly without consuming another full close envelope or emitting
    duplicate ``isolated-pool-close-degraded`` warnings."""
    import taskq.worker._isolate as isolate_mod

    # Use a short 0.4s close envelope so the two-call separation is crisp and fast.
    monkeypatch.setattr(isolate_mod, "isolated_pool_close_timeout", lambda _grace: 0.4)

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="0.1",
    )
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    slot = pool._slots[0]
    real_proc = slot.proc
    real_pgid = slot.pgid
    assert real_proc is not None

    class _NeverReapableProc:
        pid = real_proc.pid
        returncode: int | None = None

        async def wait(self) -> int:
            await asyncio.Event().wait()
            return 0

    try:
        # Swap slot.proc with a never-reapable stub after killing the real child
        # separately in finally so no real OS process is ever leaked.
        slot.proc = cast("Any", _NeverReapableProc())
        slot.pgid = None

        with structlog.testing.capture_logs() as logs:
            t0 = time.monotonic()
            await pool.close()
            first_elapsed = time.monotonic() - t0

            t1 = time.monotonic()
            await pool.close()
            second_elapsed = time.monotonic() - t1

        assert first_elapsed >= 0.3, f"first close should honour envelope ({first_elapsed:.3f}s)"
        assert second_elapsed < 0.15, (
            f"second close must not consume another envelope ({second_elapsed:.3f}s)"
        )
        degraded = [e for e in logs if e.get("event") == "isolated-pool-close-degraded"]
        assert len(degraded) == 1, f"expected exactly one degraded log, got {degraded}"
        assert degraded[0]["failed_slots"] == [0]
        assert degraded[0]["background_task_count"] == 0
        slot_failures = [e for e in logs if e.get("event") == "isolated-pool-slot-close-failed"]
        assert len(slot_failures) == 1
        assert slot_failures[0]["slot_id"] == 0
        assert slot_failures[0]["error_type"] == "TimeoutError"
        assert "close_wait" in str(slot_failures[0]["error"])
        assert "slot 0" in str(slot_failures[0]["error"])
    finally:
        # Reap the real child process cleanly and unregister its PGID.
        if real_pgid is not None:
            with contextlib.suppress(OSError):
                os.killpg(real_pgid, signal.SIGKILL)
        with contextlib.suppress(Exception):
            await real_proc.wait()
        if real_pgid is not None:
            unregister_isolated_pgid(real_pgid)
        slot.proc = None
        slot.pgid = None


async def test_exhausted_close_envelope_releases_reaped_bookkeeping_and_marks_pool_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When ``close()`` runs under an already-exhausted close envelope, live
    process handles and PGIDs stay preserved until reaping is confirmed; once
    children are reaped, a resumed ``close()`` unregisters every PGID, clears
    slot handles, marks ``pool.closed is True``, and emits no duplicate
    ``isolated-pool-close-degraded`` warning."""
    import taskq.worker._isolate as isolate_mod

    monkeypatch.setattr(isolate_mod, "isolated_pool_close_timeout", lambda _grace: 0.0)
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_KILL_GRACE="0.1",
    )
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    with structlog.testing.capture_logs() as open_logs:
        await pool.open()

    opened = [e for e in open_logs if e.get("event") == "isolated-pool-opened"]
    assert len(opened) == 1
    assert opened[0]["pool_size"] == 2
    assert opened[0]["actor_count"] == 1
    assert opened[0]["queues"] == list(settings.queues)

    pids = [slot.proc.pid for slot in pool._slots if slot.proc is not None]
    pgids = [slot.pgid for slot in pool._slots if slot.pgid is not None]
    assert len(pids) == 2
    assert len(pgids) == 2
    try:
        with structlog.testing.capture_logs() as logs:
            await pool.close()
            await wait_for_condition(
                lambda: (
                    all(_pid_is_gone(pid) for pid in pids)
                    and all(
                        slot.proc is None or slot.proc.returncode is not None
                        for slot in pool._slots
                    )
                ),
                timeout=5.0,
                description="SIGKILLed children to exit and be reaped",
            )
            await pool.close()

        assert pool.closed is True
        assert all(pgid not in _isolated_pgids for pgid in pgids)
        assert _isolated_pgids == set()
        assert all(slot.proc is None and slot.pgid is None for slot in pool._slots)
        degraded = [e for e in logs if e.get("event") == "isolated-pool-close-degraded"]
        assert len(degraded) <= 1
        if degraded:
            assert not [e for e in logs if e.get("event") == "isolated-pool-closed"]
    finally:
        for slot in pool._slots:
            if slot.pgid is not None:
                with contextlib.suppress(OSError):
                    os.killpg(slot.pgid, signal.SIGKILL)
            if slot.proc is not None:
                with contextlib.suppress(Exception):
                    await slot.proc.wait()
        for pgid in pgids:
            unregister_isolated_pgid(pgid)


async def test_spawn_and_handshake_failures_surface_bounded_traceback_and_scrubbed_stderr_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spawn and handshake failures cover both:
    1. Handled ``init_error`` frames carry bounded ``error_traceback`` (within
       ``MAX_HEADER_FRAME_BYTES``) and surface it on ``isolated-worker-spawn-failed``.
    2. A child exiting with credential-bearing stderr before sending ``ready``
       settles stderr and logs scrubbed ``stderr_tail`` on spawn/respawn failure."""
    # 1a. Oversized init_error traceback is bounded inside MAX_HEADER_FRAME_BYTES.
    bounded_init = _bound_error_frame(
        {
            "op": "init_error",
            "slot_id": 0,
            "generation": 1,
            "error_class": "ImportError",
            "error_message": "failed to import actor module",
            "error_traceback": "Traceback line\n" * 100_000,
        }
    )
    assert len(_json_dumps(bounded_init)) <= MAX_HEADER_FRAME_BYTES
    assert isinstance(bounded_init["error_traceback"], str)
    assert bounded_init["error_traceback"].endswith("... [truncated]")

    # 1b. Real child init_error surfaces traceback on isolated-worker-spawn-failed.
    tampered_spec = IsolatedActorSpec(
        name=compute_isolated.name,
        module=compute_isolated.fn.__module__,
        qualname=compute_isolated.fn.__qualname__,
        fingerprint="0" * 64,
    )
    pool_init = IsolatedProcessPool(
        specs=[tampered_spec],
        settings=_settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"),
    )
    with structlog.testing.capture_logs() as init_logs, pytest.raises(ExceptionGroup):
        await pool_init.open()
    spawn_failures = [e for e in init_logs if e.get("event") == "isolated-worker-spawn-failed"]
    assert len(spawn_failures) == 1
    assert spawn_failures[0]["error_class"] == "ValueError"
    assert "resolve_isolated_actor_ref" in str(spawn_failures[0]["error_traceback"])

    # 2. Child exits with credential-bearing stderr before sending 'ready'.
    import taskq.worker._isolate as isolate_mod
    from tests._ns_patch import module_ns_proxy

    real_create_subprocess_exec = asyncio.create_subprocess_exec
    failing_script = (
        "import sys; "
        "sys.stderr.write('boot crash dsn=postgresql://svc:BootSecret42@db.internal:5432/app\\n'); "
        "sys.stderr.flush(); "
        "sys.exit(2)"
    )

    async def _spawn_failing_child(*_args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        return await real_create_subprocess_exec(
            sys.executable,
            "-c",
            failing_script,
            stdin=kwargs.get("stdin"),
            stdout=kwargs.get("stdout"),
            stderr=kwargs.get("stderr"),
            start_new_session=kwargs.get("start_new_session", True),
            pass_fds=kwargs.get("pass_fds", ()),
            env=kwargs.get("env"),
        )

    monkeypatch.setattr(
        isolate_mod,
        "asyncio",
        module_ns_proxy(asyncio, create_subprocess_exec=_spawn_failing_child),
    )
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool_crash = IsolatedProcessPool(
        specs=specs,
        settings=_settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"),
    )
    with structlog.testing.capture_logs() as crash_logs, pytest.raises(ExceptionGroup):
        await pool_crash.open()
    early_failures = [e for e in crash_logs if e.get("event") == "isolated-worker-spawn-failed"]
    assert len(early_failures) == 1
    stderr_tail = str(early_failures[0].get("stderr_tail", ""))
    assert "boot crash dsn=postgresql://svc:***@db.internal:5432/app" in stderr_tail
    assert "BootSecret42" not in stderr_tail
    assert early_failures[0].get("error_traceback"), (
        "parent-side spawn failure must preserve scrubbed parent traceback"
    )
    assert "_spawn_slot_locked" in str(early_failures[0]["error_traceback"])

    # 3. Handshake timeout surfaces slot, phase, timeout duration, scrubbed
    #    parent traceback, and scrubbed child stderr tail (never empty error_message).
    hanging_script = (
        "import sys, time; "
        "sys.stderr.write('handshake hang dsn=postgresql://svc:HandshakeSecret99@db.internal:5432/app\\n'); "
        "sys.stderr.flush(); "
        "time.sleep(30)"
    )

    async def _spawn_hanging_child(*_args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        return await real_create_subprocess_exec(
            sys.executable,
            "-c",
            hanging_script,
            stdin=kwargs.get("stdin"),
            stdout=kwargs.get("stdout"),
            stderr=kwargs.get("stderr"),
            start_new_session=kwargs.get("start_new_session", True),
            pass_fds=kwargs.get("pass_fds", ()),
            env=kwargs.get("env"),
        )

    monkeypatch.setattr(
        isolate_mod,
        "asyncio",
        module_ns_proxy(asyncio, create_subprocess_exec=_spawn_hanging_child),
    )
    pool_timeout = IsolatedProcessPool(
        specs=specs,
        settings=_settings(
            TASKQ_MAX_CONCURRENCY="1",
            TASKQ_ISOLATE_POOL_SIZE="1",
            TASKQ_ISOLATE_STARTUP_TIMEOUT="0.2",
        ),
    )
    with structlog.testing.capture_logs() as timeout_logs, pytest.raises(ExceptionGroup) as eg_info:
        await pool_timeout.open()
    assert len(eg_info.value.exceptions) == 1
    assert isinstance(eg_info.value.exceptions[0], TimeoutError)
    assert "slot 0" in str(eg_info.value.exceptions[0])
    assert "handshake" in str(eg_info.value.exceptions[0])
    assert "0.2s" in str(eg_info.value.exceptions[0])

    timeout_failures = [e for e in timeout_logs if e.get("event") == "isolated-worker-spawn-failed"]
    assert len(timeout_failures) == 1
    assert timeout_failures[0]["error_class"] == "TimeoutError"
    err_msg = str(timeout_failures[0]["error_message"])
    assert err_msg != ""
    assert "slot 0" in err_msg and "handshake" in err_msg and "0.2s" in err_msg
    err_tb = str(timeout_failures[0]["error_traceback"])
    assert "_spawn_slot_locked" in err_tb
    assert "TimeoutError" in err_tb
    timeout_stderr = str(timeout_failures[0].get("stderr_tail", ""))
    assert "HandshakeSecret99" not in timeout_stderr
    if timeout_stderr:
        assert "postgresql://svc:***@db.internal:5432/app" in timeout_stderr


async def test_quote_and_escape_dense_request_payload_uses_single_pass_framing_and_exact_cap() -> (
    None
):
    """Quote- and backslash-dense request payloads are sent as a single-pass raw
    binary attachment without double-JSON-escaping inflation, enforcing exact
    ``len(header) + len(payload_bytes)`` cap boundaries."""
    dense_label = '"\\' * 1500
    payload_bytes = _json_dumps(ComputeInput(value=7, label=dense_label).model_dump(mode="json"))
    # Under double-JSON-escaping, wrapping payload_bytes as a JSON string would
    # inflate every \" and \\ into \\\" and \\\\ (~2x payload_bytes).
    double_escaped_len = len(_json_dumps(payload_bytes.decode("utf-8")))
    assert double_escaped_len > len(payload_bytes) + 2000

    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        slot = pool._slots[0]
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        sample_header = _json_dumps(
            {
                "op": "exec",
                "slot_id": slot.slot_id,
                "generation": slot.generation,
                "request_id": "00000000-0000-0000-0000-000000000000",
                "actor": compute_isolated.name,
                "job_id": "00000000-0000-0000-0000-000000000000",
                "attempt": 1,
                "payload_len": len(payload_bytes),
                "result_max_bytes": pool._settings.result_max_bytes,
            }
        )
        exact_single_pass_len = len(sample_header) + len(payload_bytes)
        assert exact_single_pass_len < double_escaped_len

        orig_cap = pool._max_inbound_frame_bytes
        try:
            # Cap set to exact single-pass size (strictly below double-escaped size):
            # succeeds and round-trips every quote and backslash intact.
            pool._max_inbound_frame_bytes = exact_single_pass_len
            res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=payload_bytes,
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.result == 14
            assert res.typed_result.label == dense_label
            assert res.typed_result.pid == child_pid

            # Cap - 1 rejects pre-write with exact single-pass actual_bytes.
            pool._max_inbound_frame_bytes = exact_single_pass_len - 1
            with pytest.raises(IsolatedPayloadTooLargeError) as exc_info:
                await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=payload_bytes,
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            assert exc_info.value.actual_bytes == exact_single_pass_len
            assert exc_info.value.limit_bytes == exact_single_pass_len - 1
            assert pool.slot_pids()[0] == child_pid
        finally:
            pool._max_inbound_frame_bytes = orig_cap


async def test_pool_close_wakes_parked_slot_waiter_promptly_with_unavailable_error(
    tmp_path: Path,
) -> None:
    """Closing a 1-slot pool while a second acquisition is parked with a long
    ``isolate_startup_timeout`` wakes the waiter promptly with
    ``IsolatedPoolUnavailableError('isolated process pool is closed')``."""
    marker = tmp_path / "close-waiter-holder.started"
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="30.0",
        TASKQ_ISOLATE_KILL_GRACE="0.2",
    )
    specs = verify_isolated_actors_resolvable(
        {spin_gil_isolated.name: spin_gil_isolated, compute_isolated.name: compute_isolated}
    )
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    holder_task = asyncio.create_task(
        pool.execute(
            actor_name=spin_gil_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=SpinInput(
                duration_seconds=10.0,
                marker_file=str(marker),
            ).model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
        )
    )
    waiter_task: asyncio.Task[Any] | None = None
    try:
        await wait_for_condition(
            marker.exists,
            timeout=5.0,
            description="holder job to occupy isolated slot 0",
        )
        waiter_task = asyncio.create_task(
            pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=3).model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
            )
        )
        # Let waiter enter _acquire_slot and park on _idle_slots.get().
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not waiter_task.done()

        t0 = time.monotonic()
        await pool.close()
        with pytest.raises(IsolatedPoolUnavailableError, match="isolated process pool is closed"):
            await asyncio.wait_for(waiter_task, timeout=5.0)
        assert (time.monotonic() - t0) < 5.0
        assert pool.closed is True
    finally:
        if waiter_task is not None and not waiter_task.done():
            waiter_task.cancel()
            with contextlib.suppress(BaseException):
                await waiter_task
        if not holder_task.done():
            holder_task.cancel()
        with contextlib.suppress(BaseException):
            await holder_task
        await pool.close()


async def test_recycle_spawn_failure_logs_warning_and_recovers_with_healthy_replacement() -> None:
    """A one-shot replacement spawn failure during ``max_tasks_per_child=1``
    recycling emits ``isolated-worker-recycle-respawn-failed`` and hands off to
    background respawn, which restores a healthy replacement PID for later work."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="1",
    ) as pool:
        pid1 = pool.slot_pids()[0]
        assert pid1 is not None

        orig_spawn = pool._spawn_slot_locked
        failed_once = False

        async def _fail_recycle_spawn_once(slot: Any) -> None:
            nonlocal failed_once
            if not failed_once:
                failed_once = True
                raise RuntimeError("transient replacement spawn failure")
            await orig_spawn(slot)

        pool._spawn_slot_locked = _fail_recycle_spawn_once  # type: ignore[method-assign]
        try:
            with structlog.testing.capture_logs() as logs:
                res1 = await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ComputeInput(value=10, label="before-recycle").model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                    result_adapter=compute_isolated.result_adapter,
                )
                assert isinstance(res1.typed_result, ComputeOutput)
                assert res1.typed_result.pid == pid1

                await wait_for_condition(
                    lambda: (
                        pool.slot_pids()[0] is not None
                        and pool.slot_pids()[0] != pid1
                        and pool.slot_state_counts()["idle"] == 1
                    ),
                    timeout=10.0,
                    description="background respawn to recover slot after recycle spawn failure",
                )
        finally:
            pool._spawn_slot_locked = orig_spawn  # type: ignore[method-assign]

        recycle_failures = [
            e for e in logs if e.get("event") == "isolated-worker-recycle-respawn-failed"
        ]
        assert len(recycle_failures) == 1
        assert recycle_failures[0]["slot_id"] == 0
        assert recycle_failures[0]["reason"] == "max_tasks"
        assert recycle_failures[0]["error_class"] == "RuntimeError"
        assert "transient replacement spawn failure" in str(recycle_failures[0]["error_message"])

        pid2 = pool.slot_pids()[0]
        assert pid2 is not None and pid2 != pid1
        assert _pid_is_gone(pid1)

        res2 = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=15, label="after-recovery").model_dump_json(),
            result_max_bytes=pool._settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(res2.typed_result, ComputeOutput)
        assert res2.typed_result.result == 30
        assert res2.typed_result.pid == pid2


async def test_two_slot_protocol_violation_recycles_only_offender_and_preserves_healthy_sibling() -> (
    None
):
    """A wire-protocol violation on one slot kills and respawns ONLY the
    offending slot while the healthy sibling keeps its original PID and
    generation and continues executing jobs normally."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    ) as pool:
        pids_before = pool.slot_pids()
        gens_before = pool.slot_generations()
        pid0 = pids_before[0]
        pid1 = pids_before[1]
        assert pid0 is not None and pid1 is not None and pid0 != pid1

        async with (
            pool.acquire_slot_for_execution(
                job_id=new_job_id(), actor_name=compute_isolated.name
            ) as lease_a,
            pool.acquire_slot_for_execution(
                job_id=new_job_id(), actor_name=compute_isolated.name
            ) as lease_b,
        ):
            offender_lease = lease_a if lease_a.slot.slot_id == 0 else lease_b
            sibling_lease = lease_b if offender_lease is lease_a else lease_a
            assert offender_lease.slot.slot_id == 0
            assert sibling_lease.slot.slot_id == 1

            bad_reader = asyncio.StreamReader()
            corrupt = b"not-valid-json"
            bad_reader.feed_data(FRAME_HEADER_STRUCT.pack(len(corrupt)) + corrupt)
            bad_reader.feed_eof()
            offender_lease.slot.reader = bad_reader

            offender_task = asyncio.create_task(
                pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ComputeInput(value=7, label="offender").model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                    result_adapter=compute_isolated.result_adapter,
                    _lease=offender_lease,
                )
            )
            sibling_res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=11, label="sibling").model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
                _lease=sibling_lease,
            )
            assert isinstance(sibling_res.typed_result, ComputeOutput)
            assert sibling_res.typed_result.result == 22
            assert sibling_res.typed_result.pid == pid1

            with pytest.raises(IsolatedProcessCrashedError) as exc_info:
                await offender_task
            assert exc_info.value.slot_id == 0
            assert exc_info.value.reason == "protocol_error"

        assert _pid_is_gone(pid0)
        assert pool.slot_pids()[1] == pid1
        assert pool.slot_generations()[1] == gens_before[1]

        await wait_for_condition(
            lambda: (
                pool.slot_pids()[0] is not None
                and pool.slot_pids()[0] != pid0
                and pool.slot_state_counts()["idle"] == 2
            ),
            timeout=10.0,
            description="offending slot 0 to respawn cleanly beside intact slot 1",
        )
        assert pool.slot_pids()[1] == pid1
        assert pool.slot_generations()[1] == gens_before[1]
        assert pool.slot_generations()[0] == gens_before[0] + 1

        # Confirm healthy sibling still executes normally after offender's respawn.
        async with (
            pool.acquire_slot_for_execution(
                job_id=new_job_id(), actor_name=compute_isolated.name
            ) as l1,
            pool.acquire_slot_for_execution(
                job_id=new_job_id(), actor_name=compute_isolated.name
            ) as l2,
        ):
            target = l1 if l1.slot.slot_id == 1 else l2
            followup = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=13, label="sibling-followup").model_dump_json(),
                result_max_bytes=pool._settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
                _lease=target,
            )
            assert isinstance(followup.typed_result, ComputeOutput)
            assert followup.typed_result.result == 26
            assert followup.typed_result.pid == pid1


def test_isolate_otel_instruments_emit_bounded_attributes_and_respect_enabled_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All three isolate OTel instruments emit real SDK datapoints with bounded
    attributes (clamping negative waits and unknown/high-cardinality crash
    signals) and emit nothing when OTel is disabled."""
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod
    from taskq.testing.otel import counter_data_points, histogram_points

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter(obs_mod.INSTRUMENTATION_NAME, otel_mod._version())

    monkeypatch.setattr(
        otel_mod,
        "_isolate_slot_wait_seconds",
        meter.create_histogram("taskq.isolate.slot_wait_seconds", unit="s"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_isolate_process_recycles_total",
        meter.create_counter("taskq.isolate.process_recycles_total", unit="1"),
    )
    monkeypatch.setattr(
        otel_mod,
        "_isolate_process_crashes_total",
        meter.create_counter("taskq.isolate.process_crashes_total", unit="1"),
    )

    # Disabled gate: zero datapoints emitted.
    otel_mod.set_otel_enabled(False)
    otel_mod.record_isolate_slot_wait(0.5)
    otel_mod.record_isolate_process_recycle(reason="max_tasks")
    otel_mod.record_isolate_process_crash(signal="SIGKILL")
    assert histogram_points(reader, "taskq.isolate.slot_wait_seconds") == []
    assert counter_data_points(reader, "taskq.isolate.process_recycles_total") == []
    assert counter_data_points(reader, "taskq.isolate.process_crashes_total") == []

    # Enabled: real emission with clamping and bounded label values.
    otel_mod.set_otel_enabled(True)
    otel_mod.record_isolate_slot_wait(0.25)
    otel_mod.record_isolate_slot_wait(-3.0)
    otel_mod.record_isolate_process_recycle(reason="max_tasks")
    otel_mod.record_isolate_process_recycle(reason="max_memory")
    otel_mod.record_isolate_process_crash(signal="SIGKILL")
    otel_mod.record_isolate_process_crash(signal="protocol_error")
    otel_mod.record_isolate_process_crash(signal="SIGUSR1")
    otel_mod.record_isolate_process_crash(signal="unbounded-job-id-42")

    wait_pts = histogram_points(reader, "taskq.isolate.slot_wait_seconds")
    assert len(wait_pts) == 1
    assert wait_pts[0].count == 2
    assert math.isclose(wait_pts[0].sum, 0.25)

    recycle_pts = {
        dict(dp.attributes)["reason"]: dp.value
        for dp in counter_data_points(reader, "taskq.isolate.process_recycles_total")
        if dp.attributes is not None
    }
    assert recycle_pts == {"max_tasks": 1, "max_memory": 1}

    crash_pts = {
        dict(dp.attributes)["signal"]: dp.value
        for dp in counter_data_points(reader, "taskq.isolate.process_crashes_total")
        if dp.attributes is not None
    }
    assert crash_pts == {"SIGKILL": 1, "protocol_error": 1, "other": 2}
