"""Real-process behavioral tests for ``@actor(isolate=True)`` process isolation."""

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
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
import structlog.testing
from dotenvmodel import ValidationError as DotEnvValidationError
from pydantic import BaseModel

from taskq import (
    IsolatedProcessCrashedError,
    JobContext,
    JobsClient,
    ReservationUnavailable,
    WorkerSettings,
    actor,
)
from taskq._di import ProviderRegistry, Scope
from taskq._di.scopes import LoopScope, ProcessScope, ThreadScope, make_resolver
from taskq._forkguard import install_fork_guard, take_parent_fork_event
from taskq._ids import new_job_id, new_uuid
from taskq._json import dumps as _json_dumps
from taskq.backend._protocol import JobRow
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.retry import Fail, JobRetryState, Retry, decide_after_failure
from taskq.testing import InMemoryBackend
from taskq.testing.assertions import wait_for_condition
from taskq.worker._consumer import consume_one_job
from taskq.worker._isolate import (
    FRAME_HEADER_STRUCT,
    IsolatedPoolUnavailableError,
    IsolatedProcessPool,
    verify_isolated_actors_resolvable,
)
from taskq.worker._stall_tally import KIND_GIL_HELD, remedy_for_kind
from taskq.worker._watchdog import (
    LoopLagWatchdog,
    LoopLiveness,
    kill_all_isolated_pgids,
)
from taskq.worker.dispatch import dispatch_one_job
from tests._isolate_actors import (
    ComputeInput,
    ComputeOutput,
    ControlInput,
    FloodInput,
    OversizedInput,
    SpinInput,
    compute_isolated,
    control_and_error_isolated,
    crash_with_deny_classifier,
    flood_streams_isolated,
    oversized_result_isolated,
    spin_gil_isolated,
    unbound_isolated_actor,
)

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"


def _settings(**overrides: str) -> WorkerSettings:
    data = {"TASKQ_PG_DSN": _DSN, **overrides}
    return WorkerSettings.load_from_dict(data)


def _pid_is_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _open_fd_count() -> int:
    for path in ("/dev/fd", "/proc/self/fd"):
        if os.path.isdir(path):
            return len(os.listdir(path))
    return -1


def _make_job(
    actor_name: str,
    payload: dict[str, object],
    *,
    worker_id: Any = None,
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    start_to_close: timedelta | None = None,
) -> JobRow:
    now = SystemClock().now()
    return JobRow(
        id=new_job_id(),
        actor=actor_name,
        queue="default",
        status="running",
        payload=payload,
        payload_schema_ver=1,
        priority=0,
        attempt=attempt,
        max_attempts=max_attempts,
        retry_kind=retry_kind,  # type: ignore[arg-type]
        scheduled_at=now,
        created_at=now,
        started_at=now,
        locked_by_worker=worker_id,
        claim_epoch=1,
        start_to_close=start_to_close,
    )


# ── 1. Fail-closed decoration, settings, and boot validation ──────────


class _SamplePayload(BaseModel):
    x: int


class _SampleDep:
    pass


@pytest.mark.parametrize("bad_value", [1, 0, "true", None], ids=["int1", "int0", "str", "none"])
def test_actor_isolate_rejects_non_bool(bad_value: object) -> None:
    def handler(payload: _SamplePayload) -> None:
        del payload

    with pytest.raises(TypeError, match="isolate must be a bool"):
        actor(isolate=bad_value)(handler)  # type: ignore[arg-type]


def test_actor_isolate_rejects_async_handler() -> None:
    async def async_handler(payload: _SamplePayload) -> None:
        del payload

    with pytest.raises(ValueError, match="async def"):
        actor(isolate=True)(async_handler)


def test_actor_isolate_rejects_job_context() -> None:
    def ctx_handler(payload: _SamplePayload, ctx: JobContext[_SamplePayload]) -> None:
        del payload, ctx

    ctx_handler.__qualname__ = "ctx_handler"
    with pytest.raises(ValueError, match="JobContext"):
        actor(isolate=True)(ctx_handler)


def test_actor_isolate_rejects_di_dependencies_naming_offenders() -> None:
    def di_handler(
        payload: _SamplePayload,
        *,
        beta_dep: _SampleDep,
        alpha_dep: _SampleDep,
    ) -> None:
        del payload, alpha_dep, beta_dep

    di_handler.__qualname__ = "di_handler"
    with pytest.raises(ValueError, match=r"alpha_dep, beta_dep"):
        actor(isolate=True)(di_handler)


def test_actor_isolate_rejects_lambda() -> None:
    with pytest.raises(ValueError, match="lambda"):
        actor(isolate=True)(lambda p: p)  # type: ignore[arg-type]


def test_actor_isolate_rejects_local_closure() -> None:
    def local_fn(payload: _SamplePayload) -> None:
        del payload

    with pytest.raises(ValueError, match="local functions"):
        actor(isolate=True)(local_fn)


def test_actor_isolate_rejects_main_and_missing_module() -> None:
    def main_fn(payload: _SamplePayload) -> None:
        del payload

    main_fn.__qualname__ = "main_fn"
    main_fn.__module__ = "__main__"
    with pytest.raises(ValueError, match="__main__"):
        actor(isolate=True)(main_fn)

    def orphan_fn(payload: _SamplePayload) -> None:
        del payload

    orphan_fn.__qualname__ = "orphan_fn"
    orphan_fn.__module__ = ""
    with pytest.raises(ValueError, match="cannot be imported"):
        actor(isolate=True)(orphan_fn)


def test_settings_isolate_defaults_and_validation() -> None:
    s = _settings()
    assert s.isolate_pool_size is None
    assert 1 <= s.resolved_isolate_pool_size <= s.max_concurrency
    assert s.isolate_max_tasks_per_child == 1000
    assert s.isolate_max_memory_mb is None
    assert s.isolate_startup_timeout == 30.0
    assert s.isolate_kill_grace == 2.0

    explicit = _settings(
        TASKQ_MAX_CONCURRENCY="4",
        TASKQ_ISOLATE_POOL_SIZE="3",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="50",
        TASKQ_ISOLATE_MAX_MEMORY_MB="512",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
        TASKQ_ISOLATE_KILL_GRACE="0.5",
    )
    assert explicit.resolved_isolate_pool_size == 3
    assert explicit.isolate_max_tasks_per_child == 50
    assert explicit.isolate_max_memory_mb == 512
    assert explicit.isolate_startup_timeout == 15.0
    assert explicit.isolate_kill_grace == 0.5


def test_settings_isolate_pool_size_exceeding_max_concurrency_rejected() -> None:
    with pytest.raises(DotEnvValidationError, match="isolate_pool_size"):
        _settings(TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="3")


@pytest.mark.parametrize("bad_float", ["nan", "inf", "-inf"])
@pytest.mark.parametrize("env_key", ["TASKQ_ISOLATE_STARTUP_TIMEOUT", "TASKQ_ISOLATE_KILL_GRACE"])
def test_settings_isolate_rejects_non_finite_floats(env_key: str, bad_float: str) -> None:
    with pytest.raises(DotEnvValidationError):
        _settings(**{env_key: bad_float})


def test_boot_resolvability_rejects_unbound_actor_and_non_posix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import taskq.worker._isolate as isolate_mod
    from tests._ns_patch import module_ns_proxy

    # Unbound target resolves to plain function, not ActorRef -> rejected loudly.
    with pytest.raises(ValueError, match="expected an ActorRef"):
        verify_isolated_actors_resolvable({unbound_isolated_actor.name: unbound_isolated_actor})

    # Non-POSIX platform refuses boot loudly (never degrades to threads).
    monkeypatch.setattr(isolate_mod, "os", module_ns_proxy(os, name="nt"))
    with pytest.raises(RuntimeError, match="POSIX"):
        verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})


def test_zero_cost_gate_returns_empty_when_no_isolated_actors() -> None:
    @actor
    async def plain_async(payload: ComputeInput) -> ComputeOutput:
        return ComputeOutput(result=payload.value, pid=os.getpid(), label="plain")

    assert verify_isolated_actors_resolvable({plain_async.name: plain_async}) == []
    assert verify_isolated_actors_resolvable({}) == []
    assert verify_isolated_actors_resolvable(None) == []


def test_isolate_modules_have_zero_asyncpg_transitive_import() -> None:
    code = (
        "import sys; "
        "import taskq.worker._isolate, taskq.worker._isolate_child; "
        "assert 'asyncpg' not in sys.modules, list(k for k in sys.modules if 'asyncpg' in k)"
    )
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal argv invoking current Python interpreter to check import boundary.
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def test_stall_remedy_recommends_isolate_and_keeps_chunk_guidance() -> None:
    remedy = remedy_for_kind(KIND_GIL_HELD)
    assert "@actor(isolate=True)" in remedy
    assert "chunk" in remedy


async def test_dispatch_one_job_fails_closed_when_isolated_pool_is_none() -> None:
    backend = InMemoryBackend(clock=SystemClock())
    settings = _settings(TASKQ_MAX_CONCURRENCY="2")
    registry = ProviderRegistry()
    scope_containers: dict[Scope, ProcessScope | ThreadScope | LoopScope] = {}
    resolver = make_resolver(registry, scope_containers)  # type: ignore[arg-type]
    process_scope = ProcessScope(resolver=resolver)
    thread_scope = ThreadScope(resolver=resolver)
    loop_scope = LoopScope(resolver=resolver)
    scope_containers[Scope.PROCESS] = process_scope
    scope_containers[Scope.THREAD] = thread_scope
    scope_containers[Scope.LOOP] = loop_scope

    slot_pool_acquired = False

    class _SentinelSlotPool:
        async def acquire(self, timeout: float | None = None) -> object:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
            nonlocal slot_pool_acquired
            del timeout
            slot_pool_acquired = True
            raise AssertionError("slot_pool must not be acquired for isolate=True actors")

    deps = SimpleNamespace(
        settings=settings,
        slot_pool=_SentinelSlotPool(),
        worker_pool=None,
        redis_client=None,
        progress_buffers={},
        progress_dirty_event=asyncio.Event(),
        pending_publish_tasks=set(),
        disowned_jobs=set(),
        isolated_pool=None,
    )
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=backend,
    )
    job = _make_job(compute_isolated.name, {"value": 5})

    with pytest.raises(RuntimeError, match=r"deps\.isolated_pool is None"):
        await dispatch_one_job(
            backend=backend,
            deps=deps,  # type: ignore[arg-type]
            job=job,
            worker_id=new_uuid(),
            registry=registry,
            process_scope=process_scope,
            thread_scope=thread_scope,
            loop_scope=loop_scope,
            actor_ref=compute_isolated,  # type: ignore[arg-type]
            actor_config=compute_isolated.config,
            clock=SystemClock(),
            enqueuer=enqueuer,
        )
    assert slot_pool_acquired is False


# ── 2. Sustained 1.5s GIL spin under live LoopLagWatchdog ─────────────


async def test_sustained_gil_spin_keeps_parent_loop_and_watchdog_healthy() -> None:
    install_fork_guard()
    take_parent_fork_event()  # clear any pre-existing state

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    )
    specs = verify_isolated_actors_resolvable({spin_gil_isolated.name: spin_gil_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()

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
            result_max_bytes=settings.result_max_bytes,
            result_adapter=spin_gil_isolated.result_adapter,
        )
        done.set()
        await asyncio.gather(sibling_task, hb_task)
    finally:
        done.set()
        watchdog.stop()
        await pool.close()

    assert isinstance(res.typed_result, object)
    assert res.result_bytes is not None
    out = spin_gil_isolated.result_adapter.validate_json(res.result_bytes)
    assert out is not None
    assert out.pid != os.getpid()
    assert out.iterations > 0
    assert lag_warnings == [], f"unexpected event-loop lag warnings: {lag_warnings}"
    assert sibling_ticks >= 20, f"parent event loop stalled (only {sibling_ticks} sibling ticks)"
    assert heartbeat_ticks >= 5
    assert take_parent_fork_event() is None


# ── 3. 2-slot start_to_close hard kill & sibling isolation ────────────


async def test_two_slot_start_to_close_kills_offender_and_preserves_sibling(
    tmp_path: Path,
) -> None:
    backend = InMemoryBackend(clock=SystemClock())
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_KILL_GRACE="0.15",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
    )
    registry_map = {
        spin_gil_isolated.name: spin_gil_isolated,
        compute_isolated.name: compute_isolated,
    }
    specs = verify_isolated_actors_resolvable(registry_map)
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()

    worker_id = new_uuid()
    initial_pids = set(pool.slot_pids().values())
    assert len(initial_pids) == 2 and None not in initial_pids

    marker_a = tmp_path / "job_a.pid"
    job_a = _make_job(
        spin_gil_isolated.name,
        SpinInput(duration_seconds=30.0, ignore_sigterm=True, marker_file=str(marker_a)).model_dump(
            mode="json"
        ),
        worker_id=worker_id,
        start_to_close=timedelta(milliseconds=350),
    )
    job_b = _make_job(compute_isolated.name, {"value": 21, "label": "sibling"}, worker_id=worker_id)
    # Seed rows in backend so mark_failed_or_retry / mark_succeeded land cleanly.
    backend._jobs[job_a.id] = job_a
    backend._jobs[job_b.id] = job_b

    deps = SimpleNamespace(
        settings=settings,
        slot_pool=None,
        worker_pool=None,
        redis_client=None,
        progress_buffers={},
        progress_dirty_event=asyncio.Event(),
        pending_publish_tasks=set(),
        disowned_jobs=set(),
        isolated_pool=pool,
        shutdown_started_at=None,
    )
    di_reg = ProviderRegistry()
    scopes: dict[Scope, ProcessScope | ThreadScope | LoopScope] = {}
    resolver = make_resolver(di_reg, scopes)  # type: ignore[arg-type]
    p_scope = ProcessScope(resolver=resolver)
    t_scope = ThreadScope(resolver=resolver)
    l_scope = LoopScope(resolver=resolver)
    scopes[Scope.PROCESS] = p_scope
    scopes[Scope.THREAD] = t_scope
    scopes[Scope.LOOP] = l_scope
    enqueuer = SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend)

    task_a: asyncio.Task[Any] | None = None
    try:
        task_a = asyncio.create_task(
            dispatch_one_job(
                backend=backend,
                deps=deps,  # type: ignore[arg-type]
                job=job_a,
                worker_id=worker_id,
                registry=di_reg,
                process_scope=p_scope,
                thread_scope=t_scope,
                loop_scope=l_scope,
                actor_ref=spin_gil_isolated,  # type: ignore[arg-type]
                actor_config=spin_gil_isolated.config,
                clock=SystemClock(),
                enqueuer=enqueuer,
            )
        )
        await wait_for_condition(
            marker_a.exists, timeout=5.0, description="Job A to start in child"
        )
        killed_pid = int(marker_a.read_text(encoding="utf-8").strip())
        assert killed_pid in initial_pids

        # Run Job B concurrently while Job A is spinning on the other slot.
        outcome_b = await dispatch_one_job(
            backend=backend,
            deps=deps,  # type: ignore[arg-type]
            job=job_b,
            worker_id=worker_id,
            registry=di_reg,
            process_scope=p_scope,
            thread_scope=t_scope,
            loop_scope=l_scope,
            actor_ref=compute_isolated,  # type: ignore[arg-type]
            actor_config=compute_isolated.config,
            clock=SystemClock(),
            enqueuer=enqueuer,
        )
        assert outcome_b == "scheduled" or outcome_b == "succeeded"
        assert outcome_b == "succeeded"
        row_b = await backend.get(job_b.id)
        assert row_b is not None and row_b.status == "succeeded"
        out_b = ComputeOutput.model_validate(row_b.result)
        assert out_b.result == 42
        assert out_b.pid in initial_pids and out_b.pid != killed_pid

        # Job A hits start_to_close, escalates SIGTERM->SIGKILL, and reaps cleanly.
        outcome_a = await task_a
        assert outcome_a == "scheduled"  # transient retry after start_to_close
        assert _pid_is_gone(killed_pid), f"killed child PID {killed_pid} was not reaped"

        # Wait for replacement slot to respawn with a brand-new PID.
        await wait_for_condition(
            lambda: all(p is not None for p in pool.slot_pids().values()),
            timeout=10.0,
            description="replacement slot respawn",
        )
        new_pids = set(pool.slot_pids().values())
        assert out_b.pid in new_pids, "sibling slot PID should remain untouched"
        assert killed_pid not in new_pids
        assert len(new_pids) == 2

        # Job C runs on the recovered pool and succeeds.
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


# ── 4. Forced cancel, mid-flight SIGKILL crash, pre-send dead-slot ────


async def test_forced_cancellation_escalates_sigterm_to_sigkill_and_reaps(tmp_path: Path) -> None:
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
        TASKQ_ISOLATE_KILL_GRACE="0.15",
    )
    specs = verify_isolated_actors_resolvable(
        {spin_gil_isolated.name: spin_gil_isolated, compute_isolated.name: compute_isolated}
    )
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()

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
                result_max_bytes=settings.result_max_bytes,
                on_reap_task=reap_tasks.append,
            )
        )
        await wait_for_condition(marker.exists, timeout=5.0, description="child to trap SIGTERM")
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
        await pool.close()


async def test_mid_flight_sigkill_logs_scrubbed_stderr_and_bypasses_retry_classifier() -> None:
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    )
    specs = verify_isolated_actors_resolvable(
        {
            crash_with_deny_classifier.name: crash_with_deny_classifier,
            compute_isolated.name: compute_isolated,
        }
    )
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()

    secret_token = "postgresql://admin:SuperSecretPass123@db.internal:5432/prod"
    try:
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
                result_max_bytes=settings.result_max_bytes,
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

        # IsolatedProcessCrashedError MUST bypass deny_all_classifier and follow
        # the static transient RetryPolicy!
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

        # Under non_retryable static policy, it fails terminally.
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

        # Sibling slot continues serving cleanly, and crashed slot respawns.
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
            result_max_bytes=settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(ok_res.typed_result, ComputeOutput)
        assert ok_res.typed_result.result == 22
    finally:
        await pool.close()


async def test_pre_send_dead_slot_recovers_transparently() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        old_pid = pool.slot_pids()[0]
        assert old_pid is not None
        os.kill(old_pid, signal.SIGKILL)
        # Wait until kernel marks child exited so pre-send observes dead slot.
        proc = pool._slots[0].proc
        assert proc is not None
        await proc.wait()

        res = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=15).model_dump_json(),
            result_max_bytes=settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(res.typed_result, ComputeOutput)
        assert res.typed_result.result == 30
        assert res.typed_result.pid != old_pid
    finally:
        await pool.close()


async def test_unrecoverable_pre_send_releases_job_refunding_attempt() -> None:
    backend = InMemoryBackend(clock=SystemClock())
    worker_id = new_uuid()
    job = _make_job(
        compute_isolated.name, {"value": 3}, worker_id=worker_id, attempt=1, max_attempts=3
    )
    backend._jobs[job.id] = job

    async def _fail_presend(_job: JobRow, _ctx: Any) -> object:
        raise IsolatedPoolUnavailableError("spawn permanently failed")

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
    assert row.metadata.get("released_reason") == "isolate-pool-unavailable"


# ── 5. RetryClassifier parity, control signals, SystemExit, redaction ─


async def test_retry_classifier_control_signals_system_exit_and_redaction_parity() -> None:
    backend = InMemoryBackend(clock=SystemClock())
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_RESULT_MAX_BYTES="2048",
    )
    specs = verify_isolated_actors_resolvable(
        {
            control_and_error_isolated.name: control_and_error_isolated,
            oversized_result_isolated.name: oversized_result_isolated,
            compute_isolated.name: compute_isolated,
        }
    )
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()

    worker_id = new_uuid()
    deps = SimpleNamespace(
        settings=settings,
        slot_pool=None,
        worker_pool=None,
        redis_client=None,
        progress_buffers={},
        progress_dirty_event=asyncio.Event(),
        pending_publish_tasks=set(),
        disowned_jobs=set(),
        isolated_pool=pool,
        shutdown_started_at=None,
    )
    di_reg = ProviderRegistry()
    scopes: dict[Scope, ProcessScope | ThreadScope | LoopScope] = {}
    resolver = make_resolver(di_reg, scopes)  # type: ignore[arg-type]
    p_scope = ProcessScope(resolver=resolver)
    t_scope = ThreadScope(resolver=resolver)
    l_scope = LoopScope(resolver=resolver)
    scopes[Scope.PROCESS] = p_scope
    scopes[Scope.THREAD] = t_scope
    scopes[Scope.LOOP] = l_scope
    enqueuer = SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend)

    async def _run(ref: Any, payload: dict[str, object]) -> tuple[str, JobRow]:
        job = _make_job(ref.name, payload, worker_id=worker_id, attempt=1, max_attempts=3)
        backend._jobs[job.id] = job
        outcome = await dispatch_one_job(
            backend=backend,
            deps=deps,  # type: ignore[arg-type]
            job=job,
            worker_id=worker_id,
            registry=di_reg,
            process_scope=p_scope,
            thread_scope=t_scope,
            loop_scope=l_scope,
            actor_ref=ref,
            actor_config=ref.config,
            clock=SystemClock(),
            enqueuer=enqueuer,
        )
        updated = await backend.get(job.id)
        assert updated is not None
        return outcome, updated

    try:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None

        # 1. Custom non_retryable_exceptions + tors credential scrubbing
        secret_uri = "postgresql://user:TopSecret987@db.example.com:5432/app"
        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="non_retryable", secret_text=secret_uri).model_dump(mode="json"),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "CustomNonRetryableError"
        assert row.error_class != "IsolatedActorError"
        assert "TopSecret987" not in (row.error_message or "")
        assert "TopSecret987" not in (row.error_traceback or "")

        # 2. Attribute-inspecting retry_classifier: 429 with Retry-After -> Retry(12s)
        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="api_status", status_code=429, retry_after_seconds=12.0).model_dump(
                mode="json"
            ),
        )
        assert outcome == "scheduled"
        assert row.status == "scheduled"
        assert row.error_class == "ApiStatusError"

        # 3. Attribute-inspecting retry_classifier: 404 -> non_retryable Fail
        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="api_status", status_code=404).model_dump(mode="json"),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "ApiStatusError"

        # 4. Control signals: Snooze, RetryAfter, ReservationUnavailable
        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="snooze", delay_seconds=7.0).model_dump(mode="json"),
        )
        assert outcome == "scheduled"
        assert row.snooze_count == 1

        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="retry_after", delay_seconds=9.0, consume_budget=False).model_dump(
                mode="json"
            ),
        )
        assert outcome == "scheduled"
        assert row.attempt == 0  # consume_budget=False refunds attempt

        with pytest.raises(ReservationUnavailable) as res_exc:
            await pool.execute(
                actor_name=control_and_error_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ControlInput(
                    action="reservation",
                    bucket_name="ext-api",
                    delay_seconds=4.0,
                    source="rate_limit",
                ).model_dump_json(),
                result_max_bytes=settings.result_max_bytes,
            )
        assert res_exc.value.bucket_name == "ext-api"
        assert res_exc.value.retry_after == timedelta(seconds=4.0)
        assert res_exc.value.source == "rate_limit"

        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(
                action="reservation",
                bucket_name="ext-api",
                delay_seconds=4.0,
                source="rate_limit",
            ).model_dump(mode="json"),
        )
        assert outcome == "scheduled"
        assert row.metadata.get("awaiting") == "reservation:ext-api"

        # 5. SystemExit inside child: child stays alive (same PID!) and job records SystemExit
        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="system_exit", exit_code=42).model_dump(mode="json"),
        )
        assert row.error_class == "SystemExit"
        assert pool.slot_pids()[0] == child_pid, "SystemExit must not kill the worker child"

        # 6. Pydantic ValidationError input redaction (include_input=False, include_url=False)
        secret_input = "not-an-int-secret-payload-value-XYZ999"
        outcome, row = await _run(
            control_and_error_isolated,
            ControlInput(action="pydantic_validation", secret_text=secret_input).model_dump(
                mode="json"
            ),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert secret_input not in (row.error_message or "")
        assert secret_input not in (row.error_traceback or "")
        assert "errors.pydantic.dev" not in (row.error_message or "")
        assert "errors.pydantic.dev" not in (row.error_traceback or "")

        # 7. Oversized result fails in-child with ResultTooLarge (non-retryable)
        outcome, row = await _run(
            oversized_result_isolated,
            OversizedInput(size_bytes=4096).model_dump(mode="json"),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "ResultTooLarge"

        # 8. on_success hook receives typed R reconstructed via result_adapter
        received: list[object] = []
        original_on_success = compute_isolated.on_success
        compute_isolated.on_success = lambda _row, res: received.append(res)
        try:
            outcome, row = await _run(compute_isolated, {"value": 6, "label": "hook"})
            assert outcome == "succeeded"
            assert len(received) == 1
            assert isinstance(received[0], ComputeOutput)
            assert received[0].result == 12
        finally:
            compute_isolated.on_success = original_on_success
    finally:
        await pool.close()


async def test_in_memory_backend_runs_isolated_actor_in_process() -> None:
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
    assert result.pid == os.getpid(), "InMemoryBackend executes isolate=True in-process via thread"


# ── 6. Recycling, stream flood, fencing/cap, FD/orphan hygiene, boot ──


async def test_max_tasks_per_child_recycling_replaces_pid() -> None:
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="2",
    )
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        pid1 = pool.slot_pids()[0]
        assert pid1 is not None
        for i in range(2):
            res = await pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=i).model_dump_json(),
                result_max_bytes=settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.pid == pid1

        # After 2 tasks, slot recycles asynchronously to a fresh generation & PID.
        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != pid1,
            timeout=10.0,
            description="slot to recycle after max_tasks_per_child",
        )
        pid2 = pool.slot_pids()[0]
        assert pid2 is not None and pid2 != pid1
        assert _pid_is_gone(pid1)
        assert pool.slot_generations()[0] == 2
    finally:
        await pool.close()


async def test_max_memory_mb_recycling_replaces_pid() -> None:
    # 1 MiB threshold is guaranteed below any Python interpreter's RSS.
    settings = _settings(
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="1000",
        TASKQ_ISOLATE_MAX_MEMORY_MB="1",
    )
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        pid1 = pool.slot_pids()[0]
        assert pid1 is not None
        await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=1).model_dump_json(),
            result_max_bytes=settings.result_max_bytes,
        )
        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != pid1,
            timeout=10.0,
            description="slot to recycle after exceeding max_memory_mb",
        )
        assert _pid_is_gone(pid1)
    finally:
        await pool.close()


async def test_stdout_stderr_flood_never_deadlocks_and_stays_bounded() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({flood_streams_isolated.name: flood_streams_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        # 256 KiB per stream exceeds default OS pipe buffer (64 KiB) by 4x.
        res = await asyncio.wait_for(
            pool.execute(
                actor_name=flood_streams_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=FloodInput(bytes_per_stream=256 * 1024).model_dump_json(),
                result_max_bytes=settings.result_max_bytes,
                result_adapter=flood_streams_isolated.result_adapter,
            ),
            timeout=10.0,
        )
        assert res.result_bytes is not None
        out = flood_streams_isolated.result_adapter.validate_json(res.result_bytes)
        assert out is not None and out.written == 256 * 1024
        assert len(pool._slots[0].stdout_ring.tail_text()) <= 8192
        assert len(pool._slots[0].stderr_ring.tail_text()) <= 8192
    finally:
        await pool.close()


async def test_fence_mismatch_and_oversized_frame_fail_closed() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        # 1. Fence mismatch: inject a response with wrong request_id.
        slot = pool._slots[0]
        old_pid = slot.proc.pid if slot.proc is not None else None
        assert old_pid is not None

        async def _forged_read(_s: Any) -> dict[str, object]:
            return {
                "op": "ok",
                "slot_id": _s.slot_id,
                "generation": _s.generation,
                "request_id": "forged-request-id",
                "result_json": None,
            }

        orig_read = pool._read_frame
        pool._read_frame = _forged_read  # type: ignore[method-assign]
        try:
            with pytest.raises(IsolatedProcessCrashedError) as exc_info:
                await pool.execute(
                    actor_name=compute_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ComputeInput(value=1).model_dump_json(),
                    result_max_bytes=settings.result_max_bytes,
                )
            assert exc_info.value.reason == "fence_mismatch"
            assert _pid_is_gone(old_pid)
        finally:
            pool._read_frame = orig_read  # type: ignore[method-assign]

        # Wait for replacement slot to respawn.
        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != old_pid,
            timeout=10.0,
            description="replacement slot after fence violation",
        )

        # 2. Oversized inbound frame header fails closed BEFORE reading body.
        oversized_reader = asyncio.StreamReader()
        oversized_reader.feed_data(FRAME_HEADER_STRUCT.pack(pool._max_inbound_frame_bytes + 1))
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
                result_max_bytes=settings.result_max_bytes,
            )
        assert cap_exc.value.reason == "frame_too_large"
        assert _pid_is_gone(pid_before_cap)
    finally:
        await pool.close()


async def test_zero_orphan_pids_and_zero_fd_leaks_across_open_close_cycles() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="2")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})

    # Warm up once to stabilize interpreter caches, then measure FD baseline.
    warm = IsolatedProcessPool(specs=specs, settings=settings)
    await warm.open()
    await warm.close()

    baseline_fds = _open_fd_count()
    seen_pids: list[int] = []
    for _ in range(3):
        pool = IsolatedProcessPool(specs=specs, settings=settings)
        await pool.open()
        pids = [p for p in pool.slot_pids().values() if p is not None]
        assert len(pids) == 2
        seen_pids.extend(pids)
        res = await pool.execute(
            actor_name=compute_isolated.name,
            job_id=new_job_id(),
            attempt=1,
            payload_json=ComputeInput(value=4).model_dump_json(),
            result_max_bytes=settings.result_max_bytes,
            result_adapter=compute_isolated.result_adapter,
        )
        assert isinstance(res.typed_result, ComputeOutput)
        assert res.typed_result.result == 8
        await pool.close()
        for pid in pids:
            assert _pid_is_gone(pid), f"child PID {pid} survived pool.close()"

    if baseline_fds >= 0:
        after_fds = _open_fd_count()
        assert after_fds <= baseline_fds + 2, (
            f"FD leak detected across open/close cycles: before={baseline_fds}, after={after_fds}"
        )


async def test_kill_all_isolated_pgids_terminates_live_children() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        pid = pool.slot_pids()[0]
        assert pid is not None
        kill_all_isolated_pgids()
        proc = pool._slots[0].proc
        assert proc is not None
        rc = await asyncio.wait_for(proc.wait(), timeout=5.0)
        assert rc == -signal.SIGKILL
        assert _pid_is_gone(pid)
    finally:
        await pool.close()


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


def test_parse_response_rejects_nan_and_negative_control_delays() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)

    with pytest.raises(Exception, match="finite"):
        pool._parse_response_frame(
            {"op": "control", "kind": "snooze", "delay_seconds": math.nan},
            result_max_bytes=65536,
            result_adapter=None,
        )
    with pytest.raises(Exception, match="finite"):
        pool._parse_response_frame(
            {"op": "control", "kind": "snooze", "delay_seconds": -1.0},
            result_max_bytes=65536,
            result_adapter=None,
        )
    with pytest.raises(Exception, match="source invalid"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "b",
                "retry_after_seconds": 1.0,
                "source": "bogus",
            },
            result_max_bytes=65536,
            result_adapter=None,
        )
    # Keep wire serializer smoke check covered.
    assert _json_dumps({"ok": True}) == b'{"ok":true}'


async def test_worker_bootstrap_zero_cost_gate_and_real_isolated_lifecycle() -> None:
    """``_main`` spawns zero isolated child processes when no ``isolate=True``
    actor is registered, and pre-warms + cleanly reaps the real process pool
    before disarming the watchdog when an ``isolate=True`` actor is present."""
    from collections.abc import AsyncGenerator
    from contextlib import AsyncExitStack, asynccontextmanager

    from taskq.testing.health import unique_health_sock_path
    from taskq.worker._bootstrap import _main
    from taskq.worker.deps import WorkerDeps
    from tests.conftest import _FakePool

    @actor
    async def plain_actor(payload: ComputeInput) -> ComputeOutput:
        return ComputeOutput(result=payload.value, pid=os.getpid(), label="plain")

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_HEALTH_ENABLED="false",
        TASKQ_WATCHDOG_ENABLED="false",
        TASKQ_HEALTH_SOCKET_PATH=unique_health_sock_path("isolate_boot"),
    )

    observed_pools: list[IsolatedProcessPool | None] = []
    observed_pids: list[int] = []

    def _make_fake_open_deps() -> Any:
        @asynccontextmanager
        async def _open(_s: WorkerSettings, **_kw: object) -> AsyncGenerator[WorkerDeps, None]:
            pool = _FakePool()
            async with AsyncExitStack() as inc_stack:
                deps = WorkerDeps(
                    settings=_s,
                    dispatcher_pool=pool,  # type: ignore[arg-type]
                    heartbeat_pool=pool,  # type: ignore[arg-type]
                    worker_pool=pool,  # type: ignore[arg-type]
                    notify_conn=None,
                    leader_conn=None,
                    _exit_stack=inc_stack,
                )
                yield deps

        return _open

    async def _noop_loop(*args: Any, **kwargs: Any) -> None:
        del args, kwargs
        return

    async def _shutdown_immediately(
        deps: WorkerDeps,
        _local_queue: Any,
        shutdown_event: asyncio.Event,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        observed_pools.append(deps.isolated_pool)
        if deps.isolated_pool is not None:
            for p in deps.isolated_pool.slot_pids().values():
                if p is not None:
                    observed_pids.append(p)
            res = await deps.isolated_pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=25, label="boot").model_dump_json(),
                result_max_bytes=deps.settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.result == 50
            assert res.typed_result.pid != os.getpid()
        shutdown_event.set()

    class _NoopLeader:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        async def run(self, shutdown_event: asyncio.Event) -> None:
            await shutdown_event.wait()

    async def _wait_shutdown(
        _deps: Any,
        _wid: Any,
        shutdown_event: asyncio.Event,
        *_a: Any,
        **_kw: Any,
    ) -> None:
        await shutdown_event.wait()

    async def _wait_flush(*args: Any, **kwargs: Any) -> None:
        del kwargs
        shutdown_event = args[5]
        await shutdown_event.wait()

    async def _wait_queue_caps(
        _deps: Any, _backend: Any, _rl: Any, shutdown_event: asyncio.Event
    ) -> None:
        await shutdown_event.wait()

    async def _wait_consumer(
        _deps: Any, _q: Any, shutdown_event: asyncio.Event, **_kw: Any
    ) -> None:
        await shutdown_event.wait()

    async def _fake_register(*_a: Any, **_kw: Any) -> Any:
        return new_uuid()

    async def _fake_deregister(*_a: Any, **_kw: Any) -> bool:
        return True

    async def _fake_noop(*_a: Any, **_kw: Any) -> None:
        return

    with (
        patch("taskq.worker._bootstrap.open_worker_deps", _make_fake_open_deps()),
        patch("taskq.worker._bootstrap._refuse_boot_on_pending_migrations", _fake_noop),
        patch("taskq.worker._bootstrap.sync_actor_config", _fake_noop),
        patch("taskq.worker._bootstrap.refresh_subscribed_queue_caps", _fake_noop),
        patch("taskq.worker._bootstrap.install_signal_handlers", lambda *_a, **_kw: None),
        patch("taskq.worker._bootstrap.heartbeat_loop", _wait_shutdown),
        patch("taskq.worker._bootstrap.progress_flush_loop", _wait_flush),
        patch("taskq.worker._bootstrap.notify_listener_loop", _noop_loop),
        patch("taskq.worker._bootstrap.MaintenanceLeader", _NoopLeader),
        patch("taskq.worker._bootstrap.queue_config_refresh_loop", _wait_queue_caps),
        patch("taskq.worker.run.register_worker", _fake_register),
        patch("taskq.worker.run.deregister_worker", _fake_deregister),
        patch("taskq.worker.run.producer_loop", _shutdown_immediately),
        patch("taskq.worker.run.di_consumer_loop", _wait_consumer),
    ):
        # 1. Zero-cost gate: plain async actor spawns ZERO child processes.
        rc_plain = await _main(settings, actor_registry={plain_actor.name: plain_actor})
        assert rc_plain == 0
        assert observed_pools == [None]

        # 2. Isolated actor: pre-warms pool, runs job in child PID, reaps on exit.
        rc_iso = await _main(settings, actor_registry={compute_isolated.name: compute_isolated})
        assert rc_iso == 0
        assert len(observed_pools) == 2
        assert observed_pools[1] is not None
        assert observed_pools[1].closed is True
        assert observed_pids, "expected pre-warmed child PID"
        for pid in observed_pids:
            assert _pid_is_gone(pid), f"child PID {pid} survived worker shutdown"
