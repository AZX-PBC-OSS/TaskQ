"""Real-process behavioral tests for ``@actor(isolate=True)`` process isolation."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import math
import os
import signal
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import patch
from uuid import UUID

import pytest
import structlog.testing
from dotenvmodel import ValidationError as DotEnvValidationError
from opentelemetry.metrics import CallbackOptions
from pydantic import BaseModel, TypeAdapter

from taskq import (
    IsolatedProcessCrashedError,
    IsolatedResultValidationError,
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
from taskq.actor import ActorRef
from taskq.backend._protocol import JobRow
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.obs._otel import _observe_isolate_pool_slots
from taskq.retry import Fail, JobRetryState, Retry, decide_after_failure
from taskq.testing import InMemoryBackend
from taskq.testing.assertions import wait_for_condition
from taskq.worker._consumer import consume_one_job
from taskq.worker._isolate import (
    FRAME_HEADER_STRUCT,
    IsolatedPoolUnavailableError,
    IsolatedProcessPool,
    _BoundedByteRing,
    _drain_stream,
    _ProtocolViolationError,
    verify_isolated_actors_resolvable,
)
from taskq.worker._watchdog import (
    LoopLagWatchdog,
    LoopLiveness,
    _isolated_pgids,
    kill_all_isolated_pgids,
)
from taskq.worker.deps import WorkerDeps
from taskq.worker.dispatch import dispatch_one_job
from tests._isolate_actors import (
    ComputeInput,
    ComputeOutput,
    ControlInput,
    FloodInput,
    OversizedInput,
    OversizedOutput,
    PersistedHookOutput,
    RowsInput,
    RowsOutput,
    SpinInput,
    cancelled_in_body_isolated,
    compute_isolated,
    control_and_error_isolated,
    crash_with_deny_classifier,
    escape_dense_result_isolated,
    flood_streams_isolated,
    invalid_return_classifier_isolated,
    masked_and_excluded_isolated,
    oversized_result_isolated,
    quote_dense_result_isolated,
    raising_classifier_isolated,
    side_effect_only_isolated,
    spin_gil_isolated,
    unbound_isolated_actor,
    wrong_shape_isolated,
)
from tests.conftest import _FakePool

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
    worker_id: UUID | None = None,
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: Literal["transient", "indefinite", "non_retryable"] = "transient",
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
        retry_kind=retry_kind,
        scheduled_at=now,
        created_at=now,
        started_at=now,
        locked_by_worker=worker_id,
        claim_epoch=1,
        start_to_close=start_to_close,
    )


@asynccontextmanager
async def _open_pool(
    actors: Sequence[ActorRef[Any, Any]],
    **setting_overrides: str,
) -> AsyncGenerator[IsolatedProcessPool, None]:
    """Open an ``IsolatedProcessPool`` for *actors* and guarantee ``close()`` on exit."""
    settings = _settings(**setting_overrides)
    specs = verify_isolated_actors_resolvable({ref.name: ref for ref in actors})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        yield pool
    finally:
        await pool.close()


@dataclass(slots=True)
class _DispatchHarness:
    """Typed ``dispatch_one_job`` test harness built on real ``WorkerDeps``."""

    backend: InMemoryBackend
    settings: WorkerSettings
    deps: WorkerDeps
    worker_id: UUID
    registry: ProviderRegistry
    process_scope: ProcessScope
    thread_scope: ThreadScope
    loop_scope: LoopScope
    enqueuer: SubJobEnqueuer

    async def run(
        self,
        actor_ref: ActorRef[Any, Any],
        payload: dict[str, object],
        *,
        attempt: int = 1,
        max_attempts: int = 3,
        retry_kind: Literal["transient", "indefinite", "non_retryable"] = "transient",
        start_to_close: timedelta | None = None,
    ) -> tuple[str, JobRow]:
        job = _make_job(
            actor_ref.name,
            payload,
            worker_id=self.worker_id,
            attempt=attempt,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            start_to_close=start_to_close,
        )
        self.backend._jobs[job.id] = job
        outcome = await dispatch_one_job(
            backend=self.backend,
            deps=self.deps,
            job=job,
            worker_id=self.worker_id,
            registry=self.registry,
            process_scope=self.process_scope,
            thread_scope=self.thread_scope,
            loop_scope=self.loop_scope,
            actor_ref=cast("ActorRef[BaseModel, BaseModel | None]", actor_ref),
            actor_config=actor_ref.config,
            clock=SystemClock(),
            enqueuer=self.enqueuer,
        )
        updated = await self.backend.get(job.id)
        assert updated is not None
        return outcome, updated


def _make_dispatch_harness(
    *,
    settings: WorkerSettings,
    isolated_pool: IsolatedProcessPool | None,
    slot_pool: Any = None,
) -> _DispatchHarness:
    backend = InMemoryBackend(clock=SystemClock())
    fake_pool = _FakePool()
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=cast("Any", fake_pool),
        heartbeat_pool=cast("Any", fake_pool),
        worker_pool=cast("Any", fake_pool),
        notify_conn=None,
        leader_conn=None,
        slot_pool=slot_pool,
        isolated_pool=isolated_pool,
    )
    registry = ProviderRegistry()
    scope_containers: dict[Scope, ProcessScope | ThreadScope | LoopScope] = {}
    resolver = make_resolver(registry, cast("Any", scope_containers))
    process_scope = ProcessScope(resolver=resolver)
    thread_scope = ThreadScope(resolver=resolver)
    loop_scope = LoopScope(resolver=resolver)
    scope_containers[Scope.PROCESS] = process_scope
    scope_containers[Scope.THREAD] = thread_scope
    scope_containers[Scope.LOOP] = loop_scope
    enqueuer = SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend)
    return _DispatchHarness(
        backend=backend,
        settings=settings,
        deps=deps,
        worker_id=new_uuid(),
        registry=registry,
        process_scope=process_scope,
        thread_scope=thread_scope,
        loop_scope=loop_scope,
        enqueuer=enqueuer,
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

    with pytest.raises(ValueError, match="expected an ActorRef"):
        verify_isolated_actors_resolvable({unbound_isolated_actor.name: unbound_isolated_actor})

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


async def test_dispatch_one_job_fails_closed_when_isolated_pool_is_none() -> None:
    slot_pool_acquired = False

    class _SentinelSlotPool:
        async def acquire(self, timeout: float | None = None) -> object:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
            nonlocal slot_pool_acquired
            del timeout
            slot_pool_acquired = True
            raise AssertionError("slot_pool must not be acquired for isolate=True actors")

    harness = _make_dispatch_harness(
        settings=_settings(TASKQ_MAX_CONCURRENCY="2"),
        isolated_pool=None,
        slot_pool=_SentinelSlotPool(),
    )

    with pytest.raises(RuntimeError, match=r"deps\.isolated_pool is None"):
        await harness.run(compute_isolated, {"value": 5})
    assert slot_pool_acquired is False


# ── 2. Sustained 1.5s GIL spin under live LoopLagWatchdog ─────────────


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


# ── 3. 2-slot start_to_close hard kill & sibling isolation ────────────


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

    harness = _make_dispatch_harness(settings=settings, isolated_pool=pool)
    initial_pids = set(pool.slot_pids().values())
    assert len(initial_pids) == 2 and None not in initial_pids

    marker_a = tmp_path / "job_a.pid"
    task_a: asyncio.Task[tuple[str, JobRow]] | None = None
    try:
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

        outcome_b, row_b = await harness.run(compute_isolated, {"value": 21, "label": "sibling"})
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


# ── 4. Cancellation, backpressure drain, crash recovery, pre-send ─────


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


async def test_cancel_during_backpressured_exec_drain_kills_generation_and_serves_next_job() -> (
    None
):
    """Cancelling while a ~300 KiB exec frame is draining kills/reaps the slot
    so the abandoned request cannot poison the next job with fence_mismatch."""
    async with _open_pool(
        [control_and_error_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_KILL_GRACE="0.15",
    ) as pool:
        slot = pool._slots[0]
        assert slot.writer is not None
        old_pid = pool.slot_pids()[0]
        assert old_pid is not None

        in_drain = asyncio.Event()
        real_drain = slot.writer.drain

        async def _observed_drain() -> None:
            in_drain.set()
            await real_drain()

        slot.writer.drain = _observed_drain  # type: ignore[method-assign]
        big_payload = ControlInput(action="noop", secret_text="Z" * 300_000).model_dump_json()

        task: asyncio.Task[Any] | None = None
        try:
            task = asyncio.create_task(
                pool.execute(
                    actor_name=control_and_error_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=big_payload,
                    result_max_bytes=pool._settings.result_max_bytes,
                )
            )
            await asyncio.wait_for(in_drain.wait(), timeout=10.0)
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert _pid_is_gone(old_pid), "child with partially written frame must be killed"

            res = await asyncio.wait_for(
                pool.execute(
                    actor_name=control_and_error_isolated.name,
                    job_id=new_job_id(),
                    attempt=1,
                    payload_json=ControlInput(action="noop").model_dump_json(),
                    result_max_bytes=pool._settings.result_max_bytes,
                    result_adapter=control_and_error_isolated.result_adapter,
                ),
                timeout=10.0,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.pid != old_pid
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


# ── 5. Focused per-behavior IPC & consumer parity tests ───────────────


async def test_non_retryable_exception_and_credential_scrubbing() -> None:
    async with _open_pool(
        [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
        secret_uri = "postgresql://user:TopSecret987@db.example.com:5432/app"
        outcome, row = await harness.run(
            control_and_error_isolated,
            ControlInput(action="non_retryable", secret_text=secret_uri).model_dump(mode="json"),
        )
        assert outcome == "failed"
        assert row.status == "failed"
        assert row.error_class == "CustomNonRetryableError"
        assert row.error_class != "IsolatedActorError"
        assert "TopSecret987" not in (row.error_message or "")
        assert "TopSecret987" not in (row.error_traceback or "")


async def test_retry_classifier_attribute_inspection_overrides() -> None:
    async with _open_pool(
        [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)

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

        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
        outcome, row = await harness.run(
            control_and_error_isolated, control_input.model_dump(mode="json")
        )
        assert outcome == "scheduled"
        if check_field == "awaiting":
            assert row.metadata.get("awaiting") == expected_value
        else:
            assert getattr(row, check_field) == expected_value


async def test_system_exit_preserves_child_pid_and_records_exit_code() -> None:
    async with _open_pool(
        [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
        _outcome, row = await harness.run(
            control_and_error_isolated,
            ControlInput(action="system_exit", exit_code=42).model_dump(mode="json"),
        )
        assert row.error_class == "SystemExit"
        assert pool.slot_pids()[0] == child_pid, "SystemExit must not kill the worker child"


async def test_pydantic_validation_error_redacts_input_and_url() -> None:
    async with _open_pool(
        [control_and_error_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
        secret_input = "not-an-int-secret-payload-value-XYZ999"
        outcome, row = await harness.run(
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


async def test_oversized_result_fails_in_child_as_non_retryable() -> None:
    async with _open_pool(
        [oversized_result_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_RESULT_MAX_BYTES="2048",
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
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
    async with _open_pool(
        [masked_and_excluded_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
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
    async with _open_pool(
        [side_effect_only_isolated], TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1"
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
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
    async with _open_pool(
        [cancelled_in_body_isolated, compute_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        child_pid = pool.slot_pids()[0]
        assert child_pid is not None
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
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
    async with _open_pool(
        [raising_classifier_isolated, invalid_return_classifier_isolated],
        TASKQ_MAX_CONCURRENCY="1",
        TASKQ_ISOLATE_POOL_SIZE="1",
    ) as pool:
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)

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


# ── 6. Result adaptation & raw-attachment framing regressions ─────────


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
        assert not isinstance(exc_info.value, IsolatedProcessCrashedError)
        assert exc_info.value.actor == compute_isolated.name
        assert pool.slot_state_counts()["busy"] == 0
        assert pool.slot_state_counts()["idle"] == 1
        assert pool.slot_pids()[0] == child_pid

        # 2. End-to-end dispatch with wrong-shaped return and on_success registered.
        harness = _make_dispatch_harness(settings=pool._settings, isolated_pool=pool)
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


# ── 7. Bounded acquire, respawn cleanup, close inspection, hygiene ────


async def test_acquire_slot_times_out_cleanly_even_if_slot_started_busy() -> None:
    """Every acquire attempt enforces one bounded deadline regardless of slot
    state snapshots, records wait latency, and persistent respawn failures
    escalate to ``error`` level."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="0.4",
    ) as pool:
        # Hold the single slot busy so the second waiter observes state=='busy' on entry.
        busy_slot = await pool._acquire_slot()
        assert busy_slot.state == "busy"

        # Now poison spawning and transition the slot into respawning so it never returns.
        async def _always_fail_spawn(_slot: Any) -> None:
            raise RuntimeError("spawn broken")

        pool._spawn_slot_locked = _always_fail_spawn  # type: ignore[method-assign]
        wait_samples: list[float] = []
        with (
            structlog.testing.capture_logs() as logs,
            patch(
                "taskq.worker._isolate.record_isolate_slot_wait",
                side_effect=wait_samples.append,
            ),
        ):
            waiter = asyncio.create_task(pool._acquire_slot())
            await asyncio.sleep(0.05)
            pool._schedule_respawn(busy_slot, with_backoff=False)
            with pytest.raises(IsolatedPoolUnavailableError, match="no healthy isolated worker"):
                await asyncio.wait_for(waiter, timeout=2.0)

            await wait_for_condition(
                lambda: busy_slot.consecutive_failures >= 3,
                timeout=3.0,
                description="respawn loop to reach error escalation threshold",
            )

        assert len(wait_samples) == 1
        assert wait_samples[0] >= 0.3
        timeout_logs = [e for e in logs if e.get("event") == "isolated-slot-acquire-timeout"]
        assert len(timeout_logs) == 1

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
            patch("taskq.worker._isolate.isolated_pool_close_timeout", return_value=0.05),
            structlog.testing.capture_logs() as logs,
        ):
            t0 = time.monotonic()
            await pool.close()
            elapsed = time.monotonic() - t0

        assert elapsed < 2.0, f"concurrent fallback reap took too long: {elapsed:.2f}s"
        for pid in pids:
            assert _pid_is_gone(pid)
        assert any(e.get("event") == "isolated-pool-close-timeout-force-killing" for e in logs)


async def test_drain_stream_ignores_closed_pipe_and_logs_unexpected_errors() -> None:
    class _BrokenPipeStream:
        async def read(self, _n: int) -> bytes:
            raise BrokenPipeError("pipe closed")

    class _EbadfStream:
        async def read(self, _n: int) -> bytes:
            raise OSError(errno.EBADF, "bad file descriptor")

    class _UnexpectedErrorStream:
        async def read(self, _n: int) -> bytes:
            raise RuntimeError("unexpected decode error")

    ring = _BoundedByteRing()
    with structlog.testing.capture_logs() as quiet_logs:
        await _drain_stream(cast("Any", _BrokenPipeStream()), ring, slot_id=0, stream_name="stderr")
        await _drain_stream(cast("Any", _EbadfStream()), ring, slot_id=0, stream_name="stdout")
    assert quiet_logs == []

    with structlog.testing.capture_logs() as err_logs:
        await _drain_stream(
            cast("Any", _UnexpectedErrorStream()), ring, slot_id=1, stream_name="stderr"
        )
    assert len(err_logs) == 1
    assert err_logs[0]["event"] == "isolated-stream-drain-failed"
    assert err_logs[0]["slot_id"] == 1
    assert err_logs[0]["stream"] == "stderr"
    assert err_logs[0]["error_type"] == "RuntimeError"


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
        assert len(pool._slots[0].stdout_ring.tail_text()) <= 8192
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
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != old_pid,
            timeout=10.0,
            description="replacement slot after fence violation",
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

    with pytest.raises(_ProtocolViolationError, match="finite"):
        pool._parse_response_frame(
            {"op": "control", "kind": "snooze", "delay_seconds": math.nan},
            result_max_bytes=65536,
        )
    with pytest.raises(_ProtocolViolationError, match="finite"):
        pool._parse_response_frame(
            {"op": "control", "kind": "snooze", "delay_seconds": -1.0},
            result_max_bytes=65536,
        )
    with pytest.raises(_ProtocolViolationError, match="source invalid"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "b",
                "retry_after_seconds": 1.0,
                "source": "bogus",
            },
            result_max_bytes=65536,
        )


async def test_worker_bootstrap_zero_cost_gate_and_real_isolated_lifecycle() -> None:
    """``_main`` spawns zero isolated child processes when no ``isolate=True``
    actor is registered, and pre-warms + cleanly reaps the real process pool
    before disarming the watchdog when an ``isolate=True`` actor is present."""
    from taskq.testing.health import unique_health_sock_path
    from taskq.worker._bootstrap import _main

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
                    dispatcher_pool=cast("Any", pool),
                    heartbeat_pool=cast("Any", pool),
                    worker_pool=cast("Any", pool),
                    notify_conn=None,
                    leader_conn=None,
                    _exit_stack=inc_stack,
                )
                yield deps

        return _open

    async def _noop_loop(*args: Any, **kwargs: Any) -> None:
        del args, kwargs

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
        rc_plain = await _main(settings, actor_registry={plain_actor.name: plain_actor})
        assert rc_plain == 0
        assert observed_pools == [None]

        rc_iso = await _main(settings, actor_registry={compute_isolated.name: compute_isolated})
        assert rc_iso == 0
        assert len(observed_pools) == 2
        assert observed_pools[1] is not None
        assert observed_pools[1].closed is True
        assert observed_pids, "expected pre-warmed child PID"
        for pid in observed_pids:
            assert _pid_is_gone(pid), f"child PID {pid} survived worker shutdown"
