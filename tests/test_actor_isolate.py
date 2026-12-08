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
    IsolatedActorError,
    IsolatedPayloadTooLargeError,
    IsolatedProcessCrashedError,
    IsolatedResultValidationError,
    JobContext,
    JobsClient,
    ReservationUnavailable,
    WorkerSettings,
    actor,
)
from taskq._di import ProviderRegistry
from taskq._di.scopes import LoopScope, ProcessScope, ThreadScope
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
    IsolatedActorSpec,
    IsolatedPoolSaturatedError,
    IsolatedPoolUnavailableError,
    IsolatedProcessPool,
    _BoundedByteRing,
    _child_env,
    _drain_stream,
    _ProtocolViolationError,
    verify_isolated_actors_resolvable,
)
from taskq.worker._isolate_child import (
    MAX_HEADER_FRAME_BYTES,
    MAX_INBOUND_FRAME_BYTES,
    _bound_error_frame,
    resolve_isolated_actor_ref,
)
from taskq.worker._watchdog import (
    LoopLagWatchdog,
    LoopLiveness,
    _isolated_pgids,
    kill_all_isolated_pgids,
)
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import WorkerDeps
from taskq.worker.dispatch import dispatch_one_job
from tests._di_scopes import BootstrappedScopes, make_scopes
from tests._isolate_actors import (
    ComputeInput,
    ComputeOutput,
    ControlInput,
    DescendantHelperInput,
    ExtensibleInput,
    FloodInput,
    LargeErrorInput,
    MemoryFootprintInput,
    MemoryFootprintOutput,
    OversizedInput,
    OversizedOutput,
    PersistedHookOutput,
    RowsInput,
    RowsOutput,
    SpinInput,
    aliased_extra_payload_isolated,
    attempt_aware_classifier_isolated,
    batch_payload_isolated,
    cancelled_in_body_isolated,
    compute_isolated,
    control_and_error_isolated,
    crash_with_deny_classifier,
    escape_dense_result_isolated,
    extensible_payload_isolated,
    flood_streams_isolated,
    invalid_return_classifier_isolated,
    large_error_isolated,
    large_system_exit_isolated,
    masked_and_excluded_isolated,
    memory_footprint_isolated,
    negative_delay_classifier_isolated,
    oversized_result_isolated,
    quote_dense_result_isolated,
    raising_classifier_isolated,
    side_effect_only_isolated,
    spawn_descendant_and_sleep_isolated,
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


@asynccontextmanager
async def _dispatch_harness(
    *,
    settings: WorkerSettings,
    isolated_pool: IsolatedProcessPool | None,
    slot_pool: Any = None,
    bootstrapped: bool = False,
) -> AsyncGenerator[_DispatchHarness, None]:
    """Parameterized ``dispatch_one_job`` harness sharing one ``WorkerDeps`` setup."""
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
    enqueuer = SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend)
    if bootstrapped:
        async with BootstrappedScopes(registry, settings=settings) as scopes:
            yield _DispatchHarness(
                backend=backend,
                settings=settings,
                deps=deps,
                worker_id=new_uuid(),
                registry=registry,
                process_scope=scopes.process_scope,
                thread_scope=scopes.thread_scope,
                loop_scope=scopes.loop_scope,
                enqueuer=enqueuer,
            )
    else:
        process_scope, thread_scope, loop_scope = make_scopes(registry)
        yield _DispatchHarness(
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


def _test_subprocess_env() -> dict[str, str]:
    """Checkout-first ``PYTHONPATH`` covering both ``src/`` and the repository root."""
    env = _child_env()
    repo_root = str(Path(__file__).resolve().parents[1])
    parts = [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p]
    if repo_root not in parts:
        parts.append(repo_root)
    env["PYTHONPATH"] = os.pathsep.join(parts)
    return env


# ── Fail-closed decoration, settings, and boot validation ─────────────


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

    # Explicit empty string disables task-count recycling while unset keeps 1000.
    disabled_recycle = _settings(TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="")
    assert disabled_recycle.isolate_max_tasks_per_child is None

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
        env=_child_env(),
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

    async with _dispatch_harness(
        settings=_settings(TASKQ_MAX_CONCURRENCY="2"),
        isolated_pool=None,
        slot_pool=_SentinelSlotPool(),
    ) as harness:
        with pytest.raises(RuntimeError, match=r"deps\.isolated_pool is None"):
            await harness.run(compute_isolated, {"value": 5})
    assert slot_pool_acquired is False


# ── Sustained GIL spin under live LoopLagWatchdog ─────────────────────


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


# ── Multi-slot start_to_close hard kill & sibling isolation ───────────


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


# ── Cancellation, backpressure drain, crash recovery, pre-send ────────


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
    assert any(e.get("event") == "isolated-pool-unavailable-release" for e in logs)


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
    assert any(e.get("event") == "isolated-pool-saturated-release" for e in logs)
    assert not any(e.get("event") == "isolated-pool-unavailable-release" for e in logs)


# ── Focused per-behavior IPC & consumer parity tests ──────────────────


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
        assert "TopSecret987" not in (row.error_message or "")
        assert "TopSecret987" not in (row.error_traceback or "")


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
        assert secret_input not in (row.error_message or "")
        assert secret_input not in (row.error_traceback or "")
        assert "errors.pydantic.dev" not in (row.error_message or "")
        assert "errors.pydantic.dev" not in (row.error_traceback or "")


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


# ── Result adaptation & raw-attachment framing ────────────────────────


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


# ── Bounded acquire, respawn cleanup, close inspection, hygiene ───────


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

        await wait_for_condition(
            lambda: pool.slot_pids()[0] is not None and pool.slot_pids()[0] != pid_before_cap,
            timeout=10.0,
            description="replacement slot after header-cap violation",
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
        env=_test_subprocess_env(),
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


def test_parse_response_rejects_malformed_protocol_frames() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)

    with pytest.raises(_ProtocolViolationError, match="unknown response op"):
        pool._parse_response_frame({"op": "unknown_op"})

    # Attachment-length & result_len contract rejections.
    with pytest.raises(_ProtocolViolationError, match="unexpected result attachment"):
        pool._parse_response_frame({"op": "ok", "result_len": None}, result_bytes=b"{}")
    with pytest.raises(_ProtocolViolationError, match="result_len must be non-negative int"):
        pool._parse_response_frame({"op": "ok", "result_len": True}, result_bytes=b"{}")
    with pytest.raises(_ProtocolViolationError, match="attachment length mismatch"):
        pool._parse_response_frame({"op": "ok", "result_len": 10}, result_bytes=b"abc")

    # Control-frame rejections.
    with pytest.raises(_ProtocolViolationError, match="finite"):
        pool._parse_response_frame({"op": "control", "kind": "snooze", "delay_seconds": math.nan})
    with pytest.raises(_ProtocolViolationError, match="finite"):
        pool._parse_response_frame({"op": "control", "kind": "snooze", "delay_seconds": -1.0})
    with pytest.raises(_ProtocolViolationError, match="consume_budget must be bool"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "retry_after",
                "delay_seconds": 1.0,
                "consume_budget": "yes",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="bucket_name must be non-empty str"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "",
                "retry_after_seconds": 1.0,
                "source": "reservation",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="source invalid"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "b",
                "retry_after_seconds": 1.0,
                "source": "bogus",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="unknown control kind"):
        pool._parse_response_frame({"op": "control", "kind": "pause"})

    # Cancelled & error frame rejections.
    with pytest.raises(_ProtocolViolationError, match="cancelled message must be str"):
        pool._parse_response_frame({"op": "cancelled", "message": 123})
    with pytest.raises(_ProtocolViolationError, match="malformed error response fields"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
            }
        )
    with pytest.raises(_ProtocolViolationError, match="invalid override_kind"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "ValueError",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
                "override_kind": "forever",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="unknown classifier_warning event"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "ValueError",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
                "classifier_warning": {"event": "bogus"},
            }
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
        with structlog.testing.capture_logs() as plain_logs:
            rc_plain = await _main(settings, actor_registry={plain_actor.name: plain_actor})
        assert rc_plain == 0
        assert observed_pools == [None]
        assert not [
            e for e in plain_logs if e.get("event") == "shutdown-budget-exceeds-termination-grace"
        ], "non-isolated worker at default 90s termination grace must not emit budget warning"

        with structlog.testing.capture_logs() as iso_logs:
            rc_iso = await _main(settings, actor_registry={compute_isolated.name: compute_isolated})
        assert rc_iso == 0
        assert len(observed_pools) == 2
        assert observed_pools[1] is not None
        assert observed_pools[1].closed is True
        assert observed_pids, "expected pre-warmed child PID"
        for pid in observed_pids:
            assert _pid_is_gone(pid), f"child PID {pid} survived worker shutdown"
        budget_warnings = [
            e for e in iso_logs if e.get("event") == "shutdown-budget-exceeds-termination-grace"
        ]
        assert len(budget_warnings) == 1
        assert budget_warnings[0]["has_isolated_actors"] is True
        assert budget_warnings[0]["worst_case_seconds"] == 91.0
        assert budget_warnings[0]["termination_grace_period"] == 90.0


# ── Error-frame bounds, payload fidelity, release deadlines, RSS, CPU ─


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
        assert not isinstance(exc_info.value, IsolatedProcessCrashedError)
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
            "classifier_warning": None,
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
        assert not isinstance(exc_info.value, IsolatedProcessCrashedError)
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
            e.get("event") in ("isolated-worker-crashed", "isolated-pool-unavailable-release")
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
        assert not isinstance(exc_info.value, IsolatedProcessCrashedError)
        assert exc_info.value.remote_error_class == "PayloadValidationError"
        assert exc_info.value.is_non_retryable is True
        assert "... [truncated]" in exc_info.value.remote_error_traceback
        assert pool.slot_pids()[0] == child_pid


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


async def test_shutdown_unstarted_release_honours_deadline_arm_and_signals() -> None:
    """When the take-to-register shutdown release crosses ``schedule_to_close``,
    the consumer reports ``"failed"`` and fires terminal hooks."""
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
    fake_pool = _FakePool()
    deps = WorkerDeps(
        settings=_settings(),
        dispatcher_pool=cast("Any", fake_pool),
        heartbeat_pool=cast("Any", fake_pool),
        worker_pool=cast("Any", fake_pool),
        notify_conn=None,
        leader_conn=None,
        shutdown_started_at=100.0,
    )

    exhausted: list[tuple[JobRow, BaseException]] = []
    original_hook = compute_isolated.on_retry_exhausted
    compute_isolated.on_retry_exhausted = lambda r, e: exhausted.append((r, e))
    try:

        async def _never_runs(_job: JobRow, _ctx: Any) -> object:
            raise AssertionError("body must not start during shutdown")

        outcome = await consume_one_job(
            backend,
            job,
            worker_id,
            deps=deps,
            run_actor=_never_runs,
            actor_config=compute_isolated.config,
            payload_type=compute_isolated.payload_type,
            clock=SystemClock(),
        )
    finally:
        compute_isolated.on_retry_exhausted = original_hook

    row = await backend.get(job.id)
    assert row is not None
    assert row.status == "failed"
    assert outcome == "failed"
    assert len(exhausted) == 1


@pytest.mark.parametrize("mode", ["write_failed", "fenced_noop"])
async def test_shutdown_unstarted_release_returns_noop_on_write_failure_and_fence_miss(
    mode: Literal["write_failed", "fenced_noop"],
) -> None:
    """When the take-to-register shutdown release fails its DB write (``None``)
    or is fenced out (``"noop"``), ``_release_shutdown_unstarted`` returns
    ``"noop"`` rather than falsely reporting ``"scheduled"``."""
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
        shutdown_started_at=100.0,
        disowned_jobs=disowned,
    )

    async def _never_runs(_job: JobRow, _ctx: Any) -> object:
        raise AssertionError("body must not start during shutdown")

    if mode == "write_failed":
        with patch.object(backend, "mark_snoozed", side_effect=OSError("db unreachable")):
            outcome = await consume_one_job(
                backend,
                job,
                worker_id,
                deps=deps,
                run_actor=_never_runs,
                actor_config=compute_isolated.config,
                payload_type=compute_isolated.payload_type,
                clock=SystemClock(),
            )
        assert outcome == "noop"
        assert job.id in disowned
    else:
        with (
            patch.object(backend, "mark_snoozed", return_value="noop"),
            patch.object(backend, "mark_cancelled", return_value=False),
        ):
            outcome = await consume_one_job(
                backend,
                job,
                worker_id,
                deps=deps,
                run_actor=_never_runs,
                actor_config=compute_isolated.config,
                payload_type=compute_isolated.payload_type,
                clock=SystemClock(),
            )
        assert outcome == "noop"
        assert job.id not in disowned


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


async def test_crash_stderr_tail_excludes_prior_successful_task_output() -> None:
    """Clearing ``stderr_ring`` at the start of each task guarantees output from
    an earlier task is never misattributed to a later crash."""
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
        await wait_for_condition(
            lambda: "PRIOR_TASK_STDERR_MARKER_111" in pool._slots[0].stderr_ring.tail_text(),
            timeout=5.0,
            description="first task stderr to reach parent drain ring",
        )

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
            s: Any, payload: dict[str, object], *, send_state: Any = None
        ) -> None:
            if payload.get("op") == "exec":
                raise BrokenPipeError("broken request pipe")
            await orig_write(s, payload, send_state=send_state)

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
            s: Any, payload: dict[str, object], *, send_state: Any = None
        ) -> None:
            paused_before_write.set()
            await asyncio.Event().wait()
            await orig_write(s, payload, send_state=send_state)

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


async def test_boolean_fence_values_rejected_as_fence_mismatch() -> None:
    """JSON booleans (e.g. ``True`` for ``slot_id == 1``) are rejected as
    ``fence_mismatch`` instead of matching integer fence tokens."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    ) as pool:
        # Acquire slot 0 and hold it so execute() uses slot 1 (slot_id == 1).
        held = await pool._acquire_slot()
        try:

            async def _bool_fence_read(
                s: Any, *, max_result_bytes: int | None = None
            ) -> tuple[dict[str, object], bytes | None]:
                del max_result_bytes
                # Send generation=True (bool) matching int 1 to test strict type narrowing.
                return (
                    {
                        "op": "ok",
                        "slot_id": True if s.slot_id == 1 else s.slot_id,
                        "generation": True,
                        "request_id": "ignored",
                        "result_len": None,
                    },
                    None,
                )

            orig_read = pool._read_frame
            pool._read_frame = _bool_fence_read  # type: ignore[method-assign]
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
            finally:
                pool._read_frame = orig_read  # type: ignore[method-assign]
        finally:
            pool._release_unstarted_slot(held)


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


async def test_worker_bootstrap_watchdog_enabled_closes_isolated_pool_before_reap_and_watchdog_cancel() -> (
    None
):
    """With ``TASKQ_WATCHDOG_ENABLED=true``, ``_main``'s teardown must close
    ``deps.isolated_pool`` BEFORE ``await_tracked_actor_reap()`` and
    ``shutdown_watchdog.cancel()``."""
    from taskq.testing.health import unique_health_sock_path
    from taskq.worker._bootstrap import _main
    from taskq.worker._watchdog import ShutdownWatchdog

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_HEALTH_ENABLED="false",
        TASKQ_WATCHDOG_ENABLED="true",
        TASKQ_TERMINATION_GRACE_PERIOD="100.0",
        TASKQ_HEALTH_SOCKET_PATH=unique_health_sock_path("isolate_wd_order"),
    )
    events: list[str] = []
    observed_pids: list[int] = []

    orig_pool_close = IsolatedProcessPool.close
    orig_watchdog_cancel = ShutdownWatchdog.cancel

    async def _traced_pool_close(self: IsolatedProcessPool) -> None:
        events.append("isolated_pool.close")
        await orig_pool_close(self)

    async def _traced_reap() -> None:
        events.append("await_tracked_actor_reap")

    async def _traced_watchdog_cancel(self: ShutdownWatchdog) -> None:
        events.append("shutdown_watchdog.cancel")
        await orig_watchdog_cancel(self)

    @asynccontextmanager
    async def _fake_open(_s: WorkerSettings, **_kw: object) -> AsyncGenerator[WorkerDeps, None]:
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

    async def _shutdown_with_stamp(
        deps: WorkerDeps,
        _local_queue: Any,
        shutdown_event: asyncio.Event,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        if deps.isolated_pool is not None:
            for p in deps.isolated_pool.slot_pids().values():
                if p is not None:
                    observed_pids.append(p)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        shutdown_event.set()

    class _NoopLeader:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        async def run(self, shutdown_event: asyncio.Event) -> None:
            await shutdown_event.wait()

    async def _wait_shutdown(*args: Any, **_kw: Any) -> None:
        for arg in args:
            if isinstance(arg, asyncio.Event):
                await arg.wait()
                return

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return

    async def _fake_register(*_a: Any, **_kw: Any) -> Any:
        return new_uuid()

    async def _fake_deregister(*_a: Any, **_kw: Any) -> bool:
        return True

    with (
        patch("taskq.worker._bootstrap.open_worker_deps", _fake_open),
        patch("taskq.worker._bootstrap._refuse_boot_on_pending_migrations", _noop),
        patch("taskq.worker._bootstrap.sync_actor_config", _noop),
        patch("taskq.worker._bootstrap.refresh_subscribed_queue_caps", _noop),
        patch("taskq.worker._bootstrap.install_signal_handlers", lambda *_a, **_kw: None),
        patch("taskq.worker._bootstrap.heartbeat_loop", _wait_shutdown),
        patch("taskq.worker._bootstrap.progress_flush_loop", _wait_shutdown),
        patch("taskq.worker._bootstrap.notify_listener_loop", _noop),
        patch("taskq.worker._bootstrap.MaintenanceLeader", _NoopLeader),
        patch("taskq.worker._bootstrap.queue_config_refresh_loop", _wait_shutdown),
        patch("taskq.worker._bootstrap.loop_watchdog_loop", _wait_shutdown),
        patch("taskq.worker._bootstrap.await_tracked_actor_reap", _traced_reap),
        patch.object(IsolatedProcessPool, "close", _traced_pool_close),
        patch.object(ShutdownWatchdog, "cancel", _traced_watchdog_cancel),
        patch("taskq.worker.run.register_worker", _fake_register),
        patch("taskq.worker.run.deregister_worker", _fake_deregister),
        patch("taskq.worker.run.producer_loop", _shutdown_with_stamp),
        patch("taskq.worker.run.di_consumer_loop", _wait_shutdown),
    ):
        rc = await _main(settings, actor_registry={compute_isolated.name: compute_isolated})

    assert rc == 0
    assert events[:3] == [
        "isolated_pool.close",
        "await_tracked_actor_reap",
        "shutdown_watchdog.cancel",
    ]
    assert observed_pids
    for pid in observed_pids:
        assert _pid_is_gone(pid)


async def test_close_honours_non_default_kill_grace_and_single_envelope(tmp_path: Path) -> None:
    """``close()`` honours non-default ``isolate_kill_grace`` beyond 5s (never
    truncated to ``CLOSE_TIMEOUT_SECS``) and bounds SIGTERM -> SIGKILL + reap
    cleanup strictly inside one monotonic deadline."""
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

    # Real SIGTERM-ignoring child: close() waits out kill_grace (0.4s), escalates to
    # SIGKILL, and reaps strictly inside the single published envelope (0.4 + 2.0 = 2.4s).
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
            await pool.close()
            elapsed = time.monotonic() - t0
            assert 0.35 <= elapsed <= isolated_pool_close_timeout(0.4)
            assert _pid_is_gone(child_pid)
        finally:
            if not exec_task.done():
                exec_task.cancel()
            with contextlib.suppress(BaseException):
                await exec_task


def test_available_cpu_count_respects_cgroup_quotas_and_fallback_chain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_available_cpu_count()`` caps affinity/host CPUs by finite Linux cgroup
    v2/v1 CPU quotas and walks every fallback branch cleanly."""
    import taskq.settings as settings_mod
    from tests._ns_patch import module_ns_proxy

    v2_file = tmp_path / "cpu.max"
    v1_quota = tmp_path / "cpu.cfs_quota_us"
    v1_period = tmp_path / "cpu.cfs_period_us"
    monkeypatch.setattr(settings_mod, "_CGROUP_V2_CPU_MAX", v2_file)
    monkeypatch.setattr(settings_mod, "_CGROUP_V1_QUOTA", v1_quota)
    monkeypatch.setattr(settings_mod, "_CGROUP_V1_PERIOD", v1_period)

    # 1. cgroup v2 numeric quota caps a larger host/affinity count.
    monkeypatch.setattr(settings_mod, "os", module_ns_proxy(os, process_cpu_count=lambda: 8))
    v2_file.write_text("200000 100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 2

    # Fractional cgroup v2 quota (0.5 CPU) floors to 1 instead of 0.
    v2_file.write_text("50000 100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 1

    # cgroup v2 "max" falls through to affinity count (does not over-restrict).
    v2_file.write_text("max 100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 8

    # 2. cgroup v1 numeric quota when v2 is absent.
    v2_file.unlink()
    v1_quota.write_text("300000\n", encoding="ascii")
    v1_period.write_text("100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 3

    # cgroup v1 unlimited (-1) falls back to affinity count.
    v1_quota.write_text("-1\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 8

    # 3. Fallback chain without cgroup files: process_cpu_count -> sched_getaffinity -> cpu_count -> 1.
    v1_quota.unlink()
    v1_period.unlink()

    monkeypatch.setattr(
        settings_mod,
        "os",
        module_ns_proxy(
            os,
            process_cpu_count=None,
            sched_getaffinity=lambda _pid: {0, 1, 2},
            cpu_count=lambda: 16,
        ),
    )
    assert settings_mod._available_cpu_count() == 3

    monkeypatch.setattr(
        settings_mod,
        "os",
        module_ns_proxy(
            os,
            process_cpu_count=None,
            sched_getaffinity=None,
            cpu_count=lambda: 6,
        ),
    )
    assert settings_mod._available_cpu_count() == 6

    monkeypatch.setattr(
        settings_mod,
        "os",
        module_ns_proxy(
            os,
            process_cpu_count=None,
            sched_getaffinity=None,
            cpu_count=lambda: None,
        ),
    )
    assert settings_mod._available_cpu_count() == 1
