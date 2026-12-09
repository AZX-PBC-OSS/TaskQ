"""Workgroup supervisor startup/teardown lifecycle, child port isolation, and two-child integration."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import socket
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest
import structlog.testing

from taskq.testing.assertions import wait_for_condition
from taskq.worker._workgroup_health import WorkgroupHealthServer, WorkgroupStartupError
from taskq.worker.health import HealthTcpBindError
from taskq.worker.workgroup import (
    SupervisorConfig,
    WorkerHealthConfig,
    WorkerSpec,
    WorkgroupConfig,
    _ChildState,
    _shutdown_children,
    _spawn_child,
    _validate_config,
    run_forever,
)
from tests._workgroup_health_child import (
    SMOKE_REGISTRY_REF,
    FakeChildProcess,
    http_request,
)

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent

# Dedicated non-ephemeral per-xdist-worker TCP port band (clear of Linux
# 32768-60999 / macOS 49152-65535 ephemeral ranges and _prom_review's 30000+
# band) so subprocess listeners never suffer bind-close-rebind EADDRINUSE races
# against parallel xdist workers or kernel/Docker ephemeral sockets.
_WORKGROUP_PORT_BASE: Final[int] = 28000
_WORKGROUP_PORT_STRIDE: Final[int] = 100
_next_port_offset: int = 0


def _free_tcp_port() -> int:
    global _next_port_offset
    worker = os.environ.get("PYTEST_XDIST_WORKER", "")
    worker_idx = int(worker[2:]) if worker.startswith("gw") and worker[2:].isdigit() else 0
    band_start = _WORKGROUP_PORT_BASE + worker_idx * _WORKGROUP_PORT_STRIDE
    for _ in range(_WORKGROUP_PORT_STRIDE):
        candidate = band_start + (_next_port_offset % _WORKGROUP_PORT_STRIDE)
        _next_port_offset += 1
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", candidate))
            except OSError:
                continue
            return candidate
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_real_child_launcher(
    real_exec: Callable[..., Awaitable[asyncio.subprocess.Process]],
) -> Callable[..., Awaitable[asyncio.subprocess.Process]]:
    """Build a subprocess launcher that redirects ``taskq worker`` to the checked-in child harness
    with ``<repo_root>/src`` and ``<repo_root>`` prepended to ``PYTHONPATH`` so children always
    import ``taskq`` from this checkout regardless of working directory or shared virtualenv."""

    async def launch_real_child(*cmd: object, **kwargs: Any) -> asyncio.subprocess.Process:
        worker_idx = list(cmd).index("worker")
        forwarded = [str(a) for a in cmd[worker_idx:]]
        base_env = kwargs.get("env")
        env = dict(base_env) if base_env is not None else os.environ.copy()
        env["PYTHONPATH"] = os.pathsep.join(
            part
            for part in (
                os.fspath(_REPO_ROOT / "src"),
                os.fspath(_REPO_ROOT),
                env.get("PYTHONPATH"),
            )
            if part
        )
        child_kwargs = {**kwargs, "env": env}
        return await real_exec(
            sys.executable,
            "-m",
            "tests._workgroup_health_child",
            *forwarded,
            **child_kwargs,
        )

    return launch_real_child


async def _wait_for_ready_with_child_diagnostics(
    condition: Callable[[], Awaitable[bool]],
    *,
    logs: Sequence[Mapping[str, Any]],
    timeout_secs: float,
    description: str,
) -> None:
    """Wait for *condition* and include captured child stdout/stderr and exit events on timeout."""
    try:
        await wait_for_condition(condition, timeout=timeout_secs, description=description)
    except AssertionError as exc:
        child_lines = [
            f"[{e.get('worker')}] {e.get('line')}"
            for e in logs
            if e.get("event") == "workgroup.child_output"
        ]
        child_exits = [
            f"worker={e.get('worker')} exit_code={e.get('exit_code')}"
            for e in logs
            if e.get("event") == "workgroup-child-exit"
        ]
        spawn_failures = [
            f"worker={e.get('worker')} error={e.get('exception.message') or e.get('exc_info') or e}"
            for e in logs
            if e.get("event") == "workgroup.spawn_failed"
        ]
        parts = [str(exc)]
        if child_exits:
            parts.append("child exits: " + "; ".join(child_exits))
        if spawn_failures:
            parts.append("spawn failures: " + "; ".join(spawn_failures))
        if child_lines:
            parts.append("child output:\n" + "\n".join(child_lines))
        else:
            parts.append("child output: <none captured>")
        raise AssertionError("\n".join(parts)) from exc


async def _wait_for_bound_port(logs: list[dict[str, Any]]) -> int:
    """Wait until the supervisor emits workgroup-health-http-server-started and return bound_port."""
    bound_port: int | None = None

    async def _started() -> bool:
        nonlocal bound_port
        for event in logs:
            if event.get("event") == "workgroup-health-http-server-started":
                port_val = event.get("bound_port")
                if isinstance(port_val, int) and port_val > 0:
                    bound_port = port_val
                    return True
        return False

    await wait_for_condition(
        _started,
        timeout=5.0,
        description="supervisor workgroup-health-http-server-started with bound_port",
    )
    assert bound_port is not None
    return bound_port


@dataclass(slots=True)
class _RunningSupervisor:
    """Handle to a running ``run_forever`` task with deterministic signal and log capture."""

    task: asyncio.Task[None]
    logs: list[dict[str, Any]]
    signal_handlers: dict[int, Callable[[], None]]
    spawned: asyncio.Event
    sigterm_registered: asyncio.Event

    def send_sigterm(self) -> None:
        self.signal_handlers[signal.SIGTERM]()

    async def wait_ready(self, *, timeout_secs: float = 5.0) -> None:
        await asyncio.wait_for(self.sigterm_registered.wait(), timeout=timeout_secs)
        await asyncio.wait_for(self.spawned.wait(), timeout=timeout_secs)

    async def wait_bound_port(self) -> int:
        return await _wait_for_bound_port(self.logs)


@contextlib.asynccontextmanager
async def _running_supervisor(
    config: WorkgroupConfig,
    *,
    config_name: str = "fake-supervisor.toml",
    launcher: Callable[..., Awaitable[Any]] | None = None,
    stop_timeout: float = 10.0,
) -> AsyncGenerator[_RunningSupervisor]:
    """Start ``run_forever`` with captured signal handlers, logs, and guaranteed teardown."""
    spawned = asyncio.Event()
    signal_handlers: dict[int, Callable[[], None]] = {}
    sigterm_registered = asyncio.Event()
    real_loop = asyncio.get_running_loop()

    async def _default_exec(*_args: object, **_kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    async def _wrapped_launcher(*args: object, **kwargs: object) -> Any:
        assert launcher is not None
        proc = await launcher(*args, **kwargs)
        spawned.set()
        return proc

    exec_side_effect = _wrapped_launcher if launcher is not None else _default_exec

    def _capture_handler(sig: int, handler: Callable[[], None]) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=exec_side_effect),
        patch.object(real_loop, "add_signal_handler", side_effect=_capture_handler),
    ):
        task = asyncio.create_task(run_forever(Path("/tmp") / config_name))  # noqa: S108
        sup = _RunningSupervisor(
            task=task,
            logs=logs,
            signal_handlers=signal_handlers,
            spawned=spawned,
            sigterm_registered=sigterm_registered,
        )
        failed = False
        try:
            yield sup
        except BaseException:
            failed = True
            raise
        finally:
            if not task.done():
                if signal.SIGTERM in signal_handlers:
                    signal_handlers[signal.SIGTERM]()
                else:
                    task.cancel()
                try:
                    await asyncio.wait_for(task, timeout=stop_timeout)
                except BaseException:
                    if not task.done():
                        task.cancel()
                        with contextlib.suppress(BaseException):
                            await task
                    if not failed:
                        raise


# ── Worker name validation ────────────────────────────────────────────


@pytest.mark.parametrize(
    "bad_name",
    [
        pytest.param("api/v2", id="forward-slash"),
        pytest.param("api\\v2", id="backslash"),
        pytest.param("..", id="dot-dot"),
        pytest.param(".", id="single-dot"),
        pytest.param("api\x00v2", id="nul-byte"),
        pytest.param("api v2", id="space"),
        pytest.param("api\nv2", id="newline"),
        pytest.param("api\n", id="trailing-newline"),
    ],
)
def test_validate_config_rejects_unsafe_worker_name_segments(bad_name: str) -> None:
    """Worker names that could escape /tmp or break AF_UNIX socket paths fail validation."""
    cfg = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        workers=[WorkerSpec(name=bad_name, queues=["default"])],
    )
    with pytest.raises(ValueError, match="safe single path segment"):
        _validate_config(cfg)


@pytest.mark.parametrize("good_name", ["api", "api.v2", "cron_worker-1"])
def test_validate_config_accepts_safe_worker_name_segments(good_name: str) -> None:
    """Single-segment ASCII worker names (letters, digits, '.', '_', '-') pass validation."""
    cfg = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        workers=[WorkerSpec(name=good_name, queues=["default"])],
    )
    _validate_config(cfg)


async def test_run_forever_programmatic_config_validates_before_spawning_children() -> None:
    """Programmatic run_forever(WorkgroupConfig) enforces _validate_config before spawning children."""
    config = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        workers=[WorkerSpec(name="api/v2", queues=["default"])],
    )
    spawn_calls = 0

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return FakeChildProcess()

    with (
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        pytest.raises(ValueError, match="safe single path segment"),
    ):
        await run_forever(config)

    assert spawn_calls == 0


# ── Supervisor startup, teardown ordering, and cancellation ────────────


async def test_run_forever_refuses_non_dev_missing_token_before_spawning_children(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("TASKQ_HEALTH_TOKEN", raising=False)
    monkeypatch.delenv("TASKQ_ENVIRONMENT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "true")
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=0, health_host="127.0.0.1"),
        workers=[WorkerSpec(name="api", queues=["default"])],
    )
    spawn_calls = 0

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return FakeChildProcess()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        pytest.raises(WorkgroupStartupError, match="TASKQ_HEALTH_TOKEN"),
    ):
        await run_forever(Path("/tmp/fake-auth-refusal.toml"))  # noqa: S108

    assert spawn_calls == 0


async def test_run_forever_bind_failure_raises_before_spawn_with_no_leaks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bind failure raises HealthTcpBindError before spawning children or opening health pool."""
    squatter = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    squatter.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    squatter.bind(("127.0.0.1", 0))
    squatter.listen(1)
    taken_port = int(squatter.getsockname()[1])

    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "valid-token")
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=taken_port, health_host="127.0.0.1"),
        workers=[
            WorkerSpec(
                name="api",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True),
            )
        ],
    )
    spawn_calls = 0
    pool_open_calls = 0

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return FakeChildProcess()

    async def fake_open_pool(**kwargs: object) -> Any:
        nonlocal pool_open_calls
        pool_open_calls += 1
        raise AssertionError("health pool must not open when TCP bind fails")

    try:
        with (
            patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
            patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
            patch("taskq.worker.workgroup.open_supervisor_health_pool", side_effect=fake_open_pool),
            pytest.raises(HealthTcpBindError) as exc_info,
        ):
            await run_forever(Path("/tmp/fake-bind-fail.toml"))  # noqa: S108
    finally:
        squatter.close()

    assert exc_info.value.host == "127.0.0.1"
    assert exc_info.value.port == taken_port
    assert isinstance(exc_info.value.__cause__, OSError)
    assert spawn_calls == 0
    assert pool_open_calls == 0


async def test_run_forever_closes_bound_tcp_listener_when_health_pool_open_exits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If open_supervisor_health_pool fails and calls sys.exit(1), the already-bound TCP listener closes."""
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "valid-token")
    bound_ports: list[int] = []
    real_start = WorkgroupHealthServer.start

    async def tracking_start(self: WorkgroupHealthServer) -> None:
        await real_start(self)
        assert self.bound_port is not None
        bound_ports.append(self.bound_port)

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=0, health_host="127.0.0.1"),
        workers=[
            WorkerSpec(
                name="api",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True),
            )
        ],
    )

    async def failing_pool(**kwargs: object) -> Any:
        raise OSError("pg unreachable")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch.object(WorkgroupHealthServer, "start", tracking_start),
        patch("taskq.worker.workgroup.open_supervisor_health_pool", side_effect=failing_pool),
        pytest.raises(SystemExit) as exc_info,
    ):
        await run_forever(Path("/tmp/fake-pool-fail.toml"))  # noqa: S108

    assert exc_info.value.code == 1
    assert len(bound_ports) == 1
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", bound_ports[0])


async def test_run_forever_clean_sigterm_tears_down_children_pool_then_listener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Clean SIGTERM unwinds in deterministic LIFO order: children_drained, pool_closed, listener_stopped."""
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "teardown-order-token")
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=0, health_host="127.0.0.1", shutdown_grace=2.0),
        workers=[
            WorkerSpec(
                name="api",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, check_interval=30.0, startup_grace=30.0),
            )
        ],
    )

    teardown_order: list[str] = []

    class _RecordingHealthPool:
        schema = "taskq"
        provider_backed = False
        pool = object()

        def request_reload(self) -> None:
            pass

        async def aclose(self) -> None:
            teardown_order.append("pool_closed")

    async def fake_open_pool(**_kwargs: object) -> _RecordingHealthPool:
        return _RecordingHealthPool()

    async def tracking_shutdown_children(*args: Any, **kwargs: Any) -> None:
        await _shutdown_children(*args, **kwargs)
        teardown_order.append("children_drained")

    real_stop = WorkgroupHealthServer.stop

    async def tracking_stop(self: WorkgroupHealthServer) -> None:
        await real_stop(self)
        teardown_order.append("listener_stopped")

    with (
        patch("taskq.worker.workgroup.open_supervisor_health_pool", side_effect=fake_open_pool),
        patch("taskq.worker.workgroup._child_health_check", new=AsyncMock(return_value=True)),
        patch("taskq.worker.workgroup._shutdown_children", side_effect=tracking_shutdown_children),
        patch.object(WorkgroupHealthServer, "stop", tracking_stop),
    ):
        async with _running_supervisor(config, config_name="fake-sigterm-order.toml") as sup:
            await sup.wait_ready()
            sup_port = await sup.wait_bound_port()

            live_status, _, _ = await http_request(
                "127.0.0.1",
                sup_port,
                "/live",
                headers=(("Authorization", "Bearer teardown-order-token"),),
            )
            assert live_status == 200

            sup.send_sigterm()
            await asyncio.wait_for(sup.task, timeout=3.0)
            logs = list(sup.logs)

    assert teardown_order == ["children_drained", "pool_closed", "listener_stopped"]
    assert any(e.get("event") == "workgroup-shutdown-complete" for e in logs)
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", sup_port)


async def test_run_forever_background_loop_failure_drains_children_tears_down_and_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fatal background supervision loop crash drains children, closes pool and listener in LIFO
    order, skips workgroup-shutdown-complete, and propagates the ExceptionGroup."""
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "bg-crash-token")
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=0, health_host="127.0.0.1", shutdown_grace=2.0),
        workers=[
            WorkerSpec(
                name="api",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, check_interval=30.0, startup_grace=30.0),
            )
        ],
    )

    teardown_order: list[str] = []
    child_proc = FakeChildProcess(pid=7001)

    class _RecordingHealthPool:
        schema = "taskq"
        provider_backed = False
        pool = object()

        def request_reload(self) -> None:
            pass

        async def aclose(self) -> None:
            teardown_order.append("pool_closed")

    async def fake_open_pool(**_kwargs: object) -> _RecordingHealthPool:
        return _RecordingHealthPool()

    async def launch_fake_child(*_args: object, **_kwargs: object) -> FakeChildProcess:
        return child_proc

    async def exploding_handle_child_exit(*_args: object, **_kwargs: object) -> float | None:
        raise RuntimeError("background supervision loop crashed")

    async def tracking_shutdown_children(*args: Any, **kwargs: Any) -> None:
        await _shutdown_children(*args, **kwargs)
        teardown_order.append("children_drained")

    real_stop = WorkgroupHealthServer.stop

    async def tracking_stop(self: WorkgroupHealthServer) -> None:
        await real_stop(self)
        teardown_order.append("listener_stopped")

    with (
        patch("taskq.worker.workgroup.open_supervisor_health_pool", side_effect=fake_open_pool),
        patch("taskq.worker.workgroup._child_health_check", new=AsyncMock(return_value=True)),
        patch("taskq.worker.workgroup._handle_child_exit", side_effect=exploding_handle_child_exit),
        patch("taskq.worker.workgroup._shutdown_children", side_effect=tracking_shutdown_children),
        patch.object(WorkgroupHealthServer, "stop", tracking_stop),
    ):
        async with _running_supervisor(
            config,
            config_name="fake-bg-crash.toml",
            launcher=launch_fake_child,
        ) as sup:
            await sup.wait_ready()
            sup_port = await sup.wait_bound_port()

            live_status, _, _ = await http_request(
                "127.0.0.1",
                sup_port,
                "/live",
                headers=(("Authorization", "Bearer bg-crash-token"),),
            )
            assert live_status == 200

            # Trigger liveness_monitor to call _handle_child_exit and crash mid-run.
            child_proc.set_returncode(1)
            with pytest.raises(ExceptionGroup) as exc_info:
                await asyncio.wait_for(sup.task, timeout=5.0)
            logs = list(sup.logs)

    assert any(
        isinstance(exc, RuntimeError) and "background supervision loop crashed" in str(exc)
        for exc in exc_info.value.exceptions
    )
    assert teardown_order == ["children_drained", "pool_closed", "listener_stopped"]
    assert any(e.get("event") == "workgroup-background-task-failed" for e in logs)
    assert not any(e.get("event") == "workgroup-shutdown-complete" for e in logs)
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", sup_port)


async def test_run_forever_cancellation_closes_bound_supervisor_health_listener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling run_forever closes the real bound ephemeral supervisor TCP listener."""
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "cancel-listener-token")
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=0, health_host="127.0.0.1", shutdown_grace=2.0),
        workers=[WorkerSpec(name="api", queues=["default"])],
    )

    async with _running_supervisor(config, config_name="fake-cancel-listener.toml") as sup:
        await sup.wait_ready()
        sup_port = await sup.wait_bound_port()

        # Confirm the ephemeral TCP listener is live before cancelling run_forever.
        live_status, _, live_body = await http_request(
            "127.0.0.1",
            sup_port,
            "/live",
            headers=(("Authorization", "Bearer cancel-listener-token"),),
        )
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        sup.task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(sup.task, timeout=3.0)

    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", sup_port)


@pytest.mark.parametrize(
    ("env_vars", "expected_require_token"),
    [
        pytest.param(
            {"TASKQ_ENVIRONMENT": "dev", "TASKQ_HEALTH_REQUIRE_TOKEN": "true"}, True, id="dev-env"
        ),
        pytest.param({"TASKQ_HEALTH_REQUIRE_TOKEN": "false"}, False, id="explicit-opt-out"),
    ],
)
async def test_run_forever_unauthenticated_mode_emits_single_no_token_warning(
    monkeypatch: pytest.MonkeyPatch,
    env_vars: dict[str, str],
    expected_require_token: bool,
) -> None:
    """Dev environment and TASKQ_HEALTH_REQUIRE_TOKEN=false serve unauthenticated with one warning."""
    monkeypatch.delenv("TASKQ_HEALTH_TOKEN", raising=False)
    monkeypatch.delenv("TASKQ_ENVIRONMENT", raising=False)
    for key, val in env_vars.items():
        monkeypatch.setenv(key, val)

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(health_port=0, health_host="127.0.0.1"),
        workers=[WorkerSpec(name="api", queues=["default"])],
    )

    async with _running_supervisor(config, config_name="fake-dev-warn.toml") as sup:
        await sup.wait_ready()
        sup.send_sigterm()
        await asyncio.wait_for(sup.task, timeout=3.0)
        logs = list(sup.logs)

    no_token_logs = [e for e in logs if e.get("event") == "workgroup-health-no-token"]
    assert len(no_token_logs) == 1
    assert no_token_logs[0]["health_require_token"] is expected_require_token


async def test_run_forever_health_enabled_false_skips_auth_and_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_HEALTH_ENABLED=false skips auth and binding, emitting a warning when a port is suppressed."""
    monkeypatch.delenv("TASKQ_HEALTH_TOKEN", raising=False)
    monkeypatch.delenv("TASKQ_ENVIRONMENT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "true")
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18600")

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        workers=[WorkerSpec(name="api", queues=["default"])],
    )

    async def fail_if_tcp_bound(*args: object, **kwargs: object) -> Any:
        raise AssertionError("TCP listener must not bind when TASKQ_HEALTH_ENABLED=false")

    with patch("asyncio.start_server", side_effect=fail_if_tcp_bound):
        async with _running_supervisor(config, config_name="fake-health-disabled.toml") as sup:
            await sup.wait_ready()
            sup.send_sigterm()
            await asyncio.wait_for(sup.task, timeout=3.0)
            logs_with_port = list(sup.logs)

    suppressed_warnings = [
        e for e in logs_with_port if e.get("event") == "workgroup-health-http-disabled-with-port"
    ]
    assert len(suppressed_warnings) == 1
    assert suppressed_warnings[0]["log_level"] == "warning"
    assert suppressed_warnings[0]["configured_port"] == 18600

    # Without a configured supervisor port, TASKQ_HEALTH_ENABLED=false stays silent.
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    with patch("asyncio.start_server", side_effect=fail_if_tcp_bound):
        async with _running_supervisor(
            config, config_name="fake-health-disabled-noport.toml"
        ) as sup:
            await sup.wait_ready()
            sup.send_sigterm()
            await asyncio.wait_for(sup.task, timeout=3.0)
            logs_no_port = list(sup.logs)

    assert not any(
        e.get("event") == "workgroup-health-http-disabled-with-port" for e in logs_no_port
    )


# ── Child spawn port isolation and environment neutralization ──────────


async def test_spawn_child_always_isolates_tcp_ports_and_strips_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_spawn_child always passes --no-health-tcp, --no-metrics-tcp/--metrics-port, and neutralizes
    both TaskQ and OTel Prometheus pull env vars while preserving non-prometheus OTel exporters."""
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18600")
    monkeypatch.setenv("TASKQ_METRICS_PORT", "19464")
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", "otlp,prometheus")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", "9464")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_HOST", "127.0.0.1")

    child_without_metrics = _ChildState(spec=WorkerSpec(name="alpha", queues=["default"]))
    child_with_metrics = _ChildState(
        spec=WorkerSpec(name="beta", queues=["default"], metrics_port=19501)
    )

    recorded: list[tuple[tuple[object, ...], dict[str, Any]]] = []

    async def fake_exec(*args: object, **kwargs: Any) -> FakeChildProcess:
        recorded.append((args, kwargs))
        return FakeChildProcess()

    with patch("asyncio.create_subprocess_exec", side_effect=fake_exec):
        await _spawn_child(child_without_metrics, "myapp.actors:registry", UUID(int=1))
        await _spawn_child(child_with_metrics, "myapp.actors:registry", UUID(int=1))

    for child in (child_without_metrics, child_with_metrics):
        for t in (child.stdout_task, child.stderr_task):
            if t is not None:
                t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await t

    args_a, kwargs_a = recorded[0]
    assert "--no-health-tcp" in args_a
    assert "--no-metrics-tcp" in args_a
    assert "--metrics-port" not in args_a
    assert "TASKQ_HEALTH_PORT" not in kwargs_a["env"]
    assert "TASKQ_METRICS_PORT" not in kwargs_a["env"]
    assert kwargs_a["env"]["OTEL_METRICS_EXPORTER"] == "otlp"
    assert "OTEL_EXPORTER_PROMETHEUS_PORT" not in kwargs_a["env"]
    assert "OTEL_EXPORTER_PROMETHEUS_HOST" not in kwargs_a["env"]

    args_b, kwargs_b = recorded[1]
    assert "--no-health-tcp" in args_b
    assert "--no-metrics-tcp" not in args_b
    idx = args_b.index("--metrics-port")
    assert args_b[idx + 1] == "19501"
    assert "TASKQ_HEALTH_PORT" not in kwargs_b["env"]
    assert "TASKQ_METRICS_PORT" not in kwargs_b["env"]
    assert "OTEL_EXPORTER_PROMETHEUS_PORT" not in kwargs_b["env"]
    assert kwargs_b["env"]["OTEL_EXPORTER_PROMETHEUS_HOST"] == "127.0.0.1"


async def test_run_forever_warns_ambient_metrics_port_only_when_worker_omits_explicit_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """workgroup-metrics-port-ignored fires once when at least one worker lacks metrics_port."""
    monkeypatch.setenv("TASKQ_METRICS_PORT", "19464")
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)

    config = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        workers=[
            WorkerSpec(name="alpha", queues=["default"], metrics_port=19501),
            WorkerSpec(name="beta", queues=["email"]),
        ],
    )

    async with _running_supervisor(config, config_name="fake-metrics-warn.toml") as sup:
        await sup.wait_ready()
        sup.send_sigterm()
        await asyncio.wait_for(sup.task, timeout=3.0)
        logs = list(sup.logs)

    ignored_warnings = [e for e in logs if e.get("event") == "workgroup-metrics-port-ignored"]
    assert len(ignored_warnings) == 1
    assert ignored_warnings[0]["port"] == 19464
    assert ignored_warnings[0]["workers_without_metrics_port"] == ["beta"]


@pytest.mark.parametrize(
    ("workers", "expect_warning"),
    [
        pytest.param(
            [
                WorkerSpec(name="alpha", queues=["default"], metrics_port=19501),
                WorkerSpec(name="beta", queues=["email"]),
            ],
            True,
            id="worker-without-metrics-port-warns",
        ),
        pytest.param(
            [
                WorkerSpec(name="alpha", queues=["default"], metrics_port=19501),
                WorkerSpec(name="beta", queues=["email"], metrics_port=19502),
            ],
            False,
            id="all-workers-explicit-metrics-port-silent",
        ),
    ],
)
async def test_run_forever_warns_ambient_otel_prometheus_pull_only_when_worker_omits_metrics_port(
    monkeypatch: pytest.MonkeyPatch,
    workers: list[WorkerSpec],
    expect_warning: bool,
) -> None:
    """workgroup-otel-prometheus-pull-ignored fires once with stripped var names (never values)
    when ambient OTel Prometheus pull env is present and at least one worker lacks metrics_port."""
    monkeypatch.delenv("TASKQ_METRICS_PORT", raising=False)
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", "otlp,prometheus")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", "19465")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_HOST", "127.0.0.1")

    config = WorkgroupConfig(actors=SMOKE_REGISTRY_REF, workers=workers)

    async with _running_supervisor(config, config_name="fake-otel-prom-warn.toml") as sup:
        await sup.wait_ready()
        sup.send_sigterm()
        await asyncio.wait_for(sup.task, timeout=3.0)
        logs = list(sup.logs)

    otel_warnings = [e for e in logs if e.get("event") == "workgroup-otel-prometheus-pull-ignored"]
    if not expect_warning:
        assert otel_warnings == []
        return

    assert len(otel_warnings) == 1
    warn = otel_warnings[0]
    assert warn["log_level"] == "warning"
    assert warn["workers_without_metrics_port"] == ["beta"]
    assert warn["stripped_env_vars"] == [
        "OTEL_EXPORTER_PROMETHEUS_HOST",
        "OTEL_EXPORTER_PROMETHEUS_PORT",
        "OTEL_METRICS_EXPORTER",
    ]
    # Env var values must never be logged in the warning.
    rendered = repr(warn)
    assert "19465" not in rendered
    assert "otlp,prometheus" not in rendered
    assert "127.0.0.1" not in rendered


# ── Real two-child subprocess port-isolation integration ───────────────


async def test_real_two_child_workgroup_isolates_inherited_health_and_metrics_ports(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real two-child subprocess regression (no Prometheus extra required): inherited
    TASKQ_HEALTH_PORT, TASKQ_METRICS_PORT, and .env overrides never cause child port collisions,
    and the supervisor binds ephemeral port 0 serving token-gated aggregate /live & /ready."""
    token = "integration-port-isolation-token"
    ambient_metrics_port = _free_tcp_port()

    # Write a .env with conflicting ports + DOTENV_OVERRIDE=true to verify children defeat .env too.
    (tmp_path / ".env").write_text(
        f"TASKQ_HEALTH_PORT=0\nTASKQ_METRICS_PORT={ambient_metrics_port}\n"
    )
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    monkeypatch.setenv("TASKQ_HEALTH_HOST", "127.0.0.1")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "0")
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", token)
    monkeypatch.setenv("TASKQ_METRICS_PORT", str(ambient_metrics_port))
    monkeypatch.setenv("TASKQ_METRICS_HOST", "127.0.0.1")
    monkeypatch.delenv("OTEL_METRICS_EXPORTER", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_PROMETHEUS_PORT", raising=False)

    launch_real_child = _make_real_child_launcher(asyncio.create_subprocess_exec)

    config = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        supervisor=SupervisorConfig(shutdown_grace=5.0),
        workers=[
            WorkerSpec(name="alpha", queues=["default"]),
            WorkerSpec(name="beta", queues=["email"]),
        ],
    )
    auth_hdr = (("Authorization", f"Bearer {token}"),)

    async with _running_supervisor(
        config,
        config_name="fake-two-child-iso.toml",
        launcher=launch_real_child,
    ) as sup:
        await sup.wait_ready()
        sup_port = await sup.wait_bound_port()

        # Unauthenticated request must fail with 401.
        unauth_status, unauth_hdrs, _ = await http_request("127.0.0.1", sup_port, "/ready")
        assert unauth_status == 401
        assert unauth_hdrs.get("www-authenticate") == "Bearer"

        async def _both_ready() -> bool:
            st, _, body = await http_request("127.0.0.1", sup_port, "/ready", headers=auth_hdr)
            if st != 200:
                return False
            data = json.loads(body)
            return data["ready"] is True and data["workers"] == {
                "alpha": {"ready": True},
                "beta": {"ready": True},
            }

        await _wait_for_ready_with_child_diagnostics(
            _both_ready,
            logs=sup.logs,
            timeout_secs=10.0,
            description="both workgroup children ready with inherited ports isolated",
        )

        live_status, _, live_body = await http_request(
            "127.0.0.1", sup_port, "/live", headers=auth_hdr
        )
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        # Ambient TASKQ_METRICS_PORT must remain unbound.
        with pytest.raises(OSError):
            await asyncio.open_connection("127.0.0.1", ambient_metrics_port)

        sup.send_sigterm()
        await asyncio.wait_for(sup.task, timeout=10.0)
        logs = list(sup.logs)

    child_exits = [e for e in logs if e.get("event") == "workgroup-child-exit"]
    assert child_exits == []
    ignored_warnings = [e for e in logs if e.get("event") == "workgroup-metrics-port-ignored"]
    assert len(ignored_warnings) == 1
    assert ignored_warnings[0]["workers_without_metrics_port"] == ["alpha", "beta"]
    for event in logs:
        assert token not in repr(event)


@pytest.mark.prometheus
async def test_real_two_child_workgroup_serves_distinct_explicit_worker_metrics_ports(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two real children with explicit distinct [[workers]].metrics_port each serve Prometheus
    metrics independently while defeating inherited ambient ports and staying warning-free."""
    pytest.importorskip("opentelemetry.exporter.prometheus")
    metrics_port_a = _free_tcp_port()
    metrics_port_b = _free_tcp_port()
    while metrics_port_b == metrics_port_a:
        metrics_port_b = _free_tcp_port()

    token = "integration-workgroup-metrics-token"
    ambient_metrics_port = _free_tcp_port()
    while ambient_metrics_port in {metrics_port_a, metrics_port_b}:
        ambient_metrics_port = _free_tcp_port()

    (tmp_path / ".env").write_text(
        f"TASKQ_HEALTH_PORT=0\nTASKQ_METRICS_PORT={ambient_metrics_port}\n"
    )
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    monkeypatch.setenv("TASKQ_HEALTH_HOST", "127.0.0.1")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "0")
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", token)
    monkeypatch.setenv("TASKQ_METRICS_PORT", str(ambient_metrics_port))
    monkeypatch.setenv("TASKQ_METRICS_HOST", "127.0.0.1")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", str(ambient_metrics_port))

    launch_real_child = _make_real_child_launcher(asyncio.create_subprocess_exec)

    config = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        supervisor=SupervisorConfig(shutdown_grace=5.0),
        workers=[
            WorkerSpec(name="alpha", queues=["default"], metrics_port=metrics_port_a),
            WorkerSpec(name="beta", queues=["email"], metrics_port=metrics_port_b),
        ],
    )
    auth_hdr = (("Authorization", f"Bearer {token}"),)

    async with _running_supervisor(
        config,
        config_name="fake-two-child-metrics.toml",
        launcher=launch_real_child,
    ) as sup:
        await sup.wait_ready()
        sup_port = await sup.wait_bound_port()

        async def _both_ready() -> bool:
            st, _, body = await http_request("127.0.0.1", sup_port, "/ready", headers=auth_hdr)
            if st != 200:
                return False
            data = json.loads(body)
            return data["ready"] is True and data["workers"] == {
                "alpha": {"ready": True},
                "beta": {"ready": True},
            }

        await _wait_for_ready_with_child_diagnostics(
            _both_ready,
            logs=sup.logs,
            timeout_secs=10.0,
            description="both workgroup children ready with explicit metrics_port listeners",
        )

        close_hdr = (("Connection", "close"),)
        ma_status, _, ma_body = await http_request(
            "127.0.0.1", metrics_port_a, "/metrics", headers=close_hdr
        )
        mb_status, _, mb_body = await http_request(
            "127.0.0.1", metrics_port_b, "/metrics", headers=close_hdr
        )
        assert ma_status == 200 and b"# HELP" in ma_body
        assert mb_status == 200 and b"# HELP" in mb_body
        with pytest.raises(OSError):
            await asyncio.open_connection("127.0.0.1", ambient_metrics_port)

        sup.send_sigterm()
        await asyncio.wait_for(sup.task, timeout=10.0)
        logs = list(sup.logs)

    # Every worker configured an explicit metrics_port, so no misleading warning was emitted.
    ignored_warnings = [e for e in logs if e.get("event") == "workgroup-metrics-port-ignored"]
    assert ignored_warnings == []
    otel_warnings = [e for e in logs if e.get("event") == "workgroup-otel-prometheus-pull-ignored"]
    assert otel_warnings == []
    for event in logs:
        assert token not in repr(event)


@pytest.mark.prometheus
async def test_real_two_child_workgroup_neutralizes_inherited_otel_prometheus_pull(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two workgroup children inheriting OTEL_METRICS_EXPORTER=prometheus without explicit
    metrics_port bind zero scrape ports and never collide on OTEL_EXPORTER_PROMETHEUS_PORT."""
    pytest.importorskip("opentelemetry.exporter.prometheus")
    inherited_prom_port = _free_tcp_port()
    token = "otel-isolation-token"

    monkeypatch.setenv("TASKQ_HEALTH_HOST", "127.0.0.1")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "0")
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", token)
    monkeypatch.delenv("TASKQ_METRICS_PORT", raising=False)
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", "prometheus")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", str(inherited_prom_port))
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_HOST", "127.0.0.1")

    launch_real_child = _make_real_child_launcher(asyncio.create_subprocess_exec)

    config = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        supervisor=SupervisorConfig(shutdown_grace=5.0),
        workers=[
            WorkerSpec(name="alpha", queues=["default"]),
            WorkerSpec(name="beta", queues=["email"]),
        ],
    )
    auth_hdr = (("Authorization", f"Bearer {token}"),)

    async with _running_supervisor(
        config,
        config_name="fake-otel-two-child.toml",
        launcher=launch_real_child,
    ) as sup:
        await sup.wait_ready()
        sup_port = await sup.wait_bound_port()

        async def _both_ready() -> bool:
            st, _, body = await http_request("127.0.0.1", sup_port, "/ready", headers=auth_hdr)
            if st != 200:
                return False
            data = json.loads(body)
            return data["ready"] is True and data["workers"] == {
                "alpha": {"ready": True},
                "beta": {"ready": True},
            }

        await _wait_for_ready_with_child_diagnostics(
            _both_ready,
            logs=sup.logs,
            timeout_secs=10.0,
            description="both children ready with OTEL_METRICS_EXPORTER=prometheus neutralized",
        )

        # Inherited Prometheus scrape port must stay unbound.
        with pytest.raises(OSError):
            await asyncio.open_connection("127.0.0.1", inherited_prom_port)

        sup.send_sigterm()
        await asyncio.wait_for(sup.task, timeout=10.0)
        logs = list(sup.logs)

    child_exits = [e for e in logs if e.get("event") == "workgroup-child-exit"]
    assert child_exits == []
    otel_warnings = [e for e in logs if e.get("event") == "workgroup-otel-prometheus-pull-ignored"]
    assert len(otel_warnings) == 1
    assert otel_warnings[0]["workers_without_metrics_port"] == ["alpha", "beta"]
    assert otel_warnings[0]["stripped_env_vars"] == [
        "OTEL_EXPORTER_PROMETHEUS_HOST",
        "OTEL_EXPORTER_PROMETHEUS_PORT",
        "OTEL_METRICS_EXPORTER",
    ]


async def test_cli_workgroup_start_subprocess_logs_ephemeral_bound_port_and_exits_cleanly(
    tmp_path: Path,
) -> None:
    """Real ``taskq workgroup start`` CLI subprocess initializes TaskQ logging and renders
    ``workgroup-health-http-server-started`` with the live OS-assigned ``bound_port`` for
    ``health_port = 0``, then exits 0 cleanly on SIGTERM."""
    token = "cli-ephemeral-port-token"
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        f'actors = "{SMOKE_REGISTRY_REF}"\n'
        "[supervisor]\n"
        'health_host = "127.0.0.1"\n'
        "health_port = 0\n"
        "backoff_initial = 30.0\n"
        "backoff_max = 30.0\n"
        "shutdown_grace = 5.0\n"
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
    )

    env = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
    env.update(
        {
            "DOTENV_READ_DOTFILES": "false",
            "TASKQ_ENVIRONMENT": "production",
            "TASKQ_HEALTH_TOKEN": token,
            "TASKQ_LOG_FORMAT": "json",
            "TASKQ_LOG_LEVEL": "INFO",
            # Pin unanswerable loopback DSNs so the spawned child worker never
            # falls back to a developer's local PostgreSQL instance on port 5432.
            "TASKQ_PG_DSN": "postgresql://invalid:invalid@127.0.0.1:1/invalid",
            "TASKQ_PG_DSN_DIRECT": "postgresql://invalid:invalid@127.0.0.1:1/invalid",
            "PYTHONPATH": os.pathsep.join(
                part
                for part in (
                    os.fspath(_REPO_ROOT / "src"),
                    os.fspath(_REPO_ROOT),
                    env.get("PYTHONPATH"),
                )
                if part
            ),
        }
    )

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "taskq",
        "workgroup",
        "start",
        str(config_path),
        cwd=os.fspath(_REPO_ROOT),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    assert proc.stdout is not None
    assert proc.stderr is not None

    stderr_lines: list[str] = []
    stdout_task = asyncio.create_task(proc.stdout.read())
    bound_host: str | None = None
    bound_port: int | None = None
    try:
        async with asyncio.timeout(15.0):
            while True:
                raw_line = await proc.stderr.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").rstrip()
                stderr_lines.append(line)
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if (
                    isinstance(record, dict)
                    and record.get("event") == "workgroup-health-http-server-started"
                ):
                    port_val = record.get("bound_port")
                    host_val = record.get("bound_host")
                    if isinstance(port_val, int) and port_val > 0 and isinstance(host_val, str):
                        bound_host = host_val
                        bound_port = port_val
                        break

        assert bound_host == "127.0.0.1"
        assert bound_port is not None, (
            "did not observe workgroup-health-http-server-started with bound_port "
            f"(rc={proc.returncode}); stderr:\n" + "\n".join(stderr_lines)
        )

        live_status, _, live_body = await http_request(
            bound_host,
            bound_port,
            "/live",
            headers=(("Authorization", f"Bearer {token}"),),
        )
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        proc.send_signal(signal.SIGTERM)
        remaining_stderr = await asyncio.wait_for(proc.stderr.read(), timeout=10.0)
        if remaining_stderr:
            stderr_lines.extend(remaining_stderr.decode("utf-8", errors="replace").splitlines())
        rc = await asyncio.wait_for(proc.wait(), timeout=10.0)
        stdout_bytes = await asyncio.wait_for(stdout_task, timeout=5.0)
    finally:
        if proc.returncode is None:
            # Kill the entire process group before reaping proc so child workers
            # are never orphaned if the test aborts before clean SIGTERM exit.
            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                os.killpg(proc.pid, signal.SIGKILL)
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            with contextlib.suppress(OSError, TimeoutError):
                await asyncio.wait_for(proc.wait(), timeout=5.0)
        if not stdout_task.done():
            stdout_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stdout_task

    assert rc == 0, f"workgroup start exited {rc} on SIGTERM; stderr:\n" + "\n".join(stderr_lines)
    rendered = "\n".join(stderr_lines) + "\n" + stdout_bytes.decode("utf-8", errors="replace")
    assert "workgroup-shutdown-complete" in rendered
    assert token not in rendered
