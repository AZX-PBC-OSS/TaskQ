"""Workgroup supervisor startup/teardown lifecycle, child port isolation, and two-child integration."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import socket
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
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
    run_forever,
)
from tests._workgroup_health_child import (
    SMOKE_REGISTRY_REF,
    FakeChildProcess,
    http_request,
)

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_real_child_launcher(
    real_exec: Callable[..., Awaitable[asyncio.subprocess.Process]],
) -> Callable[..., Awaitable[asyncio.subprocess.Process]]:
    """Build a subprocess launcher that redirects ``taskq worker`` to the checked-in child harness
    with the repository root prepended to ``PYTHONPATH`` so tests work from any working directory."""

    async def launch_real_child(*cmd: object, **kwargs: Any) -> asyncio.subprocess.Process:
        worker_idx = list(cmd).index("worker")
        forwarded = [str(a) for a in cmd[worker_idx:]]
        base_env = kwargs.get("env")
        env = dict(base_env) if base_env is not None else os.environ.copy()
        repo_root = str(_REPO_ROOT)
        existing_pp = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root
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
    spawned = asyncio.Event()
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()
    real_loop = asyncio.get_running_loop()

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

    async def fake_exec(*_args: object, **_kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    async def tracking_shutdown_children(*args: Any, **kwargs: Any) -> None:
        await _shutdown_children(*args, **kwargs)
        teardown_order.append("children_drained")

    real_stop = WorkgroupHealthServer.stop

    async def tracking_stop(self: WorkgroupHealthServer) -> None:
        await real_stop(self)
        teardown_order.append("listener_stopped")

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("taskq.worker.workgroup.open_supervisor_health_pool", side_effect=fake_open_pool),
        patch("taskq.worker.workgroup._child_health_check", new=AsyncMock(return_value=True)),
        patch("taskq.worker.workgroup._shutdown_children", side_effect=tracking_shutdown_children),
        patch.object(WorkgroupHealthServer, "stop", tracking_stop),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch.object(real_loop, "add_signal_handler", side_effect=capture_handler),
    ):
        task = asyncio.create_task(run_forever(Path("/tmp/fake-sigterm-order.toml")))  # noqa: S108
        await asyncio.wait_for(sigterm_registered.wait(), timeout=3.0)
        await asyncio.wait_for(spawned.wait(), timeout=3.0)
        sup_port = await _wait_for_bound_port(logs)

        live_status, _, _ = await http_request(
            "127.0.0.1",
            sup_port,
            "/live",
            headers=(("Authorization", "Bearer teardown-order-token"),),
        )
        assert live_status == 200

        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=3.0)

    assert teardown_order == ["children_drained", "pool_closed", "listener_stopped"]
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
    spawned = asyncio.Event()
    real_loop = asyncio.get_running_loop()

    async def fake_exec(*_args: object, **_kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch.object(real_loop, "add_signal_handler"),
    ):
        task = asyncio.create_task(run_forever(Path("/tmp/fake-cancel-listener.toml")))  # noqa: S108
        await asyncio.wait_for(spawned.wait(), timeout=3.0)
        sup_port = await _wait_for_bound_port(logs)

        # Confirm the ephemeral TCP listener is live before cancelling run_forever.
        live_status, _, live_body = await http_request(
            "127.0.0.1",
            sup_port,
            "/live",
            headers=(("Authorization", "Bearer cancel-listener-token"),),
        )
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=3.0)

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
    spawned = asyncio.Event()
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        task = asyncio.create_task(run_forever(Path("/tmp/fake-dev-warn.toml")))  # noqa: S108
        await asyncio.wait_for(sigterm_registered.wait(), timeout=3.0)
        await asyncio.wait_for(spawned.wait(), timeout=3.0)
        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=3.0)

    no_token_logs = [e for e in logs if e.get("event") == "workgroup-health-no-token"]
    assert len(no_token_logs) == 1
    assert no_token_logs[0]["health_require_token"] is expected_require_token


async def test_run_forever_health_enabled_false_skips_auth_and_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_HEALTH_ENABLED=false skips both token-policy enforcement and listener binding."""
    monkeypatch.delenv("TASKQ_HEALTH_TOKEN", raising=False)
    monkeypatch.delenv("TASKQ_ENVIRONMENT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "true")
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18600")

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        workers=[WorkerSpec(name="api", queues=["default"])],
    )
    spawned = asyncio.Event()
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    async def fail_if_tcp_bound(*args: object, **kwargs: object) -> Any:
        raise AssertionError("TCP listener must not bind when TASKQ_HEALTH_ENABLED=false")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.start_server", side_effect=fail_if_tcp_bound),
        patch("asyncio.get_running_loop") as loop_mock,
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        task = asyncio.create_task(run_forever(Path("/tmp/fake-health-disabled.toml")))  # noqa: S108
        await asyncio.wait_for(sigterm_registered.wait(), timeout=3.0)
        await asyncio.wait_for(spawned.wait(), timeout=3.0)
        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=3.0)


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
    spawned = asyncio.Event()
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        task = asyncio.create_task(run_forever(Path("/tmp/fake-metrics-warn.toml")))  # noqa: S108
        await asyncio.wait_for(sigterm_registered.wait(), timeout=3.0)
        await asyncio.wait_for(spawned.wait(), timeout=3.0)
        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=3.0)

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
    spawned = asyncio.Event()
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    async def fake_exec(*args: object, **kwargs: object) -> FakeChildProcess:
        spawned.set()
        return FakeChildProcess()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        task = asyncio.create_task(run_forever(Path("/tmp/fake-otel-prom-warn.toml")))  # noqa: S108
        await asyncio.wait_for(sigterm_registered.wait(), timeout=3.0)
        await asyncio.wait_for(spawned.wait(), timeout=3.0)
        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=3.0)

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

    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()
    real_loop = asyncio.get_running_loop()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    auth_hdr = (("Authorization", f"Bearer {token}"),)

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=launch_real_child),
        patch.object(real_loop, "add_signal_handler", side_effect=capture_handler),
    ):
        sup_task = asyncio.create_task(run_forever(Path("/tmp/fake-two-child-iso.toml")))  # noqa: S108
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
            sup_port = await _wait_for_bound_port(logs)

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
                logs=logs,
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
        finally:
            if signal.SIGTERM in signal_handlers:
                signal_handlers[signal.SIGTERM]()
            else:
                sup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(sup_task, timeout=10.0)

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

    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()
    real_loop = asyncio.get_running_loop()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    auth_hdr = (("Authorization", f"Bearer {token}"),)

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=launch_real_child),
        patch.object(real_loop, "add_signal_handler", side_effect=capture_handler),
    ):
        sup_task = asyncio.create_task(run_forever(Path("/tmp/fake-two-child-metrics.toml")))  # noqa: S108
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
            sup_port = await _wait_for_bound_port(logs)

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
                logs=logs,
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
        finally:
            if signal.SIGTERM in signal_handlers:
                signal_handlers[signal.SIGTERM]()
            else:
                sup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(sup_task, timeout=10.0)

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

    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()
    real_loop = asyncio.get_running_loop()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    auth_hdr = (("Authorization", f"Bearer {token}"),)

    with (
        structlog.testing.capture_logs() as logs,
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=launch_real_child),
        patch.object(real_loop, "add_signal_handler", side_effect=capture_handler),
    ):
        sup_task = asyncio.create_task(run_forever(Path("/tmp/fake-otel-two-child.toml")))  # noqa: S108
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
            sup_port = await _wait_for_bound_port(logs)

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
                logs=logs,
                timeout_secs=10.0,
                description="both children ready with OTEL_METRICS_EXPORTER=prometheus neutralized",
            )

            # Inherited Prometheus scrape port must stay unbound.
            with pytest.raises(OSError):
                await asyncio.open_connection("127.0.0.1", inherited_prom_port)
        finally:
            if signal.SIGTERM in signal_handlers:
                signal_handlers[signal.SIGTERM]()
            else:
                sup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(sup_task, timeout=10.0)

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
