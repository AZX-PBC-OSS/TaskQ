"""Workgroup supervisor aggregate TCP health, Unix-socket probing, and child port isolation."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import socket
import sys
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final, cast
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq._token_auth import verify_bearer_authorization
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.worker._workgroup_health import (
    ResolvedSupervisorHealthConfig,
    WorkgroupHealthServer,
    resolve_supervisor_health_config,
)
from taskq.worker.health import (
    HealthTcpBindError,
    UnixHealthProbeResult,
)
from taskq.worker.workgroup import (
    SupervisorConfig,
    WorkerHealthConfig,
    WorkerSpec,
    WorkgroupConfig,
    _ChildState,
    _handle_child_exit,
    _health_socket_path,
    _spawn_child,
    resolve_workgroup_runtime,
    run_forever,
)
from tests._workgroup_health_child import SMOKE_REGISTRY_REF


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _ipv6_loopback_available() -> bool:
    if not socket.has_ipv6:
        return False
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as s:
            s.bind(("::1", 0))
            return True
    except OSError:
        return False


async def _raw_tcp_exchange(
    host: str,
    port: int,
    raw_request: bytes,
    *,
    read_timeout: float = 5.0,
) -> bytes:
    reader, writer = await asyncio.open_connection(host, port)
    try:
        writer.write(raw_request)
        await writer.drain()
        return await asyncio.wait_for(reader.read(-1), timeout=read_timeout)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


def _parse_http_response(raw: bytes) -> tuple[int, dict[str, str], bytes]:
    head, sep, body = raw.partition(b"\r\n\r\n")
    assert sep == b"\r\n\r\n", f"missing header terminator in {raw!r}"
    lines = head.split(b"\r\n")
    status_parts = lines[0].decode("ascii").split(" ", 2)
    status_code = int(status_parts[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, _, val = line.decode("ascii").partition(":")
        headers[name.strip().lower()] = val.strip()
    return status_code, headers, body


async def _http_request(
    host: str,
    port: int,
    path: str,
    *,
    method: str = "GET",
    headers: tuple[tuple[str, str], ...] = (),
) -> tuple[int, dict[str, str], bytes]:
    header_lines = [f"{method} {path} HTTP/1.1", "Host: localhost"]
    for name, val in headers:
        header_lines.append(f"{name}: {val}")
    raw = ("\r\n".join(header_lines) + "\r\n\r\n").encode("latin-1")
    resp = await _raw_tcp_exchange(host, port, raw)
    return _parse_http_response(resp)


class _FakeStreamReader:
    async def readuntil(self, separator: bytes = b"\n") -> bytes:
        raise asyncio.IncompleteReadError(b"", None)


class _FakeProcess:
    def __init__(self, returncode: int | None = None, pid: int = 20001) -> None:
        self._returncode = returncode
        self.pid = pid
        self.stdout = _FakeStreamReader()
        self.stderr = _FakeStreamReader()
        self.signals: list[int] = []
        self._exited = asyncio.Event()
        if returncode is not None:
            self._exited.set()

    @property
    def returncode(self) -> int | None:
        return self._returncode

    def set_returncode(self, code: int) -> None:
        self._returncode = code
        self._exited.set()

    def send_signal(self, sig: int) -> None:
        self.signals.append(sig)
        if sig == signal.SIGTERM:
            self.set_returncode(0)

    def terminate(self) -> None:
        self.set_returncode(0)

    def kill(self) -> None:
        self.set_returncode(-9)

    async def wait(self) -> int:
        await self._exited.wait()
        assert self._returncode is not None
        return self._returncode


def _as_process(proc: _FakeProcess) -> asyncio.subprocess.Process:
    return cast("asyncio.subprocess.Process", proc)


def _make_child(
    name: str,
    *,
    process: _FakeProcess | None = None,
    spawned_at: float = 0.0,
    gave_up: bool = False,
) -> _ChildState:
    state = _ChildState(spec=WorkerSpec(name=name, queues=["default"]))
    if process is not None:
        state.process = _as_process(process)
        state.spawned_at = spawned_at if spawned_at > 0.0 else 1.0
    else:
        state.spawned_at = spawned_at
    state.gave_up = gave_up
    return state


# ── 1. Supervisor HTTP contract & aggregate truth table ──────────────────


async def test_supervisor_http_get_head_contract_ephemeral_port_and_404_routes() -> None:
    """GET and HEAD /live & /ready match Content-Length; HEAD has empty body; /tasks and /metrics 404."""
    child = _make_child("api", process=_FakeProcess())
    shutting_down = asyncio.Event()
    sock_path = _health_socket_path("api", child.instance_id)

    async def always_ready(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        assert socket_path == sock_path
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token=None,
        require_token=False,
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=shutting_down,
        socket_path_for=_health_socket_path,
        probe_fn=always_ready,
    )
    with structlog.testing.capture_logs() as logs:
        await server.start()
    try:
        port = server.bound_port
        assert port is not None and port > 0
        started_events = [
            e for e in logs if e.get("event") == "workgroup-health-http-server-started"
        ]
        assert len(started_events) == 1
        assert started_events[0]["host"] == "127.0.0.1"
        assert started_events[0]["bound_port"] == port

        for endpoint in ("/live", "/ready"):
            get_status, get_headers, get_body = await _http_request("127.0.0.1", port, endpoint)
            head_status, head_headers, head_body = await _http_request(
                "127.0.0.1", port, endpoint, method="HEAD"
            )
            assert get_status == 200
            assert head_status == 200
            assert head_body == b""
            assert head_headers["content-length"] == str(len(get_body))
            assert get_headers["content-length"] == str(len(get_body))

        for forbidden_path in ("/tasks", "/metrics", "/unknown"):
            status, _, _ = await _http_request("127.0.0.1", port, forbidden_path)
            assert status == 404

        post_status, _, _ = await _http_request("127.0.0.1", port, "/live", method="POST")
        assert post_status == 404
    finally:
        await server.stop()


async def test_supervisor_http_listener_supports_ipv6_loopback() -> None:
    """When IPv6 loopback is supported on the host, binding ::1 with port 0 serves probes."""
    if not _ipv6_loopback_available():
        pytest.skip("IPv6 loopback (::1) is unavailable on this host")

    child = _make_child("api", process=_FakeProcess())
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="::1",
        port=0,
        token=None,
        require_token=False,
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None and port > 0
        status, _, body = await _http_request("::1", port, "/live")
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


async def test_supervisor_aggregate_truth_table() -> None:
    """Verify starting, all-ready, per-child failure reasons, gave_up, all-gave-up, and shutdown."""
    alpha = _make_child("alpha")  # pre-spawn: process=None, spawned_at=0.0 -> starting
    beta = _make_child("beta")
    shutting_down = asyncio.Event()
    outcomes: dict[str, UnixHealthProbeResult] = {}
    probe_calls = 0

    async def stub_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal probe_calls
        probe_calls += 1
        for name, st in (("alpha", alpha), ("beta", beta)):
            if socket_path == _health_socket_path(name, st.instance_id):
                return outcomes[name]
        return UnixHealthProbeResult(outcome="socket_unreachable")

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"alpha": alpha, "beta": beta},
        shutting_down=shutting_down,
        socket_path_for=_health_socket_path,
        probe_fn=stub_probe,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None

        # 1. Initial starting state before spawn: /live 200, /ready 503 with starting
        live_status, _, live_body = await _http_request("127.0.0.1", port, "/live")
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        ready_status, _, ready_body = await _http_request("127.0.0.1", port, "/ready")
        assert ready_status == 503
        payload = json.loads(ready_body)
        assert payload["ready"] is False
        assert payload["workers"]["alpha"] == {"ready": False, "reason": "starting"}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "starting"}

        # 2. All children spawned and ready -> /ready 200
        alpha_proc = _FakeProcess(pid=101)
        beta_proc = _FakeProcess(pid=102)
        alpha.process = _as_process(alpha_proc)
        alpha.spawned_at = 1.0
        beta.process = _as_process(beta_proc)
        beta.spawned_at = 1.0
        outcomes["alpha"] = UnixHealthProbeResult(outcome="ready", status_code=200)
        outcomes["beta"] = UnixHealthProbeResult(outcome="ready", status_code=200)

        ready_status, _, ready_body = await _http_request("127.0.0.1", port, "/ready")
        assert ready_status == 200
        payload = json.loads(ready_body)
        assert payload["ready"] is True
        assert payload["workers"] == {"alpha": {"ready": True}, "beta": {"ready": True}}

        # 3. Single child failure modes
        for outcome_name in (
            "not_ready",
            "socket_unreachable",
            "probe_timeout",
            "invalid_response",
        ):
            outcomes["beta"] = UnixHealthProbeResult(outcome=outcome_name)
            status, _, body = await _http_request("127.0.0.1", port, "/ready")
            assert status == 503
            payload = json.loads(body)
            assert payload["ready"] is False
            assert payload["workers"]["alpha"] == {"ready": True}
            assert payload["workers"]["beta"] == {"ready": False, "reason": outcome_name}

        # 3b. Pre-probe restarting states: exited process (returncode != None) and
        #     cleared process awaiting respawn (process=None with spawned_at > 0).
        outcomes["beta"] = UnixHealthProbeResult(outcome="ready", status_code=200)
        beta_proc.set_returncode(1)
        status, _, body = await _http_request("127.0.0.1", port, "/ready")
        assert status == 503
        payload = json.loads(body)
        assert payload["workers"]["alpha"] == {"ready": True}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "restarting"}

        beta.process = None
        status, _, body = await _http_request("127.0.0.1", port, "/ready")
        assert status == 503
        payload = json.loads(body)
        assert payload["workers"]["alpha"] == {"ready": True}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "restarting"}

        beta.process = _as_process(_FakeProcess(pid=103))

        # 4. One child gave_up: /ready 503 (permanently_failed), /live STILL 200
        beta.gave_up = True
        status, _, body = await _http_request("127.0.0.1", port, "/ready")
        assert status == 503
        assert json.loads(body)["workers"]["beta"] == {
            "ready": False,
            "reason": "permanently_failed",
        }
        live_status, _, _ = await _http_request("127.0.0.1", port, "/live")
        assert live_status == 200

        # 5. All children gave_up: /live 503 {"status": "unhealthy"}
        alpha.gave_up = True
        live_status, _, live_body = await _http_request("127.0.0.1", port, "/live")
        assert live_status == 503
        assert json.loads(live_body) == {"status": "unhealthy"}

        # 6. Shutdown: reset gave_up so /live stays 200 during drain, /ready returns 503
        #    immediately with shutting_down without invoking any child probes.
        alpha.gave_up = False
        beta.gave_up = False
        probes_before_shutdown = probe_calls
        shutting_down.set()

        live_status, _, live_body = await _http_request("127.0.0.1", port, "/live")
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        ready_status, _, ready_body = await _http_request("127.0.0.1", port, "/ready")
        assert ready_status == 503
        payload = json.loads(ready_body)
        assert payload["status"] == "shutting_down"
        assert payload["workers"]["alpha"] == {"ready": False, "reason": "shutting_down"}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "shutting_down"}
        assert probe_calls == probes_before_shutdown
    finally:
        await server.stop()


# ── 3. Five-point post-probe generation & liveness revalidation ──────────


@pytest.mark.parametrize(
    ("mutation", "expected_reason"),
    [
        pytest.param("handle_child_exit", "restarting", id="cleared-process-same-instance-id"),
        pytest.param("instance_id_only", "restarting", id="replaced-instance-id-only"),
        pytest.param("process_only", "restarting", id="replaced-process-only"),
        pytest.param("respawn_new_generation", "restarting", id="replaced-generation"),
        pytest.param("process_exited_unreaped", "restarting", id="exited-returncode-non-none"),
        pytest.param("gave_up", "permanently_failed", id="child-gave-up"),
        pytest.param("shutting_down", "shutting_down", id="supervisor-shutting-down"),
    ],
)
async def test_delayed_old_generation_200_never_marks_replacement_ready(
    mutation: str,
    expected_reason: str,
) -> None:
    """A delayed 200 from an earlier child state must fail post-probe revalidation."""
    old_proc = _FakeProcess(returncode=None, pid=301)
    child = _make_child("api", process=old_proc)
    shutting_down = asyncio.Event()
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    async def delayed_200(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        probe_started.set()
        await release_probe.wait()
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=shutting_down,
        socket_path_for=_health_socket_path,
        probe_fn=delayed_200,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None

        req_task = asyncio.create_task(_http_request("127.0.0.1", port, "/ready"))
        await asyncio.wait_for(probe_started.wait(), timeout=2.0)

        if mutation == "handle_child_exit":
            old_proc.set_returncode(1)
            await _handle_child_exit(
                child,
                "myapp.actors:registry",
                new_uuid(),
                SupervisorConfig(),
                shutting_down,
            )
            assert child.process is None
        elif mutation == "instance_id_only":
            child.instance_id = new_uuid()
        elif mutation == "process_only":
            child.process = _as_process(_FakeProcess(returncode=None, pid=302))
        elif mutation == "respawn_new_generation":
            child.instance_id = new_uuid()
            child.process = _as_process(_FakeProcess(returncode=None, pid=302))
        elif mutation == "process_exited_unreaped":
            old_proc.set_returncode(1)
        elif mutation == "gave_up":
            child.gave_up = True
        elif mutation == "shutting_down":
            shutting_down.set()

        release_probe.set()
        status, _, body = await asyncio.wait_for(req_task, timeout=2.0)
        assert status == 503
        payload = json.loads(body)
        assert payload["ready"] is False
        assert payload["workers"]["api"] == {"ready": False, "reason": expected_reason}
    finally:
        await server.stop()


# ── 4. Single-flight coalescing, shield isolation, deadlines, & fan-out ──


async def test_concurrent_ready_requests_coalesce_and_never_reuse_completed_task() -> None:
    """10 concurrent /ready requests probe each child once; the next request runs a fresh probe."""
    children = {
        "alpha": _make_child("alpha", process=_FakeProcess(pid=401)),
        "beta": _make_child("beta", process=_FakeProcess(pid=402)),
    }
    probe_counts: dict[str, int] = {"alpha": 0, "beta": 0}
    both_started = asyncio.Event()
    release_first_wave = asyncio.Event()

    async def gated_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        for name, st in children.items():
            if socket_path == _health_socket_path(name, st.instance_id):
                probe_counts[name] += 1
                if probe_counts["alpha"] >= 1 and probe_counts["beta"] >= 1:
                    both_started.set()
                if probe_counts[name] == 1:
                    await release_first_wave.wait()
                return UnixHealthProbeResult(outcome="ready", status_code=200)
        return UnixHealthProbeResult(outcome="socket_unreachable")

    joined_waiters = 0
    all_waiters_joined = asyncio.Event()
    loop = asyncio.get_running_loop()

    class _TrackingServer(WorkgroupHealthServer):
        async def _evaluate_ready(self) -> Any:
            nonlocal joined_waiters
            joined_waiters += 1
            if joined_waiters == 10:
                # Fires on the next loop turn, after the 10th coroutine enters
                # super()._evaluate_ready() and suspends on asyncio.wait_for(shield(task)).
                loop.call_soon(all_waiters_joined.set)
            return await super()._evaluate_ready()

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = _TrackingServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=gated_probe,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None

        wave = [asyncio.create_task(_http_request("127.0.0.1", port, "/ready")) for _ in range(10)]
        await asyncio.wait_for(both_started.wait(), timeout=2.0)
        await asyncio.wait_for(all_waiters_joined.wait(), timeout=2.0)
        release_first_wave.set()

        responses = await asyncio.gather(*wave)
        assert all(status == 200 for status, _, _ in responses)
        assert probe_counts == {"alpha": 1, "beta": 1}

        # Subsequent sequential request MUST NOT reuse the completed task.
        status2, _, _ = await _http_request("127.0.0.1", port, "/ready")
        assert status2 == 200
        assert probe_counts == {"alpha": 2, "beta": 2}
    finally:
        await server.stop()


async def test_waiter_cancellation_does_not_cancel_shared_probe_for_siblings() -> None:
    """Cancelling one waiter's shield does not abort the shared probe for sibling waiters."""
    child = _make_child("alpha", process=_FakeProcess(pid=410))
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()
    was_cancelled = False

    async def shielded_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal was_cancelled
        probe_started.set()
        try:
            await release_probe.wait()
        except asyncio.CancelledError:
            was_cancelled = True
            raise
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"alpha": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=shielded_probe,
    )

    waiter_one = asyncio.create_task(server._evaluate_ready())  # pyright: ignore[reportPrivateUsage]
    await asyncio.wait_for(probe_started.wait(), timeout=2.0)
    waiter_two = asyncio.create_task(server._evaluate_ready())  # pyright: ignore[reportPrivateUsage]
    await asyncio.sleep(0.01)

    waiter_one.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter_one

    release_probe.set()
    snapshot = await asyncio.wait_for(waiter_two, timeout=2.0)
    assert was_cancelled is False
    assert snapshot.ready is True
    await server.stop()


async def test_stop_cancels_and_reaps_active_shared_ready_probe_task() -> None:
    """stop() cancels and reaps an in-flight aggregate readiness probe without leaking tasks."""
    child = _make_child("alpha", process=_FakeProcess(pid=411))
    probe_started = asyncio.Event()
    probe_cancelled = asyncio.Event()

    async def hanging_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        probe_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            probe_cancelled.set()
            raise
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"alpha": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=hanging_probe,
        probe_deadline_secs=10.0,
        per_child_timeout_secs=10.0,
    )
    await server.start()
    port = server.bound_port
    assert port is not None

    req_task = asyncio.create_task(_http_request("127.0.0.1", port, "/ready"))
    await asyncio.wait_for(probe_started.wait(), timeout=2.0)

    await server.stop()
    assert probe_cancelled.is_set()
    assert server._inflight_ready_task is None  # pyright: ignore[reportPrivateUsage]
    # The client task settles cleanly (connection closed by server teardown).
    with contextlib.suppress(AssertionError, ConnectionError, OSError, asyncio.CancelledError):
        await asyncio.wait_for(req_task, timeout=2.0)


async def test_probe_deadline_and_bounded_fanout_isolate_slow_child() -> None:
    """Overall deadline bounds a hanging child while healthy siblings still complete within the fan-out cap."""
    children = {f"w{i}": _make_child(f"w{i}", process=_FakeProcess(pid=500 + i)) for i in range(6)}
    in_flight = 0
    peak_in_flight = 0
    two_active = asyncio.Event()

    async def bounded_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal in_flight, peak_in_flight
        in_flight += 1
        peak_in_flight = max(peak_in_flight, in_flight)
        if in_flight >= 2:
            two_active.set()
        try:
            if socket_path == _health_socket_path("w5", children["w5"].instance_id):
                await asyncio.Event().wait()
            # Yield once so concurrent sibling enters the semaphore, then answer
            # immediately without wall-clock sleeps that could flake under load.
            await asyncio.wait_for(two_active.wait(), timeout=0.2)
            return UnixHealthProbeResult(outcome="ready", status_code=200)
        finally:
            in_flight -= 1

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=bounded_probe,
        probe_deadline_secs=0.4,
        per_child_timeout_secs=0.25,
        max_concurrent_probes=2,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await _http_request("127.0.0.1", port, "/ready")
        assert status == 503
        payload = json.loads(body)
        assert payload["workers"]["w5"] == {"ready": False, "reason": "probe_timeout"}
        for idx in range(5):
            assert payload["workers"][f"w{idx}"] == {"ready": True}
        assert peak_in_flight == 2
    finally:
        await server.stop()


async def test_derived_probe_budget_tracks_health_readiness_check_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default per-child probe timeout derives from TASKQ_HEALTH_READINESS_CHECK_TIMEOUT +
    2 * TASKQ_HEALTH_PG_PING_TIMEOUT + transport margin so valid child checks succeed."""
    monkeypatch.setenv("TASKQ_HEALTH_READINESS_CHECK_TIMEOUT", "3.0")
    monkeypatch.setenv("TASKQ_HEALTH_PG_PING_TIMEOUT", "0.25")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "0")
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "budget-token")

    cfg = WorkgroupConfig(
        actors=SMOKE_REGISTRY_REF,
        workers=[WorkerSpec(name="api", queues=["default"])],
    )
    runtime = resolve_workgroup_runtime(cfg)
    assert runtime.health_config.readiness_check_timeout == 3.0
    assert runtime.health_config.pg_ping_timeout == 0.25

    observed_timeouts: list[float] = []

    async def recording_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        _ = socket_path, path
        observed_timeouts.append(request_timeout)
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    child = _make_child("api", process=_FakeProcess(pid=520))
    server = WorkgroupHealthServer(
        runtime.health_config,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        worker_count=1,
        probe_fn=recording_probe,
    )

    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await _http_request(
            "127.0.0.1",
            port,
            "/ready",
            headers=(("Authorization", "Bearer budget-token"),),
        )
        assert status == 200
        assert json.loads(body)["ready"] is True
        assert len(observed_timeouts) == 1
        # 3.0s readiness_check_timeout + 2 * 0.25s pg_ping_timeout + 0.5s margin = 4.0s
        assert 3.5 < observed_timeouts[0] <= 4.0
    finally:
        await server.stop()


async def test_multi_wave_fanout_succeeds_across_waves_under_default_concurrency_cap() -> None:
    """Workgroups with >16 workers size the aggregate deadline across fan-out waves so
    later-wave workers receive their full per-child budget instead of starving."""
    worker_count = 49  # 4 waves under default max_concurrent_probes=16
    children = {
        f"w{i}": _make_child(f"w{i}", process=_FakeProcess(pid=560 + i))
        for i in range(worker_count)
    }
    in_flight = 0
    peak_in_flight = 0
    observed_timeouts: dict[str, float] = {}
    sock_to_name = {
        _health_socket_path(name, child.instance_id): name for name, child in children.items()
    }

    async def slow_ready_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal in_flight, peak_in_flight
        _ = path
        name = sock_to_name[socket_path]
        observed_timeouts[name] = request_timeout
        in_flight += 1
        peak_in_flight = max(peak_in_flight, in_flight)
        try:
            # 4 waves * 0.5s = 2.0s total wall clock, exceeding a single-wave
            # deadline (0.8s + 1.0s = 1.8s) while staying comfortably inside
            # the 4-wave derived deadline (4 * 0.8s + 1.0s = 4.2s).
            await asyncio.sleep(0.5)
            return UnixHealthProbeResult(outcome="ready", status_code=200)
        finally:
            in_flight -= 1

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token=None,
        require_token=False,
        readiness_check_timeout=0.3,
        pg_ping_timeout=0.0,
    )
    server = WorkgroupHealthServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        worker_count=worker_count,
        probe_fn=slow_ready_probe,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await _http_request("127.0.0.1", port, "/ready")
        assert status == 200, body
        payload = json.loads(body)
        assert payload["ready"] is True
        assert len(payload["workers"]) == worker_count
        assert all(entry == {"ready": True} for entry in payload["workers"].values())
        assert peak_in_flight == 16
        # Every wave, including the 4th-wave worker, received the full per-child budget (0.8s).
        assert observed_timeouts[f"w{worker_count - 1}"] == pytest.approx(0.8, abs=0.01)
    finally:
        await server.stop()


async def test_sweep_deadline_exceeded_distinguished_from_probe_timeout() -> None:
    """A child that exhausts its own per-child budget reports probe_timeout, whereas children
    starved or cut short by the aggregate sweep deadline report sweep_deadline_exceeded."""
    children = {f"w{i}": _make_child(f"w{i}", process=_FakeProcess(pid=580 + i)) for i in range(3)}
    sock_to_name = {
        _health_socket_path(name, child.instance_id): name for name, child in children.items()
    }
    probed_workers: list[str] = []

    async def hanging_or_timeout_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        _ = path
        name = sock_to_name[socket_path]
        probed_workers.append(name)
        if name == "w1":
            # Simulate probe_unix_health_socket returning probe_timeout on a truncated budget.
            await asyncio.sleep(request_timeout)
            return UnixHealthProbeResult(outcome="probe_timeout")
        await asyncio.Event().wait()
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=hanging_or_timeout_probe,
        per_child_timeout_secs=0.15,
        probe_deadline_secs=0.22,
        max_concurrent_probes=1,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await _http_request("127.0.0.1", port, "/ready")
        assert status == 503
        payload = json.loads(body)
        assert payload["ready"] is False
        # w0 ran first with its full 0.15s per-child allowance -> probe_timeout.
        assert payload["workers"]["w0"] == {"ready": False, "reason": "probe_timeout"}
        # w1 received only the truncated remainder (< 0.15s) -> sweep_deadline_exceeded.
        assert payload["workers"]["w1"] == {"ready": False, "reason": "sweep_deadline_exceeded"}
        # w2 never acquired the semaphore before the 0.22s sweep deadline -> sweep_deadline_exceeded.
        assert payload["workers"]["w2"] == {"ready": False, "reason": "sweep_deadline_exceeded"}
        assert "w0" in probed_workers
        assert "w2" not in probed_workers
    finally:
        await server.stop()


# ── 4b. Failure diagnostics & unexpected exception logging ───────────────


async def test_failure_diagnostics_preserve_child_reasons_loop_reason_and_bounded_transition_logs() -> (
    None
):
    """Child 503 reasons and supervisor loop failure reasons are preserved in responses and
    logged once per state/reason transition at WARNING, with recovery logged at INFO."""
    child = _make_child("api", process=_FakeProcess(pid=540))
    current_result = UnixHealthProbeResult(
        outcome="not_ready",
        status_code=503,
        reasons=("pg_ping_timeout", "stale_loops=heartbeat"),
    )

    async def stub_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        _ = socket_path, path, request_timeout
        return current_result

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=stub_probe,
    )
    with structlog.testing.capture_logs() as logs:
        await server.start()
        try:
            port = server.bound_port
            assert port is not None

            # Repeated identical unready responses emit ONE transition warning carrying child details.
            st1, _, body1 = await _http_request("127.0.0.1", port, "/ready")
            st2, _, _ = await _http_request("127.0.0.1", port, "/ready")
            assert st1 == 503 and st2 == 503
            payload1 = json.loads(body1)
            assert payload1["workers"]["api"] == {
                "ready": False,
                "reason": "not_ready",
                "details": ["pg_ping_timeout", "stale_loops=heartbeat"],
            }

            # Recovery emits one INFO transition log.
            current_result = UnixHealthProbeResult(outcome="ready", status_code=200)
            st3, _, body3 = await _http_request("127.0.0.1", port, "/ready")
            assert st3 == 200
            assert json.loads(body3)["ready"] is True

            # Unresponsive supervisor event loop preserves loop_msg on both /live and /ready.
            with patch(
                "taskq.worker._workgroup_health._check_live",
                new=AsyncMock(return_value=(False, "event loop unresponsive (timeout after 1.0s)")),
            ):
                live_st, _, live_body = await _http_request("127.0.0.1", port, "/live")
                ready_st, _, ready_body = await _http_request("127.0.0.1", port, "/ready")
            assert live_st == 503
            assert json.loads(live_body) == {
                "status": "unhealthy",
                "reason": "event loop unresponsive (timeout after 1.0s)",
            }
            assert ready_st == 503
            ready_data = json.loads(ready_body)
            assert ready_data["status"] == "unhealthy"
            assert ready_data["reason"] == "event loop unresponsive (timeout after 1.0s)"
        finally:
            await server.stop()

    unhealthy_ready = [e for e in logs if e.get("event") == "workgroup-health-ready-unhealthy"]
    assert len(unhealthy_ready) == 2
    assert unhealthy_ready[0]["unready_workers"]["api"]["details"] == [
        "pg_ping_timeout",
        "stale_loops=heartbeat",
    ]
    assert unhealthy_ready[1]["loop_reason"] == "event loop unresponsive (timeout after 1.0s)"
    recovered_ready = [e for e in logs if e.get("event") == "workgroup-health-ready-recovered"]
    assert len(recovered_ready) == 1
    live_unhealthy = [e for e in logs if e.get("event") == "workgroup-health-live-unhealthy"]
    assert len(live_unhealthy) == 1
    assert live_unhealthy[0]["reason"] == "event loop unresponsive (timeout after 1.0s)"


async def test_unexpected_probe_and_handler_exceptions_are_logged_without_breaking_isolation() -> (
    None
):
    """Unexpected child-probe errors log WARNING while isolating siblings; unexpected handler
    errors log ERROR with fixed low-cardinality endpoint label and return best-effort 500."""
    alpha = _make_child("alpha", process=_FakeProcess(pid=550))
    beta = _make_child("beta", process=_FakeProcess(pid=551))

    async def crashing_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        _ = path, request_timeout
        if socket_path == _health_socket_path("beta", beta.instance_id):
            raise RuntimeError("unexpected probe bug")
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token="secret-500-token", require_token=True
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"alpha": alpha, "beta": beta},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=crashing_probe,
    )
    auth_hdr = (("Authorization", "Bearer secret-500-token"),)
    with structlog.testing.capture_logs() as logs:
        await server.start()
        try:
            port = server.bound_port
            assert port is not None
            st, _, body = await _http_request("127.0.0.1", port, "/ready", headers=auth_hdr)
            assert st == 503
            payload = json.loads(body)
            assert payload["workers"]["alpha"] == {"ready": True}
            assert payload["workers"]["beta"] == {"ready": False, "reason": "invalid_response"}

            # Now force an unexpected handler failure on /live and verify ERROR log + 500.
            with patch(
                "taskq.worker._workgroup_health._check_live",
                new=AsyncMock(side_effect=RuntimeError("unexpected handler crash")),
            ):
                err_st, _, err_body = await _http_request(
                    "127.0.0.1", port, "/live", headers=auth_hdr
                )
            assert err_st == 500
            assert json.loads(err_body) == {"error": "internal"}
        finally:
            await server.stop()

    probe_errors = [e for e in logs if e.get("event") == "workgroup-health-child-probe-error"]
    assert len(probe_errors) == 1
    assert probe_errors[0]["log_level"] == "warning"
    assert probe_errors[0]["worker"] == "beta"
    assert probe_errors[0]["error_type"] == "RuntimeError"

    handler_errors = [e for e in logs if e.get("event") == "workgroup-health-request-error"]
    assert len(handler_errors) == 1
    assert handler_errors[0]["log_level"] == "error"
    assert handler_errors[0]["endpoint"] == "/live"
    assert handler_errors[0]["error_type"] == "RuntimeError"
    for event in logs:
        assert "secret-500-token" not in repr(event)


# ── 5. Security: bearer auth, malformed/duplicate headers, no token logs ─


@pytest.mark.parametrize(
    "raw_headers",
    [
        pytest.param(b"", id="missing-authorization"),
        pytest.param(b"Authorization: Bearer wrong-token\r\n", id="wrong-token"),
        pytest.param(b"Authorization: Bearer \r\n", id="empty-token"),
        pytest.param(b"Authorization: Basic dXNlcjpwYXNz\r\n", id="basic-scheme"),
        pytest.param(b"Authorization: Bearer s3cr3t extra\r\n", id="trailing-extra-token"),
        pytest.param(b"Authorization: Bearer s3cr3t\xff\r\n", id="non-ascii-token"),
        pytest.param(
            b"Authorization: Bearer s3cr3t\r\nAuthorization: Bearer s3cr3t\r\n",
            id="duplicate-authorization-both-valid",
        ),
        pytest.param(
            b"Authorization: Bearer wrong\r\nAuthorization: Bearer s3cr3t\r\n",
            id="duplicate-authorization-mixed",
        ),
        pytest.param(b"Authorization : Bearer s3cr3t\r\n", id="space-before-colon"),
        pytest.param(b"Authorization: Bearer\r\n s3cr3t\r\n", id="obs-fold-continuation"),
        pytest.param(
            b"Authorization: Bearer s3cr3t\r\nX-Malformed-No-Colon\r\n",
            id="valid-bearer-plus-separate-malformed-header-missing-colon",
        ),
        pytest.param(
            b"Authorization: Bearer s3cr3t\r\nX-Other: a\r\n continued\r\n",
            id="valid-bearer-plus-separate-obs-fold-header",
        ),
        pytest.param(
            b"Authorization: Bearer s3cr3t\r\nX-Other : value\r\n",
            id="valid-bearer-plus-separate-space-before-colon-header",
        ),
    ],
)
async def test_bearer_auth_rejects_invalid_headers_with_generic_401_on_get_and_head(
    raw_headers: bytes,
) -> None:
    """Missing, wrong, duplicate, or malformed Authorization headers get generic 401 + WWW-Authenticate."""
    secret = "s3cr3t"
    child = _make_child("api", process=_FakeProcess(pid=601))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=secret, require_token=True
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
    )
    with structlog.testing.capture_logs() as logs:
        await server.start()
        try:
            port = server.bound_port
            assert port is not None
            for endpoint in ("/live", "/ready"):
                get_raw = await _raw_tcp_exchange(
                    "127.0.0.1",
                    port,
                    f"GET {endpoint} HTTP/1.1\r\nHost: localhost\r\n".encode("ascii")
                    + raw_headers
                    + b"\r\n",
                )
                get_status, get_hdrs, get_body = _parse_http_response(get_raw)
                assert get_status == 401
                assert get_hdrs.get("www-authenticate") == "Bearer"
                assert json.loads(get_body) == {"error": "unauthorized"}

                head_raw = await _raw_tcp_exchange(
                    "127.0.0.1",
                    port,
                    f"HEAD {endpoint} HTTP/1.1\r\nHost: localhost\r\n".encode("ascii")
                    + raw_headers
                    + b"\r\n",
                )
                head_status, head_hdrs, head_body = _parse_http_response(head_raw)
                assert head_status == 401
                assert head_hdrs.get("www-authenticate") == "Bearer"
                assert head_body == b""
                assert head_hdrs["content-length"] == str(len(get_body))
        finally:
            await server.stop()

    assert secret not in repr(cfg)
    for event in logs:
        assert secret not in repr(event), f"token leaked into log event: {event!r}"


async def test_bearer_auth_accepts_case_insensitive_header_and_scheme_without_logging_token() -> (
    None
):
    secret = "supervisor-secret-token-42"
    child = _make_child("api", process=_FakeProcess(pid=602))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=secret, require_token=True
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
    )
    with structlog.testing.capture_logs() as logs:
        await server.start()
        try:
            port = server.bound_port
            assert port is not None
            for header_name, scheme in (
                ("Authorization", "Bearer"),
                ("authorization", "bearer"),
                ("AUTHORIZATION", "BEARER"),
            ):
                status, _, body = await _http_request(
                    "127.0.0.1",
                    port,
                    "/ready",
                    headers=((header_name, f"{scheme} {secret}"),),
                )
                assert status == 200
                assert json.loads(body)["ready"] is True
        finally:
            await server.stop()

    for event in logs:
        assert secret not in repr(event), f"token leaked into log event: {event!r}"


def test_resolve_supervisor_health_config_rejects_non_ascii_token() -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_HEALTH_PORT": "0",
            "TASKQ_HEALTH_TOKEN": "caf\u00e9",
        }
    )
    with pytest.raises(ValueError, match="ASCII"):
        resolve_supervisor_health_config(
            supervisor_health_port=None,
            supervisor_health_host=None,
            worker_metrics_ports={"api": None},
            settings=settings,
        )


@pytest.mark.parametrize(
    ("bad_token", "expected_pattern"),
    [
        pytest.param("secret-newline\n", "control", id="trailing-lf"),
        pytest.param("secret-cr\r", "control", id="trailing-cr"),
        pytest.param("secret-nul\x00val", "control", id="embedded-nul"),
        pytest.param("secret-del\x7f", "control", id="del-char"),
        pytest.param("secret-trailing-space ", "spaces or tabs", id="trailing-space"),
        pytest.param(" secret-leading-space", "spaces or tabs", id="leading-space"),
        pytest.param("secret with space", "spaces or tabs", id="embedded-space"),
        pytest.param("secret\twith\ttab", "spaces or tabs", id="embedded-tab"),
        pytest.param("   ", "spaces or tabs", id="whitespace-only"),
    ],
)
def test_resolve_supervisor_health_config_rejects_unpresentable_tokens(
    bad_token: str,
    expected_pattern: str,
) -> None:
    """Tokens containing whitespace or ASCII control characters fail resolution fast without echoing the secret."""
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_HEALTH_PORT": "0",
            "TASKQ_HEALTH_TOKEN": bad_token,
        }
    )
    with pytest.raises(ValueError, match=expected_pattern) as exc_info:
        resolve_supervisor_health_config(
            supervisor_health_port=None,
            supervisor_health_host=None,
            worker_metrics_ports={"api": None},
            settings=settings,
        )
    # Never echo the configured secret in the error message.
    assert "secret" not in str(exc_info.value)


def test_resolve_supervisor_health_config_accepts_presentable_ascii_token() -> None:
    """Printable ASCII tokens resolve cleanly and authenticate via Authorization: Bearer."""
    token = "valid-Token_123+/=.~!@"
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_HEALTH_PORT": "0",
            "TASKQ_HEALTH_TOKEN": token,
        }
    )
    resolved = resolve_supervisor_health_config(
        supervisor_health_port=None,
        supervisor_health_host=None,
        worker_metrics_ports={"api": None},
        settings=settings,
    )
    assert resolved.token == token
    assert verify_bearer_authorization((f"Bearer {token}",), resolved.token) is True


@pytest.mark.parametrize(
    ("method", "path"),
    [
        pytest.param("POST", "/live", id="unauthenticated-post-live"),
        pytest.param("POST", "/ready", id="unauthenticated-post-ready"),
        pytest.param("GET", "/unknown", id="unauthenticated-get-unknown"),
        pytest.param("GET", "/tasks", id="unauthenticated-get-tasks"),
        pytest.param("GET", "/metrics", id="unauthenticated-get-metrics"),
        pytest.param("GET", "/attacker/high-cardinality/path-123", id="arbitrary-attacker-path"),
    ],
)
async def test_auth_runs_before_method_and_path_routing_and_uses_fixed_log_labels(
    method: str,
    path: str,
) -> None:
    """Unauthenticated non-GET methods and unknown paths return 401 (never 404), and auth
    failure warnings use fixed low-cardinality endpoint labels (never raw attacker paths)."""
    secret = "route-order-secret"
    child = _make_child("api", process=_FakeProcess(pid=605))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=secret, require_token=True
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
        auth_warn_interval_secs=60.0,
    )
    with structlog.testing.capture_logs() as logs:
        await server.start()
        try:
            port = server.bound_port
            assert port is not None
            # Send 3 rapid unauthenticated requests to verify 401 + rate-limited warning.
            for _ in range(3):
                status, headers, body = await _http_request("127.0.0.1", port, path, method=method)
                assert status == 401
                assert headers.get("www-authenticate") == "Bearer"
                assert json.loads(body) == {"error": "unauthorized"}
        finally:
            await server.stop()

    auth_warnings = [e for e in logs if e.get("event") == "workgroup-health-auth-failed"]
    assert len(auth_warnings) == 1
    expected_label = path if path in ("/live", "/ready") else "other"
    assert auth_warnings[0]["endpoint"] == expected_label
    assert auth_warnings[0]["suppressed_count"] == 0
    for event in logs:
        assert secret not in repr(event)
        assert "/attacker/high-cardinality/path-123" not in repr(event)


# ── 5b. Hostile input bounds against WorkgroupHealthServer ──────────────


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(b"\r\n\r\n", id="empty-request-line"),
        pytest.param(b"GARBAGE\r\n\r\n", id="no-spaces"),
        pytest.param(b"\x00\x01\x02\xff\r\n\r\n", id="binary-garbage"),
        pytest.param(b"GET\r\n\r\n", id="truncated-request-line"),
    ],
)
async def test_supervisor_malformed_request_does_not_kill_listener(raw: bytes) -> None:
    """Malformed TCP requests are dropped cleanly without disrupting subsequent valid probes."""
    child = _make_child("api", process=_FakeProcess(pid=610))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token="hostile-token", require_token=True
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        with contextlib.suppress(OSError):
            reply = await _raw_tcp_exchange("127.0.0.1", port, raw, read_timeout=2.0)
            assert reply == b""
        status, _, body = await _http_request(
            "127.0.0.1", port, "/live", headers=(("Authorization", "Bearer hostile-token"),)
        )
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


async def test_supervisor_oversized_header_is_dropped_and_listener_survives() -> None:
    """A request head larger than max_header_bytes is dropped unanswered and the listener survives."""
    child = _make_child("api", process=_FakeProcess(pid=611))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token="oversize-token",
        require_token=True,
        max_header_bytes=512,
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        flood = (
            b"GET /live HTTP/1.1\r\n"
            b"Authorization: Bearer oversize-token\r\n"
            + (b"X-Pad: " + b"a" * 100 + b"\r\n") * 20
            + b"\r\n"
        )
        with contextlib.suppress(OSError):
            reply = await _raw_tcp_exchange("127.0.0.1", port, flood, read_timeout=2.0)
            assert reply == b""
        status, _, body = await _http_request(
            "127.0.0.1", port, "/live", headers=(("Authorization", "Bearer oversize-token"),)
        )
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


async def test_supervisor_drip_fed_slowloris_headers_are_dropped_within_request_timeout() -> None:
    """Drip-fed headers never hold a supervisor connection open past request_timeout."""
    child = _make_child("api", process=_FakeProcess(pid=612))
    deadline = 0.2
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token="slowloris-token",
        require_token=True,
        request_timeout=deadline,
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=AsyncMock(return_value=UnixHealthProbeResult(outcome="ready", status_code=200)),
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        started = time.monotonic()
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(b"GET /live HTTP/1.1\r\n")
            await writer.drain()
            with contextlib.suppress(OSError, TimeoutError):
                for _ in range(10):
                    await asyncio.sleep(deadline / 4)
                    writer.write(b"X-Drip: 1\r\n")
                    await writer.drain()
            try:
                leftover = await asyncio.wait_for(reader.read(-1), timeout=2.0)
            except ConnectionError:
                pass
            except TimeoutError:
                pytest.fail("supervisor held drip-fed connection open past request_timeout")
            else:
                assert leftover == b"", leftover
            elapsed = time.monotonic() - started
            assert elapsed < deadline * 4
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

        status, _, body = await _http_request(
            "127.0.0.1", port, "/live", headers=(("Authorization", "Bearer slowloris-token"),)
        )
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


# ── 6. Startup ordering, bind failure cleanup, dev/opt-out warning ────────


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

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return _FakeProcess()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        pytest.raises(RuntimeError, match="TASKQ_HEALTH_TOKEN"),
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

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return _FakeProcess()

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

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProcess:
        spawned.set()
        return _FakeProcess()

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

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProcess:
        spawned.set()
        return _FakeProcess()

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


# ── 7. Child port isolation, env stripping, & real two-child regressions ─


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

    async def fake_exec(*args: object, **kwargs: Any) -> _FakeProcess:
        recorded.append((args, kwargs))
        return _FakeProcess()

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

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProcess:
        spawned.set()
        return _FakeProcess()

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

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProcess:
        spawned.set()
        return _FakeProcess()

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


_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent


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


async def test_real_two_child_workgroup_with_inherited_ports_and_explicit_worker_metrics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real two-child subprocess regression: inherited TASKQ_HEALTH_PORT + TASKQ_METRICS_PORT
    never cause child port collisions, supervisor binds ephemeral port 0 and serves aggregate
    /live & /ready with bearer auth, ambient TASKQ_METRICS_PORT stays silent when every worker
    configures an explicit [[workers]].metrics_port, and distinct per-worker scrape listeners
    each serve independently.
    """
    metrics_port_a = _free_tcp_port()
    metrics_port_b = _free_tcp_port()
    while metrics_port_b == metrics_port_a:
        metrics_port_b = _free_tcp_port()

    token = "integration-workgroup-token"
    ambient_metrics_port = _free_tcp_port()
    while ambient_metrics_port in {metrics_port_a, metrics_port_b}:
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
        sup_task = asyncio.create_task(run_forever(Path("/tmp/fake-two-child.toml")))  # noqa: S108
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
            sup_port = await _wait_for_bound_port(logs)

            # Unauthenticated request must fail with 401.
            unauth_status, unauth_hdrs, _ = await _http_request("127.0.0.1", sup_port, "/ready")
            assert unauth_status == 401
            assert unauth_hdrs.get("www-authenticate") == "Bearer"

            # Wait until both real child subprocesses bind their Unix health sockets and /ready is 200.
            async def _both_ready() -> bool:
                st, _, body = await _http_request("127.0.0.1", sup_port, "/ready", headers=auth_hdr)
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
                description="both workgroup children ready over supervisor aggregate /ready",
            )

            # Verify /live is 200 and both children serve their own distinct metrics listeners.
            live_status, _, live_body = await _http_request(
                "127.0.0.1", sup_port, "/live", headers=auth_hdr
            )
            assert live_status == 200
            assert json.loads(live_body) == {"status": "ok"}

            close_hdr = (("Connection", "close"),)
            ma_status, _, ma_body = await _http_request(
                "127.0.0.1", metrics_port_a, "/metrics", headers=close_hdr
            )
            mb_status, _, mb_body = await _http_request(
                "127.0.0.1", metrics_port_b, "/metrics", headers=close_hdr
            )
            assert ma_status == 200 and b"# HELP" in ma_body
            assert mb_status == 200 and b"# HELP" in mb_body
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
    # Zero token leaks.
    for event in logs:
        assert token not in repr(event)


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
                st, _, body = await _http_request("127.0.0.1", sup_port, "/ready", headers=auth_hdr)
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
