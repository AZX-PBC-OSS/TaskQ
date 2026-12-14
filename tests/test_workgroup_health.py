"""Workgroup supervisor aggregate TCP health listener: config, auth, framing, readiness, and concurrency."""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import time
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq._token_auth import verify_bearer_authorization
from taskq.settings import WorkerSettings
from taskq.worker._workgroup_health import (
    ResolvedSupervisorHealthConfig,
    WorkgroupHealthServer,
    resolve_supervisor_health_config,
)
from taskq.worker.health import UnixHealthProbeResult
from taskq.worker.workgroup import (
    SupervisorConfig,
    WorkerSpec,
    WorkgroupConfig,
    _ChildState,
    _handle_child_exit,
    _health_socket_path,
    resolve_workgroup_runtime,
)
from tests._workgroup_health_child import (
    SMOKE_REGISTRY_REF,
    FakeChildProcess,
    as_process,
    http_request,
    parse_http_response,
    raw_tcp_exchange,
)


def _ipv6_loopback_available() -> bool:
    if not socket.has_ipv6:
        return False
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as s:
            s.bind(("::1", 0))
            return True
    except OSError:
        return False


def _make_child(
    name: str,
    *,
    process: FakeChildProcess | None = None,
    spawned_at: float = 0.0,
    gave_up: bool = False,
) -> _ChildState:
    state = _ChildState(spec=WorkerSpec(name=name, queues=["default"]))
    if process is not None:
        state.process = as_process(process)
        state.spawned_at = spawned_at if spawned_at > 0.0 else 1.0
    else:
        state.spawned_at = spawned_at
    state.gave_up = gave_up
    return state


# ── HTTP framing, routing, and aggregate readiness truth table ───────────


async def test_supervisor_http_get_head_contract_ephemeral_port_and_404_routes() -> None:
    """GET and HEAD /live & /ready match Content-Length; HEAD has empty body; /tasks and /metrics 404."""
    child = _make_child("api", process=FakeChildProcess())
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
        assert server.bound_host == "127.0.0.1"
        started_events = [
            e for e in logs if e.get("event") == "workgroup-health-http-server-started"
        ]
        assert len(started_events) == 1
        assert started_events[0]["host"] == "127.0.0.1"
        assert started_events[0]["bound_host"] == "127.0.0.1"
        assert started_events[0]["bound_port"] == port

        for endpoint in ("/live", "/ready"):
            get_status, get_headers, get_body = await http_request("127.0.0.1", port, endpoint)
            head_status, head_headers, head_body = await http_request(
                "127.0.0.1", port, endpoint, method="HEAD"
            )
            assert get_status == 200
            assert head_status == 200
            assert head_body == b""
            assert head_headers["content-length"] == str(len(get_body))
            assert get_headers["content-length"] == str(len(get_body))

        for forbidden_path in ("/tasks", "/metrics", "/unknown"):
            status, _, _ = await http_request("127.0.0.1", port, forbidden_path)
            assert status == 404

        post_status, _, _ = await http_request("127.0.0.1", port, "/live", method="POST")
        assert post_status == 404
    finally:
        await server.stop()


async def test_supervisor_http_listener_supports_ipv6_loopback() -> None:
    """When IPv6 loopback is supported on the host, binding ::1 with port 0 serves probes."""
    if not _ipv6_loopback_available():
        pytest.skip("IPv6 loopback (::1) is unavailable on this host")

    child = _make_child("api", process=FakeChildProcess())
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
        assert server.bound_host == "::1"
        status, _, body = await http_request("::1", port, "/live")
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


async def test_ephemeral_localhost_binds_single_socket_reachable_via_bound_host_and_port() -> None:
    """Ephemeral port 0 on a multi-address hostname like 'localhost' binds one unambiguous socket."""
    child = _make_child("api", process=FakeChildProcess(pid=109))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="localhost",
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
    with structlog.testing.capture_logs() as logs:
        await server.start()
    try:
        assert server._server is not None  # pyright: ignore[reportPrivateUsage]
        assert len(server._server.sockets) == 1  # pyright: ignore[reportPrivateUsage]
        bound_host = server.bound_host
        bound_port = server.bound_port
        assert bound_host is not None
        assert bound_port is not None and bound_port > 0

        started = [e for e in logs if e.get("event") == "workgroup-health-http-server-started"]
        assert len(started) == 1
        assert started[0]["host"] == "localhost"
        assert started[0]["bound_host"] == bound_host
        assert started[0]["bound_port"] == bound_port

        status, _, body = await http_request(bound_host, bound_port, "/live")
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

        # Initial starting state before spawn: /live 200, /ready 503 with starting.
        live_status, _, live_body = await http_request("127.0.0.1", port, "/live")
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        ready_status, _, ready_body = await http_request("127.0.0.1", port, "/ready")
        assert ready_status == 503
        payload = json.loads(ready_body)
        assert payload["ready"] is False
        assert payload["workers"]["alpha"] == {"ready": False, "reason": "starting"}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "starting"}

        # All children spawned and ready -> /ready 200.
        alpha_proc = FakeChildProcess(pid=101)
        beta_proc = FakeChildProcess(pid=102)
        alpha.process = as_process(alpha_proc)
        alpha.spawned_at = 1.0
        beta.process = as_process(beta_proc)
        beta.spawned_at = 1.0
        outcomes["alpha"] = UnixHealthProbeResult(outcome="ready", status_code=200)
        outcomes["beta"] = UnixHealthProbeResult(outcome="ready", status_code=200)

        ready_status, _, ready_body = await http_request("127.0.0.1", port, "/ready")
        assert ready_status == 200
        payload = json.loads(ready_body)
        assert payload["ready"] is True
        assert payload["workers"] == {"alpha": {"ready": True}, "beta": {"ready": True}}

        # Single child failure modes.
        for outcome_name in (
            "not_ready",
            "socket_unreachable",
            "probe_timeout",
            "invalid_response",
        ):
            outcomes["beta"] = UnixHealthProbeResult(outcome=outcome_name)
            status, _, body = await http_request("127.0.0.1", port, "/ready")
            assert status == 503
            payload = json.loads(body)
            assert payload["ready"] is False
            assert payload["workers"]["alpha"] == {"ready": True}
            assert payload["workers"]["beta"] == {"ready": False, "reason": outcome_name}

        # Pre-probe restarting states: exited process (returncode != None) and
        # cleared process awaiting respawn (process=None with spawned_at > 0).
        outcomes["beta"] = UnixHealthProbeResult(outcome="ready", status_code=200)
        beta_proc.set_returncode(1)
        status, _, body = await http_request("127.0.0.1", port, "/ready")
        assert status == 503
        payload = json.loads(body)
        assert payload["workers"]["alpha"] == {"ready": True}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "restarting"}

        beta.process = None
        status, _, body = await http_request("127.0.0.1", port, "/ready")
        assert status == 503
        payload = json.loads(body)
        assert payload["workers"]["alpha"] == {"ready": True}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "restarting"}

        beta.process = as_process(FakeChildProcess(pid=103))

        # One child gave_up: /ready 503 (permanently_failed), /live stays 200.
        beta.gave_up = True
        status, _, body = await http_request("127.0.0.1", port, "/ready")
        assert status == 503
        assert json.loads(body)["workers"]["beta"] == {
            "ready": False,
            "reason": "permanently_failed",
        }
        live_status, _, _ = await http_request("127.0.0.1", port, "/live")
        assert live_status == 200

        # All children gave_up: /live 503 {"status": "unhealthy"}.
        alpha.gave_up = True
        live_status, _, live_body = await http_request("127.0.0.1", port, "/live")
        assert live_status == 503
        assert json.loads(live_body) == {"status": "unhealthy"}

        # Shutdown: /live stays 200 during drain, /ready returns 503 immediately
        # with shutting_down without invoking any child probes.
        alpha.gave_up = False
        beta.gave_up = False
        probes_before_shutdown = probe_calls
        shutting_down.set()

        live_status, _, live_body = await http_request("127.0.0.1", port, "/live")
        assert live_status == 200
        assert json.loads(live_body) == {"status": "ok"}

        ready_status, _, ready_body = await http_request("127.0.0.1", port, "/ready")
        assert ready_status == 503
        payload = json.loads(ready_body)
        assert payload["status"] == "shutting_down"
        assert payload["workers"]["alpha"] == {"ready": False, "reason": "shutting_down"}
        assert payload["workers"]["beta"] == {"ready": False, "reason": "shutting_down"}
        assert probe_calls == probes_before_shutdown
    finally:
        await server.stop()


# ── Post-probe generation and liveness revalidation ────────────────────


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
    old_proc = FakeChildProcess(returncode=None, pid=301)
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

        req_task = asyncio.create_task(http_request("127.0.0.1", port, "/ready"))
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
            child.process = as_process(FakeChildProcess(returncode=None, pid=302))
        elif mutation == "respawn_new_generation":
            child.instance_id = new_uuid()
            child.process = as_process(FakeChildProcess(returncode=None, pid=302))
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


# ── Single-flight coalescing, probe budgets, and bounded fan-out ───────


async def test_concurrent_ready_requests_coalesce_and_never_reuse_completed_task() -> None:
    """10 concurrent /ready requests probe each child once; the next request runs a fresh probe."""
    children = {
        "alpha": _make_child("alpha", process=FakeChildProcess(pid=401)),
        "beta": _make_child("beta", process=FakeChildProcess(pid=402)),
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

        wave = [asyncio.create_task(http_request("127.0.0.1", port, "/ready")) for _ in range(10)]
        await asyncio.wait_for(both_started.wait(), timeout=2.0)
        await asyncio.wait_for(all_waiters_joined.wait(), timeout=2.0)
        release_first_wave.set()

        responses = await asyncio.gather(*wave)
        assert all(status == 200 for status, _, _ in responses)
        assert probe_counts == {"alpha": 1, "beta": 1}

        # Subsequent sequential request MUST NOT reuse the completed task.
        status2, _, _ = await http_request("127.0.0.1", port, "/ready")
        assert status2 == 200
        assert probe_counts == {"alpha": 2, "beta": 2}
    finally:
        await server.stop()


async def test_waiter_cancellation_does_not_cancel_shared_probe_for_siblings() -> None:
    """Cancelling one waiter's shield does not abort the shared probe for sibling waiters."""
    child = _make_child("alpha", process=FakeChildProcess(pid=410))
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
    child = _make_child("alpha", process=FakeChildProcess(pid=411))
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

    req_task = asyncio.create_task(
        raw_tcp_exchange("127.0.0.1", port, b"GET /ready HTTP/1.1\r\nHost: localhost\r\n\r\n")
    )
    await asyncio.wait_for(probe_started.wait(), timeout=2.0)

    await server.stop()
    assert probe_cancelled.is_set()
    assert server._inflight_ready_task is None  # pyright: ignore[reportPrivateUsage]
    # The client task settles cleanly (EOF or connection reset on server teardown).
    with contextlib.suppress(ConnectionError, OSError, asyncio.CancelledError):
        raw_reply = await asyncio.wait_for(req_task, timeout=2.0)
        assert raw_reply == b""


async def test_probe_deadline_and_bounded_fanout_isolate_slow_child() -> None:
    """Overall deadline bounds a hanging child while healthy siblings still complete within the fan-out cap."""
    children = {
        f"w{i}": _make_child(f"w{i}", process=FakeChildProcess(pid=500 + i)) for i in range(6)
    }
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
        status, _, body = await http_request("127.0.0.1", port, "/ready")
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
    3 * TASKQ_HEALTH_PG_PING_TIMEOUT + check_live (1.0s) + transport margin."""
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

    child = _make_child("api", process=FakeChildProcess(pid=520))
    server = WorkgroupHealthServer(
        runtime.health_config,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=recording_probe,
    )

    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await http_request(
            "127.0.0.1",
            port,
            "/ready",
            headers=(("Authorization", "Bearer budget-token"),),
        )
        assert status == 200
        assert json.loads(body)["ready"] is True
        assert len(observed_timeouts) == 1
        # 3.0s readiness_check_timeout + 3 * 0.25s pg_ping_timeout + 1.0s check_live + 0.5s margin = 5.25s
        assert observed_timeouts[0] == pytest.approx(5.25, abs=0.05)
    finally:
        await server.stop()


async def test_composed_slow_but_passing_child_readiness_returns_200() -> None:
    """A real child HealthServer performing slow-but-passing dispatcher ping, slot-pool ping,
    event-loop check, and custom readiness check returns 200 (never 503 probe_timeout)."""
    from taskq.worker.health import (
        HealthServer,
        register_readiness_check,
        unregister_readiness_check,
    )
    from tests._workgroup_health_child import make_stub_worker_deps, make_stub_worker_settings

    class _SlowConn:
        def __init__(self, query_delay: float) -> None:
            self._query_delay = query_delay

        async def execute(self, _query: str, *_args: object) -> str:
            await asyncio.sleep(self._query_delay)
            return "SELECT 1"

    class _SlowAcquireCtx:
        def __init__(self, acquire_delay: float, query_delay: float) -> None:
            self._acquire_delay = acquire_delay
            self._query_delay = query_delay

        async def __aenter__(self) -> _SlowConn:
            await asyncio.sleep(self._acquire_delay)
            return _SlowConn(self._query_delay)

        async def __aexit__(self, *_args: object) -> None:
            pass

    class _SlowPool:
        def __init__(self, acquire_delay: float, query_delay: float) -> None:
            self._acquire_delay = acquire_delay
            self._query_delay = query_delay

        def acquire(self, timeout: float = 30.0) -> _SlowAcquireCtx:
            _ = timeout
            return _SlowAcquireCtx(self._acquire_delay, self._query_delay)

    child = _make_child("api", process=FakeChildProcess(pid=525))
    sock_path = _health_socket_path("api", child.instance_id)

    # Configured budgets: pg_ping_timeout=0.15s, readiness_check_timeout=0.30s.
    # Combined child work below is ~1.22s (0.20s dispatcher + 0.10s slot + 0.70s loop + 0.22s check):
    # each individual check passes inside its own bound, and total work exceeds a naive
    # readiness + 2*pg + 0.5 budget (1.10s) while fitting comfortably inside the derived 2.25s budget.
    child_settings = make_stub_worker_settings(
        sock_path,
        health_readiness_check_timeout=0.30,
    )
    child_settings.health_pg_ping_timeout = 0.15
    child_deps = make_stub_worker_deps(child_settings)
    child_deps.dispatcher_pool = _SlowPool(acquire_delay=0.10, query_delay=0.10)
    child_deps.slot_pool = _SlowPool(acquire_delay=0.05, query_delay=0.05)
    child_deps.slot_pool_probe_task = None

    async def slow_passing_check() -> str | None:
        await asyncio.sleep(0.22)
        return None

    async def slow_passing_child_live() -> tuple[bool, str]:
        await asyncio.sleep(0.70)
        return True, "ok"

    child_server = HealthServer()
    sup_cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token=None,
        require_token=False,
        readiness_check_timeout=0.30,
        pg_ping_timeout=0.15,
    )
    sup_server = WorkgroupHealthServer(
        sup_cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
    )

    check_name = f"slow_passing_{child.instance_id.hex}"
    register_readiness_check(check_name, slow_passing_check)
    try:
        await child_server.start(child_deps)  # type: ignore[arg-type]
        await sup_server.start()
        port = sup_server.bound_port
        assert port is not None
        with patch("taskq.worker.health.check_live", side_effect=slow_passing_child_live):
            status, _, body = await http_request("127.0.0.1", port, "/ready")
        assert status == 200, body
        assert json.loads(body) == {
            "ready": True,
            "status": "ok",
            "workers": {"api": {"ready": True}},
        }
    finally:
        unregister_readiness_check(check_name)
        await sup_server.stop()
        await child_server.stop()


@pytest.mark.parametrize(
    ("worker_count", "readiness_check_timeout", "expected_deadline"),
    [
        pytest.param(1, 5.0, 8.1, id="1-worker-one-wave"),
        pytest.param(16, 5.0, 8.1, id="16-workers-one-wave-boundary"),
        pytest.param(17, 5.0, 15.2, id="17-workers-two-waves"),
        pytest.param(49, 5.0, 29.4, id="49-workers-four-waves"),
        pytest.param(150, 5.0, 72.0, id="150-workers-ten-waves"),
        pytest.param(32, 65.0, 135.2, id="32-workers-two-waves-large-per-child-budget"),
    ],
)
def test_derived_aggregate_probe_deadline_scales_by_waves(
    worker_count: int,
    readiness_check_timeout: float,
    expected_deadline: float,
) -> None:
    """Derived aggregate sweep deadline scales as waves * per_child + 1.0s without starving later waves."""
    children = {
        f"w{i}": _make_child(f"w{i}", process=FakeChildProcess(pid=600 + i))
        for i in range(worker_count)
    }
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token=None,
        require_token=False,
        readiness_check_timeout=readiness_check_timeout,
        pg_ping_timeout=0.2,
    )
    server = WorkgroupHealthServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
    )
    assert server._probe_deadline_secs == pytest.approx(expected_deadline, abs=1e-9)  # pyright: ignore[reportPrivateUsage]
    assert server._waiter_timeout_secs == pytest.approx(expected_deadline + 0.5, abs=1e-9)  # pyright: ignore[reportPrivateUsage]


async def test_multi_wave_fanout_succeeds_across_waves_under_default_concurrency_cap() -> None:
    """Workgroups with >16 workers size the aggregate deadline across fan-out waves from len(children)."""
    worker_count = 49  # 4 waves under default max_concurrent_probes=16
    children = {
        f"w{i}": _make_child(f"w{i}", process=FakeChildProcess(pid=560 + i))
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
    )
    server = WorkgroupHealthServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=slow_ready_probe,
        per_child_timeout_secs=0.8,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await http_request("127.0.0.1", port, "/ready")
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


async def test_multi_wave_large_per_child_budget_gives_later_waves_full_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A multi-wave workgroup with a large per-child budget (e.g. readiness_check_timeout=65s,
    32 workers / 2 waves) gives wave 2 its full per-child budget after wave 1 consumes ~66s."""
    from taskq.worker import _workgroup_health
    from tests._ns_patch import patch_ns

    children = {
        f"w{i}": _make_child(f"w{i}", process=FakeChildProcess(pid=660 + i))
        for i in range(32)  # 2 waves of 16
    }
    now = 1000.0
    patch_ns(monkeypatch, _workgroup_health, "time", monotonic=lambda: now)

    wave_one_completed = 0
    observed_wave_two_timeouts: list[float] = []

    async def slow_but_passing_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal now, wave_one_completed
        _ = socket_path, path
        if wave_one_completed < 16:
            wave_one_completed += 1
            if wave_one_completed == 16:
                # Wave 1 took 66.0s — comfortably inside its 67.1s per-child budget.
                now += 66.0
        else:
            observed_wave_two_timeouts.append(request_timeout)
        if request_timeout < 66.0:
            # A truncated sweep deadline starves a healthy child taking 66.0s.
            return UnixHealthProbeResult(outcome="probe_timeout")
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token=None,
        require_token=False,
        readiness_check_timeout=65.0,
        pg_ping_timeout=0.2,
    )
    server = WorkgroupHealthServer(
        cfg,
        children=children,
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=slow_but_passing_probe,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        for _ in range(2):
            wave_one_completed = 0
            status, _, body = await http_request("127.0.0.1", port, "/ready")
            assert status == 200, body
            payload = json.loads(body)
            assert payload["ready"] is True
            assert all(entry == {"ready": True} for entry in payload["workers"].values())
        assert len(observed_wave_two_timeouts) == 32
        assert all(t == pytest.approx(67.1, abs=1e-9) for t in observed_wave_two_timeouts)
    finally:
        await server.stop()


async def test_probe_one_child_exits_early_when_child_already_gave_up() -> None:
    """When child.gave_up is latched before a sweep, /ready returns permanently_failed without probing."""
    child = _make_child("api", process=FakeChildProcess(pid=570), gave_up=True)
    probe_calls = 0

    async def fail_if_probed(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal probe_calls
        _ = socket_path, path, request_timeout
        probe_calls += 1
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=fail_if_probed,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await http_request("127.0.0.1", port, "/ready")
        assert status == 503
        assert json.loads(body)["workers"]["api"] == {
            "ready": False,
            "reason": "permanently_failed",
        }
        assert probe_calls == 0
    finally:
        await server.stop()


async def test_evaluate_ready_waiter_timeout_returns_sweep_deadline_exceeded_without_cancelling_probe() -> (
    None
):
    """Exceeding waiter_timeout_secs returns sweep_deadline_exceeded while keeping the shared probe alive."""
    child = _make_child("api", process=FakeChildProcess(pid=571))
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()
    probe_cancelled = False

    async def slow_probe(
        socket_path: str, *, path: str = "/ready", request_timeout: float = 2.0
    ) -> UnixHealthProbeResult:
        nonlocal probe_cancelled
        _ = socket_path, path, request_timeout
        probe_started.set()
        try:
            await release_probe.wait()
        except asyncio.CancelledError:
            probe_cancelled = True
            raise
        return UnixHealthProbeResult(outcome="ready", status_code=200)

    cfg = ResolvedSupervisorHealthConfig(
        enabled=True, host="127.0.0.1", port=0, token=None, require_token=False
    )
    server = WorkgroupHealthServer(
        cfg,
        children={"api": child},
        shutting_down=asyncio.Event(),
        socket_path_for=_health_socket_path,
        probe_fn=slow_probe,
        probe_deadline_secs=5.0,
        per_child_timeout_secs=5.0,
        waiter_timeout_secs=0.05,
    )
    await server.start()
    try:
        port = server.bound_port
        assert port is not None
        status, _, body = await http_request("127.0.0.1", port, "/ready")
        assert probe_started.is_set()
        assert status == 503
        assert json.loads(body) == {
            "ready": False,
            "status": "not_ready",
            "workers": {"api": {"ready": False, "reason": "sweep_deadline_exceeded"}},
        }
        assert probe_cancelled is False
        release_probe.set()
        if server._inflight_ready_task is not None:  # pyright: ignore[reportPrivateUsage]
            await asyncio.wait_for(server._inflight_ready_task, timeout=2.0)  # pyright: ignore[reportPrivateUsage]
    finally:
        await server.stop()


async def test_sweep_deadline_exceeded_distinguished_from_probe_timeout() -> None:
    """A child that exhausts its own per-child budget reports probe_timeout, whereas children
    starved or cut short by the aggregate sweep deadline report sweep_deadline_exceeded."""
    children = {
        f"w{i}": _make_child(f"w{i}", process=FakeChildProcess(pid=580 + i)) for i in range(3)
    }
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
        status, _, body = await http_request("127.0.0.1", port, "/ready")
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


# ── Transition diagnostics and unexpected handler errors ───────────────


async def test_failure_diagnostics_preserve_child_reasons_loop_reason_and_bounded_transition_logs() -> (
    None
):
    """Child 503 reasons and supervisor loop failure reasons are preserved in responses and
    logged once per state/reason transition at WARNING, with recovery logged at INFO."""
    child = _make_child("api", process=FakeChildProcess(pid=540))
    dsn_secret = "s3cr3tpass99"
    bearer_secret = "tok_9876543210abcdef"
    current_result = UnixHealthProbeResult(
        outcome="not_ready",
        status_code=503,
        reasons=(
            "pg_ping_timeout",
            f"db: postgresql://svc:{dsn_secret}@db.internal:5432/app",
            f"upstream: Authorization: Bearer {bearer_secret}",
        ),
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

            # Repeated unready responses (including varying volatile detail strings) emit ONE
            # transition warning carrying the initial child details while responses reflect live details.
            st1, _, body1 = await http_request("127.0.0.1", port, "/ready")
            assert st1 == 503
            payload1 = json.loads(body1)
            assert payload1["workers"]["api"] == {
                "ready": False,
                "reason": "not_ready",
                "details": [
                    "pg_ping_timeout",
                    f"db: postgresql://svc:{dsn_secret}@db.internal:5432/app",
                    f"upstream: Authorization: Bearer {bearer_secret}",
                ],
            }
            for lag in range(1, 6):
                current_result = UnixHealthProbeResult(
                    outcome="not_ready",
                    status_code=503,
                    reasons=(f"consumer lag {lag} jobs",),
                )
                st_lag, _, body_lag = await http_request("127.0.0.1", port, "/ready")
                assert st_lag == 503
                assert json.loads(body_lag)["workers"]["api"] == {
                    "ready": False,
                    "reason": "not_ready",
                    "details": [f"consumer lag {lag} jobs"],
                }

            # Recovery emits one INFO transition log.
            current_result = UnixHealthProbeResult(outcome="ready", status_code=200)
            st3, _, body3 = await http_request("127.0.0.1", port, "/ready")
            assert st3 == 200
            assert json.loads(body3)["ready"] is True

            # Unresponsive supervisor event loop preserves loop_msg on both /live and /ready.
            with patch(
                "taskq.worker._workgroup_health.check_live",
                new=AsyncMock(return_value=(False, "event loop unresponsive (timeout after 1.0s)")),
            ):
                live_st, _, live_body = await http_request("127.0.0.1", port, "/live")
                ready_st, _, ready_body = await http_request("127.0.0.1", port, "/ready")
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
    logged_details = unhealthy_ready[0]["unready_workers"]["api"]["details"]
    assert logged_details[0] == "pg_ping_timeout"
    assert "db.internal:5432/app" in logged_details[1]
    assert dsn_secret not in repr(unhealthy_ready[0])
    assert bearer_secret not in repr(unhealthy_ready[0])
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
    alpha = _make_child("alpha", process=FakeChildProcess(pid=550))
    beta = _make_child("beta", process=FakeChildProcess(pid=551))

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
            st, _, body = await http_request("127.0.0.1", port, "/ready", headers=auth_hdr)
            assert st == 503
            payload = json.loads(body)
            assert payload["workers"]["alpha"] == {"ready": True}
            assert payload["workers"]["beta"] == {"ready": False, "reason": "probe_error"}

            # Force an unexpected handler failure on /live and verify ERROR log + 500.
            with patch(
                "taskq.worker._workgroup_health.check_live",
                new=AsyncMock(side_effect=RuntimeError("unexpected handler crash")),
            ):
                err_st, _, err_body = await http_request(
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
    assert probe_errors[0]["error"] == "unexpected probe bug"
    assert probe_errors[0]["error_type"] == "RuntimeError"
    assert isinstance(probe_errors[0]["exc_info"], RuntimeError)

    handler_errors = [e for e in logs if e.get("event") == "workgroup-health-request-error"]
    assert len(handler_errors) == 1
    assert handler_errors[0]["log_level"] == "error"
    assert handler_errors[0]["endpoint"] == "/live"
    assert handler_errors[0]["error"] == "unexpected handler crash"
    assert handler_errors[0]["error_type"] == "RuntimeError"
    assert isinstance(handler_errors[0]["exc_info"], RuntimeError)
    for event in logs:
        assert "secret-500-token" not in repr(event)


async def test_post_parse_value_error_returns_500_and_logs_request_error() -> None:
    """A ValueError raised after valid HTTP parsing must return 500 and log workgroup-health-request-error."""
    child = _make_child("api", process=FakeChildProcess(pid=555))
    secret = "secret-value-error-token"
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
    auth_hdr = (("Authorization", f"Bearer {secret}"),)
    with structlog.testing.capture_logs() as logs:
        await server.start()
        try:
            port = server.bound_port
            assert port is not None
            with patch(
                "taskq.worker._workgroup_health.check_live",
                new=AsyncMock(side_effect=ValueError("invalid readiness payload")),
            ):
                status, _, body = await http_request("127.0.0.1", port, "/ready", headers=auth_hdr)
            assert status == 500
            assert json.loads(body) == {"error": "internal"}
        finally:
            await server.stop()

    handler_errors = [e for e in logs if e.get("event") == "workgroup-health-request-error"]
    assert len(handler_errors) == 1
    assert handler_errors[0]["log_level"] == "error"
    assert handler_errors[0]["endpoint"] == "/ready"
    assert handler_errors[0]["error"] == "invalid readiness payload"
    assert handler_errors[0]["error_type"] == "ValueError"
    assert isinstance(handler_errors[0]["exc_info"], ValueError)

    sweep_errors = [e for e in logs if e.get("event") == "workgroup-health-ready-probe-failed"]
    assert len(sweep_errors) == 1
    assert sweep_errors[0]["log_level"] == "warning"
    assert sweep_errors[0]["error"] == "invalid readiness payload"
    assert sweep_errors[0]["error_type"] == "ValueError"
    assert isinstance(sweep_errors[0]["exc_info"], ValueError)
    for event in logs:
        assert secret not in repr(event)


# ── Bearer-token configuration and request authentication ──────────────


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
    child = _make_child("api", process=FakeChildProcess(pid=601))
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
                get_raw = await raw_tcp_exchange(
                    "127.0.0.1",
                    port,
                    f"GET {endpoint} HTTP/1.1\r\nHost: localhost\r\n".encode("ascii")
                    + raw_headers
                    + b"\r\n",
                )
                get_status, get_hdrs, get_body = parse_http_response(get_raw)
                assert get_status == 401
                assert get_hdrs.get("www-authenticate") == "Bearer"
                assert json.loads(get_body) == {"error": "unauthorized"}

                head_raw = await raw_tcp_exchange(
                    "127.0.0.1",
                    port,
                    f"HEAD {endpoint} HTTP/1.1\r\nHost: localhost\r\n".encode("ascii")
                    + raw_headers
                    + b"\r\n",
                )
                head_status, head_hdrs, head_body = parse_http_response(head_raw)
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
    child = _make_child("api", process=FakeChildProcess(pid=602))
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
                status, _, body = await http_request(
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


def test_resolve_supervisor_health_config_treats_an_empty_secret_as_no_token() -> None:
    """An explicitly empty SecretStr is absent, not an empty bearer credential."""
    from dotenvmodel.types import SecretStr

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_HEALTH_PORT": "0",
        }
    )
    settings.health_token = SecretStr("")

    resolved = resolve_supervisor_health_config(
        supervisor_health_port=None,
        supervisor_health_host=None,
        worker_metrics_ports={"api": None},
        settings=settings,
    )

    assert resolved.token is None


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
    child = _make_child("api", process=FakeChildProcess(pid=605))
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
                status, headers, body = await http_request("127.0.0.1", port, path, method=method)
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


# ── Hostile TCP input bounds ───────────────────────────────────────────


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
    child = _make_child("api", process=FakeChildProcess(pid=610))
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
            reply = await raw_tcp_exchange("127.0.0.1", port, raw, read_timeout=2.0)
            assert reply == b""
        status, _, body = await http_request(
            "127.0.0.1", port, "/live", headers=(("Authorization", "Bearer hostile-token"),)
        )
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


async def test_supervisor_oversized_header_is_dropped_and_listener_survives() -> None:
    """A request head larger than max_header_bytes is dropped unanswered and the listener survives."""
    child = _make_child("api", process=FakeChildProcess(pid=611))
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
            reply = await raw_tcp_exchange("127.0.0.1", port, flood, read_timeout=2.0)
            assert reply == b""
        status, _, body = await http_request(
            "127.0.0.1", port, "/live", headers=(("Authorization", "Bearer oversize-token"),)
        )
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


@pytest.mark.load_sensitive
async def test_supervisor_drip_fed_slowloris_headers_are_dropped_within_request_timeout() -> None:
    """Drip-fed headers are closed by the server at request_timeout even while writes continue."""
    child = _make_child("api", process=FakeChildProcess(pid=612))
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
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        eof_received = asyncio.Event()
        eof_at: float | None = None
        eof_payload = b""

        async def _watch_eof() -> None:
            nonlocal eof_at, eof_payload
            try:
                eof_payload = await asyncio.wait_for(reader.read(-1), timeout=deadline * 6)
            except ConnectionError:
                eof_payload = b""
            finally:
                eof_at = time.monotonic()
                eof_received.set()

        async def _drip_headers() -> None:
            with contextlib.suppress(OSError, ConnectionError):
                while not eof_received.is_set():
                    await asyncio.sleep(deadline / 4)
                    if eof_received.is_set():
                        break
                    writer.write(b"X-Drip: 1\r\n")
                    await writer.drain()

        started = time.monotonic()
        writer.write(b"GET /live HTTP/1.1\r\n")
        await writer.drain()

        watcher = asyncio.create_task(_watch_eof())
        dripper = asyncio.create_task(_drip_headers())
        try:
            try:
                await asyncio.wait_for(eof_received.wait(), timeout=deadline * 6)
            except TimeoutError:
                pytest.fail("supervisor held drip-fed connection open past request_timeout")
        finally:
            if not dripper.done():
                dripper.cancel()
            if not watcher.done():
                watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await dripper
            with contextlib.suppress(asyncio.CancelledError):
                await watcher
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

        assert eof_payload == b"", eof_payload
        assert eof_at is not None
        elapsed = eof_at - started
        assert elapsed >= deadline * 0.75, f"server closed too early ({elapsed:.3f}s < {deadline}s)"
        assert elapsed < deadline * 3.0, (
            f"server EOF took {elapsed:.3f}s, exceeding request_timeout={deadline}s"
        )

        status, _, body = await http_request(
            "127.0.0.1", port, "/live", headers=(("Authorization", "Bearer slowloris-token"),)
        )
        assert status == 200
        assert json.loads(body) == {"status": "ok"}
    finally:
        await server.stop()


async def test_supervisor_http_rejects_log_typed_low_cardinality_reasons() -> None:
    """Bare-LF framing, oversized head, and read timeout emit WARNING with low-cardinality reason;
    clean TCP close emits DEBUG only (never WARNING)."""
    child = _make_child("api", process=FakeChildProcess(pid=613))
    cfg = ResolvedSupervisorHealthConfig(
        enabled=True,
        host="127.0.0.1",
        port=0,
        token="reject-log-secret",
        require_token=True,
        request_timeout=0.1,
        max_header_bytes=128,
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

            # 1. Clean TCP liveness open-and-close -> client_closed at DEBUG only.
            _, close_writer = await asyncio.open_connection("127.0.0.1", port)
            close_writer.close()
            await close_writer.wait_closed()

            # 2. Bare-LF framing -> malformed_framing at WARNING.
            with contextlib.suppress(OSError):
                await raw_tcp_exchange(
                    "127.0.0.1",
                    port,
                    b"GET /live HTTP/1.1\nHost: localhost\r\n\r\n",
                    read_timeout=2.0,
                )

            # 3. Oversized head -> oversized_head at WARNING.
            with contextlib.suppress(OSError):
                await raw_tcp_exchange(
                    "127.0.0.1",
                    port,
                    b"GET /live HTTP/1.1\r\nX-Big: " + b"a" * 256 + b"\r\n\r\n",
                    read_timeout=2.0,
                )

            # 4. Stalled client -> read_timeout at WARNING.
            t_reader, t_writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                t_writer.write(b"GET /live HTTP/1.1\r\n")
                await t_writer.drain()
                with contextlib.suppress(OSError):
                    await asyncio.wait_for(t_reader.read(-1), timeout=2.0)
            finally:
                t_writer.close()
                with contextlib.suppress(OSError):
                    await t_writer.wait_closed()

            # Follow-up valid probe ensures all prior connection handlers settled cleanly.
            status, _, body = await http_request(
                "127.0.0.1",
                port,
                "/live",
                headers=(("Authorization", "Bearer reject-log-secret"),),
            )
            assert status == 200
            assert json.loads(body) == {"status": "ok"}
        finally:
            await server.stop()

    rejects = [e for e in logs if e.get("event") == "workgroup-health-request-rejected"]
    warning_reasons = {e["reason"] for e in rejects if e.get("log_level") == "warning"}
    debug_reasons = {e["reason"] for e in rejects if e.get("log_level") == "debug"}
    assert warning_reasons == {"malformed_framing", "oversized_head", "read_timeout"}
    assert "client_closed" not in warning_reasons
    assert "client_closed" in debug_reasons
    for event in logs:
        assert "reject-log-secret" not in repr(event)
