"""Tests for taskq.worker.health: compute_health, HealthReport, check_live, HealthServer, build_ready_body."""

import asyncio
import contextlib
import glob
import json
import os
import stat
import sys
import time
from collections.abc import Callable, Iterator
from types import SimpleNamespace

import asyncpg
import pytest

from taskq.worker._watchdog import LoopLiveness
from taskq.worker.deps import WorkerDeps
from taskq.worker.health import HealthReport, HealthServer, check_live, compute_health
from taskq.worker.shutdown import ShutdownPhase

pytestmark = pytest.mark.asyncio


class _FakeConn:
    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"


class _AcquireCtx:
    def __init__(self, conn: _FakeConn | None = None, error: BaseException | None = None) -> None:
        self._conn = conn
        self._error = error

    async def __aenter__(self) -> _FakeConn:
        if self._error is not None:
            raise self._error
        assert self._conn is not None
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _StubPool:
    def __init__(self, error: BaseException | None = None) -> None:
        self._error = error
        self.acquire_calls = 0

    def acquire(self, timeout: float = 30.0) -> _AcquireCtx:
        self.acquire_calls += 1
        return _AcquireCtx(
            conn=_FakeConn() if self._error is None else None,
            error=self._error,
        )


def _make_deps(**overrides: object) -> WorkerDeps:  # pyright: ignore[reportReturnType] # Why: test fake returns a SimpleNamespace duck-type of WorkerDeps; constructing a real WorkerDeps requires real asyncpg pools.
    defaults: dict[str, object] = {
        "shutdown_phase": ShutdownPhase.NONE,
        "dispatcher_pool": _StubPool(),
        "heartbeat_pool": _StubPool(),
        # The per-slot transaction pool is conditional: None on every
        # shape these tests exercise, so the readiness ping skips it.
        "slot_pool": None,
        "settings": SimpleNamespace(
            health_pg_ping_timeout=0.2,
            health_host="127.0.0.1",
            health_port=None,
            health_request_timeout=2.0,
            health_max_header_bytes=16 * 1024,
            health_readiness_check_timeout=5.0,
            max_heartbeat_failures=3,
            redis_url=None,
            health_socket_path="",  # tests override via _make_settings
            # Maintenance-health fields read by build_ready_body.
            sweep_interval=30.0,
            event_writer_batch_size=100,
        ),
        "is_leader": SimpleNamespace(is_set=lambda: False),
        "active_jobs": SimpleNamespace(count=lambda: 2),
        "heartbeat_failures": 0,
        "redis_client": None,
        "liveness": LoopLiveness(),
        "shutdown_started_at": None,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)  # type: ignore[return-value] # Why: same underlying constraint as above; pyright flags the return statement separately.


# ── compute_health all healthy ──────────────────────────────────


async def test_compute_health_all_healthy() -> None:
    """compute_health with all subsystems healthy.

    Asserts live=True, ready=True, reasons=[], pg_ping_ok=True,
    redis_configured=False, active_jobs=2, is_leader=False.
    (.)
    """
    deps = _make_deps()

    report = await compute_health(deps)

    assert isinstance(report, HealthReport)
    assert report.live is True
    assert report.ready is True
    assert report.reasons == []
    assert report.pg_ping_ok is True
    assert report.redis_configured is False
    assert report.active_jobs == 2
    assert report.is_leader is False


# ── compute_health with shutdown_phase=draining ─────────────────


async def test_compute_health_draining() -> None:
    """compute_health with deps.shutdown_phase=DRAINING.

    Asserts ready=False, 'shutdown_phase=DRAINING' in reasons,
    shutdown_phase field is ShutdownPhase.DRAINING. (.)
    """
    deps = _make_deps(shutdown_phase=ShutdownPhase.DRAINING)

    report = await compute_health(deps)

    assert report.ready is False
    assert "shutdown_phase=DRAINING" in report.reasons
    assert report.shutdown_phase == ShutdownPhase.DRAINING


# ── compute_health with PG ping timeout ────────────────────────


async def test_compute_health_pg_timeout() -> None:
    """compute_health with PG ping that times out.

    Asserts pg_ping_ok=False, 'pg_ping_timeout' in reasons,
    ready=False. (.)
    """
    timeout_pool = _StubPool(error=TimeoutError("acquire timed out"))
    deps = _make_deps(dispatcher_pool=timeout_pool)

    report = await compute_health(deps)

    assert report.pg_ping_ok is False
    assert "pg_ping_timeout" in report.reasons
    assert report.ready is False


# ── compute_health uses dispatcher_pool, never heartbeat_pool ──


async def test_compute_health_uses_dispatcher_pool() -> None:
    """compute_health acquires from dispatcher_pool, never heartbeat_pool.

    Stubs both pools with call counters; asserts acquire is called on
    dispatcher_pool exactly once and zero times on heartbeat_pool.
    (.)
    """
    dispatcher = _StubPool()
    heartbeat = _StubPool()
    deps = _make_deps(
        dispatcher_pool=dispatcher,
        heartbeat_pool=heartbeat,
        active_jobs=SimpleNamespace(count=lambda: 0),
    )

    await compute_health(deps)

    assert dispatcher.acquire_calls == 1
    assert heartbeat.acquire_calls == 0


# ── compute_health with redis_url=None is ready ─────────────────


async def test_compute_health_no_redis_ready() -> None:
    """compute_health with redis_url=None is fully ready (PG healthy).

    Asserts redis_configured=False and ready=True. (.)
    """
    deps = _make_deps()

    report = await compute_health(deps)

    assert report.redis_configured is False
    assert report.ready is True


# ── redis_configured via injected client (managed-identity) ──────


async def test_compute_health_redis_configured_via_client() -> None:
    """redis_configured is True when a redis_client exists without redis_url.

    Managed-identity deployments inject a client via redis_client_factory
    (or pass a caller-owned client) and never set TASKQ_REDIS_URL - the
    health report must reflect the working client, not the absent URL.
    """
    deps = _make_deps(redis_client=object())

    report = await compute_health(deps)

    assert report.redis_configured is True
    assert report.ready is True


async def test_compute_health_redis_configured_via_url() -> None:
    """redis_configured is True when redis_url is set (no client yet)."""
    deps = _make_deps(
        settings=SimpleNamespace(
            health_pg_ping_timeout=0.2,
            health_host="127.0.0.1",
            health_port=None,
            health_request_timeout=2.0,
            health_max_header_bytes=16 * 1024,
            health_readiness_check_timeout=5.0,
            max_heartbeat_failures=3,
            redis_url="redis://localhost/0",
            health_socket_path="",
        ),
    )

    report = await compute_health(deps)

    assert report.redis_configured is True
    assert report.ready is True


# ── check_live() ──────────────────────────────────────────────


def _capture_probe_timers(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[float, asyncio.TimerHandle]]:
    """Capture the timers a liveness check schedules, as (delay, handle) pairs.

    ``check_live`` schedules its probe timer before starting its bounded wait,
    so the probe is the first pair captured.
    """
    loop = asyncio.get_running_loop()
    original_call_later = loop.call_later
    timers: list[tuple[float, asyncio.TimerHandle]] = []

    def capture_call_later(
        delay: float, callback: Callable[..., object], *args: object
    ) -> asyncio.TimerHandle:
        handle = original_call_later(delay, callback, *args)
        timers.append((delay, handle))
        return handle

    monkeypatch.setattr(loop, "call_later", capture_call_later)
    return timers


async def test_check_live_responsive(monkeypatch: pytest.MonkeyPatch) -> None:
    """check_live() returns (True, 'ok') and cancels its timer on success."""
    timers = _capture_probe_timers(monkeypatch)

    live, msg = await check_live()

    assert live is True
    assert msg == "ok"
    _delay, timer = timers[0]
    assert timer.cancelled()


async def test_health_module_declares_public_api() -> None:
    """The health module declares its complete public surface."""
    from taskq.worker import health

    assert set(health.__all__) == {
        "CHECK_LIVE_TIMEOUT_SECS",
        "HealthReport",
        "HealthServer",
        "HealthTcpBindError",
        "HealthUnixBindCollisionError",
        "MaintenanceHealth",
        "ParsedHttpRequest",
        "ReadinessCheck",
        "UnixHealthProbeResult",
        "build_ready_body",
        "check_live",
        "compute_health",
        "default_worker_health_socket_path",
        "maintenance_health",
        "probe_unix_health_socket",
        "read_http_request",
        "read_http_request_outcome",
        "register_readiness_check",
        "serve_http_health_connection",
        "unregister_readiness_check",
        "write_http_response",
    }


@pytest.mark.parametrize(
    "bad_timeout",
    [0, 0.0, -1.0, float("nan"), float("inf"), float("-inf"), True, False],
)
async def test_check_live_rejects_invalid_timeout(bad_timeout: float) -> None:
    """check_live raises ValueError for non-positive, non-finite, and bool timeouts."""
    with pytest.raises(ValueError, match="timeout"):
        await check_live(timeout=bad_timeout)


async def test_check_live_probe_comes_due_inside_a_small_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A timeout below the probe's natural 10 ms delay still gets an earlier deadline.

    ``timeout`` is any finite positive number, so a caller may ask for a
    millisecond-scale probe; the scheduled delay must then scale below it. A
    fixed 10 ms delay puts the probe's deadline past the wait's, so every
    timeout under 20 ms answers ``(False, ...)`` on a perfectly healthy loop.
    Gated on the delay handed to the loop rather than on the answer, because a
    millisecond-scale wall-clock budget cannot be asserted reliably under
    parallel test load.
    """
    timers = _capture_probe_timers(monkeypatch)

    await check_live(timeout=0.005)

    delay, _timer = timers[0]
    assert delay < 0.005


async def test_check_live_reports_unresponsive_when_loop_is_wedged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged loop reports its timeout and releases the expired probe timer.

    The wedge is a synchronous callback (the real failure mode: an actor or
    callback hogging the loop) with an earlier deadline than the probe's, so it
    fires first and holds the loop through the probe's 0.1 s timeout.
    """
    loop = asyncio.get_running_loop()

    def wedge() -> None:
        time.sleep(0.25)

    loop.call_later(0.005, wedge)
    timers = _capture_probe_timers(monkeypatch)

    ok, msg = await check_live(timeout=0.1)

    assert ok is False
    assert "timeout after 0.1s" in msg
    _delay, timer = timers[0]
    assert timer.cancelled()


async def test_check_live_propagates_external_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation propagates and releases the pending probe timer."""
    timers = _capture_probe_timers(monkeypatch)
    probe = asyncio.create_task(check_live())
    await asyncio.sleep(0)  # let the probe schedule its timer and start waiting

    probe.cancel()

    with pytest.raises(asyncio.CancelledError):
        await probe
    _delay, timer = timers[0]
    assert timer.cancelled()


# ── pg connection error path (PostgresConnectionError) ──────────


async def test_compute_health_pg_connection_error() -> None:
    """compute_health with asyncpg.PostgresConnectionError.

    Asserts pg_ping_ok=False, 'pg_connection_error' in reasons,
    ready=False. (.)
    """
    error_pool = _StubPool(error=asyncpg.PostgresConnectionError("connection refused"))
    deps = _make_deps(dispatcher_pool=error_pool)

    report = await compute_health(deps)

    assert report.pg_ping_ok is False
    assert "pg_connection_error" in report.reasons
    assert report.ready is False


# ── slot pool readiness: a dead slot pool marks the worker unready ──


async def test_compute_health_pings_slot_pool_when_present() -> None:
    """A worker on the per-slot path must have its slot pool pinged.

    The dispatcher ping alone cannot see a dead slot pool, so the ping
    must actually run when the pool exists - a readiness gate that
    skipped it would report ready on the strength of a pool the
    transactional path never uses.
    """
    slot_pool = _StubPool()
    deps = _make_deps(slot_pool=slot_pool, slot_pool_probe_task=None)

    report = await compute_health(deps)

    assert report.ready is True
    assert report.pg_ping_ok is True
    assert report.reasons == []
    assert slot_pool.acquire_calls == 1


async def test_compute_health_slot_pool_unexpected_error_fails_closed() -> None:
    """A ping failure outside the asyncpg family must still fail closed.

    A broken pool raising something the typed handlers don't name must
    mark the worker unready - never propagate out of readiness and never
    report ready on the dispatcher pool's strength.
    """
    slot_pool = _StubPool(error=RuntimeError("bogus pool"))
    deps = _make_deps(slot_pool=slot_pool, slot_pool_probe_task=None)

    report = await compute_health(deps)

    assert report.ready is False
    assert report.pg_ping_ok is False
    assert "slot_pool_connection_error" in report.reasons


async def test_compute_health_dead_slot_pool_marks_unready() -> None:
    """A dead slot pool marks the worker unready even with a healthy
    dispatcher pool.

    Every transactional job on such a worker fails to acquire its
    transaction connection; reporting ready on the dispatcher pool's
    strength would be the shared-connection misattribution moved to the
    orchestrator - traffic routed to a worker that cannot transact.
    """
    slot_pool = _StubPool(error=asyncpg.InterfaceError("pool is closed"))
    deps = _make_deps(slot_pool=slot_pool, slot_pool_probe_task=None)

    report = await compute_health(deps)

    assert report.ready is False
    assert report.pg_ping_ok is False
    assert "slot_pool_connection_error" in report.reasons


async def test_compute_health_coded_server_error_on_slot_ping_is_not_unexpected() -> None:
    """A revoked credential on the slot ping's fresh-connection acquire
    is infrastructure, not a programming error.

    ``InvalidPasswordError`` is a coded server error - a ``PostgresError``
    that is not a ``PostgresConnectionError`` child - exactly what a
    rotation or terminate produces when the ping must open a fresh
    connection. It takes the connection-error path (fail-closed outcome
    unchanged) and never the ``ping-unexpected`` label that reads as a
    bug report to the 3am operator.
    """
    import structlog

    slot_pool = _StubPool(error=asyncpg.InvalidPasswordError("password authentication failed"))
    deps = _make_deps(slot_pool=slot_pool, slot_pool_probe_task=None)

    with structlog.testing.capture_logs() as logs:
        report = await compute_health(deps)

    assert report.ready is False
    assert report.pg_ping_ok is False
    assert "slot_pool_connection_error" in report.reasons
    assert all(log.get("event") != "health-slot-pool-ping-unexpected" for log in logs)


@pytest.mark.parametrize(
    "family_error",
    [
        asyncpg.InterfaceError("connection has been released back to the pool"),
        asyncpg.InternalClientError(
            "PoolConnectionHolder.release() called on a free connection holder"
        ),
        OSError("connection reset by peer"),
    ],
    ids=["interface-error", "internal-client-error", "os-error"],
)
async def test_compute_health_every_pool_infra_family_member_classifies_as_infra(
    family_error: BaseException,
) -> None:
    """The shared family is only as strong as its member list: every
    member of ``POOL_INFRA_EXCEPTIONS`` must take the connection-error
    path at the consumer (fail closed, connection-error reason, never the
    ``ping-unexpected`` label). A member dropped from the tuple - or a
    site reverting to a hand-rolled family - falls into the
    unexpected-error branch and fails here, so the single-source family
    cannot silently shrink."""
    import structlog

    slot_pool = _StubPool(error=family_error)
    deps = _make_deps(slot_pool=slot_pool, slot_pool_probe_task=None)

    with structlog.testing.capture_logs() as logs:
        report = await compute_health(deps)

    assert report.ready is False
    assert report.pg_ping_ok is False
    assert "slot_pool_connection_error" in report.reasons
    assert all(log.get("event") != "health-slot-pool-ping-unexpected" for log in logs)


async def test_compute_health_coded_server_error_on_dispatcher_ping_is_not_unexpected() -> None:
    """The dispatcher ping's acquire fails with the same infrastructure
    family - a coded server error there is a connection failure, not an
    unexpected error."""
    import structlog

    dispatcher = _StubPool(error=asyncpg.AdminShutdownError("server is shutting down"))
    deps = _make_deps(dispatcher_pool=dispatcher)

    with structlog.testing.capture_logs() as logs:
        report = await compute_health(deps)

    assert report.ready is False
    assert report.pg_ping_ok is False
    assert "pg_connection_error" in report.reasons
    assert all(log.get("event") != "health-pg-ping-unexpected" for log in logs)


# ── heartbeat_pool never called even on PG timeout ──────────────


async def test_heartbeat_pool_never_acquired_on_timeout() -> None:
    """heartbeat_pool.acquire never called even when PG ping times out."""
    dispatcher = _StubPool(error=TimeoutError("acquire timed out"))
    heartbeat = _StubPool()
    deps = _make_deps(dispatcher_pool=dispatcher, heartbeat_pool=heartbeat)

    await compute_health(deps)

    assert heartbeat.acquire_calls == 0


async def _http_get(sock_path: str, path: str) -> tuple[int, dict[str, str], str]:
    reader, writer = await asyncio.open_unix_connection(sock_path)
    try:
        request = f"GET {path} HTTP/1.0\r\nHost: localhost\r\n\r\n"
        writer.write(request.encode())
        await writer.drain()

        status_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
        status_code = int(status_line.decode().split(" ", 2)[1])

        headers: dict[str, str] = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            if line == b"\r\n" or not line:
                break
            key, value = line.decode().strip().split(": ", 1)
            headers[key.lower()] = value

        content_length = int(headers.get("content-length", 0))
        body = b""
        if content_length > 0:
            body = await asyncio.wait_for(reader.readexactly(content_length), timeout=2.0)

        return status_code, headers, body.decode()
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


def _make_settings(sock_path: str, **overrides: object) -> SimpleNamespace:
    defaults: dict[str, object] = {
        "health_pg_ping_timeout": 0.2,
        "health_host": "127.0.0.1",
        "health_port": None,
        "health_request_timeout": 2.0,
        "health_max_header_bytes": 16 * 1024,
        "health_readiness_check_timeout": 5.0,
        "max_heartbeat_failures": 3,
        "redis_url": None,
        "health_socket_path": sock_path,
        "health_tasks_enabled": False,
        # Maintenance-health fields read by build_ready_body.
        "sweep_interval": 30.0,
        "event_writer_batch_size": 100,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


_SOCK_ID_PREFIX = f"/tmp/tqht-{os.getpid()}-"  # noqa: S108 # Why: test socket paths must be short (<104 chars for macOS AF_UNIX limit); /tmp is the standard location.
_sock_id_seq = 0


def _next_sock_path() -> str:
    global _sock_id_seq
    _sock_id_seq += 1
    return f"{_SOCK_ID_PREFIX}{_sock_id_seq}.sock"


@pytest.fixture(scope="session", autouse=True)
def _cleanup_sock_files() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction] # Why: pytest autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Sweep this process's own tqht-<pid>-*.sock files after the session.

    HealthServer.start()/stop() already unlink these under normal test
    completion; this is a backstop for abnormal termination (a killed or
    timed-out run skips `finally` blocks and leaves the socket file
    behind). Scoped to _SOCK_ID_PREFIX (this PID only), so it can never
    touch a socket file from a different process or session.
    """
    yield
    for path in glob.glob(f"{_SOCK_ID_PREFIX}*.sock"):
        with contextlib.suppress(OSError):
            os.unlink(path)


# ── Readiness 503 body schema with cancelling ───────────────────


async def test_readiness_503_body_schema() -> None:
    """Readiness 503 body schema.

    Configure deps with shutdown_phase=CANCELLING and a healthy PG.
    Drive a request through _handle; parse the response body and assert
    all 5 wire fields are present, shutdown_phase=2, ready=False.
    """
    sock_path = _next_sock_path()
    deps = _make_deps(
        shutdown_phase=ShutdownPhase.CANCELLING,
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        status_code, _headers, body = await _http_get(sock_path, "/ready")
        assert status_code == 503

        data = json.loads(body)
        assert data["ready"] is False
        assert data["redis_configured"] is False
        assert data["active_jobs"] == 2
        assert data["is_leader"] is False
        assert data["shutdown_phase"] == 2
    finally:
        await server.stop()


# ── Stale socket cleanup ───────────────────────────────────────


async def test_stale_socket_cleanup() -> None:
    """Stale socket cleanup.

    Create a regular file at the chosen socket path. Call
    HealthServer.start(deps). Assert no OSError raised and the
    server is listening. Then stop() and assert the file is gone.
    (.)
    """
    sock_path = _next_sock_path()
    with open(sock_path, "w") as f:  # noqa: ASYNC230 # Why: test fixture creates junk file synchronously for stale-socket cleanup test.
        f.write("garbage")

    deps = _make_deps(
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        status_code, _headers, body = await _http_get(sock_path, "/live")
        assert status_code == 200
        data = json.loads(body)
        assert data["status"] == "ok"
    finally:
        await server.stop()

    assert not os.path.exists(  # noqa: ASYNC240
        sock_path
    )  # Why: test assertion checks file state synchronously; Path.exists() is a fast metadata read.


async def _echo_nothing_and_close(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """Peer handler that mirrors a real worker: accept, answer nothing, close.

    Closing the writer matters in tests that ``wait_closed()`` a peer: a
    handler that leaves the accepted transport open (e.g. a bare
    ``lambda r, w: None``) makes Python 3.12's ``Server.wait_closed()`` wait
    for that transport forever.
    """
    writer.close()
    with contextlib.suppress(ConnectionError):
        await writer.wait_closed()


async def test_stop_never_unlinks_a_path_this_server_never_bound() -> None:
    """The collision warn path: a live peer owns the socket file, this
    server's bind was refused, and boot continued elsewhere. ``stop()`` must
    leave the file exactly where it is - it is the peer's serving surface,
    and deleting it breaks every probe already routed to the peer.
    """
    peer_path = _next_sock_path()
    peer = await asyncio.start_unix_server(_echo_nothing_and_close, path=peer_path)
    try:
        deps = _make_deps(settings=_make_settings(peer_path))

        server = HealthServer()
        with pytest.raises(OSError, match="already in use"):
            await server.start(deps)
        await server.stop()

        assert os.path.exists(peer_path), (  # noqa: ASYNC240 # Why: test assertion checks file state synchronously; Path.exists() is a fast metadata read.
            "stop() unlinked the live peer's socket file this server never bound"
        )
    finally:
        peer.close()
        await peer.wait_closed()


# ── shutdown_phase JSON serialisation ──────────────────────────


async def test_shutdown_phase_serialisation_none() -> None:
    """shutdown_phase JSON serialisation - NONE.

    With deps.shutdown_phase=NONE (and otherwise healthy), drive /ready;
    parse JSON; assert body['shutdown_phase'] is None.
    (.)
    """
    sock_path = _next_sock_path()
    deps = _make_deps(
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        _status_code, _headers, body = await _http_get(sock_path, "/ready")
        data = json.loads(body)
        assert data["shutdown_phase"] is None
        assert data["ready"] is True
    finally:
        await server.stop()


async def test_shutdown_phase_serialisation_cancelling() -> None:
    """shutdown_phase JSON serialisation - CANCELLING.

    With deps.shutdown_phase=CANCELLING, assert body['shutdown_phase'] == 2.
    (.)
    """
    sock_path = _next_sock_path()
    deps = _make_deps(
        shutdown_phase=ShutdownPhase.CANCELLING,
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        _status_code, _headers, body = await _http_get(sock_path, "/ready")
        data = json.loads(body)
        assert data["shutdown_phase"] == 2
    finally:
        await server.stop()


# ── Import discipline ──────────────────────────────────────────


async def test_import_no_http_frameworks() -> None:
    """Import discipline.

    In a fresh subprocess, import taskq.worker.health and assert that
    none of fastapi, starlette, aiohttp are in sys.modules. (.)
    """
    check = (
        "import taskq.worker.health\n"
        "import sys\n"
        "for mod_name in ('fastapi', 'starlette', 'aiohttp'):\n"
        "    assert mod_name not in sys.modules, mod_name\n"
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        check,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _stdout, stderr = await proc.communicate()
    assert proc.returncode == 0, f"stderr: {stderr.decode()}"


# ── Metrics format smoke test ─────────────────────────────────────────


async def test_metrics_format_smoke() -> None:
    """Metrics format smoke test.

    Drive /metrics; parse the body line by line; assert the three
    taskq_* lines are present and each is preceded by # HELP and
    # TYPE lines. Verify Content-Type header. (.)
    """
    sock_path = _next_sock_path()
    deps = _make_deps(
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        status_code, headers, body = await _http_get(sock_path, "/metrics")
        assert status_code == 200
        assert headers.get("content-type") == "text/plain; version=0.0.4; charset=utf-8"

        lines = body.rstrip("\n").split("\n")
        metric_names = ("taskq_active_jobs", "taskq_is_leader", "taskq_shutdown_phase")
        for name in metric_names:
            assert any(line.startswith(f"# HELP {name}") for line in lines)
            assert any(line.startswith(f"# TYPE {name} gauge") for line in lines)
            assert any(line.startswith(f"{name} ") for line in lines)
    finally:
        await server.stop()


# ── Liveness does not touch PG ────────────────────────────────────────


async def test_liveness_does_not_touch_pg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Liveness does not touch PG.

    Stub compute_health with a counter; drive /live; assert the counter
    is zero. (.)
    """
    sock_path = _next_sock_path()
    deps = _make_deps(
        settings=_make_settings(sock_path),
    )

    call_count = 0

    async def _fake_compute_health(deps: object) -> HealthReport:
        nonlocal call_count
        call_count += 1
        return HealthReport(
            live=True,
            ready=True,
            reasons=[],
            shutdown_phase=ShutdownPhase.NONE,
            heartbeat_failures=0,
            max_heartbeat_failures=3,
            is_leader=False,
            redis_configured=False,
            pg_ping_ok=True,
            pg_ping_latency_ms=0.0,
            active_jobs=0,
            loop_tick_ages={},
            shutdown_elapsed_seconds=None,
        )

    monkeypatch.setattr("taskq.worker.health.compute_health", _fake_compute_health)

    server = HealthServer()
    await server.start(deps)
    try:
        status_code, _headers, body = await _http_get(sock_path, "/live")
        assert status_code == 200
        data = json.loads(body)
        assert data["status"] == "ok"
        assert call_count == 0
    finally:
        await server.stop()


# ── Slow-loris guard ──────────────────────────────────────────────────


async def test_slow_loris_guard() -> None:
    """Slow-loris guard.

    Open a Unix connection but never write request headers; assert the
    server closes the connection within ``health_request_timeout``, the
    setting that bounds the whole head-read (plus slack for scheduling).
    """
    sock_path = _next_sock_path()
    settings = _make_settings(sock_path)
    settings.health_request_timeout = 0.5
    deps = _make_deps(settings=settings)

    server = HealthServer()
    await server.start(deps)
    try:
        reader, writer = await asyncio.open_unix_connection(sock_path)
        try:
            data = await asyncio.wait_for(
                reader.read(1024), timeout=settings.health_request_timeout + 1.0
            )
            assert data == b""
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
    finally:
        await server.stop()


# ── 404 on unknown path ───────────────────────────────────────────────


async def test_404_unknown_path() -> None:
    """GET /nonexistent returns HTTP 404 with empty body."""
    sock_path = _next_sock_path()
    deps = _make_deps(
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        status_code, _headers, body = await _http_get(sock_path, "/nonexistent")
        assert status_code == 404
        assert body == ""
    finally:
        await server.stop()


# ── 404 on non-GET method ─────────────────────────────────────────────


async def test_404_post_method() -> None:
    """POST /live returns HTTP 404."""
    sock_path = _next_sock_path()
    deps = _make_deps(
        settings=_make_settings(sock_path),
    )

    server = HealthServer()
    await server.start(deps)
    try:
        reader, writer = await asyncio.open_unix_connection(sock_path)
        try:
            writer.write(b"POST /live HTTP/1.0\r\nHost: localhost\r\n\r\n")
            await writer.drain()

            status_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            status_code = int(status_line.decode().split(" ", 2)[1])

            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=2.0)
                if line == b"\r\n" or not line:
                    break

            assert status_code == 404
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
    finally:
        await server.stop()


# ── /tasks privileged dump endpoint ────────────────────────────────────────


async def test_tasks_endpoint_disabled_by_default_returns_404() -> None:
    """TASKQ_HEALTH_TASKS_ENABLED unset: the privileged dump route is
    indistinguishable from a missing route."""
    sock_path = _next_sock_path()
    deps = _make_deps(settings=_make_settings(sock_path))
    server = HealthServer()
    await server.start(deps)
    try:
        status_code, _headers, _body = await _http_get(sock_path, "/tasks")
        assert status_code == 404
    finally:
        await server.stop()


async def test_tasks_endpoint_enabled_returns_dump_records() -> None:
    """Enabled: 200 with minimized records (name, coro, await sites) - and
    the socket is owner-only from bind time (no group/other bits)."""
    sock_path = _next_sock_path()
    deps = _make_deps(
        settings=_make_settings(sock_path, health_tasks_enabled=True),
    )
    server = HealthServer()
    await server.start(deps)
    try:
        mode = stat.S_IMODE(os.stat(sock_path).st_mode)
        assert mode & 0o077 == 0, f"socket must be owner-only, got {oct(mode)}"

        status_code, _headers, body = await _http_get(sock_path, "/tasks")
        assert status_code == 200
        data = json.loads(body)
        assert isinstance(data["tasks"], list)
        assert any("task" in rec and "coro" in rec and "sites" in rec for rec in data["tasks"])
    finally:
        await server.stop()
