"""TCP/HTTP health listener: the probe surface Azure Container Apps can actually reach.

ACA supports only ``httpGet``/``tcpSocket`` probes against a container TCP port - there is no
``exec`` probe type (https://learn.microsoft.com/en-us/azure/container-apps/health-probes,
"Restrictions": "``exec`` probes aren't supported"), so the Unix-socket-only health server was
unprobeable there. Every test below drives a *real* listener over a *real* socket with a plain
client; nothing here mocks the responder.
"""

import asyncio
import contextlib
import errno
import json
import os
import pathlib
import socket
import sys
import time
from collections.abc import AsyncGenerator
from types import SimpleNamespace

import pytest
import structlog.testing

from taskq.settings import WorkerSettings
from taskq.testing.health import unique_health_sock_path
from taskq.worker import (
    health as health_mod,  # pyright: ignore[reportPrivateImportUsage]  # Why: the namespace whose os binding must carry the stat fake (patch where it is looked up).
)
from taskq.worker.health import (
    HealthServer,
    HealthTcpBindError,
    HealthUnixBindCollisionError,
    UnixHealthProbeResult,
    probe_unix_health_socket,
    read_http_request,
    register_readiness_check,
    unregister_readiness_check,
)
from tests._ns_patch import module_ns_proxy
from tests._workgroup_health_child import (
    StubPool as _StubPool,
)
from tests._workgroup_health_child import (
    make_stub_worker_deps as _make_deps,
)
from tests._workgroup_health_child import (
    make_stub_worker_settings as _make_settings,
)


def _next_sock_path() -> str:
    return unique_health_sock_path("health_http")


@contextlib.asynccontextmanager
async def _running(
    *,
    pool: _StubPool | None = None,
    http: bool = True,
    tasks_enabled: bool = False,
) -> AsyncGenerator[tuple[HealthServer, SimpleNamespace]]:
    settings = _make_settings(
        _next_sock_path(),
        # Port 0 asks the OS for an ephemeral port so parallel test workers never collide.
        health_port=0 if http else None,
        health_tasks_enabled=tasks_enabled,
    )
    server = HealthServer()
    await server.start(_make_deps(settings, pool=pool))
    try:
        yield server, settings
    finally:
        await server.stop()


def _port(server: HealthServer) -> int:
    """The listening TCP port, asserted present - every caller here enabled HTTP."""
    port = server.bound_port
    assert port is not None
    return port


# ── Raw clients: no HTTP library, exactly what a probe sends ───────────


async def _tcp_request(port: int, raw: bytes) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(raw)
    await writer.drain()
    try:
        return await asyncio.wait_for(reader.read(-1), timeout=5.0)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


async def _tcp_get(port: int, path: str, *, method: str = "GET") -> bytes:
    return await _tcp_request(
        port, f"{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode("ascii")
    )


async def _unix_get(sock_path: str, path: str) -> bytes:
    reader, writer = await asyncio.open_unix_connection(sock_path)
    writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode("ascii"))
    await writer.drain()
    try:
        return await asyncio.wait_for(reader.read(-1), timeout=5.0)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


# ── 1. /live and /ready over a real TCP socket ─────────────────────────


async def test_http_live_returns_200() -> None:
    """A probe's GET /live over TCP gets a 200 status line and a JSON body."""
    async with _running() as (server, _settings):
        resp = await _tcp_get(_port(server), "/live")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
    assert b'{"status":"ok"}' in resp.replace(b'{"status": "ok"}', b'{"status":"ok"}')
    assert b"Content-Length:" in resp


async def test_http_ready_returns_200_when_healthy() -> None:
    """GET /ready over TCP is 200 while the worker is running and PG pings."""
    async with _running() as (server, _settings):
        resp = await _tcp_get(_port(server), "/ready")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
    assert b'"ready"' in resp


async def test_http_ready_returns_503_when_pg_unreachable() -> None:
    """503 is driven by the real condition - an unusable pool - not a patched responder.

    ACA/K8s treat 200-399 as success, so an unready worker MUST answer outside that band or the
    orchestrator will route traffic to it.
    """
    async with _running(pool=_StubPool(error=OSError("pg down"))) as (server, _settings):
        resp = await _tcp_get(_port(server), "/ready")
    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    assert b"pg_connection_error" in resp


async def test_http_unknown_path_returns_404() -> None:
    async with _running() as (server, _settings):
        resp = await _tcp_get(_port(server), "/nope")
    assert resp.startswith(b"HTTP/1.0 404 Not Found\r\n"), resp


async def test_http_head_live_returns_status_without_body() -> None:
    """HEAD is answered with the status line and headers, never a body."""
    async with _running() as (server, _settings):
        resp = await _tcp_get(_port(server), "/live", method="HEAD")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
    head, _, body = resp.partition(b"\r\n\r\n")
    assert body == b"", resp
    assert b"Content-Length:" in head


async def test_http_response_declares_connection_close() -> None:
    """Probe clients reuse nothing; be explicit so no client waits for a keep-alive."""
    async with _running() as (server, _settings):
        resp = await _tcp_get(_port(server), "/live")
    assert b"Connection: close\r\n" in resp, resp


# ── 2. The privileged /tasks dump never leaves the Unix socket ─────────


async def test_tasks_dump_is_not_exposed_over_tcp() -> None:
    """``health_tasks_enabled`` documents /tasks as "Unix socket only".

    The TCP listener is network-reachable in a way the Unix socket is not, so the stack dump must
    stay 404 there even when the setting is on.
    """
    async with _running(tasks_enabled=True) as (server, settings):
        tcp = await _tcp_get(_port(server), "/tasks")
        unix = await _unix_get(settings.health_socket_path, "/tasks")
    assert tcp.startswith(b"HTTP/1.0 404 Not Found\r\n"), tcp
    assert unix.startswith(b"HTTP/1.0 200 OK\r\n"), unix


# ── 3. Fail closed: a configured-but-unbindable port kills startup ─────


async def test_unbindable_port_fails_startup_loudly() -> None:
    """The single most important behaviour: never run with probes silently dead.

    A worker that starts anyway would answer nothing on the probe port; an ACA/K8s readiness probe
    failing is recoverable, but a worker that *thinks* it is serving probes while the operator
    believes they are configured is not. Startup must raise.
    """
    squatter = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    squatter.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    squatter.bind(("127.0.0.1", 0))
    squatter.listen(1)
    taken_port = int(squatter.getsockname()[1])

    settings = _make_settings(_next_sock_path(), health_port=taken_port)
    server = HealthServer()
    try:
        with pytest.raises(HealthTcpBindError):
            await server.start(_make_deps(settings))
    finally:
        await server.stop()
        squatter.close()


async def test_failed_http_bind_releases_the_unix_socket() -> None:
    """A failed start must not leave the Unix socket path bound and orphaned."""
    squatter = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    squatter.bind(("127.0.0.1", 0))
    squatter.listen(1)
    taken_port = int(squatter.getsockname()[1])

    sock_path = _next_sock_path()
    settings = _make_settings(sock_path, health_port=taken_port)
    server = HealthServer()
    try:
        with pytest.raises(HealthTcpBindError) as excinfo:
            await server.start(_make_deps(settings))
        assert excinfo.value.host == "127.0.0.1"
        assert excinfo.value.port == taken_port
        assert isinstance(excinfo.value.__cause__, OSError)
        await server.stop()
        assert not pathlib.Path(  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches tests/test_health.py:403.
            sock_path
        ).exists(), "unix socket left behind after a failed HTTP bind"
    finally:
        squatter.close()


# ── 4. The Unix socket is unchanged, both with and without HTTP ────────


async def test_unix_socket_still_works_with_http_enabled() -> None:
    async with _running(http=True) as (server, settings):
        assert _port(server) > 0
        resp = await _unix_get(settings.health_socket_path, "/ready")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_unix_socket_works_with_http_disabled() -> None:
    async with _running(http=False) as (server, settings):
        assert server.bound_port is None
        resp = await _unix_get(settings.health_socket_path, "/ready")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_no_tcp_listener_when_port_unset() -> None:
    """Off by default: nothing binds a port nobody asked for."""
    async with _running(http=False) as (server, _settings):
        assert server.bound_port is None


# ── 4b. The two transports bind independently ────────────────────


async def _peer_http_ok(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """A live peer worker's stand-in: answers every request with a bare 200."""
    with contextlib.suppress(
        Exception
    ):  # Why: the peer must survive probe clients that vanish mid-request.
        await asyncio.wait_for(reader.readline(), timeout=5.0)
        writer.write(b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        await writer.drain()
    writer.close()
    with contextlib.suppress(OSError):
        await writer.wait_closed()


async def test_unix_collision_with_health_port_still_serves_tcp() -> None:
    """A Unix-path collision must not take the TCP probe listener
    down with it.

    Before, ``start()`` bound the Unix socket first and aborted on the
    collision before ever attempting the TCP bind, so a worker deployed
    with ``health_port`` (the ACA/K8s probe surface) booted, registered,
    claimed work, and answered NOTHING at the port its probes target.
    The TCP bind must be attempted anyway, the collision must surface as
    its own partial-start type, and ``stop()`` must clean up exactly what
    the partial start owns: the TCP listener closed, the live peer's
    socket file left exactly where it was.
    """
    peer_path = _next_sock_path()
    peer = await asyncio.start_unix_server(_peer_http_ok, path=peer_path)
    server = HealthServer()
    try:
        settings = _make_settings(peer_path, health_port=0)
        with pytest.raises(HealthUnixBindCollisionError) as excinfo:
            await server.start(_make_deps(settings))
        assert excinfo.value.path == peer_path
        assert excinfo.value.errno == errno.EADDRINUSE
        assert "live peer worker owns the path" in str(excinfo.value)
        assert "unique TASKQ_HEALTH_SOCKET_PATH" in str(excinfo.value), (
            "the peer-collision message must keep prescribing the per-replica fix"
        )
        # The port-routed probe surface is up and answering despite the
        # collision: this is the whole fix. Captured while the listener
        # lives: stop() nulls the server object it came from.
        port = _port(server)
        resp = await _tcp_get(port, "/live")
        assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
        # The peer keeps its serving surface while this worker runs.
        assert (await _unix_get(peer_path, "/live")).startswith(b"HTTP/1.0 200 OK\r\n")

        with structlog.testing.capture_logs() as stop_logs:
            await server.stop()

        # Partial-start cleanup: the TCP listener is gone (no leaked fd
        # serving probes for a dead worker), the peer's file was never this
        # server's to unlink, and stop() does not warn about "not the one
        # this worker bound" for a socket it never bound at all. Checked
        # with the peer still live: its own close() unlinks its path, and
        # that must stay the only thing that ever does.
        port_refused = False
        try:
            await asyncio.open_connection("127.0.0.1", port)
        except OSError:
            port_refused = True
        assert port_refused, "stop() left the TCP probe listener serving after teardown"
        assert pathlib.Path(peer_path).exists(), (  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches tests/test_health_http.py's existing convention.
            "stop() unlinked the live peer's socket file"
        )
        assert (await _unix_get(peer_path, "/live")).startswith(b"HTTP/1.0 200 OK\r\n"), (
            "the peer stopped answering after this worker's stop(): its "
            "serving surface was disturbed"
        )
        assert not any(e["event"] == "health-server-stop-skipped-unlink" for e in stop_logs), (
            "a never-bound path must be skipped silently, not reported as a shutdown-race near-miss"
        )
    finally:
        peer.close()
        await peer.wait_closed()


async def test_a_directory_at_the_socket_path_with_a_port_set_reports_the_real_cause() -> None:
    """F5: a non-collision Unix-bind failure must not wear the peer message.

    A directory at the socket path fails the bind (the stale-file cleaner
    cannot remove it), and the old message told the operator "a live peer
    owns the path, give each replica a unique
    TASKQ_HEALTH_SOCKET_PATH", which sends them hunting for a peer that
    does not exist. The message now names the errno shape, but the TYPE
    and the ownership contract are unchanged: with a port set the TCP
    listener is still up and owned (surfacing the bind failure as the bare
    "owns nothing" OSError would leak it), ``stop()`` cleans exactly the
    TCP listener, and the directory is never this server's to remove.

    The review's other shapes never reach the handler at all (a stale
    socket file, a bind-only leftover, and a regular file are all
    cleaned by ``_unlink_stale_socket`` and the bind succeeds), pinned
    by ``test_stale_socket_cleanup`` and the stale-socket suite.
    """
    base = _next_sock_path()
    dir_path = f"{base}.d"
    os.mkdir(dir_path)
    server = HealthServer()
    try:
        settings = _make_settings(dir_path, health_port=0)
        with pytest.raises(HealthUnixBindCollisionError) as excinfo:
            await server.start(_make_deps(settings))
        assert excinfo.value.path == dir_path
        expected_errnos = (
            {errno.EPERM, errno.EACCES} if sys.platform == "darwin" else {errno.EISDIR}
        )
        assert excinfo.value.errno in expected_errnos, (
            f"the directory-shape bind failure reported unexpected errno {excinfo.value.errno}"
        )
        assert "live peer" not in str(excinfo.value), (
            "the peer-collision message was shown for a path that is a directory"
        )
        assert "unusable" in str(excinfo.value)
        # The ownership contract is the same as the collision's: the TCP
        # probe listener is up and must be stopped by this server.
        resp = await _tcp_get(_port(server), "/live")
        assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
    finally:
        with structlog.testing.capture_logs() as stop_logs:
            await server.stop()

    assert not any(e["event"] == "health-server-stop-skipped-unlink" for e in stop_logs), (
        "a never-bound path (a directory, no less) must be skipped silently"
    )
    assert pathlib.Path(dir_path).is_dir(), (  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches this file's existing convention.
        "stop() must never try to remove the directory"
    )
    with contextlib.suppress(OSError):
        os.rmdir(dir_path)


async def test_unix_collision_without_health_port_keeps_the_bare_oserror_contract() -> None:
    """No ``health_port`` configured: the collision keeps today's answer.

    Nothing of the server's is serving anywhere, so the boot's
    warn-and-continue (the contract) fires on a plain ``OSError`` and
    no stop is owed: ``stop()`` stays a safe no-op that never touches the
    peer's file. Pinning the TYPE matters: ``HealthUnixBindCollisionError``
    subclasses ``OSError``, so a bare ``pytest.raises(OSError)`` cannot
    tell the two contracts apart.
    """
    peer_path = _next_sock_path()
    peer = await asyncio.start_unix_server(_peer_http_ok, path=peer_path)
    server = HealthServer()
    try:
        settings = _make_settings(peer_path)  # health_port unset
        with pytest.raises(OSError) as excinfo:
            await server.start(_make_deps(settings))
        assert type(excinfo.value) is OSError, (
            "with no TCP listener to save, the collision must stay the bare "
            f"OSError the bootstrap's warn-and-continue expects, got {type(excinfo.value)}"
        )
        assert excinfo.value.errno == errno.EADDRINUSE
        await server.stop()
        assert pathlib.Path(peer_path).exists(), (  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches this file's existing convention.
            "stop() unlinked a path it never bound"
        )
        assert (await _unix_get(peer_path, "/live")).startswith(b"HTTP/1.0 200 OK\r\n")
    finally:
        peer.close()
        await peer.wait_closed()


async def test_a_unix_bind_failure_with_health_tasks_enabled_still_reaches_the_tcp_bind() -> None:
    """The tasks-enabled Unix arm fails the same way as the plain arm.

    ``start()`` binds the Unix socket through two branches (the
    tasks-enabled one wraps the bind in a umask swap), and both must
    route a bind failure into the same partial-start outcome: the TCP
    bind is still attempted, and the collision is raised only after it,
    as its own type. Pinning the tasks-enabled arm keeps the umask-wrapped
    branch from silently diverging from the contract the other arm
    implements.
    """
    peer_path = _next_sock_path()
    peer = await asyncio.start_unix_server(_peer_http_ok, path=peer_path)
    server = HealthServer()
    try:
        settings = _make_settings(peer_path, health_port=0, health_tasks_enabled=True)
        with pytest.raises(HealthUnixBindCollisionError) as excinfo:
            await server.start(_make_deps(settings))
        assert excinfo.value.errno == errno.EADDRINUSE
        assert "live peer worker owns the path" in str(excinfo.value)
        resp = await _tcp_get(_port(server), "/live")
        assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
    finally:
        await server.stop()
        peer.close()
        await peer.wait_closed()


async def test_stop_when_the_stat_cannot_read_the_inode_never_unlinks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stat that fails with something other than a missing file leaves
    ownership unprovable, so ``stop()`` never unlinks and records the
    skip.

    The F3 pin above covers the ENOENT arm (the clean outcome on
    3.13+, where asyncio's own ``close()`` has usually done the
    unlink). This is the sibling arm: the file is still there but
    ``os.stat`` cannot read it (a permission error on the directory
    chain), so the inode is unknown, the guard cannot prove this
    server still owns the path, and ``stop()`` itself must never
    attempt the unlink - pinned by an unlink spy on the module's own
    ``os`` binding. (An earlier form asserted the socket file survived
    the teardown; that outcome was held up by the clock-fake reaching
    asyncio's own unlink guard through the GLOBAL ``os`` module - once
    the fake is scoped to the health module, asyncio's same-inode
    cleanup legitimately removes the file on 3.13+, and survival is
    not this test's subject.)
    """
    sock_path = _next_sock_path()
    settings = _make_settings(sock_path)
    server = HealthServer()
    await server.start(_make_deps(settings))
    assert pathlib.Path(sock_path).exists(), "sanity: the server bound the path"  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches this file's existing convention.

    real_stat = os.stat
    real_unlink = os.unlink
    stop_module_unlinks: list[object] = []

    def _stat_unreadable(path: object, **kwargs: object) -> os.stat_result:
        if path == sock_path:
            raise PermissionError(errno.EACCES, "Operation not permitted", sock_path)
        return real_stat(path, **kwargs)  # type: ignore[arg-type]

    def _spy_unlink(path: object, **kwargs: object) -> None:
        stop_module_unlinks.append(path)
        real_unlink(path)  # type: ignore[arg-type]

    # Patch where the names are looked up - the health module's own ``os``
    # binding (HealthServer.stop's ownership probe and unlink) - not through
    # to the global os module. The old global spelling also blinded
    # asyncio's own same-inode socket cleanup (unix_events resolves ``os``
    # globally too), which is what made the previous "file survives"
    # assertion hold; the guard under test is HealthServer.stop's, and the
    # unlink spy pins it directly without reaching into asyncio's namespace
    # (tests/_ns_patch.py).
    monkeypatch.setattr(
        health_mod,
        "os",
        module_ns_proxy(os, stat=_stat_unreadable, unlink=_spy_unlink),  # pyright: ignore[reportPrivateImportUsage]
    )
    try:
        with structlog.testing.capture_logs() as captured:
            await server.stop()
        assert not stop_module_unlinks, (
            "stop() unlinked a socket whose ownership it could not prove"
        )
        assert any(e["event"] == "health-server-stop-skipped-unlink" for e in captured), (
            "an unprovable-ownership stop must record why it did not unlink"
        )
    finally:
        monkeypatch.undo()
        with contextlib.suppress(OSError):
            os.unlink(sock_path)


async def test_stop_with_the_socket_already_unlinked_is_clean() -> None:
    """F3: a path already gone at ``stop()`` is the clean outcome, not the race.

    Python 3.13's ``Server.close()`` unlinks the socket it served (inode-guarded;
    the review proved a replacement's file survives it), so by the time
    ``stop()`` looks, every clean stop on 3.13+ finds no file. The file is
    removed by hand here so the pin holds on every version: no
    ``health-server-stop-skipped-unlink`` WARN (that is reserved for a
    DIFFERENT file sitting at the path), and the ``health-server-stopped``
    record still fires, because the stop did complete.
    """
    sock_path = _next_sock_path()
    settings = _make_settings(sock_path)
    server = HealthServer()
    await server.start(_make_deps(settings))
    try:
        assert pathlib.Path(sock_path).exists(), (  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches this file's existing convention.
            "sanity: the server bound the path"
        )
        # What asyncio's own close() does on 3.13+ before stop() looks.
        os.unlink(sock_path)
        with structlog.testing.capture_logs() as captured:
            await server.stop()
        assert not any(e["event"] == "health-server-stop-skipped-unlink" for e in captured), (
            "a path already unlinked cleanly was reported as a shutdown-race near-miss"
        )
        assert any(e["event"] == "health-server-stopped" for e in captured), (
            "the clean-stop record must still be emitted: the stop completed"
        )
    finally:
        with contextlib.suppress(OSError):
            await server.stop()  # idempotent backstop; also enoent-clean now


async def test_unix_and_tcp_both_collide_refuses_startup_and_leaves_the_peer_alone() -> None:
    """When both transports collide, the TCP refusal governs the boot.

    The newcomer must refuse to start (``HealthTcpBindError``, the
    manifest routes probes to that port), and its failed boot must not
    disturb the worker already serving on the Unix path: the peer's
    socket file survives the newcomer's cleanup untouched.
    """
    peer_path = _next_sock_path()
    peer = await asyncio.start_unix_server(_peer_http_ok, path=peer_path)

    squatter = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    squatter.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    squatter.bind(("127.0.0.1", 0))
    squatter.listen(1)
    taken_port = int(squatter.getsockname()[1])

    server = HealthServer()
    try:
        settings = _make_settings(peer_path, health_port=taken_port)
        with pytest.raises(HealthTcpBindError):
            await server.start(_make_deps(settings))
        assert pathlib.Path(peer_path).exists(), (  # noqa: ASYNC240  # Why: a single fast metadata read in a test assertion; matches this file's existing convention.
            "the refused boot unlinked the live peer's unix socket file"
        )
        assert (await _unix_get(peer_path, "/live")).startswith(b"HTTP/1.0 200 OK\r\n")
    finally:
        await server.stop()
        squatter.close()
        peer.close()
        await peer.wait_closed()


# ── 5. Hostile input must not take the listener down ───────────────────


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(b"\r\n\r\n", id="empty-request-line"),
        pytest.param(b"GARBAGE\r\n\r\n", id="no-spaces"),
        pytest.param(b"\x00\x01\x02\xff\r\n\r\n", id="binary"),
        pytest.param(b"GET\r\n\r\n", id="truncated-request-line"),
    ],
)
async def test_malformed_request_does_not_kill_listener(raw: bytes) -> None:
    async with _running() as (server, _settings):
        with contextlib.suppress(OSError):
            await _tcp_request(_port(server), raw)
        # The listener must still answer a well-formed probe afterwards.
        resp = await _tcp_get(_port(server), "/live")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_minimal_two_token_request_line_is_accepted() -> None:
    """Minimal raw-socket probes omitting the HTTP version token are accepted."""
    async with _running() as (server, _settings):
        resp = await _tcp_request(_port(server), b"GET /live\r\n\r\n")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_health_http_rejects_log_typed_low_cardinality_reasons() -> None:
    """Bare-LF framing, oversized head, and read timeout emit WARNING with low-cardinality reason;
    clean TCP close emits DEBUG only (never WARNING)."""
    settings = _make_settings(_next_sock_path(), health_port=0)
    settings.health_request_timeout = 0.1
    settings.health_max_header_bytes = 128
    server = HealthServer()
    with structlog.testing.capture_logs() as logs:
        await server.start(_make_deps(settings))
        try:
            port = _port(server)

            # 1. Clean TCP open-and-close (TCP liveness check) -> client_closed at DEBUG only.
            _, close_writer = await asyncio.open_connection("127.0.0.1", port)
            close_writer.close()
            await close_writer.wait_closed()

            # 2. Bare-LF framing -> malformed_framing at WARNING.
            with contextlib.suppress(OSError):
                await _tcp_request(port, b"GET /live HTTP/1.1\nHost: localhost\r\n\r\n")

            # 3. Oversized head -> oversized_head at WARNING.
            with contextlib.suppress(OSError):
                await _tcp_request(
                    port, b"GET /live HTTP/1.1\r\nX-Big: " + b"a" * 256 + b"\r\n\r\n"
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
            resp = await _tcp_get(port, "/live")
            assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp
        finally:
            await server.stop()

    rejects = [e for e in logs if e.get("event") == "health-request-rejected"]
    warning_reasons = {e["reason"] for e in rejects if e.get("log_level") == "warning"}
    debug_reasons = {e["reason"] for e in rejects if e.get("log_level") == "debug"}
    assert warning_reasons == {"malformed_framing", "oversized_head", "read_timeout"}
    assert "client_closed" not in warning_reasons
    assert "client_closed" in debug_reasons


async def test_oversized_header_is_dropped_and_listener_survives() -> None:
    """A header larger than ``health_max_header_bytes`` is refused, not buffered forever."""
    async with _running() as (server, _settings):
        flood = b"GET /live HTTP/1.1\r\n" + (b"X-Pad: " + b"a" * 512 + b"\r\n") * 200 + b"\r\n"
        with contextlib.suppress(OSError):
            await _tcp_request(_port(server), flood)
        resp = await _tcp_get(_port(server), "/live")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_drip_fed_headers_do_not_hold_the_connection_open() -> None:
    """A per-line timeout alone does not bound the header loop.

    A peer sending one *valid* header line just under the per-line timeout never trips it while
    holding a connection - and its server task - indefinitely. The TCP listener is
    network-reachable, so the whole head-read is bounded by ``health_request_timeout`` regardless
    of per-line progress.
    """
    async with _running() as (server, settings):
        deadline: float = settings.health_request_timeout
        started = time.monotonic()
        reader, writer = await asyncio.open_connection("127.0.0.1", _port(server))
        try:
            writer.write(b"GET /live HTTP/1.1\r\n")
            await writer.drain()
            # Drip a valid header line every deadline/4 - never enough to trip a per-line
            # timeout - for 2.5x longer than the total deadline allows.
            with contextlib.suppress(OSError, TimeoutError):
                for _ in range(10):
                    await asyncio.sleep(deadline / 4)
                    writer.write(b"X-Drip: 1\r\n")
                    await writer.drain()
            # The server hangs up on its own: a clean EOF, or a reset when it closes with a
            # drip still in flight. Either proves it stopped waiting; a timeout here would
            # mean the connection (and its server task) is held open indefinitely.
            try:
                leftover = await asyncio.wait_for(reader.read(-1), timeout=2.0)
            except ConnectionError:
                pass
            except TimeoutError:
                pytest.fail("server held a drip-fed connection open past health_request_timeout")
            else:
                assert leftover == b"", leftover
            elapsed = time.monotonic() - started
            assert elapsed < deadline * 3, f"hangup took {elapsed:.2f}s, deadline {deadline}s"
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

        resp = await _tcp_get(_port(server), "/live")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_post_parse_value_error_returns_500_and_logs_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ValueError raised after valid HTTP parsing must return 500 and log health-request-error."""

    async def exploding_compute_health(_deps: object) -> object:
        raise ValueError("unexpected readiness serialization error")

    monkeypatch.setattr(health_mod, "compute_health", exploding_compute_health)
    with structlog.testing.capture_logs() as logs:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), "/ready")

    assert resp.startswith(b"HTTP/1.0 500 Internal Server Error\r\n"), resp
    _, _, body = resp.partition(b"\r\n\r\n")
    assert json.loads(body) == {"error": "internal"}
    errors = [e for e in logs if e.get("event") == "health-request-error"]
    assert len(errors) == 1
    assert errors[0]["log_level"] == "error"
    assert errors[0]["endpoint"] == "/ready"
    assert errors[0]["error"] == "unexpected readiness serialization error"
    assert errors[0]["error_type"] == "ValueError"
    assert isinstance(errors[0]["exc_info"], ValueError)


async def test_unknown_path_logs_bounded_other_endpoint_on_access_log() -> None:
    """Unknown request paths are collapsed to 'other' on health-request access logs."""
    attacker_path = "/attacker/high-cardinality/path-999"
    with structlog.testing.capture_logs() as logs:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), attacker_path)

    assert resp.startswith(b"HTTP/1.0 404 Not Found\r\n"), resp
    access_logs = [e for e in logs if e.get("event") == "health-request"]
    assert len(access_logs) == 1
    assert access_logs[0]["endpoint"] == "other"
    assert access_logs[0]["status_code"] == 404
    for event in logs:
        assert attacker_path not in repr(event)


# ── 6. Consumer-registered readiness checks ────────────────────────────


async def test_registered_readiness_check_can_fail_the_probe() -> None:
    """Consumers extend readiness without forking the responder or the report."""

    async def _dependency_down() -> str | None:
        return "search index unreachable"

    register_readiness_check("search_index", _dependency_down)
    try:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), "/ready")
    finally:
        unregister_readiness_check("search_index")

    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    assert b"search index unreachable" in resp


async def test_registered_readiness_check_passing_keeps_200() -> None:
    async def _ok() -> str | None:
        return None

    register_readiness_check("ok_check", _ok)
    try:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), "/ready")
    finally:
        unregister_readiness_check("ok_check")
    assert resp.startswith(b"HTTP/1.0 200 OK\r\n"), resp


async def test_raising_readiness_check_fails_closed() -> None:
    """A check that raises must read as unready, never as ready."""

    async def _boom() -> str | None:
        raise RuntimeError("kaboom")

    register_readiness_check("boom", _boom)
    try:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), "/ready")
    finally:
        unregister_readiness_check("boom")
    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    assert b"boom" in resp


async def test_raising_readiness_check_scrubs_credentials_in_ready_body() -> None:
    """A raising readiness check must not leak raw exception credentials or
    Postgres DETAIL row values into the /ready HTTP response body."""
    secret = "readiness-http-secret-5544"
    detail_canary = "readiness-http-row-9876"

    async def _leaking_check() -> str | None:
        raise RuntimeError(
            f"connect failed: postgresql://svc:{secret}@db.internal/taskq\n"
            f"DETAIL:  Key (idempotency_key)=({detail_canary}) already exists."
        )

    register_readiness_check("leaking_dep", _leaking_check)
    try:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), "/ready")
    finally:
        unregister_readiness_check("leaking_dep")

    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    body = json.loads(resp.split(b"\r\n\r\n", 1)[1])
    assert body["ready"] is False
    reasons_text = " ".join(body["reasons"])
    assert secret not in reasons_text
    assert detail_canary not in reasons_text
    assert "DETAIL" not in reasons_text
    assert "leaking_dep:" in reasons_text
    assert "postgresql://svc:***@db.internal/taskq" in reasons_text


@pytest.mark.parametrize("message", ["", "   "], ids=["empty", "whitespace"])
async def test_raising_readiness_check_with_blank_message_uses_type_name(message: str) -> None:
    """An exception whose scrubbed message is empty reports its type name in
    both the shared readiness body and the readiness-check log line."""

    async def _blank_check() -> str | None:
        raise RuntimeError(message)

    register_readiness_check("blank_dep", _blank_check)
    try:
        with structlog.testing.capture_logs() as logs:
            async with _running() as (server, _settings):
                resp = await _tcp_get(_port(server), "/ready")
    finally:
        unregister_readiness_check("blank_dep")

    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    body = json.loads(resp.split(b"\r\n\r\n", 1)[1])
    assert body["ready"] is False
    reasons_text = " ".join(body["reasons"])
    assert "blank_dep: RuntimeError" in reasons_text

    errors = [e for e in logs if e.get("event") == "health-readiness-check-error"]
    assert len(errors) == 1
    assert errors[0]["error"] == "RuntimeError"


async def test_readiness_reasons_keep_explicit_check_text_next_to_scrubbed_exceptions() -> None:
    """Scrubbing the raising branch must not bleed into the explicit-reason
    branch: a check that RETURNS its reason keeps it verbatim on the same
    probe a raising check's exception text was scrubbed on."""
    secret = "readiness-mixed-secret-8811"

    async def _leaking_check() -> str | None:
        raise RuntimeError(f"connect failed postgresql://svc:{secret}@db.internal/taskq")

    async def _declining_check() -> str | None:
        return "search index unreachable"

    register_readiness_check("leaking_dep", _leaking_check)
    register_readiness_check("search_index", _declining_check)
    try:
        async with _running() as (server, _settings):
            resp = await _tcp_get(_port(server), "/ready")
    finally:
        unregister_readiness_check("leaking_dep")
        unregister_readiness_check("search_index")

    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    body = json.loads(resp.split(b"\r\n\r\n", 1)[1])
    assert body["ready"] is False
    reasons_text = " ".join(body["reasons"])
    assert secret not in reasons_text
    assert "search_index: search index unreachable" in reasons_text
    assert any(
        "leaking_dep:" in r and "postgresql://svc:***@db.internal/taskq" in r
        for r in body["reasons"]
    )


async def test_hanging_readiness_check_fails_closed() -> None:
    """A wedged check must time out into 503 rather than hang the probe."""

    async def _hang() -> str | None:
        await asyncio.sleep(3600)
        return None

    register_readiness_check("hang", _hang)
    try:
        settings = _make_settings(_next_sock_path(), health_port=0)
        settings.health_readiness_check_timeout = 0.05
        server = HealthServer()
        await server.start(_make_deps(settings))
        try:
            resp = await _tcp_get(_port(server), "/ready")
        finally:
            await server.stop()
    finally:
        unregister_readiness_check("hang")
    assert resp.startswith(b"HTTP/1.0 503 Service Unavailable\r\n"), resp
    assert b"hang" in resp


# ── 7. Standalone worker TCP listener remains unauthenticated with TASKQ_HEALTH_TOKEN ─


async def test_standalone_worker_tcp_health_ignores_health_token() -> None:
    """Standalone ``HealthServer`` serves ``/live`` and ``/ready`` unauthenticated even when
    ``TASKQ_HEALTH_TOKEN`` and ``TASKQ_HEALTH_REQUIRE_TOKEN=true`` are configured on
    real ``WorkerSettings`` outside dev."""
    sock_path = _next_sock_path()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
            "TASKQ_ENVIRONMENT": "production",
            "TASKQ_HEALTH_HOST": "127.0.0.1",
            "TASKQ_HEALTH_PORT": "0",
            "TASKQ_HEALTH_SOCKET_PATH": sock_path,
            "TASKQ_HEALTH_TOKEN": "top-secret-supervisor-token",
            "TASKQ_HEALTH_REQUIRE_TOKEN": "true",
        }
    )
    server = HealthServer()
    await server.start(_make_deps(settings))  # type: ignore[arg-type]
    try:
        port = _port(server)
        live_resp = await _tcp_get(port, "/live")
        ready_resp = await _tcp_get(port, "/ready")
    finally:
        await server.stop()

    assert live_resp.startswith(b"HTTP/1.0 200 OK\r\n"), live_resp
    assert ready_resp.startswith(b"HTTP/1.0 200 OK\r\n"), ready_resp
    _, _, ready_body = ready_resp.partition(b"\r\n\r\n")
    assert json.loads(ready_body)["ready"] is True


# ── 8. Shared HTTP request-head parser & Unix-socket probe transport ────


@contextlib.asynccontextmanager
async def _raw_unix_responder(
    response: bytes | None,
    *,
    delay_event: asyncio.Event | None = None,
    hold_open: bool = False,
) -> AsyncGenerator[str]:
    sock_path = _next_sock_path()
    stop_event = asyncio.Event()

    async def _handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            with contextlib.suppress(TimeoutError, OSError):
                await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=2.0)
            if delay_event is not None:
                wait_delay = asyncio.create_task(delay_event.wait())
                wait_stop = asyncio.create_task(stop_event.wait())
                try:
                    await asyncio.wait(
                        (wait_delay, wait_stop),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for t in (wait_delay, wait_stop):
                        if not t.done():
                            t.cancel()
                            with contextlib.suppress(asyncio.CancelledError):
                                await t
            if stop_event.is_set():
                return
            if response is not None:
                writer.write(response)
                await writer.drain()
            if hold_open:
                await stop_event.wait()
        except (asyncio.CancelledError, OSError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    server = await asyncio.start_unix_server(_handler, path=sock_path)
    try:
        yield sock_path
    finally:
        stop_event.set()
        server.close()
        await server.wait_closed()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(sock_path)


async def test_read_http_request_parses_headers_and_enforces_strict_crlf_framing() -> None:
    """Shared ``read_http_request`` collects duplicate Authorization headers (redacted from repr),
    flags malformed headers, strips query strings, and rejects bare-LF framing."""
    reader = asyncio.StreamReader()
    reader.feed_data(
        b"GET /ready?probe=1 HTTP/1.1\r\n"
        b"Host: localhost\r\n"
        b"authorization: Bearer one\r\n"
        b"Authorization: Bearer two\r\n"
        b"BadHeaderWithoutColon\r\n"
        b"\r\n"
    )
    reader.feed_eof()
    parsed = await read_http_request(reader, total_timeout=2.0, max_bytes=4096)
    assert parsed is not None
    assert parsed.method == "GET"
    assert parsed.path == "/ready"
    assert parsed.authorization_headers == (" Bearer one", " Bearer two")
    assert parsed.has_malformed_header is True
    assert "Bearer one" not in repr(parsed)
    assert "Bearer two" not in repr(parsed)

    for raw_bare_lf in (
        b"GET /live HTTP/1.1\r\nHost: localhost\r\n\n",
        b"GET /live HTTP/1.1\r\nHost: localhost\n\r\n",
        b"GET /live HTTP/1.1\nHost: localhost\r\n\r\n",
    ):
        lf_reader = asyncio.StreamReader()
        lf_reader.feed_data(raw_bare_lf)
        lf_reader.feed_eof()
        assert await read_http_request(lf_reader, total_timeout=2.0, max_bytes=4096) is None


async def test_unix_probe_reads_real_health_server_ready_and_unready() -> None:
    """probe_unix_health_socket classifies real HealthServer 200 and 503 responses and preserves reasons."""
    ready_sock = _next_sock_path()
    unready_sock = _next_sock_path()
    ready_server = HealthServer()
    unready_server = HealthServer()
    await ready_server.start(_make_deps(_make_settings(ready_sock)))  # type: ignore[arg-type]
    await unready_server.start(
        _make_deps(_make_settings(unready_sock), pg_error=OSError("db down"))  # type: ignore[arg-type]
    )
    try:
        res_ok = await probe_unix_health_socket(ready_sock)
        res_fail = await probe_unix_health_socket(unready_sock)
    finally:
        await ready_server.stop()
        await unready_server.stop()

    assert res_ok == UnixHealthProbeResult(outcome="ready", status_code=200)
    assert res_fail.outcome == "not_ready"
    assert res_fail.status_code == 503
    assert "pg_connection_error" in res_fail.reasons


async def test_unix_probe_caps_extracted_reasons_count_and_length() -> None:
    """Extracted child failure reasons are bounded in both count and per-reason length."""
    body = json.dumps(
        {"ready": False, "reasons": [f"r{i}-" + "x" * 300 for i in range(20)]}
    ).encode()
    resp = (
        b"HTTP/1.0 503 Service Unavailable\r\n"
        b"Content-Type: application/json\r\n"
        + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
        + body
    )
    async with _raw_unix_responder(resp) as sock:
        result = await probe_unix_health_socket(sock, request_timeout=2.0)
    assert result.outcome == "not_ready"
    assert result.status_code == 503
    assert len(result.reasons) == 8
    assert all(len(reason) <= 200 for reason in result.reasons)


async def test_unix_probe_missing_socket_returns_unreachable_without_creating_file() -> None:
    missing = _next_sock_path()
    result = await probe_unix_health_socket(missing)
    assert result == UnixHealthProbeResult(outcome="socket_unreachable", status_code=None)
    assert not pathlib.Path(missing).exists()  # noqa: ASYNC240


async def test_unix_probe_timeout_and_never_unlinks_socket() -> None:
    never = asyncio.Event()
    async with _raw_unix_responder(
        b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\n{}", delay_event=never
    ) as sock:
        result = await probe_unix_health_socket(sock, request_timeout=0.05)
        assert result == UnixHealthProbeResult(outcome="probe_timeout", status_code=None)
        assert pathlib.Path(sock).exists()  # noqa: ASYNC240


async def test_unix_probe_cancellation_propagates_and_preserves_socket() -> None:
    gate = asyncio.Event()
    async with _raw_unix_responder(
        b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\n{}", delay_event=gate
    ) as sock:
        task = asyncio.create_task(probe_unix_health_socket(sock, request_timeout=5.0))
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert pathlib.Path(sock).exists()  # noqa: ASYNC240


@pytest.mark.parametrize(
    "raw_response",
    [
        pytest.param(b"HTTP/1.0 200", id="truncated-status-line"),
        pytest.param(
            b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n", id="missing-header-end"
        ),
        pytest.param(
            b'HTTP/1.0 200 OK\r\nContent-Type: application/json\r\nContent-Length: 50\r\n\r\n{"ready":',
            id="truncated-body-shorter-than-content-length",
        ),
        pytest.param(
            b'HTTP/1.0 200 OK\r\nMalformedHeader\r\n\r\n{"ready":true}',
            id="header-without-colon",
        ),
        pytest.param(
            b"HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            id="chunked-transfer-encoding",
        ),
        pytest.param(
            b'HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{"ready":tru',
            id="truncated-json-without-content-length",
        ),
        pytest.param(b"NOT_HTTP_AT_ALL\r\n\r\n", id="non-http-garbage"),
    ],
)
async def test_unix_probe_rejects_malformed_or_truncated_200_as_invalid_response(
    raw_response: bytes,
) -> None:
    """Truncated or malformed 200 responses must never be classified as ready."""
    async with _raw_unix_responder(raw_response) as sock:
        result = await probe_unix_health_socket(sock, request_timeout=2.0)
    assert result.outcome == "invalid_response"


async def test_unix_probe_rejects_oversized_response() -> None:
    big_body = b"x" * 2048
    resp = f"HTTP/1.0 200 OK\r\nContent-Length: {len(big_body)}\r\n\r\n".encode("ascii") + big_body
    async with _raw_unix_responder(resp) as sock:
        result = await probe_unix_health_socket(sock, max_response_bytes=512)
    assert result.outcome == "invalid_response"
