"""Checked-in health stub helpers and subprocess child runner for workgroup health tests.

Shared by ``tests/test_health_http.py``, ``tests/test_workgroup_health.py``, and
``tests/test_workgroup_port_isolation.py`` so stub ``WorkerDeps``, fake child
processes, raw HTTP test helpers, and the real subprocess workgroup child entry
point have one linted, type-checked owner.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
from collections.abc import Mapping
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast

from dotenvmodel.types import SecretStr
from pydantic import BaseModel

from taskq.actor import ActorRef, actor
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.health import HealthServer
from taskq.worker.shutdown import ShutdownPhase


async def raw_tcp_exchange(
    host: str,
    port: int,
    raw_request: bytes,
    *,
    read_timeout: float = 5.0,
) -> bytes:
    """Send raw HTTP bytes to ``host:port`` and read the complete response until EOF."""
    reader, writer = await asyncio.open_connection(host, port)
    try:
        writer.write(raw_request)
        await writer.drain()
        return await asyncio.wait_for(reader.read(-1), timeout=read_timeout)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


def parse_http_response(raw: bytes) -> tuple[int, dict[str, str], bytes]:
    """Parse a raw HTTP/1.x response into ``(status_code, lowercased_headers, body)``."""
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


async def http_request(
    host: str,
    port: int,
    path: str,
    *,
    method: str = "GET",
    headers: tuple[tuple[str, str], ...] = (),
) -> tuple[int, dict[str, str], bytes]:
    """Send a minimal HTTP/1.1 request over raw TCP and return parsed response parts."""
    header_lines = [f"{method} {path} HTTP/1.1", "Host: localhost"]
    for name, val in headers:
        header_lines.append(f"{name}: {val}")
    raw = ("\r\n".join(header_lines) + "\r\n\r\n").encode("latin-1")
    resp = await raw_tcp_exchange(host, port, raw)
    return parse_http_response(resp)


class FakeStreamReader:
    """Minimal EOF-immediately stream reader for stubbed workgroup child pipes."""

    async def readuntil(self, separator: bytes = b"\n") -> bytes:
        _ = separator
        raise asyncio.IncompleteReadError(b"", None)


class FakeChildProcess:
    """Stub ``asyncio.subprocess.Process`` with controllable exit status and signal tracking."""

    def __init__(self, returncode: int | None = None, pid: int = 20001) -> None:
        self._returncode = returncode
        self.pid = pid
        self.stdout = FakeStreamReader()
        self.stderr = FakeStreamReader()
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


def as_process(proc: FakeChildProcess) -> asyncio.subprocess.Process:
    """Narrow a :class:`FakeChildProcess` to ``asyncio.subprocess.Process`` for test wiring."""
    return cast("asyncio.subprocess.Process", proc)


class _SmokePayload(BaseModel):
    v: int


@actor(name="workgroup_health_smoke", queue="default")
async def _workgroup_health_smoke(_payload: _SmokePayload) -> None: ...


SMOKE_REGISTRY: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {"workgroup_health_smoke": _workgroup_health_smoke}
)
SMOKE_REGISTRY_REF: str = "tests._workgroup_health_child:SMOKE_REGISTRY"


class StubConn:
    """Minimal asyncpg-like connection stub answering ``SELECT 1``."""

    async def execute(self, _query: str, *_args: object) -> str:
        return "SELECT 1"


class StubAcquireCtx:
    """Async context manager yielding :class:`StubConn` or raising a configured error."""

    def __init__(self, conn: StubConn | None = None, error: BaseException | None = None) -> None:
        self._conn = conn
        self._error = error

    async def __aenter__(self) -> StubConn:
        if self._error is not None:
            raise self._error
        assert self._conn is not None
        return self._conn

    async def __aexit__(self, *_args: object) -> None:
        pass


class StubPool:
    """Minimal asyncpg-like pool stub for health listener tests."""

    def __init__(self, error: BaseException | None = None) -> None:
        self._error = error

    def acquire(self, timeout: float = 30.0) -> StubAcquireCtx:
        _ = timeout
        return StubAcquireCtx(conn=StubConn() if self._error is None else None, error=self._error)


def make_stub_worker_settings(
    sock_path: str,
    *,
    health_port: int | None = None,
    health_tasks_enabled: bool = False,
    health_token: str | None = None,
    health_require_token: bool = True,
    health_readiness_check_timeout: float = 5.0,
) -> SimpleNamespace:
    """Build a minimal settings namespace matching every field ``HealthServer`` reads."""
    return SimpleNamespace(
        health_pg_ping_timeout=0.2,
        max_heartbeat_failures=3,
        redis_url=None,
        health_socket_path=sock_path,
        health_tasks_enabled=health_tasks_enabled,
        health_host="127.0.0.1",
        health_port=health_port,
        health_token=SecretStr(health_token) if health_token is not None else None,
        health_require_token=health_require_token,
        health_request_timeout=2.0,
        health_max_header_bytes=16 * 1024,
        health_readiness_check_timeout=health_readiness_check_timeout,
        # Maintenance-health fields read by build_ready_body when process-global
        # OTel sweep caches are populated by earlier tests in the same xdist worker.
        sweep_interval=30.0,
        event_writer_batch_size=100,
    )


def make_stub_worker_deps(
    settings: Any,
    *,
    pool: StubPool | None = None,
    pg_error: BaseException | None = None,
) -> SimpleNamespace:
    """Build a minimal ``WorkerDeps``-shaped stub backed by :class:`StubPool`."""
    resolved_pool = pool if pool is not None else StubPool(error=pg_error)
    return SimpleNamespace(
        shutdown_phase=ShutdownPhase.NONE,
        dispatcher_pool=resolved_pool,
        slot_pool=None,
        settings=settings,
        is_leader=SimpleNamespace(is_set=lambda: False),
        active_jobs=SimpleNamespace(count=lambda: 0),
        heartbeat_failures=0,
        redis_client=None,
        liveness=LoopLiveness(),
        shutdown_started_at=None,
    )


def _run_health_only_worker(settings: Any, **_kwargs: Any) -> int:
    """Stand-in for ``_worker_main`` that verifies port isolation and serves Unix health."""
    if settings.health_port is not None:
        raise AssertionError(f"workgroup child unexpectedly got health_port={settings.health_port}")
    if "TASKQ_HEALTH_PORT" in os.environ:
        raise AssertionError("workgroup child inherited TASKQ_HEALTH_PORT")
    if "TASKQ_METRICS_PORT" in os.environ:
        raise AssertionError("workgroup child inherited TASKQ_METRICS_PORT")
    if "OTEL_EXPORTER_PROMETHEUS_PORT" in os.environ:
        raise AssertionError("workgroup child inherited OTEL_EXPORTER_PROMETHEUS_PORT")

    async def _serve() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, stop.set)
        deps = make_stub_worker_deps(settings)
        hs = HealthServer()
        await hs.start(deps)  # type: ignore[arg-type]  # Why: SimpleNamespace stub satisfies the HealthServer deps fields without PG/Redis bootstrap.
        if hs.bound_port is not None:
            raise AssertionError(
                f"workgroup child bound TCP health port {hs.bound_port} despite --no-health-tcp"
            )
        try:
            await stop.wait()
        finally:
            await hs.stop()

    asyncio.run(_serve())
    return 0


def main(argv: list[str] | None = None) -> None:
    """Invoke the real ``taskq worker`` CLI with ``_worker_main`` serving health only."""
    import taskq.cli as cli_mod

    cli_mod._worker_main = _run_health_only_worker  # type: ignore[assignment]  # pyright: ignore[reportPrivateUsage]  # Why: subprocess harness swaps only worker_main while exercising the real CLI flags, dotenvmodel load, and configure_exporters.
    cli_mod.app(prog_name="taskq", args=sys.argv[1:] if argv is None else argv)


if __name__ == "__main__":
    main()
