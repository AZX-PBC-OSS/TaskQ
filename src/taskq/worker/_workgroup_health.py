"""Workgroup supervisor aggregate TCP health listener.

Serves ``GET`` and ``HEAD`` on ``/live`` and ``/ready`` over TCP for
orchestrators (Azure Container Apps, Kubernetes) that cannot reach the
children's per-generation Unix health sockets directly.

Key invariants:
- No FastAPI dependency: uses the same minimal stdlib asyncio HTTP/1.0
  transport primitives as :class:`taskq.worker.health.HealthServer`.
- Fail-closed bearer-token authentication outside dev environments (matching
  ``taskq ui serve``), rejecting duplicate or malformed ``Authorization``
  headers with a generic ``401 Unauthorized`` + ``WWW-Authenticate: Bearer``
  and never logging tokens or raw headers.
- Pending-only, shielded single-flight coalescing of aggregate ``/ready``
  probes (never a TTL cache): concurrent requests share an in-flight probe,
  a cancelled/disconnected client cannot cancel the shared probe for sibling
  waiters, and a completed/failed/cancelled probe is never reused.
- Five-point post-probe generation and liveness revalidation without holding
  ``child.restart_lock`` across awaits, so a delayed response from an exited
  or replaced generation never marks its replacement ready.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal, Protocol, assert_never
from uuid import UUID

import structlog

from taskq import _json
from taskq._reaper import reap_cancelled_child
from taskq._shield import shield_until_complete
from taskq._token_auth import verify_bearer_authorization
from taskq.obs import get_logger
from taskq.worker.health import (
    HealthTcpBindError,
    UnixHealthProbeResult,
    _check_live,  # pyright: ignore[reportPrivateUsage]  # Why: shared event-loop responsiveness probe across Unix socket, worker TCP, UI serve, and supervisor TCP.
    _write_response,  # pyright: ignore[reportPrivateUsage]  # Why: shared minimal HTTP/1.0 response writer owned by the health transport module.
    probe_unix_health_socket,
    read_http_request,
)

if TYPE_CHECKING:
    from taskq.settings import WorkerSettings

__all__ = [
    "ManagedWorkerSpec",
    "ManagedWorkerState",
    "ResolvedSupervisorHealthConfig",
    "WorkerReadyReason",
    "WorkgroupHealthServer",
    "resolve_supervisor_health_config",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_DEFAULT_AGGREGATE_PROBE_DEADLINE_SECS: Final[float] = 2.0
"""Overall deadline for one aggregate readiness sweep across all children."""

_DEFAULT_PER_CHILD_PROBE_TIMEOUT_SECS: Final[float] = 1.5
"""Per-child Unix-socket probe cap inside an aggregate readiness sweep."""

_DEFAULT_MAX_CONCURRENT_PROBES: Final[int] = 16
"""Upper bound on concurrent child Unix-socket probes per sweep."""

type WorkerReadyReason = Literal[
    "starting",
    "socket_unreachable",
    "probe_timeout",
    "not_ready",
    "invalid_response",
    "restarting",
    "permanently_failed",
    "shutting_down",
]


class ManagedWorkerSpec(Protocol):
    """Minimal worker spec surface needed by the supervisor health listener."""

    @property
    def name(self) -> str: ...


class ManagedWorkerState(Protocol):
    """Minimal per-child runtime state surface observed by the health listener."""

    @property
    def spec(self) -> ManagedWorkerSpec: ...

    @property
    def process(self) -> asyncio.subprocess.Process | None: ...

    @property
    def instance_id(self) -> UUID: ...

    @property
    def spawned_at(self) -> float: ...

    @property
    def restart_count(self) -> int: ...

    @property
    def respawn_task(self) -> asyncio.Task[None] | None: ...

    @property
    def gave_up(self) -> bool: ...


class UnixProbeFn(Protocol):
    """Callable signature for probing a single child's Unix health socket."""

    def __call__(
        self,
        socket_path: str,
        *,
        path: str = "/ready",
        request_timeout: float = 2.0,
    ) -> Awaitable[UnixHealthProbeResult]: ...


@dataclass(frozen=True, slots=True)
class ResolvedSupervisorHealthConfig:
    """Validated, resolved configuration for the supervisor TCP health listener."""

    enabled: bool
    host: str
    port: int | None
    token: str | None = field(default=None, repr=False)
    require_token: bool = True
    environment: str | None = None
    is_dev_environment: bool = False
    request_timeout: float = 2.0
    max_header_bytes: int = 16 * 1024


def resolve_supervisor_health_config(
    *,
    supervisor_health_port: int | None,
    supervisor_health_host: str | None,
    worker_metrics_ports: Mapping[str, int | None],
    settings: WorkerSettings,
) -> ResolvedSupervisorHealthConfig:
    """Resolve and validate supervisor TCP health config, port collisions, and token policy.

    Shared by both ``taskq workgroup validate`` and ``taskq workgroup start`` so
    validation and startup enforce identical port-collision and fail-closed
    authentication rules against the exact same resolved ``WorkerSettings``
    snapshot.

    When ``settings.health_enabled`` is ``False``, both token-policy enforcement
    and TCP listener binding are skipped.
    """
    seen_metrics_ports: dict[int, str] = {}
    for worker_name, metrics_port in worker_metrics_ports.items():
        if metrics_port is None:
            continue
        existing = seen_metrics_ports.get(metrics_port)
        if existing is not None:
            raise ValueError(
                f"duplicate worker metrics_port {metrics_port}: configured on both "
                f"worker[{existing!r}] and worker[{worker_name!r}]"
            )
        seen_metrics_ports[metrics_port] = worker_name

    resolved_host = (
        supervisor_health_host if supervisor_health_host is not None else settings.health_host
    )

    if not settings.health_enabled:
        return ResolvedSupervisorHealthConfig(
            enabled=False,
            host=resolved_host,
            port=None,
            token=None,
            require_token=settings.health_require_token,
            environment=settings.environment,
            is_dev_environment=settings.is_dev_environment,
            request_timeout=settings.health_request_timeout,
            max_header_bytes=settings.health_max_header_bytes,
        )

    resolved_port = (
        supervisor_health_port if supervisor_health_port is not None else settings.health_port
    )

    if resolved_port is None:
        return ResolvedSupervisorHealthConfig(
            enabled=True,
            host=resolved_host,
            port=None,
            token=None,
            require_token=settings.health_require_token,
            environment=settings.environment,
            is_dev_environment=settings.is_dev_environment,
            request_timeout=settings.health_request_timeout,
            max_header_bytes=settings.health_max_header_bytes,
        )

    if not resolved_host.strip():
        raise ValueError("supervisor health_host must be a non-empty string")

    if resolved_port != 0:
        colliding_worker = seen_metrics_ports.get(resolved_port)
        if colliding_worker is not None:
            raise ValueError(
                f"worker[{colliding_worker!r}].metrics_port ({resolved_port}) collides "
                f"with resolved supervisor health_port ({resolved_port})"
            )

    raw_token = (
        settings.health_token.get_secret_value() if settings.health_token is not None else ""
    )
    token: str | None
    if raw_token:
        if not raw_token.isascii():
            raise ValueError("TASKQ_HEALTH_TOKEN must be a non-empty ASCII string")
        token = raw_token
    else:
        token = None
        if not settings.is_dev_environment and settings.health_require_token:
            raise RuntimeError(
                "workgroup TCP health listener requires TASKQ_HEALTH_TOKEN in non-dev "
                "environments (set TASKQ_HEALTH_REQUIRE_TOKEN=false to disable)"
            )

    return ResolvedSupervisorHealthConfig(
        enabled=True,
        host=resolved_host,
        port=resolved_port,
        token=token,
        require_token=settings.health_require_token,
        environment=settings.environment,
        is_dev_environment=settings.is_dev_environment,
        request_timeout=settings.health_request_timeout,
        max_header_bytes=settings.health_max_header_bytes,
    )


@dataclass(frozen=True, slots=True)
class _WorkerReadyEntry:
    """Readiness verdict for one managed child worker."""

    ready: bool
    reason: WorkerReadyReason | None = None

    def as_dict(self) -> dict[str, object]:
        if self.ready:
            return {"ready": True}
        return {"ready": False, "reason": self.reason or "not_ready"}


@dataclass(frozen=True, slots=True)
class _AggregateReadySnapshot:
    """Aggregate readiness result across the supervisor and all managed children."""

    ready: bool
    status: Literal["ok", "not_ready", "shutting_down", "unhealthy"]
    workers: dict[str, _WorkerReadyEntry]

    def to_json_bytes(self) -> bytes:
        return _json.dumps(
            {
                "ready": self.ready,
                "status": self.status,
                "workers": {name: entry.as_dict() for name, entry in self.workers.items()},
            }
        )


def _map_probe_outcome(result: UnixHealthProbeResult) -> _WorkerReadyEntry:
    match result.outcome:
        case "ready":
            return _WorkerReadyEntry(ready=True)
        case "not_ready":
            return _WorkerReadyEntry(ready=False, reason="not_ready")
        case "socket_unreachable":
            return _WorkerReadyEntry(ready=False, reason="socket_unreachable")
        case "probe_timeout":
            return _WorkerReadyEntry(ready=False, reason="probe_timeout")
        case "invalid_response":
            return _WorkerReadyEntry(ready=False, reason="invalid_response")
        case _ as unreachable:
            assert_never(unreachable)


class WorkgroupHealthServer:
    """Supervisor TCP HTTP health server exposing aggregate ``/live`` and ``/ready``."""

    __slots__ = (
        "_children",
        "_config",
        "_inflight_ready_task",
        "_max_concurrent_probes",
        "_per_child_timeout_secs",
        "_probe_deadline_secs",
        "_probe_fn",
        "_server",
        "_shutting_down",
        "_socket_path_for",
        "_waiter_timeout_secs",
    )

    def __init__(
        self,
        config: ResolvedSupervisorHealthConfig,
        *,
        children: Mapping[str, ManagedWorkerState],
        shutting_down: asyncio.Event,
        socket_path_for: Callable[[str, UUID], str],
        probe_fn: UnixProbeFn = probe_unix_health_socket,
        probe_deadline_secs: float = _DEFAULT_AGGREGATE_PROBE_DEADLINE_SECS,
        per_child_timeout_secs: float = _DEFAULT_PER_CHILD_PROBE_TIMEOUT_SECS,
        max_concurrent_probes: int = _DEFAULT_MAX_CONCURRENT_PROBES,
        waiter_timeout_secs: float | None = None,
    ) -> None:
        self._config = config
        self._children = children
        self._shutting_down = shutting_down
        self._socket_path_for = socket_path_for
        self._probe_fn = probe_fn
        self._probe_deadline_secs = probe_deadline_secs
        self._per_child_timeout_secs = per_child_timeout_secs
        self._max_concurrent_probes = max(1, max_concurrent_probes)
        self._waiter_timeout_secs = (
            waiter_timeout_secs if waiter_timeout_secs is not None else probe_deadline_secs + 0.5
        )
        self._server: asyncio.Server | None = None
        self._inflight_ready_task: asyncio.Task[_AggregateReadySnapshot] | None = None

    @property
    def bound_port(self) -> int | None:
        """The TCP port currently listening, or ``None`` if not started/stopped."""
        if self._server is None or not self._server.sockets:
            return None
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        """Bind the supervisor TCP health listener, or raise :class:`HealthTcpBindError`."""
        port = self._config.port
        if not self._config.enabled or port is None:
            return

        host = self._config.host
        try:
            self._server = await asyncio.start_server(self._handle_tcp, host=host, port=port)
        except OSError as exc:
            logger.error("workgroup-health-http-bind-failed", host=host, port=port, error=str(exc))
            raise HealthTcpBindError(host, port, exc) from exc

        logger.info(
            "workgroup-health-http-server-started",
            host=host,
            bound_port=self.bound_port,
        )

    async def stop(self) -> None:
        """Cancel any active readiness probe task and close the TCP listener.

        Idempotent and held against caller cancellation so final LIFO teardown
        always releases the listening socket and reaps any in-flight probe task.
        """
        await shield_until_complete(self._release())

    async def _release(self) -> None:
        task, self._inflight_ready_task = self._inflight_ready_task, None
        if task is not None:
            if not task.done():
                task.cancel()
            with contextlib.suppress(Exception):
                await reap_cancelled_child(task)

        server, self._server = self._server, None
        if server is not None:
            server.close()
            close_clients = getattr(server, "close_clients", None)
            if callable(close_clients):
                close_clients()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(server.wait_closed(), timeout=2.0)

    def _clear_inflight_if_same(self, finished: asyncio.Task[_AggregateReadySnapshot]) -> None:
        if self._inflight_ready_task is finished:
            self._inflight_ready_task = None
        if not finished.cancelled():
            exc = finished.exception()
            if exc is not None:
                logger.warning(
                    "workgroup-health-ready-probe-failed",
                    error_type=type(exc).__name__,
                )

    def _shutting_down_snapshot(self) -> _AggregateReadySnapshot:
        return _AggregateReadySnapshot(
            ready=False,
            status="shutting_down",
            workers={
                name: _WorkerReadyEntry(ready=False, reason="shutting_down")
                for name in self._children
            },
        )

    async def _probe_one_child(
        self,
        child: ManagedWorkerState,
        *,
        deadline: float,
        semaphore: asyncio.Semaphore,
    ) -> _WorkerReadyEntry:
        """Probe one child's current-generation Unix socket with 5-point revalidation.

        Never holds ``child.restart_lock`` across awaits; every expected failure
        becomes a typed :class:`_WorkerReadyEntry` so no child failure can escape
        into the parent :class:`asyncio.TaskGroup` and cancel healthy siblings.
        """
        if self._shutting_down.is_set():
            return _WorkerReadyEntry(ready=False, reason="shutting_down")
        if child.gave_up:
            return _WorkerReadyEntry(ready=False, reason="permanently_failed")

        proc = child.process
        if proc is None:
            if child.spawned_at > 0.0 or child.restart_count > 0 or child.respawn_task is not None:
                return _WorkerReadyEntry(ready=False, reason="restarting")
            return _WorkerReadyEntry(ready=False, reason="starting")

        if proc.returncode is not None:
            return _WorkerReadyEntry(ready=False, reason="restarting")

        snap_instance_id = child.instance_id
        snap_process = proc
        snap_socket_path = self._socket_path_for(child.spec.name, snap_instance_id)

        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return _WorkerReadyEntry(ready=False, reason="probe_timeout")

        try:
            async with asyncio.timeout(remaining):
                async with semaphore:
                    remaining_after_sem = deadline - time.monotonic()
                    if remaining_after_sem <= 0.0:
                        return _WorkerReadyEntry(ready=False, reason="probe_timeout")
                    probe_timeout = min(self._per_child_timeout_secs, remaining_after_sem)
                    async with asyncio.timeout(probe_timeout):
                        probe_result = await self._probe_fn(
                            snap_socket_path,
                            path="/ready",
                            request_timeout=probe_timeout,
                        )
        except TimeoutError:
            return _WorkerReadyEntry(ready=False, reason="probe_timeout")
        except asyncio.CancelledError:
            raise
        except Exception:
            return _WorkerReadyEntry(ready=False, reason="invalid_response")

        # Five-point post-probe generation and liveness revalidation: a delayed
        # 200 from an exited or replaced child must never report the replacement
        # as ready.
        if self._shutting_down.is_set():
            return _WorkerReadyEntry(ready=False, reason="shutting_down")
        if child.gave_up:
            return _WorkerReadyEntry(ready=False, reason="permanently_failed")
        if child.instance_id != snap_instance_id:
            return _WorkerReadyEntry(ready=False, reason="restarting")
        if child.process is not snap_process:
            return _WorkerReadyEntry(ready=False, reason="restarting")
        if snap_process.returncode is not None:
            return _WorkerReadyEntry(ready=False, reason="restarting")

        return _map_probe_outcome(probe_result)

    async def _probe_all_workers(self) -> _AggregateReadySnapshot:
        """Run one bounded aggregate readiness sweep across all configured workers."""
        if self._shutting_down.is_set():
            return self._shutting_down_snapshot()

        deadline = time.monotonic() + self._probe_deadline_secs
        loop_ok, _msg = await _check_live()
        if self._shutting_down.is_set():
            return self._shutting_down_snapshot()

        semaphore = asyncio.Semaphore(self._max_concurrent_probes)
        results: dict[str, _WorkerReadyEntry] = {}

        async def _record(name: str, child: ManagedWorkerState) -> None:
            results[name] = await self._probe_one_child(
                child,
                deadline=deadline,
                semaphore=semaphore,
            )

        async with asyncio.TaskGroup() as tg:
            for name, child in self._children.items():
                tg.create_task(_record(name, child))

        if self._shutting_down.is_set():
            return self._shutting_down_snapshot()

        # Preserve configured worker key order in the serialized response.
        ordered_results = {
            name: results.get(name, _WorkerReadyEntry(ready=False, reason="invalid_response"))
            for name in self._children
        }
        all_workers_ready = bool(ordered_results) and all(
            entry.ready for entry in ordered_results.values()
        )
        if loop_ok and all_workers_ready:
            return _AggregateReadySnapshot(
                ready=True,
                status="ok",
                workers=ordered_results,
            )
        return _AggregateReadySnapshot(
            ready=False,
            status="unhealthy" if not loop_ok else "not_ready",
            workers=ordered_results,
        )

    async def _evaluate_ready(self) -> _AggregateReadySnapshot:
        """Join an in-flight aggregate readiness probe or start a fresh one.

        Pending-only single-flight coalescing: shares a probe only while it is
        still running, shields waiters so one client cancellation cannot cancel
        the shared probe for siblings, and never reuses a completed task.
        """
        if self._shutting_down.is_set():
            return self._shutting_down_snapshot()

        task = self._inflight_ready_task
        if task is None or task.done():
            task = asyncio.create_task(
                self._probe_all_workers(),
                name="workgroup.health.ready_probe",
            )
            self._inflight_ready_task = task
            task.add_done_callback(self._clear_inflight_if_same)

        try:
            snapshot = await asyncio.wait_for(
                asyncio.shield(task),
                timeout=self._waiter_timeout_secs,
            )
        except TimeoutError:
            return _AggregateReadySnapshot(
                ready=False,
                status="not_ready",
                workers={
                    name: _WorkerReadyEntry(ready=False, reason="probe_timeout")
                    for name in self._children
                },
            )

        if self._shutting_down.is_set():
            return self._shutting_down_snapshot()
        return snapshot

    async def _handle_tcp(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        t0 = time.perf_counter()
        endpoint = ""
        status_code = 0
        body_wanted = True
        try:
            parsed = await read_http_request(
                reader,
                total_timeout=self._config.request_timeout,
                max_bytes=self._config.max_header_bytes,
            )
            if parsed is None:
                return

            method = parsed.method
            endpoint = parsed.path
            body_wanted = method != "HEAD"

            expected_token = self._config.token
            authorized = True
            if expected_token is not None:
                authorized = not parsed.has_malformed_header and verify_bearer_authorization(
                    parsed.authorization_headers, expected_token
                )

            if not authorized:
                body = _json.dumps({"error": "unauthorized"})
                await _write_response(
                    writer,
                    401,
                    b"Unauthorized",
                    body=body,
                    include_body=body_wanted,
                    extra_headers=((b"WWW-Authenticate", b"Bearer"),),
                )
                status_code = 401
            elif method not in ("GET", "HEAD"):
                await _write_response(writer, 404, b"Not Found", include_body=body_wanted)
                status_code = 404
            elif endpoint == "/live":
                status_code = await self._handle_live(writer, include_body=body_wanted)
            elif endpoint == "/ready":
                status_code = await self._handle_ready(writer, include_body=body_wanted)
            else:
                await _write_response(writer, 404, b"Not Found", include_body=body_wanted)
                status_code = 404
        except (TimeoutError, ValueError, ConnectionError):
            pass
        except (
            Exception
        ):  # Why: catch-all guard writes best-effort HTTP 500; writer may already be closed.
            with contextlib.suppress(Exception):
                body = _json.dumps({"error": "internal"})
                await _write_response(
                    writer,
                    500,
                    b"Internal Server Error",
                    body=body,
                    include_body=body_wanted,
                )
                status_code = 500
        finally:
            with contextlib.suppress(OSError):
                await writer.drain()
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        logger.debug(
            "workgroup-health-request",
            endpoint=endpoint,
            status_code=status_code,
            response_time_ms=elapsed_ms,
        )

    async def _handle_live(
        self,
        writer: asyncio.StreamWriter,
        *,
        include_body: bool = True,
    ) -> int:
        loop_ok, _msg = await _check_live()
        all_gave_up = bool(self._children) and all(
            child.gave_up for child in self._children.values()
        )
        if loop_ok and not all_gave_up:
            body = _json.dumps({"status": "ok"})
            await _write_response(writer, 200, b"OK", body=body, include_body=include_body)
            return 200
        body = _json.dumps({"status": "unhealthy"})
        await _write_response(
            writer,
            503,
            b"Service Unavailable",
            body=body,
            include_body=include_body,
        )
        return 503

    async def _handle_ready(
        self,
        writer: asyncio.StreamWriter,
        *,
        include_body: bool = True,
    ) -> int:
        snapshot = await self._evaluate_ready()
        body = snapshot.to_json_bytes()
        status_code = 200 if snapshot.ready else 503
        reason = b"OK" if status_code == 200 else b"Service Unavailable"
        await _write_response(
            writer,
            status_code,
            reason,
            body=body,
            include_body=include_body,
        )
        return status_code
