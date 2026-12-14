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
import math
import os
import socket
import sys
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal, Protocol, assert_never
from uuid import UUID

import structlog

from taskq import _json
from taskq._reaper import reap_cancelled_child
from taskq._shield import shield_until_complete
from taskq._token_auth import validate_bearer_token_value, verify_bearer_authorization
from taskq.obs import get_logger
from taskq.obs._redact_exc import mask_credentials
from taskq.worker.health import (
    CHECK_LIVE_TIMEOUT_SECS,
    HealthTcpBindError,
    ParsedHttpRequest,
    UnixHealthProbeResult,
    check_live,
    probe_unix_health_socket,
    serve_http_health_connection,
    write_http_response,
)

if TYPE_CHECKING:
    from taskq.settings import WorkerSettings

__all__ = [
    "ManagedWorkerSpec",
    "ManagedWorkerState",
    "ResolvedSupervisorHealthConfig",
    "UnixProbeFn",
    "WorkerReadyReason",
    "WorkgroupHealthServer",
    "WorkgroupStartupError",
    "resolve_supervisor_health_config",
    "validate_optional_port",
    "validate_worker_metrics_ports",
]


class WorkgroupStartupError(RuntimeError):
    """Documented startup refusal during workgroup configuration or health policy checks."""


logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_PG_PING_BUDGET_MULTIPLIER: Final[float] = 3.0
"""Worst-case PG ping budget inside a child's ``compute_health``: dispatcher acquire + query (2x) plus slot-pool ping (1x)."""

_PER_CHILD_PROBE_TRANSPORT_MARGIN_SECS: Final[float] = 0.5
"""Transport margin added on top of child readiness work per child probe."""

_AGGREGATE_PROBE_OVERHEAD_SECS: Final[float] = 1.0
"""Sweep scheduling overhead added on top of the wave-sized aggregate probe budget."""

_WAITER_TIMEOUT_MARGIN_SECS: Final[float] = 0.5
"""Safety margin above the aggregate sweep deadline for single-flight waiters."""

_DEFAULT_MAX_CONCURRENT_PROBES: Final[int] = 16
"""Upper bound on concurrent child Unix-socket probes per sweep."""

_DEFAULT_AUTH_FAILURE_WARN_INTERVAL_SECS: Final[float] = 60.0
"""Minimum interval between repeated supervisor health auth-failure warnings."""

_SUPERVISOR_HEALTH_ENDPOINTS: Final[frozenset[str]] = frozenset({"/live", "/ready"})

type _EndpointLabel = Literal["/live", "/ready", "other"]

type WorkerReadyReason = Literal[
    "starting",
    "socket_unreachable",
    "probe_timeout",
    "probe_error",
    "sweep_deadline_exceeded",
    "not_ready",
    "invalid_response",
    "restarting",
    "permanently_failed",
    "shutting_down",
]


def _endpoint_label(path: str) -> _EndpointLabel:
    """Map an arbitrary request path to a fixed low-cardinality log label."""
    if path == "/live":
        return "/live"
    if path == "/ready":
        return "/ready"
    return "other"


def validate_optional_port(
    val: object,
    *,
    min_port: int,
    max_port: int = 65535,
    where: str,
) -> int | None:
    """Validate an optional TCP port as a strict non-bool int in ``[min_port, max_port]``."""
    if val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"{where} must be an integer, got {val!r}")
    if not (min_port <= val <= max_port):
        raise ValueError(f"{where} must be between {min_port} and {max_port}, got {val}")
    return val


def validate_worker_metrics_ports(
    worker_metrics_ports: Mapping[str, object],
    *,
    supervisor_health_port: int | None = None,
    supervisor_port_label: str = "supervisor.health_port",
) -> dict[int, str]:
    """Validate worker ``metrics_port`` bounds, uniqueness, and optional supervisor collision.

    Single source of truth shared by static workgroup config validation and
    env-aware runtime resolution. Returns ``{port: worker_name}`` for all
    configured per-worker scrape ports.
    """
    seen_metrics_ports: dict[int, str] = {}
    for worker_name, raw_port in worker_metrics_ports.items():
        metrics_port = validate_optional_port(
            raw_port,
            min_port=1,
            max_port=65535,
            where=f"worker[{worker_name!r}].metrics_port",
        )
        if metrics_port is None:
            continue
        existing_owner = seen_metrics_ports.get(metrics_port)
        if existing_owner is not None:
            raise ValueError(
                f"duplicate worker metrics_port {metrics_port}: configured on both "
                f"worker[{existing_owner!r}] and worker[{worker_name!r}]"
            )
        seen_metrics_ports[metrics_port] = worker_name
        if (
            supervisor_health_port is not None
            and supervisor_health_port != 0
            and metrics_port == supervisor_health_port
        ):
            raise ValueError(
                f"worker[{worker_name!r}].metrics_port ({metrics_port}) collides with "
                f"{supervisor_port_label} ({supervisor_health_port})"
            )
    return seen_metrics_ports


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
    suppressed_port: int | None = None
    token: str | None = field(default=None, repr=False)
    require_token: bool = True
    environment: str | None = None
    request_timeout: float = 2.0
    max_header_bytes: int = 16 * 1024
    readiness_check_timeout: float = 5.0
    pg_ping_timeout: float = 0.2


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
    and TCP listener binding are skipped; any configured supervisor port is
    recorded on :attr:`ResolvedSupervisorHealthConfig.suppressed_port` so
    startup and validation can surface the override clearly.
    """
    validate_optional_port(
        supervisor_health_port,
        min_port=0,
        max_port=65535,
        where="supervisor.health_port",
    )
    seen_metrics_ports = validate_worker_metrics_ports(worker_metrics_ports)

    resolved_host = (
        supervisor_health_host if supervisor_health_host is not None else settings.health_host
    )
    resolved_port = (
        supervisor_health_port if supervisor_health_port is not None else settings.health_port
    )

    if not settings.health_enabled:
        return ResolvedSupervisorHealthConfig(
            enabled=False,
            host=resolved_host,
            port=None,
            suppressed_port=resolved_port,
            token=None,
            require_token=settings.health_require_token,
            environment=settings.environment,
            request_timeout=settings.health_request_timeout,
            max_header_bytes=settings.health_max_header_bytes,
            readiness_check_timeout=settings.health_readiness_check_timeout,
            pg_ping_timeout=settings.health_pg_ping_timeout,
        )

    if resolved_port is None:
        return ResolvedSupervisorHealthConfig(
            enabled=True,
            host=resolved_host,
            port=None,
            token=None,
            require_token=settings.health_require_token,
            environment=settings.environment,
            request_timeout=settings.health_request_timeout,
            max_header_bytes=settings.health_max_header_bytes,
            readiness_check_timeout=settings.health_readiness_check_timeout,
            pg_ping_timeout=settings.health_pg_ping_timeout,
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

    # An empty secret is falsy (SecretStr defines __bool__), and an unset
    # field loads as None; both mean no token. A whitespace-only token is
    # truthy and reaches validate_bearer_token_value, which rejects it.
    raw_token = settings.health_token.get_secret_value() if settings.health_token else ""
    token: str | None
    if raw_token:
        token = validate_bearer_token_value(raw_token, field_name="TASKQ_HEALTH_TOKEN")
    else:
        token = None
        if not settings.is_dev_environment and settings.health_require_token:
            raise WorkgroupStartupError(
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
        request_timeout=settings.health_request_timeout,
        max_header_bytes=settings.health_max_header_bytes,
        readiness_check_timeout=settings.health_readiness_check_timeout,
        pg_ping_timeout=settings.health_pg_ping_timeout,
    )


@dataclass(frozen=True, slots=True)
class _WorkerReadyEntry:
    """Readiness verdict for one managed child worker."""

    ready: bool
    reason: WorkerReadyReason | None = None
    details: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, object]:
        if self.ready:
            return {"ready": True}
        entry: dict[str, object] = {"ready": False, "reason": self.reason or "not_ready"}
        if self.details:
            entry["details"] = list(self.details)
        return entry


@dataclass(frozen=True, slots=True)
class _AggregateReadySnapshot:
    """Aggregate readiness result across the supervisor and all managed children."""

    ready: bool
    status: Literal["ok", "not_ready", "shutting_down", "unhealthy"]
    workers: dict[str, _WorkerReadyEntry]
    loop_reason: str | None = None

    def to_json_bytes(self) -> bytes:
        payload: dict[str, object] = {
            "ready": self.ready,
            "status": self.status,
            "workers": {name: entry.as_dict() for name, entry in self.workers.items()},
        }
        if self.loop_reason is not None:
            payload["reason"] = self.loop_reason
        return _json.dumps(payload)


def _map_probe_outcome(result: UnixHealthProbeResult) -> _WorkerReadyEntry:
    match result.outcome:
        case "ready":
            return _WorkerReadyEntry(ready=True)
        case "not_ready":
            return _WorkerReadyEntry(ready=False, reason="not_ready", details=result.reasons)
        case "socket_unreachable":
            return _WorkerReadyEntry(ready=False, reason="socket_unreachable")
        case "probe_timeout":
            return _WorkerReadyEntry(ready=False, reason="probe_timeout")
        case "invalid_response":
            return _WorkerReadyEntry(ready=False, reason="invalid_response")
        case _ as unreachable:
            assert_never(unreachable)


type _ReadyFailureSignature = tuple[
    str,
    str | None,
    tuple[tuple[str, WorkerReadyReason | None], ...],
]


async def _bind_ephemeral_tcp_socket(host: str) -> socket.socket:
    """Resolve *host* and bind a single ephemeral (port 0) TCP listening socket.

    Prefers IPv4 when *host* resolves to multiple address families (such as
    ``localhost`` -> ``127.0.0.1`` and ``::1``) so ephemeral port discovery
    never binds two sockets on mismatched OS-assigned ports.
    """
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(
        host,
        0,
        type=socket.SOCK_STREAM,
        flags=socket.AI_PASSIVE,
    )
    if not infos:
        raise OSError(f"getaddrinfo({host!r}, 0) returned no bindable addresses")

    ordered = sorted(infos, key=lambda info: 0 if info[0] == socket.AF_INET else 1)
    last_exc: OSError | None = None
    for family, socktype, proto, _canonname, sockaddr in ordered:
        sock = socket.socket(family, socktype, proto)
        try:
            if os.name != "nt" and sys.platform != "cygwin":
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(sockaddr)
            sock.setblocking(False)
            return sock
        except OSError as exc:
            sock.close()
            last_exc = exc
        except BaseException:
            sock.close()
            raise
    assert last_exc is not None
    raise last_exc


class WorkgroupHealthServer:
    """Supervisor TCP HTTP health server exposing aggregate ``/live`` and ``/ready``."""

    __slots__ = (
        "_auth_warn_interval_secs",
        "_children",
        "_config",
        "_inflight_ready_task",
        "_last_auth_warn_at",
        "_last_live_failure_reason",
        "_last_ready_failure_signature",
        "_max_concurrent_probes",
        "_per_child_timeout_secs",
        "_probe_deadline_secs",
        "_probe_fn",
        "_server",
        "_shutting_down",
        "_socket_path_for",
        "_suppressed_auth_failures",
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
        probe_deadline_secs: float | None = None,
        per_child_timeout_secs: float | None = None,
        max_concurrent_probes: int = _DEFAULT_MAX_CONCURRENT_PROBES,
        waiter_timeout_secs: float | None = None,
        auth_warn_interval_secs: float = _DEFAULT_AUTH_FAILURE_WARN_INTERVAL_SECS,
    ) -> None:
        self._config = config
        self._children = children
        self._shutting_down = shutting_down
        self._socket_path_for = socket_path_for
        self._probe_fn = probe_fn
        self._max_concurrent_probes = max(1, max_concurrent_probes)
        waves = max(1, math.ceil(len(children) / self._max_concurrent_probes))
        derived_per_child = (
            config.readiness_check_timeout
            + (_PG_PING_BUDGET_MULTIPLIER * config.pg_ping_timeout)
            + CHECK_LIVE_TIMEOUT_SECS
            + _PER_CHILD_PROBE_TRANSPORT_MARGIN_SECS
        )
        self._per_child_timeout_secs = (
            per_child_timeout_secs if per_child_timeout_secs is not None else derived_per_child
        )
        derived_deadline = waves * self._per_child_timeout_secs + _AGGREGATE_PROBE_OVERHEAD_SECS
        self._probe_deadline_secs = (
            probe_deadline_secs if probe_deadline_secs is not None else derived_deadline
        )
        self._waiter_timeout_secs = (
            waiter_timeout_secs
            if waiter_timeout_secs is not None
            else self._probe_deadline_secs + _WAITER_TIMEOUT_MARGIN_SECS
        )
        self._auth_warn_interval_secs = max(0.0, auth_warn_interval_secs)
        self._server: asyncio.Server | None = None
        self._inflight_ready_task: asyncio.Task[_AggregateReadySnapshot] | None = None
        self._last_ready_failure_signature: _ReadyFailureSignature | None = None
        self._last_live_failure_reason: str | None = None
        self._last_auth_warn_at: float | None = None
        self._suppressed_auth_failures: int = 0

    @property
    def bound_host(self) -> str | None:
        """The TCP host address currently listening, or ``None`` if not started/stopped."""
        if self._server is None or not self._server.sockets:
            return None
        return str(self._server.sockets[0].getsockname()[0])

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
            if port == 0:
                sock = await _bind_ephemeral_tcp_socket(host)
                try:
                    self._server = await asyncio.start_server(self._handle_tcp, sock=sock)
                except BaseException:
                    sock.close()
                    raise
            else:
                self._server = await asyncio.start_server(self._handle_tcp, host=host, port=port)
        except OSError as exc:
            logger.error("workgroup-health-http-bind-failed", host=host, port=port, error=str(exc))
            raise HealthTcpBindError(host, port, exc) from exc

        logger.info(
            "workgroup-health-http-server-started",
            host=host,
            bound_host=self.bound_host,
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
                    error=mask_credentials(str(exc)),
                    error_type=type(exc).__name__,
                    exc_info=exc,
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
            return _WorkerReadyEntry(ready=False, reason="sweep_deadline_exceeded")

        probe_started = False
        truncated_by_sweep_deadline = False
        try:
            async with asyncio.timeout(remaining):
                async with semaphore:
                    remaining_after_sem = deadline - time.monotonic()
                    if remaining_after_sem <= 0.0:
                        return _WorkerReadyEntry(ready=False, reason="sweep_deadline_exceeded")
                    truncated_by_sweep_deadline = remaining_after_sem < self._per_child_timeout_secs
                    probe_timeout = min(self._per_child_timeout_secs, remaining_after_sem)
                    probe_started = True
                    async with asyncio.timeout(probe_timeout):
                        probe_result = await self._probe_fn(
                            snap_socket_path,
                            path="/ready",
                            request_timeout=probe_timeout,
                        )
        except TimeoutError:
            if not probe_started or truncated_by_sweep_deadline:
                return _WorkerReadyEntry(ready=False, reason="sweep_deadline_exceeded")
            return _WorkerReadyEntry(ready=False, reason="probe_timeout")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "workgroup-health-child-probe-error",
                worker=child.spec.name,
                error=mask_credentials(str(exc)),
                error_type=type(exc).__name__,
                exc_info=exc,
            )
            return _WorkerReadyEntry(ready=False, reason="probe_error")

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

        if probe_result.outcome == "probe_timeout" and truncated_by_sweep_deadline:
            return _WorkerReadyEntry(ready=False, reason="sweep_deadline_exceeded")

        return _map_probe_outcome(probe_result)

    async def _probe_all_workers(self) -> _AggregateReadySnapshot:
        """Run one bounded aggregate readiness sweep across all configured workers."""
        if self._shutting_down.is_set():
            return self._shutting_down_snapshot()

        deadline = time.monotonic() + self._probe_deadline_secs
        loop_ok, loop_msg = await check_live()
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
            name: results.get(name, _WorkerReadyEntry(ready=False, reason="probe_error"))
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
            loop_reason=None if loop_ok else loop_msg,
        )

    def _record_ready_transition(self, snapshot: _AggregateReadySnapshot) -> None:
        """Log bounded transition diagnostics when aggregate readiness changes state or causes."""
        if snapshot.ready:
            if self._last_ready_failure_signature is not None:
                self._last_ready_failure_signature = None
                logger.info("workgroup-health-ready-recovered")
            return
        signature: _ReadyFailureSignature = (
            snapshot.status,
            snapshot.loop_reason,
            tuple(
                (name, entry.reason) for name, entry in snapshot.workers.items() if not entry.ready
            ),
        )
        if signature == self._last_ready_failure_signature:
            return
        self._last_ready_failure_signature = signature
        logger.warning(
            "workgroup-health-ready-unhealthy",
            status=snapshot.status,
            loop_reason=snapshot.loop_reason,
            unready_workers={
                name: (
                    {
                        "reason": entry.reason,
                        "details": [mask_credentials(detail) for detail in entry.details],
                    }
                    if entry.details
                    else {"reason": entry.reason}
                )
                for name, entry in snapshot.workers.items()
                if not entry.ready
            },
        )

    def _record_live_transition(self, *, healthy: bool, reason: str | None) -> None:
        """Log bounded transition diagnostics when aggregate liveness changes state or cause."""
        if healthy:
            if self._last_live_failure_reason is not None:
                self._last_live_failure_reason = None
                logger.info("workgroup-health-live-recovered")
            return
        if reason == self._last_live_failure_reason:
            return
        self._last_live_failure_reason = reason
        logger.warning("workgroup-health-live-unhealthy", reason=reason)

    def _record_auth_failure(
        self,
        *,
        endpoint: _EndpointLabel,
        has_malformed_header: bool,
    ) -> None:
        """Emit an initial and then rate-limited auth failure warning without logging secrets."""
        now = time.monotonic()
        if (
            self._last_auth_warn_at is None
            or (now - self._last_auth_warn_at) >= self._auth_warn_interval_secs
        ):
            suppressed = self._suppressed_auth_failures
            self._last_auth_warn_at = now
            self._suppressed_auth_failures = 0
            logger.warning(
                "workgroup-health-auth-failed",
                endpoint=endpoint,
                reason="malformed_header" if has_malformed_header else "invalid_or_missing_token",
                suppressed_count=suppressed,
            )
        else:
            self._suppressed_auth_failures += 1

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
                    name: _WorkerReadyEntry(ready=False, reason="sweep_deadline_exceeded")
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
        async def _dispatch(
            parsed: ParsedHttpRequest,
            conn_writer: asyncio.StreamWriter,
            include_body: bool,
        ) -> int:
            endpoint_label = _endpoint_label(parsed.path)
            expected_token = self._config.token
            authorized = True
            if expected_token is not None:
                authorized = not parsed.has_malformed_header and verify_bearer_authorization(
                    parsed.authorization_headers, expected_token
                )

            if not authorized:
                self._record_auth_failure(
                    endpoint=endpoint_label,
                    has_malformed_header=parsed.has_malformed_header,
                )
                body = _json.dumps({"error": "unauthorized"})
                await write_http_response(
                    conn_writer,
                    401,
                    b"Unauthorized",
                    body=body,
                    include_body=include_body,
                    extra_headers=((b"WWW-Authenticate", b"Bearer"),),
                )
                return 401
            if parsed.method not in ("GET", "HEAD"):
                await write_http_response(conn_writer, 404, b"Not Found", include_body=include_body)
                return 404
            if parsed.path == "/live":
                return await self._handle_live(conn_writer, include_body=include_body)
            if parsed.path == "/ready":
                return await self._handle_ready(conn_writer, include_body=include_body)
            await write_http_response(conn_writer, 404, b"Not Found", include_body=include_body)
            return 404

        await serve_http_health_connection(
            reader,
            writer,
            request_timeout=self._config.request_timeout,
            max_header_bytes=self._config.max_header_bytes,
            known_endpoints=_SUPERVISOR_HEALTH_ENDPOINTS,
            dispatch=_dispatch,
            event_logger=logger,
            access_event="workgroup-health-request",
            error_event="workgroup-health-request-error",
            reject_event="workgroup-health-request-rejected",
        )

    async def _handle_live(
        self,
        writer: asyncio.StreamWriter,
        *,
        include_body: bool = True,
    ) -> int:
        loop_ok, loop_msg = await check_live()
        all_gave_up = bool(self._children) and all(
            child.gave_up for child in self._children.values()
        )
        if loop_ok and not all_gave_up:
            self._record_live_transition(healthy=True, reason=None)
            body = _json.dumps({"status": "ok"})
            await write_http_response(writer, 200, b"OK", body=body, include_body=include_body)
            return 200
        live_reason = loop_msg if not loop_ok else "all_workers_permanently_failed"
        self._record_live_transition(healthy=False, reason=live_reason)
        payload: dict[str, object] = {"status": "unhealthy"}
        if not loop_ok:
            payload["reason"] = loop_msg
        body = _json.dumps(payload)
        await write_http_response(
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
        self._record_ready_transition(snapshot)
        body = snapshot.to_json_bytes()
        status_code = 200 if snapshot.ready else 503
        reason = b"OK" if status_code == 200 else b"Service Unavailable"
        await write_http_response(
            writer,
            status_code,
            reason,
            body=body,
            include_body=include_body,
        )
        return status_code
