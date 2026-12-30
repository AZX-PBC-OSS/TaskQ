"""Worker health endpoints: compute_health, HealthReport.

Two transports serve the same handler:

* a Unix domain socket (``health_socket_path``), always on with ``health_enabled``, which the
  ``taskq health live/ready`` CLI and exec-style probes use; and
* an optional TCP listener (``health_port``), off until a port is set.

The TCP listener exists because Azure Container Apps supports only ``httpGet``/``tcpSocket``
probes, "``exec`` probes aren't supported"
(https://learn.microsoft.com/en-us/azure/container-apps/health-probes), so a Unix socket is
unreachable to a probe there. Kubernetes and ACA both treat 200-399 as success, so an unready
worker answers 503.

The two transports bind independently in :meth:`HealthServer.start`: a Unix-path collision
(a live peer worker owns the path, and the bind refuses to steal it) costs the Unix listener
alone: the TCP listener is still attempted, so port-routed probes keep answering
(:class:`HealthUnixBindCollisionError`), and with no port configured the boot warns and continues
with no listener. A TCP bind failure, by contrast, refuses startup
(:class:`HealthTcpBindError`): the probes the manifest routed to that port would otherwise
pass against a worker that is silently down.
"""

import asyncio
import contextlib
import errno
import math
import os
import socket
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Final, Literal, TypedDict, cast

import structlog

from taskq import _json
from taskq.obs import (
    _otel,  # pyright: ignore[reportPrivateUsage]  # Why: the sweep-health caches are module-level singletons owned by the obs layer; maintenance_health reads them directly (see its docstring for why that is the right seam).
    get_logger,
)
from taskq.obs._redact_exc import (
    ScrubbedText,
    mask_credentials,
    safe_exception_message,
    safe_type_name,
)
from taskq.settings import WorkerSettings
from taskq.worker._watchdog import dump_task_stacks
from taskq.worker.deps import POOL_INFRA_EXCEPTIONS, WorkerDeps
from taskq.worker.shutdown import ShutdownPhase

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

__all__ = [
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
]


def default_worker_health_socket_path(pid: int | None = None) -> str:
    """The per-worker-unique default health socket path.

    The ``health_socket_path`` SETTING keeps its static value
    (``/tmp/taskq_health.sock``) as the cascade's fallback, but a worker
    that was never given an explicit path (no ``--health-socket-path``,
    no ``TASKQ_HEALTH_SOCKET_PATH`` in the process environment or the
    .env cascade) binds THIS instead: the process pid in the path makes
    the socket per-worker-unique, so a second worker on the same host
    cannot collide with a live peer by default. The old shared default
    was a global collision point: the second worker logged
    ``health-server-unavailable`` and kept running, and ``taskq health``
    then silently answered with the first worker's state — the operator
    checking the worker that just warned read a healthy report from a
    different process.

    Uniqueness by pid, not worker_id: the socket binds before fleet
    registration, so the registration-issued worker_id does not exist
    yet, while the pid is available at boot and is what distinguishes
    two co-located processes. ``taskq health`` run without an explicit
    path now finds no socket at the static default and exits 1 loudly
    (the honest outcome) instead of cross-reporting; an operator points
    it at a worker with the env override, the value the worker itself
    logs in ``health-server-started``. A SIGKILLed worker can leave a
    stale ``/tmp/taskq_health_<pid>.sock`` behind (the pid is not
    reused within a boot cycle's window), harmless: the file names no
    live listener and pid reuse re-binds over it.

    *pid* defaults to ``os.getpid()``; the parameter exists for tests
    that pin the construction without spawning a process.
    """
    return f"/tmp/taskq_health_{os.getpid() if pid is None else pid}.sock"  # noqa: S108  # Why: per-worker socket files live in /tmp, the same prefix the workgroup supervisor's child paths use (workgroup._health_socket_path); production deployments point TASKQ_HEALTH_SOCKET_PATH at tmpfs instead.


async def write_http_response(
    writer: asyncio.StreamWriter,
    status: int,
    reason: bytes,
    *,
    body: bytes = b"",
    content_type: bytes = b"application/json",
    include_body: bool = True,
    extra_headers: Sequence[tuple[bytes, bytes]] = (),
) -> None:
    """Write one minimal, close-delimited HTTP/1.0 response.

    Deliberately hand-rolled rather than served by FastAPI/uvicorn or ``h11``:

    1. Keeps core ``taskq-py`` dependencies minimal (no new base HTTP dependency
       outside the optional ``[fastapi]``/``[oidc]`` extras for a single-request,
       body-free, ``Connection: close`` probe surface).
    2. Preserves compatibility with minimal raw-socket probes and exact
       auth-boundary semantics shared with :func:`read_http_request`.
    3. The owned wire surface stays intentionally small with bounded total bytes,
       bounded total deadline, strict CRLF framing, and zero request-body,
       chunked-transfer, or keep-alive state.

    ``include_body=False`` serves HEAD: the headers a GET would produce, including the
    ``Content-Length`` of the body that was *not* sent, per RFC 9110 §9.3.2.
    """
    writer.write(b"HTTP/1.0 %d " % status + reason + b"\r\n")
    if body:
        writer.write(b"Content-Type: " + content_type + b"\r\n")
    for header_name, header_value in extra_headers:
        writer.write(header_name + b": " + header_value + b"\r\n")
    writer.write(b"Content-Length: %d\r\n" % len(body))
    # Why explicit: nothing here ever serves a second request on a connection, and a probe
    # client that waits for a keep-alive it will not get burns its own timeoutSeconds.
    writer.write(b"Connection: close\r\n\r\n")
    if body and include_body:
        writer.write(body)
    await writer.drain()


type ReadinessCheck = Callable[[], Awaitable[str | None]]
"""A consumer-supplied readiness check: return ``None`` when healthy, else a failure reason."""

_readiness_checks: dict[str, ReadinessCheck] = {}


def register_readiness_check(name: str, check: ReadinessCheck) -> None:
    """Register an extra check that ``/ready`` (and ``taskq health ready``) must also pass.

    Why a module-level registry rather than a field on ``WorkerDeps``: the worker bootstrap owns
    the :class:`HealthServer` instance, so a consumer embedding TaskQ has no handle to attach a
    check to. Registering by name before ``worker_main`` is the only seam that reaches both
    transports *and* the CLI, which reads the same :func:`compute_health`.

    A check that raises, or that outruns ``health_readiness_check_timeout``, counts as a
    failure, readiness fails closed.
    """
    _readiness_checks[name] = check


def unregister_readiness_check(name: str) -> None:
    """Remove a check registered by :func:`register_readiness_check`; unknown names are ignored."""
    _readiness_checks.pop(name, None)


async def _run_readiness_checks(per_check_timeout: float) -> list[str]:
    failures: list[str] = []
    for name, check in list(_readiness_checks.items()):
        try:
            reason = await asyncio.wait_for(check(), timeout=per_check_timeout)
        except TimeoutError:
            failures.append(f"{name}: timed out after {per_check_timeout}s")
        except Exception as exc:  # Why: a consumer check must never take the probe down with it.
            # The check's exception text flows to every /ready consumer --
            # the unauthenticated worker TCP endpoint, the Unix socket the
            # CLI prints, the embedded FastAPI router, and the workgroup
            # aggregate probe -- so it is scrubbed once here, at the boundary
            # where the raw exception becomes probe output. safe_exception_message
            # also guards a hostile __str__ (which would raise out of this
            # except block and take the probe down) and bounds the text.
            # The body and the log line share one resolved fallback: an
            # exception whose scrubbed text is empty reports its class name
            # instead of a blank reason. ScrubbedText so the log processor
            # passes the pre-scrubbed field through instead of paying a second
            # scrub pass on the same line.
            scrubbed = safe_exception_message(exc)
            resolved = scrubbed or safe_type_name(exc)
            logger.warning("health-readiness-check-error", check=name, error=ScrubbedText(resolved))
            failures.append(f"{name}: {resolved}")
        else:
            if reason is not None:
                failures.append(f"{name}: {reason}")
    return failures


@dataclass(frozen=True, slots=True)
class HealthReport:
    """Canonical health-report struct consumed by both transports."""

    live: bool
    ready: bool
    reasons: list[str]
    shutdown_phase: ShutdownPhase
    heartbeat_failures: int
    max_heartbeat_failures: int
    is_leader: bool
    redis_configured: bool
    pg_ping_ok: bool
    pg_ping_latency_ms: float
    active_jobs: int
    # Watchdog observability: per-loop seconds since last liveness tick,
    # and seconds since shutdown began (None when not shutting down). A
    # zombie-ready worker is visible here instead of reporting healthy.
    loop_tick_ages: dict[str, float]
    shutdown_elapsed_seconds: float | None


CHECK_LIVE_TIMEOUT_SECS: Final[float] = 1.0
"""Default maximum time :func:`check_live` waits for its event-loop callback to fire."""


async def check_live(*, timeout: float = CHECK_LIVE_TIMEOUT_SECS) -> tuple[bool, str]:  # noqa: ASYNC109  # Why: timeout is the public per-call deadline and also the fire-time comparison bound checked after asyncio.wait_for returns.
    """Probe event-loop responsiveness via a scheduled callback.

    Schedules a timer callback on the running loop and requires it to run
    within *timeout* seconds (default :data:`CHECK_LIVE_TIMEOUT_SECS`, 1.0 s).
    Returns ``(True, "ok")`` when it does; ``(False, <reason>)`` — the reason
    naming the timeout — otherwise, the signature of a loop wedged by a
    synchronous callback that never yields to the timer wheel.

    The verdict reads the callback's actual fire time, not just the wait's
    outcome: a loop that stalls past *timeout* and then unblocks resolves
    the wait (the probe callback and the wait's timeout callback land in
    the same timer batch, the probe's earlier deadline first), so a bare
    wait result would report a stalled loop as live.

    *timeout* must be a finite, positive number of seconds; ``bool``, non-positive
    values, ``nan`` and ``inf`` raise ``ValueError``.

    The timer handle is cancelled on every exit path (success, timeout,
    cancellation), so a probe never leaves a stale callback scheduled on the
    loop.
    """
    if isinstance(timeout, bool):
        raise ValueError(f"timeout must be a number of seconds, got bool: {timeout!r}")
    timeout = float(timeout)
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"timeout must be finite and positive, got {timeout!r}")

    loop = asyncio.get_running_loop()
    responded = asyncio.Event()
    started = loop.time()
    # The probe's own timer must come due strictly before the wait_for timeout
    # (an idle loop can only report responsive); cap the delay at half the
    # timeout so sub-centisecond timeouts still give the loop a chance to run
    # the callback instead of answering a structurally-guaranteed False.
    probe_delay = min(0.01, timeout / 2)
    fired_at: float | None = None

    def on_fired() -> None:
        nonlocal fired_at
        fired_at = loop.time()
        responded.set()

    timer_handle = loop.call_later(probe_delay, on_fired)
    try:
        await asyncio.wait_for(responded.wait(), timeout=timeout)
        responsive = fired_at is not None and fired_at <= started + timeout
    except TimeoutError:
        responsive = False
    finally:
        timer_handle.cancel()

    if not responsive:
        return False, f"event loop unresponsive (timeout after {timeout}s)"
    return True, "ok"


async def _ping_slot_pool_once(deps: WorkerDeps) -> tuple[bool, str | None]:
    """One bounded ping of the slot pool. Returns (ok, failure reason)."""
    timeout = deps.settings.health_pg_ping_timeout
    try:
        async with deps.slot_pool.acquire(timeout=timeout) as conn:  # pyright: ignore[reportOptionalMemberAccess]  # Why: the caller guards slot_pool is not None; pyright cannot narrow the field across the function boundary.
            await asyncio.wait_for(conn.execute("SELECT 1"), timeout=timeout)
    except TimeoutError:
        return False, "slot_pool_ping_timeout"
    # Why the shared pool-infra family (taskq.worker.deps): a
    # fresh-connection acquire, after a rotation drain or terminate ,
    # surfaces revoked or refused credentials as coded server errors
    # (InvalidPasswordError, AdminShutdownError) that are not
    # PostgresConnectionError children; reading them as "unexpected"
    # below would label an infrastructure failure as a programming error
    # for the 3am reader. TimeoutError stays caught above so it keeps
    # its own reason.
    except POOL_INFRA_EXCEPTIONS:
        return False, "slot_pool_connection_error"
    except Exception as exc:
        logger.warning("health-slot-pool-ping-unexpected", error=str(exc))
        return False, "slot_pool_connection_error"
    return True, None


async def _ping_slot_pool(deps: WorkerDeps) -> tuple[bool, str | None]:
    """Single-flight slot-pool readiness ping.

    The in-flight probe lives on *deps* (one worker per deps object ,
    never shared across workers, so one worker's probe can never answer
    for another's pool). Concurrent requests join the one in-flight
    probe through a shield, so a cancelled waiter never cancels the
    shared probe; the join itself is bounded by one ping budget so a
    probe task left over from a torn-down event loop degrades to a
    failed ping instead of hanging readiness. A request arriving after
    the probe completed starts a fresh one, no result is served stale.
    """
    task = deps.slot_pool_probe_task
    if task is None or task.done():
        task = asyncio.create_task(_ping_slot_pool_once(deps))
        deps.slot_pool_probe_task = task
    try:
        return await asyncio.wait_for(
            asyncio.shield(task), timeout=deps.settings.health_pg_ping_timeout
        )
    except TimeoutError:
        return False, "slot_pool_ping_timeout"


async def compute_health(deps: WorkerDeps) -> HealthReport:
    """Single shared health function consumed by both transports.

    Reads ``deps``, performs a bounded PG ping, runs any checks added via
    :func:`register_readiness_check`, and returns a fully-populated
    :class:`HealthReport`.  No transport concerns and no caching, the check
    registry is the only global, and it is what lets a consumer extend
    readiness without a handle on the bootstrap-owned server.
    """
    phase: ShutdownPhase = deps.shutdown_phase
    pg_ping_ok_ = True
    reasons: list[str] = []

    t0 = time.perf_counter()
    try:
        async with deps.dispatcher_pool.acquire(
            timeout=deps.settings.health_pg_ping_timeout,
        ) as conn:
            await asyncio.wait_for(
                conn.execute("SELECT 1"),
                timeout=deps.settings.health_pg_ping_timeout,
            )
    except TimeoutError:
        pg_ping_ok_ = False
        reasons.append("pg_ping_timeout")
    # Same shared pool-infra family as the slot-pool ping above, for the
    # same reason: a coded server error on this direct-DSN bounded body
    # is infrastructure, not a programming error.
    except POOL_INFRA_EXCEPTIONS:
        pg_ping_ok_ = False
        reasons.append("pg_connection_error")
    except Exception as exc:
        logger.warning(
            "health-pg-ping-unexpected",
            error=str(exc),
        )
        pg_ping_ok_ = False
        reasons.append("pg_connection_error")
    t1 = time.perf_counter()
    pg_ping_latency_ms = (t1 - t0) * 1000.0

    # A dead slot pool would leave every transactional job failing to
    # acquire while readiness stays green on the dispatcher pool's
    # strength, the misattribution moved to the orchestrator. Ping the
    # slot pool too when it exists, under the same timeout discipline;
    # the single-flight coalescing in _ping_slot_pool is what lets the
    # pool's one readiness-reserve connection serve overlapping probes
    # (HTTP listener, CLI, retries) without contending.
    if deps.slot_pool is not None:
        slot_ok, slot_reason = await _ping_slot_pool(deps)
        if not slot_ok:
            pg_ping_ok_ = False
            # ``or`` rather than an assert: a probe that reports failure
            # with no reason must still mark readiness, with a name that
            # says exactly that, rather than silently dropping the mark.
            reasons.append(slot_reason or "slot_pool_ping_failed")

    ready = (phase == ShutdownPhase.NONE) and pg_ping_ok_

    if phase != ShutdownPhase.NONE:
        reasons.append(f"shutdown_phase={phase.name}")

    live, live_msg = await check_live()
    if not live:
        ready = False
        reasons.append(f"event_loop_unresponsive: {live_msg}")

    # Required, not optional: every WorkerDeps carries a LoopLiveness, and
    # the stale-loop check below is the only thing that stops a zombie
    # worker reporting itself ready. Reading it defensively would let a
    # deps object with no liveness silently return a report that cannot
    # detect the zombie state, so a missing field is a wiring bug and
    # must surface as one.
    #
    # Deliberately not gated on watchdog_enabled: that switch controls the
    # force-exit detectors, not observability. Gating readiness too would
    # mean a worker with dead loops reports Ready whenever the switch is
    # off, which loses the zombie detection and keeps the traffic.
    tick_ages = deps.liveness.ages()
    stale_loops = deps.liveness.stale()
    if stale_loops:
        ready = False
        reasons.append(f"stale_loops={','.join(stale_loops)}")

    check_failures = await _run_readiness_checks(deps.settings.health_readiness_check_timeout)
    if check_failures:
        ready = False
        reasons.extend(check_failures)

    shutdown_elapsed: float | None = None
    if deps.shutdown_started_at is not None:
        shutdown_elapsed = max(0.0, time.monotonic() - deps.shutdown_started_at)

    report = HealthReport(
        live=live,
        ready=ready,
        reasons=reasons,
        shutdown_phase=phase,
        heartbeat_failures=deps.heartbeat_failures,
        max_heartbeat_failures=deps.settings.max_heartbeat_failures,
        is_leader=deps.is_leader.is_set(),
        # Why the client check: managed-identity deployments inject a
        # client via redis_client_factory (or pass a caller-owned one)
        # without setting TASKQ_REDIS_URL, the URL alone would report
        # redis_configured: false despite a working client.
        redis_configured=bool(deps.settings.redis_url) or deps.redis_client is not None,
        pg_ping_ok=pg_ping_ok_,
        pg_ping_latency_ms=pg_ping_latency_ms,
        active_jobs=deps.active_jobs.count(),
        loop_tick_ages=tick_ages,
        shutdown_elapsed_seconds=shutdown_elapsed,
    )

    logger.debug(
        "health-report",
        endpoint="compute_health",
        pg_ping_ok=pg_ping_ok_,
        pg_ping_latency_ms=pg_ping_latency_ms,
        shutdown_phase=phase.value,
        ready=ready,
    )

    return report


def _unlink_stale_socket(path: str) -> None:
    """Remove *path* only if it is a dead (unconnectable) unix socket.

    A socket path can outlive its process (e.g. after a crash) without
    being cleaned up. Blindly unlinking on every start is what causes the
    shutdown-race in :meth:`HealthServer.stop`, so this same "is it dead"
    check is applied at bind time too: if something is actually listening,
    leave the path alone so the bind fails loudly instead of silently
    stealing the socket out from under a live process.

    ``ENOTSOCK`` means *path* exists but is a regular file, not a socket
    at all (e.g. leftover from a crash before the socket was ever bound,
    or a stray file created at that path), also stale, also safe to
    remove.
    """
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.connect(path)
    except OSError as exc:
        if exc.errno in (errno.ECONNREFUSED, errno.ENOENT, errno.ENOTSOCK):
            with contextlib.suppress(FileNotFoundError):
                os.unlink(path)
    else:
        probe.close()
    finally:
        probe.close()


def _bind_unix_socket(path: str) -> socket.socket:
    """Bind a listening unix socket at *path*, refusing a live peer's path.

    The bind is done here rather than by handing the path to
    ``asyncio.start_unix_server``, which removes any existing socket file
    before binding and therefore always succeeds, replacing a live
    server's socket instead of colliding with it. The liveness check in
    :func:`_unlink_stale_socket` is only meaningful if the bind that
    follows it cannot itself clear the path: with the path left in place,
    ``bind`` raises ``EADDRINUSE`` and the collision reaches the operator
    at boot instead of through probes that quietly answer for the wrong
    process.
    """
    _unlink_stale_socket(path)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.bind(path)
    except OSError as exc:
        sock.close()
        if exc.errno == errno.EADDRINUSE:
            raise OSError(errno.EADDRINUSE, f"Address {path!r} is already in use") from None
        raise
    except BaseException:
        sock.close()
        raise
    sock.setblocking(False)
    return sock


_HTTP_TOKEN_BYTES: Final[frozenset[int]] = frozenset(
    b"!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

_DEFAULT_UNIX_PROBE_MAX_RESPONSE_BYTES: Final[int] = 64 * 1024
"""Upper bound on a child Unix health response (status line + headers + body)."""

_MAX_UNIX_PROBE_REASONS: Final[int] = 8
"""Maximum number of readiness failure reasons extracted from a child JSON body."""

_MAX_UNIX_PROBE_REASON_LEN: Final[int] = 200
"""Maximum character length per extracted readiness failure reason."""


def _is_valid_http_header_name(raw_name: bytes) -> bool:
    """Return True when *raw_name* is a non-empty RFC 9110 token."""
    return bool(raw_name) and all(byte in _HTTP_TOKEN_BYTES for byte in raw_name)


type HttpRejectReason = Literal[
    "client_closed",
    "malformed_framing",
    "oversized_head",
    "read_timeout",
]


@dataclass(frozen=True, slots=True)
class ParsedHttpRequest:
    """Minimal bounded HTTP request head parsed for health listeners."""

    method: str
    path: str
    authorization_headers: tuple[str, ...] = field(repr=False)
    has_malformed_header: bool = False


async def read_http_request_outcome(
    reader: asyncio.StreamReader,
    *,
    total_timeout: float,
    max_bytes: int,
) -> tuple[ParsedHttpRequest | None, HttpRejectReason | None]:
    """Read and parse the request line and headers, returning ``(request, reject_reason)``.

    Shared by both :class:`HealthServer` and :class:`WorkgroupHealthServer`.
    Why both bounds (and not a per-line timeout alone): a peer sending one valid
    header line just under a per-line timeout never trips it while holding a
    connection and server task open indefinitely; ``max_bytes`` covers the mirror
    case of many tiny lines sent quickly inside the deadline.

    Why this parser is intentionally owned instead of adopting ``h11``:

    1. Keeps core ``taskq-py`` dependencies minimal (no new base HTTP dependency
       outside ``[fastapi]``/``[oidc]`` for a single-request, body-free,
       ``Connection: close`` probe surface).
    2. Preserves compatibility with minimal raw-socket probes (``GET /live\\r\\n\\r\\n``,
       HTTP/1.0 and HTTP/1.1 without ``Host``) and exact auth-boundary semantics
       (flagging malformed headers for ``401`` on authenticated listeners and
       passing non-ASCII ``Authorization`` values through to
       :func:`~taskq._token_auth.verify_bearer_authorization`), whereas ``h11``
       rejects missing version or ``Host`` as generic ``RemoteProtocolError``.
    3. The owned surface is ~50 lines with bounded total bytes, bounded total
       deadline, strict CRLF framing, and zero request-body, chunked-transfer,
       or keep-alive state.

    Enforces strict CRLF (``\\r\\n``) framing on both listeners: the request line
    and every header line must end with ``\\r\\n``, and only ``\\r\\n`` or EOF
    terminates the header section (bare-LF lines and terminators are rejected).
    Collects all ``Authorization`` header values case-insensitively without
    coalescing duplicates (so authenticated listeners can reject duplicate or
    malformed authorization headers) and flags any malformed header line
    (missing colon, obs-fold continuation, or invalid header name such as
    trailing whitespace before the colon). Returns ``(None, reject_reason)`` with
    a low-cardinality reason (``client_closed``, ``malformed_framing``,
    ``oversized_head``, or ``read_timeout``) when no valid request is parsed.
    """
    auth_values: list[str] = []
    has_malformed_header = False
    try:
        async with asyncio.timeout(total_timeout):
            request_line = await reader.readline()
            if not request_line:
                return None, "client_closed"
            seen = len(request_line)
            if seen > max_bytes:
                return None, "oversized_head"
            if not request_line.endswith(b"\r\n"):
                return None, "malformed_framing"
            parts = request_line[:-2].decode("ascii", errors="replace").split()
            if len(parts) < 2:
                return None, "malformed_framing"
            method = parts[0]
            # Probe configs may append a query string; route on the path alone.
            path = parts[1].split("?", 1)[0]

            while True:
                line = await reader.readline()
                seen += len(line)
                if seen > max_bytes:
                    return None, "oversized_head"
                if line in (b"\r\n", b""):
                    break
                if not line.endswith(b"\r\n"):
                    return None, "malformed_framing"
                raw_header = line[:-2]
                if raw_header.startswith((b" ", b"\t")):
                    has_malformed_header = True
                    continue
                raw_name, sep, raw_value = raw_header.partition(b":")
                if not sep or not _is_valid_http_header_name(raw_name):
                    has_malformed_header = True
                    continue
                if raw_name.decode("ascii").lower() == "authorization":
                    # Decode with latin-1 so non-ASCII bytes survive into
                    # verify_bearer_authorization where isascii() rejects them
                    # cleanly with 401 without logging or raising.
                    auth_values.append(raw_value.decode("latin-1"))
    except TimeoutError:
        return None, "read_timeout"
    except ValueError:
        # StreamReader.readline() raises ValueError when a single line exceeds
        # the stream limit — an oversized header by another name.
        return None, "oversized_head"
    except (ConnectionError, OSError):
        return None, "client_closed"
    return (
        ParsedHttpRequest(
            method=method,
            path=path,
            authorization_headers=tuple(auth_values),
            has_malformed_header=has_malformed_header,
        ),
        None,
    )


async def read_http_request(
    reader: asyncio.StreamReader,
    *,
    total_timeout: float,
    max_bytes: int,
) -> ParsedHttpRequest | None:
    """Read and parse the request line and headers, bounded in *time* and *bytes*.

    Convenience wrapper around :func:`read_http_request_outcome` that returns the
    parsed :class:`ParsedHttpRequest` or ``None`` on timeout, disconnect,
    oversized head, non-CRLF framing, or unparseable request line. See
    :func:`read_http_request_outcome` for the full framing contract and why
    ``h11`` was evaluated and declined for this minimal probe surface.
    """
    parsed, _reason = await read_http_request_outcome(
        reader,
        total_timeout=total_timeout,
        max_bytes=max_bytes,
    )
    return parsed


type UnixProbeOutcome = Literal[
    "ready",
    "not_ready",
    "socket_unreachable",
    "probe_timeout",
    "invalid_response",
]


@dataclass(frozen=True, slots=True)
class UnixHealthProbeResult:
    """Typed outcome of a single Unix-socket HTTP health probe."""

    outcome: UnixProbeOutcome
    status_code: int | None = None
    reasons: tuple[str, ...] = ()


async def probe_unix_health_socket(
    socket_path: str,
    *,
    path: str = "/ready",
    request_timeout: float = 2.0,
    max_response_bytes: int = _DEFAULT_UNIX_PROBE_MAX_RESPONSE_BYTES,
) -> UnixHealthProbeResult:
    """Probe a worker's Unix health socket over HTTP/1.0 with strict framing checks.

    Connects read-only (never unlinks *socket_path*), bounds connect + send +
    receive under a single *request_timeout* and *max_response_bytes* cap, validates
    the HTTP status line, header syntax, and full body framing, and closes the
    transport safely even on cancellation. A truncated or malformed ``200``
    response is always classified as ``invalid_response``, never ``ready``.

    Owned directly instead of adopting ``h11`` for the same architectural reasons
    as :func:`read_http_request_outcome` and :func:`write_http_response`: keeps
    core ``taskq-py`` free of an extra base HTTP dependency outside
    ``[fastapi]``/``[oidc]`` for a single close-delimited ``GET`` probe over
    AF_UNIX with strict CRLF framing, bounded total bytes + deadline, and zero
    chunked-transfer or keep-alive state.
    """
    writer: asyncio.StreamWriter | None = None
    try:
        async with asyncio.timeout(request_timeout):
            try:
                reader, writer = await asyncio.open_unix_connection(
                    socket_path,
                    limit=max(1024, max_response_bytes),
                )
            except (FileNotFoundError, ConnectionRefusedError, OSError):
                return UnixHealthProbeResult(outcome="socket_unreachable")

            request_bytes = b"GET " + path.encode("ascii") + b" HTTP/1.0\r\nHost: localhost\r\n\r\n"
            try:
                writer.write(request_bytes)
                await writer.drain()
            except (ConnectionError, OSError):
                return UnixHealthProbeResult(outcome="socket_unreachable")

            try:
                status_line = await reader.readline()
            except (ValueError, ConnectionError, OSError):
                return UnixHealthProbeResult(outcome="invalid_response")
            if not status_line or not status_line.endswith(b"\r\n"):
                return UnixHealthProbeResult(outcome="invalid_response")
            seen = len(status_line)
            if seen > max_response_bytes:
                return UnixHealthProbeResult(outcome="invalid_response")

            version, sp1, status_rest = status_line[:-2].partition(b" ")
            if version not in (b"HTTP/1.0", b"HTTP/1.1") or sp1 != b" ":
                return UnixHealthProbeResult(outcome="invalid_response")
            code_bytes, _sp2, _reason = status_rest.partition(b" ")
            if len(code_bytes) != 3 or not code_bytes.isdigit():
                return UnixHealthProbeResult(outcome="invalid_response")
            status_code = int(code_bytes)
            if not (100 <= status_code <= 599):
                return UnixHealthProbeResult(outcome="invalid_response")

            content_length: int | None = None
            content_type: str | None = None
            saw_header_end = False
            while True:
                try:
                    line = await reader.readline()
                except (ValueError, ConnectionError, OSError):
                    return UnixHealthProbeResult(outcome="invalid_response")
                if not line:
                    return UnixHealthProbeResult(outcome="invalid_response")
                seen += len(line)
                if seen > max_response_bytes:
                    return UnixHealthProbeResult(outcome="invalid_response")
                if line == b"\r\n":
                    saw_header_end = True
                    break
                if not line.endswith(b"\r\n"):
                    return UnixHealthProbeResult(outcome="invalid_response")
                raw_header = line[:-2]
                if raw_header.startswith((b" ", b"\t")):
                    return UnixHealthProbeResult(outcome="invalid_response")
                raw_name, sep, raw_val = raw_header.partition(b":")
                if not sep or not _is_valid_http_header_name(raw_name):
                    return UnixHealthProbeResult(outcome="invalid_response")
                name = raw_name.decode("ascii").lower()
                if name == "transfer-encoding":
                    return UnixHealthProbeResult(outcome="invalid_response")
                if name == "content-length":
                    if not raw_val.isascii():
                        return UnixHealthProbeResult(outcome="invalid_response")
                    cl_str = raw_val.decode("ascii").strip(" \t")
                    if not cl_str or not cl_str.isdigit():
                        return UnixHealthProbeResult(outcome="invalid_response")
                    cl_val = int(cl_str)
                    if content_length is not None and content_length != cl_val:
                        return UnixHealthProbeResult(outcome="invalid_response")
                    content_length = cl_val
                elif name == "content-type" and raw_val.isascii():
                    content_type = raw_val.decode("ascii").strip(" \t").lower()

            if not saw_header_end:
                return UnixHealthProbeResult(outcome="invalid_response")

            remaining_budget = max_response_bytes - seen
            if content_length is not None:
                if content_length > remaining_budget:
                    return UnixHealthProbeResult(outcome="invalid_response")
                try:
                    body = await reader.readexactly(content_length)
                except (asyncio.IncompleteReadError, ConnectionError, OSError):
                    return UnixHealthProbeResult(outcome="invalid_response")
            else:
                chunks: list[bytes] = []
                body_len = 0
                try:
                    while True:
                        chunk = await reader.read(min(4096, remaining_budget + 1 - body_len))
                        if not chunk:
                            break
                        body_len += len(chunk)
                        if body_len > remaining_budget:
                            return UnixHealthProbeResult(outcome="invalid_response")
                        chunks.append(chunk)
                except (ConnectionError, OSError):
                    return UnixHealthProbeResult(outcome="invalid_response")
                body = b"".join(chunks)

            reasons: tuple[str, ...] = ()
            if content_type is not None and content_type.split(";", 1)[0].strip() == (
                "application/json"
            ):
                if not body:
                    return UnixHealthProbeResult(outcome="invalid_response")
                try:
                    parsed: object = _json.loads(body)
                except Exception:
                    return UnixHealthProbeResult(outcome="invalid_response")
                if not isinstance(parsed, dict):
                    return UnixHealthProbeResult(outcome="invalid_response")
                parsed_dict = cast("dict[object, object]", parsed)
                raw_reasons: object = parsed_dict.get("reasons")
                if isinstance(raw_reasons, list):
                    raw_items = cast("list[object]", raw_reasons)
                    extracted: list[str] = []
                    for item in raw_items[:_MAX_UNIX_PROBE_REASONS]:
                        if isinstance(item, str) and item:
                            extracted.append(item[:_MAX_UNIX_PROBE_REASON_LEN])
                    reasons = tuple(extracted)

            if status_code == 200:
                return UnixHealthProbeResult(outcome="ready", status_code=200)
            return UnixHealthProbeResult(
                outcome="not_ready",
                status_code=status_code,
                reasons=reasons,
            )
    except TimeoutError:
        return UnixHealthProbeResult(outcome="probe_timeout")
    finally:
        if writer is not None:
            writer.close()
            # Transport close is synchronous on Unix sockets; wait_closed()
            # drains the close callback. Do not suppress CancelledError so
            # task cancellation propagates cleanly after closing the socket.
            with contextlib.suppress(OSError, TimeoutError):
                await asyncio.wait_for(writer.wait_closed(), timeout=0.25)


class HealthTcpBindError(RuntimeError):
    """The TCP probe listener the deployment routed here could not bind.

    Raised by :meth:`HealthServer.start` when ``health_port`` is set and
    the address cannot be served. Distinct from the Unix-socket arm's
    failures: a socket-path collision means a live peer worker owns that
    path (with a TCP listener up the boot continues under
    :class:`HealthUnixBindCollisionError`, a WARNING plus a stop callback,
    and with none configured it warns and continues owning nothing),
    while an unservable probe port means the orchestrator routes health
    checks to this replica and nothing answers them: the worker refuses
    to start rather than run with probes silently dead.
    """

    def __init__(self, host: str, port: int, cause: OSError) -> None:
        self.host = host
        self.port = port
        super().__init__(
            f"health TCP listener could not bind {host}:{port} ({cause}); "
            "the deployment's probes target this port, so refusing to start "
            "is the honest outcome, free the port or change "
            "TASKQ_HEALTH_PORT / TASKQ_HEALTH_HOST (or [supervisor].health_port / "
            "[supervisor].health_host for a workgroup)"
        )


class HealthUnixBindCollisionError(OSError):
    """The Unix health socket path could not be bound, but the TCP listener is up.

    Raised by :meth:`HealthServer.start` when the Unix bind fails while
    ``health_port`` is set and that listener IS already serving: the
    failure, whether a live peer worker owning the path (``EADDRINUSE``,
    which :func:`_bind_unix_socket` refuses to steal) or any other
    unusable path (a directory at it, ``EACCES`` on the directory chain,
    ...), costs the Unix surface alone, and the boot keeps the port-routed
    probe surface answering (before, the Unix bind failure
    aborted ``start()`` before the TCP bind was even attempted, leaving
    a registered, claiming worker with no listener at all). The message
    says which shape it is: the peer collision prescribes a unique
    ``TASKQ_HEALTH_SOCKET_PATH`` per replica, the other errnos point at
    what actually sits at the path.

    Subclasses :class:`OSError` so a caller following the historical
    "warn and continue on a health OSError" rule
    still degrades rather than crashes. The contract differs from a bare
    bind ``OSError`` in one respect: this server OWNS the TCP listener it
    managed to bind, so ``stop()`` must still be called, exactly what
    the worker bootstrap does with this type (warn, push the stop
    callback, keep booting), while a bare ``OSError`` leaves it owning
    nothing. That ownership is why the type covers every Unix-bind
    errno, not just the peer collision: a directory at the path with a
    port set still owns the TCP listener, and surfacing it as the bare
    "owns nothing" OSError would leak it.
    """

    def __init__(self, path: str, cause: OSError) -> None:
        self.path = path
        if cause.errno == errno.EADDRINUSE:
            detail = (
                "a live peer worker owns the path: give each replica a "
                "unique TASKQ_HEALTH_SOCKET_PATH"
            )
        else:
            detail = (
                f"the path is unusable ({cause}): check what sits at "
                "TASKQ_HEALTH_SOCKET_PATH and the permissions leading to it"
            )
        super().__init__(
            cause.errno,
            f"health unix socket path {path!r} could not be bound; "
            "the TCP probe listener is serving, so booting continues with "
            f"the Unix surface alone missing: {detail}",
        )


_WORKER_HEALTH_ENDPOINTS: Final[frozenset[str]] = frozenset(
    {"/live", "/ready", "/tasks", "/metrics"}
)


async def serve_http_health_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    request_timeout: float,
    max_header_bytes: int,
    known_endpoints: frozenset[str],
    dispatch: Callable[[ParsedHttpRequest, asyncio.StreamWriter, bool], Awaitable[int]],
    event_logger: structlog.stdlib.BoundLogger,
    access_event: str,
    error_event: str,
    reject_event: str,
) -> None:
    """Shared HTTP/1.0 health-listener connection framing, error handling, and teardown.

    Used by both :class:`HealthServer` and
    :class:`taskq.worker._workgroup_health.WorkgroupHealthServer` so request
    parsing (strict CRLF framing), bounded low-cardinality access/reject/error
    logs, redacted exception + traceback reporting, best-effort ``500`` replies,
    and deterministic writer teardown stay identical across both listeners.
    """
    t0 = time.perf_counter()
    endpoint_label = "other"
    status_code = 0
    body_wanted = True
    try:
        parsed, reject_reason = await read_http_request_outcome(
            reader,
            total_timeout=request_timeout,
            max_bytes=max_header_bytes,
        )
        if parsed is None:
            if reject_reason == "client_closed":
                event_logger.debug(reject_event, reason=reject_reason)
            elif reject_reason is not None:
                event_logger.warning(reject_event, reason=reject_reason)
            return

        endpoint_label = parsed.path if parsed.path in known_endpoints else "other"
        body_wanted = parsed.method != "HEAD"
        status_code = await dispatch(parsed, writer, body_wanted)
    except (TimeoutError, ConnectionError):
        pass
    except Exception as exc:  # Why: catch-all guard logs unexpected handler errors with scrubbed message and traceback, then attempts a best-effort HTTP 500; writer may already be closed.
        event_logger.error(
            error_event,
            endpoint=endpoint_label,
            error=mask_credentials(str(exc)),
            error_type=type(exc).__name__,
            exc_info=exc,
        )
        with contextlib.suppress(
            Exception
        ):  # Why: 500 body write is best-effort; suppress write errors when client disconnected.
            body = _json.dumps({"error": "internal"})
            await write_http_response(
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
    event_logger.debug(
        access_event,
        endpoint=endpoint_label,
        status_code=status_code,
        response_time_ms=elapsed_ms,
    )


class HealthServer:
    """HTTP health server for orchestrator probes, over a Unix socket and optionally TCP."""

    __slots__ = ("_deps", "_http_server", "_server", "_socket_inode", "_socket_path")

    def __init__(self) -> None:
        self._deps: WorkerDeps | None = None
        self._server: asyncio.Server | None = None
        self._http_server: asyncio.Server | None = None
        self._socket_path: str | None = None
        self._socket_inode: int | None = None

    @property
    def bound_port(self) -> int | None:
        """The TCP port actually listening, or ``None`` when the HTTP listener is disabled.

        Resolves an ephemeral ``health_port=0`` to the port the OS chose.
        """
        if self._http_server is None or not self._http_server.sockets:
            return None
        return int(self._http_server.sockets[0].getsockname()[1])

    async def start(self, deps: WorkerDeps) -> None:
        self._deps = deps
        self._socket_path = deps.settings.health_socket_path

        # A Unix bind failure is a partial outcome now, not the end of
        # start(): the TCP listener below is the surface the deployment's
        # port-routed probes actually target, and skipping it because a
        # peer owns the socket path left the worker registered, claiming,
        # and answering nothing anywhere. The failure is raised
        # after the TCP bind, so the caller learns of it only once every
        # bindable surface is up and owned.
        unix_bind_error: OSError | None = None
        sock: socket.socket | None = None
        if deps.settings.health_tasks_enabled:
            old_umask = os.umask(0o077)
            try:
                sock = _bind_unix_socket(self._socket_path)
            except OSError as exc:
                unix_bind_error = exc
            finally:
                os.umask(old_umask)
        else:
            try:
                sock = _bind_unix_socket(self._socket_path)
            except OSError as exc:
                unix_bind_error = exc

        if sock is not None:
            try:
                self._server = await asyncio.start_unix_server(self._handle_unix, sock=sock)
            except BaseException:
                sock.close()
                raise
            # Capture the inode we just bound so `stop()` can later verify it
            # still owns this path before unlinking, a slow-shutting-down
            # worker must never delete a *replacement* worker's fresh socket
            # bound to the same path.
            with contextlib.suppress(OSError):
                self._socket_inode = os.stat(self._socket_path).st_ino
            logger.info("health-server-started", socket_path=self._socket_path)

        # Attempted even when the Unix bind collided: a probe port that
        # could be served must not stay dark over a socket path it does
        # not depend on. A TCP bind failure still refuses startup
        # (``HealthTcpBindError``, its own failure paths cleaning up
        # whatever this server did bind) whatever the Unix arm did; the
        # refusal policy for the routed surface governs both arms.
        await self._start_http(deps)

        if unix_bind_error is not None:
            if self._http_server is None:
                # No TCP listener configured, so nothing of ours is
                # serving anywhere: raise the bare OSError and keep
                # today's contract (the bootstrap's warn-and-continue
                # records the collision, no stop is owed, nothing of
                # this server's to clean up).
                raise unix_bind_error
            # The TCP listener is up and this server owns it: raise the
            # collision as its own type so the caller can keep booting
            # while still stopping this server at teardown.
            raise HealthUnixBindCollisionError(
                self._socket_path, unix_bind_error
            ) from unix_bind_error

    async def _start_http(self, deps: WorkerDeps) -> None:
        """Bind the optional TCP listener, or fail startup trying.

        Off unless ``health_port`` is set: a worker that binds a port nobody asked for is both a
        surprise and a network surface. Setting the port *is* the opt-in.
        """
        port = deps.settings.health_port
        if port is None:
            return

        host = deps.settings.health_host
        try:
            self._http_server = await asyncio.start_server(self._handle_tcp, host=host, port=port)
        except OSError as exc:
            # Why fail the whole startup rather than log and continue: the operator has told an
            # orchestrator to probe this port. A worker that came up with the listener dead
            # answers nothing there, so every probe fails, or worse, under a tcpSocket probe on
            # a port some *other* process holds, they all pass and traffic is routed to a worker
            # nobody is actually checking. Refusing to start is the only honest outcome.
            logger.error("health-http-bind-failed", host=host, port=port, error=str(exc))
            await self.stop()
            raise HealthTcpBindError(host, port, exc) from exc
        logger.info("health-http-server-started", host=host, port=self.bound_port)

    async def stop(self) -> None:
        if self._http_server is not None:
            self._http_server.close()
            await self._http_server.wait_closed()
            self._http_server = None

        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

        if self._socket_path is not None:
            # A start() that lost the Unix bind to a collision (a
            # partial start) owns neither the server nor the inode, and
            # the path is a live peer's serving surface: the guard below
            # would warn about "not the one this worker bound" for a
            # socket this worker never bound at all. Nothing to unlink.
            if self._server is None and self._socket_inode is None:
                return
            # The path's unlink has two owners once the server above is
            # closed: this method, and asyncio itself. Server.close()
            # unlinks the socket it served (guarded the same way, so a
            # replacement worker's fresh file survives it) on Python
            # 3.13+, and by the time stop() reaches here it has usually
            # already done the work. A missing file is therefore the
            # clean outcome on every version (asyncio's unlink, or any
            # other removal after this server stopped listening) and
            # must be recorded as one: no unlink to attempt, the info,
            # never the warn. The warn is reserved for the real race: a
            # stat that succeeds but names a different inode, meaning a
            # replacement worker bound a fresh socket to the same path,
            # and that file must survive this worker's teardown. An
            # inode that is None with the file present means this server
            # did bind but could not stat its own file, so ownership
            # is unprovable and it never unlinks either.
            current_inode: int | None = None
            try:
                current_inode = os.stat(self._socket_path).st_ino
            except FileNotFoundError:
                logger.info("health-server-stopped", socket_path=self._socket_path)
                return
            except OSError:
                current_inode = None

            if self._socket_inode is not None and current_inode == self._socket_inode:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(self._socket_path)
                logger.info("health-server-stopped", socket_path=self._socket_path)
            else:
                logger.warning(
                    "health-server-stop-skipped-unlink",
                    socket_path=self._socket_path,
                    reason="the socket file at this path is not the one this worker bound",
                )

    async def _handle_unix(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await self._handle(reader, writer, transport="unix")

    async def _handle_tcp(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self._handle(reader, writer, transport="tcp")

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        transport: Literal["unix", "tcp"],
    ) -> None:
        deps = self._deps
        assert deps is not None

        async def _dispatch(
            parsed: ParsedHttpRequest,
            conn_writer: asyncio.StreamWriter,
            include_body: bool,
        ) -> int:
            if parsed.method not in ("GET", "HEAD"):
                await write_http_response(conn_writer, 404, b"Not Found", include_body=include_body)
                return 404
            if parsed.path == "/live":
                return await self._handle_live(conn_writer, include_body=include_body)
            if parsed.path == "/ready":
                return await self._handle_ready(conn_writer, include_body=include_body)
            if parsed.path == "/tasks":
                return await self._handle_tasks(
                    conn_writer, transport=transport, include_body=include_body
                )
            if parsed.path == "/metrics":
                return await self._handle_metrics(conn_writer, include_body=include_body)
            await write_http_response(conn_writer, 404, b"Not Found", include_body=include_body)
            return 404

        await serve_http_health_connection(
            reader,
            writer,
            request_timeout=deps.settings.health_request_timeout,
            max_header_bytes=deps.settings.health_max_header_bytes,
            known_endpoints=_WORKER_HEALTH_ENDPOINTS,
            dispatch=_dispatch,
            event_logger=logger,
            access_event="health-request",
            error_event="health-request-error",
            reject_event="health-request-rejected",
        )

    async def _handle_live(self, writer: asyncio.StreamWriter, *, include_body: bool = True) -> int:
        ok, _msg = await check_live()
        if ok:
            body = _json.dumps({"status": "ok"})
            await write_http_response(writer, 200, b"OK", body=body, include_body=include_body)
            return 200
        else:
            body = _json.dumps({"status": "unresponsive"})
            await write_http_response(
                writer, 503, b"Service Unavailable", body=body, include_body=include_body
            )
            return 503

    async def _handle_ready(
        self, writer: asyncio.StreamWriter, *, include_body: bool = True
    ) -> int:
        deps = self._deps
        assert deps is not None
        report = await compute_health(deps)
        body = build_ready_body(report, deps)
        status_code = 200 if report.ready else 503
        reason = b"OK" if status_code == 200 else b"Service Unavailable"
        await write_http_response(writer, status_code, reason, body=body, include_body=include_body)
        return status_code

    async def _handle_tasks(
        self,
        writer: asyncio.StreamWriter,
        *,
        transport: Literal["unix", "tcp"] = "unix",
        include_body: bool = True,
    ) -> int:
        deps = self._deps
        assert deps is not None
        # Why the transport gate: ``health_tasks_enabled`` documents this dump as Unix-socket
        # only, and the socket's reachability (filesystem permissions, 0600 when enabled) is
        # what makes exposing code structure and task names acceptable. The TCP listener has
        # none of that, so the route does not exist there.
        if transport != "unix" or not deps.settings.health_tasks_enabled:
            # Disabled by default (TASKQ_HEALTH_TASKS_ENABLED): the dump
            # endpoint is privileged, so a disabled state is
            # indistinguishable from a missing route.
            await write_http_response(writer, 404, b"Not Found", include_body=include_body)
            return 404
        records = dump_task_stacks("http-tasks", detector="http")
        body = _json.dumps({"tasks": [rec.as_dict() for rec in records]})
        await write_http_response(
            writer,
            200,
            b"OK",
            body=body,
            content_type=b"application/json",
            include_body=include_body,
        )
        return 200

    async def _handle_metrics(
        self, writer: asyncio.StreamWriter, *, include_body: bool = True
    ) -> int:
        deps = self._deps
        assert deps is not None
        active = deps.active_jobs.count()
        leader = 1 if deps.is_leader.is_set() else 0
        phase = deps.shutdown_phase.value

        body = (
            "# HELP taskq_active_jobs Currently in-flight jobs on this worker.\n"
            "# TYPE taskq_active_jobs gauge\n"
            f"taskq_active_jobs {active}\n"
            "# HELP taskq_is_leader 1 if this worker holds the maintenance leader lock.\n"
            "# TYPE taskq_is_leader gauge\n"
            f"taskq_is_leader {leader}\n"
            "# HELP taskq_shutdown_phase Current shutdown phase enum value (0=NONE).\n"
            "# TYPE taskq_shutdown_phase gauge\n"
            f"taskq_shutdown_phase {phase}\n"
        )
        body_bytes = body.encode()
        await write_http_response(
            writer,
            200,
            b"OK",
            body=body_bytes,
            content_type=b"text/plain; version=0.0.4; charset=utf-8",
            include_body=include_body,
        )
        return 200


class MaintenanceHealth(TypedDict):
    """Degraded-maintenance view embedded in the readiness body."""

    degraded: bool
    reasons: list[str]


def maintenance_health(settings: WorkerSettings) -> MaintenanceHealth:
    """Report whether this process's maintenance sweeps are degraded.

    Degraded is deliberately not unready: the 200/503 semantics of both
    transports stay driven by liveness/readiness alone, and this view is the
    "up, but promotion/sweeps are unhealthy" signal that orchestrators and
    humans read from the body.

    Reads ``taskq.obs._otel``'s cache singletons directly because the health
    endpoint reports THIS process's view of ITS sweep health, the caches are
    module-level singletons in this process and there is no second source of
    truth to reconcile against.

    Empty success and batch-size caches (a fresh process with no sweep samples)
    report ``degraded=False`` with the informational reason ``"no sweep has
    completed yet"``: a worker that just started has not stalled anything, but
    a body that silently omits the gap is exactly the "no samples" shape the
    original backlog incident hid behind, the string keeps the gap visible
    without paging anyone. Batch sizes without a success can instead be the
    state after repeated aborted batches, so they still reach the reduced-tier
    check beside that informational reason.
    """
    reasons: list[str] = []
    degraded = False

    success_stamps: dict[str, float] = _otel._sweep_success_monotonic_cache  # pyright: ignore[reportPrivateUsage]  # Why: in-process singleton cache; the docstring above is the rationale for reading it directly.
    batch_sizes: dict[str, int] = _otel._sweep_batch_size_cache  # pyright: ignore[reportPrivateUsage]  # Why: same singleton-cache rationale as above.
    configured_sizes: dict[str, int] = _otel._sweep_batch_size_configured_cache  # pyright: ignore[reportPrivateUsage]  # Why: same singleton-cache rationale as above.

    if not success_stamps:
        reasons.append("no sweep has completed yet")
        if not batch_sizes:
            return MaintenanceHealth(degraded=False, reasons=reasons)

    # Elapsed-time question, monotonic domain: staleness measured on the
    # wall clock is a bound a backward step defeats (ntp correction, vm
    # live-migration): ``time() - stamp`` goes negative for the length
    # of the jump and a genuinely stalled sweep reads fresh for the
    # whole catch-up. The monotonic ledger (stamped beside the wall one
    # at the same call site, taskq.obs._otel.record_sweep_success)
    # cannot step backwards, so the three-interval bound holds across
    # any wall-clock event.
    #
    # The interval is the ARM's own cadence when its setting names one
    # (a cadence-gated arm, e.g. the hourly step-cache prune) and the
    # leader's sweep_interval otherwise, so a slow-by-design arm is not
    # reported stalled between its ordinary passes.
    cadences: dict[str, float] = _otel._sweep_cadence_cache  # pyright: ignore[reportPrivateUsage]  # Why: same singleton-cache rationale as above.
    now = time.monotonic()
    for sweep_name, stamp in success_stamps.items():
        staleness = now - stamp
        # Three whole intervals without a success is a stalled sweep, not a
        # slow one: one missed interval is jitter, two is suspicion, three
        # means no completion has landed for the sweep's own cadence at all.
        # Clamp to sweep_interval because the sweep loop wakes at most once
        # per sweep_interval even when an operator configures a shorter period.
        interval = max(cadences.get(sweep_name, settings.sweep_interval), settings.sweep_interval)
        if staleness > 3 * interval:
            degraded = True
            reasons.append(f"sweep={sweep_name} stalled {int(staleness)}s")

    for sweep_name, size in batch_sizes.items():
        # Below the sweep's own configured full-tier batch size is the
        # reduced tier: the worker itself has judged the database unable
        # to finish full batches. Each arm records its configured size
        # beside the used one (the prune family and the retention sweep
        # carry sizer defaults of their own); the event_writer_batch_size
        # fallback covers a sweep recorded before its configured stamp
        # landed, which is the backend sweeps' configured tier.
        configured = configured_sizes.get(sweep_name, settings.event_writer_batch_size)
        if size < configured:
            degraded = True
            reasons.append(f"sweep={sweep_name} batch size degraded to {size}")

    return MaintenanceHealth(degraded=degraded, reasons=reasons)


def build_ready_body(report: HealthReport, deps: WorkerDeps) -> bytes:
    """Serialize the readiness body shared by both transports.

    The body carries the probe verdict (``ready``/``live``/``reasons``), the
    worker-state view, and, as ``maintenance``, the degraded-maintenance
    view from :func:`maintenance_health`. ``maintenance.degraded`` never feeds
    ``report.ready``: degraded means "up but sweeps are unhealthy", an
    operator signal in the body, not a 503.
    """
    body = {
        "ready": report.ready,
        "live": report.live,
        "reasons": report.reasons,
        "redis_configured": report.redis_configured,
        "active_jobs": report.active_jobs,
        "is_leader": report.is_leader,
        "maintenance": maintenance_health(deps.settings),
        "loop_tick_ages": report.loop_tick_ages,
        "shutdown_elapsed_seconds": report.shutdown_elapsed_seconds,
        "shutdown_phase": (
            deps.shutdown_phase.value if deps.shutdown_phase != ShutdownPhase.NONE else None
        ),
    }
    return _json.dumps(body)
