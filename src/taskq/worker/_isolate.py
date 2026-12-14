"""Dedicated per-slot pre-warmed ``spawn`` process pool for ``@actor(isolate=True)``.

Each slot runs a dedicated child Python interpreter launched via
``asyncio.create_subprocess_exec(sys.executable, "-m", "taskq.worker._isolate_child", ...)``
with ``start_new_session=True`` (POSIX process group for ``os.killpg``),
``stdin=DEVNULL``, ``stdout=PIPE``, ``stderr=PIPE``, and two dedicated OS pipes
via ``pass_fds`` for length-prefixed ``orjson`` JSON framing.

Invariants:
- Zero ``pickle``, zero ``fork`` (never triggers ``_forkguard``), zero ``asyncpg`` imports.
- Non-blocking pipe draining for ``stdout`` (discarded to prevent pipe-buffer
  deadlock) and bounded per-task ring-buffer draining for ``stderr`` (8 KiB,
  cleared before each task for truthful crash diagnostics).
- Strict inbound frame size cap enforced before reading frame body.
- Strict ``(slot_id, generation, request_id)`` fencing on every response.
- Single-slot fault isolation: timeout, forced cancellation, crash, or protocol
  violation kills and reaps only the offending slot while sibling slots keep
  serving uninterrupted.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import math
import os
import random
import signal
import sys
import time
from collections.abc import AsyncGenerator, Callable, Coroutine, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, cast
from uuid import UUID

import structlog
from pydantic import TypeAdapter, ValidationError

from taskq._close import isolated_pool_close_timeout, registry_has_isolated_actors
from taskq._ids import new_uuid
from taskq._json import dumps as _json_dumps
from taskq._json import loads as _json_loads
from taskq._reaper import cancel_and_reap_tasks
from taskq._shield import _log_detached_failure
from taskq.exceptions import (
    IsolatedActorError,
    IsolatedPayloadTooLargeError,
    IsolatedProcessCrashedError,
    IsolatedResultValidationError,
    ReservationUnavailable,
    RetryAfter,
    Snooze,
)
from taskq.obs import (
    IsolateRecycleReason,
    clear_isolate_pool_source,
    get_logger,
    record_isolate_process_crash,
    record_isolate_process_recycle,
    record_isolate_slot_wait,
    set_isolate_pool_source,
)
from taskq.obs._redact_exc import ScrubbedText, mask_credentials, safe_exception_parts
from taskq.retry import RetryKind, RetryOverride, apply_jitter
from taskq.worker._isolate_child import (
    FRAME_HEADER_STRUCT,
    MAX_HEADER_FRAME_BYTES,
    MAX_INBOUND_FRAME_BYTES,
    actor_declaration_fingerprint,
    is_exact_int,
    resolve_isolated_actor_ref,
)
from taskq.worker._watchdog import register_isolated_pgid, unregister_isolated_pgid

if TYPE_CHECKING:
    from taskq.actor import ActorRef
    from taskq.settings import WorkerSettings

__all__ = [
    "IsolatedActorSpec",
    "IsolatedPoolSaturatedError",
    "IsolatedPoolUnavailableError",
    "IsolatedProcessPool",
    "_AcquiredSlot",
    "_PreEncodedResult",
    "verify_isolated_actors_resolvable",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_RING_BUFFER_CAPACITY: Final[int] = 8192
_STDERR_FLUSH_WAIT_SECS: Final[float] = 0.2
_PIPE_CLOSE_WAIT_SECS: Final[float] = 0.5
_RESPAWN_BACKOFF_INITIAL_SECS: Final[float] = 0.1
_RESPAWN_BACKOFF_MAX_SECS: Final[float] = 5.0
_RESPAWN_BACKOFF_JITTER: Final[float] = 0.25
_RESPAWN_ERROR_ESCALATION_THRESHOLD: Final[int] = 3
_CLOSE_FALLBACK_REAP_TIMEOUT_SECS: Final[float] = 1.0
_EOF_GRACE_SLICE_SECS: Final[float] = 0.2
_EXIT_READ_DRAIN_GRACE_SECS: Final[float] = 0.05
_CLOSED_PIPE_ERRNOS: Final[frozenset[int]] = frozenset({errno.EBADF, errno.EPIPE, errno.ECONNRESET})

type _SlotState = Literal["starting", "idle", "busy", "recycling", "respawning", "closed"]

_VALID_RETRY_KINDS: Final[frozenset[str]] = frozenset({"transient", "indefinite", "non_retryable"})
_VALID_RESERVATION_SOURCES: Final[frozenset[str]] = frozenset({"reservation", "rate_limit"})
_VALID_RESERVATION_REASONS: Final[frozenset[str]] = frozenset({"concurrency", "key_capacity"})

_PACKAGE_SRC_ROOT: Final[str] = str(Path(__file__).resolve().parents[2])


@dataclass(frozen=True, slots=True)
class IsolatedActorSpec:
    """Verified boot-time descriptor for one ``@actor(isolate=True)`` handler."""

    name: str
    module: str
    qualname: str
    fingerprint: str


@dataclass(frozen=True, slots=True)
class _PreEncodedResult:
    """Result bytes already validated and encoded by the isolated child process.

    ``typed_result`` is reconstructed via ``ActorRef.result_adapter`` only when
    ``on_success`` is registered; otherwise ``None`` so the parent pays zero
    redundant JSON decode/re-encode overhead.
    """

    result_bytes: bytes | None
    typed_result: object = None


class IsolatedPoolUnavailableError(RuntimeError):
    """Pre-send infrastructure failure: no healthy isolated worker slot could be obtained.

    Distinct from :class:`~taskq.exceptions.IsolatedProcessCrashedError`: the
    actor body never started, so the consumer releases the claimed row back to
    the fleet via the unstarted infrastructure release path (refunding the
    attempt instead of burning retry budget).
    """


class IsolatedPoolSaturatedError(RuntimeError):
    """All healthy isolated worker slots remained busy past the slot-acquire deadline.

    Distinct from :class:`IsolatedPoolUnavailableError`: the pool is open and
    healthy slots are serving work, so the consumer releases the unstarted row
    with ``released_reason="isolate-pool-saturated"`` instead of reporting an
    infrastructure outage.
    """


class _ProtocolViolationError(Exception):
    """Internal marker for framing, size-cap, JSON, or fence-token violations."""

    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(detail)


class _ChildInitError(RuntimeError):
    """Structured child ``init_error`` handshake failure carrying bounded traceback."""

    def __init__(
        self,
        message: str,
        *,
        error_class: str,
        error_message: str,
        error_traceback: str = "",
    ) -> None:
        self.error_class = error_class
        self.error_message = error_message
        self.error_traceback = error_traceback
        super().__init__(message)


class _BoundedByteRing:
    """Fixed-capacity byte ring buffer producing a credential-scrubbed tail.

    Retains ``2 * capacity`` raw bytes internally so credentials (such as URI
    userinfo ``scheme://user:pass@host``) straddling the final *capacity*-byte
    boundary are scrubbed in full context before the tail slice is applied.
    """

    __slots__ = ("_buf", "_capacity", "_retention_capacity")

    def __init__(self, capacity: int = _RING_BUFFER_CAPACITY) -> None:
        self._capacity = capacity
        self._retention_capacity = capacity * 2
        self._buf = bytearray()

    def append(self, chunk: bytes) -> None:
        if not chunk:
            return
        if len(chunk) >= self._retention_capacity:
            self._buf[:] = chunk[-self._retention_capacity :]
            return
        self._buf.extend(chunk)
        excess = len(self._buf) - self._retention_capacity
        if excess > 0:
            del self._buf[:excess]

    def tail_text(self) -> str:
        if not self._buf:
            return ""
        raw = bytes(self._buf).decode("utf-8", errors="replace")
        scrubbed = mask_credentials(raw)
        encoded = scrubbed.encode("utf-8")
        if len(encoded) <= self._capacity:
            return ScrubbedText(scrubbed)
        sliced = encoded[-self._capacity :]
        start = 0
        while start < len(sliced) and (sliced[start] & 0xC0) == 0x80:
            start += 1
        return ScrubbedText(sliced[start:].decode("utf-8", errors="replace"))

    def clear(self) -> None:
        self._buf.clear()


@dataclass(slots=True)
class _WorkerSlot:
    """Mutable lifecycle state for one process slot in :class:`IsolatedProcessPool`."""

    slot_id: int
    generation: int = 0
    state: _SlotState = "starting"
    proc: asyncio.subprocess.Process | None = None
    pgid: int | None = None
    reader: asyncio.StreamReader | None = None
    read_transport: asyncio.ReadTransport | None = None
    writer: asyncio.StreamWriter | None = None
    stdout_task: asyncio.Task[None] | None = None
    stderr_task: asyncio.Task[None] | None = None
    stderr_ring: _BoundedByteRing = field(default_factory=_BoundedByteRing)
    tasks_completed: int = 0
    consecutive_failures: int = 0
    last_signal_escalated: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass(slots=True)
class _AcquiredSlot:
    """Single-use ownership token for a pre-acquired isolated worker slot."""

    slot: _WorkerSlot
    claimed: bool = False
    released: bool = False


def verify_isolated_actors_resolvable(
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None,
) -> list[IsolatedActorSpec]:
    """Verify platform support and boot-time resolvability for all ``isolate=True`` actors.

    Returns an empty list when *actor_registry* has zero ``isolate=True`` actors
    (zero-cost gate). Refuses non-POSIX platforms loudly and verifies every
    isolated actor resolves via ``importlib.import_module(module)`` + ``qualname``
    to a matching :class:`~taskq.actor.ActorRef` and declaration fingerprint.
    """
    if not registry_has_isolated_actors(actor_registry):
        return []
    assert actor_registry is not None
    isolated_refs = [ref for ref in actor_registry.values() if ref.isolate]

    if os.name != "posix" or not hasattr(os, "killpg") or not hasattr(os, "pipe"):
        raise RuntimeError(
            "Isolated sync actors (@actor(isolate=True)) require a POSIX platform "
            "with process-group and pipe support; refusing to boot or silently "
            "degrade to in-process threads."
        )

    specs: list[IsolatedActorSpec] = []
    for ref in sorted(isolated_refs, key=lambda r: r.name):
        module_name = getattr(ref.fn, "__module__", "")
        qualname = getattr(ref.fn, "__qualname__", "")
        fp = actor_declaration_fingerprint(ref)
        resolve_isolated_actor_ref(
            name=ref.name,
            module_name=module_name if isinstance(module_name, str) else "",
            qualname=qualname if isinstance(qualname, str) else "",
            expected_fingerprint=fp,
        )
        specs.append(
            IsolatedActorSpec(
                name=ref.name,
                module=str(module_name),
                qualname=str(qualname),
                fingerprint=fp,
            )
        )
    return specs


def _signal_label_for_returncode(returncode: int | None, *, protocol_error: bool = False) -> str:
    """Normalize a child exit status into a low-cardinality metric/log signal label."""
    if protocol_error:
        return "protocol_error"
    if returncode is None:
        return "other"
    if returncode < 0:
        sig_num = -returncode
        try:
            return signal.Signals(sig_num).name
        except ValueError:
            return "other"
    if returncode > 0:
        return "exit_nonzero"
    return "other"


def _child_env() -> dict[str, str]:
    """Build subprocess environment ensuring the active checkout's ``src`` sits first."""
    env = dict(os.environ)
    existing = env.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p]
    if not parts or parts[0] != _PACKAGE_SRC_ROOT:
        parts = [_PACKAGE_SRC_ROOT, *[p for p in parts if p != _PACKAGE_SRC_ROOT]]
    env["PYTHONPATH"] = os.pathsep.join(parts)
    return env


def _extra_sys_path() -> list[str]:
    """Collect parent ``sys.path`` entries so test/app dynamic paths resolve in child."""
    seen: set[str] = set()
    entries: list[str] = []
    for entry in sys.path:
        if entry and entry not in seen:
            seen.add(entry)
            entries.append(entry)
    return entries


@dataclass(slots=True)
class _SendState:
    """Mutable per-invocation flag recording whether request bytes entered the pipe."""

    in_flight: bool = False


def _release_reaped_slot_handles(slot: _WorkerSlot) -> bool:
    """Release proc/pgid bookkeeping once *slot*'s process is absent or reaped.

    Live-process handles and watchdog PGID registrations are preserved until
    reaping is confirmed so a follow-up teardown or watchdog kill can still
    reach a surviving child process group.
    """
    proc = slot.proc
    if proc is not None and proc.returncode is None:
        return False
    pgid = slot.pgid
    if pgid is not None:
        unregister_isolated_pgid(pgid)
    slot.proc = None
    slot.pgid = None
    return True


def _slot_is_clean(slot: _WorkerSlot) -> bool:
    """Whether *slot* has no live child process, open pipe handles, or drain tasks."""
    return (
        slot.state == "closed"
        and slot.proc is None
        and slot.pgid is None
        and slot.writer is None
        and slot.read_transport is None
        and slot.reader is None
        and slot.stdout_task is None
        and slot.stderr_task is None
    )


def _slot_is_sendable(slot: _WorkerSlot) -> bool:
    """Whether *slot* has a live child process and an open request pipe."""
    return (
        slot.proc is not None
        and slot.proc.returncode is None
        and slot.writer is not None
        and not slot.writer.is_closing()
    )


async def _wait_for_child_exit(proc: asyncio.subprocess.Process) -> int:
    """Wait until *proc* has exited, even if a fork-only descendant holds pipes open.

    CPython < 3.13 (gh-119710) delays waking ``proc.wait()`` until stdout/stderr
    pipes close even though ``proc.returncode`` is populated immediately on
    child exit. Bounding each wait slice on 3.12 wakes immediately on normal
    exits and within 50 ms when a fork-only descendant retains pipe descriptors.
    """
    if sys.version_info >= (3, 13):
        return await proc.wait()
    wait_task: asyncio.Task[int] = asyncio.create_task(proc.wait())
    try:
        while proc.returncode is None:
            try:
                return await asyncio.wait_for(asyncio.shield(wait_task), timeout=0.05)
            except TimeoutError:
                continue
        return proc.returncode
    finally:
        await cancel_and_reap_tasks((wait_task,))


async def _await_or_child_exit[T](
    slot: _WorkerSlot,
    coro: Coroutine[Any, Any, T],
    *,
    action: str,
    drain_grace_secs: float = 0.0,
    error_cls: type[EOFError | BrokenPipeError] = EOFError,
) -> T:
    """Await *coro* while racing against ``slot.proc.wait()`` for child exit.

    A fork-without-exec descendant inside the child's process group inherits
    ``FD_CLOEXEC`` pipe descriptors and can keep the response pipe write end
    (or request pipe read end) open after the child dies, suppressing EOF
    indefinitely. Racing IPC waits against ``proc.wait()`` detects child exit
    promptly so the caller cancels the pending pipe operation and enters the
    bounded kill/reap/respawn path independently of pipe EOF.
    """
    proc = slot.proc
    if proc is None:
        return await coro
    if proc.returncode is not None:
        if drain_grace_secs > 0.0:
            try:
                return await asyncio.wait_for(coro, timeout=drain_grace_secs)
            except TimeoutError as exc:
                raise error_cls(
                    f"isolated slot {slot.slot_id} child exited "
                    f"(rc={proc.returncode}) before {action}"
                ) from exc
        coro.close()
        raise error_cls(
            f"isolated slot {slot.slot_id} child exited (rc={proc.returncode}) before {action}"
        )

    io_task: asyncio.Task[T] = asyncio.create_task(coro)
    wait_task: asyncio.Task[int] = asyncio.create_task(_wait_for_child_exit(proc))
    try:
        done, _ = await asyncio.wait(
            (io_task, wait_task),
            return_when=asyncio.FIRST_COMPLETED,
        )
        if io_task in done:
            return io_task.result()
        returncode = wait_task.result()
        if drain_grace_secs > 0.0:
            try:
                return await asyncio.wait_for(asyncio.shield(io_task), timeout=drain_grace_secs)
            except TimeoutError:
                pass
        raise error_cls(
            f"isolated slot {slot.slot_id} child exited (rc={returncode}) during {action}"
        )
    finally:
        await cancel_and_reap_tasks((io_task, wait_task))
        for task in (io_task, wait_task):
            if task.done() and not task.cancelled():
                task.exception()


async def _drain_stream(
    stream: asyncio.StreamReader | None,
    ring: _BoundedByteRing | None,
    *,
    slot_id: int,
    stream_name: Literal["stdout", "stderr"],
    accept_chunk: Callable[[], bool] | None = None,
) -> None:
    """Continuously drain a child stdout/stderr stream.

    ``stdout`` is drained with ``ring=None`` purely to prevent OS pipe-buffer
    backpressure from deadlocking a chatty child; ``stderr`` is retained in a
    bounded per-task ring buffer for crash diagnostics when *accept_chunk*
    permits retention (e.g. not while the slot is idle between tasks).
    """
    if stream is None:
        return
    try:
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                return
            if ring is not None and (accept_chunk is None or accept_chunk()):
                ring.append(chunk)
    except asyncio.CancelledError:
        raise
    except (BrokenPipeError, ConnectionResetError, EOFError):
        return
    except Exception as exc:
        if isinstance(exc, OSError) and exc.errno in _CLOSED_PIPE_ERRNOS:
            return
        logger.warning(
            "isolated-stream-drain-failed",
            slot_id=slot_id,
            stream=stream_name,
            error_type=type(exc).__name__,
            error=mask_credentials(str(exc)),
        )


def _close_fd_quiet(fd: int | None) -> None:
    if fd is None:
        return
    with contextlib.suppress(OSError):
        os.close(fd)


async def _close_slot_pipes(slot: _WorkerSlot, *, wait_budget: float | None = None) -> None:
    """Close parent pipe transports cleanly without leaking FDs."""
    budget = (
        _PIPE_CLOSE_WAIT_SECS if wait_budget is None else min(_PIPE_CLOSE_WAIT_SECS, wait_budget)
    )
    writer = slot.writer
    slot.writer = None
    if writer is not None:
        with contextlib.suppress(Exception):
            writer.close()
            if budget > 0.0:
                await asyncio.wait_for(writer.wait_closed(), timeout=budget)
    read_transport = slot.read_transport
    slot.read_transport = None
    slot.reader = None
    if read_transport is not None:
        with contextlib.suppress(Exception):
            read_transport.close()


async def _stop_drain_tasks(
    slot: _WorkerSlot,
    *,
    settle_stderr: bool = False,
    wait_budget: float | None = None,
) -> None:
    """Cancel and reap stdout/stderr drain tasks for *slot*."""
    tasks: list[asyncio.Task[None]] = []
    if settle_stderr and slot.stderr_task is not None and not slot.stderr_task.done():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                asyncio.shield(slot.stderr_task), timeout=_STDERR_FLUSH_WAIT_SECS
            )
    for task in (slot.stdout_task, slot.stderr_task):
        if task is not None:
            tasks.append(task)
    slot.stdout_task = None
    slot.stderr_task = None
    if not tasks:
        return
    if wait_budget is None:
        await cancel_and_reap_tasks(tasks)
        return
    for task in tasks:
        task.cancel()
    if wait_budget > 0.0:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(cancel_and_reap_tasks(tasks), timeout=wait_budget)


def _send_pgid_signal(pgid: int | None, sig: signal.Signals) -> None:
    """Send *sig* to process group *pgid*, ignoring already-exited groups."""
    if pgid is None:
        return
    killpg = getattr(os, "killpg", None)
    if killpg is None:
        return
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        killpg(pgid, sig)


def _validate_non_negative_finite_float(value: object, *, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _ProtocolViolationError("protocol_error", f"{field_name} must be a number")
    val = float(value)
    if not math.isfinite(val) or val < 0.0:
        raise _ProtocolViolationError(
            "protocol_error", f"{field_name} must be finite and >= 0, got {val!r}"
        )
    return val


class IsolatedProcessPool:
    """Pre-warmed per-slot process pool for ``@actor(isolate=True)`` sync actors."""

    def __init__(
        self,
        *,
        specs: list[IsolatedActorSpec],
        settings: WorkerSettings,
        rng: random.Random | None = None,
    ) -> None:
        self._specs = list(specs)
        self._settings = settings
        self._rng = rng
        self._pool_size = settings.resolved_isolate_pool_size
        self._max_tasks_per_child = settings.isolate_max_tasks_per_child
        self._max_memory_mb = settings.isolate_max_memory_mb
        self._startup_timeout = settings.isolate_startup_timeout
        self._kill_grace = settings.isolate_kill_grace
        self._max_header_frame_bytes = MAX_HEADER_FRAME_BYTES
        self._max_inbound_frame_bytes = MAX_INBOUND_FRAME_BYTES
        self._slots: list[_WorkerSlot] = [_WorkerSlot(slot_id=i) for i in range(self._pool_size)]
        self._idle_slots: asyncio.Queue[_WorkerSlot | None] = asyncio.Queue()
        self._background_tasks: set[asyncio.Task[None]] = set()
        self._closing = False
        self._closed = False
        self._opened = False
        self._close_lock = asyncio.Lock()
        self._close_deadline: float | None = None
        self._close_degraded_logged = False

    @property
    def closed(self) -> bool:
        return self._closed

    def _is_stopping(self) -> bool:
        return self._closing or self._closed

    def slot_pids(self) -> dict[int, int | None]:
        """Current PID per slot (observability and test inspection)."""
        return {
            slot.slot_id: (
                slot.proc.pid if slot.proc is not None and slot.proc.returncode is None else None
            )
            for slot in self._slots
        }

    def slot_generations(self) -> dict[int, int]:
        """Current generation counter per slot."""
        return {slot.slot_id: slot.generation for slot in self._slots}

    def slot_state_counts(self) -> Mapping[str, int]:
        """Low-cardinality slot counts by state for ``taskq.isolate.pool_slots``."""
        counts: dict[str, int] = {
            "idle": 0,
            "busy": 0,
            "starting": 0,
            "recycling": 0,
            "respawning": 0,
        }
        for slot in self._slots:
            if slot.state in counts:
                counts[slot.state] += 1
        return counts

    async def open(self) -> None:
        """Spawn and handshake all ``pool_size`` slots concurrently before claiming jobs."""
        if self._opened:
            return
        if self._is_stopping():
            raise RuntimeError("IsolatedProcessPool cannot be reopened after close()")
        self._opened = True
        set_isolate_pool_source(self)
        try:
            async with asyncio.TaskGroup() as tg:
                for slot in self._slots:
                    tg.create_task(self._spawn_and_enqueue_slot(slot))
        except BaseException:
            await self.close()
            raise
        logger.info(
            "isolated-pool-opened",
            pool_size=self._pool_size,
            actor_count=len(self._specs),
            actors=[spec.name for spec in self._specs],
            queues=list(self._settings.queues),
        )

    async def _spawn_and_enqueue_slot(self, slot: _WorkerSlot) -> None:
        async with slot.lock:
            try:
                await self._spawn_slot_locked(slot)
            except Exception as exc:
                self._log_spawn_failure(
                    "isolated-worker-spawn-failed",
                    slot,
                    exc,
                    log_fn=logger.warning,
                    generation=slot.generation,
                )
                raise
            slot.state = "idle"
            self._idle_slots.put_nowait(slot)

    @staticmethod
    def _log_spawn_failure(
        event: str,
        slot: _WorkerSlot,
        exc: Exception,
        *,
        log_fn: Callable[..., Any],
        **extra: object,
    ) -> None:
        if isinstance(exc, _ChildInitError):
            error_class = exc.error_class
            error_message: str = mask_credentials(str(exc))
            error_traceback: str = exc.error_traceback
        else:
            parts = safe_exception_parts(exc)
            error_class = type(exc).__name__
            error_message = (
                parts["exception.message"] if parts is not None else mask_credentials(str(exc))
            )
            error_traceback = parts["exception.stacktrace"] if parts is not None else ""
        log_fn(
            event,
            slot_id=slot.slot_id,
            error_class=error_class,
            error_message=error_message,
            error_traceback=error_traceback,
            stderr_tail=slot.stderr_ring.tail_text(),
            **extra,
        )

    async def _spawn_slot_locked(self, slot: _WorkerSlot) -> None:
        """Spawn a new child generation for *slot* and complete ``init``/``ready`` handshake."""
        if self._is_stopping():
            raise IsolatedPoolUnavailableError("isolated process pool is closed")
        slot.generation += 1
        generation = slot.generation
        slot.tasks_completed = 0
        slot.stderr_ring.clear()
        slot.state = "starting"

        req_rfd: int | None = None
        req_wfd: int | None = None
        resp_rfd: int | None = None
        resp_wfd: int | None = None
        proc: asyncio.subprocess.Process | None = None

        try:
            req_rfd, req_wfd = os.pipe()
            resp_rfd, resp_wfd = os.pipe()

            cmd = [
                sys.executable,
                "-m",
                "taskq.worker._isolate_child",
                "--req-fd",
                str(req_rfd),
                "--resp-fd",
                str(resp_wfd),
                "--parent-pid",
                str(os.getpid()),
                "--slot-id",
                str(slot.slot_id),
                "--generation",
                str(generation),
            ]
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
                pass_fds=(req_rfd, resp_wfd),
                env=_child_env(),
            )
            # Parent closes child-owned pipe ends immediately after exec.
            _close_fd_quiet(req_rfd)
            req_rfd = None
            _close_fd_quiet(resp_wfd)
            resp_wfd = None

            loop = asyncio.get_running_loop()
            reader = asyncio.StreamReader(loop=loop)
            read_protocol = asyncio.StreamReaderProtocol(reader, loop=loop)
            resp_file = os.fdopen(resp_rfd, "rb", buffering=0)
            resp_rfd = None  # owned by resp_file / read_transport
            try:
                read_transport, _ = await loop.connect_read_pipe(lambda: read_protocol, resp_file)
            except BaseException:
                with contextlib.suppress(OSError):
                    resp_file.close()
                raise

            write_protocol = asyncio.StreamReaderProtocol(
                asyncio.StreamReader(loop=loop), loop=loop
            )
            req_file = os.fdopen(req_wfd, "wb", buffering=0)
            req_wfd = None  # owned by req_file / write_transport
            try:
                write_transport, _ = await loop.connect_write_pipe(lambda: write_protocol, req_file)
            except BaseException:
                with contextlib.suppress(OSError):
                    req_file.close()
                with contextlib.suppress(Exception):
                    read_transport.close()
                raise
            writer = asyncio.StreamWriter(write_transport, write_protocol, None, loop)

            slot.proc = proc
            slot.pgid = proc.pid
            register_isolated_pgid(proc.pid)
            slot.reader = reader
            slot.read_transport = read_transport
            slot.writer = writer
            slot.stdout_task = asyncio.create_task(
                _drain_stream(proc.stdout, None, slot_id=slot.slot_id, stream_name="stdout"),
                name=f"isolate-stdout-{slot.slot_id}-{generation}",
            )
            slot.stderr_task = asyncio.create_task(
                _drain_stream(
                    proc.stderr,
                    slot.stderr_ring,
                    slot_id=slot.slot_id,
                    stream_name="stderr",
                    accept_chunk=lambda s=slot: s.state != "idle",
                ),
                name=f"isolate-stderr-{slot.slot_id}-{generation}",
            )

            request_id = str(new_uuid())
            preload_modules = sorted({spec.module for spec in self._specs})
            init_payload: dict[str, object] = {
                "op": "init",
                "slot_id": slot.slot_id,
                "generation": generation,
                "request_id": request_id,
                "preload_modules": preload_modules,
                "actors": [
                    {
                        "name": spec.name,
                        "module": spec.module,
                        "qualname": spec.qualname,
                        "fingerprint": spec.fingerprint,
                    }
                    for spec in self._specs
                ],
                "extra_sys_path": _extra_sys_path(),
                "log_level": self._settings.log_level,
                "log_format": self._settings.log_format,
                "log_events_level": self._settings.log_events_level,
                "exception_redaction_enabled": self._settings.exception_redaction_enabled,
                "exception_message_max_chars": self._settings.exception_message_max_chars,
            }
            try:
                await asyncio.wait_for(
                    self._handshake_locked(slot, init_payload, request_id=request_id),
                    timeout=self._startup_timeout,
                )
            except TimeoutError as exc:
                raise TimeoutError(
                    f"isolated worker slot {slot.slot_id} handshake timed out after "
                    f"{self._startup_timeout:g}s"
                ) from exc
            slot.consecutive_failures = 0
        except BaseException:
            _close_fd_quiet(req_rfd)
            _close_fd_quiet(req_wfd)
            _close_fd_quiet(resp_rfd)
            _close_fd_quiet(resp_wfd)
            if slot.proc is not None:
                await self._terminate_slot_locked(slot, grace=0.0, settle_stderr=True)
            elif proc is not None:
                _send_pgid_signal(proc.pid, signal.SIGKILL)
                with contextlib.suppress(Exception):
                    await proc.wait()
            raise

    async def _handshake_locked(
        self,
        slot: _WorkerSlot,
        init_payload: dict[str, object],
        *,
        request_id: str,
    ) -> None:
        await self._write_frame(slot, init_payload)
        msg, _ = await self._read_frame(slot)
        op = msg.get("op")
        if op == "init_error":
            err_cls_raw = msg.get("error_class", "RuntimeError")
            err_msg_raw = msg.get("error_message", "child initialization failed")
            err_tb_raw = msg.get("error_traceback", "")
            err_cls = (
                err_cls_raw if isinstance(err_cls_raw, str) and err_cls_raw else "RuntimeError"
            )
            err_msg = err_msg_raw if isinstance(err_msg_raw, str) else str(err_msg_raw)
            err_tb = err_tb_raw if isinstance(err_tb_raw, str) else ""
            raise _ChildInitError(
                f"isolated worker slot {slot.slot_id} init failed ({err_cls}): {err_msg}",
                error_class=err_cls,
                error_message=err_msg,
                error_traceback=err_tb,
            )
        if op != "ready":
            raise RuntimeError(f"isolated worker slot {slot.slot_id} expected 'ready', got {op!r}")
        if (
            not is_exact_int(msg.get("slot_id"), slot.slot_id)
            or not is_exact_int(msg.get("generation"), slot.generation)
            or msg.get("request_id") != request_id
        ):
            raise RuntimeError(
                f"isolated worker slot {slot.slot_id} ready handshake fence mismatch"
            )
        expected_pid = slot.proc.pid if slot.proc is not None else None
        if expected_pid is not None and not is_exact_int(msg.get("pid"), expected_pid):
            raise RuntimeError(
                f"isolated worker slot {slot.slot_id} pid mismatch: "
                f"expected {expected_pid}, got {msg.get('pid')!r}"
            )

    async def _write_frame(
        self,
        slot: _WorkerSlot,
        payload: dict[str, object],
        *,
        attachment: bytes | None = None,
        send_state: _SendState | None = None,
    ) -> None:
        body = _json_dumps(payload)
        attachment_len = len(attachment) if attachment is not None else 0
        total_bytes = len(body) + attachment_len
        if total_bytes > self._max_inbound_frame_bytes:
            actor_raw = payload.get("actor")
            raise IsolatedPayloadTooLargeError(
                f"isolated IPC request frame ({total_bytes} bytes) exceeds "
                f"{self._max_inbound_frame_bytes} byte cap",
                actor=actor_raw if isinstance(actor_raw, str) else None,
                actual_bytes=total_bytes,
                limit_bytes=self._max_inbound_frame_bytes,
            )
        writer = slot.writer
        if writer is None or writer.is_closing():
            raise BrokenPipeError(f"isolated slot {slot.slot_id} request pipe is closed")
        # Mark in_flight BEFORE bytes enter the write transport so cancellation
        # while paused in drain() treats the request as potentially delivered.
        if send_state is not None:
            send_state.in_flight = True
        writer.write(FRAME_HEADER_STRUCT.pack(len(body)) + body)
        if attachment:
            writer.write(attachment)
        await _await_or_child_exit(
            slot,
            writer.drain(),
            action="write_drain",
            error_cls=BrokenPipeError,
        )

    async def _read_frame_raw(
        self,
        slot: _WorkerSlot,
        *,
        max_result_bytes: int | None = None,
    ) -> tuple[dict[str, object], bytes | None]:
        reader = slot.reader
        if reader is None:
            raise EOFError(f"isolated slot {slot.slot_id} response pipe is closed")
        header = await reader.readexactly(FRAME_HEADER_STRUCT.size)
        (frame_len,) = FRAME_HEADER_STRUCT.unpack(header)
        if frame_len == 0 or frame_len > self._max_header_frame_bytes:
            raise _ProtocolViolationError(
                "frame_too_large",
                f"inbound header frame size {frame_len} exceeds cap {self._max_header_frame_bytes}",
            )
        body = await reader.readexactly(frame_len)
        try:
            parsed: object = _json_loads(body)
        except Exception as exc:
            raise _ProtocolViolationError("protocol_error", f"malformed JSON frame: {exc}") from exc
        if not isinstance(parsed, dict):
            raise _ProtocolViolationError(
                "protocol_error",
                f"response frame must be a JSON object, got {type(parsed).__name__}",
            )
        msg = cast("dict[str, object]", parsed)
        result_bytes: bytes | None = None
        if msg.get("op") == "ok":
            raw_len = msg.get("result_len")
            if raw_len is not None:
                if isinstance(raw_len, bool) or not isinstance(raw_len, int) or raw_len < 0:
                    raise _ProtocolViolationError(
                        "protocol_error",
                        f"result_len must be non-negative int or null, got {raw_len!r}",
                    )
                cap = (
                    max_result_bytes
                    if max_result_bytes is not None
                    else self._settings.result_max_bytes
                )
                if raw_len > cap:
                    raise _ProtocolViolationError(
                        "frame_too_large",
                        f"inbound result attachment size {raw_len} exceeds cap {cap}",
                    )
                result_bytes = await reader.readexactly(raw_len) if raw_len > 0 else b""
        return msg, result_bytes

    async def _read_frame(
        self,
        slot: _WorkerSlot,
        *,
        max_result_bytes: int | None = None,
    ) -> tuple[dict[str, object], bytes | None]:
        return await _await_or_child_exit(
            slot,
            self._read_frame_raw(slot, max_result_bytes=max_result_bytes),
            action="read_frame",
            drain_grace_secs=_EXIT_READ_DRAIN_GRACE_SECS,
        )

    async def _terminate_slot_locked(
        self,
        slot: _WorkerSlot,
        *,
        grace: float | None = None,
        eof_first: bool = False,
        settle_stderr: bool = False,
    ) -> int | None:
        """Single owner for terminating and reaping *slot* (proc, pipes, tasks, pgid).

        Enforces one bounded total *grace* budget across optional EOF wait and
        ``SIGTERM`` escalation before sending ``SIGKILL`` and reaping the child.
        Always signals the process group with ``SIGKILL`` once the child exits so
        any fork-only or exec'd descendant lingering in ``pgid`` is terminated.
        """
        effective_grace = self._kill_grace if grace is None else max(0.0, grace)
        proc = slot.proc
        pgid = slot.pgid
        returncode: int | None = None
        slot.last_signal_escalated = False
        try:
            await _close_slot_pipes(slot)
            if proc is not None:
                if proc.returncode is not None:
                    returncode = proc.returncode
                    _send_pgid_signal(pgid, signal.SIGKILL)
                elif effective_grace <= 0.0:
                    slot.last_signal_escalated = True
                    _send_pgid_signal(pgid, signal.SIGKILL)
                    returncode = await proc.wait()
                else:
                    deadline = time.monotonic() + effective_grace
                    if eof_first:
                        eof_wait = min(_EOF_GRACE_SLICE_SECS, effective_grace)
                        try:
                            returncode = await asyncio.wait_for(proc.wait(), timeout=eof_wait)
                        except TimeoutError:
                            returncode = None
                    if returncode is None:
                        remaining = max(0.0, deadline - time.monotonic())
                        if remaining > 0.0:
                            _send_pgid_signal(pgid, signal.SIGTERM)
                            try:
                                returncode = await asyncio.wait_for(proc.wait(), timeout=remaining)
                            except TimeoutError:
                                slot.last_signal_escalated = True
                                _send_pgid_signal(pgid, signal.SIGKILL)
                                returncode = await proc.wait()
                        else:
                            slot.last_signal_escalated = True
                            _send_pgid_signal(pgid, signal.SIGKILL)
                            returncode = await proc.wait()
                    _send_pgid_signal(pgid, signal.SIGKILL)
        except BaseException:
            if proc is not None and proc.returncode is None:
                _send_pgid_signal(pgid, signal.SIGKILL)
            raise
        finally:
            if _release_reaped_slot_handles(slot):
                await _stop_drain_tasks(slot, settle_stderr=settle_stderr)
        return returncode

    def _track_background(self, task: asyncio.Task[None]) -> None:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        task.add_done_callback(_log_detached_failure)

    def _schedule_respawn(self, slot: _WorkerSlot, *, with_backoff: bool) -> None:
        if self._is_stopping():
            slot.state = "closed"
            return
        slot.state = "respawning"
        task = asyncio.create_task(
            self._respawn_loop(slot, with_backoff=with_backoff),
            name=f"isolate-respawn-slot-{slot.slot_id}",
        )
        self._track_background(task)

    def _respawn_delay_seconds(self, consecutive_failures: int) -> float:
        """Compute bounded jittered exponential backoff for slot respawns."""
        exponent = min(max(consecutive_failures - 1, 0), 30)
        raw = min(
            _RESPAWN_BACKOFF_INITIAL_SECS * (2.0**exponent),
            _RESPAWN_BACKOFF_MAX_SECS,
        )
        return apply_jitter(
            timedelta(seconds=raw),
            _RESPAWN_BACKOFF_JITTER,
            rng=self._rng,
        ).total_seconds()

    async def _respawn_loop(self, slot: _WorkerSlot, *, with_backoff: bool) -> None:
        """Respawn *slot* with bounded jittered exponential backoff until healthy or closed."""
        while not self._is_stopping():
            if with_backoff and slot.consecutive_failures > 0:
                delay = self._respawn_delay_seconds(slot.consecutive_failures)
                await asyncio.sleep(delay)
            if self._is_stopping():
                slot.state = "closed"
                return
            try:
                async with slot.lock:
                    if self._is_stopping():
                        slot.state = "closed"
                        return
                    # Always reap any prior generation, pipes, tasks, and pgid
                    # before spawning a replacement so nothing can be overwritten.
                    await self._terminate_slot_locked(slot, grace=0.0)
                    await self._spawn_slot_locked(slot)
                    slot.state = "idle"
                    self._idle_slots.put_nowait(slot)
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                slot.consecutive_failures += 1
                with_backoff = True
                log_fn = (
                    logger.error
                    if slot.consecutive_failures >= _RESPAWN_ERROR_ESCALATION_THRESHOLD
                    else logger.warning
                )
                self._log_spawn_failure(
                    "isolated-worker-respawn-failed",
                    slot,
                    exc,
                    log_fn=log_fn,
                    consecutive_failures=slot.consecutive_failures,
                )

    def _schedule_recycle(self, slot: _WorkerSlot, *, reason: IsolateRecycleReason) -> None:
        if self._is_stopping():
            slot.state = "closed"
            return
        slot.state = "recycling"
        task = asyncio.create_task(
            self._recycle_slot(slot, reason=reason),
            name=f"isolate-recycle-slot-{slot.slot_id}",
        )
        self._track_background(task)

    async def _recycle_slot(self, slot: _WorkerSlot, *, reason: IsolateRecycleReason) -> None:
        """Gracefully close *slot* within one ``isolate_kill_grace`` budget and respawn."""
        try:
            async with slot.lock:
                await self._terminate_slot_locked(slot, grace=self._kill_grace, eof_first=True)
                if self._is_stopping():
                    slot.state = "closed"
                    return
                await self._spawn_slot_locked(slot)
                slot.state = "idle"
                self._idle_slots.put_nowait(slot)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            slot.consecutive_failures += 1
            self._log_spawn_failure(
                "isolated-worker-recycle-respawn-failed",
                slot,
                exc,
                log_fn=logger.warning,
                reason=reason,
            )
            self._schedule_respawn(slot, with_backoff=True)

    async def _acquire_slot(self) -> _WorkerSlot:
        """Acquire an idle slot within one bounded deadline, recording wait latency."""
        if self._is_stopping():
            raise IsolatedPoolUnavailableError("isolated process pool is closed")
        t0 = time.monotonic()
        deadline = t0 + self._startup_timeout

        def _raise_acquire_timeout(cause: TimeoutError | None = None) -> NoReturn:
            elapsed = time.monotonic() - t0
            record_isolate_slot_wait(elapsed)
            slot_states = dict(self.slot_state_counts())
            saturated = (
                not self._is_stopping()
                and slot_states["starting"] == 0
                and slot_states["respawning"] == 0
                and (slot_states["busy"] > 0 or slot_states["recycling"] > 0)
            )
            logger.warning(
                "isolated-slot-acquire-timeout",
                wait_seconds=round(elapsed, 3),
                timeout=self._startup_timeout,
                reason="saturated" if saturated else "unavailable",
                slot_states=slot_states,
            )
            err: RuntimeError
            if saturated:
                err = IsolatedPoolSaturatedError(
                    f"all {self._pool_size} isolated worker slot(s) remained busy for "
                    f"{self._startup_timeout}s"
                )
            else:
                err = IsolatedPoolUnavailableError(
                    f"no healthy isolated worker slot became available within "
                    f"{self._startup_timeout}s"
                )
            if cause is not None:
                raise err from cause
            raise err

        while True:
            if self._is_stopping():
                record_isolate_slot_wait(time.monotonic() - t0)
                raise IsolatedPoolUnavailableError("isolated process pool is closed")
            if not self._idle_slots.empty():
                slot = self._idle_slots.get_nowait()
                if slot is None or self._is_stopping():
                    record_isolate_slot_wait(time.monotonic() - t0)
                    raise IsolatedPoolUnavailableError("isolated process pool is closed")
                slot.state = "busy"
                record_isolate_slot_wait(time.monotonic() - t0)
                return slot
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                _raise_acquire_timeout()
            try:
                slot = await asyncio.wait_for(self._idle_slots.get(), timeout=remaining)
            except TimeoutError as exc:
                _raise_acquire_timeout(exc)
            if slot is None or self._is_stopping():
                record_isolate_slot_wait(time.monotonic() - t0)
                raise IsolatedPoolUnavailableError("isolated process pool is closed")
            slot.state = "busy"
            record_isolate_slot_wait(time.monotonic() - t0)
            return slot

    async def _kill_and_reap_cancelled_slot(
        self,
        slot: _WorkerSlot,
        *,
        job_id: UUID | None = None,
        actor_name: str | None = None,
        reason: str = "cancelled",
    ) -> None:
        """Bounded kill-and-reap for a cancelled/timed-out slot, then async respawn."""
        async with slot.lock:
            pid_before = slot.proc.pid if slot.proc is not None else None
            generation_before = slot.generation
            returncode = await self._terminate_slot_locked(
                slot,
                grace=self._kill_grace,
                eof_first=False,
                settle_stderr=True,
            )
            stderr_tail = slot.stderr_ring.tail_text()
            signal_escalated = slot.last_signal_escalated
        logger.warning(
            "isolate-slot-killed",
            slot_id=slot.slot_id,
            pid=pid_before,
            generation=generation_before,
            returncode=returncode,
            reason=reason,
            signal_escalated=signal_escalated,
            job_id=str(job_id) if job_id is not None else None,
            actor=actor_name,
            stderr_tail=stderr_tail,
        )
        self._schedule_respawn(slot, with_backoff=False)

    @contextlib.asynccontextmanager
    async def acquire_slot_for_execution(
        self,
        *,
        job_id: UUID,
        actor_name: str,
    ) -> AsyncGenerator[_AcquiredSlot, None]:
        """Acquire a ready slot before the caller's ``start_to_close`` timer begins.

        Waits for an idle slot (bounded by ``isolate_startup_timeout``) and
        recovers a dead idle child before yielding a single-use
        :class:`_AcquiredSlot` handle. If execution exits or is cancelled before
        :meth:`execute` claims the handle, the slot is returned to the pool (or
        scheduled for respawn) deterministically in ``finally``.
        """
        slot = await self._acquire_slot()
        lease = _AcquiredSlot(slot=slot)
        try:
            if not _slot_is_sendable(slot):
                try:
                    await self._recover_presend_slot_once(
                        slot,
                        job_id=job_id,
                        actor_name=actor_name,
                        reason="dead_before_send",
                        send_state=_SendState(),
                    )
                except IsolatedPoolUnavailableError:
                    lease.claimed = True
                    raise
            yield lease
        finally:
            if not lease.claimed:
                lease.released = True
                self._release_unstarted_slot(slot)

    def _release_unstarted_slot(self, slot: _WorkerSlot) -> None:
        """Return an untouched live slot to idle, or schedule respawn if unhealthy."""
        if not self._is_stopping() and _slot_is_sendable(slot):
            slot.stderr_ring.clear()
            slot.state = "idle"
            self._idle_slots.put_nowait(slot)
        else:
            self._schedule_respawn(slot, with_backoff=False)

    async def _reap_and_report_presend_death_locked(
        self,
        slot: _WorkerSlot,
        *,
        job_id: UUID,
        actor_name: str,
        reason: str,
    ) -> None:
        """Reap a child that died before/during send and emit truthful crash signals."""
        pid_before = slot.proc.pid if slot.proc is not None else None
        returncode = await self._terminate_slot_locked(slot, grace=0.0, settle_stderr=True)
        stderr_tail = slot.stderr_ring.tail_text()
        signal_label = _signal_label_for_returncode(returncode)
        logger.error(
            "isolated-worker-crashed",
            slot_id=slot.slot_id,
            pid=pid_before,
            returncode=returncode,
            signal=signal_label,
            job_id=str(job_id),
            actor=actor_name,
            reason=reason,
            stderr_tail=stderr_tail,
        )
        record_isolate_process_crash(signal=signal_label)

    async def _fail_presend_slot(
        self,
        slot: _WorkerSlot,
        *,
        job_id: UUID,
        actor_name: str,
        reason: str,
        message: str,
        reap: bool = True,
        cause: Exception | None = None,
    ) -> NoReturn:
        """Reap (when needed), account for consecutive failure, schedule respawn, and raise."""
        if reap:
            async with slot.lock:
                await self._reap_and_report_presend_death_locked(
                    slot,
                    job_id=job_id,
                    actor_name=actor_name,
                    reason=reason,
                )
        slot.consecutive_failures += 1
        self._schedule_respawn(slot, with_backoff=True)
        err = IsolatedPoolUnavailableError(message)
        if cause is not None:
            raise err from cause
        raise err

    async def _recover_presend_slot_once(
        self,
        slot: _WorkerSlot,
        *,
        job_id: UUID,
        actor_name: str,
        reason: str,
        send_state: _SendState,
    ) -> None:
        """Reap a dead pre-send slot and respawn one replacement before sending ``exec``."""
        try:
            async with slot.lock:
                await self._reap_and_report_presend_death_locked(
                    slot,
                    job_id=job_id,
                    actor_name=actor_name,
                    reason=reason,
                )
                # Pre-delivery invariant: the prior child never received the
                # request, so clear in_flight before spawning; a cancellation
                # landing during or after spawn treats the slot as unstarted
                # rather than killing a clean replacement child.
                send_state.in_flight = False
                await self._spawn_slot_locked(slot)
                slot.state = "busy"
        except Exception as exc:
            self._log_spawn_failure(
                "isolated-worker-spawn-failed",
                slot,
                exc,
                log_fn=logger.warning,
                generation=slot.generation,
            )
            await self._fail_presend_slot(
                slot,
                job_id=job_id,
                actor_name=actor_name,
                reason=reason,
                message=f"isolated worker slot {slot.slot_id} could not respawn before send: {exc}",
                reap=False,
                cause=exc,
            )

    async def _prepare_slot_and_send(
        self,
        slot: _WorkerSlot,
        *,
        actor_name: str,
        job_id: UUID,
        attempt: int,
        payload_bytes: bytes,
        result_max_bytes: int,
        send_state: _SendState,
    ) -> str:
        """Ensure *slot* is alive and send the ``exec`` frame (pre-send recovery once)."""
        for attempt_send in range(2):
            if not _slot_is_sendable(slot):
                if attempt_send > 0:
                    await self._fail_presend_slot(
                        slot,
                        job_id=job_id,
                        actor_name=actor_name,
                        reason="dead_before_send",
                        message=f"isolated worker slot {slot.slot_id} failed pre-send recovery",
                    )
                await self._recover_presend_slot_once(
                    slot,
                    job_id=job_id,
                    actor_name=actor_name,
                    reason="dead_before_send",
                    send_state=send_state,
                )

            request_id = str(new_uuid())
            exec_msg: dict[str, object] = {
                "op": "exec",
                "slot_id": slot.slot_id,
                "generation": slot.generation,
                "request_id": request_id,
                "actor": actor_name,
                "job_id": str(job_id),
                "attempt": attempt,
                "payload_len": len(payload_bytes),
                "result_max_bytes": result_max_bytes,
            }
            # Clear prior task stderr so any crash diagnostic reflects only this task.
            slot.stderr_ring.clear()
            try:
                await self._write_frame(
                    slot,
                    exec_msg,
                    attachment=payload_bytes,
                    send_state=send_state,
                )
                return request_id
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                if attempt_send == 0:
                    # Pipe broke before the child received the request: reap & respawn once.
                    await self._recover_presend_slot_once(
                        slot,
                        job_id=job_id,
                        actor_name=actor_name,
                        reason="write_failed",
                        send_state=send_state,
                    )
                    continue
                await self._fail_presend_slot(
                    slot,
                    job_id=job_id,
                    actor_name=actor_name,
                    reason="write_failed",
                    message=f"isolated worker slot {slot.slot_id} failed to write exec frame: {exc}",
                    cause=exc,
                )
        raise AssertionError("unreachable")

    def _finish_healthy_slot(self, slot: _WorkerSlot, *, rss_bytes: int | None) -> None:
        """Increment completed count and either recycle asynchronously or return to idle."""
        slot.tasks_completed += 1
        if self._is_stopping():
            slot.state = "closed"
            return
        recycle_reason: IsolateRecycleReason | None = None
        if (
            self._max_tasks_per_child is not None
            and slot.tasks_completed >= self._max_tasks_per_child
        ):
            recycle_reason = "max_tasks"
        elif (
            self._max_memory_mb is not None
            and rss_bytes is not None
            and rss_bytes > self._max_memory_mb * 1024 * 1024
        ):
            recycle_reason = "max_memory"

        if recycle_reason is not None:
            record_isolate_process_recycle(reason=recycle_reason)
            logger.info(
                "isolated-worker-recycling",
                slot_id=slot.slot_id,
                pid=slot.proc.pid if slot.proc is not None else None,
                reason=recycle_reason,
                tasks_completed=slot.tasks_completed,
                rss_bytes=rss_bytes,
            )
            self._schedule_recycle(slot, reason=recycle_reason)
            return

        slot.stderr_ring.clear()
        slot.state = "idle"
        self._idle_slots.put_nowait(slot)

    async def execute(
        self,
        *,
        actor_name: str,
        job_id: UUID,
        attempt: int,
        payload_json: bytes | str,
        result_max_bytes: int,
        result_adapter: TypeAdapter[Any] | None = None,
        on_reap_task: Callable[[asyncio.Task[object]], None] | None = None,
        _lease: _AcquiredSlot | None = None,
    ) -> _PreEncodedResult:
        """Run one isolated sync actor invocation on an available worker slot.

        Returns :class:`_PreEncodedResult` on success, raises reconstructed
        ``Snooze`` / ``RetryAfter`` / ``ReservationUnavailable`` on control-flow
        signals, raises raw ``asyncio.CancelledError`` if the actor raised it,
        raises :class:`~taskq.exceptions.IsolatedActorError` on actor
        exceptions, raises :class:`~taskq.exceptions.IsolatedPayloadTooLargeError`
        if the encoded request frame exceeds the shared inbound cap before
        writing to the child pipe, raises
        :class:`~taskq.exceptions.IsolatedResultValidationError`
        if parent-side ``result_adapter`` validation rejects a healthy child's
        result, raises :class:`~taskq.exceptions.IsolatedProcessCrashedError`
        on mid-flight process crashes or protocol violations, raises
        :class:`IsolatedPoolSaturatedError` when all healthy slots stay busy
        past the slot-acquire deadline, and raises
        :class:`IsolatedPoolUnavailableError` on unrecoverable pre-send failures.
        """
        if _lease is not None:
            if _lease.released or _lease.claimed:
                raise IsolatedPoolUnavailableError("isolated slot lease is no longer active")
            _lease.claimed = True
            slot = _lease.slot
        else:
            slot = await self._acquire_slot()
        payload_bytes = (
            payload_json.encode("utf-8") if isinstance(payload_json, str) else payload_json
        )
        send_state = _SendState()
        slot_settled = False
        try:
            request_id = await self._prepare_slot_and_send(
                slot,
                actor_name=actor_name,
                job_id=job_id,
                attempt=attempt,
                payload_bytes=payload_bytes,
                result_max_bytes=result_max_bytes,
                send_state=send_state,
            )
            msg, result_bytes = await self._read_frame(
                slot,
                max_result_bytes=result_max_bytes,
            )
            # Strict (slot_id, generation, request_id) fencing.
            if (
                not is_exact_int(msg.get("slot_id"), slot.slot_id)
                or not is_exact_int(msg.get("generation"), slot.generation)
                or msg.get("request_id") != request_id
            ):
                raise _ProtocolViolationError(
                    "fence_mismatch",
                    f"response fence mismatch: expected ({slot.slot_id}, {slot.generation}, "
                    f"{request_id}), got ({msg.get('slot_id')!r}, {msg.get('generation')!r}, "
                    f"{msg.get('request_id')!r})",
                )
            parsed_outcome = self._parse_response_frame(msg, result_bytes=result_bytes)
            rss_raw = msg.get("rss_bytes")
            rss_bytes = (
                rss_raw if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
            )
            self._finish_healthy_slot(slot, rss_bytes=rss_bytes)
            slot_settled = True
        except asyncio.CancelledError:
            if send_state.in_flight:
                reap_task: asyncio.Task[object] = asyncio.create_task(
                    self._kill_and_reap_cancelled_slot(
                        slot,
                        job_id=job_id,
                        actor_name=actor_name,
                        reason="cancelled",
                    ),
                    name=f"isolate-reap-slot-{slot.slot_id}",
                )
                reap_task.add_done_callback(_log_detached_failure)
                slot_settled = True
                if on_reap_task is not None:
                    on_reap_task(reap_task)
                await asyncio.shield(reap_task)
            else:
                self._release_unstarted_slot(slot)
                slot_settled = True
            raise
        except IsolatedPoolUnavailableError:
            # _prepare_slot_and_send already scheduled respawn before raising.
            slot_settled = True
            raise
        except (
            asyncio.IncompleteReadError,
            EOFError,
            ConnectionResetError,
            BrokenPipeError,
            OSError,
            _ProtocolViolationError,
        ) as exc:
            is_proto = isinstance(exc, _ProtocolViolationError)
            pid_before = slot.proc.pid if slot.proc is not None else None
            crash_grace = (
                0.0 if is_proto else min(1.0, max(_EOF_GRACE_SLICE_SECS, self._kill_grace))
            )
            async with slot.lock:
                returncode = await self._terminate_slot_locked(
                    slot,
                    grace=crash_grace,
                    eof_first=not is_proto,
                    settle_stderr=True,
                )
                stderr_tail = slot.stderr_ring.tail_text()
            signal_label = _signal_label_for_returncode(returncode, protocol_error=is_proto)
            reason = exc.reason if isinstance(exc, _ProtocolViolationError) else "crashed"
            detail = exc.detail if isinstance(exc, _ProtocolViolationError) else str(exc)
            slot.consecutive_failures += 1
            logger.error(
                "isolated-worker-crashed",
                slot_id=slot.slot_id,
                pid=pid_before,
                returncode=returncode,
                signal=signal_label,
                job_id=str(job_id),
                actor=actor_name,
                reason=reason,
                stderr_tail=stderr_tail,
            )
            record_isolate_process_crash(signal=signal_label)
            self._schedule_respawn(slot, with_backoff=True)
            slot_settled = True
            raise IsolatedProcessCrashedError(
                slot_id=slot.slot_id,
                pid=pid_before,
                returncode=returncode,
                signal_name=signal_label if signal_label not in ("exit_nonzero", "other") else None,
                stderr_tail=stderr_tail,
                reason=reason,
                detail=detail,
            ) from exc
        finally:
            if not slot_settled:
                if send_state.in_flight:
                    self._schedule_respawn(slot, with_backoff=False)
                else:
                    self._release_unstarted_slot(slot)

        if isinstance(parsed_outcome, BaseException):
            raise parsed_outcome

        if parsed_outcome.result_bytes is not None and result_adapter is not None:
            try:
                typed_result: object = result_adapter.validate_json(parsed_outcome.result_bytes)
            except ValidationError as exc:
                errs: list[dict[str, object]] = exc.errors(  # type: ignore[assignment]  # Why: pydantic ErrorDetails TypedDicts are valid dicts at runtime.
                    include_url=False, include_input=False
                )
                raise IsolatedResultValidationError(
                    f"Result validation failed for isolated actor {actor_name!r}: {exc.title}",
                    actor=actor_name,
                    validation_errors=errs,
                ) from exc
            return _PreEncodedResult(
                result_bytes=parsed_outcome.result_bytes,
                typed_result=typed_result,
            )
        return parsed_outcome

    def _emit_classifier_warning(self, warning_obj: object) -> None:
        """Validate and emit one child retry-classifier warning on the parent logger."""
        if not isinstance(warning_obj, dict):
            raise _ProtocolViolationError("protocol_error", "classifier_warning entry must be dict")
        warning = cast("dict[str, object]", warning_obj)
        event = warning.get("event")
        extra_fields: dict[str, object] = {}
        if "classifier_index" in warning and warning["classifier_index"] is not None:
            raw_idx = warning["classifier_index"]
            if isinstance(raw_idx, bool) or not isinstance(raw_idx, int) or raw_idx < 0:
                raise _ProtocolViolationError(
                    "protocol_error", "classifier_warning classifier_index must be non-negative int"
                )
            extra_fields["classifier_index"] = raw_idx
        retry_log: structlog.stdlib.BoundLogger = get_logger("taskq.retry")
        if event == "retry-classifier-hook-failed":
            err_text = warning.get("error")
            if not isinstance(err_text, str):
                raise _ProtocolViolationError(
                    "protocol_error", "classifier_warning error must be str"
                )
            retry_log.warning(
                "retry-classifier-hook-failed",
                hook="retry_classifier",
                error=err_text,
                **extra_fields,
            )
            return
        if event == "retry-classifier-hook-invalid-return":
            return_type = warning.get("return_type")
            detail = warning.get("detail")
            if not isinstance(return_type, str) or not isinstance(detail, str):
                raise _ProtocolViolationError(
                    "protocol_error", "classifier_warning invalid-return fields must be str"
                )
            retry_log.warning(
                "retry-classifier-hook-invalid-return",
                hook="retry_classifier",
                return_type=return_type,
                detail=detail,
                **extra_fields,
            )
            return
        raise _ProtocolViolationError(
            "protocol_error", f"unknown classifier_warning event: {event!r}"
        )

    def _emit_classifier_warnings(self, warnings_obj: object) -> None:
        """Validate and emit child retry-classifier warnings on the parent logger."""
        if warnings_obj is None:
            return
        if not isinstance(warnings_obj, list):
            raise _ProtocolViolationError("protocol_error", "classifier_warnings must be list|None")
        for entry in cast("list[object]", warnings_obj):
            self._emit_classifier_warning(entry)

    def _parse_response_frame(
        self,
        msg: dict[str, object],
        *,
        result_bytes: bytes | None = None,
    ) -> _PreEncodedResult | BaseException:
        """Validate and translate a fenced response frame into result or exception."""
        op = msg.get("op")
        if op == "ok":
            raw_len = msg.get("result_len")
            if raw_len is None:
                if result_bytes is not None:
                    raise _ProtocolViolationError(
                        "protocol_error", "unexpected result attachment when result_len is null"
                    )
                return _PreEncodedResult(result_bytes=None, typed_result=None)
            if isinstance(raw_len, bool) or not isinstance(raw_len, int) or raw_len < 0:
                raise _ProtocolViolationError(
                    "protocol_error",
                    f"result_len must be non-negative int or null, got {raw_len!r}",
                )
            if result_bytes is None or len(result_bytes) != raw_len:
                raise _ProtocolViolationError(
                    "protocol_error",
                    f"result attachment length mismatch: expected {raw_len}, "
                    f"got {len(result_bytes) if result_bytes is not None else None}",
                )
            return _PreEncodedResult(result_bytes=result_bytes, typed_result=None)

        if op == "cancelled":
            msg_text = msg.get("message")
            if msg_text is not None and not isinstance(msg_text, str):
                raise _ProtocolViolationError(
                    "protocol_error", "cancelled message must be str or null"
                )
            return (
                asyncio.CancelledError(msg_text)
                if msg_text is not None
                else asyncio.CancelledError()
            )

        if op == "control":
            kind = msg.get("kind")
            if kind == "snooze":
                delay_s = _validate_non_negative_finite_float(
                    msg.get("delay_seconds"), field_name="delay_seconds"
                )
                return Snooze(timedelta(seconds=delay_s))
            if kind == "retry_after":
                delay_s = _validate_non_negative_finite_float(
                    msg.get("delay_seconds"), field_name="delay_seconds"
                )
                consume_budget = msg.get("consume_budget")
                if not isinstance(consume_budget, bool):
                    raise _ProtocolViolationError(
                        "protocol_error", "retry_after consume_budget must be bool"
                    )
                return RetryAfter(timedelta(seconds=delay_s), consume_budget=consume_budget)
            if kind == "reservation_unavailable":
                bucket_name = msg.get("bucket_name")
                source = msg.get("source")
                retry_s = _validate_non_negative_finite_float(
                    msg.get("retry_after_seconds"), field_name="retry_after_seconds"
                )
                if not isinstance(bucket_name, str) or not bucket_name:
                    raise _ProtocolViolationError(
                        "protocol_error",
                        "reservation_unavailable bucket_name must be non-empty str",
                    )
                if not isinstance(source, str) or source not in _VALID_RESERVATION_SOURCES:
                    raise _ProtocolViolationError(
                        "protocol_error",
                        f"reservation_unavailable source invalid: {source!r}",
                    )
                # Absent is the ordinary concurrency denial: a child built by an
                # earlier release of this package sends no reason, and its
                # denials are all capacity denials.
                reason = msg.get("reason", "concurrency")
                if not isinstance(reason, str) or reason not in _VALID_RESERVATION_REASONS:
                    raise _ProtocolViolationError(
                        "protocol_error",
                        f"reservation_unavailable reason invalid: {reason!r}",
                    )
                return ReservationUnavailable(
                    bucket_name,
                    timedelta(seconds=retry_s),
                    source=cast("Literal['reservation', 'rate_limit']", source),
                    reason=cast("Literal['concurrency', 'key_capacity']", reason),
                )
            raise _ProtocolViolationError("protocol_error", f"unknown control kind: {kind!r}")

        if op == "error":
            error_class = msg.get("error_class")
            fail_error_class = msg.get("fail_error_class", error_class)
            error_message = msg.get("error_message")
            error_traceback = msg.get("error_traceback")
            is_non_retryable = msg.get("is_non_retryable")
            is_system_exit = msg.get("is_system_exit", False)
            exit_code = msg.get("exit_code")
            if (
                not isinstance(error_class, str)
                or not error_class
                or not isinstance(fail_error_class, str)
                or not fail_error_class
                or not isinstance(error_message, str)
                or not isinstance(error_traceback, str)
                or not isinstance(is_non_retryable, bool)
                or not isinstance(is_system_exit, bool)
            ):
                raise _ProtocolViolationError("protocol_error", "malformed error response fields")
            if exit_code is not None and not isinstance(exit_code, (int, str)):
                raise _ProtocolViolationError(
                    "protocol_error", "error exit_code must be int|str|None"
                )

            override_kind_raw = msg.get("override_kind")
            override_delay_raw = msg.get("override_delay_seconds")
            retry_override: RetryOverride | None = None
            if override_kind_raw is not None or override_delay_raw is not None:
                parsed_kind: RetryKind | None = None
                if override_kind_raw is not None:
                    if (
                        not isinstance(override_kind_raw, str)
                        or override_kind_raw not in _VALID_RETRY_KINDS
                    ):
                        raise _ProtocolViolationError(
                            "protocol_error", f"invalid override_kind: {override_kind_raw!r}"
                        )
                    parsed_kind = cast("RetryKind", override_kind_raw)
                parsed_delay: timedelta | None = None
                if override_delay_raw is not None:
                    delay_s = _validate_non_negative_finite_float(
                        override_delay_raw, field_name="override_delay_seconds"
                    )
                    parsed_delay = timedelta(seconds=delay_s)
                retry_override = RetryOverride(kind=parsed_kind, delay=parsed_delay)

            self._emit_classifier_warnings(msg.get("classifier_warnings"))

            return IsolatedActorError(
                remote_error_class=error_class,
                remote_error_message=error_message,
                remote_error_traceback=error_traceback,
                is_non_retryable=is_non_retryable,
                fail_error_class=fail_error_class,
                retry_override=retry_override,
                is_system_exit=is_system_exit,
                exit_code=exit_code if not isinstance(exit_code, bool) else None,
            )

        raise _ProtocolViolationError("protocol_error", f"unknown response op: {op!r}")

    async def close(self) -> None:
        """Close all worker slots concurrently within one monotonic teardown envelope.

        Idempotent and resumable: transitions immediately to closing so no new
        acquisitions or respawns begin, captures a single pool-level deadline on
        first entry, and marks ``closed`` only after all slots, pipes, drain
        tasks, and background tasks are cleaned up. If an earlier ``close()``
        call is cancelled mid-teardown, a subsequent call reuses the remaining
        budget; once that envelope is exhausted, subsequent calls return
        immediately without re-arming or emitting duplicate degraded logs.
        """
        async with self._close_lock:
            if self._closed:
                return
            loop = asyncio.get_running_loop()
            close_budget = isolated_pool_close_timeout(self._kill_grace)
            if not self._closing:
                self._closing = True
                self._close_deadline = loop.time() + close_budget
                clear_isolate_pool_source(self)
                # Wake any waiter parked on _idle_slots.get().
                for _ in range(max(self._pool_size, self._settings.max_concurrency) + 4):
                    self._idle_slots.put_nowait(None)

            deadline = (
                self._close_deadline
                if self._close_deadline is not None
                else loop.time() + close_budget
            )
            self._close_deadline = deadline

            def _remaining() -> float:
                return max(0.0, deadline - loop.time())

            if not self._background_tasks and all(_slot_is_clean(slot) for slot in self._slots):
                self._closed = True
                if not self._close_degraded_logged:
                    logger.info("isolated-pool-closed", pool_size=self._pool_size)
                return

            async def _close_one(slot: _WorkerSlot) -> None:
                async with slot.lock:
                    if _slot_is_clean(slot):
                        return
                    was_idle = slot.state == "idle"
                    slot.state = "closed"
                    await self._terminate_slot_locked(
                        slot,
                        grace=self._kill_grace,
                        eof_first=was_idle,
                    )

            async def _force_cleanup_one(
                slot: _WorkerSlot,
                *,
                allow_wait: bool = True,
                wait_timeout: float | None = None,
            ) -> None:
                slot.state = "closed"
                _send_pgid_signal(slot.pgid, signal.SIGKILL)
                proc = slot.proc
                reaped = proc is None or proc.returncode is not None
                try:
                    if allow_wait and proc is not None and proc.returncode is None:
                        wait_slice = (
                            _remaining()
                            if wait_timeout is None
                            else min(wait_timeout, _remaining())
                        )
                        if wait_slice > 0.0:
                            try:
                                await asyncio.wait_for(proc.wait(), timeout=wait_slice)
                            except TimeoutError as exc:
                                raise TimeoutError(
                                    f"isolated slot {slot.slot_id} close_wait timed out after "
                                    f"{wait_slice:g}s (close envelope {close_budget:g}s)"
                                ) from exc
                        reaped = proc.returncode is not None
                    if allow_wait and not reaped:
                        raise TimeoutError(
                            f"isolated slot {slot.slot_id} close_wait timed out "
                            f"(close envelope {close_budget:g}s exhausted)"
                        )
                finally:
                    if proc is None or proc.returncode is not None:
                        _send_pgid_signal(slot.pgid, signal.SIGKILL)
                        _release_reaped_slot_handles(slot)
                    wait_budget = _remaining() if allow_wait else 0.0
                    await _close_slot_pipes(slot, wait_budget=wait_budget)
                    await _stop_drain_tasks(slot, wait_budget=wait_budget)

            failed_slots: list[int] = []

            bg_tasks = list(self._background_tasks)
            if bg_tasks:
                for task in bg_tasks:
                    task.cancel()
                bg_wait = _remaining()
                if bg_wait > 0.0:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(cancel_and_reap_tasks(bg_tasks), timeout=bg_wait)

            remaining_slots = [slot for slot in self._slots if not _slot_is_clean(slot)]

            if _remaining() <= 0.0:
                for slot in remaining_slots:
                    await _force_cleanup_one(slot, allow_wait=False)
            elif remaining_slots:
                # Reserve a bounded slice of the single close envelope for fallback
                # SIGKILL reap + pipe/drain-task cleanup so total close wall time
                # never exceeds `close_budget` while still honoring the full
                # configured `self._kill_grace`.
                fallback_reserve = min(_CLOSE_FALLBACK_REAP_TIMEOUT_SECS, close_budget * 0.5)
                phase1_budget = max(0.0, _remaining() - fallback_reserve)
                try:
                    results = await asyncio.wait_for(
                        asyncio.gather(
                            *(_close_one(slot) for slot in remaining_slots),
                            return_exceptions=True,
                        ),
                        timeout=phase1_budget,
                    )
                    for slot, result in zip(remaining_slots, results, strict=True):
                        if isinstance(result, BaseException):
                            failed_slots.append(slot.slot_id)
                            logger.error(
                                "isolated-pool-slot-close-failed",
                                slot_id=slot.slot_id,
                                error_type=type(result).__name__,
                                error=mask_credentials(str(result)),
                            )
                except TimeoutError:
                    logger.warning(
                        "isolated-pool-close-timeout-force-killing",
                        close_timeout=close_budget,
                        pool_size=self._pool_size,
                    )
                    unclean_slots = [slot for slot in self._slots if not _slot_is_clean(slot)]
                    fallback_budget = _remaining()
                    if fallback_budget > 0.0:
                        try:
                            fallback_results = await asyncio.wait_for(
                                asyncio.gather(
                                    *(
                                        _force_cleanup_one(slot, wait_timeout=fallback_budget)
                                        for slot in unclean_slots
                                    ),
                                    return_exceptions=True,
                                ),
                                timeout=fallback_budget + 0.05,
                            )
                        except TimeoutError:
                            for slot in unclean_slots:
                                if not _slot_is_clean(slot):
                                    failed_slots.append(slot.slot_id)
                                    logger.error(
                                        "isolated-pool-slot-close-failed",
                                        slot_id=slot.slot_id,
                                        error_type="TimeoutError",
                                        error=(
                                            f"isolated slot {slot.slot_id} close_wait timed out "
                                            f"after {fallback_budget:g}s "
                                            f"(close envelope {close_budget:g}s)"
                                        ),
                                    )
                        else:
                            for slot, result in zip(unclean_slots, fallback_results, strict=True):
                                if isinstance(result, BaseException):
                                    failed_slots.append(slot.slot_id)
                                    logger.error(
                                        "isolated-pool-slot-close-failed",
                                        slot_id=slot.slot_id,
                                        error_type=type(result).__name__,
                                        error=mask_credentials(str(result)),
                                    )
                    else:
                        for slot in unclean_slots:
                            await _force_cleanup_one(slot, allow_wait=False)
                            if not _slot_is_clean(slot):
                                failed_slots.append(slot.slot_id)

            all_clean = not self._background_tasks and all(
                _slot_is_clean(slot) for slot in self._slots
            )
            if all_clean:
                self._closed = True

            if failed_slots or not all_clean:
                if not self._close_degraded_logged:
                    still_open = [slot.slot_id for slot in self._slots if not _slot_is_clean(slot)]
                    self._close_degraded_logged = True
                    logger.warning(
                        "isolated-pool-close-degraded",
                        pool_size=self._pool_size,
                        failed_slots=sorted(set(failed_slots) | set(still_open)),
                        background_task_count=len(self._background_tasks),
                    )
            elif not self._close_degraded_logged:
                logger.info("isolated-pool-closed", pool_size=self._pool_size)
