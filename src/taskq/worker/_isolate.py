"""Dedicated per-slot pre-warmed ``spawn`` process pool for ``@actor(isolate=True)``.

Each slot runs a dedicated child Python interpreter launched via
``asyncio.create_subprocess_exec(sys.executable, "-m", "taskq.worker._isolate_child", ...)``
with ``start_new_session=True`` (POSIX process group for ``os.killpg``),
``stdin=DEVNULL``, ``stdout=PIPE``, ``stderr=PIPE``, and two dedicated OS pipes
via ``pass_fds`` for length-prefixed ``orjson`` JSON framing.

Invariants:
- Zero ``pickle``, zero ``fork`` (never triggers ``_forkguard``), zero ``asyncpg`` imports.
- Bounded non-blocking ring-buffer draining for ``stdout`` and ``stderr`` (8 KiB).
- Strict inbound frame size cap enforced before reading frame body.
- Strict ``(slot_id, generation, request_id)`` fencing on every response.
- Single-slot fault isolation: timeout, forced cancellation, crash, or protocol
  violation kills and reaps only the offending slot while sibling slots keep
  serving uninterrupted.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import os
import signal
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from uuid import UUID

import structlog
from pydantic import TypeAdapter

from taskq._close import CLOSE_TIMEOUT_SECS, isolated_pool_close_timeout
from taskq._ids import new_uuid
from taskq._json import dumps as _json_dumps
from taskq._json import loads as _json_loads
from taskq._reaper import cancel_and_reap_tasks
from taskq._shield import _log_detached_failure
from taskq.exceptions import (
    IsolatedActorError,
    IsolatedProcessCrashedError,
    ReservationUnavailable,
    ResultTooLarge,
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
from taskq.obs._redact_exc import mask_credentials
from taskq.retry import RetryKind, RetryOverride
from taskq.worker._isolate_child import (
    FRAME_HEADER_STRUCT,
    actor_declaration_fingerprint,
    resolve_isolated_actor_ref,
)
from taskq.worker._watchdog import register_isolated_pgid, unregister_isolated_pgid

if TYPE_CHECKING:
    from taskq.actor import ActorRef
    from taskq.settings import WorkerSettings

__all__ = [
    "IsolatedActorSpec",
    "IsolatedPoolUnavailableError",
    "IsolatedProcessPool",
    "_PreEncodedResult",
    "verify_isolated_actors_resolvable",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_RING_BUFFER_CAPACITY: Final[int] = 8192
_MIN_INBOUND_FRAME_CAP: Final[int] = 1_048_576
_FRAME_OVERHEAD_BYTES: Final[int] = 65_536
_STDERR_FLUSH_WAIT_SECS: Final[float] = 0.2
_PIPE_CLOSE_WAIT_SECS: Final[float] = 0.5
_RESPAWN_BACKOFF_INITIAL_SECS: Final[float] = 0.1
_RESPAWN_BACKOFF_MAX_SECS: Final[float] = 5.0

type _SlotState = Literal["starting", "idle", "busy", "recycling", "respawning", "closed"]

_VALID_RETRY_KINDS: Final[frozenset[str]] = frozenset({"transient", "indefinite", "non_retryable"})
_VALID_RESERVATION_SOURCES: Final[frozenset[str]] = frozenset({"reservation", "rate_limit"})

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


class _ProtocolViolationError(Exception):
    """Internal marker for framing, size-cap, JSON, or fence-token violations."""

    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(detail)


class _BoundedByteRing:
    """Fixed-capacity byte ring buffer keeping the most recent *capacity* bytes."""

    __slots__ = ("_buf", "_capacity")

    def __init__(self, capacity: int = _RING_BUFFER_CAPACITY) -> None:
        self._capacity = capacity
        self._buf = bytearray()

    def append(self, chunk: bytes) -> None:
        if not chunk:
            return
        if len(chunk) >= self._capacity:
            self._buf[:] = chunk[-self._capacity :]
            return
        self._buf.extend(chunk)
        excess = len(self._buf) - self._capacity
        if excess > 0:
            del self._buf[:excess]

    def tail_text(self) -> str:
        if not self._buf:
            return ""
        return bytes(self._buf).decode("utf-8", errors="replace")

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
    stdout_ring: _BoundedByteRing = field(default_factory=_BoundedByteRing)
    stderr_ring: _BoundedByteRing = field(default_factory=_BoundedByteRing)
    tasks_completed: int = 0
    consecutive_failures: int = 0
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


def verify_isolated_actors_resolvable(
    actor_registry: Mapping[str, ActorRef[Any, Any]] | None,
) -> list[IsolatedActorSpec]:
    """Verify platform support and boot-time resolvability for all ``isolate=True`` actors.

    Returns an empty list when *actor_registry* has zero ``isolate=True`` actors
    (zero-cost gate). Refuses non-POSIX platforms loudly and verifies every
    isolated actor resolves via ``importlib.import_module(module)`` + ``qualname``
    to a matching :class:`~taskq.actor.ActorRef` and declaration fingerprint.
    """
    if not actor_registry:
        return []
    isolated_refs = [ref for ref in actor_registry.values() if ref.isolate]
    if not isolated_refs:
        return []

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


async def _drain_stream(stream: asyncio.StreamReader | None, ring: _BoundedByteRing) -> None:
    """Continuously drain a child stdout/stderr stream into a bounded ring buffer."""
    if stream is None:
        return
    try:
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                return
            ring.append(chunk)
    except asyncio.CancelledError:
        raise
    except Exception:
        return


def _close_fd_quiet(fd: int | None) -> None:
    if fd is None:
        return
    with contextlib.suppress(OSError):
        os.close(fd)


async def _close_slot_pipes(slot: _WorkerSlot) -> None:
    """Close parent pipe transports cleanly without leaking FDs."""
    writer = slot.writer
    slot.writer = None
    if writer is not None:
        with contextlib.suppress(Exception):
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), timeout=_PIPE_CLOSE_WAIT_SECS)
    read_transport = slot.read_transport
    slot.read_transport = None
    slot.reader = None
    if read_transport is not None:
        with contextlib.suppress(Exception):
            read_transport.close()


async def _stop_drain_tasks(slot: _WorkerSlot, *, settle_stderr: bool = False) -> None:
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
    if tasks:
        await cancel_and_reap_tasks(tasks)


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
    ) -> None:
        self._specs = list(specs)
        self._settings = settings
        self._pool_size = settings.resolved_isolate_pool_size
        self._max_tasks_per_child = settings.isolate_max_tasks_per_child
        self._max_memory_mb = settings.isolate_max_memory_mb
        self._startup_timeout = settings.isolate_startup_timeout
        self._kill_grace = settings.isolate_kill_grace
        self._max_inbound_frame_bytes = max(
            settings.result_max_bytes + _FRAME_OVERHEAD_BYTES,
            _MIN_INBOUND_FRAME_CAP,
        )
        self._slots: list[_WorkerSlot] = [_WorkerSlot(slot_id=i) for i in range(self._pool_size)]
        self._idle_slots: asyncio.Queue[_WorkerSlot | None] = asyncio.Queue()
        self._background_tasks: set[asyncio.Task[None]] = set()
        self._closed = False
        self._opened = False
        self._close_lock = asyncio.Lock()

    @property
    def pool_size(self) -> int:
        return self._pool_size

    @property
    def closed(self) -> bool:
        return self._closed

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
        if self._closed:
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
            actors=[spec.name for spec in self._specs],
        )

    async def _spawn_and_enqueue_slot(self, slot: _WorkerSlot) -> None:
        async with slot.lock:
            await self._spawn_slot_locked(slot)
            slot.state = "idle"
            self._idle_slots.put_nowait(slot)

    async def _spawn_slot_locked(self, slot: _WorkerSlot) -> None:
        """Spawn a new child generation for *slot* and complete ``init``/``ready`` handshake."""
        if self._closed:
            raise IsolatedPoolUnavailableError("isolated process pool is closed")
        slot.generation += 1
        generation = slot.generation
        slot.tasks_completed = 0
        slot.stdout_ring.clear()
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
                _drain_stream(proc.stdout, slot.stdout_ring),
                name=f"isolate-stdout-{slot.slot_id}-{generation}",
            )
            slot.stderr_task = asyncio.create_task(
                _drain_stream(proc.stderr, slot.stderr_ring),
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
                "result_max_bytes": self._settings.result_max_bytes,
            }
            await asyncio.wait_for(
                self._handshake_locked(slot, init_payload, request_id=request_id),
                timeout=self._startup_timeout,
            )
            slot.consecutive_failures = 0
        except BaseException:
            _close_fd_quiet(req_rfd)
            _close_fd_quiet(req_wfd)
            _close_fd_quiet(resp_rfd)
            _close_fd_quiet(resp_wfd)
            if slot.proc is not None:
                await self._kill_and_reap_locked(slot, grace=0.0)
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
        msg = await self._read_frame(slot)
        op = msg.get("op")
        if op == "init_error":
            err_cls = msg.get("error_class", "RuntimeError")
            err_msg = msg.get("error_message", "child initialization failed")
            raise RuntimeError(
                f"isolated worker slot {slot.slot_id} init failed ({err_cls}): {err_msg}"
            )
        if op != "ready":
            raise RuntimeError(f"isolated worker slot {slot.slot_id} expected 'ready', got {op!r}")
        if (
            msg.get("slot_id") != slot.slot_id
            or msg.get("generation") != slot.generation
            or msg.get("request_id") != request_id
        ):
            raise RuntimeError(
                f"isolated worker slot {slot.slot_id} ready handshake fence mismatch"
            )
        expected_pid = slot.proc.pid if slot.proc is not None else None
        if expected_pid is not None and msg.get("pid") != expected_pid:
            raise RuntimeError(
                f"isolated worker slot {slot.slot_id} pid mismatch: "
                f"expected {expected_pid}, got {msg.get('pid')!r}"
            )

    async def _write_frame(self, slot: _WorkerSlot, payload: dict[str, object]) -> None:
        writer = slot.writer
        if writer is None or writer.is_closing():
            raise BrokenPipeError(f"isolated slot {slot.slot_id} request pipe is closed")
        body = _json_dumps(payload)
        writer.write(FRAME_HEADER_STRUCT.pack(len(body)) + body)
        await writer.drain()

    async def _read_frame(self, slot: _WorkerSlot) -> dict[str, object]:
        reader = slot.reader
        if reader is None:
            raise EOFError(f"isolated slot {slot.slot_id} response pipe is closed")
        header = await reader.readexactly(FRAME_HEADER_STRUCT.size)
        (frame_len,) = FRAME_HEADER_STRUCT.unpack(header)
        if frame_len == 0 or frame_len > self._max_inbound_frame_bytes:
            raise _ProtocolViolationError(
                "frame_too_large",
                f"inbound frame size {frame_len} exceeds cap {self._max_inbound_frame_bytes}",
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
        return cast("dict[str, object]", parsed)

    async def _kill_and_reap_locked(
        self,
        slot: _WorkerSlot,
        *,
        grace: float | None = None,
        settle_stderr: bool = False,
    ) -> int | None:
        """Terminate and reap the child process in *slot*, cleaning up all pipes and tasks."""
        effective_grace = self._kill_grace if grace is None else grace
        proc = slot.proc
        pgid = slot.pgid
        await _close_slot_pipes(slot)
        returncode: int | None = None
        if proc is not None:
            if proc.returncode is None:
                if effective_grace > 0:
                    _send_pgid_signal(pgid, signal.SIGTERM)
                    try:
                        returncode = await asyncio.wait_for(proc.wait(), timeout=effective_grace)
                    except TimeoutError:
                        _send_pgid_signal(pgid, signal.SIGKILL)
                        returncode = await proc.wait()
                else:
                    _send_pgid_signal(pgid, signal.SIGKILL)
                    returncode = await proc.wait()
            else:
                returncode = proc.returncode
        if pgid is not None:
            unregister_isolated_pgid(pgid)
        await _stop_drain_tasks(slot, settle_stderr=settle_stderr)
        slot.proc = None
        slot.pgid = None
        return returncode

    async def _reap_crashed_locked(
        self,
        slot: _WorkerSlot,
        *,
        force_kill: bool = False,
    ) -> int | None:
        """Reap a child that died (or violated protocol) mid-flight and drain stderr tail."""
        proc = slot.proc
        pgid = slot.pgid
        await _close_slot_pipes(slot)
        returncode: int | None = None
        if proc is not None:
            if force_kill and proc.returncode is None:
                _send_pgid_signal(pgid, signal.SIGKILL)
                returncode = await proc.wait()
            elif proc.returncode is None:
                # Child closed pipe or died; wait briefly for exit, else killpg.
                try:
                    returncode = await asyncio.wait_for(proc.wait(), timeout=1.0)
                except TimeoutError:
                    _send_pgid_signal(pgid, signal.SIGKILL)
                    returncode = await proc.wait()
            else:
                returncode = proc.returncode
        if pgid is not None:
            unregister_isolated_pgid(pgid)
        await _stop_drain_tasks(slot, settle_stderr=True)
        slot.proc = None
        slot.pgid = None
        return returncode

    def _track_background(self, task: asyncio.Task[None]) -> None:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        task.add_done_callback(_log_detached_failure)

    def _schedule_respawn(self, slot: _WorkerSlot, *, with_backoff: bool) -> None:
        if self._closed:
            slot.state = "closed"
            return
        slot.state = "respawning"
        task = asyncio.create_task(
            self._respawn_loop(slot, with_backoff=with_backoff),
            name=f"isolate-respawn-slot-{slot.slot_id}",
        )
        self._track_background(task)

    async def _respawn_loop(self, slot: _WorkerSlot, *, with_backoff: bool) -> None:
        """Respawn *slot* with bounded exponential backoff until healthy or closed."""
        while not self._closed:
            if with_backoff and slot.consecutive_failures > 0:
                delay = min(
                    _RESPAWN_BACKOFF_INITIAL_SECS * (2.0 ** (slot.consecutive_failures - 1)),
                    _RESPAWN_BACKOFF_MAX_SECS,
                )
                await asyncio.sleep(delay)
            if self._closed:
                slot.state = "closed"
                return
            try:
                async with slot.lock:
                    if self._closed:
                        slot.state = "closed"
                        return
                    await self._spawn_slot_locked(slot)
                    slot.state = "idle"
                    self._idle_slots.put_nowait(slot)
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                slot.consecutive_failures += 1
                with_backoff = True
                logger.warning(
                    "isolated-worker-respawn-failed",
                    slot_id=slot.slot_id,
                    consecutive_failures=slot.consecutive_failures,
                    error_class=type(exc).__name__,
                    error_message=str(exc),
                )

    def _schedule_recycle(self, slot: _WorkerSlot, *, reason: IsolateRecycleReason) -> None:
        if self._closed:
            slot.state = "closed"
            return
        slot.state = "recycling"
        task = asyncio.create_task(
            self._recycle_slot(slot, reason=reason),
            name=f"isolate-recycle-slot-{slot.slot_id}",
        )
        self._track_background(task)

    async def _recycle_slot(self, slot: _WorkerSlot, *, reason: IsolateRecycleReason) -> None:
        """Gracefully close *slot* via EOF and spawn a fresh replacement asynchronously."""
        try:
            async with slot.lock:
                # Close request pipe so idle child exits cleanly on EOF.
                proc = slot.proc
                pgid = slot.pgid
                await _close_slot_pipes(slot)
                if proc is not None and proc.returncode is None:
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=self._kill_grace)
                    except TimeoutError:
                        _send_pgid_signal(pgid, signal.SIGTERM)
                        try:
                            await asyncio.wait_for(proc.wait(), timeout=self._kill_grace)
                        except TimeoutError:
                            _send_pgid_signal(pgid, signal.SIGKILL)
                            await proc.wait()
                if pgid is not None:
                    unregister_isolated_pgid(pgid)
                await _stop_drain_tasks(slot)
                slot.proc = None
                slot.pgid = None
                if self._closed:
                    slot.state = "closed"
                    return
                await self._spawn_slot_locked(slot)
                slot.state = "idle"
                self._idle_slots.put_nowait(slot)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            slot.consecutive_failures += 1
            logger.warning(
                "isolated-worker-recycle-respawn-failed",
                slot_id=slot.slot_id,
                reason=reason,
                error_class=type(exc).__name__,
                error_message=str(exc),
            )
            self._schedule_respawn(slot, with_backoff=True)

    async def _acquire_slot(self) -> _WorkerSlot:
        """Acquire an idle slot, recording wait latency on ``taskq.isolate.slot_wait_seconds``."""
        if self._closed:
            raise IsolatedPoolUnavailableError("isolated process pool is closed")
        t0 = time.monotonic()
        while True:
            if self._closed:
                raise IsolatedPoolUnavailableError("isolated process pool is closed")
            # Fast path if a slot is already queued.
            if not self._idle_slots.empty():
                slot = self._idle_slots.get_nowait()
                if slot is None or self._closed:
                    raise IsolatedPoolUnavailableError("isolated process pool is closed")
                slot.state = "busy"
                record_isolate_slot_wait(time.monotonic() - t0)
                return slot
            # If no slots are busy or idle (all slots are dead/respawning), bound the wait.
            has_live_busy = any(s.state == "busy" for s in self._slots)
            if has_live_busy:
                slot = await self._idle_slots.get()
            else:
                remaining = self._startup_timeout - (time.monotonic() - t0)
                if remaining <= 0:
                    raise IsolatedPoolUnavailableError(
                        f"no healthy isolated worker slot became available within "
                        f"{self._startup_timeout}s"
                    )
                try:
                    slot = await asyncio.wait_for(self._idle_slots.get(), timeout=remaining)
                except TimeoutError as exc:
                    raise IsolatedPoolUnavailableError(
                        f"no healthy isolated worker slot became available within "
                        f"{self._startup_timeout}s"
                    ) from exc
            if slot is None or self._closed:
                raise IsolatedPoolUnavailableError("isolated process pool is closed")
            slot.state = "busy"
            record_isolate_slot_wait(time.monotonic() - t0)
            return slot

    async def _kill_and_reap_cancelled_slot(self, slot: _WorkerSlot) -> None:
        """Bounded kill-and-reap for a cancelled/timed-out slot, then async respawn."""
        async with slot.lock:
            await self._kill_and_reap_locked(slot)
        self._schedule_respawn(slot, with_backoff=False)

    async def _prepare_slot_and_send(
        self,
        slot: _WorkerSlot,
        *,
        actor_name: str,
        job_id: UUID,
        attempt: int,
        payload_json: str,
        result_max_bytes: int,
    ) -> str:
        """Ensure *slot* is alive and send the ``exec`` frame (pre-send recovery once)."""
        for attempt_send in range(2):
            dead_before_send = (
                slot.proc is None
                or slot.proc.returncode is not None
                or slot.writer is None
                or slot.writer.is_closing()
            )
            if dead_before_send:
                if attempt_send > 0:
                    self._schedule_respawn(slot, with_backoff=True)
                    raise IsolatedPoolUnavailableError(
                        f"isolated worker slot {slot.slot_id} failed pre-send recovery"
                    )
                try:
                    async with slot.lock:
                        await self._kill_and_reap_locked(slot, grace=0.0)
                        await self._spawn_slot_locked(slot)
                        slot.state = "busy"
                except Exception as exc:
                    slot.consecutive_failures += 1
                    self._schedule_respawn(slot, with_backoff=True)
                    raise IsolatedPoolUnavailableError(
                        f"isolated worker slot {slot.slot_id} could not respawn before send: {exc}"
                    ) from exc

            request_id = str(new_uuid())
            exec_msg: dict[str, object] = {
                "op": "exec",
                "slot_id": slot.slot_id,
                "generation": slot.generation,
                "request_id": request_id,
                "actor": actor_name,
                "job_id": str(job_id),
                "attempt": attempt,
                "payload_json": payload_json,
                "result_max_bytes": result_max_bytes,
            }
            try:
                await self._write_frame(slot, exec_msg)
                return request_id
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                if attempt_send == 0:
                    # Pipe broke before the child received the request: reap & respawn once.
                    try:
                        async with slot.lock:
                            await self._kill_and_reap_locked(slot, grace=0.0)
                            await self._spawn_slot_locked(slot)
                            slot.state = "busy"
                    except Exception as respawn_exc:
                        slot.consecutive_failures += 1
                        self._schedule_respawn(slot, with_backoff=True)
                        raise IsolatedPoolUnavailableError(
                            f"isolated worker slot {slot.slot_id} pre-send respawn failed: "
                            f"{respawn_exc}"
                        ) from respawn_exc
                    continue
                slot.consecutive_failures += 1
                self._schedule_respawn(slot, with_backoff=True)
                raise IsolatedPoolUnavailableError(
                    f"isolated worker slot {slot.slot_id} failed to write exec frame: {exc}"
                ) from exc
        raise AssertionError("unreachable")

    def _finish_healthy_slot(self, slot: _WorkerSlot, *, rss_bytes: int | None) -> None:
        """Increment completed count and either recycle asynchronously or return to idle."""
        slot.tasks_completed += 1
        if self._closed:
            self._schedule_recycle(slot, reason="max_tasks")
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

        slot.state = "idle"
        self._idle_slots.put_nowait(slot)

    async def execute(
        self,
        *,
        actor_name: str,
        job_id: UUID,
        attempt: int,
        payload_json: str,
        result_max_bytes: int,
        result_adapter: TypeAdapter[Any] | None = None,
        on_reap_task: Callable[[asyncio.Task[object]], None] | None = None,
    ) -> _PreEncodedResult:
        """Run one isolated sync actor invocation on an available worker slot.

        Returns :class:`_PreEncodedResult` on success, raises reconstructed
        ``Snooze`` / ``RetryAfter`` / ``ReservationUnavailable`` on control-flow
        signals, raises :class:`~taskq.exceptions.IsolatedActorError` on actor
        exceptions, raises :class:`~taskq.exceptions.IsolatedProcessCrashedError`
        on mid-flight process crashes or protocol violations, and raises
        :class:`IsolatedPoolUnavailableError` on unrecoverable pre-send failures.
        """
        slot = await self._acquire_slot()
        sent = False
        try:
            request_id = await self._prepare_slot_and_send(
                slot,
                actor_name=actor_name,
                job_id=job_id,
                attempt=attempt,
                payload_json=payload_json,
                result_max_bytes=result_max_bytes,
            )
            sent = True
            msg = await self._read_frame(slot)
            # Strict (slot_id, generation, request_id) fencing.
            if (
                msg.get("slot_id") != slot.slot_id
                or msg.get("generation") != slot.generation
                or msg.get("request_id") != request_id
            ):
                raise _ProtocolViolationError(
                    "fence_mismatch",
                    f"response fence mismatch: expected ({slot.slot_id}, {slot.generation}, "
                    f"{request_id}), got ({msg.get('slot_id')!r}, {msg.get('generation')!r}, "
                    f"{msg.get('request_id')!r})",
                )
            parsed_outcome = self._parse_response_frame(
                msg,
                result_max_bytes=result_max_bytes,
                result_adapter=result_adapter,
            )
        except asyncio.CancelledError:
            if sent:
                reap_task: asyncio.Task[object] = asyncio.create_task(
                    self._kill_and_reap_cancelled_slot(slot),
                    name=f"isolate-reap-slot-{slot.slot_id}",
                )
                reap_task.add_done_callback(_log_detached_failure)
                if on_reap_task is not None:
                    on_reap_task(reap_task)
                await asyncio.shield(reap_task)
            else:
                # Cancelled before exec was sent: slot is untouched if still alive.
                if not self._closed and slot.proc is not None and slot.proc.returncode is None:
                    slot.state = "idle"
                    self._idle_slots.put_nowait(slot)
                else:
                    self._schedule_respawn(slot, with_backoff=False)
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
            async with slot.lock:
                returncode = await self._reap_crashed_locked(slot, force_kill=is_proto)
                raw_tail = slot.stderr_ring.tail_text()
            stderr_tail = mask_credentials(raw_tail) if raw_tail else ""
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
            raise IsolatedProcessCrashedError(
                slot_id=slot.slot_id,
                pid=pid_before,
                returncode=returncode,
                signal_name=signal_label if signal_label not in ("exit_nonzero", "other") else None,
                stderr_tail=stderr_tail,
                reason=reason,
                detail=detail,
            ) from exc

        rss_raw = msg.get("rss_bytes")
        rss_bytes = rss_raw if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
        self._finish_healthy_slot(slot, rss_bytes=rss_bytes)

        if isinstance(parsed_outcome, BaseException):
            raise parsed_outcome
        return parsed_outcome

    def _parse_response_frame(
        self,
        msg: dict[str, object],
        *,
        result_max_bytes: int,
        result_adapter: TypeAdapter[Any] | None,
    ) -> _PreEncodedResult | BaseException:
        """Validate and translate a fenced response frame into result or exception."""
        op = msg.get("op")
        if op == "ok":
            raw_json = msg.get("result_json")
            if raw_json is None:
                return _PreEncodedResult(result_bytes=None, typed_result=None)
            if not isinstance(raw_json, str):
                raise _ProtocolViolationError("protocol_error", "result_json must be str or null")
            result_bytes = raw_json.encode("utf-8")
            if len(result_bytes) > result_max_bytes:
                return ResultTooLarge(
                    f"result size {len(result_bytes)} bytes exceeds {result_max_bytes} byte cap"
                )
            typed_result: object = None
            if result_adapter is not None:
                typed_result = result_adapter.validate_json(result_bytes)
            return _PreEncodedResult(result_bytes=result_bytes, typed_result=typed_result)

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
                return ReservationUnavailable(
                    bucket_name,
                    timedelta(seconds=retry_s),
                    source=cast("Literal['reservation', 'rate_limit']", source),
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
        """Close all worker slots concurrently within a single bounded teardown budget."""
        async with self._close_lock:
            if self._closed:
                return
            self._closed = True
            clear_isolate_pool_source(self)
            # Wake any waiter parked on _idle_slots.get().
            for _ in range(self._pool_size + 4):
                self._idle_slots.put_nowait(None)

            bg_tasks = list(self._background_tasks)
            self._background_tasks.clear()
            if bg_tasks:
                await cancel_and_reap_tasks(bg_tasks)

            close_budget = isolated_pool_close_timeout(self._kill_grace, CLOSE_TIMEOUT_SECS)

            async def _close_one(slot: _WorkerSlot) -> None:
                async with slot.lock:
                    was_idle = slot.state == "idle"
                    slot.state = "closed"
                    if was_idle:
                        await _close_slot_pipes(slot)
                        proc = slot.proc
                        if proc is not None and proc.returncode is None:
                            with contextlib.suppress(TimeoutError):
                                await asyncio.wait_for(proc.wait(), timeout=0.2)
                    await self._kill_and_reap_locked(slot, grace=self._kill_grace)

            try:
                await asyncio.wait_for(
                    asyncio.gather(
                        *(_close_one(slot) for slot in self._slots), return_exceptions=True
                    ),
                    timeout=close_budget,
                )
            except TimeoutError:
                logger.warning(
                    "isolated-pool-close-timeout-force-killing",
                    close_timeout=close_budget,
                    pool_size=self._pool_size,
                )
                for slot in self._slots:
                    slot.state = "closed"
                    _send_pgid_signal(slot.pgid, signal.SIGKILL)
                for slot in self._slots:
                    proc = slot.proc
                    if proc is not None and proc.returncode is None:
                        with contextlib.suppress(TimeoutError, Exception):
                            await asyncio.wait_for(proc.wait(), timeout=1.0)
                    if slot.pgid is not None:
                        unregister_isolated_pgid(slot.pgid)
                    await _close_slot_pipes(slot)
                    await _stop_drain_tasks(slot)
                    slot.proc = None
                    slot.pgid = None

            logger.info("isolated-pool-closed", pool_size=self._pool_size)
