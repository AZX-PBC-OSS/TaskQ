"""Child worker process entry point for ``@actor(isolate=True)`` sync actors.

Spawned by :class:`taskq.worker._isolate.IsolatedProcessPool` via
``asyncio.create_subprocess_exec(sys.executable, "-m", "taskq.worker._isolate_child", ...)``
with ``start_new_session=True`` and two dedicated OS pipes (``--req-fd``,
``--resp-fd``) completely separate from ``stdout`` and ``stderr``.

Wire protocol:
    Length-prefixed UTF-8 JSON header frames (``4-byte big-endian uint32``
    length + orjson body). ``exec`` requests carry the raw pre-encoded UTF-8
    JSON payload as an immediately following binary segment sized by
    ``payload_len``, and ``ok`` responses carry non-null encoded result bytes
    as an immediately following binary segment sized by ``result_len``, so
    neither payloads nor results are ever double-JSON-escaped. Zero ``pickle``,
    zero ``fork``, zero ``asyncpg`` imports.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import ctypes
import functools
import hashlib
import importlib
import os
import resource
import signal
import struct
import sys
from collections.abc import Sequence
from typing import Any, Final, cast

from pydantic import ValidationError

from taskq._json import dumps as _json_dumps
from taskq._json import loads as _json_loads
from taskq._json import sanitize_surrogates
from taskq.actor import ActorRef
from taskq.exceptions import (
    PayloadValidationError,
    ReservationUnavailable,
    RetryAfter,
    Snooze,
    UnencodableValue,
)
from taskq.obs._redact_exc import (
    render_exception,
    safe_repr,
    safe_type_name,
    set_exception_message_max_chars,
    set_exception_redaction_enabled,
)
from taskq.obs._structlog import setup_logging
from taskq.retry import (
    _CLASSIFIER_WARNING_SINK,
    BUILTIN_NON_RETRYABLE_EXCEPTIONS,
    _override_shape_error,
)
from taskq.worker._result_encoding import encode_result as _encode_isolated_result

__all__ = [
    "FRAME_HEADER_STRUCT",
    "MAX_HEADER_FRAME_BYTES",
    "MAX_INBOUND_FRAME_BYTES",
    "actor_declaration_fingerprint",
    "is_exact_int",
    "main",
    "resolve_isolated_actor_ref",
]

FRAME_HEADER_STRUCT: Final[struct.Struct] = struct.Struct(">I")
MAX_HEADER_FRAME_BYTES: Final[int] = 1_048_576  # 1 MiB shared cap on child->parent header frames
MAX_INBOUND_FRAME_BYTES: Final[int] = 64 * 1024 * 1024  # 64 MiB shared cap on parent->child frames
_LINUX_PR_SET_PDEATHSIG: Final[int] = 1
_TRUNCATED_SUFFIX: Final[str] = "... [truncated]"
_MACH_TASK_BASIC_INFO: Final[int] = 20
_MAX_CLASSIFIER_WARNINGS: Final[int] = 16


class _DarwinTimeValue(ctypes.Structure):
    _fields_ = [("seconds", ctypes.c_int32), ("microseconds", ctypes.c_int32)]


class _DarwinMachTaskBasicInfo(ctypes.Structure):
    _fields_ = [
        ("virtual_size", ctypes.c_uint64),
        ("resident_size", ctypes.c_uint64),
        ("resident_size_max", ctypes.c_uint64),
        ("user_time", _DarwinTimeValue),
        ("system_time", _DarwinTimeValue),
        ("policy", ctypes.c_int32),
        ("suspend_count", ctypes.c_int32),
    ]


def is_exact_int(value: object, expected: int) -> bool:
    """Compare integer fence fields without accepting ``bool`` (subclass of ``int``)."""
    return isinstance(value, int) and not isinstance(value, bool) and value == expected


@functools.cache
def _darwin_libsystem() -> ctypes.CDLL | None:
    """Lazily load and configure ``libSystem.B.dylib`` for macOS current-RSS queries."""
    try:
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        lib.mach_task_self.restype = ctypes.c_uint32
        lib.task_info.argtypes = [
            ctypes.c_uint32,
            ctypes.c_int32,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint32),
        ]
        lib.task_info.restype = ctypes.c_int32
    except (OSError, AttributeError):
        return None
    return lib


def _darwin_current_rss_bytes() -> int | None:
    """Query current resident set size (``resident_size``) via Mach ``task_info``."""
    lib = _darwin_libsystem()
    if lib is None:
        return None
    info = _DarwinMachTaskBasicInfo()
    count = ctypes.c_uint32(ctypes.sizeof(info) // ctypes.sizeof(ctypes.c_uint32))
    kr = lib.task_info(
        lib.mach_task_self(),
        _MACH_TASK_BASIC_INFO,
        ctypes.byref(info),
        ctypes.byref(count),
    )
    if kr != 0:
        return None
    return int(info.resident_size)


def _fit_json_string(value: str, max_encoded_extra_bytes: int) -> str:
    """Truncate *value* so its JSON-encoded content fits within *max_encoded_extra_bytes*.

    Accounts for UTF-8 encoding and JSON string escaping expansion (e.g. newlines,
    quotes, control chars) by measuring ``len(_json_dumps(candidate)) - 2`` (excluding
    the surrounding quotes) via binary search over character prefixes.
    """
    if max_encoded_extra_bytes <= 0:
        return ""
    if len(_json_dumps(value)) - 2 <= max_encoded_extra_bytes:
        return value
    suffix = _TRUNCATED_SUFFIX
    suffix_extra = len(_json_dumps(suffix)) - 2
    if max_encoded_extra_bytes <= suffix_extra:
        return suffix[:max_encoded_extra_bytes]
    lo = 0
    hi = len(value)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if len(_json_dumps(value[:mid] + suffix)) - 2 <= max_encoded_extra_bytes:
            lo = mid
        else:
            hi = mid - 1
    return value[:lo] + suffix


def _bound_frame_string_field(
    frame: dict[str, object],
    *,
    field_name: str,
    max_frame_bytes: int = MAX_HEADER_FRAME_BYTES,
) -> dict[str, object]:
    """Guarantee that serializing *frame* fits within *max_frame_bytes* by bounding *field_name*."""
    if len(_json_dumps(frame)) <= max_frame_bytes:
        return frame
    raw = frame.get(field_name)
    if not isinstance(raw, str):
        return frame
    bounded = dict(frame)
    bounded[field_name] = ""
    available = max(0, max_frame_bytes - len(_json_dumps(bounded)))
    bounded[field_name] = _fit_json_string(raw, available)
    return bounded


def _bound_error_frame(
    frame: dict[str, object],
    *,
    max_frame_bytes: int = MAX_HEADER_FRAME_BYTES,
) -> dict[str, object]:
    """Guarantee that serializing an ``error`` or ``init_error`` frame fits within *max_frame_bytes*."""
    if len(_json_dumps(frame)) <= max_frame_bytes:
        return frame

    bounded = dict(frame)
    has_msg = isinstance(bounded.get("error_message"), str)
    has_tb = isinstance(bounded.get("error_traceback"), str)
    msg_raw = cast("str", bounded["error_message"]) if has_msg else ""
    tb_raw = cast("str", bounded["error_traceback"]) if has_tb else ""

    skeleton = dict(bounded)
    if has_msg:
        skeleton["error_message"] = ""
    if has_tb:
        skeleton["error_traceback"] = ""

    # If diagnostic classifier_warnings alone bloat the skeleton, trim their
    # text fields first so they cannot crowd out error diagnostics.
    raw_warnings = skeleton.get("classifier_warnings")
    if isinstance(raw_warnings, list) and raw_warnings:
        warning_probe = dict(skeleton)
        if isinstance(warning_probe.get("exit_code"), str):
            warning_probe["exit_code"] = ""
        if len(_json_dumps(warning_probe)) > max_frame_bytes:
            trimmed_warnings: list[dict[str, object]] = []
            for entry in cast("list[object]", raw_warnings)[:_MAX_CLASSIFIER_WARNINGS]:
                if not isinstance(entry, dict):
                    continue
                warning = dict(cast("dict[str, object]", entry))
                for key in ("error", "detail"):
                    if isinstance(warning.get(key), str):
                        warning[key] = _fit_json_string(cast("str", warning[key]), 1024)
                trimmed_warnings.append(warning)
            skeleton["classifier_warnings"] = trimmed_warnings or None
            bounded["classifier_warnings"] = trimmed_warnings or None

    # Bound string SystemExit.code before budgeting message/traceback so an
    # oversized exit string cannot overflow the header frame cap or starve
    # diagnostics.
    if isinstance(skeleton.get("exit_code"), str):
        exit_code_raw = cast("str", skeleton["exit_code"])
        exit_probe = dict(skeleton)
        exit_probe["exit_code"] = ""
        exit_code_budget = min(4096, max(0, (max_frame_bytes - len(_json_dumps(exit_probe))) // 4))
        bounded_exit_code = _fit_json_string(exit_code_raw, exit_code_budget)
        skeleton["exit_code"] = bounded_exit_code
        bounded["exit_code"] = bounded_exit_code

    base_len = len(_json_dumps(skeleton))
    available = max(0, max_frame_bytes - base_len)

    if has_msg and has_tb:
        msg_extra = len(_json_dumps(msg_raw)) - 2
        tb_extra = len(_json_dumps(tb_raw)) - 2
        # Keep up to 25% of available bytes for the message (or more when traceback is small),
        # giving all remaining capacity to the traceback.
        msg_budget = min(msg_extra, max(available // 4, available - tb_extra))
        msg_fitted = _fit_json_string(msg_raw, msg_budget)
        actual_msg_extra = len(_json_dumps(msg_fitted)) - 2
        tb_fitted = _fit_json_string(tb_raw, max(0, available - actual_msg_extra))
        bounded["error_message"] = msg_fitted
        bounded["error_traceback"] = tb_fitted
    elif has_msg:
        bounded["error_message"] = _fit_json_string(msg_raw, available)
    elif has_tb:
        bounded["error_traceback"] = _fit_json_string(tb_raw, available)

    return bounded


def _arm_parent_death_signal(expected_ppid: int) -> None:
    """Ask the Linux kernel for ``SIGKILL`` if the parent dies, and verify PPID.

    Runs at the top of :func:`main` before importing any actor modules. On
    non-Linux POSIX platforms, the ``getppid()`` check still catches an
    already-dead parent, and EOF on the request pipe exits idle children
    promptly.
    """
    if sys.platform.startswith("linux"):
        try:
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.prctl(_LINUX_PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0)
        except OSError:
            pass
    if expected_ppid > 0 and os.getppid() != expected_ppid:
        os._exit(1)


def actor_declaration_fingerprint(ref: ActorRef[Any, Any]) -> str:
    """Compute a deterministic declaration fingerprint for an isolated ``ActorRef``.

    Shared by worker boot verification and the child's ``init`` handshake so
    any declaration mismatch (module shadowing, decorator drift, signature
    drift, or different payload/retry configuration) fails closed before any
    job is dispatched.
    """
    fn = ref.fn
    classifier = ref.retry_classifier
    classifier_id = (
        f"{getattr(classifier, '__module__', '')}:{getattr(classifier, '__qualname__', '')}"
        if classifier is not None
        else None
    )
    material = {
        # Enqueue-time metadata (``priority``, ``tags``) is deliberately absent:
        # a deployment clone may override either through ``with_options``
        # without changing the handler declaration the child executes.
        "name": ref.name,
        "module": getattr(fn, "__module__", ""),
        "qualname": getattr(fn, "__qualname__", ""),
        "is_sync": ref.is_sync,
        "isolate": ref.isolate,
        "wants_ctx": ref.wants_ctx,
        "dependencies": sorted(ref.dependencies),
        "payload_type": f"{ref.payload_type.__module__}:{ref.payload_type.__qualname__}",
        "non_retryable": sorted(
            f"{cls.__module__}:{cls.__qualname__}" for cls in ref.non_retryable_exceptions
        ),
        "retry_classifier": classifier_id,
    }
    return hashlib.sha256(_json_dumps(material, sort_keys=True)).hexdigest()


def resolve_isolated_actor_ref(
    *,
    name: str,
    module_name: str,
    qualname: str,
    expected_fingerprint: str | None = None,
) -> ActorRef[Any, Any]:
    """Import ``module_name`` and resolve ``qualname`` to a verified ``ActorRef``.

    Fails closed (raising ``ValueError``) if the target cannot be imported, is
    not an :class:`ActorRef`, does not match *name*, is not ``isolate=True``
    sync payload-only, or fails *expected_fingerprint*.
    """
    if not module_name or module_name == "__main__":
        raise ValueError(
            f"isolated actor {name!r} has non-importable module {module_name!r}; "
            "define the actor in an importable module."
        )
    if not qualname or "<locals>" in qualname or "<lambda>" in qualname:
        raise ValueError(
            f"isolated actor {name!r} has non-importable qualname {qualname!r}; "
            "define the actor as a top-level function."
        )
    try:
        mod = importlib.import_module(module_name)
    except Exception as exc:
        raise ValueError(
            f"isolated actor {name!r}: failed to import module {module_name!r}: {exc}"
        ) from exc

    obj: object = mod
    for part in qualname.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError as exc:
            raise ValueError(
                f"isolated actor {name!r}: cannot resolve {module_name}.{qualname} "
                f"(missing attribute {part!r})"
            ) from exc

    if not isinstance(obj, ActorRef):
        raise ValueError(
            f"isolated actor {name!r}: {module_name}.{qualname} resolved to "
            f"{type(obj).__name__!r}, expected an ActorRef (ensure the @actor(isolate=True) "
            "decorator binds the module-level attribute)."
        )
    ref = cast("ActorRef[Any, Any]", obj)
    if ref.name != name:
        raise ValueError(
            f"isolated actor {name!r}: {module_name}.{qualname} resolved to ActorRef "
            f"named {ref.name!r}"
        )
    if not ref.isolate:
        raise ValueError(
            f"isolated actor {name!r}: resolved ActorRef at {module_name}.{qualname} "
            "does not have isolate=True"
        )
    if not ref.is_sync or ref.wants_ctx or ref.dependencies:
        raise ValueError(
            f"isolated actor {name!r}: resolved ActorRef at {module_name}.{qualname} "
            "is not a sync payload-only actor"
        )
    if expected_fingerprint is not None:
        actual_fp = actor_declaration_fingerprint(ref)
        if actual_fp != expected_fingerprint:
            raise ValueError(
                f"isolated actor {name!r}: declaration fingerprint mismatch for "
                f"{module_name}.{qualname} (expected {expected_fingerprint[:12]}, "
                f"got {actual_fp[:12]})"
            )
    return ref


def _read_exact(fd: int, length: int) -> bytes | None:
    """Read exactly *length* bytes from *fd*, returning ``None`` on clean EOF at offset 0."""
    chunks: list[bytes] = []
    remaining = length
    while remaining > 0:
        chunk = os.read(fd, remaining)
        if not chunk:
            if not chunks:
                return None
            raise EOFError(f"truncated IPC frame ({length - remaining}/{length} bytes read)")
        chunks.append(chunk)
        remaining -= len(chunk)
    return chunks[0] if len(chunks) == 1 else b"".join(chunks)


def _read_frame(fd: int) -> tuple[dict[str, object], bytes | None] | None:
    """Read one length-prefixed JSON frame (plus raw ``exec`` payload) from *fd*."""
    header = _read_exact(fd, FRAME_HEADER_STRUCT.size)
    if header is None:
        return None
    (frame_len,) = FRAME_HEADER_STRUCT.unpack(header)
    if frame_len == 0 or frame_len > MAX_INBOUND_FRAME_BYTES:
        raise ValueError(
            f"inbound IPC frame size {frame_len} outside (0, {MAX_INBOUND_FRAME_BYTES}]"
        )
    body = _read_exact(fd, frame_len)
    if body is None:
        raise EOFError("unexpected EOF reading IPC frame body")
    parsed: object = _json_loads(body)
    if not isinstance(parsed, dict):
        raise ValueError(f"IPC frame must be a JSON object, got {type(parsed).__name__}")
    msg = cast("dict[str, object]", parsed)
    attachment: bytes | None = None
    if msg.get("op") == "exec":
        raw_len = msg.get("payload_len")
        if isinstance(raw_len, bool) or not isinstance(raw_len, int) or raw_len < 0:
            raise ValueError(f"exec frame payload_len must be non-negative int, got {raw_len!r}")
        total_len = frame_len + raw_len
        if total_len > MAX_INBOUND_FRAME_BYTES:
            raise ValueError(
                f"inbound IPC request size {total_len} exceeds {MAX_INBOUND_FRAME_BYTES}"
            )
        if raw_len > 0:
            attachment = _read_exact(fd, raw_len)
            if attachment is None:
                raise EOFError("unexpected EOF reading IPC payload attachment")
        else:
            attachment = b""
    return msg, attachment


def _write_all(fd: int, data: bytes) -> None:
    """Write all bytes in *data* to *fd*."""
    view = memoryview(data)
    written = 0
    total = len(data)
    while written < total:
        n = os.write(fd, view[written:])
        if n <= 0:
            raise BrokenPipeError("short zero-byte write on IPC response pipe")
        written += n


def _write_frame(
    fd: int,
    payload: dict[str, object],
    *,
    attachment: bytes | None = None,
) -> None:
    """Serialize *payload* with orjson and write a length-prefixed frame (plus raw attachment)."""
    body = _json_dumps(payload)
    _write_all(fd, FRAME_HEADER_STRUCT.pack(len(body)) + body)
    if attachment:
        _write_all(fd, attachment)


def _current_rss_bytes() -> int:
    """Return current process resident set size (RSS) in bytes.

    Reads ``/proc/self/statm`` on Linux and Mach ``task_info(MACH_TASK_BASIC_INFO)``
    ``resident_size`` on macOS so transient allocations that are released back to
    the OS do not trigger repeated recycles. Falls back to ``resource.getrusage``
    ``ru_maxrss`` (monotonic peak RSS) only when neither OS current-RSS source is
    available.
    """
    if sys.platform.startswith("linux"):
        try:
            with open("/proc/self/statm", encoding="ascii") as statm:
                parts = statm.read().split()
            if len(parts) >= 2:
                return int(parts[1]) * os.sysconf("SC_PAGE_SIZE")
        except (OSError, ValueError):
            pass
    elif sys.platform == "darwin":
        rss = _darwin_current_rss_bytes()
        if rss is not None:
            return rss
    usage = resource.getrusage(resource.RUSAGE_SELF)
    if sys.platform == "darwin":
        return int(usage.ru_maxrss)
    return int(usage.ru_maxrss) * 1024


def _minimal_encoder_error_frame(
    *,
    slot_id: int,
    generation: int,
    request_id: str,
    exc: Exception,
) -> dict[str, object]:
    """Build a minimal bounded error frame when encoding an error/control response fails."""
    err_cls = sanitize_surrogates(safe_type_name(exc))
    try:
        err_msg = sanitize_surrogates(str(render_exception(exc).message))
    except Exception:
        err_msg = "IPC response frame encoding failed"
    return _bound_error_frame(
        {
            "op": "error",
            "slot_id": slot_id,
            "generation": generation,
            "request_id": sanitize_surrogates(request_id),
            "error_class": err_cls,
            "fail_error_class": err_cls,
            "error_message": err_msg,
            "error_traceback": "",
            "is_non_retryable": False,
            "override_kind": None,
            "override_delay_seconds": None,
            "classifier_warnings": None,
            "is_system_exit": False,
            "exit_code": None,
            "rss_bytes": _current_rss_bytes(),
        }
    )


def _evaluate_retry_override(
    actor_ref: ActorRef[Any, Any],
    exc: BaseException,
    attempt: int,
    *,
    is_non_retryable: bool,
) -> tuple[str | None, float | None, list[dict[str, object]] | None]:
    """Run ``actor_ref.retry_classifier`` on the live exception under isolation.

    Returns ``(override_kind, override_delay_seconds, classifier_warnings)`` so
    any outer or composed inner hook failure or invalid-return warning (with
    ``classifier_index`` when emitted by :func:`~taskq.retry.compose_retry_classifiers`)
    is emitted on the parent worker's logger instead of being discarded inside
    the child stderr ring.
    """
    if is_non_retryable or actor_ref.retry_classifier is None:
        return None, None, None
    captured: list[dict[str, object]] = []
    token = _CLASSIFIER_WARNING_SINK.set(captured)
    try:
        override = actor_ref.retry_classifier(exc, attempt)
    except (KeyboardInterrupt, asyncio.CancelledError):
        raise
    except BaseException as hook_exc:
        captured.append(
            {
                "event": "retry-classifier-hook-failed",
                "error": sanitize_surrogates(safe_repr(hook_exc)),
            }
        )
        return None, None, captured[:_MAX_CLASSIFIER_WARNINGS]
    finally:
        _CLASSIFIER_WARNING_SINK.reset(token)

    warnings_out = captured[:_MAX_CLASSIFIER_WARNINGS] or None
    if override is None:
        return None, None, warnings_out
    shape_error = _override_shape_error(override)
    if shape_error is not None:
        captured.append(
            {
                "event": "retry-classifier-hook-invalid-return",
                "return_type": sanitize_surrogates(type(override).__name__),
                "detail": sanitize_surrogates(shape_error),
            }
        )
        return None, None, captured[:_MAX_CLASSIFIER_WARNINGS]
    delay_s: float | None = override.delay.total_seconds() if override.delay is not None else None
    return override.kind, delay_s, warnings_out


def _handle_init(
    msg: dict[str, object],
    *,
    slot_id: int,
    generation: int,
) -> tuple[str, dict[str, ActorRef[Any, Any]]]:
    """Process the ``init`` handshake, preloading and verifying all isolated actors."""
    if msg.get("op") != "init":
        raise ValueError(f"expected 'init' frame, got {msg.get('op')!r}")
    if not is_exact_int(msg.get("slot_id"), slot_id) or not is_exact_int(
        msg.get("generation"), generation
    ):
        raise ValueError(
            f"init fence mismatch: expected ({slot_id}, {generation}), "
            f"got ({msg.get('slot_id')!r}, {msg.get('generation')!r})"
        )
    request_id = msg.get("request_id")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("init frame missing valid request_id")

    extra_sys_path = msg.get("extra_sys_path")
    if isinstance(extra_sys_path, list):
        existing = set(sys.path)
        for entry in reversed(cast("list[object]", extra_sys_path)):
            if isinstance(entry, str) and entry and entry not in existing:
                sys.path.insert(0, entry)
                existing.add(entry)

    log_level = msg.get("log_level")
    log_format = msg.get("log_format")
    log_events_level = msg.get("log_events_level")
    setup_logging(
        level=log_level if isinstance(log_level, str) else "INFO",
        log_format=log_format if isinstance(log_format, str) else "json",
        events_level=log_events_level if isinstance(log_events_level, str) else "info",
    )
    redaction_enabled = msg.get("exception_redaction_enabled")
    if isinstance(redaction_enabled, bool):
        set_exception_redaction_enabled(redaction_enabled)
    msg_max_chars = msg.get("exception_message_max_chars")
    if isinstance(msg_max_chars, int) and not isinstance(msg_max_chars, bool) and msg_max_chars > 0:
        set_exception_message_max_chars(msg_max_chars)

    preload_modules = msg.get("preload_modules")
    if isinstance(preload_modules, list):
        for mod_name in cast("list[object]", preload_modules):
            if isinstance(mod_name, str) and mod_name:
                importlib.import_module(mod_name)

    raw_actors = msg.get("actors")
    if not isinstance(raw_actors, list):
        raise ValueError("init frame missing actors list")
    actors: dict[str, ActorRef[Any, Any]] = {}
    for entry in cast("list[object]", raw_actors):
        if not isinstance(entry, dict):
            raise ValueError("init actors entry must be an object")
        item = cast("dict[str, object]", entry)
        name = item.get("name")
        module_name = item.get("module")
        qualname = item.get("qualname")
        fingerprint = item.get("fingerprint")
        if (
            not isinstance(name, str)
            or not isinstance(module_name, str)
            or not isinstance(qualname, str)
            or not isinstance(fingerprint, str)
        ):
            raise ValueError("init actor entry missing required string fields")
        actors[name] = resolve_isolated_actor_ref(
            name=name,
            module_name=module_name,
            qualname=qualname,
            expected_fingerprint=fingerprint,
        )
    return request_id, actors


def _handle_exec(
    msg: dict[str, object],
    *,
    payload_bytes: bytes | None,
    actors: dict[str, ActorRef[Any, Any]],
    slot_id: int,
    generation: int,
) -> tuple[dict[str, object], bytes | None]:
    """Execute one isolated sync actor invocation and build ``(header, raw_result_bytes)``."""
    if not is_exact_int(msg.get("slot_id"), slot_id) or not is_exact_int(
        msg.get("generation"), generation
    ):
        raise ValueError(
            f"exec fence mismatch: expected ({slot_id}, {generation}), "
            f"got ({msg.get('slot_id')!r}, {msg.get('generation')!r})"
        )
    request_id = msg.get("request_id")
    actor_name = msg.get("actor")
    attempt = msg.get("attempt")
    result_max_bytes = msg.get("result_max_bytes")
    if (
        not isinstance(request_id, str)
        or not isinstance(actor_name, str)
        or payload_bytes is None
        or not isinstance(attempt, int)
        or isinstance(attempt, bool)
        or not isinstance(result_max_bytes, int)
        or isinstance(result_max_bytes, bool)
        or result_max_bytes < 1
    ):
        raise ValueError("malformed exec frame fields")

    actor_ref = actors.get(actor_name)
    if actor_ref is None:
        raise ValueError(f"unknown isolated actor {actor_name!r}")

    try:
        try:
            payload = actor_ref.payload_type.model_validate_json(payload_bytes)
        except ValidationError as val_exc:
            errs: list[dict[str, object]] = val_exc.errors(  # type: ignore[assignment]  # Why: pydantic ErrorDetails TypedDicts are valid dicts at runtime.
                include_url=False, include_input=False
            )
            raise PayloadValidationError(
                f"Payload validation failed for actor {actor_name!r}: {val_exc.title}",
                actor=actor_name,
                validation_errors=errs,
            ) from val_exc
        raw_result = actor_ref.fn(payload)
        encoded_result = _encode_isolated_result(raw_result, result_max_bytes)
    except Snooze as exc:
        return (
            {
                "op": "control",
                "slot_id": slot_id,
                "generation": generation,
                "request_id": request_id,
                "kind": "snooze",
                "delay_seconds": exc.delay.total_seconds(),
                "rss_bytes": _current_rss_bytes(),
            },
            None,
        )
    except RetryAfter as exc:
        return (
            {
                "op": "control",
                "slot_id": slot_id,
                "generation": generation,
                "request_id": request_id,
                "kind": "retry_after",
                "delay_seconds": exc.delay.total_seconds(),
                "consume_budget": exc.consume_budget,
                "rss_bytes": _current_rss_bytes(),
            },
            None,
        )
    except ReservationUnavailable as exc:
        return (
            _bound_frame_string_field(
                {
                    "op": "control",
                    "slot_id": slot_id,
                    "generation": generation,
                    "request_id": request_id,
                    "kind": "reservation_unavailable",
                    "bucket_name": sanitize_surrogates(exc.bucket_name),
                    "retry_after_seconds": exc.retry_after.total_seconds(),
                    "source": exc.source,
                    "reason": exc.reason,
                    "rss_bytes": _current_rss_bytes(),
                },
                field_name="bucket_name",
            ),
            None,
        )
    except asyncio.CancelledError as exc:
        return (
            _bound_frame_string_field(
                {
                    "op": "cancelled",
                    "slot_id": slot_id,
                    "generation": generation,
                    "request_id": request_id,
                    "message": sanitize_surrogates(str(exc)) if exc.args else None,
                    "rss_bytes": _current_rss_bytes(),
                },
                field_name="message",
            ),
            None,
        )
    except BaseException as exc:
        if isinstance(exc, KeyboardInterrupt):
            raise
        is_system_exit = isinstance(exc, SystemExit)
        exit_code: int | str | None = None
        if isinstance(exc, SystemExit):
            if isinstance(exc.code, str):
                exit_code = sanitize_surrogates(exc.code)
            elif isinstance(exc.code, int):
                exit_code = exc.code
            elif exc.code is not None:
                exit_code = sanitize_surrogates(str(exc.code))
        is_non_retryable = isinstance(
            exc, (*actor_ref.non_retryable_exceptions, *BUILTIN_NON_RETRYABLE_EXCEPTIONS)
        )
        remote_error_class = safe_type_name(exc)
        fail_error_class = (
            "PayloadValidationError"
            if isinstance(exc, (PayloadValidationError, ValidationError))
            else remote_error_class
        )
        override_kind, override_delay_seconds, classifier_warnings = _evaluate_retry_override(
            actor_ref, exc, attempt, is_non_retryable=is_non_retryable
        )
        # Render and scrub once via obs/_redact_exc (tors + Pydantic
        # include_input=False, include_url=False). Never ship raw_stacktrace,
        # exception args, or frame locals across the pipe.
        rendered = render_exception(exc)
        error_frame: dict[str, object] = {
            "op": "error",
            "slot_id": slot_id,
            "generation": generation,
            "request_id": request_id,
            "error_class": remote_error_class,
            "fail_error_class": fail_error_class,
            "error_message": sanitize_surrogates(str(rendered.message)),
            "error_traceback": sanitize_surrogates(str(rendered.stacktrace)),
            "is_non_retryable": is_non_retryable,
            "override_kind": override_kind,
            "override_delay_seconds": override_delay_seconds,
            "classifier_warnings": classifier_warnings,
            "is_system_exit": is_system_exit,
            "exit_code": exit_code,
            "rss_bytes": _current_rss_bytes(),
        }
        try:
            return _bound_error_frame(error_frame), None
        except (UnencodableValue, TypeError) as enc_exc:
            return (
                _minimal_encoder_error_frame(
                    slot_id=slot_id,
                    generation=generation,
                    request_id=request_id,
                    exc=enc_exc,
                ),
                None,
            )

    return (
        {
            "op": "ok",
            "slot_id": slot_id,
            "generation": generation,
            "request_id": request_id,
            "result_len": len(encoded_result) if encoded_result is not None else None,
            "rss_bytes": _current_rss_bytes(),
        },
        encoded_result,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``python -m taskq.worker._isolate_child``."""
    parser = argparse.ArgumentParser(prog="taskq.worker._isolate_child")
    parser.add_argument("--req-fd", type=int, required=True)
    parser.add_argument("--resp-fd", type=int, required=True)
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--slot-id", type=int, required=True)
    parser.add_argument("--generation", type=int, required=True)
    args = parser.parse_args(list(argv) if argv is not None else None)

    req_fd: int = args.req_fd
    resp_fd: int = args.resp_fd
    parent_pid: int = args.parent_pid
    slot_id: int = args.slot_id
    generation: int = args.generation

    # pass_fds clears FD_CLOEXEC so this child receives the pipes across exec;
    # immediately restore FD_CLOEXEC so exec'd descendants do not inherit the
    # pipes (fork-without-exec descendants still inherit open FDs and are
    # guarded by the parent-side proc.wait() race in _await_or_child_exit).
    os.set_inheritable(req_fd, False)
    os.set_inheritable(resp_fd, False)

    _arm_parent_death_signal(parent_pid)

    try:
        init_frame = _read_frame(req_fd)
        if init_frame is None:
            return 0
        init_msg, _ = init_frame
        request_id, actors = _handle_init(init_msg, slot_id=slot_id, generation=generation)
        _write_frame(
            resp_fd,
            {
                "op": "ready",
                "slot_id": slot_id,
                "generation": generation,
                "request_id": request_id,
                "pid": os.getpid(),
            },
        )
    except Exception as exc:
        rendered = render_exception(exc)
        with contextlib.suppress(OSError):
            _write_frame(
                resp_fd,
                _bound_error_frame(
                    {
                        "op": "init_error",
                        "slot_id": slot_id,
                        "generation": generation,
                        "error_class": safe_type_name(exc),
                        "error_message": sanitize_surrogates(str(rendered.message)),
                        "error_traceback": sanitize_surrogates(str(rendered.stacktrace)),
                    }
                ),
            )
        return 1

    while True:
        try:
            req_frame = _read_frame(req_fd)
        except EOFError:
            return 0
        if req_frame is None:
            return 0
        msg, payload_bytes = req_frame
        op = msg.get("op")
        if op != "exec":
            return 2
        response, attachment = _handle_exec(
            msg,
            payload_bytes=payload_bytes,
            actors=actors,
            slot_id=slot_id,
            generation=generation,
        )
        try:
            _write_frame(resp_fd, response, attachment=attachment)
        except (BrokenPipeError, OSError):
            return 0
        except (UnencodableValue, TypeError) as enc_exc:
            req_id = msg.get("request_id")
            fallback = _minimal_encoder_error_frame(
                slot_id=slot_id,
                generation=generation,
                request_id=req_id if isinstance(req_id, str) else "",
                exc=enc_exc,
            )
            try:
                _write_frame(resp_fd, fallback)
            except (BrokenPipeError, OSError):
                return 0


if __name__ == "__main__":
    raise SystemExit(main())
