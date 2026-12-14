"""Protocol, framing, validation, and backoff unit tests for isolated sync actors."""

from __future__ import annotations

import contextlib
import errno
import math
import os
import subprocess
import sys
from typing import Any, cast

import pytest
import structlog.testing
from pydantic import BaseModel

from taskq import (
    IsolatedProcessCrashedError,
    JobContext,
    actor,
)
from taskq._ids import new_job_id, new_uuid
from taskq._json import dumps as _json_dumps
from taskq.worker._isolate import (
    IsolatedProcessPool,
    _BoundedByteRing,
    _child_env,
    _drain_stream,
    _ProtocolViolationError,
    verify_isolated_actors_resolvable,
)
from taskq.worker._isolate_child import (
    MAX_HEADER_FRAME_BYTES,
)
from tests._isolate_actors import (
    ComputeInput,
    ComputeOutput,
    compute_isolated,
    unbound_isolated_actor,
)
from tests._isolate_helpers import (
    isolate_settings as _settings,
)
from tests._isolate_helpers import (
    open_isolated_pool as _open_pool,
)


class _SamplePayload(BaseModel):
    x: int


class _SampleDep:
    pass


@pytest.mark.parametrize("bad_value", [1, 0, "true", None], ids=["int1", "int0", "str", "none"])
def test_actor_isolate_rejects_non_bool(bad_value: object) -> None:
    def handler(payload: _SamplePayload) -> None:
        del payload

    with pytest.raises(TypeError, match="isolate must be a bool"):
        actor(isolate=bad_value)(handler)  # type: ignore[arg-type]


def test_actor_isolate_rejects_async_handler() -> None:
    async def async_handler(payload: _SamplePayload) -> None:
        del payload

    with pytest.raises(ValueError, match="async def"):
        actor(isolate=True)(async_handler)


def test_actor_isolate_rejects_job_context() -> None:
    def ctx_handler(payload: _SamplePayload, ctx: JobContext[_SamplePayload]) -> None:
        del payload, ctx

    ctx_handler.__qualname__ = "ctx_handler"
    with pytest.raises(ValueError, match="JobContext"):
        actor(isolate=True)(ctx_handler)


def test_actor_isolate_rejects_di_dependencies_naming_offenders() -> None:
    def di_handler(
        payload: _SamplePayload,
        *,
        beta_dep: _SampleDep,
        alpha_dep: _SampleDep,
    ) -> None:
        del payload, alpha_dep, beta_dep

    di_handler.__qualname__ = "di_handler"
    with pytest.raises(ValueError, match=r"alpha_dep, beta_dep"):
        actor(isolate=True)(di_handler)


def test_actor_isolate_rejects_lambda() -> None:
    with pytest.raises(ValueError, match="lambda"):
        actor(isolate=True)(lambda p: p)  # type: ignore[arg-type]


def test_actor_isolate_rejects_local_closure() -> None:
    def local_fn(payload: _SamplePayload) -> None:
        del payload

    with pytest.raises(ValueError, match="local functions"):
        actor(isolate=True)(local_fn)


def test_actor_isolate_rejects_main_and_missing_module() -> None:
    def main_fn(payload: _SamplePayload) -> None:
        del payload

    main_fn.__qualname__ = "main_fn"
    main_fn.__module__ = "__main__"
    with pytest.raises(ValueError, match="__main__"):
        actor(isolate=True)(main_fn)

    def orphan_fn(payload: _SamplePayload) -> None:
        del payload

    orphan_fn.__qualname__ = "orphan_fn"
    orphan_fn.__module__ = ""
    with pytest.raises(ValueError, match="cannot be imported"):
        actor(isolate=True)(orphan_fn)


def test_boot_resolvability_rejects_unbound_actor_and_non_posix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import taskq.worker._isolate as isolate_mod
    from tests._ns_patch import module_ns_proxy

    with pytest.raises(ValueError, match="expected an ActorRef"):
        verify_isolated_actors_resolvable({unbound_isolated_actor.name: unbound_isolated_actor})

    monkeypatch.setattr(isolate_mod, "os", module_ns_proxy(os, name="nt"))
    with pytest.raises(RuntimeError, match="POSIX"):
        verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})


def test_zero_cost_gate_returns_empty_when_no_isolated_actors() -> None:
    @actor
    async def plain_async(payload: ComputeInput) -> ComputeOutput:
        return ComputeOutput(result=payload.value, pid=os.getpid(), label="plain")

    assert verify_isolated_actors_resolvable({plain_async.name: plain_async}) == []
    assert verify_isolated_actors_resolvable({}) == []
    assert verify_isolated_actors_resolvable(None) == []


def test_isolate_modules_have_zero_asyncpg_transitive_import() -> None:
    code = (
        "import sys; "
        "import taskq.worker._isolate, taskq.worker._isolate_child, "
        "taskq.worker._result_encoding; "
        "assert 'asyncpg' not in sys.modules, list(k for k in sys.modules if 'asyncpg' in k)"
    )
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal argv invoking current Python interpreter to check import boundary.
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
        env=_child_env(),
    )
    assert proc.returncode == 0, proc.stderr


async def test_drain_stream_ignores_closed_pipe_and_logs_unexpected_errors() -> None:
    class _BrokenPipeStream:
        async def read(self, _n: int) -> bytes:
            raise BrokenPipeError("pipe closed")

    class _EbadfStream:
        async def read(self, _n: int) -> bytes:
            raise OSError(errno.EBADF, "bad file descriptor")

    class _UnexpectedErrorStream:
        async def read(self, _n: int) -> bytes:
            raise RuntimeError("unexpected decode error")

    ring = _BoundedByteRing()
    with structlog.testing.capture_logs() as quiet_logs:
        await _drain_stream(cast("Any", _BrokenPipeStream()), ring, slot_id=0, stream_name="stderr")
        await _drain_stream(cast("Any", _EbadfStream()), ring, slot_id=0, stream_name="stdout")
    assert quiet_logs == []

    with structlog.testing.capture_logs() as err_logs:
        await _drain_stream(
            cast("Any", _UnexpectedErrorStream()), ring, slot_id=1, stream_name="stderr"
        )
    assert len(err_logs) == 1
    assert err_logs[0]["event"] == "isolated-stream-drain-failed"
    assert err_logs[0]["slot_id"] == 1
    assert err_logs[0]["stream"] == "stderr"
    assert err_logs[0]["error_type"] == "RuntimeError"


def test_parse_response_rejects_malformed_protocol_frames() -> None:
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)

    with pytest.raises(_ProtocolViolationError, match="unknown response op"):
        pool._parse_response_frame({"op": "unknown_op"})

    # Attachment-length & result_len contract rejections.
    with pytest.raises(_ProtocolViolationError, match="unexpected result attachment"):
        pool._parse_response_frame({"op": "ok", "result_len": None}, result_bytes=b"{}")
    with pytest.raises(_ProtocolViolationError, match="result_len must be non-negative int"):
        pool._parse_response_frame({"op": "ok", "result_len": True}, result_bytes=b"{}")
    with pytest.raises(_ProtocolViolationError, match="attachment length mismatch"):
        pool._parse_response_frame({"op": "ok", "result_len": 10}, result_bytes=b"abc")

    # Control-frame rejections.
    with pytest.raises(_ProtocolViolationError, match="finite"):
        pool._parse_response_frame({"op": "control", "kind": "snooze", "delay_seconds": math.nan})
    with pytest.raises(_ProtocolViolationError, match="finite"):
        pool._parse_response_frame({"op": "control", "kind": "snooze", "delay_seconds": -1.0})
    with pytest.raises(_ProtocolViolationError, match="consume_budget must be bool"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "retry_after",
                "delay_seconds": 1.0,
                "consume_budget": "yes",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="bucket_name must be non-empty str"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "",
                "retry_after_seconds": 1.0,
                "source": "reservation",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="source invalid"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "b",
                "retry_after_seconds": 1.0,
                "source": "bogus",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="reason invalid"):
        pool._parse_response_frame(
            {
                "op": "control",
                "kind": "reservation_unavailable",
                "bucket_name": "b",
                "retry_after_seconds": 1.0,
                "source": "reservation",
                "reason": "bogus",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="unknown control kind"):
        pool._parse_response_frame({"op": "control", "kind": "pause"})

    # Cancelled & error frame rejections.
    with pytest.raises(_ProtocolViolationError, match="cancelled message must be str"):
        pool._parse_response_frame({"op": "cancelled", "message": 123})
    with pytest.raises(_ProtocolViolationError, match="malformed error response fields"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
            }
        )
    with pytest.raises(_ProtocolViolationError, match="invalid override_kind"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "ValueError",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
                "override_kind": "forever",
            }
        )
    with pytest.raises(_ProtocolViolationError, match="classifier_warnings must be list"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "ValueError",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
                "classifier_warnings": {"event": "bogus"},
            }
        )
    with pytest.raises(_ProtocolViolationError, match="unknown classifier_warning event"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "ValueError",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
                "classifier_warnings": [{"event": "bogus"}],
            }
        )
    with pytest.raises(_ProtocolViolationError, match="classifier_index must be non-negative int"):
        pool._parse_response_frame(
            {
                "op": "error",
                "error_class": "ValueError",
                "error_message": "boom",
                "error_traceback": "tb",
                "is_non_retryable": False,
                "classifier_warnings": [
                    {
                        "event": "retry-classifier-hook-failed",
                        "classifier_index": True,
                        "error": "boom",
                    }
                ],
            }
        )


async def test_boolean_fence_values_rejected_as_fence_mismatch() -> None:
    """JSON booleans (e.g. ``True`` for ``slot_id == 1``) are rejected as
    ``fence_mismatch`` instead of matching integer fence tokens."""
    async with _open_pool(
        [compute_isolated],
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="2",
    ) as pool:
        # Acquire slot 0 and hold it so execute() uses slot 1 (slot_id == 1).
        held = await pool._acquire_slot()
        try:

            async def _bool_fence_read(
                s: Any, *, max_result_bytes: int | None = None
            ) -> tuple[dict[str, object], bytes | None]:
                del max_result_bytes
                # Send generation=True (bool) matching int 1 to test strict type narrowing.
                return (
                    {
                        "op": "ok",
                        "slot_id": True if s.slot_id == 1 else s.slot_id,
                        "generation": True,
                        "request_id": "ignored",
                        "result_len": None,
                    },
                    None,
                )

            orig_read = pool._read_frame
            pool._read_frame = _bool_fence_read  # type: ignore[method-assign]
            try:
                with pytest.raises(IsolatedProcessCrashedError) as exc_info:
                    await pool.execute(
                        actor_name=compute_isolated.name,
                        job_id=new_job_id(),
                        attempt=1,
                        payload_json=ComputeInput(value=1).model_dump_json(),
                        result_max_bytes=pool._settings.result_max_bytes,
                    )
                assert exc_info.value.reason == "fence_mismatch"
            finally:
                pool._read_frame = orig_read  # type: ignore[method-assign]
        finally:
            pool._release_unstarted_slot(held)


def test_child_loop_encoder_backstop_returns_bounded_error_without_killing_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unexpected encoder error while serializing a response frame in
    ``_isolate_child.main`` falls back to a minimal bounded ``error`` frame and
    keeps the child loop alive for subsequent requests."""
    import taskq.worker._isolate_child as child_mod

    req_rfd, req_wfd = os.pipe()
    resp_rfd, resp_wfd = os.pipe()
    try:
        spec = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})[0]
        init_req_id = str(new_uuid())
        bad_req_id = str(new_uuid())
        good_req_id = str(new_uuid())

        orig_handle_exec = child_mod._handle_exec
        injected = False

        def _inject_unencodable_once(
            msg: dict[str, object], **kwargs: Any
        ) -> tuple[dict[str, object], bytes | None]:
            nonlocal injected
            if not injected and msg.get("request_id") == bad_req_id:
                injected = True
                return (
                    {
                        "op": "error",
                        "slot_id": 0,
                        "generation": 1,
                        "request_id": bad_req_id,
                        "bad": object(),
                    },
                    None,
                )
            return orig_handle_exec(msg, **kwargs)

        monkeypatch.setattr(child_mod, "_handle_exec", _inject_unencodable_once)

        child_mod._write_frame(
            req_wfd,
            {
                "op": "init",
                "slot_id": 0,
                "generation": 1,
                "request_id": init_req_id,
                "preload_modules": [spec.module],
                "actors": [
                    {
                        "name": spec.name,
                        "module": spec.module,
                        "qualname": spec.qualname,
                        "fingerprint": spec.fingerprint,
                    }
                ],
                "extra_sys_path": [],
            },
        )
        bad_payload = ComputeInput(value=1).model_dump_json().encode("utf-8")
        child_mod._write_frame(
            req_wfd,
            {
                "op": "exec",
                "slot_id": 0,
                "generation": 1,
                "request_id": bad_req_id,
                "actor": compute_isolated.name,
                "attempt": 1,
                "payload_len": len(bad_payload),
                "result_max_bytes": 65536,
            },
            attachment=bad_payload,
        )
        good_payload = ComputeInput(value=11).model_dump_json().encode("utf-8")
        child_mod._write_frame(
            req_wfd,
            {
                "op": "exec",
                "slot_id": 0,
                "generation": 1,
                "request_id": good_req_id,
                "actor": compute_isolated.name,
                "attempt": 1,
                "payload_len": len(good_payload),
                "result_max_bytes": 65536,
            },
            attachment=good_payload,
        )
        os.close(req_wfd)
        req_wfd = -1

        rc = child_mod.main(
            [
                "--req-fd",
                str(req_rfd),
                "--resp-fd",
                str(resp_wfd),
                "--parent-pid",
                "0",
                "--slot-id",
                "0",
                "--generation",
                "1",
            ]
        )
        assert rc == 0
        os.close(resp_wfd)
        resp_wfd = -1

        ready_frame = child_mod._read_frame(resp_rfd)
        assert ready_frame is not None and ready_frame[0]["op"] == "ready"
        err_read = child_mod._read_frame(resp_rfd)
        assert err_read is not None
        err_frame = err_read[0]
        assert err_frame["op"] == "error"
        assert err_frame["request_id"] == bad_req_id
        assert err_frame["error_class"] == "UnencodableValue"
        ok_read = child_mod._read_frame(resp_rfd)
        assert ok_read is not None
        ok_frame = ok_read[0]
        assert ok_frame["op"] == "ok"
        assert ok_frame["request_id"] == good_req_id
        raw_len = ok_frame["result_len"]
        assert isinstance(raw_len, int)
        attachment = child_mod._read_exact(resp_rfd, raw_len)
        assert attachment is not None
        out = compute_isolated.result_adapter.validate_json(attachment)
        assert out is not None and out.result == 22
    finally:
        for fd in (req_rfd, req_wfd, resp_rfd, resp_wfd):
            if fd >= 0:
                with contextlib.suppress(OSError):
                    os.close(fd)


def test_bound_frame_string_field_enforces_header_cap_on_escape_dense_strings() -> None:
    """``_bound_frame_string_field`` bounds control/cancelled string payloads below
    ``MAX_HEADER_FRAME_BYTES`` even when every character expands under JSON escaping."""
    from taskq.worker._isolate_child import _bound_frame_string_field

    raw_escaped = '"' * (MAX_HEADER_FRAME_BYTES + 4096)
    cancelled_frame: dict[str, object] = {
        "op": "cancelled",
        "slot_id": 0,
        "generation": 1,
        "request_id": "req-1",
        "message": raw_escaped,
        "rss_bytes": 1024,
    }
    bounded_cancel = _bound_frame_string_field(cancelled_frame, field_name="message")
    assert len(_json_dumps(bounded_cancel)) <= MAX_HEADER_FRAME_BYTES
    assert isinstance(bounded_cancel["message"], str)
    assert bounded_cancel["message"].endswith("... [truncated]")

    reservation_frame: dict[str, object] = {
        "op": "control",
        "slot_id": 0,
        "generation": 1,
        "request_id": "req-2",
        "kind": "reservation_unavailable",
        "bucket_name": "b" * (MAX_HEADER_FRAME_BYTES + 4096),
        "retry_after_seconds": 5.0,
        "source": "reservation",
        "rss_bytes": 1024,
    }
    bounded_res = _bound_frame_string_field(reservation_frame, field_name="bucket_name")
    assert len(_json_dumps(bounded_res)) <= MAX_HEADER_FRAME_BYTES
    assert isinstance(bounded_res["bucket_name"], str)
    assert len(bounded_res["bucket_name"]) > 0
    assert bounded_res["bucket_name"].endswith("... [truncated]")


def test_respawn_backoff_jitter_bounds_and_seed_variation() -> None:
    """Respawn exponential backoff applies bounded jitter that varies across RNG seeds
    and stays deterministic for a fixed seed."""
    import random

    from taskq.worker._isolate import (
        _RESPAWN_BACKOFF_INITIAL_SECS,
        _RESPAWN_BACKOFF_JITTER,
        _RESPAWN_BACKOFF_MAX_SECS,
    )

    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")

    pool_a = IsolatedProcessPool(
        specs=specs,
        settings=settings,
        rng=random.Random(101),  # noqa: S311  # Why: deterministic RNG seed for jitter test, not cryptography.
    )
    pool_a_repeat = IsolatedProcessPool(
        specs=specs,
        settings=settings,
        rng=random.Random(101),  # noqa: S311  # Why: deterministic RNG seed for jitter test, not cryptography.
    )
    pool_b = IsolatedProcessPool(
        specs=specs,
        settings=settings,
        rng=random.Random(202),  # noqa: S311  # Why: deterministic RNG seed for jitter test, not cryptography.
    )

    seq_a = [pool_a._respawn_delay_seconds(failures) for failures in (1, 2, 3, 5, 10, 50)]
    seq_a_repeat = [
        pool_a_repeat._respawn_delay_seconds(failures) for failures in (1, 2, 3, 5, 10, 50)
    ]
    seq_b = [pool_b._respawn_delay_seconds(failures) for failures in (1, 2, 3, 5, 10, 50)]

    assert seq_a == seq_a_repeat, "fixed seed must yield deterministic backoff delays"
    assert seq_a != seq_b, "distinct RNG seeds must spread respawn delays"

    for failures, delay_a, delay_b in zip((1, 2, 3, 5, 10, 50), seq_a, seq_b, strict=True):
        expected_raw = min(
            _RESPAWN_BACKOFF_INITIAL_SECS * (2.0 ** (failures - 1)),
            _RESPAWN_BACKOFF_MAX_SECS,
        )
        lo = expected_raw * (1.0 - _RESPAWN_BACKOFF_JITTER)
        hi = expected_raw * (1.0 + _RESPAWN_BACKOFF_JITTER)
        assert lo <= delay_a <= hi
        assert lo <= delay_b <= hi


def test_bounded_byte_ring_scrubs_uri_straddling_8kib_cut_and_logger_redacts_stderr_tail() -> None:
    """``_BoundedByteRing.tail_text`` scrubs credentials before applying the
    final 8 KiB tail bound (so a URI straddling the 8 KiB cut never leaks its
    password), and ``stderr_tail`` is registered in ``EXCEPTION_TRACEBACK_FIELDS``
    for automatic logger-boundary redaction without 2000-char message truncation."""
    from taskq.obs._redact_exc import EXCEPTION_TRACEBACK_FIELDS
    from taskq.obs._structlog import _scrub_exception_fields

    ring = _BoundedByteRing(capacity=8192)
    uri = "postgresql://user:BoundarySecret777@db.example.com:5432/app"
    # Position the URI so "postgresql://" falls BEFORE the -8192 byte cut while
    # "BoundarySecret777@db.example.com:5432/app" falls AFTER the -8192 cut.
    suffix = "Z" * (8192 - len("user:BoundarySecret777@db.example.com:5432/app\n"))
    stream_bytes = (f"prefix-{uri}\n{suffix}").encode()
    assert len(stream_bytes) > 8192
    # Confirm raw tail slicing without pre-scrubbing WOULD split the URI scheme.
    raw_cut = stream_bytes[-8192:].decode("utf-8", errors="replace")
    assert "postgresql://" not in raw_cut
    assert "BoundarySecret777" in raw_cut

    ring.append(stream_bytes)
    tail = ring.tail_text()
    assert len(tail.encode("utf-8")) <= 8192
    assert "BoundarySecret777" not in tail
    assert "***@db.example.com:5432/app" in tail

    # Logger-boundary redaction automatically scrubs raw stderr_tail strings
    # without applying the 2000-char message cap.
    assert "stderr_tail" in EXCEPTION_TRACEBACK_FIELDS
    raw_long_stderr = ("A" * 2500) + " postgresql://u:LoggerSecret888@host/db"
    event_dict: dict[str, object] = {"event": "test-stderr", "stderr_tail": raw_long_stderr}
    scrubbed = _scrub_exception_fields(None, "warning", event_dict)
    scrubbed_tail = str(scrubbed["stderr_tail"])
    assert "LoggerSecret888" not in scrubbed_tail
    assert "postgresql://u:***@host/db" in scrubbed_tail
    assert len(scrubbed_tail) > 2500


def _read_child_frame_from_bytes(
    wire_bytes: bytes,
) -> tuple[dict[str, object], bytes | None] | None:
    from taskq.worker._isolate_child import _read_frame

    rfd, wfd = os.pipe()
    try:
        view = memoryview(wire_bytes)
        written = 0
        while written < len(wire_bytes):
            written += os.write(wfd, view[written:])
        os.close(wfd)
        wfd = -1
        return _read_frame(rfd)
    finally:
        os.close(rfd)
        if wfd >= 0:
            os.close(wfd)


@pytest.mark.parametrize(
    "bad_payload_len",
    ["12", 1.5, None, -1, True, False],
    ids=["str", "float", "none", "negative", "bool_true", "bool_false"],
)
def test_child_read_frame_rejects_invalid_payload_len(bad_payload_len: object) -> None:
    from taskq.worker._isolate_child import FRAME_HEADER_STRUCT

    body = _json_dumps({"op": "exec", "payload_len": bad_payload_len})
    wire = FRAME_HEADER_STRUCT.pack(len(body)) + body
    with pytest.raises(ValueError, match="payload_len must be non-negative int"):
        _read_child_frame_from_bytes(wire)


def test_child_read_frame_rejects_combined_frame_overflow_and_truncated_attachment() -> None:
    from taskq.worker._isolate_child import FRAME_HEADER_STRUCT, MAX_INBOUND_FRAME_BYTES

    # Combined header + payload_len exceeding MAX_INBOUND_FRAME_BYTES fails before reading attachment.
    overflow_body = _json_dumps({"op": "exec", "payload_len": MAX_INBOUND_FRAME_BYTES})
    overflow_wire = FRAME_HEADER_STRUCT.pack(len(overflow_body)) + overflow_body
    with pytest.raises(ValueError, match="inbound IPC request size"):
        _read_child_frame_from_bytes(overflow_wire)

    # Zero attachment bytes following a positive payload_len raises EOFError.
    missing_body = _json_dumps({"op": "exec", "payload_len": 16})
    missing_wire = FRAME_HEADER_STRUCT.pack(len(missing_body)) + missing_body
    with pytest.raises(EOFError, match="unexpected EOF reading IPC payload attachment"):
        _read_child_frame_from_bytes(missing_wire)

    # Partial attachment bytes raise truncated-frame EOFError.
    partial_wire = FRAME_HEADER_STRUCT.pack(len(missing_body)) + missing_body + b"abc"
    with pytest.raises(EOFError, match=r"truncated IPC frame \(3/16 bytes read\)"):
        _read_child_frame_from_bytes(partial_wire)


async def test_parent_read_frame_raw_rejects_malformed_json_types_zero_len_and_bad_result_len() -> (
    None
):
    import asyncio

    from taskq.worker._isolate import _WorkerSlot
    from taskq.worker._isolate_child import FRAME_HEADER_STRUCT

    settings = _settings(TASKQ_MAX_CONCURRENCY="1", TASKQ_ISOLATE_POOL_SIZE="1")
    specs = verify_isolated_actors_resolvable({compute_isolated.name: compute_isolated})
    pool = IsolatedProcessPool(specs=specs, settings=settings)

    def _slot_with_wire(raw: bytes) -> _WorkerSlot:
        reader = asyncio.StreamReader()
        reader.feed_data(raw)
        reader.feed_eof()
        return _WorkerSlot(slot_id=0, reader=reader)

    # 1. Zero-length header frame rejected as frame_too_large.
    with pytest.raises(_ProtocolViolationError, match="header frame size 0") as zero_exc:
        await pool._read_frame_raw(_slot_with_wire(FRAME_HEADER_STRUCT.pack(0)))
    assert zero_exc.value.reason == "frame_too_large"

    # 2. Malformed JSON rejected as protocol_error.
    bad_json = b"{not-json"
    with pytest.raises(_ProtocolViolationError, match="malformed JSON frame") as json_exc:
        await pool._read_frame_raw(
            _slot_with_wire(FRAME_HEADER_STRUCT.pack(len(bad_json)) + bad_json)
        )
    assert json_exc.value.reason == "protocol_error"

    # 3. Non-object JSON bodies (list, int, str) rejected as protocol_error.
    for non_obj in (b"[1, 2, 3]", b"42", b'"hello"'):
        with pytest.raises(_ProtocolViolationError, match="must be a JSON object") as obj_exc:
            await pool._read_frame_raw(
                _slot_with_wire(FRAME_HEADER_STRUCT.pack(len(non_obj)) + non_obj)
            )
        assert obj_exc.value.reason == "protocol_error"

    # 4. Invalid / negative / boolean result_len rejected as protocol_error.
    for bad_result_len in ("5", -1, True, False, 1.5):
        body = _json_dumps({"op": "ok", "result_len": bad_result_len})
        with pytest.raises(
            _ProtocolViolationError, match="result_len must be non-negative int or null"
        ) as res_exc:
            await pool._read_frame_raw(_slot_with_wire(FRAME_HEADER_STRUCT.pack(len(body)) + body))
        assert res_exc.value.reason == "protocol_error"
