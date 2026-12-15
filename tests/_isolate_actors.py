"""Importable ``@actor(isolate=True)`` fixtures for real-process isolation tests."""

from __future__ import annotations

import asyncio
import mmap
import os
import signal
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from taskq import (
    RateLimitCostError,
    ReservationUnavailable,
    RetryAfter,
    RetryOverride,
    RetryPolicy,
    Snooze,
    TaskQError,
    actor,
    compose_retry_classifiers,
)
from taskq.worker._isolate_child import _current_rss_bytes


class ComputeInput(BaseModel):
    value: int
    label: str = "ok"


class ComputeOutput(BaseModel):
    result: int
    pid: int
    label: str


class SpinInput(BaseModel):
    duration_seconds: float
    ignore_sigterm: bool = False
    marker_file: str | None = None
    stderr_message: str | None = None


class SpinOutput(BaseModel):
    pid: int
    iterations: int


class ControlInput(BaseModel):
    action: str
    delay_seconds: float = 5.0
    consume_budget: bool = True
    bucket_name: str = "api-bucket"
    source: str = "reservation"
    status_code: int = 500
    retry_after_seconds: float | None = None
    secret_text: str = ""
    exit_code: int = 42


class FloodInput(BaseModel):
    bytes_per_stream: int


class FloodOutput(BaseModel):
    pid: int
    written: int


class OversizedInput(BaseModel):
    size_bytes: int


class OversizedOutput(BaseModel):
    blob: str


class RowsInput(BaseModel):
    rows: int


class RowsOutput(BaseModel):
    rows: list[str]


class WrongShapeOutput(BaseModel):
    count: int
    label: str


class PersistedHookOutput(BaseModel):
    token: SecretStr
    label: str
    internal_note: str = Field(default="default-note", exclude=True)


class AliasedExtraInput(BaseModel):
    model_config = ConfigDict(extra="allow")

    tenant_id: str = Field(alias="tenantId")
    note: str = ""


class ExtensibleInput(BaseModel):
    model_config = ConfigDict(extra="allow")

    item: str


class DescendantHelperInput(BaseModel):
    marker_path: str
    helper_seconds: int = 10
    block_seconds: float = 30.0


class ForkDescendantInput(BaseModel):
    descendant_pid_file: str
    sleep_seconds: float = 30.0
    die_mode: str = "exit"


class SurrogateInput(BaseModel):
    value: int = 1


class ParityModelOutput(BaseModel):
    count: int
    tags: list[str]
    nested: dict[str, int]


class LargeErrorInput(BaseModel):
    message: str


class BatchItem(BaseModel):
    id: int
    name: str


class BatchInput(BaseModel):
    items: list[BatchItem]


class MemoryFootprintInput(BaseModel):
    mode: str
    size_mb: int = 0


class MemoryFootprintOutput(BaseModel):
    pid: int
    rss_bytes: int


_RETAINED_MMAPS: list[mmap.mmap] = []


class CustomNonRetryableError(RuntimeError):
    """Domain error declared non-retryable on an isolated actor."""


class ApiStatusError(RuntimeError):
    """Error carrying HTTP status and retry-after attributes for classifier inspection."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after_seconds = retry_after_seconds


def classify_api_status(exc: BaseException, _attempt: int) -> RetryOverride | None:
    if isinstance(exc, ApiStatusError):
        if exc.status_code == 429:
            delay = (
                timedelta(seconds=exc.retry_after_seconds)
                if exc.retry_after_seconds is not None
                else None
            )
            return RetryOverride(kind="indefinite", delay=delay)
        if exc.status_code == 404:
            return RetryOverride(kind="non_retryable")
    return None


def deny_all_classifier(_exc: BaseException, _attempt: int) -> RetryOverride | None:
    """Classifier that marks every exception non-retryable; must be bypassed on process crash."""
    return RetryOverride(kind="non_retryable")


def raising_classifier(_exc: BaseException, _attempt: int) -> RetryOverride | None:
    raise RuntimeError("classifier hook crashed")


def invalid_return_classifier(_exc: BaseException, _attempt: int) -> RetryOverride | None:
    return "not-a-retry-override"  # type: ignore[return-value]  # Why: deliberate malformed return to verify parent warning propagation.


def negative_delay_classifier(_exc: BaseException, _attempt: int) -> RetryOverride | None:
    """Returns a model_construct'd RetryOverride with a negative delay to test shape rejection."""
    return RetryOverride.model_construct(kind="transient", delay=timedelta(seconds=-1))


def noop_classifier(_exc: BaseException, _attempt: int) -> RetryOverride | None:
    """Always defers to the next classifier in a composition."""
    return None


def transient_delay_classifier(_exc: BaseException, _attempt: int) -> RetryOverride | None:
    """Returns a deterministic transient override so composed fallthrough is observable."""
    return RetryOverride(kind="transient", delay=timedelta(seconds=7))


composed_raising_classifier = compose_retry_classifiers(
    raising_classifier,
    transient_delay_classifier,
)
composed_invalid_return_classifier = compose_retry_classifiers(
    noop_classifier,
    invalid_return_classifier,
    transient_delay_classifier,
)


@actor(isolate=True)
def compute_isolated(payload: ComputeInput) -> ComputeOutput:
    return ComputeOutput(result=payload.value * 2, pid=os.getpid(), label=payload.label)


@actor(isolate=True)
def spin_gil_isolated(payload: SpinInput) -> SpinOutput:
    if payload.ignore_sigterm:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if payload.stderr_message:
        sys.stderr.write(f"{payload.stderr_message}\n")
        sys.stderr.flush()
    if payload.marker_file:
        tmp_path = f"{payload.marker_file}.tmp.{os.getpid()}"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
        os.replace(tmp_path, payload.marker_file)
    deadline = time.monotonic() + payload.duration_seconds
    iterations = 0
    acc = 0
    while time.monotonic() < deadline:
        # Pure Python CPU loop holding the GIL continuously.
        for i in range(5_000):
            acc = (acc + i * i) & 0xFFFFFFFF
        iterations += 1
    return SpinOutput(pid=os.getpid(), iterations=iterations + (acc & 0))


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    non_retryable_exceptions=(CustomNonRetryableError,),
    retry_classifier=classify_api_status,
)
def control_and_error_isolated(payload: ControlInput) -> ComputeOutput:
    if payload.action == "snooze":
        raise Snooze(timedelta(seconds=payload.delay_seconds))
    if payload.action == "retry_after":
        raise RetryAfter(
            timedelta(seconds=payload.delay_seconds),
            consume_budget=payload.consume_budget,
        )
    if payload.action == "reservation":
        src = "rate_limit" if payload.source == "rate_limit" else "reservation"
        raise ReservationUnavailable(
            payload.bucket_name,
            timedelta(seconds=payload.delay_seconds),
            source=src,
        )
    if payload.action == "non_retryable":
        raise CustomNonRetryableError(f"domain refusal {payload.secret_text}")
    if payload.action == "api_status":
        raise ApiStatusError(
            f"upstream status {payload.status_code} {payload.secret_text}",
            status_code=payload.status_code,
            retry_after_seconds=payload.retry_after_seconds,
        )
    if payload.action == "system_exit":
        raise SystemExit(payload.exit_code)
    if payload.action == "pydantic_validation":
        # Trigger a pydantic ValidationError carrying a sensitive input value.
        ComputeInput.model_validate({"value": payload.secret_text})
    if payload.action == "rate_limit_cost":
        raise RateLimitCostError(f"invalid per-job cost: {payload.secret_text}")
    if payload.action == "write_stderr":
        sys.stderr.write(f"{payload.secret_text}\n")
        sys.stderr.flush()
        return ComputeOutput(result=1, pid=os.getpid(), label="stderr-written")
    if payload.action == "sigkill":
        if payload.secret_text:
            sys.stderr.write(f"fatal crash context: {payload.secret_text}\n")
            sys.stderr.flush()
        os.kill(os.getpid(), signal.SIGKILL)
    return ComputeOutput(result=1, pid=os.getpid(), label=payload.action)


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=deny_all_classifier,
)
def crash_with_deny_classifier(payload: ControlInput) -> ComputeOutput:
    if payload.action == "sigkill":
        if payload.secret_text:
            sys.stderr.write(f"crash stderr token: {payload.secret_text}\n")
            sys.stderr.flush()
        os.kill(os.getpid(), signal.SIGKILL)
    if payload.action == "value_error":
        raise ValueError("ordinary error")
    return ComputeOutput(result=7, pid=os.getpid(), label="ok")


@actor(isolate=True)
def flood_streams_isolated(payload: FloodInput) -> FloodOutput:
    chunk = "X" * 4096
    written = 0
    while written < payload.bytes_per_stream:
        sys.stdout.write(chunk)
        sys.stderr.write(chunk)
        written += len(chunk)
    sys.stdout.flush()
    sys.stderr.flush()
    return FloodOutput(pid=os.getpid(), written=written)


@actor(isolate=True)
def oversized_result_isolated(payload: OversizedInput) -> OversizedOutput:
    return OversizedOutput(blob="A" * payload.size_bytes)


@actor(isolate=True)
def quote_dense_result_isolated(payload: RowsInput) -> RowsOutput:
    """Realistic quote-dense result with many short strings."""
    return RowsOutput(rows=[f"r{i}" for i in range(payload.rows)])


@actor(isolate=True)
def escape_dense_result_isolated(payload: OversizedInput) -> OversizedOutput:
    """Result consisting entirely of double quotes that expand under JSON escaping."""
    return OversizedOutput(blob='"' * payload.size_bytes)


@actor(isolate=True)
def wrong_shape_isolated(payload: ComputeInput) -> WrongShapeOutput:
    """Returns a dict that does not match its declared return annotation."""
    return {"value": payload.value}  # type: ignore[return-value]  # Why: exercises parent-side result_adapter validation failure.


@actor(isolate=True)
def masked_and_excluded_isolated(payload: ComputeInput) -> PersistedHookOutput:
    """Returns a model with a SecretStr and an excluded field."""
    return PersistedHookOutput(
        token=SecretStr("real-secret-value"),
        label=payload.label,
        internal_note="child-only-note",
    )


@actor(isolate=True)
def side_effect_only_isolated(payload: ComputeInput) -> None:
    """Isolated actor returning None (null stored result)."""
    del payload


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
)
def cancelled_in_body_isolated(payload: ComputeInput) -> ComputeOutput:
    """Isolated actor that abandons its work by raising asyncio.CancelledError."""
    raise asyncio.CancelledError(f"abandoned:{payload.label}")


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=raising_classifier,
)
def raising_classifier_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"actor failure {payload.value}")


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=invalid_return_classifier,
)
def invalid_return_classifier_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"actor failure {payload.value}")


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=composed_raising_classifier,
)
def composed_raising_classifier_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"composed raise failure {payload.value}")


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=composed_invalid_return_classifier,
)
def composed_invalid_return_classifier_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"composed invalid failure {payload.value}")


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    non_retryable_exceptions=(TaskQError,),
)
def non_retryable_taskq_error_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"ordinary retryable runtime failure {payload.value}")


def attempt_aware_classifier(_exc: BaseException, attempt: int) -> RetryOverride | None:
    """Marks failures non-retryable once ``attempt >= 2`` to pin attempt forwarding."""
    if attempt >= 2:
        return RetryOverride(kind="non_retryable")
    return RetryOverride(kind="transient", delay=timedelta(seconds=3))


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=5, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=attempt_aware_classifier,
)
def attempt_aware_classifier_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"attempt-sensitive failure {payload.value}")


@actor(isolate=True)
def aliased_extra_payload_isolated(payload: AliasedExtraInput) -> dict[str, object]:
    return {
        "tenant_id": payload.tenant_id,
        "note": payload.note,
        "extra": dict(payload.model_extra or {}),
        "pid": os.getpid(),
    }


@actor(isolate=True)
def extensible_payload_isolated(payload: ExtensibleInput) -> dict[str, object]:
    return {
        "item": payload.item,
        "extra": dict(payload.model_extra or {}),
        "pid": os.getpid(),
    }


@actor(isolate=True)
def large_error_isolated(payload: LargeErrorInput) -> None:
    raise ValueError(payload.message)


@actor(isolate=True)
def large_system_exit_isolated(payload: LargeErrorInput) -> None:
    raise SystemExit(payload.message)


@actor(isolate=True)
def large_cancelled_isolated(payload: LargeErrorInput) -> None:
    raise asyncio.CancelledError(payload.message)


@actor(isolate=True)
def large_reservation_isolated(payload: LargeErrorInput) -> None:
    raise ReservationUnavailable(payload.message, timedelta(seconds=5), source="reservation")


@actor(
    isolate=True,
    retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=1), jitter=0.0),
    retry_classifier=negative_delay_classifier,
)
def negative_delay_classifier_isolated(payload: ComputeInput) -> ComputeOutput:
    raise RuntimeError(f"negative-delay failure {payload.value}")


@actor(isolate=True)
def spawn_descendant_and_sleep_isolated(payload: DescendantHelperInput) -> None:
    """Spawn a descendant with ``close_fds=False`` and block so parent can SIGKILL this child."""
    subprocess.Popen(  # noqa: S603  # Why: fixed argv invoking current Python interpreter to sleep; no untrusted input.
        [sys.executable, "-c", f"import time; time.sleep({payload.helper_seconds})"],
        close_fds=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    Path(payload.marker_path).write_text("helper-spawned", encoding="utf-8")
    time.sleep(payload.block_seconds)


@actor(isolate=True)
def fork_descendant_and_die_isolated(payload: ForkDescendantInput) -> None:
    """Fork a descendant without exec so it inherits pipe FDs despite ``FD_CLOEXEC``,
    then exit abruptly so the parent must detect child death independently of pipe EOF."""
    child_pid = os.fork()
    if child_pid == 0:
        tmp_path = f"{payload.descendant_pid_file}.tmp.{os.getpid()}"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
        os.replace(tmp_path, payload.descendant_pid_file)
        time.sleep(payload.sleep_seconds)
        os._exit(0)
    marker = Path(payload.descendant_pid_file)
    deadline = time.monotonic() + 5.0
    while not marker.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    if payload.die_mode == "sigkill":
        os.kill(os.getpid(), signal.SIGKILL)
    os._exit(1)


_SURROGATE = "\udcff"


@actor(isolate=True)
def system_exit_with_surrogate(payload: SurrogateInput) -> None:
    """Raise ``SystemExit`` carrying a lone surrogate (e.g. from ``os.fsdecode``)."""
    del payload
    raise SystemExit(f"unexpected file {_SURROGATE}.csv")


@actor(isolate=True)
def cancelled_with_surrogate(payload: SurrogateInput) -> None:
    """Raise ``asyncio.CancelledError`` carrying a lone surrogate."""
    del payload
    raise asyncio.CancelledError(f"aborted {_SURROGATE}.csv")


@actor(isolate=True)
def reservation_unavailable_with_surrogate(payload: SurrogateInput) -> None:
    """Raise ``ReservationUnavailable`` whose bucket name carries a lone surrogate.

    The ``key_capacity`` reason rides the same control frame, so the surrogate
    test proves the reason crosses the pipe instead of being re-derived as the
    default.
    """
    del payload
    raise ReservationUnavailable(
        f"bucket-{_SURROGATE}",
        timedelta(seconds=2.0),
        source="reservation",
        reason="key_capacity",
    )


@actor(isolate=True)
def parity_model_isolated(payload: ComputeInput) -> ParityModelOutput:
    """Return a structured Pydantic model for in-process vs isolated byte-parity checks."""
    return ParityModelOutput(
        count=payload.value,
        tags=[payload.label, "iso"],
        nested={"a": payload.value, "b": payload.value + 1},
    )


@actor(isolate=True)
def parity_dict_isolated(payload: ComputeInput) -> dict[str, object]:
    """Return a raw dict for in-process vs isolated byte-parity checks."""
    return {"label": payload.label, "value": payload.value, "items": [1, 2, 3]}


@actor(isolate=True)
def parity_scalar_isolated(payload: ComputeInput) -> int:
    """Return a non-dict/non-model scalar (encodes to ``None`` in both paths)."""
    return payload.value * 3


@actor(isolate=True)
def parity_list_isolated(payload: ComputeInput) -> list[int]:
    """Return a non-dict/non-model list (encodes to ``None`` in both paths)."""
    return [payload.value, payload.value + 1]


@actor(isolate=True)
def batch_payload_isolated(payload: BatchInput) -> dict[str, object]:
    return {"count": len(payload.items)}


@actor(isolate=True)
def memory_footprint_isolated(payload: MemoryFootprintInput) -> MemoryFootprintOutput:
    size_bytes = payload.size_mb * 1024 * 1024
    if payload.mode == "transient" and size_bytes > 0:
        mapping = mmap.mmap(-1, size_bytes)
        try:
            for offset in range(0, size_bytes, 4096):
                mapping[offset] = 1
        finally:
            mapping.close()
    elif payload.mode == "retain" and size_bytes > 0:
        mapping = mmap.mmap(-1, size_bytes)
        for offset in range(0, size_bytes, 4096):
            mapping[offset] = 1
        _RETAINED_MMAPS.append(mapping)
    return MemoryFootprintOutput(pid=os.getpid(), rss_bytes=_current_rss_bytes())


def _unbound_target(payload: ComputeInput) -> ComputeOutput:
    return ComputeOutput(result=payload.value, pid=os.getpid(), label="unbound")


# Deliberately bound under a different attribute name than _unbound_target.__qualname__
# to exercise boot-time resolvability verification.
unbound_isolated_actor = actor(isolate=True)(_unbound_target)
