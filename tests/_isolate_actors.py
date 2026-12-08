"""Importable ``@actor(isolate=True)`` fixtures for real-process isolation tests."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
import time
from datetime import timedelta

from pydantic import BaseModel, Field, SecretStr

from taskq import (
    ReservationUnavailable,
    RetryAfter,
    RetryOverride,
    RetryPolicy,
    Snooze,
    actor,
)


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


@actor(isolate=True)
def compute_isolated(payload: ComputeInput) -> ComputeOutput:
    return ComputeOutput(result=payload.value * 2, pid=os.getpid(), label=payload.label)


@actor(isolate=True)
def spin_gil_isolated(payload: SpinInput) -> SpinOutput:
    if payload.ignore_sigterm:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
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


def _unbound_target(payload: ComputeInput) -> ComputeOutput:
    return ComputeOutput(result=payload.value, pid=os.getpid(), label="unbound")


# Deliberately bound under a different attribute name than _unbound_target.__qualname__
# to exercise boot-time resolvability verification.
unbound_isolated_actor = actor(isolate=True)(_unbound_target)
