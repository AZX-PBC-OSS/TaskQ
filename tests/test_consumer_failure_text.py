"""The failed-job text pipeline: one rendering feeds every sink.

A failed attempt reports its exception on three channels -- the
``attempt.N`` span (status description + ``exception`` event), the
``job_exception`` / ``job-failed`` log lines, and the durable ``ErrorInfo``.
Rendering a traceback and scrubbing it are the dominant CPU cost of a failed
job (a 27-frame traceback is ~0.8 ms to render and ~0.4-0.8 ms to scrub, all
GIL-held), so the contract pinned here is that rendering happens once per
failed job and each surface gets its required scrub: one message scrub and
separate durable and telemetry traceback scrubs. The telemetry pass cannot be
derived from the durable pass without losing escaped-DETAIL redaction.
"""

from __future__ import annotations

import json
import traceback
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
from opentelemetry import trace
from opentelemetry.trace import StatusCode
from pydantic import BaseModel

import taskq.obs as obs_mod
import taskq.obs._redact_exc as redact_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import ErrorInfo
from taskq.backend.clock import Clock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.retry import RetryPolicy
from taskq.testing.actor import EmptyPayload, FakeBackend, StubActorConfig, as_backend
from taskq.testing.clock import FakeClock
from taskq.testing.jobs import make_job_row
from taskq.testing.otel import ListSpanExporter, setup_tracer
from taskq.worker._consumer import consume_one_job
from taskq.worker._handlers import _handle_timeout, _StartToCloseExceededError

from .test_consumer_coverage import _FakeConnection, _TxBackend
from .test_obs_exception_redaction import _unique_violation
from .test_obs_exception_rendering import _capture_root_json_stream

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()

#: Shaped like the tenant identifiers TaskQ's idempotency keys carry; it lives
#: only in the detail line, so its presence is the leak and its absence is the
#: scrub.
CANARY = "tenant-4417-SSN-078051120"


class _RenderCounter:
    """Count the expensive text operations while leaving their output intact.

    Wraps ``traceback.format_exception``, ``_scrub_credentials``, and
    ``_scrub_text`` in place, so the consumer path runs exactly as in
    production; the counters are the only observation. The exception's own
    message and traceback are told
    apart from the routine boundary scrubs short classification strings pay
    (``cause=…`` on the state-change lines): only the exception's texts
    count, so the pin is the per-exception render-once cost, never the
    volume of log lines the window happens to carry.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, exc: BaseException) -> None:
        self.renders = 0
        self.message_scrubs = 0
        self.traceback_scrubs = 0
        expected_message = redact_mod.safe_str(exc)  # pyright: ignore[reportPrivateUsage]  # Why: the input _scrub_text receives for the message is exactly this text; comparing it is what keeps the count per-exception.
        real_format: Callable[..., list[str]] = traceback.format_exception
        real_credentials = redact_mod._scrub_credentials  # pyright: ignore[reportPrivateUsage]  # Why: the cost contract is about these exact functions; wrapping them is the only way to count them without changing what they emit.
        real_scrub_text = redact_mod._scrub_text  # pyright: ignore[reportPrivateUsage]  # Why: as above.

        def counting_format(*args: Any, **kwargs: Any) -> list[str]:
            self.renders += 1
            return real_format(*args, **kwargs)

        def counting_scrub(text: str, real: Callable[[str], str]) -> str:
            if text.startswith("Traceback (most recent call last)"):
                self.traceback_scrubs += 1
            elif text == expected_message:
                self.message_scrubs += 1
            return real(text)

        monkeypatch.setattr(traceback, "format_exception", counting_format)
        monkeypatch.setattr(
            redact_mod,
            "_scrub_credentials",
            lambda text: counting_scrub(text, real_credentials),
        )
        monkeypatch.setattr(
            redact_mod,
            "_scrub_text",
            lambda text: counting_scrub(text, real_scrub_text),
        )


def _leaky_actor_failure() -> asyncpg.exceptions.UniqueViolationError:
    """A DETAIL-carrying constraint violation built away from the raise line.

    A traceback quotes the SOURCE LINE of each frame, so the canary must be
    assembled in an earlier statement than the raise or the traceback would
    carry it legitimately and the scrub assertions would prove nothing.
    """
    return _unique_violation(f"Key (idempotency_key)=({CANARY}) already exists.")


def _terminal_job_and_config() -> tuple[Any, StubActorConfig]:
    """A job on its last attempt, so the failure is terminal and ``job-failed`` fires."""
    job = make_job_row(attempt=3, max_attempts=3, retry_kind="transient")
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    return job, cfg


def _json_lines(text: str) -> dict[str, dict[str, Any]]:
    """Parse the captured JSON log stream, keyed by event name."""
    lines = [json.loads(line) for line in text.splitlines() if line.strip()]
    return {line["event"]: line for line in lines}


def _stored_error(backend: FakeBackend) -> ErrorInfo:
    """The ``ErrorInfo`` the single terminal write carried."""
    (call,) = backend.mark_failed_or_retry_calls
    stored = call["error_info"]
    assert isinstance(stored, ErrorInfo)
    return stored


async def _run_failing_job(
    monkeypatch: pytest.MonkeyPatch,
    exc: BaseException,
    *,
    transactional: bool,
) -> tuple[_RenderCounter, ListSpanExporter, dict[str, dict[str, Any]], FakeBackend]:
    """Drive one terminal failure through the real consumer, OTel and structlog stacks."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise exc

    _, exporter = setup_tracer(monkeypatch)
    obs_mod.setup_logging(level="INFO", log_format="json")
    tracer = obs_mod.get_tracer()
    job, cfg = _terminal_job_and_config()
    clk: Clock = FakeClock(_NOW)

    backend: FakeBackend
    extra: dict[str, Any]
    if transactional:
        backend = _TxBackend()
        extra = {
            "enqueuer": SubJobEnqueuer(
                loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
                worker_pool=None,
                backend=backend,
            ),
            "transaction_conn": _FakeConnection(),
        }
    else:
        backend = FakeBackend()
        extra = {}

    counter = _RenderCounter(monkeypatch, exc)
    with _capture_root_json_stream() as buf, tracer.start_as_current_span("consumer"):
        outcome = await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            **extra,
        )
    assert outcome == "failed"
    return counter, exporter, _json_lines(buf.getvalue()), backend


def _assert_channels_share_one_scrubbed_rendering(
    exporter: ListSpanExporter,
    lines: dict[str, dict[str, Any]],
    backend: FakeBackend,
    *,
    span_carries_error: bool,
) -> None:
    """Every channel emits the bytes it always did, and the scrubbed ones agree."""
    warning = lines["job_exception"]
    failed = lines["job-failed"]
    for line in (warning, failed):
        assert CANARY not in line["error_message"]
        assert CANARY not in line["error_traceback"]
        assert "Traceback (most recent call last)" in line["error_traceback"]
        assert "UniqueViolationError" in line["error_traceback"]
    assert warning["error_traceback"] == failed["error_traceback"]
    assert warning["error_message"] == failed["error_message"]

    # The durable row shares the scrubbed rendering: the message is scrubbed
    # like the log channel (DETAIL dropped, credentials masked), while the
    # traceback keeps the DETAIL row values the operator needs inside the
    # database trust boundary.
    stored = _stored_error(backend)
    assert CANARY not in stored.error_message
    assert stored.error_traceback is not None
    assert CANARY in stored.error_traceback

    attempt = exporter.span_named("attempt.3")
    assert attempt is not None
    if not span_carries_error:
        # The transactional path handles the failure inside the span, so the
        # span itself never sees an exception.
        assert attempt.status.status_code is StatusCode.UNSET
        assert len(attempt.events) == 0
        return
    assert attempt.status.status_code is StatusCode.ERROR
    assert attempt.status.description == warning["error_message"]
    events = [event for event in attempt.events if event.name == "exception"]
    assert len(events) == 1
    attributes = events[0].attributes
    assert attributes is not None
    assert attributes["exception.type"] == "UniqueViolationError"
    assert attributes["exception.message"] == warning["error_message"]
    assert attributes["exception.stacktrace"] == warning["error_traceback"]


async def test_autonomous_failure_renders_once_and_scrubs_each_surface(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Autonomous path: the exception escapes the attempt span and then reaches
    the terminal handler; span, both log lines and the stored row share one
    traceback rendering and one message scrub, while durable and telemetry
    tracebacks each get their required credential pass."""
    counter, exporter, lines, backend = await _run_failing_job(
        monkeypatch, _leaky_actor_failure(), transactional=False
    )

    assert (counter.renders, counter.message_scrubs, counter.traceback_scrubs) == (1, 1, 2)
    _assert_channels_share_one_scrubbed_rendering(exporter, lines, backend, span_carries_error=True)


async def test_transactional_failure_renders_once_and_scrubs_each_surface(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Transactional path: the failure is caught inside the attempt span, so
    only the two log lines and the stored row are fed -- still from one
    rendering and one message scrub, with separate durable and telemetry
    traceback credential passes."""
    counter, exporter, lines, backend = await _run_failing_job(
        monkeypatch, _leaky_actor_failure(), transactional=True
    )

    assert (counter.renders, counter.message_scrubs, counter.traceback_scrubs) == (1, 1, 2)
    _assert_channels_share_one_scrubbed_rendering(
        exporter, lines, backend, span_carries_error=False
    )


async def test_log_channel_masks_a_credential_that_follows_a_nul(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """NUL escaping runs after the scrub on the log channel.

    The credential mask's keyword boundary is a lookbehind for a non-word
    character. Escaping a NUL first rewrites it to the four characters
    ``\\x00``, whose trailing ``0`` satisfies the boundary in the wrong
    direction and lets the password through; scrubbing the raw text first
    masks it, and escaping afterwards cannot reassemble anything the scrub
    removed. The stored row gets the same scrubbed, NUL-escaped text.
    """
    _, exporter, lines, backend = await _run_failing_job(
        monkeypatch,
        RuntimeError("connect failed: host=db\x00password=hunter2 user=app"),
        transactional=False,
    )

    for event in ("job_exception", "job-failed"):
        message = lines[event]["error_message"]
        assert "hunter2" not in message
        assert "\\x00password=***" in message
        assert "hunter2" not in lines[event]["error_traceback"]
    stored = _stored_error(backend)
    assert stored.error_message == "connect failed: host=db\\x00password=*** user=app"
    attempt = exporter.span_named("attempt.3")
    assert attempt is not None
    assert attempt.status.description == "connect failed: host=db\x00password=*** user=app"


async def test_failed_job_persists_scrubbed_error_message_and_credential_masked_traceback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Durable error_message must be scrubbed and durable error_traceback must
    mask credentials while keeping Postgres DETAIL lines inside the DB trust
    boundary."""
    secret = "hunter2-durable-secret"
    dsn = f"postgresql://svc:{secret}@db.internal/app"
    exc = _unique_violation(f"Key (idempotency_key)=({CANARY}) already exists.")
    exc.args = (f"connect failed {dsn}",)

    _, _, _, backend = await _run_failing_job(monkeypatch, exc, transactional=False)

    stored = _stored_error(backend)
    assert secret not in stored.error_message
    assert CANARY not in stored.error_message
    assert "postgresql://svc:***@db.internal/app" in stored.error_message
    assert stored.error_traceback is not None
    assert secret not in stored.error_traceback
    assert "postgresql://svc:***@db.internal/app" in stored.error_traceback
    assert CANARY in stored.error_traceback


async def test_autonomous_system_exit_failure_uses_actor_message_on_every_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A traced autonomous ``SystemExit`` failure unwraps the carrier before
    rendering, so the durable row, logs, and attempt span all carry the actor's
    own message and exception type rather than the synthetic carrier text."""
    _, exporter = setup_tracer(monkeypatch)
    obs_mod.setup_logging(level="INFO", log_format="json")

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise SystemExit("boom")

    backend = FakeBackend()
    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
        start_to_close=timedelta(seconds=5),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    with _capture_root_json_stream() as buf:
        outcome = await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
        )

    assert outcome == "failed"
    stored = _stored_error(backend)
    assert stored.error_class == "SystemExit"
    assert stored.error_message == "boom"

    lines = _json_lines(buf.getvalue())
    for event in ("job_exception", "job-failed"):
        assert lines[event]["error_class"] == "SystemExit"
        assert lines[event]["error_message"] == "boom"

    attempt = exporter.span_named("attempt.3")
    assert attempt is not None
    assert attempt.status.status_code is StatusCode.ERROR
    assert attempt.status.description == "boom"
    events = [event for event in attempt.events if event.name == "exception"]
    assert len(events) == 1
    attributes = events[0].attributes
    assert attributes is not None
    assert attributes["exception.type"] == "SystemExit"
    assert attributes["exception.message"] == "boom"
    stacktrace = attributes["exception.stacktrace"]
    assert isinstance(stacktrace, str)
    assert "SystemExitCarrierError" not in stacktrace


async def test_start_to_close_timeout_persists_credential_masked_error_fields() -> None:
    """A start_to_close timeout whose exception carries a credential must mask
    it in both durable ErrorInfo columns."""
    backend = FakeBackend()
    job, cfg = _terminal_job_and_config()
    secret = "hunter2-timeout-secret"
    dsn = f"postgresql://svc:{secret}@db.internal/app"
    exc = _StartToCloseExceededError(f"timed out querying {dsn}")

    outcome = await _handle_timeout(
        as_backend(backend),
        job,
        _WORKER_ID,
        exc,
        cfg,
        timedelta(seconds=60),
        trace.INVALID_SPAN,
        obs_mod.get_logger("taskq.test.timeout"),
    )

    assert outcome == "failed"
    stored = _stored_error(backend)
    assert secret not in stored.error_message
    assert "postgresql://svc:***@db.internal/app" in stored.error_message
    assert stored.error_traceback is not None
    assert secret not in stored.error_traceback
    assert "postgresql://svc:***@db.internal/app" in stored.error_traceback
