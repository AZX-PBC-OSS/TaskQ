"""Exception rendering in production JSON logs must be diagnostic and redacted.

``BoundLogger.exception`` puts ``exc_info=True`` into the event dict; TaskQ's
processor chain had no exception renderer, so the JSON channel shipped a
useless ``"exc_info": true`` bool - no class, message, or traceback - while the
dev console rendered tracebacks via ``ConsoleRenderer``, hiding the gap in
development. Worse, foreign stdlib records carrying a real ``exc_info`` tuple
hit the orjson fallback ``TypeError`` and the whole log line was DROPPED.

These tests drive the real configured pipeline (``setup_logging`` root
handler, stream swapped for capture), not a re-declared formatter chain, so a
wrong chain in ``setup_logging`` itself cannot pass them.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
from collections.abc import Generator, ItemsView
from typing import ClassVar

import asyncpg
import pytest
import structlog

import taskq.obs as obs_mod
import taskq.obs._structlog as structlog_mod

from .test_obs_exception_redaction import _unique_violation


@pytest.fixture(autouse=True)
def _reset_structlog_and_logging() -> Generator[None, None, None]:  # pyright: ignore[reportUnusedFunction] # Why: autouse fixture - consumed by pytest, not called directly.
    """Reset structlog and logging state so each test starts clean.

    Same contract as the fixture in ``test_obs_logging.py``: structlog
    defaults, the ``_logging_configured`` flag, and any ProcessorFormatter
    handlers installed by ``setup_logging()``.
    """
    structlog.reset_defaults()
    structlog_mod._logging_configured = False
    _remove_processor_formatter_handlers()
    logging.root.setLevel(logging.WARNING)
    yield
    structlog.reset_defaults()
    structlog_mod._logging_configured = False
    _remove_processor_formatter_handlers()
    logging.root.setLevel(logging.WARNING)


def _remove_processor_formatter_handlers() -> None:
    for handler in list(logging.root.handlers):
        if isinstance(handler, logging.StreamHandler) and isinstance(
            handler.formatter, structlog.stdlib.ProcessorFormatter
        ):
            logging.root.removeHandler(handler)  # pyright: ignore[reportUnknownArgumentType] # Why: pyright cannot narrow StreamHandler generic from isinstance check; the handler is always a valid Handler.


@contextlib.contextmanager
def _capture_root_json_stream() -> Generator[io.StringIO, None, None]:
    """Capture output of the ProcessorFormatter root handler ``setup_logging`` installed.

    Fails the test if the handler is missing. Swapping the stream (rather
    than attaching a second handler) means the capture exercises the exact
    configured formatter chain, not a parallel one.
    """
    handler = next(
        h
        for h in logging.root.handlers
        if isinstance(h, logging.StreamHandler)
        and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
    )
    buf = io.StringIO()
    original_stream = handler.stream
    handler.stream = buf  # pyright: ignore[reportUnknownMemberType] # Why: StreamHandler.stream is typed Any; StringIO is a valid runtime assignment.
    try:
        yield buf
    finally:
        handler.stream = original_stream  # pyright: ignore[reportUnknownMemberType] # Why: restore the real stderr stream even on assertion failure.


def _leaky_unique_violation() -> asyncpg.exceptions.UniqueViolationError:
    """DETAIL-carrying violation; built so no secret lands in a quoted source line.

    A traceback quotes the CURRENT source line of each frame, so the canary
    must be assembled in an earlier statement than the raise (same discipline
    as ``test_stacktrace_is_redacted_including_chained_causes``).
    """
    secret = "tenant-88-" + "ssn-123456789"
    return _unique_violation(f"Key (identity_key)=({secret}) already exists.")


def test_json_log_exception_renders_class_and_traceback_scrubbed() -> None:
    """``log.exception`` must render exception class + traceback in the JSON
    line, scrubbed of DETAIL row values, without a leftover ``exc_info`` bool,
    and without reshaping the level/timestamp/event contract."""
    obs_mod.setup_logging(log_format="json")
    exc = _leaky_unique_violation()
    # Precondition: the raw text leaks, or this test proves nothing.
    assert "ssn-123456789" in str(exc)

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_exc_render")
        try:
            raise exc
        except asyncpg.exceptions.UniqueViolationError:
            log.exception("dispatch-batch-error")

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    # Existing JSON shape stays intact - extend, don't reshape.
    assert parsed["event"] == "dispatch-batch-error"
    assert parsed["level"] == "error"
    assert "timestamp" in parsed
    # Diagnostics restored: the class and traceback render.
    assert "UniqueViolationError" in output
    assert "Traceback (most recent call last)" in output
    # Redaction contract holds on the log channel too.
    assert "ssn-123456789" not in output
    assert "tenant-88" not in output
    # No leftover boolean where the exception should have been.
    assert "exc_info" not in parsed


def test_foreign_stdlib_exc_info_log_line_renders() -> None:
    """A foreign stdlib record with a real ``exc_info`` tuple must render as a
    JSON line (never DROPPED by the orjson fallback TypeError),
    with the exception scrubbed."""
    obs_mod.setup_logging(log_format="json")
    exc = _leaky_unique_violation()
    assert "ssn-123456789" in str(exc)

    with _capture_root_json_stream() as buf:
        foreign_logger = logging.getLogger("some_foreign_lib")
        try:
            raise exc
        except asyncpg.exceptions.UniqueViolationError:
            foreign_logger.error("db write failed", exc_info=True)

    output = buf.getvalue().strip()
    assert output, "foreign stdlib record with exc_info was dropped entirely"
    parsed = json.loads(output)
    assert parsed["event"] == "db write failed"
    assert "UniqueViolationError" in output
    assert "ssn-123456789" not in output


def test_foreign_stdlib_exc_info_log_line_renders_scrubbed_on_console() -> None:
    """The console renderer must scrub foreign stdlib ``exc_info`` records too:
    both the credential canary and the Postgres DETAIL row value stay absent."""
    obs_mod.setup_logging(log_format="console")
    secret = "console-foreign-secret-4477"
    row_canary = "node-12-ssn-99887766"
    exc = RuntimeError(
        f"connect failed postgresql://svc:{secret}@db.internal/taskq\n"
        f"DETAIL:  Key (identity_key)=({row_canary}) already exists."
    )
    assert secret in str(exc)
    assert row_canary in str(exc)

    with _capture_root_json_stream() as buf:
        foreign_logger = logging.getLogger("some_foreign_console_lib")
        try:
            raise exc
        except RuntimeError:
            foreign_logger.error("db write failed", exc_info=True)

    output = buf.getvalue().strip()
    assert output, "foreign stdlib record with exc_info produced no console output"
    assert "RuntimeError" in output
    assert "connect failed" in output
    assert secret not in output
    assert row_canary not in output
    assert "DETAIL" not in output


def test_known_exception_string_fields_are_scrubbed_in_json_logs() -> None:
    """``error``/``error_message``/``error_traceback`` string fields must be
    scrubbed on the rendered JSON line - the log channel ships to the same
    telemetry backends as spans, so the redaction doctrine applies to it too
    (these are the exception-bearing field names actually used in src/).

    Classification-style values pass through the scrubbers unchanged, so the
    change only affects lines that genuinely carry exception text.
    """
    obs_mod.setup_logging(log_format="json")
    canary = "tenant-77-ssn-987654321"
    message = (
        'duplicate key value violates unique constraint "jobs_identity_key_key"\n'
        f"DETAIL:  Key (identity_key)=({canary}) already exists."
    )
    raw_traceback = (
        "Traceback (most recent call last):\n"
        '  File "job.py", line 1, in run\n'
        f"asyncpg.exceptions.UniqueViolationError: {message}"
    )

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_field_scrub")
        log.error(
            "job-failed",
            error=message,
            error_message=message,
            error_traceback=raw_traceback,
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert canary not in output
    # Message-style fields keep the diagnostic template, drop the detail line.
    assert (
        parsed["error"] == 'duplicate key value violates unique constraint "jobs_identity_key_key"'
    )
    assert parsed["error_message"] == parsed["error"]
    # Traceback-style fields keep the full traceback structure, scrubbed.
    assert parsed["error_traceback"].startswith("Traceback (most recent call last):")
    assert "UniqueViolationError" in parsed["error_traceback"]
    assert "DETAIL" not in parsed["error_traceback"]


def test_terminal_write_failure_fields_are_scrubbed_in_json_logs() -> None:
    """``job_error_message``/``job_error_traceback``/``infra_error_message``/
    ``infra_error_traceback`` must be scrubbed on the rendered JSON line.

    ``_log_terminal_write_failed`` (worker/_handlers.py) logs exactly these
    four names: ``str(job_exc)`` is the ACTOR's exception - the payload-leak
    vector the sanitizer exists for - and ``_format_exc`` applies no
    scrubbing, so a name missing from the obs scrub sets ships the raw text
    to every telemetry backend the JSON channel feeds.
    """
    obs_mod.setup_logging(log_format="json")
    canary = "tenant-66-ssn-555000111"
    message = (
        'duplicate key value violates unique constraint "jobs_identity_key_key"\n'
        f"DETAIL:  Key (identity_key)=({canary}) already exists."
    )
    raw_traceback = (
        "Traceback (most recent call last):\n"
        '  File "job.py", line 1, in run\n'
        f"asyncpg.exceptions.UniqueViolationError: {message}"
    )

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_terminal_write_fields")
        log.error(
            "terminal-write-failed",
            kind="terminal-write-failed",
            job_error_message=message,
            job_error_traceback=raw_traceback,
            infra_error_message=message,
            infra_error_traceback=raw_traceback,
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert canary not in output
    # Message-style fields keep the diagnostic template, drop the detail line.
    assert parsed["job_error_message"] == (
        'duplicate key value violates unique constraint "jobs_identity_key_key"'
    )
    assert parsed["infra_error_message"] == parsed["job_error_message"]
    # Traceback-style fields keep the full traceback structure, scrubbed.
    assert parsed["job_error_traceback"].startswith("Traceback (most recent call last):")
    assert "DETAIL" not in parsed["job_error_traceback"]
    assert "DETAIL" not in parsed["infra_error_traceback"]


def test_repr_flattened_pg_detail_is_scrubbed_in_json_logs() -> None:
    """``error=repr(exc)`` - the majority log idiom - must be scrubbed.

    ``repr()`` flattens the newline before asyncpg's ``DETAIL:`` line into
    the literal two characters ``\\n``, which the line-anchored scrub cannot
    see, so the row values in the DETAIL line shipped raw to the JSON
    channel. asyncpg's own ``__repr__`` renders only the primary message,
    so the leak shape is a relayed PG error: a plain exception whose
    message IS the rendered PG text - what ``except Exception`` sites hand
    to ``error=repr(exc)``.
    """
    obs_mod.setup_logging(log_format="json")
    pg = _leaky_unique_violation()
    relayed = RuntimeError(str(pg))
    # Precondition: the flattened form really does leak, or this test proves nothing.
    assert "ssn-123456789" in repr(relayed)
    assert "\\nDETAIL:" in repr(relayed)

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_repr_scrub")
        log.error("sweep-failed", kind="sweep", error=repr(relayed))

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert "ssn-123456789" not in output
    assert "tenant-88" not in output
    # The repr stays a sensible single line: class + primary template.
    assert "RuntimeError" in parsed["error"]
    assert "duplicate key value violates unique constraint" in parsed["error"]
    assert "DETAIL" not in parsed["error"]


def test_exception_object_field_renders_scrubbed_not_dropped() -> None:
    """An exception object passed as a field value must render as the scrubbed
    safe message - the raw object must never hit the orjson fallback TypeError
    and the whole log line was dropped."""
    obs_mod.setup_logging(log_format="json")
    canary = "tenant-77-ssn-987654321"
    exc = _unique_violation(f"Key (identity_key)=({canary}) already exists.")
    assert canary in str(exc)

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_field_scrub")
        log.error("job-failed", exc=exc)

    output = buf.getvalue().strip()
    assert output, "log line carrying an exception object field was dropped entirely"
    parsed = json.loads(output)
    assert canary not in output
    assert (
        parsed["exc"] == 'duplicate key value violates unique constraint "jobs_idempotency_key_key"'
    )


def test_nested_exception_fields_in_json_logs_are_scrubbed() -> None:
    """Nested exception-bearing fields inside list/dict containers (such as
    sub_enqueue_flush_failed's failed_details) must be scrubbed at the log
    boundary."""
    obs_mod.setup_logging(log_format="json")
    row_canary = "tenant-nested-ssn-443322"
    secret_canary = "nested-dsn-secret-7788"
    message = (
        f"connect failed postgresql://user:{secret_canary}@db.internal/taskq\n"
        f"DETAIL:  Key (idempotency_key)=({row_canary}) already exists."
    )

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_nested_field_scrub")
        log.error(
            "sub_enqueue_flush_failed",
            failed_details=[
                {
                    "job_id": "01900000-0000-7000-8000-000000000001",
                    "error_class": "UniqueViolationError",
                    "error_message": message,
                }
            ],
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert row_canary not in output
    assert secret_canary not in output
    nested_msg = parsed["failed_details"][0]["error_message"]
    assert "postgresql://user:***@db.internal/taskq" in nested_msg
    assert "DETAIL" not in nested_msg


@pytest.mark.parametrize("field", ["fail_error", "cause", "reason"])
def test_additional_exception_bearing_log_fields_are_scrubbed(field: str) -> None:
    """Exception-bearing fields logged under fail_error, cause, and reason
    must be scrubbed at the log boundary."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = f"field-secret-{field}-9182"

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_extra_exception_fields")
        log.error(
            "exception-field-scrub",
            **{field: f"postgresql://user:{secret_canary}@db.internal/taskq"},
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert parsed[field] == "postgresql://user:***@db.internal/taskq"


def test_string_sequences_under_exception_bearing_fields_are_scrubbed() -> None:
    """String elements directly inside a sequence under an exception-bearing
    field inherit the field's scrub, so a DSN listed under ``reason=[...]``
    cannot bypass the boundary."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "list-dsn-secret-1618"

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_list_field_scrub")
        log.error(
            "reason-list-scrub",
            reason=[f"postgresql://svc:{secret_canary}@db.internal/taskq", "deadline_exceeded"],
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert parsed["reason"][0] == "postgresql://svc:***@db.internal/taskq"
    assert parsed["reason"][1] == "deadline_exceeded"


def test_nested_mapping_under_exception_bearing_field_inherits_the_scrub() -> None:
    """A mapping nested under an exception-bearing field inherits its scrub for
    child keys that are not independently registered, matching the tuple and
    list behavior. The DETAIL drop applies too."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "mapping-dsn-secret-2741"
    row_canary = "mapping-row-5512"
    backend = (
        f"postgresql://svc:{secret_canary}@db.internal/taskq\n"
        f"DETAIL:  Key (idempotency_key)=({row_canary}) already exists."
    )

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_mapping_field_scrub")
        log.error(
            "reason-mapping-scrub",
            reason={"backend": backend, "stage": "connect"},
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert row_canary not in output
    assert parsed["reason"]["backend"] == "postgresql://svc:***@db.internal/taskq"
    assert parsed["reason"]["stage"] == "connect"


def test_nested_exception_objects_are_scrubbed_not_dropped() -> None:
    """A ``BaseException`` at any nesting depth renders as its scrubbed
    message instead of reaching the JSON serializer, where it would drop the
    whole log line."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "nested-exc-secret-2833"

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_nested_exc")
        log.error(
            "nested-exception-scrub",
            context={
                "handler": RuntimeError(f"connect failed postgresql://svc:{secret_canary}@db")
            },
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert parsed["context"]["handler"] == "connect failed postgresql://svc:***@db"


def test_cyclic_nested_log_containers_fail_closed_with_a_sentinel() -> None:
    """A cyclic nested container must not smuggle unwalked text past the
    scrubber or break the JSON render: the back-edge is replaced with a
    sentinel and the credential inside the walked part is masked."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "cyclic-dsn-secret-3141"
    inner: dict[str, object] = {}
    outer: dict[str, object] = {
        "error_message": f"postgresql://svc:{secret_canary}@db.internal/taskq",
        "context": inner,
    }
    inner["backedge"] = outer

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_cyclic_container")
        log.error("cyclic-container-scrub", failed_details=[outer])

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert "postgresql://svc:***@db.internal/taskq" in parsed["failed_details"][0]["error_message"]
    assert parsed["failed_details"][0]["context"]["backedge"] == "<cyclic reference>"


def test_over_depth_nested_log_containers_fail_closed_with_a_sentinel() -> None:
    """A nesting chain past the walk bound is replaced with a sentinel rather
    than passed through unwalked, so credentials buried deeper than the
    boundary's depth limit cannot ride a container the scrubber never opened."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "deep-dsn-secret-5772"
    node: dict[str, object] = {
        "error_message": f"postgresql://svc:{secret_canary}@db.internal/taskq"
    }
    for _ in range(40):
        node = {"child": node}

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_overdepth_container")
        log.error("overdepth-container-scrub", failed_details=[node])

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert "<max redaction depth exceeded>" in output
    # The walked part of the chain still renders; only the over-depth subtree
    # is replaced.
    assert "child" in parsed["failed_details"][0]


def test_unwalkable_log_containers_fail_closed_with_a_sentinel() -> None:
    """A container whose iteration raises is sentinel-replaced and the rest of
    the line still scrubs. The processor's own exception fallback passes the
    whole event dict through unredacted, so a broken or hostile container
    subclass must not take that branch: the walk contains the failure at the
    subtree it could not traverse. The hostile container is emitted BEFORE the
    credential field on purpose -- the walk visits fields in event order, so
    an uncontained raise here would skip the credential's scrub entirely."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "unwalkable-dsn-secret-8640"

    class _ItemsRaise(dict[str, object]):
        """A mapping whose ``items()`` raises, as a broken subclass can."""

        def items(self) -> ItemsView[str, object]:  # pyright: ignore[reportIncompatibleMethodOverride]  # Why: the raise-only body never returns anything; the widened annotation is the closest importable type for a deliberately broken override.
            raise RuntimeError("items() is broken")

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_unwalkable_container")
        log.error(
            "unwalkable-container-scrub",
            context=_ItemsRaise(),
            error_message=f"postgresql://svc:{secret_canary}@db.internal/taskq",
        )

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert parsed["error_message"] == "postgresql://svc:***@db.internal/taskq"
    assert parsed["context"] == "<unwalkable container>"


def test_exc_info_value_passes_the_field_scrubber_to_the_renderer() -> None:
    """``exc_info`` must reach ``_render_exc_info_safe`` intact: the field
    scrubber skips it, so an exception passed as the value renders the
    scrubbed ``exception.*`` fields instead of being reduced to a message
    string the renderer cannot walk."""
    obs_mod.setup_logging(log_format="json")
    secret_canary = "excinfo-dsn-secret-2718"
    exc = RuntimeError(f"connect failed postgresql://svc:{secret_canary}@db.internal/taskq")

    with _capture_root_json_stream() as buf:
        log = obs_mod.get_logger("_test_exc_info_value")
        try:
            raise exc
        except RuntimeError:
            log.error("exc-info-exception-value", exc_info=exc)

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert secret_canary not in output
    assert "exc_info" not in parsed
    assert "postgresql://svc:***@db.internal/taskq" in parsed["exception.message"]
    assert "Traceback (most recent call last)" in parsed["exception.stacktrace"]
    assert "RuntimeError" in parsed["exception.stacktrace"]


def test_otel_gauge_failure_masks_exception_before_its_display_cut() -> None:
    """Exception text must be masked before the log boundary's display cut.

    Cutting the raw DSN apart from its ``@host`` delimiter first leaves the
    boundary scrubber no URI credential to recognize and ships the password.
    """
    from taskq.obs import _otel as otel_mod  # pyright: ignore[reportPrivateUsage]  # Why: drive the production gauge callback that owns the bounded log call.

    obs_mod.setup_logging(log_format="json")
    secret = "otel-gauge-secret-4421"
    dsn_prefix = "postgresql://svc:"
    head = "G" * (200 - len(dsn_prefix) - len(secret))
    message = f"{head}{dsn_prefix}{secret}@db.internal/taskq"
    assert message[:200].endswith(secret)

    class _FailingOccupancy:
        def occupancy_by_queue(self) -> dict[str, int]:
            raise RuntimeError(message)

    class _EmptyPolicy:
        queues: tuple[str, ...] = ()
        reserved: ClassVar[dict[str, int]] = {}

    otel_mod.set_worker_queue_capacity_source(_FailingOccupancy(), _EmptyPolicy())
    try:
        with _capture_root_json_stream() as buf:
            observations = list(
                otel_mod._observe_worker_queue_reserved_slots(None)  # pyright: ignore[reportPrivateUsage,reportArgumentType]  # Why: the callback does not read its framework-owned options argument.
            )
    finally:
        otel_mod.set_worker_queue_capacity_source(None, None)

    assert observations == []
    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert parsed["event"] == "otel-gauge-observe-failed"
    assert secret not in output
    assert "postgresql://svc:***@db.internal/taskq" in parsed["error"]
