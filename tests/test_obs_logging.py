"""Unit tests for structlog configuration: setup_logging, get_logger, _otel_span_processor."""

import io
import json
import logging
import subprocess
import sys
import types
from collections.abc import Generator
from pathlib import Path

import pytest
import structlog
from opentelemetry.sdk.trace import TracerProvider

import taskq.obs as obs_mod
import taskq.obs._structlog as structlog_mod
from taskq.testing.otel import _unpin_cached_loggers
from tests._migrate_cli_fakes import clean_cli_subprocess_env

_REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _reset_structlog_and_logging() -> Generator[None, None, None]:  # pyright: ignore[reportUnusedFunction] # Why: autouse fixture - consumed by pytest, not called directly.
    """Reset structlog and logging state so each test starts clean.

    ``cache_logger_on_first_use=True`` means loggers cached at import time
    are not intercepted by ``capture_logs()``. Resetting before each test
    ensures fresh configuration. Also removes any ProcessorFormatter handlers
    added by ``setup_logging()`` and resets the ``_logging_configured`` flag.

    Note the config reset alone cannot restore interception for a proxy that
    already pinned its chain onto the instance while caching was in force -
    that pin lives on the proxy, not in the config; the suite-wide guard in
    ``taskq.testing.otel`` sweeps those pins around every test.
    """
    structlog.reset_defaults()
    structlog_mod._logging_configured = False
    for handler in list(logging.root.handlers):
        if isinstance(handler, logging.StreamHandler) and isinstance(
            handler.formatter, structlog.stdlib.ProcessorFormatter
        ):
            logging.root.removeHandler(handler)
    logging.root.setLevel(logging.WARNING)
    yield
    structlog.reset_defaults()
    structlog_mod._logging_configured = False
    for handler in list(logging.root.handlers):
        if isinstance(handler, logging.StreamHandler) and isinstance(
            handler.formatter, structlog.stdlib.ProcessorFormatter
        ):
            logging.root.removeHandler(handler)
    logging.root.setLevel(logging.WARNING)


# ── setup_logging idempotency ────────────────────────────────────


def test_setup_logging_idempotent() -> None:
    obs_mod.setup_logging()
    obs_mod.setup_logging()

    pf_handlers = [
        h
        for h in logging.root.handlers
        if isinstance(h, logging.StreamHandler)
        and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
    ]
    assert len(pf_handlers) == 1


# ── the suite guard's lazy-proxy pin sweep ────────────────────────


def test_unpin_cached_loggers_restores_capture_for_pinned_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proxy pinned under ``cache_logger_on_first_use`` bypasses
    ``capture_logs``; the suite guard's sweep must return it to lazy rebinding.

    Regression pin for the order-dependent capture failures: a module-level
    proxy first bound while the production configuration
    (``cache_logger_on_first_use=True``) is active keeps its frozen processor
    chain on the INSTANCE, so later ``capture_logs`` windows - which swap only
    the CURRENT config's processor list - see none of its events. The guard in
    ``taskq.testing.otel`` deletes the instance pin around every test; this
    test drives that sweep directly against a proxy pinned on purpose.
    """
    module = types.ModuleType("_taskq_unpin_probe")
    probe = structlog.get_logger("taskq.test.unpin-probe")
    vars(module)["probe_log"] = probe
    monkeypatch.setitem(sys.modules, "_taskq_unpin_probe", module)

    structlog.configure(cache_logger_on_first_use=True)
    probe.bind()
    assert "bind" in vars(probe), (
        "the probe proxy must start pinned for this test to prove anything"
    )

    # The inter-test reset the suite guard has always performed: it assigns a
    # fresh processor list, orphaning the list instance the pinned proxy's
    # assembled logger still holds by reference - which is exactly why a
    # config-only reset cannot restore capture for it.
    structlog.reset_defaults()

    with structlog.testing.capture_logs() as missed:
        probe.info("pinned-proxy-event")
    assert missed == [], (
        "a pinned proxy must bypass capture_logs - otherwise there is no defect to guard against"
    )

    _unpin_cached_loggers()

    assert "bind" not in vars(probe), "the sweep must delete the instance-level bind"
    with structlog.testing.capture_logs() as captured:
        probe.info("unpinned-proxy-event")
    assert [e["event"] for e in captured] == ["unpinned-proxy-event"]


def test_logging_configured_guard_resets_and_restores_logging_state() -> None:
    """``logging_configured_guard`` resets logging/structlog state on entry and
    restores ``logging.getLogger('taskq').level`` and root level on exit."""
    from taskq.testing.otel import logging_configured_guard

    taskq_logger = logging.getLogger("taskq")
    saved_taskq_level = taskq_logger.level
    saved_root_level = logging.root.level
    taskq_logger.setLevel(logging.ERROR)
    obs_mod.setup_logging(level="INFO", events_level="warning")
    try:
        with logging_configured_guard():
            assert taskq_logger.level == logging.NOTSET
            assert obs_mod.is_logging_configured() is False
            assert obs_mod.get_events_level() == "info"
            assert not any(
                isinstance(h, logging.StreamHandler)
                and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
                for h in logging.root.handlers
            )

            taskq_logger.setLevel(logging.DEBUG)
            logging.root.setLevel(logging.DEBUG)
            obs_mod.setup_logging(level="DEBUG", events_level="off")
            assert obs_mod.is_logging_configured() is True
            assert obs_mod.get_events_level() == "off"

        assert taskq_logger.level == logging.ERROR
        assert logging.root.level == logging.INFO
        assert obs_mod.is_logging_configured() is False
        assert obs_mod.get_events_level() == "info"
        assert not any(
            isinstance(h, logging.StreamHandler)
            and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
            for h in logging.root.handlers
        )
    finally:
        taskq_logger.setLevel(saved_taskq_level)
        logging.root.setLevel(saved_root_level)


# ── mandatory fields on every log line ────────────────────────────


def test_setup_logging_json_captures_event_and_level() -> None:
    obs_mod.setup_logging(log_format="json")

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        log.info("test_event", kind="state_change")

    assert len(captured) == 1
    entry = captured[0]
    assert "event" in entry
    assert "log_level" in entry
    assert entry.get("kind") == "state_change"


def test_setup_logging_json_output_is_valid_json() -> None:
    obs_mod.setup_logging(log_format="json")

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        log.info("json_check")

    assert len(captured) == 1
    rendered = json.dumps(captured[0])
    parsed = json.loads(rendered)
    assert isinstance(parsed, dict)


def test_rendered_json_log_line_has_level_and_timestamp() -> None:
    obs_mod.setup_logging(log_format="json")

    buf = io.StringIO()
    handler = logging.StreamHandler(buf)

    from taskq._json import structlog_serializer

    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                structlog.processors.JSONRenderer(serializer=structlog_serializer),
            ],
            foreign_pre_chain=[
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.stdlib.add_log_level,
                structlog.stdlib.ExtraAdder(),
            ],
        )
    )

    test_logger = logging.getLogger("_test_render")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    log = obs_mod.get_logger("_test_render")
    log.info("render_test", kind="state_change")

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert "level" in parsed
    assert "timestamp" in parsed
    assert parsed["kind"] == "state_change"


# ── ConsoleRenderer when log_format="console" ────────────────────


def test_setup_logging_console_format() -> None:
    obs_mod.setup_logging(log_format="console")

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        log.info("console_test")

    assert len(captured) == 1


# ── setup_logging is not called at import time ─────────────────────


def test_setup_logging_not_called_at_import() -> None:
    assert structlog_mod._logging_configured is False


def test_importing_taskq_preserves_preconfigured_host_logging() -> None:
    """Importing ``taskq`` and ``taskq.worker.run`` after a host configures
    ``structlog`` and root handlers must preserve the host's setup identically.
    """
    script = """
import io
import logging
import structlog

class HostBoundLogger(structlog.stdlib.BoundLogger):
    pass

def host_redaction_processor(logger, method, event_dict):
    event_dict["redacted"] = True
    return event_dict

def host_otel_bridge_processor(logger, method, event_dict):
    event_dict["otel_bridged"] = True
    return event_dict

host_buf = io.StringIO()
host_handler = logging.StreamHandler(host_buf)
host_handler.setFormatter(logging.Formatter("%(message)s"))
logging.root.handlers = [host_handler]
logging.root.setLevel(logging.WARNING)

host_processors = [
    structlog.stdlib.filter_by_level,
    host_redaction_processor,
    host_otel_bridge_processor,
    structlog.processors.JSONRenderer(),
]
host_factory = structlog.stdlib.LoggerFactory()

structlog.configure(
    processors=host_processors,
    wrapper_class=HostBoundLogger,
    logger_factory=host_factory,
    cache_logger_on_first_use=True,
)

import taskq
import taskq.obs
import taskq.worker.run

cfg = structlog.get_config()
assert cfg["processors"] is host_processors
assert cfg["wrapper_class"] is HostBoundLogger
assert cfg["logger_factory"] is host_factory
assert cfg["cache_logger_on_first_use"] is True
assert logging.root.handlers == [host_handler]
assert logging.root.level == logging.WARNING
assert taskq.obs.is_logging_configured() is False
"""
    result = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script],
        cwd=_REPO_ROOT,
        env=clean_cli_subprocess_env(_REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


# ── _StderrStreamHandler dynamic stderr & closed-stream recovery ─────────


def test_stderr_stream_handler_follows_sys_stderr_reassignment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default-constructed _StderrStreamHandler tracks sys.stderr dynamically."""
    from tests._ns_patch import patch_ns

    first_buf = io.StringIO()
    second_buf = io.StringIO()
    patch_ns(monkeypatch, structlog_mod, "sys", stderr=first_buf)

    handler = structlog_mod._StderrStreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))

    record_one = logging.LogRecord("taskq.test", logging.INFO, "", 0, "first-msg", (), None)
    handler.emit(record_one)
    assert "first-msg" in first_buf.getvalue()

    patch_ns(monkeypatch, structlog_mod, "sys", stderr=second_buf)
    record_two = logging.LogRecord("taskq.test", logging.INFO, "", 0, "second-msg", (), None)
    handler.emit(record_two)
    assert "second-msg" in second_buf.getvalue()
    assert "second-msg" not in first_buf.getvalue()


def test_stderr_stream_handler_recovers_from_closed_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When its bound stream closes, _StderrStreamHandler rebinds to the active sys.stderr."""
    from tests._ns_patch import patch_ns

    closed_buf = io.StringIO()
    fresh_stderr = io.StringIO()
    patch_ns(monkeypatch, structlog_mod, "sys", stderr=closed_buf)

    handler = structlog_mod._StderrStreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    record_init = logging.LogRecord("taskq.test", logging.INFO, "", 0, "initial-msg", (), None)
    handler.emit(record_init)
    closed_buf.close()
    patch_ns(monkeypatch, structlog_mod, "sys", stderr=fresh_stderr)

    record = logging.LogRecord("taskq.test", logging.INFO, "", 0, "recovered-msg", (), None)
    handler.emit(record)
    assert "recovered-msg" in fresh_stderr.getvalue()


def test_stderr_stream_handler_preserves_explicit_open_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicitly assigned open stream is preserved across sys.stderr reassignments,
    and falls back to sys.stderr only if closed."""
    from tests._ns_patch import patch_ns

    explicit_buf = io.StringIO()
    other_stderr = io.StringIO()
    fallback_stderr = io.StringIO()

    handler = structlog_mod._StderrStreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    handler.stream = explicit_buf

    patch_ns(monkeypatch, structlog_mod, "sys", stderr=other_stderr)
    record_open = logging.LogRecord("taskq.test", logging.INFO, "", 0, "explicit-msg", (), None)
    handler.emit(record_open)
    assert "explicit-msg" in explicit_buf.getvalue()
    assert "explicit-msg" not in other_stderr.getvalue()

    explicit_buf.close()
    patch_ns(monkeypatch, structlog_mod, "sys", stderr=fallback_stderr)
    record_after_close = logging.LogRecord(
        "taskq.test", logging.INFO, "", 0, "after-close-msg", (), None
    )
    handler.emit(record_after_close)
    assert "after-close-msg" in fallback_stderr.getvalue()


# ── configure_cli_logging_if_unconfigured host/capture safety ────────────


def test_configure_cli_logging_if_unconfigured_preserves_capture_host_and_handlers() -> None:
    """CLI logging bootstrap configures stderr only when neither TaskQ nor a
    host/test already owns structlog or stdlib root handlers."""
    # 1. capture_logs() active: must not replace LogCapture.
    with structlog.testing.capture_logs() as captured:
        configured = structlog_mod.configure_cli_logging_if_unconfigured()
        obs_mod.get_logger("taskq.test").info("capture-intact")
    assert configured is False
    assert obs_mod.is_logging_configured() is False
    assert [e["event"] for e in captured] == ["capture-intact"]

    # 2. Host-configured structlog chain: preserved untouched.
    host_processors: list[structlog.types.Processor] = [structlog.processors.JSONRenderer()]
    structlog.configure(
        processors=host_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    assert structlog_mod.configure_cli_logging_if_unconfigured() is False
    assert structlog.get_config()["processors"] is host_processors
    assert obs_mod.is_logging_configured() is False

    # 3. ANY pre-existing stdlib root handler is preserved untouched (no
    # library-internal reflection exemptions).
    structlog.reset_defaults()
    host_handler = logging.StreamHandler(io.StringIO())
    saved_root_handlers = list(logging.root.handlers)
    try:
        logging.root.handlers = [host_handler]
        assert structlog_mod.configure_cli_logging_if_unconfigured() is False
        assert obs_mod.is_logging_configured() is False
        assert logging.root.handlers == [host_handler]

        # 4. TaskQ import-time default chain with an empty root logger configures cleanly.
        logging.root.handlers = []
        structlog.reset_defaults()
        structlog_mod._install_default_chain()
        assert structlog_mod.configure_cli_logging_if_unconfigured(level="INFO") is True
        assert obs_mod.is_logging_configured() is True
        assert any(isinstance(h, structlog_mod._StderrStreamHandler) for h in logging.root.handlers)
        # Subsequent call is a no-op.
        assert structlog_mod.configure_cli_logging_if_unconfigured(level="DEBUG") is False
    finally:
        logging.root.handlers = saved_root_handlers


def test_configure_cli_logging_if_unconfigured_installs_stderr_handler_in_clean_process() -> None:
    """In a clean unconfigured Python process, ``configure_cli_logging_if_unconfigured``
    installs ``_StderrStreamHandler`` and emits structured INFO logs to stderr."""
    src_dir = str(_REPO_ROOT / "src")
    env = clean_cli_subprocess_env(_REPO_ROOT)
    script = """
import logging
import sys
from pathlib import Path
import taskq
import taskq.obs as obs_mod
import taskq.obs._structlog as structlog_mod

assert Path(taskq.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), taskq.__file__
assert logging.root.handlers == [], logging.root.handlers
assert structlog_mod.configure_cli_logging_if_unconfigured(level="INFO") is True
assert obs_mod.is_logging_configured() is True
assert any(isinstance(h, structlog_mod._StderrStreamHandler) for h in logging.root.handlers)
obs_mod.get_logger("taskq.migrate").info("cli-stderr-event", step="ok")
"""
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script, src_dir],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == ""
    records = [
        json.loads(line) for line in proc.stderr.splitlines() if line.strip().startswith("{")
    ]
    assert any(
        r.get("event") == "cli-stderr-event" and r.get("level") == "info" and r.get("step") == "ok"
        for r in records
    ), records


# ── get_logger returns structlog.stdlib.BoundLogger ───────────────────────


def test_get_logger_after_setup_returns_bound_logger() -> None:
    obs_mod.setup_logging()
    log = obs_mod.get_logger("test.module")
    assert hasattr(log, "info")
    assert hasattr(log, "bind")
    assert hasattr(log, "debug")
    log.info("type_check")


# ── _otel_span_processor: injects trace_id and span_id ───────────────────


def test_otel_span_processor_injects_trace_and_span_id() -> None:
    provider = TracerProvider()
    tracer = provider.get_tracer("test")

    with tracer.start_as_current_span("test.span") as span:
        ctx = span.get_span_context()
        event_dict: structlog.types.EventDict = {"event": "test"}
        result = structlog_mod._otel_span_processor(None, "info", event_dict)
        assert result["trace_id"] == format(ctx.trace_id, "032x")
        assert result["span_id"] == format(ctx.span_id, "016x")


# ── _otel_span_processor: no injection when no active span ───────────────


def test_otel_span_processor_no_injection_without_span() -> None:
    event_dict: structlog.types.EventDict = {"event": "test"}
    result = structlog_mod._otel_span_processor(None, "info", event_dict)
    assert "trace_id" not in result
    assert "span_id" not in result


# ── OTel span context processor integrates with setup_logging ────


def test_otel_span_processor_in_rendered_json_output() -> None:
    obs_mod.setup_logging(log_format="json")
    provider = TracerProvider()
    tracer = provider.get_tracer("test")

    from taskq._json import structlog_serializer

    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                structlog.processors.JSONRenderer(serializer=structlog_serializer),
            ],
            foreign_pre_chain=[
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.stdlib.add_log_level,
                structlog.stdlib.ExtraAdder(),
            ],
        )
    )

    test_logger = logging.getLogger("_test_otel_render")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    with tracer.start_as_current_span("test.span") as span:
        log = obs_mod.get_logger("_test_otel_render")
        log.info("otel_test")
        ctx = span.get_span_context()

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert parsed["trace_id"] == format(ctx.trace_id, "032x")
    assert parsed["span_id"] == format(ctx.span_id, "016x")


# ── processor chain exception handling ────────────────────


def test_otel_span_processor_exception_caught_by_wrapper() -> None:
    event_dict: structlog.types.EventDict = {"event": "test"}
    wrapped = structlog_mod._safe_processor_wrapper(structlog_mod._otel_span_processor)
    result = wrapped(None, "info", event_dict)
    assert isinstance(result, dict)


def test_custom_processor_exception_does_not_propagate() -> None:
    def _raising_processor(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        raise RuntimeError("processor failure")

    event_dict: structlog.types.EventDict = {"event": "test"}
    wrapped = structlog_mod._safe_processor_wrapper(_raising_processor)
    result = wrapped(None, "info", event_dict)
    assert isinstance(result, dict)
    assert result["event"] == "test"


def test_failing_builtin_processor_does_not_propagate_through_chain() -> None:
    def _raising_timestamper(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        raise OSError("clock failure")

    wrapped = structlog_mod._safe_processor_wrapper(_raising_timestamper)
    event_dict: structlog.types.EventDict = {"event": "clock_test", "key": "val"}
    result = wrapped(None, "info", event_dict)
    assert isinstance(result, dict)
    assert result["event"] == "clock_test"
    assert result["key"] == "val"


# ── stdlib bridge - ProcessorFormatter on root handler ─────────────


def test_setup_logging_adds_processor_formatter_handler() -> None:
    obs_mod.setup_logging(log_format="json")

    pf_handlers = [
        h
        for h in logging.root.handlers
        if isinstance(h, logging.StreamHandler)
        and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
    ]
    assert len(pf_handlers) == 1


def test_setup_logging_sets_root_level() -> None:
    obs_mod.setup_logging(level="DEBUG")
    assert logging.root.level == logging.DEBUG


# ── JSON output is newline-delimited, self-contained ──────────────


def test_json_renderer_uses_orjson_for_uuid() -> None:
    obs_mod.setup_logging(log_format="json")

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        log.info("orjson_test", job_id="01234567-89ab-cdef-0123-456789abcdef")

    assert len(captured) == 1
    assert "job_id" in captured[0]


# ── timestamp field is ISO 8601 UTC ──────────────────────────────


def test_timestamp_in_rendered_json() -> None:
    obs_mod.setup_logging(log_format="json")

    from taskq._json import structlog_serializer

    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                structlog.processors.JSONRenderer(serializer=structlog_serializer),
            ],
            foreign_pre_chain=[
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.stdlib.add_log_level,
                structlog.stdlib.ExtraAdder(),
            ],
        )
    )

    test_logger = logging.getLogger("_test_ts")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    log = obs_mod.get_logger("_test_ts")
    log.info("ts_test")

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert "timestamp" in parsed


# ── _logging_configured flag prevents double setup ───────────────


def test_logging_configured_flag_set_after_setup() -> None:
    assert structlog_mod._logging_configured is False
    obs_mod.setup_logging()
    assert structlog_mod._logging_configured is True


# ── wrapper_class is a structlog.stdlib.BoundLogger ──────────────────


def test_configured_wrapper_class_is_stdlib_bound_logger() -> None:
    obs_mod.setup_logging()

    cfg = structlog.get_config()
    # A subclass, not the class itself: `ExcInfoSafeBoundLogger` overrides
    # `.exception()` so it never reaches `logging.Logger.exception`, which
    # hard-codes `exc_info=True` onto the record for every root handler to
    # read. The stdlib-bridge contract this test guards is the base class.
    assert issubclass(cfg["wrapper_class"], structlog.stdlib.BoundLogger)


# ── cache_logger_on_first_use is True ────────────────────────────────────


def test_cache_logger_on_first_use_enabled() -> None:
    obs_mod.setup_logging()

    cfg = structlog.get_config()
    assert cfg["cache_logger_on_first_use"] is True


# ── logger_factory is stdlib LoggerFactory ────────────────────────────────


def test_logger_factory_is_stdlib() -> None:
    obs_mod.setup_logging()

    cfg = structlog.get_config()
    assert isinstance(cfg["logger_factory"], structlog.stdlib.LoggerFactory)


# ── WorkerSettings: log_format and log_level fields ──────────────────────


def test_worker_settings_log_format_default() -> None:
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict({"PG_DSN": "postgresql://localhost/test"})
    assert settings.log_format == "json"


def test_worker_settings_log_level_default() -> None:
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict({"PG_DSN": "postgresql://localhost/test"})
    assert settings.log_level == "INFO"


def test_worker_settings_log_format_console() -> None:
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict(
        {"PG_DSN": "postgresql://localhost/test", "TASKQ_LOG_FORMAT": "console"}
    )
    assert settings.log_format == "console"


def test_worker_settings_log_level_debug() -> None:
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict(
        {"PG_DSN": "postgresql://localhost/test", "TASKQ_LOG_LEVEL": "DEBUG"}
    )
    assert settings.log_level == "DEBUG"


def test_worker_settings_log_format_rejects_invalid_value() -> None:
    from dotenvmodel import ConstraintViolationError

    from taskq.settings import WorkerSettings

    with pytest.raises(ConstraintViolationError, match=r"log_format"):
        WorkerSettings.load_from_dict(
            {"PG_DSN": "postgresql://localhost/test", "TASKQ_LOG_FORMAT": "yaml"}
        )


def test_worker_settings_log_format_rejects_invalid_value_even_when_validate_disabled() -> None:
    # Regression: choices= is a built-in constraint that load_from_dict(..., validate=False)
    # skips, so an unvalidated log_format accepted arbitrary strings.
    # The validator hook runs regardless of validate=, closing the hole.
    from dotenvmodel import ConstraintViolationError

    from taskq.settings import WorkerSettings

    with pytest.raises(ConstraintViolationError, match=r"log_format"):
        WorkerSettings.load_from_dict(
            {"PG_DSN": "postgresql://localhost/test", "TASKQ_LOG_FORMAT": "xml"},
            validate=False,
        )


# ── bind_job_context - mandatory fields on bound logger ────────


def test_bind_job_context_binds_mandatory_fields() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="ingest_telemetry",
            queue="ingest",
            attempt=1,
            identity_key=None,
            trace_id="abc123",
        )
        bound_log.info("test_event")

    assert len(captured) == 1
    entry = captured[0]
    assert entry["job_id"] == str(job_id)
    assert entry["actor"] == "ingest_telemetry"
    assert entry["queue"] == "ingest"
    assert entry["attempt"] == 1
    assert entry["trace_id"] == "abc123"


# ── identity_key omitted when None ─────────────────────


def test_bind_job_context_identity_key_omitted_when_none() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        )
        bound_log.info("omit_test")

    assert len(captured) == 1
    assert "identity_key" not in captured[0]


def test_bind_job_context_identity_key_present_when_set() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key="ingest:site-42:2025-04-01",
            trace_id="",
        )
        bound_log.info("present_test")

    assert len(captured) == 1
    assert captured[0]["identity_key"] == "ingest:site-42:2025-04-01"


# ── batch_id omitted when None; present when supplied ───


def test_bind_job_context_batch_id_omitted_when_none() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
            batch_id=None,
        )
        bound_log.info("omit_batch")

    assert len(captured) == 1
    assert "batch_id" not in captured[0]


def test_bind_job_context_batch_id_present_when_set() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
            batch_id="batch-123",
        )
        bound_log.info("present_batch")

    assert len(captured) == 1
    assert captured[0]["batch_id"] == "batch-123"


# ── span_id omitted when None ────────────────────────────────


def test_bind_job_context_span_id_omitted_when_none() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
            span_id=None,
        )
        bound_log.info("omit_span")

    assert len(captured) == 1
    assert "span_id" not in captured[0]


# ── trace_id defaults to "" when no active span ────────


def test_bind_job_context_trace_id_empty_string_when_no_otel() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        )
        bound_log.info("empty_trace")

    assert len(captured) == 1
    assert captured[0]["trace_id"] == ""


# ── bind_job_context returns immutable new BoundLogger ──────────────


def test_bind_job_context_returns_new_logger_does_not_mutate_original() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()
    original_log = obs_mod.get_logger("test")

    bound_log = obs_mod.bind_job_context(
        original_log,
        job_id=job_id,
        actor="test_actor",
        queue="default",
        attempt=1,
        identity_key=None,
        trace_id="",
    )

    with structlog.testing.capture_logs() as captured:
        original_log.info("original_event")
        bound_log.info("bound_event")

    assert len(captured) == 2
    assert "job_id" not in captured[0]
    assert captured[1]["job_id"] == str(job_id)


# ── worker_id via contextvars ────────────────────────


def test_worker_id_contextvar_appears_on_log_lines() -> None:
    from taskq._json import structlog_serializer

    obs_mod.setup_logging()

    try:
        structlog.contextvars.bind_contextvars(worker_id="wkr-test-uuid")

        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        handler.setFormatter(
            structlog.stdlib.ProcessorFormatter(
                processors=[
                    structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                    structlog.processors.JSONRenderer(serializer=structlog_serializer),
                ],
                foreign_pre_chain=[
                    structlog.processors.TimeStamper(fmt="iso", utc=True),
                    structlog.stdlib.add_log_level,
                    structlog.stdlib.ExtraAdder(),
                ],
            )
        )
        test_logger = logging.getLogger("_test_wkr_sync")
        test_logger.handlers.clear()
        test_logger.addHandler(handler)
        test_logger.setLevel(logging.DEBUG)

        log = obs_mod.get_logger("_test_wkr_sync")
        log.info("worker_scope_event")

        output = buf.getvalue().strip()
        parsed = json.loads(output)
        assert parsed["worker_id"] == "wkr-test-uuid"
    finally:
        structlog.contextvars.clear_contextvars()


async def test_worker_id_contextvar_propagates_to_coroutine() -> None:
    from taskq._json import structlog_serializer

    obs_mod.setup_logging()

    try:
        structlog.contextvars.bind_contextvars(worker_id="wkr-async-uuid")

        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        handler.setFormatter(
            structlog.stdlib.ProcessorFormatter(
                processors=[
                    structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                    structlog.processors.JSONRenderer(serializer=structlog_serializer),
                ],
                foreign_pre_chain=[
                    structlog.processors.TimeStamper(fmt="iso", utc=True),
                    structlog.stdlib.add_log_level,
                    structlog.stdlib.ExtraAdder(),
                ],
            )
        )
        test_logger = logging.getLogger("_test_wkr_async")
        test_logger.handlers.clear()
        test_logger.addHandler(handler)
        test_logger.setLevel(logging.DEBUG)

        async def _emit_log() -> None:
            log = obs_mod.get_logger("_test_wkr_async")
            log.info("coroutine_event")

        await _emit_log()

        output = buf.getvalue().strip()
        parsed = json.loads(output)
        assert parsed["worker_id"] == "wkr-async-uuid"
    finally:
        structlog.contextvars.clear_contextvars()


# ── bind_job_context overhead stays bounded ──────────────────────────


@pytest.mark.slow
def test_bind_job_context_performance_bounded() -> None:
    """bind_job_context is a hot-path helper - guard against gross regressions.

    The bound is deliberately loose (100µs vs the ~5µs typical) so the test
    catches an accidental O(n)/IO regression without flaking on loaded CI
    runners; the median is used so a single scheduler hiccup can't fail it.
    """
    import statistics
    import time

    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    log = obs_mod.get_logger("test.perf")
    job_id = new_job_id()

    durations: list[float] = []
    for _ in range(200):
        t0 = time.perf_counter_ns()
        obs_mod.bind_job_context(
            log,
            job_id=job_id,
            actor="perf_actor",
            queue="default",
            attempt=1,
            identity_key="idk-1",
            trace_id="a" * 32,
            batch_id="batch-1",
        )
        t1 = time.perf_counter_ns()
        durations.append((t1 - t0) / 1000)

    median_us = statistics.median(durations)
    assert median_us < 100, f"bind_job_context median {median_us:.2f}µs exceeds 100µs budget"


# ── log_state_change emits correct kind and states ──────


def test_log_state_change_emits_correct_fields() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="abc123",
        )
        obs_mod.log_state_change(bound_log, from_state="pending", to_state="running")

    assert len(captured) == 1
    entry = captured[0]
    assert entry["kind"] == "state_change"
    assert entry["from_state"] == "pending"
    assert entry["to_state"] == "running"
    assert entry["job_id"] == str(job_id)
    assert entry["log_level"] == "info"


def test_log_state_change_with_extra_fields() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        )
        obs_mod.log_state_change(
            bound_log, from_state="running", to_state="succeeded", payload_hash="abcd1234"
        )

    assert len(captured) == 1
    assert captured[0]["payload_hash"] == "abcd1234"


# ── log_state_change does not raise on unknown state values ────


def test_log_state_change_unknown_states_do_not_raise() -> None:
    obs_mod.setup_logging()

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        obs_mod.log_state_change(log, from_state="INVALID", to_state="ALSO_INVALID")

    assert len(captured) == 1
    assert captured[0]["kind"] == "state_change"
    assert captured[0]["from_state"] == "INVALID"
    assert captured[0]["to_state"] == "ALSO_INVALID"


# ── log_cancel_phase_change emits correct kind and phases ──


def test_log_cancel_phase_change_emits_correct_fields() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=3,
            identity_key=None,
            trace_id="def456",
        )
        obs_mod.log_cancel_phase_change(bound_log, from_phase=1, to_phase=2)

    assert len(captured) == 1
    entry = captured[0]
    assert entry["kind"] == "cancel_phase_change"
    assert entry["from_phase"] == 1
    assert entry["to_phase"] == 2
    assert entry["job_id"] == str(job_id)
    assert entry["log_level"] == "info"


def test_log_cancel_phase_change_does_not_include_cancel_observed_at() -> None:
    from taskq._ids import new_job_id

    obs_mod.setup_logging()
    job_id = new_job_id()

    with structlog.testing.capture_logs() as captured:
        bound_log = obs_mod.bind_job_context(
            obs_mod.get_logger("test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        )
        obs_mod.log_cancel_phase_change(bound_log, from_phase=0, to_phase=1)

    assert len(captured) == 1
    assert "cancel_observed_at" not in captured[0]


def test_log_cancel_phase_change_with_extra_fields() -> None:
    obs_mod.setup_logging()

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        obs_mod.log_cancel_phase_change(log, from_phase=0, to_phase=1, worker_id="wkr-1")

    assert len(captured) == 1
    assert captured[0]["worker_id"] == "wkr-1"


# ── redact_payload does not include raw payload ────────


def test_redact_payload_returns_16_char_hex() -> None:
    result = obs_mod.redact_payload({"ssn": "123-45-6789"})
    assert len(result) == 16
    assert all(c in "0123456789abcdef" for c in result)


def test_redact_payload_does_not_contain_raw_data() -> None:
    result = obs_mod.redact_payload({"secret": "super_secret_value_42"})
    assert "super_secret_value_42" not in result


def test_redact_payload_deterministic() -> None:
    payload = {"key": "value", "num": 42}
    assert obs_mod.redact_payload(payload) == obs_mod.redact_payload(payload)


def test_redact_payload_different_inputs_different_outputs() -> None:
    a = obs_mod.redact_payload({"id": 1})
    b = obs_mod.redact_payload({"id": 2})
    assert a != b


# ── redact_payload: realistic payloads redact without leaking fragments ─────


def test_redact_payload_handles_realistic_payloads() -> None:
    """A production-shaped payload - nesting, unicode, lists, nulls, numbers -
    redacts to the same contract the simple shapes pin: 16 hex characters,
    deterministic for the same input."""
    payload = {
        "user": {"name": "Ada Lovelace", "email": "ada@example.com"},
        "tokens": ["sk-live-123", "sk-live-456"],
        "count": 42,
        "ratio": 0.25,
        "nested": {"a": [1, {"b": None}]},
        "note": "naïve-日本語-🎛",
        "ok": True,
        "missing": None,
    }

    result = obs_mod.redact_payload(payload)

    assert len(result) == 16
    assert all(c in "0123456789abcdef" for c in result)
    assert result == obs_mod.redact_payload(payload)


def test_log_line_with_redacted_payload_hash_leaks_no_payload_fragments() -> None:
    """The operator-facing contract redaction exists for: a rendered log
    line that carries the redacted payload hash carries no fragment of the
    payload it stands for. A caller who logs ``payload_hash=redact_payload
    (payload)`` - the only sanctioned way payload-derived data reaches a
    log line - must never see payload content in the rendered output."""
    from taskq._json import structlog_serializer

    obs_mod.setup_logging(log_format="json")

    payload = {
        "ssn": "123-45-6789",
        "email": "ada@example.com",
        "token": "sk-live-abc123def456",
        "nested": {"card": "4242 4242 4242 4242"},
    }

    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                structlog.processors.JSONRenderer(serializer=structlog_serializer),
            ],
            foreign_pre_chain=[
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.stdlib.add_log_level,
                structlog.stdlib.ExtraAdder(),
            ],
        )
    )
    test_logger = logging.getLogger("_test_redact_leak")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    log = obs_mod.get_logger("_test_redact_leak")
    log.info("job_failed", payload_hash=obs_mod.redact_payload(payload))

    output = buf.getvalue()
    assert output.strip(), "the event carrying the redacted hash must render"
    for fragment in (
        "123-45-6789",
        "ada@example.com",
        "sk-live-abc123def456",
        "4242 4242 4242 4242",
    ):
        assert fragment not in output, (
            "a rendered log line carrying the redacted payload hash must "
            f"contain no payload fragments; leaked {fragment!r}"
        )


# ── event names: kebab-case, matching the existing convention ──────
#
# Two events introduced by this integration shipped with snake_case names
# while every other log event in the codebase is kebab-case
# ("state-change", "job-failed", "cron-tick-lock-contended", ...). They never
# existed on main, so renaming them breaks no downstream consumer.


async def test_cancel_where_notify_failed_event_name_is_kebab(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bulk-cancel NOTIFY failure warning emits ``cancel-where-notify-failed``."""
    import contextlib
    from datetime import timedelta
    from unittest.mock import Mock

    from taskq._ids import new_uuid
    from taskq.backend import postgres as pg_mod
    from taskq.backend._cancel_bulk import NotifyTarget
    from taskq.backend._protocol import BulkCancelResult, JobFilter
    from taskq.backend.clock import Clock
    from taskq.backend.postgres import PostgresBackend
    from taskq.constants import (
        DEFAULT_EVENT_WRITER_BATCH_SIZE,
        DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    )

    mock_deps = Mock()
    mock_deps.settings.schema_name = "taskq_test"
    # Declared BackendSettings field, read directly by cancel_where now that
    # the protocol carries the event-writer knobs: supply it explicitly so
    # the Mock stands in for a real settings object instead of relying on
    # Mock auto-attributes (whose child-Mock values do not survive
    # the int() coercion).
    mock_deps.settings.event_writer_batch_size = DEFAULT_EVENT_WRITER_BATCH_SIZE
    mock_deps.settings.event_writer_statement_timeout_ms = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS
    pool = Mock()

    class _NotifyFailsConn:
        async def execute(self, sql: str, *args: object) -> str:
            raise RuntimeError("pg_notify pipe broken")

    @contextlib.asynccontextmanager
    async def _acquire_failing_notify():
        yield _NotifyFailsConn()

    pool.acquire = lambda: _acquire_failing_notify()
    mock_deps.worker_pool = pool
    backend = PostgresBackend(
        deps=mock_deps,
        clock=Mock(spec=Clock),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )

    result = BulkCancelResult(
        cancelled_directly=0,
        cancel_requested=1,
        cancelled_ids=(),
        cancel_requested_ids=(),
    )
    target = NotifyTarget(job_id=new_uuid(), worker_id=new_uuid())

    async def _fake_cancel_where(
        pool: object,
        schema: str,
        filter: object,
        reason: object,
        # Mirrors the real callable's batch cap and per-batch timeout so the
        # signature-drift detector sees a faithful double; the fake ignores
        # both.
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ) -> tuple[BulkCancelResult, list[NotifyTarget]]:
        return result, [target]

    monkeypatch.setattr(pg_mod, "_cancel_where", _fake_cancel_where)

    with structlog.testing.capture_logs() as logs:
        await backend.cancel_where(JobFilter(tags=("tenant-x",)), reason="offboard")

    events = [e["event"] for e in logs]
    assert "cancel-where-notify-failed" in events
    assert "cancel_where_notify_failed" not in events


async def test_pg_credential_refresh_failed_event_name_is_kebab() -> None:
    """The per-connection credential refresh failure emits ``pg-credential-refresh-failed``."""
    from unittest.mock import AsyncMock, MagicMock, patch

    from taskq.auth import PgCredential, make_pg_pool_factory

    from .test_auth import _pw

    class _BrokenProvider:
        """Succeeds at pool-build time, fails on the per-connection refresh."""

        def __init__(self) -> None:
            self.calls = 0

        async def get_pg_credential(self) -> PgCredential:
            self.calls += 1
            if self.calls == 1:
                return PgCredential(password="ok")
            raise TimeoutError("IMDS token endpoint unreachable")

    factory = make_pg_pool_factory("postgresql://user@host/db", _BrokenProvider())
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()
    password_arg = mock_create.call_args.kwargs["password"]

    with structlog.testing.capture_logs() as logs, pytest.raises(TimeoutError):
        await _pw(password_arg)

    events = [e["event"] for e in logs]
    assert "pg-credential-refresh-failed" in events
    assert "pg_credential_refresh_failed" not in events
