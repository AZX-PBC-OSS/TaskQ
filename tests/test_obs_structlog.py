"""Unit tests for structured logging infrastructure.

Validates the obs._structlog functions in isolation using
``structlog.testing.capture_logs()`` and the in-memory backend.

The ``_logging_configured_guard`` autouse fixture (imported into
conftest.py from ``taskq.testing.otel``) snapshots and restores structlog
global state between tests, handling the ``cache_logger_on_first_use`` +
``capture_logs()`` interaction.
"""

import asyncio
import contextlib
import io
import json
import logging
from typing import cast

import jsonschema
import pytest
import structlog
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider

import taskq.obs as obs_mod
from taskq._ids import new_job_id, new_uuid

_LOG_LINE_SCHEMA: dict[str, object] = {
    "type": "object",
    "required": ["kind"],
    "properties": {
        "kind": {"type": "string"},
    },
}


# ── Mandatory fields on every log line ────────────────────────────


def test_mandatory_fields_on_captured_log_line() -> None:
    """Mandatory fields on every log line."""
    obs_mod.setup_logging(log_format="json")

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        log.info("test_event", kind="state_change")

    assert len(captured) == 1
    entry = captured[0]
    assert "event" in entry
    assert "log_level" in entry
    assert entry.get("kind") == "state_change"


def test_captured_log_serializes_to_valid_json() -> None:
    """Output serializes to valid JSON."""
    obs_mod.setup_logging(log_format="json")

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        log.info("json_check")

    assert len(captured) == 1
    rendered = json.dumps(captured[0])
    parsed = json.loads(rendered)
    assert isinstance(parsed, dict)


def test_rendered_json_log_has_level_and_timestamp() -> None:
    """Rendered JSON log line has level, timestamp, and kind."""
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
    test_logger = logging.getLogger("_test_tu1_render")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    log = obs_mod.get_logger("_test_tu1_render")
    log.info("render_test", kind="state_change")

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert "level" in parsed
    assert "timestamp" in parsed
    assert parsed["kind"] == "state_change"


# ── Bound logger carries job context fields ──────────────────────


def test_bound_logger_carries_job_context_fields() -> None:
    """Bound logger carries job context fields."""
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


# ── identity_key omitted when None ───────────────────────────────


def test_identity_key_omitted_when_none() -> None:
    """identity_key omitted when None."""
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


# ── batch_id omitted when None; present when supplied ─────────────


def test_batch_id_omitted_when_none() -> None:
    """batch_id omitted when None."""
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


def test_batch_id_present_when_supplied() -> None:
    """batch_id present when supplied."""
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


# ── log_state_change emits correct kind and states ───────────────


def test_log_state_change_emits_correct_kind_and_states() -> None:
    """log_state_change emits correct kind and states."""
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
    # The event name as well as the kind: asserting only `kind` is what let the
    # two backends drift apart, the in-memory path emitting "state_change" as
    # its event name against this one's "state-change" for the same logical
    # transition. Operators filtering on event saw one backend's transitions.
    assert entry["event"] == "state-change"
    assert entry["kind"] == "state_change"
    assert entry["from_state"] == "pending"
    assert entry["to_state"] == "running"
    assert entry["job_id"] == str(job_id)
    assert entry["log_level"] == "info"


def test_every_backend_emits_one_state_change_event_name() -> None:
    """All state-change log emitters agree on a single event name.

    The divergence this pins spanned 18 call sites across four modules of the
    in-memory backend against one in the Postgres path, so no single runtime
    path observes it: catching it means looking at every emitter at once.
    ``kind=`` deliberately stays snake_case - it is the persisted
    ``job_events.kind`` value and part of the Backend protocol's Literal, not
    a log event name.
    """
    import ast
    from pathlib import Path

    src_root = Path(obs_mod.__file__).resolve().parent.parent
    levels = {"debug", "info", "warning", "error", "exception", "critical"}
    emitters: dict[str, list[str]] = {}
    for path in sorted(src_root.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in levels
                and node.args
            ):
                continue
            first = node.args[0]
            if not (isinstance(first, ast.Constant) and isinstance(first.value, str)):
                continue
            name = first.value
            if "state" in name and "change" in name and "cancel" not in name:
                emitters.setdefault(name, []).append(
                    f"{path.relative_to(src_root).as_posix()}:{node.lineno}"
                )

    assert emitters, "no state-change log emitters found - the scan is broken"
    assert set(emitters) == {"state-change"}, (
        "state-change is logged under more than one event name; operators "
        "filtering on event see only some backends' transitions:\n"
        + "\n".join(f"  {n!r}: {len(s)} site(s), e.g. {s[0]}" for n, s in sorted(emitters.items()))
    )


# ── log_cancel_phase_change emits correct kind and phases ────────


def test_log_cancel_phase_change_emits_correct_kind_and_phases() -> None:
    """log_cancel_phase_change emits correct kind and phases."""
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


# ── OTel span context processor injects trace_id and span_id ─────


def test_otel_span_processor_injects_trace_id_and_span_id() -> None:
    """OTel span context processor injects trace_id and span_id."""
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
    test_logger = logging.getLogger("_test_otel_span")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    with tracer.start_as_current_span("test.span") as span:
        log = obs_mod.get_logger("_test_otel_span")
        log.info("otel_test")
        ctx = span.get_span_context()

    output = buf.getvalue().strip()
    parsed = json.loads(output)
    assert parsed["trace_id"] == format(ctx.trace_id, "032x")
    assert parsed["span_id"] == format(ctx.span_id, "016x")


# ── trace_id="" when no active span; span_id absent ──────────────


def test_trace_id_empty_when_no_active_span() -> None:
    """trace_id="" when no active span."""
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
    assert "span_id" not in captured[0]


# ── otel_span_processor: span-context edge cases ─────────────────


def test_otel_span_processor_no_injection_for_invalid_span_context() -> None:
    """A current span whose context is invalid (e.g. the INVALID_SPAN
    placeholder) injects nothing, like no span at all."""
    from taskq.obs import _structlog as structlog_mod

    with trace.use_span(trace.INVALID_SPAN):
        event_dict: structlog.types.EventDict = {"event": "test"}
        result = structlog_mod.otel_span_processor(None, "info", event_dict)
    assert "trace_id" not in result
    assert "span_id" not in result


def test_otel_span_processor_nested_sub_span_overwrites_span_id() -> None:
    """A nested sub-span within the same trace overwrites ``span_id`` while
    ``trace_id`` stays on the enclosing trace."""
    from taskq.obs import _structlog as structlog_mod

    provider = TracerProvider()
    tracer = provider.get_tracer("test")
    with tracer.start_as_current_span("outer") as outer:
        outer_event: structlog.types.EventDict = {"event": "outer"}
        outer_result = structlog_mod.otel_span_processor(None, "info", outer_event)
        with tracer.start_as_current_span("inner") as inner:
            inner_event: structlog.types.EventDict = {"event": "inner"}
            inner_result = structlog_mod.otel_span_processor(None, "info", inner_event)

    assert outer_result["span_id"] == format(outer.get_span_context().span_id, "016x")
    assert inner_result["span_id"] == format(inner.get_span_context().span_id, "016x")
    assert outer_result["span_id"] != inner_result["span_id"]
    assert outer_result["trace_id"] == inner_result["trace_id"]


# ── setup_logging idempotency ─────────────────────────────────────


def test_setup_logging_idempotent() -> None:
    """setup_logging idempotency."""
    obs_mod.setup_logging()
    obs_mod.setup_logging()

    pf_handlers: list[logging.StreamHandler[str]] = [  # type: ignore[reportInvalidTypeArguments] # Why: pyright cannot narrow StreamHandler generic from isinstance check on handlers list; the handlers are always StreamHandlers writing to stderr/stdout.
        h
        for h in logging.root.handlers
        if isinstance(h, logging.StreamHandler)
        and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
    ]
    assert len(pf_handlers) == 1

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test_idempotency")
        log.info("idempotent_check")

    assert len(captured) == 1


# ── ConsoleRenderer when log_format="console" ────────────────────


def test_console_renderer_output_not_valid_json() -> None:
    """ConsoleRenderer when log_format="console"."""
    obs_mod.setup_logging(log_format="console")

    buf = io.StringIO()
    handler = logging.StreamHandler(buf)

    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                structlog.dev.ConsoleRenderer(),
            ],
            foreign_pre_chain=[
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.stdlib.add_log_level,
                structlog.stdlib.ExtraAdder(),
            ],
        )
    )
    test_logger = logging.getLogger("_test_tu10_console")
    test_logger.handlers.clear()
    test_logger.addHandler(handler)
    test_logger.setLevel(logging.DEBUG)

    log = obs_mod.get_logger("_test_tu10_console")
    log.info("console_test", kind="state_change")

    output = buf.getvalue().strip()
    assert output
    with pytest.raises(json.JSONDecodeError):
        json.loads(output)


# ── redact_payload does not include raw payload ──────────────────


def test_redact_payload_returns_16_char_hex() -> None:
    """redact_payload does not include raw payload."""
    result = obs_mod.redact_payload({"ssn": "123-45-6789"})
    assert len(result) == 16
    assert all(c in "0123456789abcdef" for c in result)
    assert "123" not in result


# ── redact_payload is deterministic ──────────────────────────────


def test_redact_payload_deterministic() -> None:
    """redact_payload is deterministic."""
    payload = {"key": "value", "num": 42}
    assert obs_mod.redact_payload(payload) == obs_mod.redact_payload(payload)


# ── worker_id field appears on worker-scope logs ─────────────────


def test_worker_id_appears_on_worker_scope_logs() -> None:
    """worker_id field appears on worker-scope logs."""
    obs_mod.setup_logging()

    try:
        structlog.contextvars.bind_contextvars(worker_id="wkr-test-uuid")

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
        test_logger = logging.getLogger("_test_tu13_worker")
        test_logger.handlers.clear()
        test_logger.addHandler(handler)
        test_logger.setLevel(logging.DEBUG)

        log = obs_mod.get_logger("_test_tu13_worker")
        log.info("heartbeat_tick")

        output = buf.getvalue().strip()
        parsed = json.loads(output)
        assert parsed["worker_id"] == "wkr-test-uuid"
    finally:
        structlog.contextvars.clear_contextvars()


# ── Mandatory field schema validation ───────────────────────────


def test_schema_validation_passes_for_complete_log_line() -> None:
    """Mandatory field schema validation passes for complete line."""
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
    jsonschema.validate(instance=captured[0], schema=_LOG_LINE_SCHEMA)


def test_schema_validation_fails_when_kind_absent() -> None:
    """Schema validation fails when kind is absent."""
    log_dict_without_kind: dict[str, object] = {
        "event": "something",
        "log_level": "info",
    }
    with pytest.raises(jsonschema.ValidationError, match="kind"):
        jsonschema.validate(instance=log_dict_without_kind, schema=_LOG_LINE_SCHEMA)


# ── log_state_change does not raise on unknown state values ───────


def test_log_state_change_unknown_states_do_not_raise() -> None:
    """log_state_change does not raise on unknown state values."""
    obs_mod.setup_logging()

    with structlog.testing.capture_logs() as captured:
        log = obs_mod.get_logger("test")
        obs_mod.log_state_change(log, from_state="INVALID", to_state="ALSO_INVALID")

    assert len(captured) == 1
    assert captured[0]["kind"] == "state_change"
    assert captured[0]["from_state"] == "INVALID"
    assert captured[0]["to_state"] == "ALSO_INVALID"


# ── Missing mandatory field detected by schema validator ──────────


def test_missing_mandatory_field_detected_by_schema_validator() -> None:
    """Missing mandatory field detected by schema validator."""
    log_dict: dict[str, object] = {"event": "test", "log_level": "info"}
    with pytest.raises(jsonschema.ValidationError, match="kind") as exc_info:
        jsonschema.validate(instance=log_dict, schema=_LOG_LINE_SCHEMA)
    assert "kind" in str(exc_info.value.message)


# ── Level filtering happens before the processor chain ────────────


def test_debug_below_configured_level_skips_processor_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``debug()`` call at the default INFO level must not run the
    processors at all: per-job DEBUG sites otherwise pay the whole chain
    (contextvars merge, timestamp, OTel span lookup, scrub) for a line
    stdlib then drops.

    The spy is installed on the module global ``otel_span_processor``, so the
    ``calls`` assertions also pin that ``_shared_processors()`` rebuilds the
    chain from that global rather than freezing it at import: a frozen
    reference would leave the spy uncalled and fail here.
    """
    from taskq.obs import _structlog as structlog_mod

    calls: list[str] = []
    real_span_processor = structlog_mod.otel_span_processor

    def spy(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        calls.append(method)
        return real_span_processor(logger, method, event_dict)

    monkeypatch.setattr(structlog_mod, "otel_span_processor", spy)
    obs_mod.setup_logging(level="INFO")

    log = obs_mod.get_logger("_test_level_filter")
    log.debug("dropped_before_processing")
    assert calls == []

    log.info("processed")
    assert calls == ["info"]


# ── The default (pre-setup_logging) chain filters at the same position ─


def test_default_chain_drops_below_level_before_processors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pre-``setup_logging`` default chain filters at the first position.

    structlog's built-in default chain has no level filter, so an embedding
    application that never calls :func:`setup_logging` paid the whole
    processor chain per record and let stdlib drop the line afterwards. The
    chain ``_install_default_chain`` installs at import must therefore keep
    ``filter_by_level`` first (the position the configured chain puts it)
    and stay uncached, so a logger materialized pre-setup still picks the
    configured chain up when ``setup_logging`` runs. The autouse guard's
    ``structlog.reset_defaults()`` wipes the import-time install per test,
    so the pin re-installs it.
    """
    from taskq.obs import _structlog as structlog_mod

    structlog_mod._install_default_chain()

    config = structlog.get_config()
    assert config["processors"][0] is structlog.stdlib.filter_by_level
    assert config["cache_logger_on_first_use"] is False

    calls: list[str] = []
    real_merge = structlog.contextvars.merge_contextvars

    def spy(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        calls.append(method)
        return real_merge(logger, method, event_dict)

    monkeypatch.setattr(structlog.contextvars, "merge_contextvars", spy)
    # The guard's reset wiped the import-time install, and the reinstall
    # above configured the chain again: reset once more so this install
    # simulates the import-time state (structlog unconfigured).
    structlog.reset_defaults()
    structlog_mod._install_default_chain()

    logging.root.setLevel(logging.WARNING)
    log = obs_mod.get_logger("_test_default_filter")
    log.debug("dropped_by_default_chain")
    assert calls == []

    log.warning("kept_by_default_chain")
    assert calls == ["warning"]


# ── The DEBUG_ONLY fast path (loop-lag, poll-cadence) ─────────────


def _install_chain_entry_spy(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, object]]:
    """Configure the canonical chain with a recording spy at its FIRST
    position (``filter_by_level``), and return the event dicts that entered
    it.

    First position on purpose: a gated call site must not enter structlog at
    all, and an ungated DEBUG_ONLY site is dropped by the events-level
    filter - a spy further down the chain could not tell the two apart.
    """
    seen: list[dict[str, object]] = []
    real_first_processor = structlog.stdlib.filter_by_level

    def spy(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        seen.append(dict(event_dict))
        return real_first_processor(logger, method, event_dict)

    monkeypatch.setattr(structlog.stdlib, "filter_by_level", spy)
    obs_mod.setup_logging(level="INFO")
    return seen


def test_debug_event_gate_is_the_filters_debug_only_arm() -> None:
    """``is_debug_events_enabled`` must mean exactly "the filter passes a
    DEBUG_ONLY event". The two per-tick call sites gate on it, so drift in
    either direction either silences the ``debug`` stream or reopens the
    per-beat structlog cost the gate exists to remove."""
    from taskq.obs import _structlog as structlog_mod

    for level in ("info", "warning", "off", "debug"):
        structlog_mod.set_events_level(level)
        kept = True
        try:
            structlog_mod.events_level_filter(
                logging.getLogger("taskq.worker._watchdog"), "info", {"event": "loop-lag"}
            )
        except structlog.DropEvent:
            kept = False
        assert structlog_mod.is_debug_events_enabled() is kept, (
            f"at {level!r} is_debug_events_enabled() says "
            f"{structlog_mod.is_debug_events_enabled()} but the events-level "
            f"filter {'keeps' if kept else 'drops'} loop-lag"
        )


async def test_loop_lag_emit_enters_structlog_only_at_debug(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The watchdog's per-landed-beat ``loop-lag`` trace costs nothing while
    the events level is not ``debug``: the real poll path never enters the
    processor chain. At ``debug`` it emits the same event name, kind,
    detector, and lag as before, and a runtime level change takes effect on
    the very next beat."""
    from taskq.obs import _structlog as structlog_mod
    from taskq.worker._watchdog import LoopLagWatchdog, LoopLiveness

    seen = _install_chain_entry_spy(monkeypatch)
    now = [0.0]

    def clock() -> float:
        return now[0]

    watchdog = LoopLagWatchdog(
        asyncio.get_running_loop(),
        LoopLiveness(clock=clock),
        budget=60.0,
        warn_budget=30.0,
        startup_grace=0.0,
        enabled=False,
        clock=clock,
    )

    async def one_beat() -> None:
        # The real per-poll path: the beat the previous poll queued lands on
        # the loop, then the next poll samples its latency.
        now[0] += 0.25
        await asyncio.sleep(0)
        watchdog._poll()  # pyright: ignore[reportPrivateUsage]  # Why: _poll is the production per-poll entry the trace rides.

    await one_beat()  # primes the first outstanding beat request
    assert seen == [], "the priming poll must not have emitted anything"
    for level in ("info", "warning", "off"):
        structlog_mod.set_events_level(level)
        await one_beat()
        assert seen == [], (
            f"at events level {level!r} the per-beat loop-lag trace entered "
            f"structlog: {[entry.get('event') for entry in seen]}"
        )

    structlog_mod.set_events_level("debug")
    await one_beat()
    assert seen == [
        {
            "event": "loop-lag",
            "kind": "debug",
            "lag_seconds": 0.25,
            "detector": "event-loop-lag",
        }
    ], f"the debug trace must be identical to before, got {seen}"

    # The level is read per beat, not cached at watchdog construction.
    seen.clear()
    structlog_mod.set_events_level("warning")
    await one_beat()
    assert seen == [], "a runtime drop to warning must stop the trace immediately"


async def test_poll_cadence_emit_enters_structlog_only_at_debug(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One running producer follows events-level changes on its next round.

    Non-debug rounds never enter the processor chain. The debug round emits
    the same event name, kind, worker id, and slot counts as before.
    """
    from taskq.backend._protocol import Backend
    from taskq.obs import _structlog as structlog_mod
    from taskq.worker.run import producer_loop
    from tests.test_worker_producer_wake import _producer_deps

    seen = _install_chain_entry_spy(monkeypatch)
    levels = ("info", "warning", "off", "debug", "warning")
    round_started = [asyncio.Event() for _ in levels]
    release_round = [asyncio.Event() for _ in levels]
    shutdown_event = asyncio.Event()
    slot_freed_event = asyncio.Event()
    worker_id = new_uuid()

    class _ControlledRounds:
        def __init__(self) -> None:
            self.round = 0

        async def dispatch_batch(
            self,
            *,
            worker_id: object,
            queues: object,
            limit: int,
            lock_lease: object,
        ) -> list[object]:
            round_index = self.round
            self.round += 1
            round_started[round_index].set()
            await release_round[round_index].wait()
            if round_index == len(levels) - 1:
                shutdown_event.set()
            else:
                slot_freed_event.set()
            return []

    structlog_mod.set_events_level(levels[0])
    task = asyncio.create_task(
        producer_loop(
            _producer_deps(poll_interval=5.0),  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in deps, the established producer-loop unit pattern.
            asyncio.Queue(maxsize=4),
            shutdown_event,
            asyncio.Event(),
            backend=cast(Backend, _ControlledRounds()),
            worker_id=worker_id,
            slot_freed_event=slot_freed_event,
        )
    )
    try:
        await asyncio.wait_for(round_started[0].wait(), timeout=5.0)
        expected_trace: list[dict[str, object]] = []
        for round_index, level in enumerate(levels):
            # Later rounds are already in dispatch when the level changes: this
            # proves the running loop reads the new value rather than caching it.
            structlog_mod.set_events_level(level)
            release_round[round_index].set()
            if round_index + 1 < len(levels):
                await asyncio.wait_for(round_started[round_index + 1].wait(), timeout=5.0)
            else:
                await asyncio.wait_for(task, timeout=5.0)

            if level == "debug":
                expected_trace = [
                    {
                        "event": "poll-cadence",
                        "kind": "debug",
                        "worker_id": str(worker_id),
                        "claimed": 0,
                        "available": 4,
                    }
                ]
            trace = [entry for entry in seen if entry.get("event") == "poll-cadence"]
            assert trace == expected_trace, (
                f"at events level {level!r} the running producer's traces were {trace}"
            )
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
