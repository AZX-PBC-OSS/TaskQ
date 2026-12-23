"""The ``TASKQ_LOG_EVENTS_LEVEL`` verbosity knob: unit pins.

The knob governs the STREAMING DUPLICATE of the job_events ledger only:
every state change is durably ledgered in the same transaction as the
state itself, so the filter suppresses log lines without ever touching
the audit trail. These tests pin:

- the setting exists, defaults to ``info``, and is case-insensitive;
- ``info`` is a full passthrough (byte-identical stream to pre-change);
- ``warning`` drops the happy path and KEEPS the anomaly stream (even
  the anomaly events logged at INFO);
- ``off`` keeps WARNING-and-above only (never blinds the operator to
  failures);
- ``debug`` ADDS the per-tick internals (``loop-lag``, ``poll-cadence``);
- unclassified events fail open at every level;
- logger-namespace scoping holds for host loggers, the
  ``event_dict["logger"]`` / ``["logger_name"]`` fallbacks, and the
  unnamed structlog logger factories (``PrintLoggerFactory`` /
  ``WriteLoggerFactory``);
- the public state accessors (``get_events_level`` /
  ``is_logging_configured``) and ``install_events_level_filter`` behave
  as documented.

The filter is tested through ``capture_logs(processors=[...])``: the
context manager applies exactly the processors passed, so the filter
runs in isolation. Tests that need the process-global structlog
configuration (installation, factory behaviour) configure it directly;
the suite's autouse logging guard restores it. The end-to-end proof (a
real worker subprocess with the env var set: the failed-job line
survives, the state-change lines gone, the ledger untouched) lives in
``tests/system_e2e/test_log_events_levels.py``.
"""

from __future__ import annotations

import io
import json
import logging
import threading

import pytest
import structlog

import taskq.obs as obs_mod
from taskq.obs import _structlog as obs_structlog
from taskq.settings import WorkerSettings

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"

# Load-bearing members of the classification table (whose full contents and
# rationale live in the production module's docstring).
_PG_WRITE_FAILURE_EVENTS = (
    "cancel-pg-write-failed",
    "force-cancel-pg-write-failed",
    "release-pg-write-failed",
)

_HAPPY_REPRESENTATIVES = (
    "state-change",
    "cancel_phase_change",
    "dispatch",
    "prune-completed",
    "prune-fire-catchup",
    "batches pruned",
    "archive-expiry-completed",
    "archive-expiry-fire-catchup",
    "prune-drain-cut-shutdown",
    "archive-expiry-drain-cut-shutdown",
    "keepalive-applied",
    "health-server-started",
    "producer-loop-exit",
    "cron-schedule-registered",
    "cron-schedule-converged",
    "cron-orphan-schedules-pruned",
    "cron-overlap-suppressed",
    "cron-dst-overlap-second-deferred",
    "stale-batches-completed",
    "migration-concurrent-index-completed",
    "isolated-pool-opened",
    "workgroup-isolated-pool-sizing",
    "pg-credential-dsn-username-preserved",
    "hypertable-disable-archive-census-started",
    "hypertable-archive-foreign-key-restored",
)
_ANOMALY_REPRESENTATIVES = (
    "job-failed",
    "heartbeat-tick-failure",
    "heartbeat-tick-unexpected-error",
    "terminal-write-failed",
    # The ack-loss recovery pair: a write whose lost acknowledgement the
    # read-back confirmed, and the bounded read-back that could not run.
    "terminal-write-ack-lost-recovered",
    "terminal-write-ack-check-failed",
    # The shutdown orchestrator's last-resort durability failures: emitted at
    # WARNING today (so they survive every level by the level rule alone);
    # classification is what keeps a re-levelled call site deliberate.
    *_PG_WRITE_FAILURE_EVENTS,
    "isolate-self-complete",  # warning-level in production (the heartbeat's
    # shutdown path emits it at .warning); survives warning by name either way
    "rate-limit-dependency-failure",
    "worker-watchdog-trip",
    "cron-tick-failed",
    "sweep-expired-locks-failed",
    "batch-prune-aborted",
    "batch-prune-unavailable",
    "prune-drain-cut-demotion",
    "archive-expiry-drain-cut-demotion",
    # TaskQ's delegated credential-provider teardown failures: WARNING in
    # production, so an operator at `warning` or `off` still sees a provider
    # that failed or hung while the client closed.
    "provider-teardown-close-error",
    "provider-teardown-close-timeout",
    # The HTTP progress stream's rotation and resolver anomalies: WARNING in
    # production, so an operator at `warning` or `off` still sees a live stream
    # that could not follow its Redis resource.
    "sse-redis-unavailable",
    "sse-redis-resubscribe-failed",
    "progress-stream-resolver-not-reinvocable",
    # One event name for a host session verifier that raised on any SSE
    # stream's re-check, so an operator reads the crash itself rather than a
    # contradictory revocation line.
    "sse-session-verifier-error",
    # The background progress flush tick overran its deadline (a hung pool or
    # statement): the progress stream has stalled, which an operator watching
    # for lost telemetry needs at every events level.
    "progress-flush-tick-timeout",
    # The standalone runs router's unauthenticated mount, authorization
    # timeouts/failures, a configured auth dependency that returned no
    # usable principal on a fork mutation, PostgreSQL outage, and
    # unexpected request failure.
    "runs-router-no-auth",
    "runs-authorization-timeout",
    "runs-authorization-failed",
    "runs-fork-principal-missing",
    "runs-postgres-unavailable",
    "runs-request-failed",
    "migration-concurrent-index-failed",
    "migrate-status-invalid-index-check-failed",
    "timescale-ddl-deadlock-retry",
    "isolate-pool-unavailable-release",
    "isolate-pool-unavailable-release-failed",
    "isolate-pool-unavailable-release-noop",
    "isolate-pool-unavailable-released",
    "isolate-pool-saturated-release",
    "isolate-pool-saturated-release-failed",
    "isolate-pool-saturated-release-noop",
    "isolate-pool-saturated-released",
    "isolate-slot-killed",
    "isolated-pool-close-failed",
    "dispatch-flow-shutdown-release-deadline-exceeded",
)
_DEBUG_ONLY_REPRESENTATIVES = ("loop-lag", "poll-cadence")

_QUEUE_PARTITION_ANOMALY_EVENTS = (
    "sweep-evict-idle-partition-reservations-failed",
    "registry-partition-reservation-limit-exceeded",
    "queue-fairness-key-ignored-on-strict-fifo",
    "queue-round-robin-unkeyed-claims",
    "queue-partition-denied",
    "queue-partition-budget-changed",
    "queue-partition-budget-retired",
    "queue-partitions-sampling-failed",
    "queue-partitions-sampler-disabled",
)


@pytest.fixture
def events_level() -> object:
    """Snapshot/restore the module-global events level around a test."""
    saved = obs_mod.get_events_level()
    yield obs_structlog
    obs_mod.set_events_level(saved)


def _capture_with_filter(
    level: str,
    events: tuple[str, ...],
    *,
    logger_name: str = "taskq.test",
) -> list[dict[str, object]]:
    """Emit each event name through the filter at ``level`` on a stdlib logger."""
    obs_mod.set_events_level(level)
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    entries: list[dict[str, object]] = []
    # One capture per event: DropEvent inside a shared capture is fine, but
    # separate captures keep an accidental chain exception attributable.
    for name in events:
        with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
            log = obs_mod.get_logger(logger_name)
            log.info(name, kind="x", job_id="j")
            log.warning(name)  # the same name at warning method
            log.error(name)
        if cap:
            entries.append({"event": name, "methods": [e.get("log_level") for e in cap]})
    return entries


def _captured_names(entries: list[dict[str, object]]) -> set[str]:
    return {str(e["event"]) for e in entries}


# ── The setting ──────────────────────────────────────────────────────


def test_setting_exists_and_defaults_to_info() -> None:
    """log_events_level exists and defaults to 'info' (byte-identical)."""
    s = WorkerSettings.load_from_dict({"TASKQ_PG_DSN": _DSN})
    assert s.log_events_level == "info"


@pytest.mark.parametrize(
    ("raw", "normalized"),
    [
        ("warning", "warning"),
        ("OFF", "off"),
        ("Debug", "debug"),
        ("INFO", "info"),
    ],
)
def test_setting_case_insensitive(raw: str, normalized: str) -> None:
    """The level loads case-insensitively, normalized lowercase."""
    s = WorkerSettings.load_from_dict({"TASKQ_PG_DSN": _DSN, "TASKQ_LOG_EVENTS_LEVEL": raw})
    assert s.log_events_level == normalized


def test_setting_invalid_rejected() -> None:
    """An unknown level raises ConstraintViolationError at load."""
    with pytest.raises(Exception, match=r"log_events_level must be one of"):
        WorkerSettings.load_from_dict({"TASKQ_PG_DSN": _DSN, "TASKQ_LOG_EVENTS_LEVEL": "loud"})


# ── info: the byte-identical default ─────────────────────────────────


def test_filter_at_info_is_a_full_passthrough(events_level: object) -> None:
    """At info, every classified event passes - nothing is dropped."""
    captured = _capture_with_filter("info", _HAPPY_REPRESENTATIVES + _ANOMALY_REPRESENTATIVES)
    assert _captured_names(captured) == set(_HAPPY_REPRESENTATIVES) | set(_ANOMALY_REPRESENTATIVES)
    # The passthrough does not mutate the event dict beyond the chain's
    # own additions: the event name and bound fields survive.
    for entry in captured:
        assert entry["methods"] == ["info", "warning", "error"]


def test_filter_at_info_drops_only_debug_internals(events_level: object) -> None:
    """At info the debug-only internals are dropped (they are new call
    sites: dropping them is what keeps the default stream byte-identical
    to the pre-knob worker, which never emitted them)."""
    captured = _capture_with_filter("info", _DEBUG_ONLY_REPRESENTATIVES)
    assert _captured_names(captured) == set()


def test_default_rendered_stream_is_byte_identical(events_level: object) -> None:
    """A state-change line rendered through the configured chain at the
    default level is byte-identical to the same line rendered by the
    chain without the events filter."""
    rendered_with = _render_state_change(include_filter=True)
    rendered_without = _render_state_change(include_filter=False)
    # The TimeStamper runs per render; every other byte must match.
    strip_ts = lambda line: line.replace(  # noqa: E731  # Why: a one-field strip for the comparison; a def would bury the assertion.
        json.loads(line)["timestamp"], "<ts>"
    )
    assert strip_ts(rendered_with) == strip_ts(rendered_without)
    # And the line is the documented state-change shape (the
    # ProcessorFormatter names the level field "level", the logger field
    # "logger").
    parsed = json.loads(rendered_with)
    assert parsed["event"] == "state-change"
    assert parsed["kind"] == "state_change"
    assert parsed["from_state"] == "pending"
    assert parsed["to_state"] == "running"
    assert parsed["level"] == "info"
    assert parsed["logger"] == "taskq.render-under-test"
    assert "timestamp" in parsed


def _render_state_change(*, include_filter: bool) -> str:
    """Render one state-change through the shared chain into a string."""
    chain = [
        p
        for p in obs_structlog._shared_processors()
        if include_filter or p is not obs_mod.events_level_filter
    ]
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                structlog.processors.JSONRenderer(),
            ],
        )
    )
    root = logging.getLogger("taskq.render-under-test")
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    structlog.configure(
        processors=[*chain, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    log = obs_mod.get_logger("taskq.render-under-test")
    log.info(
        "state-change",
        kind="state_change",
        from_state="pending",
        to_state="running",
    )
    root.handlers = []
    return buf.getvalue()


# ── warning: the anomaly stream only ─────────────────────────────────


def test_filter_at_warning_drops_happy_path(events_level: object) -> None:
    """At warning, the happy-path lines are gone - the per-job duplicates
    and the lifecycle INFO lines."""
    captured = _capture_with_filter("warning", _HAPPY_REPRESENTATIVES)
    assert _captured_names(captured) == set()


def test_filter_at_warning_keeps_anomalies(events_level: object) -> None:
    """At warning, the anomaly stream survives - INCLUDING the anomaly
    events logged at INFO (isolate completions, reclaims): the
    classification is by event NAME, not stdlib level."""
    captured = _capture_with_filter("warning", _ANOMALY_REPRESENTATIVES)
    assert _captured_names(captured) == set(_ANOMALY_REPRESENTATIVES)


def test_session_verifier_error_is_classified_so_it_survives_warning_and_off(
    events_level: object,
) -> None:
    """A verifier crash on an SSE stream must stay visible at every level.

    The production call site emits it at ERROR, which survives ``off`` by
    level alone. The INFO arm is what proves the classification is doing the
    work: at ``off`` an INFO-method emission is dropped, so the event is not
    merely passing through the fail-open path.
    """
    name = "sse-session-verifier-error"
    assert name in obs_structlog._ANOMALY_EVENTS

    assert _capture_with_filter("warning", (name,)) == [
        {"event": name, "methods": ["info", "warning", "error"]}
    ]
    assert _capture_with_filter("off", (name,)) == [
        {"event": name, "methods": ["warning", "error"]}
    ]


def test_queue_partition_events_follow_the_events_level(events_level: object) -> None:
    """The partition lifecycle lines are happy-path (dropped at ``warning``):
    the sweep eviction and the per-bucket budget-applied trace. Its failure,
    the per-claim refusal, and the operator-actionable footgun and
    budget-moved lines are anomalies, so an operator reading at ``warning`` or
    ``off`` still sees a worker at its partition guardrail, a sender whose
    fairness keys are inert, or a stored budget moving underneath the fleet."""
    happy_path = (
        "sweep-evicted-idle-partition-reservations",
        "queue-partition-budget-applied",
    )
    for name in happy_path:
        assert name in obs_structlog._HAPPY_PATH_EVENTS
    for name in _QUEUE_PARTITION_ANOMALY_EVENTS:
        assert name in obs_structlog._ANOMALY_EVENTS

    assert _captured_names(_capture_with_filter("warning", happy_path)) == set(), (
        "partition bookkeeping is not an anomaly"
    )
    assert _captured_names(_capture_with_filter("warning", _QUEUE_PARTITION_ANOMALY_EVENTS)) == set(
        _QUEUE_PARTITION_ANOMALY_EVENTS
    )
    assert _captured_names(_capture_with_filter("off", _QUEUE_PARTITION_ANOMALY_EVENTS)) == set(
        _QUEUE_PARTITION_ANOMALY_EVENTS
    )


def test_filter_at_warning_suppresses_concurrent_index_happy_path_and_keeps_failure(
    events_level: object,
) -> None:
    """At ``TASKQ_LOG_EVENTS_LEVEL=warning``, ``migration-concurrent-index-completed``
    is suppressed while ``migration-concurrent-index-started`` (unclassified,
    fail-open) and ``migration-concurrent-index-failed`` (WARNING) survive."""
    obs_mod.set_events_level("warning")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log = obs_mod.get_logger("taskq.migrate")
        log.info("migration-concurrent-index-started", mode="concurrent")
        log.info("migration-concurrent-index-completed", outcome="ok")
        log.warning("migration-concurrent-index-failed", outcome="failed")
    assert [(e.get("event"), e.get("log_level")) for e in cap] == [
        ("migration-concurrent-index-started", "info"),
        ("migration-concurrent-index-failed", "warning"),
    ]


# ── off: warning-and-above only ──────────────────────────────────────


def test_filter_at_off_drops_the_event_stream(events_level: object) -> None:
    """At off, the happy path is gone entirely, and an INFO-level anomaly
    line goes too - while the same anomaly emitted at WARNING survives
    (off never blinds the operator to failures)."""
    captured = _capture_with_filter("off", _HAPPY_REPRESENTATIVES)
    assert _captured_names(captured) == set()
    # isolate-self-complete is a classified anomaly: the info-method
    # line dies at off...
    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log = obs_mod.get_logger("taskq.test")
        log.info("isolate-self-complete")
    assert cap == []
    # ...but its warning-method emission (the production shape - the
    # heartbeat's shutdown path emits it at .warning) survives.
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log = obs_mod.get_logger("taskq.test")
        log.warning("isolate-self-complete")
    assert len(cap) == 1
    # Concurrent-index and per-migration lifecycle events: completed drops at
    # off, while started (unclassified fail-open), the per-migration
    # migration-starting line, and WARNING failure survive so long builds,
    # crash attribution, and failures stay visible.
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log = obs_mod.get_logger("taskq.migrate")
        log.info("migration-starting", key="01.00.00_01:pre")
        log.info("migration-concurrent-index-started", mode="concurrent")
        log.info("migration-concurrent-index-completed", outcome="ok")
        log.warning("migration-concurrent-index-failed", outcome="failed")
    assert [(e.get("event"), e.get("log_level")) for e in cap] == [
        ("migration-starting", "info"),
        ("migration-concurrent-index-started", "info"),
        ("migration-concurrent-index-failed", "warning"),
    ]
    # Real unclassified info events in the codebase today fail open at
    # off (they pass): the contract is per-event-name, not just per the
    # test's synthetic name.
    for real_name in ("singleton-collision", "batch-aborted", "enqueue_deduplicated"):
        with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
            log = obs_mod.get_logger("taskq.test")
            log.info(real_name)
        assert len(cap) == 1, f"{real_name} was suppressed at off"


def test_filter_at_off_keeps_warning_and_above(events_level: object) -> None:
    """At off, the WARNING-and-above anomalies still emit: off never
    blinds the operator to failures."""
    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    survivors: set[str] = set()
    for name in _ANOMALY_REPRESENTATIVES:
        with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
            log = obs_mod.get_logger("taskq.test")
            log.warning(name)
            log.error(name)
        if cap:
            survivors.add(name)
    # job-failed, heartbeat-tick-failure, watchdog trip: the failure
    # stream - every one of these is warning+ in production.
    assert {
        "job-failed",
        "heartbeat-tick-failure",
        "heartbeat-tick-unexpected-error",
        "terminal-write-failed",
        "rate-limit-dependency-failure",
        "worker-watchdog-trip",
        "cron-tick-failed",
        "sweep-expired-locks-failed",
        "provider-teardown-close-error",
        "provider-teardown-close-timeout",
    } <= survivors


@pytest.mark.parametrize("event_name", _PG_WRITE_FAILURE_EVENTS)
def test_pg_write_failures_drop_relevelled_info_lines_but_keep_warnings_at_off(
    events_level: object, event_name: str
) -> None:
    """Classification still governs a durability failure re-levelled to INFO.

    The production call sites emit WARNING, which survives ``off`` by level
    alone. The INFO arm proves their names remain classified anomalies rather
    than passing vacuously through the fail-open path.
    """
    assert _capture_with_filter("info", (event_name,)) == [
        {"event": event_name, "methods": ["info", "warning", "error"]}
    ], "the INFO precondition must reach the stream before the off assertion can prove suppression"

    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    log = obs_mod.get_logger("taskq.worker.shutdown")

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.info(event_name)
    assert cap == []

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.warning(event_name)
    assert [entry["event"] for entry in cap] == [event_name]


def test_cron_conn_family_follows_events_level_at_off(events_level: object) -> None:
    """At ``off`` the cron connection-repair family's INFO-method member is
    dropped like every classified anomaly, while its WARNING-method members
    still reach the operator.

    The family is the leader's dedicated cron connection (``worker/leader.py``):
    ``cron-conn-repaired`` reports at INFO that a tick failed and the
    connection's transaction state had to be rolled back, so an unclassified
    member would fail OPEN and survive ``off`` beside siblings that do not.
    """
    repaired = ("cron-conn-repaired",)
    assert _capture_with_filter("info", repaired) == [
        {"event": "cron-conn-repaired", "methods": ["info", "warning", "error"]}
    ], "cron-conn-repaired no longer reaches the info-level stream at INFO"

    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    log = obs_mod.get_logger("taskq.worker.leader")
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.info("cron-conn-repaired")
    assert cap == [], (
        "cron-conn-repaired is the family's INFO-method member: at off it must be "
        "dropped with every other classified INFO-method anomaly"
    )
    for name in (
        "cron-conn-lost",
        "cron-conn-repair-failed",
        "cron-conn-repair-cut",
        "cron-conn-repair-escalated",
    ):
        with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
            log.warning(name)
        assert [e["event"] for e in cap] == [name], (
            f"{name} must survive events_level=off at WARNING: off never blinds "
            "the operator to a cron connection loss, cut, failure or escalation"
        )


# ── debug: adds the internals ────────────────────────────────────────


@pytest.mark.parametrize(
    "event_name",
    (
        "sse-redis-unavailable",
        "sse-redis-resubscribe-failed",
        "progress-stream-resolver-not-reinvocable",
        "sse-progress-reconcile-unavailable",
        "sse-progress-reconcile-missing",
    ),
)
def test_progress_stream_anomalies_are_classified_not_merely_passing(
    events_level: object, event_name: str
) -> None:
    """The progress stream's rotation, resolver, and reconciliation lines are classified anomalies.

    Production emits all of them at WARNING, which survives ``off`` by level
    alone. The INFO arm proves the NAME is classified rather than passing
    vacuously through the fail-open path, so a re-levelled call site stays a
    deliberate choice instead of a silently suppressed one.
    """
    assert _capture_with_filter("info", (event_name,)) == [
        {"event": event_name, "methods": ["info", "warning", "error"]}
    ], "the INFO precondition must reach the stream before the off assertion can prove suppression"

    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    log = obs_mod.get_logger("taskq.web.progress")

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.info(event_name)
    assert cap == []

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.warning(event_name)
    assert [entry["event"] for entry in cap] == [event_name]


def test_progress_flush_tick_timeout_is_classified_not_merely_passing(
    events_level: object,
) -> None:
    """The flush tick's deadline line is a classified anomaly by NAME.

    Production emits it at ERROR, which survives every level by the stdlib
    rule alone. The INFO arm proves the name is classified rather than passing
    vacuously through the fail-open path, so a re-levelled call site stays a
    deliberate choice instead of a silently suppressed one.
    """
    assert _capture_with_filter("info", ("progress-flush-tick-timeout",)) == [
        {"event": "progress-flush-tick-timeout", "methods": ["info", "warning", "error"]}
    ], "the INFO precondition must reach the stream before the off assertion can prove suppression"

    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    log = obs_mod.get_logger("taskq.progress._flush")

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.info("progress-flush-tick-timeout")
    assert cap == []

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.error("progress-flush-tick-timeout")
    assert [entry["event"] for entry in cap] == ["progress-flush-tick-timeout"]


def test_filter_at_debug_adds_internals(events_level: object) -> None:
    """At debug, the per-tick internals (loop-lag, poll-cadence) pass."""
    captured = _capture_with_filter("debug", _DEBUG_ONLY_REPRESENTATIVES)
    assert _captured_names(captured) == set(_DEBUG_ONLY_REPRESENTATIVES)


@pytest.mark.parametrize("level", ["info", "warning", "off"])
def test_internals_suppressed_at_non_debug_levels(level: str) -> None:
    """The internals are the debug level's exclusive addition."""
    captured = _capture_with_filter(level, _DEBUG_ONLY_REPRESENTATIVES)
    assert _captured_names(captured) == set()


# ── fail-open default ────────────────────────────────────────────────


@pytest.mark.parametrize("level", ["info", "warning", "off", "debug"])
def test_unclassified_boot_mode_info_event_passes_at_every_level(
    level: str, events_level: object
) -> None:
    """The opt-in boot-mode confirmation is unclassified like its sibling
    worker boot INFO events, so it survives at every verbosity level."""
    obs_mod.set_events_level(level)
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log = obs_mod.get_logger("taskq.worker._bootstrap.startup")
        log.info("sub_enqueue_autonomous_enabled", setting="TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES")
    assert [entry.get("log_level") for entry in cap] == ["info"]


@pytest.mark.parametrize("level", ["info", "warning", "off", "debug"])
def test_unclassified_event_fails_open(level: str) -> None:
    """A future event not in the classification table passes at every
    method and at every level - a new event can never be silently
    suppressed by a stale table. (The method-level assertion is the
    load-bearing one: the filter's first cut dropped every INFO-method
    event at ``off``, classified or not, silently failing CLOSED on
    unclassified INFO events while this test still passed on name
    membership alone. Found by adversarial review.)"""
    obs_mod.set_events_level(level)
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log = obs_mod.get_logger("taskq.test")
        log.info("some-future-event", kind="x", job_id="j")
        log.warning("some-future-event")
        log.error("some-future-event")
    assert [e.get("log_level") for e in cap] == ["info", "warning", "error"]


# ── the classification table itself ──────────────────────────────────


@pytest.mark.parametrize(
    ("catchup_event", "cut_event"),
    [
        pytest.param("prune-fire-catchup", "prune-drain-cut-demotion", id="prune"),
        pytest.param(
            "archive-expiry-fire-catchup",
            "archive-expiry-drain-cut-demotion",
            id="archive-expiry",
        ),
    ],
)
def test_retention_catchup_is_happy_path_while_drain_cut_survives(
    events_level: object, catchup_event: str, cut_event: str
) -> None:
    """Retention failover catch-up lines follow the happy-path knob while
    demotion cuts stay in the anomaly stream at warning and off."""
    expected = [{"event": catchup_event, "methods": ["info", "warning", "error"]}]
    for level in ("info", "debug"):
        assert _capture_with_filter(level, (catchup_event,)) == expected
    for level in ("warning", "off"):
        assert _capture_with_filter(level, (catchup_event,)) == []
        assert cut_event in _captured_names(_capture_with_filter(level, (cut_event,)))


@pytest.mark.parametrize(
    "shutdown_event",
    [
        pytest.param("prune-drain-cut-shutdown", id="prune"),
        pytest.param("archive-expiry-drain-cut-shutdown", id="archive-expiry"),
    ],
)
def test_retention_drain_cut_shutdown_is_happy_path(
    events_level: object, shutdown_event: str
) -> None:
    """Retention shutdown cuts follow the happy-path knob like the completion
    and catch-up lines, while demotion cuts remain in the anomaly stream."""
    expected = [{"event": shutdown_event, "methods": ["info", "warning", "error"]}]
    for level in ("info", "debug"):
        assert _capture_with_filter(level, (shutdown_event,)) == expected
    for level in ("warning", "off"):
        assert _capture_with_filter(level, (shutdown_event,)) == []


def test_classification_table_pins() -> None:
    """The module's classification sets contain the load-bearing members
    (the full table is the module docstring's content)."""
    for name in (
        "state-change",
        "cancel_phase_change",
        "dispatch",
        "cron-schedule-converged",
        "workgroup-health-http-server-started",
        "workgroup-health-ready-recovered",
        "workgroup-health-live-recovered",
        "migration-concurrent-index-completed",
        "pg-credential-dsn-username-preserved",
        "hypertable-disable-archive-census-started",
        "hypertable-archive-foreign-key-restored",
    ):
        assert name in obs_structlog._HAPPY_PATH_EVENTS
    assert "migration-concurrent-index-started" not in obs_structlog._HAPPY_PATH_EVENTS
    assert "migration-concurrent-index-started" not in obs_structlog._ANOMALY_EVENTS
    assert "migration-concurrent-index-completed" not in obs_structlog._ANOMALY_EVENTS
    # migration-starting is deliberately unclassified so crash attribution
    # survives every events level, including off (see
    # test_filter_at_off_drops_the_event_stream).
    assert "migration-starting" not in obs_structlog._HAPPY_PATH_EVENTS
    assert "migration-starting" not in obs_structlog._ANOMALY_EVENTS
    assert "migration-starting" not in obs_structlog._DEBUG_ONLY_EVENTS
    for name in (
        "job-failed",
        "isolate-self-complete",
        "worker-watchdog-trip",
        "cron-schedule-disabled-unowned",
        "cron-schedule-converged-remains-enabled",
        "schedule-bulk-drain-aborted",
        "schedule-bulk-drain-deadlock-retry",
        "health-request-error",
        "health-request-rejected",
        "workgroup-health-http-bind-failed",
        "workgroup-health-http-disabled-with-port",
        "workgroup-health-no-token",
        "workgroup-health-auth-failed",
        "workgroup-health-ready-unhealthy",
        "workgroup-health-live-unhealthy",
        "workgroup-health-ready-probe-failed",
        "workgroup-health-child-probe-error",
        "workgroup-health-request-error",
        "workgroup-health-request-rejected",
        "workgroup-metrics-port-ignored",
        "workgroup-otel-prometheus-pull-ignored",
        "migration-advisory-unlock-failed",
        "migration-advisory-lock-waiting",
        "migration-lock-timeout-reset-failed",
        "migration-statement-timeout-widen-failed",
        "migration-transaction-timeout-widen-failed",
        "migration-dropping-invalid-index",
        "migration-concurrently-downgraded",
        "migration-concurrent-index-failed",
        "migrate-status-invalid-index-check-failed",
        "provider-teardown-close-error",
        "provider-teardown-close-timeout",
        # A workflow author's redact hook raised while a failure was persisted;
        # the failure-persistence write settles to a placeholder instead.
        "workflow-redact-hook-failed",
        "terminal-write-ack-lost-recovered",
        "terminal-write-ack-check-failed",
    ):
        assert name in obs_structlog._ANOMALY_EVENTS
    assert "timescale-ddl-deadlock-retry" in obs_structlog._ANOMALY_EVENTS
    assert set(_DEBUG_ONLY_REPRESENTATIVES) <= obs_structlog._DEBUG_ONLY_EVENTS


def test_timescale_ddl_deadlock_retry_survives_every_events_level(
    events_level: object,
) -> None:
    """The DDL retry warning is an anomaly that survives info, warning, off,
    and debug, and remains classified rather than passing through fail-open."""
    name = "timescale-ddl-deadlock-retry"
    assert name in obs_structlog._ANOMALY_EVENTS
    assert name not in obs_structlog._HAPPY_PATH_EVENTS

    obs_mod.set_events_level("off")
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    log = obs_mod.get_logger("taskq.timescale")

    with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
        log.info(name)
    assert cap == [], "classification must not rely on the fail-open path at off"

    for level in ("info", "warning", "off", "debug"):
        obs_mod.set_events_level(level)
        with structlog.testing.capture_logs(processors=[obs_mod.events_level_filter]) as cap:
            log.warning(name, operation="swap_table_metadata", schema="taskq", table="job_events")
        assert [entry["event"] for entry in cap] == [name], (
            f"the production WARNING emission must survive events_level={level}"
        )


def test_workgroup_health_lifecycle_info_events_follow_events_level(
    events_level: object,
) -> None:
    """Workgroup health startup/recovery INFO events emit at info and drop at warning and off."""
    lifecycle_events = (
        "workgroup-health-http-server-started",
        "workgroup-health-ready-recovered",
        "workgroup-health-live-recovered",
    )
    info_captured = _capture_with_filter("info", lifecycle_events)
    assert _captured_names(info_captured) == set(lifecycle_events)

    warning_captured = _capture_with_filter("warning", lifecycle_events)
    assert _captured_names(warning_captured) == set()

    off_captured = _capture_with_filter("off", lifecycle_events)
    assert _captured_names(off_captured) == set()


def test_cron_schedule_converged_respects_events_level(events_level: object) -> None:
    """``cron-schedule-converged`` is emitted at ``info`` and suppressed at
    ``warning`` and ``off``, matching ``cron-schedule-registered``."""
    info_captured = _capture_with_filter("info", ("cron-schedule-converged",))
    assert _captured_names(info_captured) == {"cron-schedule-converged"}
    assert _capture_with_filter("warning", ("cron-schedule-converged",)) == []
    assert _capture_with_filter("off", ("cron-schedule-converged",)) == []


def test_valid_levels_match_the_settings_validator() -> None:
    """The filter's level set and the settings validator's set are the
    same (they live at different layers; this pin is the drift guard)."""
    from taskq import settings as settings_mod

    assert settings_mod._VALID_LOG_EVENTS_LEVELS == obs_structlog._VALID_LOG_EVENTS_LEVELS


# ── wiring ───────────────────────────────────────────────────────────


def test_setup_logging_wires_events_level(events_level: object) -> None:
    """setup_logging(events_level=...) sets the filter's level; the
    default call resets it to info."""
    obs_structlog._logging_configured = False
    try:
        obs_structlog.setup_logging(events_level="warning")
        assert obs_structlog._events_level == "warning"
        obs_structlog._logging_configured = False
        obs_structlog.setup_logging()
        assert obs_structlog._events_level == "info"
    finally:
        obs_structlog._logging_configured = False


def test_setup_logging_rejects_unknown_level(events_level: object) -> None:
    """setup_logging validates the level (a typo cannot silently disable
    the filter's semantics)."""
    obs_structlog._logging_configured = False
    try:
        with pytest.raises(ValueError, match="log_events_level"):
            obs_structlog.setup_logging(events_level="loud")
    finally:
        obs_structlog._logging_configured = False


def test_shared_chain_includes_the_filter() -> None:
    """The filter sits in the shared chain immediately after the level
    gate - the cheapest point before the serialization cost."""
    chain = obs_structlog._shared_processors()
    filter_positions = [i for i, p in enumerate(chain) if p is obs_structlog.events_level_filter]
    assert len(filter_positions) == 1
    filter_pos = filter_positions[0]
    # Everything before it is only the level gate and the safe-wrapper
    # machinery, none of the expensive processors (renderers, scrubbers).
    for p in chain[:filter_pos]:
        assert p is not obs_structlog._scrub_exception_fields
        assert p is not obs_structlog._render_exc_info_safe


# ── Namespace scoping (host event-name collision safety) ─────────────


@pytest.mark.parametrize("level", ["info", "warning", "off", "debug"])
@pytest.mark.parametrize("logger_name", ["host.app", "taskq_other", "myapp.dispatch"])
def test_host_loggers_never_suppressed_on_event_name_collision(
    events_level: object,
    level: str,
    logger_name: str,
) -> None:
    """Host loggers emitting events that share TaskQ classified names pass
    untouched at every events level and every method."""
    colliding_events = (
        "dispatch",
        "state-change",
        "isolate-self-complete",
        "job-failed",
        "loop-lag",
        "poll-cadence",
    )
    captured = _capture_with_filter(level, colliding_events, logger_name=logger_name)
    assert _captured_names(captured) == set(colliding_events)
    for entry in captured:
        assert entry["methods"] == ["info", "warning", "error"]


def test_exact_taskq_root_logger_name_is_filtered(events_level: object) -> None:
    """The exact ``"taskq"`` namespace (not only ``"taskq.*"``) is classified."""
    captured = _capture_with_filter("warning", ("state-change", "dispatch"), logger_name="taskq")
    assert _captured_names(captured) == set()


@pytest.mark.parametrize("level", ["info", "warning", "off", "debug"])
def test_unnamed_logger_fails_open_at_every_level(events_level: object, level: str) -> None:
    """When neither ``logger.name`` nor event_dict carries a string logger name,
    the filter fails open and passes the event through."""
    obs_mod.set_events_level(level)
    for event_name in ("state-change", "dispatch", "isolate-self-complete", "loop-lag"):
        payload: structlog.types.EventDict = {"event": event_name}
        assert obs_mod.events_level_filter(None, "info", payload) is payload


@pytest.mark.parametrize("key", ["logger", "logger_name"])
def test_event_dict_logger_name_fallback_scopes_taskq_vs_host(
    events_level: object,
    key: str,
) -> None:
    """When ``logger`` has no string ``name`` attribute, ``event_dict['logger']``
    and ``event_dict['logger_name']`` scope classification to ``taskq``/``taskq.*``."""
    obs_mod.set_events_level("warning")

    class _NonStrNameLogger:
        name = 42

    for non_stdlib_logger in (None, _NonStrNameLogger()):
        with pytest.raises(structlog.DropEvent):
            obs_mod.events_level_filter(
                non_stdlib_logger,
                "info",
                {"event": "state-change", key: "taskq.worker.consumer"},
            )
        host_event: structlog.types.EventDict = {"event": "state-change", key: "host.worker"}
        assert obs_mod.events_level_filter(non_stdlib_logger, "info", host_event) is host_event

    # Non-string values in event_dict also fail open cleanly.
    non_str_event: structlog.types.EventDict = {"event": "state-change", key: 123}
    assert obs_mod.events_level_filter(None, "info", non_str_event) is non_str_event


@pytest.mark.parametrize("factory_kind", ["print", "write"])
def test_unnamed_logger_factories_fail_open_with_filter_installed(
    events_level: object,
    factory_kind: str,
) -> None:
    """``PrintLoggerFactory`` / ``WriteLoggerFactory`` loggers carry no ``.name``
    attribute, so an installed ``events_level_filter`` cannot resolve the TaskQ
    namespace and passes classified events at every level. An earlier host
    processor that populates ``event_dict['logger']`` restores the scoping."""
    import io

    sink = io.StringIO()
    factory: structlog.PrintLoggerFactory | structlog.WriteLoggerFactory = (
        structlog.PrintLoggerFactory(file=sink)
        if factory_kind == "print"
        else structlog.WriteLoggerFactory(file=sink)
    )
    survived: list[str] = []

    def record_survivors(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        survived.append(str(event_dict["event"]))
        raise structlog.DropEvent

    def supply_logger_name(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        event_dict["logger"] = "taskq.worker.consumer"
        return event_dict

    processors: list[structlog.types.Processor] = [
        obs_mod.events_level_filter,
        record_survivors,
    ]
    structlog.configure(
        processors=processors,
        logger_factory=factory,
        cache_logger_on_first_use=False,
    )
    taskq_log = structlog.get_logger("taskq.worker.consumer")

    obs_mod.set_events_level("warning")
    taskq_log.info("state-change")
    assert survived == ["state-change"], (
        "an unnamed-factory logger must fail open: the installed filter cannot "
        "resolve its namespace and passes the classified event"
    )

    # An earlier host processor that names the logger restores the scoping.
    processors.insert(0, supply_logger_name)
    survived.clear()
    taskq_log.info("state-change")
    assert survived == []
    assert sink.getvalue() == ""


# ── Public state accessors ───────────────────────────────────────────


def test_get_events_level_and_set_events_level_round_trip(events_level: object) -> None:
    """``get_events_level()`` reflects the normalized level set by ``set_events_level()``."""
    assert obs_mod.get_events_level() == "info"
    obs_mod.set_events_level("WARNING")
    assert obs_mod.get_events_level() == "warning"
    obs_mod.set_events_level("Off")
    assert obs_mod.get_events_level() == "off"
    obs_mod.set_events_level("DEBUG")
    assert obs_mod.get_events_level() == "debug"


def test_is_logging_configured_reflects_setup_logging() -> None:
    """``is_logging_configured()`` flips from False to True on ``setup_logging()``."""
    assert obs_mod.is_logging_configured() is False
    obs_mod.setup_logging()
    assert obs_mod.is_logging_configured() is True


# ── install_events_level_filter ──────────────────────────────────────


def test_install_events_level_filter_inserts_after_filter_by_level_and_is_idempotent() -> None:
    """Inserts immediately after ``filter_by_level``, returns True then False."""
    seen_redacted: list[dict[str, object]] = []
    seen_otel: list[dict[str, object]] = []

    def host_redaction(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        event_dict["redacted"] = True
        seen_redacted.append(dict(event_dict))
        return event_dict

    def host_otel_bridge(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        event_dict["otel_bridged"] = True
        seen_otel.append(dict(event_dict))
        return event_dict

    class _HostBoundLogger(structlog.stdlib.BoundLogger):
        pass

    host_handler = logging.StreamHandler(io.StringIO())
    saved_root_handlers = list(logging.root.handlers)
    saved_taskq_level = logging.getLogger("taskq").level
    saved_host_level = logging.getLogger("host").level
    logging.root.handlers = [host_handler]
    logging.root.setLevel(logging.WARNING)

    try:
        renderer = structlog.processors.JSONRenderer()
        processors: list[structlog.types.Processor] = [
            structlog.stdlib.filter_by_level,
            host_redaction,
            host_otel_bridge,
            renderer,
        ]
        factory = structlog.stdlib.LoggerFactory()
        structlog.configure(
            processors=processors,
            wrapper_class=_HostBoundLogger,
            logger_factory=factory,
            cache_logger_on_first_use=True,
        )

        assert obs_mod.install_events_level_filter() is True
        assert obs_mod.install_events_level_filter() is False

        cfg = structlog.get_config()
        assert cfg["processors"] is processors
        assert processors == [
            structlog.stdlib.filter_by_level,
            obs_mod.events_level_filter,
            host_redaction,
            host_otel_bridge,
            renderer,
        ]
        assert cfg["wrapper_class"] is _HostBoundLogger
        assert cfg["logger_factory"] is factory
        assert cfg["cache_logger_on_first_use"] is True
        assert logging.root.handlers == [host_handler]
        assert logging.root.level == logging.WARNING
        assert obs_mod.is_logging_configured() is False

        # Verify host redaction + OTel bridge still execute for surviving events
        # and TaskQ happy-path events are dropped at warning while host events pass.
        obs_mod.set_events_level("warning")
        logging.getLogger("taskq").setLevel(logging.INFO)
        logging.getLogger("host").setLevel(logging.INFO)
        obs_mod.get_logger("taskq.worker.consumer").info("state-change")
        obs_mod.get_logger("taskq.worker.consumer").warning("job-failed")
        obs_mod.get_logger("host.app").info("state-change")

        assert [e["event"] for e in seen_redacted] == ["job-failed", "state-change"]
        assert [e["event"] for e in seen_otel] == ["job-failed", "state-change"]
        assert all(e["redacted"] is True for e in seen_otel)
    finally:
        logging.root.handlers = saved_root_handlers
        logging.getLogger("taskq").setLevel(saved_taskq_level)
        logging.getLogger("host").setLevel(saved_host_level)


def test_install_events_level_filter_inserts_at_zero_without_filter_by_level() -> None:
    """Without ``filter_by_level``, installs at index 0 in-place."""
    processors: list[structlog.types.Processor] = [
        structlog.stdlib.add_logger_name,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )

    assert obs_mod.install_events_level_filter() is True
    assert processors[0] is obs_mod.events_level_filter
    assert processors[1] is structlog.stdlib.add_logger_name


def test_install_events_level_filter_reaches_already_cached_stdlib_and_filtering_loggers(
    events_level: object,
) -> None:
    """In-place list mutation reaches loggers already cached before installation,
    including ``structlog.make_filtering_bound_logger`` wrappers."""
    captured_stdlib: list[str] = []

    def record_stdlib(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        captured_stdlib.append(str(event_dict["event"]))
        raise structlog.DropEvent

    stdlib_processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        record_stdlib,
    ]
    structlog.configure(
        processors=stdlib_processors,
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    saved_taskq_level = logging.getLogger("taskq").level
    logging.getLogger("taskq").setLevel(logging.INFO)
    try:
        cached_stdlib = obs_mod.get_logger("taskq.cached.stdlib")
        # Materialize and cache before installing the filter.
        cached_stdlib.info("state-change")
        assert captured_stdlib == ["state-change"]

        obs_mod.set_events_level("warning")
        assert obs_mod.install_events_level_filter() is True
        cached_stdlib.info("state-change")
        cached_stdlib.warning("job-failed")
        assert captured_stdlib == ["state-change", "job-failed"]

        # Now verify with make_filtering_bound_logger + cache_logger_on_first_use=True
        # (host shape such as an app binding its own filtering wrapper).
        captured_filtering: list[str] = []

        def record_filtering(
            logger: object, method: str, event_dict: structlog.types.EventDict
        ) -> structlog.types.EventDict:
            captured_filtering.append(str(event_dict["event"]))
            raise structlog.DropEvent

        filtering_processors: list[structlog.types.Processor] = [record_filtering]
        structlog.configure(
            processors=filtering_processors,
            wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
            logger_factory=structlog.stdlib.LoggerFactory(),
            cache_logger_on_first_use=True,
        )
        cached_filtering = structlog.get_logger("taskq.cached.filtering")
        cached_filtering.info("dispatch")
        assert captured_filtering == ["dispatch"]

        assert obs_mod.install_events_level_filter() is True
        cached_filtering.info("dispatch")
        cached_filtering.warning("job-failed")
        assert captured_filtering == ["dispatch", "job-failed"]
    finally:
        logging.getLogger("taskq").setLevel(saved_taskq_level)


def test_install_events_level_filter_rejects_non_list_processors_without_mutating_config() -> None:
    """Non-list processor iterables (e.g. tuple) fail loudly with TypeError
    instead of replacing the list behind cached loggers' backs."""
    original_processors = (
        structlog.stdlib.filter_by_level,
        structlog.processors.JSONRenderer(),
    )
    structlog.configure(
        processors=original_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    with pytest.raises(TypeError, match=r"mutable list, got tuple"):
        obs_mod.install_events_level_filter()

    assert structlog.get_config()["processors"] is original_processors


def test_install_events_level_filter_concurrent_calls_insert_once() -> None:
    """Concurrent bootstrap calls serialize on the logging lock and insert once."""
    processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )

    worker_count = 8
    barrier = threading.Barrier(worker_count)
    results: list[bool] = []
    results_lock = threading.Lock()

    def _install() -> None:
        barrier.wait(timeout=5.0)
        inserted = obs_mod.install_events_level_filter()
        with results_lock:
            results.append(inserted)

    threads = [threading.Thread(target=_install) for _ in range(worker_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
        assert not thread.is_alive()

    assert results.count(True) == 1
    assert results.count(False) == worker_count - 1
    assert processors.count(obs_mod.events_level_filter) == 1
