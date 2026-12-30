"""Structlog configuration and logger accessor.

Provides the canonical processor chain, OTel span context injection, and
the ``get_logger`` helper that returns a typed ``structlog.stdlib.BoundLogger``
instead of the ``Any`` that ``structlog.get_logger`` returns.

## The operational-event-stream verbosity knob (``TASKQ_LOG_EVENTS_LEVEL``)

Every state change a worker makes is durably recorded in the ``job_events``
ledger first (the terminal write and the heartbeat ledger writes commit the
event row in the same transaction as the state itself). The JSON log line is
a STREAMING DUPLICATE of that ledger row: it costs the full structlog chain
plus a stream write on the event loop, and the hot-path audit measured that
duplicated per-job logging at ~23% of the worker's on-CPU time (two
``state-change`` INFO lines per job through structlog -> stdlib -> JSON).
This module implements the knob that trades that duplicate stream away
without ever touching the durable ledger: ``job_events`` keeps every event
at every level, and the call sites stay unconditional — the filter below
decides, so a call site can never drift from the setting. (The two
DEBUG_ONLY per-tick sites are the exception: they ask
:func:`is_debug_events_enabled`, the filter's own DEBUG_ONLY arm, so even
the structlog entry is spared on the hot path.)

The setting is ``TASKQ_LOG_EVENTS_LEVEL`` (``WorkerSettings.log_events_level``,
wired through :func:`setup_logging`'s ``events_level`` parameter by the
worker bootstrap and the CLI). Four values, case-insensitive:

``info`` (the DEFAULT)
    Today's behavior, byte-identical: nothing is dropped except the
    DEBUG_ONLY internals (which do not exist in the pre-knob stream at
    all — they are new call sites that only ``debug`` reveals). A
    deployment that never sets the knob cannot observe any difference.

 ``warning``
    The failure/anomaly stream only: the failed ticks, the isolates, the
    watchdog trips, the backpressure refusals. The happy-path per-job
    lines (``state-change``, ``cancel_phase_change``) and the
    once-per-process lifecycle INFO lines are dropped. Anomaly events
    survive even WHEN logged at INFO (``cron-fire-budget-deferred``,
    ``cron-schedule-auto-disable-reverted`` — both emitted at INFO by
    the cron loop), because the classification is by event name, not by
    stdlib level — the operator who drops to ``warning`` asked the happy
    path to be quiet, not the anomalies. (The RECLAIMS are the one
    documented exception, argued below: a successful reclaim's
    completion line is emitted at stdlib DEBUG, so no level reveals it.)
    Unclassified events pass here too (fail open).

 ``off``
    For deployments consuming OTel spans or tailing ``job_events``
    directly: the state-change lines are gone entirely, and the
    INFO-method lines of CLASSIFIED anomalies go too. WARNING-and-above
    anomalies still emit (``job-failed``, ``heartbeat-tick-failure``,
    ``terminal-write-failed``, ``worker-watchdog-trip``): ``off`` turns
    off the event STREAM, never the operator's sight of failures.
    Unclassified events FAIL OPEN here as at every other level: they
    pass at every method.
``debug``
    Everything ``info`` emits PLUS the DEBUG_ONLY per-tick internals:
    the loop-lag traces and the poll-cadence details (see the
    classification table).

### The classification table

The filter classifies by exact event name (prefix-free: a future event
that is not classified FAILS OPEN — it passes at every level, so a newly
added event can never be silently suppressed by a stale table; the
failure-visibility bias is the contract).

=====================================  ==========  ===========================
Event (family)                         Class       Rationale / boundary case
=====================================  ==========  ===========================
``state-change``                       HAPPY       The per-job duplicate of
                                                   the ``job_events`` row the
                                                   same transaction just
                                                   committed; the ledger is
                                                   the audit trail, the log
                                                   line is the copy.
``cancel_phase_change``                HAPPY       Same ledger-duplicate
                                                   shape as ``state-change``
                                                   (cancel phases are
                                                   recorded on the job row /
                                                   events ledger).
``heartbeat-tick-success``             HAPPY       Per-tick duplicate;
                                                   already stdlib DEBUG, so
                                                   the default root level
                                                   drops it before this
                                                   filter runs.
``heartbeat-post-tx-deferred``         HAPPY       Per-tick internal
                                                   (stdlib DEBUG).
``dispatch``                           HAPPY       The per-batch claim
                                                   summary on the hot loop;
                                                   the claim's per-job
                                                   state-changes are already
                                                   ledgered.
``prune-completed``, ``batches         HAPPY       Daily maintenance
pruned``, ``archive-expiry-                         completions, failover
completed``, ``prune-fire-                          catch-up turns, and graceful
catchup``, ``archive-expiry-                        shutdown cuts (the happy
fire-catchup``, ``prune-drain-                      path; failures and
cut-shutdown``, ``archive-expiry-                   demotion cuts classify
drain-cut-shutdown``,                               ANOMALY).
``keepalive-applied``
lifecycle INFO lines                   HAPPY       Lifecycle/build-time, not per
(``health-server-*``,                              job, but they are the
``pool-draining``,                                 happy path; ``warning``
``pool-using-provided``,                           promises only the
``producer-*``,                                    anomaly stream.
``drain-monitor-exit``,
``workgroup-shutdown-*``,
``workgroup-reload-signal``,
``notify-listen-issued``,
``keepalive-skipped``,
``credential-reload-skipped``,
``pg-credential-dsn-username-
preserved``,
``di-worker-pool-refreshed``,
``otel-exporter-*`` INFO,
``stale-batches-completed``,
``sweep-evicted-*``,
``cron-schedule-registered``,
``cron-schedule-converged``,
``cron-schedule-already-registered``,
``cron-orphan-schedules-pruned``,
``cron-overlap-suppressed``,
``cron-dst-overlap-second-deferred``,
``health-http-server-started``,
``workgroup-health-http-server-started``,
``workgroup-health-ready-recovered``,
``workgroup-health-live-recovered``,
``migration-concurrent-index-completed``)
                                                   (``migration-starting`` and
                                                   ``migration-concurrent-index-started``
                                                   are deliberately left unclassified so
                                                   they fail open at every level: neither
                                                   OTel spans nor ``job_events`` record a
                                                   migration's start, and crash attribution
                                                   must survive ``warning`` and ``off``.)
``isolate-self-*``                     ANOMALY     A worker removed itself
                                                   from the fleet — an
                                                   operator event even at
                                                   INFO (``-complete``).
``sweep-drained-pending-               ANOMALY     The reclaims: rows came
``reservation-reclaims``                           back from a dead worker.
``job-failed``                         ANOMALY     stdlib ERROR; survives at
                                                   every level.
``heartbeat-tick-failure``             ANOMALY     The failed ticks.
``heartbeat-tick-unexpected-error``    ANOMALY     stdlib ERROR.
``heartbeat-post-tx-failure``          ANOMALY
``heartbeat-hook-failure``             ANOMALY
``terminal-write-retry``,              ANOMALY     Infra failures on the
``terminal-write-retry-                            terminal write path: the
``budget-exhausted``,                              retried attempt, the
``terminal-write-ack-lost-                         exhausted wall-time
``recovered``,                                     budget, a write whose
``terminal-write-ack-check-                        lost acknowledgement the
``failed``,                                        read-back recovered, a
``terminal-write-failed``,                         read-back that could not
``terminal-hook-row-reread-*``,                    run, and the write whose
``job_timeout``, ``job_exception``                  outcome is unconfirmed.
``rate-limit-dependency-failure``      ANOMALY     The backpressure
``consume-rate-limit-denied-noop``                 refusals (fail-closed
                                                   limiter outages; the
                                                   noop is stdlib DEBUG, the
                                                   root level gates it
                                                   before this filter).
``*-pg-write-failed``                  ANOMALY     The shutdown paths'
                                                   durability failures (the
                                                   cancel-request, the
                                                   force-cancel escalation,
                                                   the release write): left
                                                   to lease-expiry reclaim,
                                                   the operator's sight of
                                                   them must not depend on
                                                   the stdlib level staying
                                                   WARNING. Classified so the
                                                   table stays total over the
                                                   family (it was never
                                                   classified — no rename
                                                   dropped it, the gap is
                                                   just as old as the table;
                                                   pinned by tests/test_obs_log_events_level.py).
``pool-release-failed``,               ANOMALY     Pool/conn anomalies
``pool-conn-dead-on-acquire``,                     (WARNING/ERROR: survive
``slot-pool-acquire-failed``,                      everywhere by the stdlib
``slot-conn-terminated-``                          rule; classified so the
``transaction-in-flight``,                         table is total).
``slot-pool-release-skipped-*``,
``progress-flush-tick-timeout``
``worker-watchdog-trip``               ANOMALY     stdlib CRITICAL; survives
                                                   at every level.
``watchdog-lag-thread-exited``         ANOMALY
``cron-tick-*`` (failed/timeout/       ANOMALY     The cron loop's failures
``transient/lock-contended``),                     and conn losses.
``cron-conn-*`` (lost/repaired/
``repair-failed/-cut/-escalated``),
``cron-commit-gate-unavailable``,
``cron-fire-budget-deferred``,
``cron-schedule-drift``,
``cron-schedule-drift-check-failed``,
``cron-schedule-disabled-unowned``,
``cron-schedule-converged-remains-enabled``,
``cron-schedule-auto-disable-*``,
``cron-*-recovery-failed``,
``schedule-bulk-drain-aborted``,
``schedule-bulk-drain-deadlock-retry``,
``timescale-ddl-deadlock-retry``,      ANOMALY     A hypertable DDL
                                                   deadlock was absorbed
                                                   by a bounded retry.
``sweep-*-failed``,                    ANOMALY     Sweep/infra failures.
``cleanup-stale-workers-failed``,
``stale-batches-sweep-failed``,
``batch-prune-aborted``,
``batch-prune-failed``,
``batch-prune-unavailable``,
``prune-drain-cut-demotion``,
``archive-expiry-drain-cut-demotion``,
``*-drain-error``, ``*-drain-timeout``,
``pool-drain-error``, ``client-teardown-close-error``,
``provider-teardown-close-error``,
``provider-teardown-close-timeout``,
``sse-redis-unavailable``,             ANOMALY     A live HTTP progress
``sse-redis-resubscribe-failed``,                   stream could not follow
``progress-stream-resolver-``                       the Redis resource its
``not-reinvocable``                                 owner reports (or cannot
                                                   re-invoke the host's
                                                   resolver mid-stream).
``sse-session-verifier-error``                      A host session verifier
                                                   raised on an SSE stream's
                                                   re-check: the stream ends
                                                   fail-closed, and the
                                                   crash is reported as
                                                   itself, never as a
                                                   revoked session. One
                                                   event name across every
                                                   SSE surface.
``sse-progress-reconcile-``                        A single-job progress
``unavailable``,                                   stream's keepalive
``sse-progress-reconcile-``                        reconciliation: the
``missing``                                        durable row could not be
                                                   read, or is in neither
                                                   ``jobs`` nor
                                                   ``jobs_archive``. The
                                                   stream ends without
                                                   ``done`` rather than
                                                   serving keepalives
                                                   through an outage.
``runs-router-no-auth``,                           The standalone runs
``runs-authorization-``                            router's unauthenticated
``timeout`` / ``-failed``,                         mount, host authorization
``runs-fork-principal-``                           timeouts/failures, a
``missing``,                                       configured auth
``runs-postgres-``                                 dependency that returned
``unavailable``,                                   no usable principal on a
``runs-request-failed``                            fork mutation, PostgreSQL
                                                   outage, and unexpected
                                                   request failure.
``decision-persist-failed``,                       Best-effort decision
``decision-attempt-limit-``                        persistence failures,
``exceeded``,                                      per-attempt cap notices,
``decision-dropped-no-sink``                       and unwired-sink notices.
``dev-worker-exit``,
``dev-import-failed``,
``*-handler-unavailable``,
``drain-monitor-count-error``,
``health-readiness-check-error``,
``health-slot-pool-ping-unexpected``,
``health-request-error``,
``health-request-rejected``,
``workgroup-health-kill``,
``workgroup-health-http-bind-failed``,
``workgroup-health-http-disabled-with-port``,
``workgroup-health-no-token``,
``workgroup-health-auth-failed``,
``workgroup-health-ready-unhealthy``,
``workgroup-health-live-unhealthy``,
``workgroup-health-ready-probe-failed``,
``workgroup-health-child-probe-error``,
``workgroup-health-request-error``,
``workgroup-health-request-rejected``,
``workgroup-background-task-failed``,
``workgroup-metrics-port-ignored``,
``workgroup-otel-prometheus-pull-ignored``,
``register-worker-failed``,
``otel-exporter-unavailable``,
``otel-metric-record-failed``,
``otel-span-*-failed``,
``scoped-idempotency-migration-``
``pending-batch``,
``notify-payload-parse-failed``,
``migration-advisory-unlock-failed``,
``migration-advisory-lock-waiting``,
``migration-lock-timeout-reset-failed``,
``migration-statement-timeout-widen-failed``,
``migration-transaction-timeout-widen-failed``,
``migration-dropping-invalid-index``,
``migration-concurrently-downgraded``,
``migration-concurrent-index-failed``,
``migrate-status-invalid-index-check-failed``
``loop-lag``                           DEBUG_ONLY  The loop scheduler-lag
``poll-cadence``                                   trace and the producer's
                                                   poll-cadence detail: new
                                                   per-tick call sites that
                                                   exist only for ``debug``.
                                                   They emit at stdlib INFO
                                                   behind
                                                   ``is_debug_events_enabled``
                                                   so the default stream pays
                                                   no structlog entry at all;
                                                   the filter drops them too
                                                   (defence in depth) at
                                                   ``info``/``warning``/``off``.
=====================================  ==========  ===========================

Boundary cases, argued:

- *job_events vs the log line*: the ledger row is committed inside the
  state-change transaction; the INFO line re-reports it to a different
  medium. Suppressing the line at ``warning``/``off`` deletes no
  information the ledger does not already hold durably — that is why
  ``state-change`` is the first event classified HAPPY, and why the
  ledger is asserted untouched by the level tests
  (``tests/system_e2e/test_log_events_levels.py``).
- *isolate completions stay at ``warning``*: the mission for
  ``warning`` is "the failure/anomaly stream", and a worker isolating
  itself IS the anomaly, whatever stdlib level it happens to carry
  (``isolate-self-complete`` is emitted at WARNING by the heartbeat's
  shutdown path; ``isolate-self-failure`` too).
- *a successful reclaim has no log line at any level*:
  ``sweep-drained-pending-reservation-reclaims`` is emitted at stdlib
  DEBUG (worker/_leader_sweeps.py), so the root INFO level gates it
  before this filter ever sees it — at ``warning``, at ``off``, and
  even at ``debug`` (the knob never raises the root level). The
  surviving worker's stream shows nothing about the reclaim at any
  knob setting. The
  ``job_events`` ledger rows are the reclaim's audit trail; the
  failed-reclaim WARNING (``sweep-drain-pending-reservation-reclaims-
  failed``) is the log-visible half. Do not promote the DEBUG line to
  fix this casually — it is per-sweep noise on the leader loop.
- *the queue-partition family sits on both sides*: a per-claim
  ``queue-partition-denied`` refusal and the storage notices
  ``queue-partition-budget-changed`` / ``-retired`` (an operator's write,
  or a deleted queue row, met by a worker holding an older budget) are
  ANOMALY, so ``warning`` keeps them. The per-bucket
  ``queue-partition-budget-applied`` line is HAPPY and emits at stdlib
  DEBUG: one cap edit re-applies once per tracked tenant per worker, so
  the aggregate belongs to
  ``taskq.queue.partition_capacity_reconciliations`` and the per-bucket
  trace belongs to ``debug``.
- *``off`` still emits WARNING+*: an operator tailing ``job_events`` or
  OTel spans has the event data, but a failing tick with no log line at
  all would blind the incident responder reading stderr. ``off`` is
  short for "off for the event stream", never "off for failures".

### Where the knob applies

The filter is a structlog processor (:func:`events_level_filter`) installed
in :func:`_shared_processors` immediately after
:func:`structlog.stdlib.filter_by_level` and, like it, deliberately
UNWRAPPED by ``_safe_processor_wrapper``: ``DropEvent`` is a
``BaseException`` the wrapper would let through anyway, and the filter's
whole job is to be the cheapest point before the serialization cost
(before ``merge_contextvars``, the renderers, the scrubbers — the entire
per-line cost the audit measured). It is scoped strictly to TaskQ's logger
namespace (``"taskq"`` and ``"taskq.*"``) so embedding hosts can include it
in a shared ``structlog`` chain without risking suppression of host events
that share a name. It is a filter, not per-call-site branching: the call
sites stay unconditional, the classification table decides, and a call site
cannot drift from the setting.

The one exception is the two DEBUG_ONLY per-tick sites, which ask
:func:`is_debug_events_enabled` before emitting: at one line per landed
beat and per dispatch round, entering structlog only to raise
``DropEvent`` is the cost the knob exists to avoid. The helper is the
filter's DEBUG_ONLY arm by construction, so those two sites cannot drift
either (pinned by tests/test_obs_structlog.py).
"""

import hashlib
import logging
import sys
import threading
from dataclasses import dataclass
from typing import Any, TextIO, cast
from uuid import UUID

import structlog
from opentelemetry import trace

from taskq._json import dumps
from taskq.obs._redact_exc import (
    EXCEPTION_MESSAGE_FIELDS,
    EXCEPTION_TRACEBACK_FIELDS,
    safe_exception_parts,
    scrub_exception_field,
)

__all__ = [
    "ExcInfoSafeBoundLogger",
    "bind_job_context",
    "events_level_filter",
    "get_events_level",
    "get_logger",
    "install_events_level_filter",
    "is_debug_events_enabled",
    "is_logging_configured",
    "log_cancel_phase_change",
    "log_state_change",
    "otel_span_processor",
    "redact_payload",
    "set_events_level",
    "setup_logging",
]

_EXCEPTION_FIELD_NAMES = EXCEPTION_MESSAGE_FIELDS | EXCEPTION_TRACEBACK_FIELDS

_log: structlog.stdlib.BoundLogger = structlog.get_logger("taskq.obs._structlog")

_logging_configured: bool = False
_default_chain_processors: list[structlog.types.Processor] | None = None
_default_chain_snapshot: tuple[object, ...] | None = None

# Serializes TaskQ's own logging bootstrap calls (setup_logging and
# install_events_level_filter) across threads. Never acquired on the
# per-log-line hot path, and does not synchronize against concurrent
# external structlog.configure() calls by host code.
_logging_lock: threading.Lock = threading.Lock()

# ── The event-stream verbosity knob (TASKQ_LOG_EVENTS_LEVEL) ─────────
#
# The classification table. Full semantics, the boundary cases, and the
# level grid live in this module's docstring and configuration.md; these
# are the sets the filter consults. Membership is by exact event name
# (no prefixes): an event not in any set fails open - it passes at every
# level, so a future event can never be silently suppressed by a stale
# table. The failure-visibility bias is the contract.
#
# HAPPY_PATH: the streaming duplicates of job_events rows and the
# lifecycle info lines. Dropped at `warning` and `off`.
_HAPPY_PATH_EVENTS: frozenset[str] = frozenset(
    {
        "state-change",
        "cancel_phase_change",
        "heartbeat-tick-success",
        "heartbeat-post-tx-deferred",
        "dispatch",
        # Sweep/prune/archive completions, failover catch-ups, and the
        # graceful-shutdown drain cuts (their failures and demotion cuts
        # are anomaly, below). The names are the emitted ones - the prune
        # family's completion lines are "prune-completed" and "batches
        # pruned" (worker/_leader_sweeps.py, backend/_batch_sql.py), the
        # archive-expiry family's is "archive-expiry-completed", and a
        # drain cut by a stop on either shutdown signal is
        # "prune-drain-cut-shutdown" / "archive-expiry-drain-cut-shutdown";
        # a table entry under a name no call site emits is a dead
        # classification.
        "prune-completed",
        "prune-fire-catchup",
        "batches pruned",
        "archive-expiry-completed",
        "archive-expiry-fire-catchup",
        "prune-drain-cut-shutdown",
        "archive-expiry-drain-cut-shutdown",
        "keepalive-applied",
        # Lifecycle and credential-build info lines (the happy path).
        "health-server-started",
        "health-server-stopped",
        "health-http-server-started",
        "workgroup-health-http-server-started",
        "workgroup-health-ready-recovered",
        "workgroup-health-live-recovered",
        "pool-draining",
        "pool-using-provided",
        "producer-subscribed-wake",
        "producer-loop-exit",
        "drain-monitor-exit",
        "workgroup-shutdown-begin",
        "workgroup-shutdown-complete",
        "workgroup-shutdown-signal",
        "workgroup-reload-signal",
        "notify-listen-issued",
        "keepalive-skipped",
        "credential-reload-skipped",
        # A token-derived fallback yielding to the DSN role is expected, not a failure.
        "pg-credential-dsn-username-preserved",
        "di-worker-pool-refreshed",
        "otel-exporter-configured",
        "otel-exporter-autoconfigure-disabled",
        "otel-exporter-sdk-disabled",
        # Sweep completions (their failures are anomaly, below).
        "stale-batches-completed",
        "sweep-evicted-idle-keyed-reservations",
        "sweep-evicted-idle-keyed-rate-limits",
        "sweep-evicted-idle-partition-reservations",
        # Per-bucket partition reconcile bookkeeping: one line per tracked
        # tenant per cap edit, so the aggregate lives in
        # taskq.queue.partition_capacity_reconciliations and this trace is the
        # debug level's.
        "queue-partition-budget-applied",
        # Cron ops completions.
        "cron-schedule-registered",
        "cron-schedule-converged",
        "cron-schedule-already-registered",
        "cron-orphan-schedules-pruned",
        # Intentional healthy skip under overlap_policy='skip' (the counter
        # and last_fired_at carry the operator signal when the event stream
        # is quieted), and the DST allof sequential deferral it causes.
        "cron-overlap-suppressed",
        "cron-dst-overlap-second-deferred",
        # Migration lifecycle completion line. ``migration-starting`` and
        # ``migration-concurrent-index-started`` are intentionally left
        # unclassified (fail-open) so a migration's start, and multi-hour
        # builds, still leave a record under ``warning`` and ``off``.
        "migration-concurrent-index-completed",
        # Isolated sync-actor pool lifecycle.
        "isolated-pool-opened",
        "isolated-pool-closed",
        "isolated-worker-recycling",
        "workgroup-isolated-pool-sizing",
        # TimescaleDB hypertable disable lifecycle.
        "hypertable-disable-archive-census-started",
        "hypertable-archive-foreign-key-restored",
    }
)

# anomaly: the failure/anomaly stream - failed ticks, isolates, reclaims,
# watchdog trips, backpressure refusals, sweep/cron failures. Kept at
# `warning` even when logged at info (the classification is by name, not
# stdlib level); at `off` only the warning-and-above of these survive.
_ANOMALY_EVENTS: frozenset[str] = frozenset(
    {
        "job-failed",
        # Decision-record persistence: a sink failure or the once-per-attempt
        # 64-cap warning is an anomaly; an unwired context logs once at debug
        # (suppressed when TASKQ_LOG_EVENTS_LEVEL=off).
        "decision-persist-failed",
        "decision-attempt-limit-exceeded",
        "decision-dropped-no-sink",
        "heartbeat-tick-failure",
        "heartbeat-tick-unexpected-error",
        "heartbeat-post-tx-failure",
        "heartbeat-hook-failure",
        "terminal-write-retry",
        "terminal-write-retry-budget-exhausted",
        "terminal-write-ack-lost-recovered",
        "terminal-write-ack-check-failed",
        "terminal-write-failed",
        "terminal-hook-row-reread-failed",
        "terminal-hook-row-reread-missing",
        # A workflow author's redact hook raised while a failure was being
        # persisted; the write fails closed to a placeholder instead.
        "workflow-redact-hook-failed",
        # A fork phase exceeded a bound (its statement timeout, its lock
        # wait, or its outer deadline) and was refused (preflight) or
        # rolled back (write); the typed refusal, counter, and this
        # warning are the failure path's whole record.
        "workflow-fork-timeout",
        "job_timeout",
        "job_exception",
        "rate-limit-dependency-failure",
        "consume-rate-limit-denied-noop",
        "force-cancel-pg-write-failed",
        "cancel-pg-write-failed",
        "release-pg-write-failed",
        "isolate-self-actor-join-timeout",
        "isolate-self-failure",
        "isolate-self-complete",
        "sweep-drained-pending-reservation-reclaims",
        "worker-watchdog-trip",
        "watchdog-lag-thread-exited",
        "cron-tick-failed",
        "cron-tick-timeout",
        "cron-tick-transient",
        "cron-conn-lost",
        "cron-conn-repaired",
        "cron-conn-repair-failed",
        "cron-conn-repair-cut",
        "cron-conn-repair-escalated",
        "cron-tick-lock-contended",
        "cron-commit-gate-unavailable",
        "cron-fire-budget-deferred",
        "cron-schedule-drift",
        "cron-schedule-drift-check-failed",
        "cron-schedule-disabled-unowned",
        "cron-schedule-converged-remains-enabled",
        "cron-schedule-auto-disable-reverted",
        "cron-schedule-auto-disable-reverted-at-takeover",
        "cron-schedule-takeover-recovery-failed",
        "cron-takeover-recovery-failed",
        "schedule-bulk-drain-aborted",
        "schedule-bulk-drain-deadlock-retry",
        "timescale-ddl-deadlock-retry",
        "sweep-expired-locks-failed",
        "sweep-deadline-exceeded-failed",
        "sweep-leaked-slots-failed",
        "sweep-expired-results-failed",
        "sweep-job-events-retention-failed",
        "sweep-keyed-row-reclaim-failed",
        "sweep-evict-idle-keyed-reservations-failed",
        "sweep-evict-idle-keyed-rate-limits-failed",
        "sweep-evict-idle-partition-reservations-failed",
        # A worker reached its tracked-partition guardrail: a NEW partition is
        # refused until an idle partition can be reclaimed, the operator raises
        # max_partition_reservations, or active fairness-key cardinality drops.
        # A guardrail signal, so it must survive every events level.
        "registry-partition-reservation-limit-exceeded",
        # A per-claim refusal of a queue partition's budget: a saturated
        # tenant's job re-pends, which is the anomaly stream's business (the
        # counter is the aggregate). The two storage notices below it report
        # the stored budget moving underneath a worker, which an operator
        # watching a cap edit needs to see.
        "queue-partition-denied",
        "queue-partition-budget-changed",
        "queue-partition-budget-retired",
        # The leader's partition sampler lost a pass or is permanently muted:
        # the gauges are absent, so the warning or error is the operator's
        # direct explanation for the missing occupancy series.
        "queue-partitions-sampling-failed",
        "queue-partitions-sampler-disabled",
        # The two queue-partition footguns: a fairness key the queue's mode makes
        # inert, and unkeyed claims on a round-robin queue. Emitted at WARNING,
        # so they survive every level by the level rule alone; classification is
        # what keeps a re-levelled call site deliberate rather than silently
        # suppressed.
        "queue-fairness-key-ignored-on-strict-fifo",
        "queue-round-robin-unkeyed-claims",
        "sweep-drain-pending-reservation-reclaims-failed",
        "cleanup-stale-workers-failed",
        "stale-batches-sweep-failed",
        "batch-prune-aborted",
        "batch-prune-failed",
        "batch-prune-unavailable",
        "prune-drain-cut-demotion",
        "archive-expiry-drain-cut-demotion",
        "conn-drain-error",
        "conn-drain-timeout",
        "redis-drain-timeout",
        "pool-drain-error",
        "client-teardown-close-error",
        "provider-teardown-close-error",
        "provider-teardown-close-timeout",
        # A live HTTP progress stream that could not follow the Redis resource
        # its owner reports, or whose host resolver cannot be re-invoked. All
        # three are emitted at WARNING today, so they survive every level by the
        # level rule alone; classification is what keeps a re-levelled call
        # site deliberate rather than silently suppressed.
        "sse-redis-unavailable",
        "sse-redis-resubscribe-failed",
        # A host session verifier raised during an SSE stream's re-check. The
        # stream fails closed and reports the crash under this one event name
        # on every surface, so it is never mistaken for a revoked session.
        "sse-session-verifier-error",
        # A single-job progress stream's keepalive reconciliation could not
        # prove the job's durable state: the read failed (outage, timeout, no
        # live pool) or the row is in neither jobs nor jobs_archive. The stream
        # ends without done rather than serving keepalives through an outage,
        # so these two are what tell an operator a dropped or unreadable
        # terminal left a browser reconnecting.
        "sse-progress-reconcile-unavailable",
        "sse-progress-reconcile-missing",
        "progress-stream-resolver-not-reinvocable",
        # The standalone runs router: an unauthenticated mount, host
        # authorization timeouts/failures, PostgreSQL outage, and an
        # unexpected request failure are all operator-visible anomalies.
        "runs-router-no-auth",
        "runs-authorization-timeout",
        "runs-authorization-failed",
        "runs-fork-principal-missing",
        "runs-postgres-unavailable",
        "runs-request-failed",
        "pool-release-failed",
        "pool-conn-dead-on-acquire",
        # The progress flush tick overran its whole-tick deadline: a hung
        # pool or statement, recorded per tick until the flush recovers.
        "progress-flush-tick-timeout",
        "slot-pool-acquire-failed",
        "slot-conn-terminated-transaction-in-flight",
        "slot-pool-release-skipped-pool-closed",
        "slot-pool-release-skipped-conn-dead",
        "dev-worker-exit",
        "dev-import-failed",
        "sighup-handler-unavailable",
        "sigusr2-handler-unavailable",
        "drain-monitor-count-error",
        "health-readiness-check-error",
        "health-slot-pool-ping-unexpected",
        "health-request-error",
        "health-request-rejected",
        "workgroup-health-kill",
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
        "workgroup-background-task-failed",
        "workgroup-metrics-port-ignored",
        "workgroup-otel-prometheus-pull-ignored",
        "register-worker-failed",
        "otel-exporter-unavailable",
        "otel-metric-record-failed",
        "otel-span-creation-failed",
        "otel-span-error-record-failed",
        "scoped-idempotency-migration-pending-batch",
        "notify-payload-parse-failed",
        # Migration anomalies.
        "migration-advisory-unlock-failed",
        "migration-advisory-lock-waiting",
        "migration-lock-timeout-reset-failed",
        "migration-statement-timeout-widen-failed",
        "migration-transaction-timeout-widen-failed",
        "migration-dropping-invalid-index",
        "migration-concurrently-downgraded",
        "migration-concurrent-index-failed",
        "migrate-status-invalid-index-check-failed",
        # Isolated sync-actor pool anomalies.
        "isolated-worker-crashed",
        "isolate-slot-killed",
        "isolated-worker-spawn-failed",
        "isolated-worker-respawn-failed",
        "isolated-worker-recycle-respawn-failed",
        "isolated-slot-acquire-timeout",
        "isolate-pool-unavailable-release",
        "isolate-pool-unavailable-release-failed",
        "isolate-pool-unavailable-release-noop",
        "isolate-pool-unavailable-released",
        "isolate-pool-saturated-release",
        "isolate-pool-saturated-release-failed",
        "isolate-pool-saturated-release-noop",
        "isolate-pool-saturated-released",
        "isolated-pool-close-failed",
        "isolated-pool-slot-close-failed",
        "isolated-pool-close-degraded",
        "isolated-pool-close-timeout-force-killing",
        "isolated-stream-drain-failed",
        "dispatch-flow-shutdown-release-deadline-exceeded",
        # Admin bounded-read and Postgres timeout surfaces.
        "admin-postgres-timeout",
        "fleet-snapshot-abandoned-read-failed",
        # HTTP enqueue router queue-resolution and storage checkout timeouts.
        "enqueue-request-timeout",
    }
)

# DEBUG_ONLY: the per-tick internals the `debug` level adds - new call
# sites (the loop scheduler-lag trace, the producer's poll-cadence
# detail) that exist for no other level. Emitted at stdlib info so this
# filter, not the root logger level, owns their visibility; dropped at
# info/warning/off, which is what keeps the default stream
# byte-identical to the pre-knob worker.
_DEBUG_ONLY_EVENTS: frozenset[str] = frozenset({"loop-lag", "poll-cadence"})

# The knob's level, read by the filter. Default `info`: today's behavior,
# byte-identical. Set through set_events_level (setup_logging wires the
# WorkerSettings.log_events_level value in).
_events_level: str = "info"

# The valid levels. Declared here too (settings.py's validator has its own
# copy): obs/_structlog must not import taskq.settings at module load, and
# the drift is pinned by tests/test_obs_log_events_level.py asserting the
# two frozensets equal.
_VALID_LOG_EVENTS_LEVELS: frozenset[str] = frozenset({"info", "warning", "off", "debug"})


def set_events_level(level: str) -> None:
    """Set the event-stream verbosity level (validated).

    Valid: ``info`` | ``warning`` | ``off`` | ``debug`` (case-insensitive).
    Raises ``ValueError`` on anything else so a typo cannot silently
    disable the filter's semantics. Takes effect immediately: the filter
    and :func:`is_debug_events_enabled` read the level on every call, so a
    running worker's watchdog and producer loop follow a runtime change
    with their next beat/round.
    """
    global _events_level
    normalized = level.lower()
    if normalized not in _VALID_LOG_EVENTS_LEVELS:
        raise ValueError(
            f"log_events_level must be one of {sorted(_VALID_LOG_EVENTS_LEVELS)}, got {level!r}"
        )
    _events_level = normalized


def get_events_level() -> str:
    """Return the active operational event-stream verbosity level.

    Returns one of ``"debug"``, ``"info"``, ``"warning"``, or ``"off"``.
    """
    return _events_level


def is_logging_configured() -> bool:
    """Return whether :func:`setup_logging` has configured process-global logging."""
    return _logging_configured


def is_debug_events_enabled() -> bool:
    """Whether the DEBUG_ONLY operational events (``loop-lag``,
    ``poll-cadence``) currently reach the stream.

    The fast path for those two per-beat/per-round call sites: they emit at
    stdlib INFO, so ``filter_by_level`` cannot spare them, and an
    unconditional call pays the bound-logger entry, the event-dict
    construction and a raised ``structlog.DropEvent`` on every one. The
    check is exactly the filter's DEBUG_ONLY arm, so a gated call site
    cannot drift from the setting (pinned in tests/test_obs_structlog.py).
    """
    return _events_level == "debug"


def _resolve_event_logger_name(
    logger: object,
    event_dict: structlog.types.EventDict,
) -> str | None:
    """Resolve the emitting logger's dotted name for namespace scoping.

    Checks the stdlib logger's ``name`` attribute first (O(1) fast path when
    running before ``add_logger_name``), then falls back to ``"logger"``
    (``structlog.stdlib.add_logger_name``) and ``"logger_name"`` (common host
    convention). Returns ``None`` when no string name is available.
    """
    name = getattr(logger, "name", None)
    if isinstance(name, str):
        return name
    for key in ("logger", "logger_name"):
        candidate = event_dict.get(key)
        if isinstance(candidate, str):
            return candidate
    return None


def _is_taskq_logger_name(name: str | None) -> bool:
    return name == "taskq" or (name is not None and name.startswith("taskq."))


def events_level_filter(
    logger: object, method: str, event_dict: structlog.types.EventDict
) -> structlog.types.EventDict:
    """Drop classified TaskQ events suppressed by ``TASKQ_LOG_EVENTS_LEVEL``.

    Scoped strictly to TaskQ's logger namespace (``"taskq"`` and
    ``"taskq.*"``): records emitted by host application loggers or without a
    resolvable logger name fail open and pass through untouched, so embedding
    hosts can include this processor in a shared ``structlog`` chain without
    risk of suppressing host events that share a name such as ``"dispatch"``
    or ``"state-change"``.

    The knob's application point: a structlog processor in the shared chain,
    immediately after ``filter_by_level`` and, like it, deliberately
    UNWRAPPED by ``_safe_processor_wrapper`` (``DropEvent`` is a
    ``BaseException`` the wrapper would let through anyway, and the filter's
    whole job is to be the cheapest gate before the serialization cost).
    Every classified call site is unconditional — this filter decides, so a
    call site cannot drift from the setting; the DEBUG_ONLY per-tick pair
    additionally checks :func:`is_debug_events_enabled` (the same arm) to
    skip structlog entirely when the level is not ``debug``.

    Level grid (the full table is the module docstring's):

    - ``info``: passthrough except DEBUG_ONLY (byte-identical default);
    - ``warning``: HAPPY_PATH dropped, ANOMALY kept (any stdlib level),
      WARNING+ kept, unclassified kept (fail open);
    - ``off``: HAPPY_PATH dropped at any method, classified-ANOMALY
      INFO/DEBUG-method lines dropped, WARNING-and-above kept,
      unclassified kept at every method (fail open);
    - ``debug``: everything, DEBUG_ONLY included.
    """
    if not _is_taskq_logger_name(_resolve_event_logger_name(logger, event_dict)):
        return event_dict
    name = event_dict.get("event")
    if _events_level == "debug":
        return event_dict
    if name in _DEBUG_ONLY_EVENTS:
        raise structlog.DropEvent
    if _events_level == "info":
        return event_dict
    # warning / off: the happy path goes (at any method — every HAPPY_PATH
    # member is emitted at info or debug, verified across src/).
    if name in _HAPPY_PATH_EVENTS:
        raise structlog.DropEvent
    if _events_level == "warning":
        # Anomalies (any stdlib level) and warning+ pass.
        return event_dict
    # off: classified anomalies at info/debug method go (the table's
    # documented "info-level anomaly lines go too"); everything classified
    # anomaly at warning-and-above still emits. Unclassified events fail
    # open here too — they pass at every method — so the contract "a
    # future event can never be silently suppressed by a stale table"
    # holds at every level, not just at warning.
    if name in _ANOMALY_EVENTS and method in ("info", "debug"):
        raise structlog.DropEvent
    return event_dict


def install_events_level_filter() -> bool:
    """Install :func:`events_level_filter` into the active structlog
    processor list without replacing the host application's configuration.

    Use this when an embedding host configures ``structlog`` and stdlib root
    handlers itself before wiring TaskQ and passes
    ``configure_logging=False`` to :func:`~taskq.worker.worker_main` or
    :func:`~taskq.worker.worker_main_async`.

    Mutates the active ``processors`` list in place (immediately after
    ``structlog.stdlib.filter_by_level`` if present, else at index ``0``) so
    loggers already cached under ``cache_logger_on_first_use=True`` observe
    the filter immediately. Never modifies ``wrapper_class``,
    ``logger_factory``, ``context_class``, ``cache_logger_on_first_use``,
    ``logging.root.handlers``, or ``logging.root.level``.

    Raises
    ------
    TypeError
        If the active ``processors`` configuration is not a mutable
        ``list`` (for example, a ``tuple``). Configure ``structlog`` with a
        mutable ``list`` of processors, or include
        :func:`events_level_filter` declaratively in
        ``structlog.configure(processors=...)``.

    Returns
    -------
    bool
        ``True`` if :func:`events_level_filter` was newly inserted; ``False``
        if it was already present (idempotent).
    """
    with _logging_lock:
        config: dict[str, object] = structlog.get_config()
        current: object = config.get("processors")
        if not isinstance(current, list):
            raise TypeError(
                "install_events_level_filter requires structlog's configured "
                f"'processors' to be a mutable list, got {type(current).__name__}; "
                "configure structlog with a list of processors or include "
                "taskq.obs.events_level_filter directly in "
                "structlog.configure(processors=...)"
            )
        processors = cast("list[structlog.types.Processor]", current)
        if events_level_filter in processors:
            return False
        insert_at = (
            processors.index(structlog.stdlib.filter_by_level) + 1
            if structlog.stdlib.filter_by_level in processors
            else 0
        )
        processors.insert(insert_at, events_level_filter)
        return True


def otel_span_processor(
    logger: object, method: str, event_dict: structlog.types.EventDict
) -> structlog.types.EventDict:
    """Inject ``trace_id`` and ``span_id`` from the active OTel span context.

    Public so hosts that own their structlog configuration
    (``configure_logging=False``) can include it in their own processor
    chain instead of reaching into this module's internals. Reads
    ``opentelemetry.trace.get_current_span().get_span_context()`` on every
    log call so nested sub-spans within a job are reflected in ``span_id``;
    a no-op when no span (or an invalid span context) is active.
    ``opentelemetry-api`` is a hard dep, no conditional import guard needed.
    """
    ctx = trace.get_current_span().get_span_context()
    if ctx.is_valid:
        event_dict["trace_id"] = format(ctx.trace_id, "032x")
        event_dict["span_id"] = format(ctx.span_id, "016x")
    return event_dict


def _safe_processor_wrapper(
    processor: structlog.types.Processor,
) -> structlog.types.Processor:
    """Wrap a single processor so exceptions are caught and logged.

    Structured logging must not raise exceptions that propagate to user or actor
    code. Each processor is wrapped so that if it raises, the exception is logged
    at ``warning`` level (including the processor name) and the event dict passes
    through unchanged.
    """

    def _wrapper(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        try:
            result = processor(logger, method, event_dict)
            if isinstance(result, dict):
                return result
            return event_dict
        except Exception:
            proc_name = getattr(processor, "__name__", repr(processor))
            logging.getLogger("taskq.obs._structlog").warning(
                "structlog processor %s raised; event=%r",
                proc_name,
                event_dict.get("event"),
                exc_info=True,
            )
            return event_dict

    return _wrapper


def _render_exc_info_safe(
    logger: object, method: str, event_dict: structlog.types.EventDict
) -> structlog.types.EventDict:
    """Replace ``exc_info`` with scrubbed ``exception.*`` keys on both log channels.

    Runs in the shared chain for TaskQ's own records and in the formatter chain
    for foreign stdlib records on both the JSON and console renderers. Mirrors
    structlog's ``format_exc_info`` key semantics, pop ``exc_info``, render
    only when it resolves to a real exception, but renders through the
    ``_redact_exc`` helpers so Postgres DETAIL row values and every credential
    family (URI userinfo and query parameters, libpq connection parameters,
    auth headers, OAuth and JWT tokens, presigned-URL signatures, vendor
    secrets) never reach a log line. Without this, ``log.exception()`` shipped
    a leftover ``"exc_info": true`` bool and foreign stdlib records with real
    ``exc_info`` tuples died in the orjson fallback (whole line dropped).
    """
    exc_info = event_dict.pop("exc_info", None)
    parts = safe_exception_parts(exc_info)
    if parts is not None:
        event_dict.update(parts)
    return event_dict


class ExcInfoSafeBoundLogger(structlog.stdlib.BoundLogger):
    """``BoundLogger`` whose ``.exception()`` never sets ``exc_info`` on the record.

    Why: structlog's own ``exception()`` proxies to ``logging.Logger.exception``,
    and *that* hard-codes ``exc_info=True`` in the stdlib call, so
    ``record.exc_info`` is populated with the live ``sys.exc_info()`` triple no
    matter what the processor chain did to the event dict. Every root handler
    then reads it: ``setup_logging`` installs on the ROOT logger and
    ``worker_main`` calls it by default (``configure_logging=True``), and Azure
    Monitor's ``configure_azure_monitor()`` attaches its ``LoggingHandler``
    alongside, reads ``record.exc_info`` directly, and ships the raw
    ``str(exc)`` plus the full traceback to the App Insights ``exceptions``
    table, Postgres DETAIL row values and all.

    No processor can close that, because the leak is added *after* the chain
    runs. Routing to ``error`` instead keeps ``exc_info`` inside the event dict,
    where :func:`_render_exc_info_safe` replaces it with scrubbed
    ``exception.*`` fields before the record exists.

    Mandatory pairing on a host-owned chain: a host configuring
    ``wrapper_class=ExcInfoSafeBoundLogger`` must also install a processor
    that pops ``exc_info`` from the event dict and renders it through
    :func:`~taskq.obs.safe_exception_parts` (``parts =
    safe_exception_parts(event_dict.pop("exc_info", None)); if parts is not
    None: event_dict.update(parts)``). Without it, ``logger.exception(...)``
    leaves ``"exc_info": true`` in the event dict with no rendered message or
    traceback.
    """

    def exception(self, event: str | None = None, *args: object, **kw: object) -> object:
        kw.setdefault("exc_info", True)
        return self._proxy_to_logger("error", event, *args, **kw)  # type: ignore[arg-type]  # Why: structlog types *event_args as str; callers pass logging-style args of any type, matching the base class's own Any-typed signature.


#: What a container the scrub walk refuses to descend into is replaced with:
#: a cycle (the same container re-entered on the walk path), a subtree past
#: :data:`_MAX_SCRUB_DEPTH`, or a container whose iteration itself raises
#: (a broken or hostile ``dict``/``list`` subclass). All fail closed -- the
#: text the walker did not see cannot leak through a sentinel, and a cyclic
#: structure cannot reach the JSON encoder, where it would drop the whole log
#: line.
_CYCLIC_CONTAINER_TEXT = "<cyclic reference>"
_OVERDEPTH_CONTAINER_TEXT = "<max redaction depth exceeded>"
_UNWALKABLE_CONTAINER_TEXT = "<unwalkable container>"

#: Bound on how deep the scrub walk descends into nested containers. Real
#: log payloads are two or three levels deep (a list of per-job detail
#: mappings); anything past this bound is hostile or broken input, and the
#: sentinel replaces it rather than trusting a recursive walk to terminate.
_MAX_SCRUB_DEPTH = 32


def _scrub_container_value(
    value: object, *, field: str | None, active: set[int], depth: int
) -> object:
    """Scrub one event-dict value, recursing into containers it may hold.

    *field* is the value's owning exception-bearing field name -- propagated
    through sequences so a string element directly under one (``reason=[…]``)
    is scrubbed too, and through mappings so a child key that is not itself
    registered inherits it -- or ``None`` when the owning key carries no
    exception text. Scalars under an unregistered key pass through untouched
    (the fast path every routine log field takes); a ``BaseException``
    anywhere is scrubbed through the ``error`` lane so raw exception objects
    never leak or die in the orjson fallback.
    """
    if isinstance(value, BaseException):
        return scrub_exception_field(field or "error", value)
    if isinstance(value, (dict, list, tuple)):
        # Why the cast: an event-dict value is Any and isinstance narrows it
        # to dict[Unknown, Unknown]; the walk reads every element as object,
        # so this isinstance is the shape validation and the cast is where
        # the unknown ends (a genuine dynamic boundary, not a silencer).
        container = cast("dict[object, object] | list[object] | tuple[object, ...]", value)
        if depth >= _MAX_SCRUB_DEPTH:
            return _OVERDEPTH_CONTAINER_TEXT
        if id(container) in active:
            return _CYCLIC_CONTAINER_TEXT
        active.add(id(container))
        try:
            if isinstance(container, dict):
                return _scrub_container_mapping(
                    container, field=field, active=active, depth=depth + 1
                )
            return _scrub_container_sequence(container, field=field, active=active, depth=depth + 1)
        except Exception:
            # Why the catch is here and fails closed to a sentinel: iteration
            # or copy on a broken or hostile container subclass (an ``items``
            # or ``__iter__`` that raises) would otherwise escape to
            # _safe_processor_wrapper, whose fallback passes the WHOLE event
            # dict through unscrubbed -- the one branch this boundary must
            # never take. Containing it at the container keeps the failure
            # local to the subtree that could not be walked, like the cycle
            # and depth bounds above.
            return _UNWALKABLE_CONTAINER_TEXT
        finally:
            # Discarded on exit, not accumulated: a shared DAG reference (the
            # same container under two keys) is walked again cleanly; only an
            # ancestor revisited on its own path is a cycle.
            active.discard(id(container))
    if field is not None:
        return scrub_exception_field(field, value)
    return value


def _scrub_changed(original: object, scrubbed: object) -> bool:
    """Whether *scrubbed* differs in value from *original*.

    String fields are wrapped in :class:`ScrubbedText` even when the scrub
    changed nothing, so identity alone would copy a clean nested container on
    every line. Base str equality keeps that copy-on-write fast path while a
    masked string still counts as changed.
    """
    if scrubbed is original:
        return False
    if isinstance(original, str) and isinstance(scrubbed, str):
        return str.__eq__(original, scrubbed) is not True
    return True


def _scrub_container_mapping(
    mapping: dict[object, object], *, field: str | None, active: set[int], depth: int
) -> object:
    """Walk one mapping's values; every child key is re-registered by name.

    A child key that is itself an exception-bearing field name registers that
    name; any other child inherits the owning *field*, so a mapping nested
    under ``reason`` or ``error`` scrubs its local child values too.

    Copy-on-write: the caller's mapping object is returned untouched (same
    identity) unless a descendant actually changed, so clean structured
    payloads keep their identity and pay no allocation.
    """
    scrubbed: dict[object, object] | None = None
    for key, value in mapping.items():
        child_field = key if isinstance(key, str) and key in _EXCEPTION_FIELD_NAMES else field
        new_value = _scrub_container_value(value, field=child_field, active=active, depth=depth)
        if scrubbed is None and _scrub_changed(value, new_value):
            scrubbed = dict(mapping)
        if scrubbed is not None:
            scrubbed[key] = new_value
    return mapping if scrubbed is None else scrubbed


def _scrub_container_sequence(
    sequence: list[object] | tuple[object, ...], *, field: str | None, active: set[int], depth: int
) -> object:
    """Walk one sequence's elements under the owning *field* (or no field).

    Copy-on-write like the mapping walk, and type-stable: a tuple stays a
    tuple, a list stays a list.
    """
    scrubbed: list[object] | None = None
    for index, element in enumerate(sequence):
        new_element = _scrub_container_value(element, field=field, active=active, depth=depth)
        if scrubbed is None and _scrub_changed(element, new_element):
            scrubbed = list(sequence)
        if scrubbed is not None:
            scrubbed[index] = new_element
    if scrubbed is None:
        return sequence
    return tuple(scrubbed) if isinstance(sequence, tuple) else scrubbed


def _scrub_exception_fields(
    logger: object, method: str, event_dict: structlog.types.EventDict
) -> structlog.types.EventDict:
    """Scrub the known exception-bearing field names (the
    ``EXCEPTION_MESSAGE_FIELDS`` / ``EXCEPTION_TRACEBACK_FIELDS`` sets,
    ``error``, ``error_message``, ``error_traceback``, ``exc``, the
    terminal-write log's ``job_error_*`` / ``infra_error_*`` names, and the
    ``fail_error`` / ``cause`` / ``reason`` diagnostics), at the top level of
    the event dict and anywhere inside its nested ``dict`` / ``list`` /
    ``tuple`` values.

    JSON logs ship to the same telemetry backends as spans, so raw
    ``str(exc)``-shaped field values reopen the surface
    ``record_exception_safe`` closes; exception OBJECTS additionally die in
    the orjson fallback and drop the whole line. Values that are not exception
    text (classification strings, ints) pass through unchanged, and a nested
    container no descendant of which changed keeps its identity, so
    structured diagnostics ride through allocation-free.

    ``exc_info`` is deliberately skipped: both renderer chains run
    :func:`_render_exc_info_safe` after this processor (in the shared chain
    for TaskQ's own records and in the formatter chain for foreign stdlib
    records), and it needs the structlog ``exc_info`` shapes (``bool``,
    ``BaseException``, or the ``(cls, exc, tb)`` triple) intact to render the
    scrubbed ``exception.*`` fields.
    """
    # One ancestor set serves the whole record: every container walk discards
    # its own id on exit, so top-level fields are independent without paying
    # for a fresh set per scalar field on every log line.
    active: set[int] = set()
    for key, value in event_dict.items():
        if key == "exc_info":
            continue
        field = key if key in _EXCEPTION_FIELD_NAMES else None
        scrubbed = _scrub_container_value(value, field=field, active=active, depth=0)
        if scrubbed is not value:
            event_dict[key] = scrubbed
    return event_dict


def _shared_processors() -> list[structlog.types.Processor]:
    """The processor chain every TaskQ record runs, shared by
    :func:`setup_logging`'s stdlib-formatter handoff and the pre-setup
    default chain :func:`_install_default_chain` installs, so the two
    can never drift on what a record carries.

    Built per call: the chain closes over the module-global processors
    (``otel_span_processor``), and the level-filter pin
    (``tests/test_obs_structlog.py``) monkeypatches that global before
    calling :func:`setup_logging`, so a module-level constant would
    freeze the spy out.
    """
    return [
        # First, and deliberately unwrapped: a call below the configured
        # level must cost nothing beyond this level comparison, so the
        # per-job debug sites do not run the whole chain for a line stdlib
        # then drops. Unwrapped because ``DropEvent`` is a ``BaseException``
        # that ``_safe_processor_wrapper`` would let through anyway, and the
        # comparison itself cannot raise.
        structlog.stdlib.filter_by_level,
        # Second, and equally unwrapped: the TASKQ_LOG_EVENTS_LEVEL knob
        # (see the module docstring's classification table). The cheapest
        # point before the serialization cost - a logger-namespace check,
        # then one frozenset lookup on the event name, and the suppressed
        # line is gone before merge_contextvars, the renderers, or the
        # scrubbers run.
        events_level_filter,
        _safe_processor_wrapper(structlog.contextvars.merge_contextvars),
        _safe_processor_wrapper(structlog.stdlib.add_log_level),
        _safe_processor_wrapper(structlog.stdlib.add_logger_name),
        _safe_processor_wrapper(structlog.processors.StackInfoRenderer()),
        _safe_processor_wrapper(structlog.processors.TimeStamper(fmt="iso", utc=True)),
        _safe_processor_wrapper(otel_span_processor),
        _safe_processor_wrapper(structlog.processors.EventRenamer("event")),
        # Last before the formatter handoff: final scrub of exception-bearing
        # fields so both renderers (and any future one) see scrubbed values.
        _safe_processor_wrapper(_scrub_exception_fields),
        # shared, not formatter-local: whatever survives this chain becomes
        # ``record.msg`` and is read by every root handler, not just TaskQ's.
        # A raw exception object or ``sys.exc_info()`` triple left on the event
        # dict is therefore an export surface for any vendor handler that
        # stringifies values. Console pays for this with a plain scrubbed
        # ``exception.stacktrace`` field instead of ConsoleRenderer's pretty
        # traceback, the same record reaches the same vendor handlers whichever
        # renderer the operator picked, so the dev view does not get an
        # unredacted exemption.
        _safe_processor_wrapper(_render_exc_info_safe),
    ]


def _install_default_chain() -> None:
    """Install the pre-``setup_logging`` processor chain, at import.

    Why the default configuration needs its own level filter: structlog's
    built-in default chain has none, so an embedding application that
    never calls :func:`setup_logging` paid the full processor chain for
    every record and let stdlib drop the line afterwards, roughly six
    times the filtered cost per enqueue log. The installed chain mirrors
    the configured one's shape: :func:`structlog.stdlib.filter_by_level`
    first and unwrapped, so a call below the effective level costs one
    comparison. The level it filters at is the stdlib effective level of
    the emitting logger, i.e. the embedding application's own root level:
    this configuration never raises or lowers it, and the application
    keeps full control (it also keeps full control of rendering, a later
    :func:`setup_logging` call reconfigures the chain wholesale, and an
    application configuring structlog itself after importing taskq
    overrides this one the same way).

    The default is installed only when structlog is still unconfigured:
    an application that ran its own ``structlog.configure`` before
    importing taskq keeps its chain untouched, because ``configure``
    replaces the process-global config and silently stealing it would be
    an import side effect with no fix except reconfiguring. Note the
    contract for the never-configured app: pre-setup records render as
    JSON through stdlib logging (root-level filtered, the application's
    own handlers), not plain-text stdout, which is the cost fix and the
    output change on purpose.

    ``cache_logger_on_first_use`` stays False: a logger materialized
    before :func:`setup_logging` runs must re-resolve per call and pick
    the configured chain up, never stay pinned to this pre-config one.
    """
    global _default_chain_processors, _default_chain_snapshot
    from taskq._json import structlog_serializer

    if structlog.is_configured():
        # The application owns the global chain already (it configured
        # structlog before importing taskq): installing ours would
        # silently replace it at import time. setup_logging reconfigures
        # wholesale when the application asks for ours explicitly.
        return

    default_processors: list[structlog.types.Processor] = [
        *_shared_processors(),
        # Direct renderer instead of setup_logging's
        # ``wrap_for_formatter`` handoff: there is no
        # ``ProcessorFormatter`` installed yet to receive it, and
        # wrapping without one would hand stdlib's default formatter a
        # non-string record.
        structlog.processors.JSONRenderer(serializer=structlog_serializer),
    ]
    structlog.configure(
        processors=default_processors,
        # Why the stdlib factory (not structlog's default PrintLogger):
        # ``filter_by_level`` consults the stdlib logger's effective level,
        # which only this factory produces, and routing through stdlib
        # logging means TaskQ's pre-setup records reach the embedding
        # application's own handlers (or stdlib's last-resort handler for
        # warning and above) instead of printing to stdout unconditionally.
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    _default_chain_processors = default_processors
    _default_chain_snapshot = tuple(default_processors)


_install_default_chain()


class _StderrStreamHandler(logging.StreamHandler[TextIO]):
    """``StreamHandler`` that tracks ``sys.stderr`` unless explicitly bound.

    Tests or callers that assign ``handler.stream = buf`` keep their explicit
    stream while it remains open, whereas default stderr output (or any closed
    stream) rebinds to the current ``sys.stderr`` so redirected streams (such
    as CLI test runners) never leave the handler writing to a closed temporary
    buffer on subsequent invocations.
    """

    def __init__(self) -> None:
        super().__init__(stream=None)
        self._initial_stream: object = self.stream

    def emit(self, record: logging.LogRecord) -> None:
        self.acquire()
        try:
            if self.stream is self._initial_stream or getattr(self.stream, "closed", False):
                target = sys.stderr
                if self.stream is not target:
                    if getattr(self.stream, "closed", False):
                        self.stream = target
                    else:
                        self.setStream(target)
                self._initial_stream = self.stream
            super().emit(record)
        finally:
            self.release()


def _has_external_root_handlers() -> bool:
    """Return whether ``logging.root`` already has any handlers installed."""
    return bool(logging.root.handlers)


def _is_structlog_unconfigured_or_taskq_default() -> bool:
    """Return True when structlog has not been replaced by a host or test capture."""
    if not structlog.is_configured():
        return True
    if _default_chain_processors is None or _default_chain_snapshot is None:
        return False
    current = structlog.get_config().get("processors")
    return (
        current is _default_chain_processors
        and tuple(_default_chain_processors) == _default_chain_snapshot
    )


def _setup_logging_unlocked(
    *,
    level: str,
    log_format: str,
    events_level: str,
) -> None:
    global _logging_configured
    set_events_level(events_level)

    shared_processors = _shared_processors()

    formatter_processors: list[structlog.types.Processor]
    if log_format == "console":
        renderer: structlog.types.Processor = structlog.dev.ConsoleRenderer()
        formatter_processors = [
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            # Still needed for FOREIGN records on this channel: the foreign
            # pre-chain skips ``exc_info`` and ``ProcessorFormatter`` lifts
            # ``record.exc_info`` onto the event dict here, after the shared
            # chain has run. Idempotent for TaskQ's own records, whose
            # ``exc_info`` is already gone by then.
            _safe_processor_wrapper(_render_exc_info_safe),
            renderer,
        ]
    else:
        from taskq._json import structlog_serializer

        renderer = structlog.processors.JSONRenderer(serializer=structlog_serializer)
        formatter_processors = [
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            # Still needed for FOREIGN records: ``ProcessorFormatter`` lifts
            # their ``record.exc_info`` onto the event dict here, after the
            # shared chain has run, and orjson drops the whole line on a raw
            # tuple. Idempotent for TaskQ's own records, ``exc_info`` is
            # already gone by then.
            _safe_processor_wrapper(_render_exc_info_safe),
            renderer,
        ]

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=ExcInfoSafeBoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processors=formatter_processors,
        foreign_pre_chain=[
            _safe_processor_wrapper(structlog.processors.TimeStamper(fmt="iso", utc=True)),
            _safe_processor_wrapper(structlog.stdlib.add_log_level),
            _safe_processor_wrapper(structlog.stdlib.ExtraAdder()),
            # After ExtraAdder so foreign records' extras are scrubbed too.
            _safe_processor_wrapper(_scrub_exception_fields),
        ],
    )

    handler = _StderrStreamHandler()
    handler.setFormatter(formatter)

    if not any(
        isinstance(h, logging.StreamHandler)
        and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
        for h in logging.root.handlers
    ):
        logging.root.addHandler(handler)

    logging.root.setLevel(level)

    _logging_configured = True


def setup_logging(
    *,
    level: str = "INFO",
    log_format: str = "json",
    events_level: str = "info",
) -> None:
    """Configure structlog with the canonical processor chain.

    Production (``log_format="json"``): ``JSONRenderer`` via
    ``ProcessorFormatter`` stdlib bridge. Development (``log_format="console"``):
    ``ConsoleRenderer`` via ``ProcessorFormatter``. Idempotent, guarded
    by ``_logging_configured`` flag. Not called at import time (the
    pre-setup default chain :func:`_install_default_chain` is installed
    at import instead, so an embedding application that never calls this
    still gets level-filtered logging).

    ``events_level``: the ``TASKQ_LOG_EVENTS_LEVEL`` value (validated by
    :func:`set_events_level`, which raises ``ValueError`` on a typo).
    Applied by the :func:`events_level_filter` processor in the shared
    chain; the default ``info`` is today's stream byte-identical.
    """
    with _logging_lock:
        if _logging_configured:
            return
        _setup_logging_unlocked(level=level, log_format=log_format, events_level=events_level)


def configure_cli_logging_if_unconfigured(
    *,
    level: str = "INFO",
    log_format: str = "json",
    events_level: str = "info",
) -> bool:
    """Configure CLI stderr logging only when neither TaskQ nor a host/test owns logging.

    Preserves ``structlog.testing.capture_logs()``, pre- or post-import host
    ``structlog.configure(...)`` chains, and host-installed stdlib root handlers.
    Returns ``True`` when TaskQ configured logging, ``False`` when an existing
    setup was preserved.
    """
    with _logging_lock:
        if _logging_configured:
            return False
        if not _is_structlog_unconfigured_or_taskq_default():
            return False
        if _has_external_root_handlers():
            return False
        _setup_logging_unlocked(level=level, log_format=log_format, events_level=events_level)
        return True


# ── Process-global logging state: snapshot, sandbox, restore ───────────
#
# The seam the test-isolation surfaces drive:
# ``taskq.testing.logging.isolated_logging_state()`` and
# ``taskq.testing.otel.logging_configured_guard``. TaskQ owns this state (the
# configured flag, the events level, the root handler setup_logging installs,
# and the import-time structlog configuration), so the snapshot/restore logic
# lives beside it and the testing modules never assign the private globals
# themselves.


def _remove_processor_formatter_handlers() -> None:
    """Remove every root ``ProcessorFormatter`` handler :func:`setup_logging` installs.

    Other handlers stay: a ``caplog``/``LogCaptureHandler`` is the test's own
    capture surface, not TaskQ's to remove.
    """
    for handler in list(logging.root.handlers):
        if isinstance(handler, logging.StreamHandler) and isinstance(
            handler.formatter, structlog.stdlib.ProcessorFormatter
        ):
            logging.root.removeHandler(handler)  # type: ignore[reportUnknownArgumentType]  # Why: pyright cannot narrow StreamHandler's generic from the isinstance check on handlers; the handler is always a valid Handler.


@dataclass(frozen=True)
class _LoggingState:
    """The host's process-global logging state at one instant.

    ``structlog_config`` is structlog's configuration with its processors
    snapshotted by content, and ``structlog_processors`` is the live processor
    list when the host configured one. Restore writes the content back into
    that same list, so a block that mutates it in place
    (``install_events_level_filter`` does) is undone and TaskQ's
    ``_default_chain_processors`` identity survives
    (:func:`_is_structlog_unconfigured_or_taskq_default` compares it).
    """

    structlog_configured: bool
    structlog_config: dict[str, Any]
    structlog_processors: list[structlog.types.Processor] | None
    root_level: int
    root_handlers: list[logging.Handler]
    taskq_logger_level: int
    contextvars: dict[str, Any]
    logging_configured: bool
    events_level: str


def _snapshot_logging_state() -> _LoggingState:  # pyright: ignore[reportUnusedFunction]  # Why: consumed by taskq.testing (cross-module; pyright does not follow private-name references).
    """Capture every piece of process-global logging state a block can change."""
    config: dict[str, Any] = structlog.get_config()
    configured_processors: object = config.get("processors")
    # A mutable list is snapshotted by CONTENT so an in-place mutation inside
    # the block (what ``install_events_level_filter`` does) cannot corrupt the
    # snapshot; the object itself is kept so exit can restore list identity.
    # An immutable sequence is restored as it is.
    live_processors = (
        cast("list[structlog.types.Processor]", configured_processors)
        if isinstance(configured_processors, list)
        else None
    )
    return _LoggingState(
        structlog_configured=structlog.is_configured(),
        structlog_config={
            **config,
            "processors": (
                list(live_processors) if live_processors is not None else configured_processors
            ),
        },
        structlog_processors=live_processors,
        root_level=logging.root.level,
        root_handlers=list(logging.root.handlers),
        taskq_logger_level=logging.getLogger("taskq").level,
        contextvars=dict(structlog.contextvars.get_contextvars()),
        logging_configured=_logging_configured,
        events_level=_events_level,
    )


def _reset_logging_state() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: consumed by taskq.testing (cross-module; pyright does not follow private-name references).
    """Reset TaskQ's logging state to its clean sandbox shape.

    TaskQ's configured flag, events level, root ``ProcessorFormatter`` handler,
    ``taskq`` logger level, and structlog configuration go back to defaults;
    bound contextvars are cleared. The host's root level and its own handlers
    are left alone (they are not TaskQ's state) and :func:`_restore_logging_state`
    puts back whatever the block changed.
    """
    global _logging_configured, _events_level
    structlog.reset_defaults()
    structlog.contextvars.clear_contextvars()
    _remove_processor_formatter_handlers()
    logging.getLogger("taskq").setLevel(logging.NOTSET)
    _logging_configured = False
    _events_level = "info"


def _restore_logging_state(state: _LoggingState) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: consumed by taskq.testing (cross-module; pyright does not follow private-name references).
    """Restore exactly the state :func:`_snapshot_logging_state` captured."""
    global _logging_configured, _events_level
    config = dict(state.structlog_config)
    live_processors = state.structlog_processors
    if live_processors is not None:
        live_processors[:] = config["processors"]
        config["processors"] = live_processors
    if state.structlog_configured:
        structlog.configure(**config)
    else:
        structlog.reset_defaults()
        if live_processors is not None:
            # reset_defaults() installs a fresh built-in list. Preserve an
            # unconfigured host's in-place changes without marking it configured.
            default_processors = cast(
                "list[structlog.types.Processor]", structlog.get_config()["processors"]
            )
            default_processors[:] = live_processors
    logging.root.handlers[:] = state.root_handlers
    logging.root.setLevel(state.root_level)
    logging.getLogger("taskq").setLevel(state.taskq_logger_level)
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(**state.contextvars)
    _logging_configured = state.logging_configured
    _events_level = state.events_level


def _restore_logging_configured(configured: bool) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: consumed by taskq.testing (cross-module; pyright does not follow private-name references).
    """Restore TaskQ's configured-logging flag to a previously saved value."""
    global _logging_configured
    _logging_configured = configured


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a ``structlog.stdlib.BoundLogger`` for the given dotted name.

    Replaces direct ``structlog.get_logger()`` calls in library code so that
    pyright strict mode gets an explicit return type (``structlog.get_logger``
    returns ``Any``).
    """
    return structlog.get_logger(name)


def bind_job_context(
    log: structlog.stdlib.BoundLogger,
    *,
    job_id: UUID,
    actor: str,
    queue: str,
    attempt: int,
    identity_key: str | None,
    trace_id: str,
    span_id: str | None = None,
    batch_id: str | None = None,
) -> structlog.stdlib.BoundLogger:
    """Bind job-scope fields to a logger, returning a new immutable BoundLogger.

    ``identity_key``, ``span_id``, and ``batch_id`` are omitted from the bound
    dict when ``None``, not set to null or empty string .  ``trace_id``
    is always bound (defaults to ``""`` when no active OTel span per spec).
    Returns a new ``BoundLogger``; does not mutate the input.
    """
    fields: dict[str, str | int] = {
        "job_id": str(job_id),
        "actor": actor,
        "queue": queue,
        "attempt": attempt,
        "trace_id": trace_id,
    }
    if identity_key is not None:
        fields["identity_key"] = identity_key
    if span_id is not None:
        fields["span_id"] = span_id
    if batch_id is not None:
        fields["batch_id"] = batch_id
    return log.bind(**fields)


def log_state_change(
    log: structlog.stdlib.BoundLogger,
    *,
    from_state: str,
    to_state: str,
    **extra: object,
) -> None:
    """Emit an INFO log line with ``kind="state_change"``.

    ``from_state`` and ``to_state`` are the job-status values before and
    after the transition.  All bound fields from the pre-bound ``log``
    (which carries job context from :func:`bind_job_context`) are included
    automatically.  The event name is ``"state-change"`` so the log is
    queryable by both event and kind.
    """
    log.info("state-change", kind="state_change", from_state=from_state, to_state=to_state, **extra)


def log_cancel_phase_change(
    log: structlog.stdlib.BoundLogger,
    *,
    from_phase: int,
    to_phase: int,
    **extra: object,
) -> None:
    """Emit an INFO log line with ``kind="cancel_phase_change"``.

    ``from_phase`` and ``to_phase`` are the cancel-phase integers before
    and after the escalation.  ``cancel_observed_at`` is not included, it
    is per-handler context, not part of the canonical schema.
    """
    log.info(
        "cancel_phase_change",
        kind="cancel_phase_change",
        from_phase=from_phase,
        to_phase=to_phase,
        **extra,
    )


def redact_payload(payload: object) -> str:
    """Return the first 16 characters of the SHA-256 hex digest of the JSON-serialized payload.

    Raw payload content does not appear in the return value.  Deterministic
    for the same input.
    """
    # Why bytes directly, not dumps_str(...).encode(): the hash consumes
    # bytes, and dumps() already produces them, the str round-trip was a
    # decode+encode pair per redacted log line.
    serialized = dumps(payload)
    return hashlib.sha256(serialized).hexdigest()[:16]
