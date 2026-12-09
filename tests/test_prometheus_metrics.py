"""Tests for Prometheus metrics endpoint and alerting rules.

Covers all unit tests:
  rules.yaml parses correctly
  all mapped Prometheus metric names present in scrape output
  metric name mapping correctness (OTel → Prometheus)
  outcome label present, not status
  create_metrics_router adds GET /metrics route
  histogram bucket boundaries
  cardinality bounded response time (< 50ms for 100 actors)
  missing [prometheus] extra raises ImportError at import time
  ImportError at import time without extra (alias of)
  rules.yaml contains exactly the expected alert set
  every instrument from the _NAME_MAP rows appears in scrape output
  plain rules.yaml and kubernetes PrometheusRule carry identical alerts
"""

from __future__ import annotations

import importlib
import re
import sys
import time
from collections.abc import Generator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

pytest.importorskip("fastapi")
pytest.importorskip("opentelemetry.exporter.prometheus")

from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.metrics import Observation
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.view import ExplicitBucketHistogramAggregation, View
from prometheus_client import CollectorRegistry, generate_latest

from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.contrib.prometheus import create_metrics_router

# ── isolated test environment ──────────────────────────────────────────────


pytestmark = [pytest.mark.otel, pytest.mark.prometheus]


class _PromEnv:
    """Isolated Prometheus registry + OTel MeterProvider wired together."""

    def __init__(self, views: list[View] | None = None) -> None:
        self.registry = CollectorRegistry()
        self._reader = PrometheusMetricReader(registry=self.registry)

        kw: dict[str, Any] = {"metric_readers": [self._reader]}
        if views:
            kw["views"] = views
        self.provider = MeterProvider(**kw)

    def meter(self, name: str = "taskq-test") -> Any:
        return self.provider.get_meter(name)

    def scrape(self) -> str:
        return generate_latest(self.registry).decode("utf-8")

    def shutdown(self) -> None:
        self.provider.shutdown()


@pytest.fixture()
def env() -> Generator[_PromEnv, None, None]:  # pyright: ignore[reportReturnType] # Why: pytest fixture yield; pyright cannot infer Generator from the fixture decorator context.
    e = _PromEnv()
    yield e
    e.shutdown()


# ── authoritative OTel → Prometheus name mapping ──────────────────
# OTel → Prometheus name translation rules applied by the bridge:
# - dots become underscores
# - Counters get _total suffix
# - UpDownCounters get no _total suffix (they can decrease)
# - Histograms with unit="s" get _seconds suffix (bridge appends unit name)
# - Histograms whose name already ends in a unit word do not get a double suffix

_NAME_MAP: list[tuple[str, str, str]] = [
    # (otel instrument name, prometheus rendering, kind). The kind is what
    # the scrape renders for that instrument shape: counters also serve a
    # _total series, histograms also serve _bucket/_sum/_count, gauges and
    # up-down counters serve the bare name only (an up-down counter can go
    # down, so the scrape does not render it as a monotonically-rising
    # _total sum). Verified by the scrape assertions against
    # _populate_all_instruments, not by source shape.
    ("messaging.client.published.messages", "messaging_client_published_messages_total", "counter"),
    ("messaging.client.consumed.messages", "messaging_client_consumed_messages_total", "counter"),
    ("messaging.process.duration", "messaging_process_duration_seconds", "histogram"),  # unit="s"
    ("taskq.dispatch.duration", "taskq_dispatch_duration_seconds", "histogram"),  # unit="s"
    ("taskq.queue.depth", "taskq_queue_depth", "gauge"),
    (
        "taskq.lock.expires_in_seconds",
        "taskq_lock_expires_in_seconds",
        "histogram",
    ),  # name already ends in unit
    ("taskq.heartbeat.misses", "taskq_heartbeat_misses_total", "counter"),
    ("taskq.reservation.slots_used", "taskq_reservation_slots_used", "gauge"),
    ("taskq.maintenance_leader.is_leader", "taskq_maintenance_leader_is_leader", "gauge"),
    (
        "taskq.cancellation.phase_transitions",
        "taskq_cancellation_phase_transitions_total",
        "counter",
    ),
    ("taskq.error_reporter.failures", "taskq_error_reporter_failures_total", "counter"),
    ("taskq.progress.publish_failures", "taskq_progress_publish_failures_total", "counter"),
    ("taskq.progress.flush_failures", "taskq_progress_flush_failures_total", "counter"),
    ("taskq.ratelimit.refund_failures", "taskq_ratelimit_refund_failures_total", "counter"),
    ("taskq.leader.election_attempts", "taskq_leader_election_attempts_total", "counter"),
    ("taskq.leader.election_failures", "taskq_leader_election_failures_total", "counter"),
    ("taskq.cron.consecutive_failures", "taskq_cron_consecutive_failures", "up_down"),
    ("taskq.cron.disabled_schedules", "taskq_cron_disabled_schedules", "gauge"),
    (
        "taskq.cron.failure_disabled_schedules",
        "taskq_cron_failure_disabled_schedules",
        "gauge",
    ),
    ("taskq.pruned.jobs", "taskq_pruned_jobs_total", "counter"),
    (
        "taskq.maintenance_leader.sweep_timeouts",
        "taskq_maintenance_leader_sweep_timeouts_total",
        "counter",
    ),
    (
        "taskq.maintenance_leader.sweep_unexpected_errors",
        "taskq_maintenance_leader_sweep_unexpected_errors_total",
        "counter",
    ),
    # Name already ends in the unit word "seconds" - the no-double-suffix rule.
    (
        "taskq.maintenance_leader.sweep_last_success_seconds",
        "taskq_maintenance_leader_sweep_last_success_seconds",
        "gauge",
    ),
    (
        "taskq.maintenance_leader.sweep_batch_size",
        "taskq_maintenance_leader_sweep_batch_size",
        "gauge",
    ),
    (
        "taskq.maintenance_leader.sweep_batch_size_configured",
        "taskq_maintenance_leader_sweep_batch_size_configured",
        "gauge",
    ),
    # Name already ends in the unit word "seconds" - the no-double-suffix rule.
    (
        "taskq.maintenance_leader.lease_expires_in_seconds",
        "taskq_maintenance_leader_lease_expires_in_seconds",
        "gauge",
    ),
    ("taskq.leader.lock_contention", "taskq_leader_lock_contention_total", "counter"),
    ("taskq.cron.lock_contention", "taskq_cron_lock_contention_total", "counter"),
    (
        "taskq.cron.budget_deferrals",
        "taskq_cron_budget_deferrals_total",
        "counter",
    ),
    ("taskq.cron.skipped_slots", "taskq_cron_skipped_slots_total", "counter"),
    ("taskq.cron.slots_behind", "taskq_cron_slots_behind", "gauge"),
    (
        "taskq.schedule.bulk_drain_timeouts",
        "taskq_schedule_bulk_drain_timeouts_total",
        "counter",
    ),
    ("taskq.jobs.by_status", "taskq_jobs_by_status", "gauge"),
    ("taskq.jobs.scheduled_count", "taskq_jobs_scheduled_count", "gauge"),
    (
        "taskq.jobs.oldest_due_age_seconds",
        "taskq_jobs_oldest_due_age_seconds",
        "gauge",
    ),  # ends in unit word
    (
        "taskq.jobs.oldest_pending_age_seconds",
        "taskq_jobs_oldest_pending_age_seconds",
        "gauge",
    ),  # ends in unit word
    ("taskq.jobs.running_lease_expired", "taskq_jobs_running_lease_expired", "gauge"),
    ("taskq.enqueue.dedups", "taskq_enqueue_dedups_total", "counter"),
    (
        "taskq.ratelimit.acquire_dependency_failures",
        "taskq_ratelimit_acquire_dependency_failures_total",
        "counter",
    ),
    ("taskq.ratelimit.denials", "taskq_ratelimit_denials_total", "counter"),
    ("taskq.reservation.denials", "taskq_reservation_denials_total", "counter"),
    ("taskq.jobs.attempt_failures", "taskq_jobs_attempt_failures_total", "counter"),
    ("taskq.jobs.abandoned", "taskq_jobs_abandoned_total", "counter"),
    ("taskq.jobs.timeouts", "taskq_jobs_timeouts_total", "counter"),
    (
        "taskq.worker.event_loop_lag_seconds",
        "taskq_worker_event_loop_lag_seconds",
        "histogram",
    ),  # ends in unit
    ("taskq.jobs.queue_wait_seconds", "taskq_jobs_queue_wait_seconds", "histogram"),  # ends in unit
    ("taskq.jobs.stranded", "taskq_jobs_stranded", "gauge"),
    ("taskq.queue.live_workers", "taskq_queue_live_workers", "gauge"),
    # The leader-sampled pause pair: the flag the TaskQQueueDepthHigh exclusion
    # reads and the age of the pause itself.
    ("taskq.queue.paused", "taskq_queue_paused", "gauge"),
    (
        "taskq.queue.paused_age_seconds",
        "taskq_queue_paused_age_seconds",
        "gauge",
    ),  # ends in unit word
    ("taskq.queue.depth_by_status", "taskq_queue_depth_by_status", "gauge"),
    ("taskq.jobs.retrying", "taskq_jobs_retrying", "gauge"),
    ("taskq.jobs.retry_headroom", "taskq_jobs_retry_headroom", "gauge"),
    (
        "taskq.jobs.scheduled_horizon_seconds",
        "taskq_jobs_scheduled_horizon_seconds",
        "gauge",
    ),  # ends in unit word
    ("taskq.jobs.cancel_pending", "taskq_jobs_cancel_pending", "gauge"),
    ("taskq.jobs.dead_letter_depth", "taskq_jobs_dead_letter_depth", "gauge"),
    (
        "taskq.jobs.dead_letter_oldest_age_seconds",
        "taskq_jobs_dead_letter_oldest_age_seconds",
        "gauge",
    ),  # ends in the unit word "seconds"
    (
        "taskq.jobs.dead_letter_classified",
        "taskq_jobs_dead_letter_classified_total",
        "counter",
    ),
    (
        "taskq.jobs.dead_letter_prune_backlog",
        "taskq_jobs_dead_letter_prune_backlog",
        "gauge",
    ),
    (
        "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds",
        "taskq_jobs_dead_letter_oldest_prune_eligible_age_seconds",
        "gauge",
    ),  # ends in the unit word "seconds"
    (
        "taskq.jobs.caller_page_deferrals",
        "taskq_jobs_caller_page_deferrals_total",
        "counter",
    ),
    (
        "taskq.heartbeat.lease_renewal_skipped",
        "taskq_heartbeat_lease_renewal_skipped_total",
        "counter",
    ),
    (
        "taskq.workflows.chain_barrier.settled",
        "taskq_workflows_chain_barrier_settled_total",
        "counter",
    ),
    (
        "taskq.workflows.chain_barriers_armed",
        "taskq_workflows_chain_barriers_armed",
        "gauge",
    ),
    (
        "taskq.workflows.oldest_armed_barrier_age_seconds",
        "taskq_workflows_oldest_armed_barrier_age_seconds",
        "gauge",
    ),
    ("taskq.ratelimit.bucket_tokens", "taskq_ratelimit_bucket_tokens", "gauge"),
    ("taskq.admin.sse.connections", "taskq_admin_sse_connections", "gauge"),
    ("taskq.admin.sse.rejections", "taskq_admin_sse_rejections_total", "counter"),
    ("taskq.admin.sse.listen_connections", "taskq_admin_sse_listen_connections", "gauge"),
    (
        "taskq.admin.sse.listen_degradations",
        "taskq_admin_sse_listen_degradations_total",
        "counter",
    ),
    ("taskq.jobs.cancels_actored", "taskq_jobs_cancels_actored_total", "counter"),
    (
        "taskq.worker.loop_stall_attributions",
        "taskq_worker_loop_stall_attributions_total",
        "counter",
    ),
    # The mvcc-horizon hygiene gauges (obs/_claim_health.py): the claim
    # query's latency percentiles and rate, and the degradation ratio the
    # TaskQClaimLatencyDegraded alert keys on.
    ("taskq.claim.latency_p50_seconds", "taskq_claim_latency_p50_seconds", "gauge"),
    ("taskq.claim.latency_p95_seconds", "taskq_claim_latency_p95_seconds", "gauge"),
    ("taskq.claim.latency_p99_seconds", "taskq_claim_latency_p99_seconds", "gauge"),
    ("taskq.claim.claims_per_second", "taskq_claim_claims_per_second", "gauge"),
    ("taskq.claim.degradation_ratio", "taskq_claim_degradation_ratio", "gauge"),
    # the typed node view's workflow-progress rollup gauge (obs/_otel.py's observable
    # gauge; the maintenance leader samples it). The name already ends in
    # the counter suffix "total" but the instrument is a gauge: the bridge
    # renders the bare name, and rules.yaml's TaskQWorkflowBlockedStuck
    # cites exactly that series (the registered-instrument pin in
    # test_rt_worker_rule_files builds its allowed set from this map — a
    # rule file may only cite series a real scrape serves).
    ("taskq.wf_progress_nodes_total", "taskq_wf_progress_nodes_total", "gauge"),
    # The run-coupled reservation hold split and its oldest-due age: the two
    # series that separate a fleet whose strict-exclusion seats are all
    # legitimately held from one whose reclaim is not landing.
    ("taskq.reservation.run_holds", "taskq_reservation_run_holds", "gauge"),
    (
        "taskq.reservation.oldest_reclaimable_run_hold_seconds",
        "taskq_reservation_oldest_reclaimable_run_hold_seconds",
        "gauge",
    ),  # ends in the unit word "seconds"
]

_RULES_YAML = (
    Path(__file__).parent.parent / "src" / "taskq" / "contrib" / "prometheus" / "rules.yaml"
)

_K8S_RULES_YAML = (
    Path(__file__).parent.parent
    / "src"
    / "taskq"
    / "contrib"
    / "kubernetes"
    / "prometheus_rule.yaml"
)

_EXPECTED_ALERT_NAMES = {
    "TaskQQueueDepthHigh",
    "TaskQHeartbeatMisses",
    "TaskQFailedJobRateHigh",
    "TaskQRetryRateHigh",
    "TaskQAbandonedJobs",
    "TaskQLeaseRenewalSkipsAtRisk",
    "TaskQLockExpiringSoon",
    "TaskQLeaderSplitBrainOrNoLeader",
    "TaskQDispatchLatencyHigh",
    "TaskQProgressPublishFailures",
    "TaskQCronScheduleDisabled",
    "TaskQScheduledBacklogGrowing",
    "TaskQPromotionStalled",
    "TaskQSweepTimeouts",
    "TaskQSweepUnexpectedErrors",
    "TaskQSweepDegraded",
    "TaskQLeaderLockContention",
    "TaskQRateLimitDependencyOutage",
    "TaskQCronLockContention",
    "TaskQCronBudgetDeferrals",
    "TaskQCronSkippedSlots",
    "TaskQRunningLeaseExpired",
    "TaskQQueueUnserved",
    "TaskQStrandedJobs",
    "TaskQClaimLatencyDegraded",
    "TaskQWorkflowBlockedStuck",
    "TaskQWorkflowChainBarrierStalled",
    "TaskQDeadLetterDepthHigh",
    "TaskQDeadLetterAgeHigh",
}


def _populate_all_instruments(meter: Any) -> None:
    """Record one observation for each instrument in _NAME_MAP.

    unit= values must match _otel.py so the bridge emits the correct Prometheus
    name (e.g. unit="s" causes the bridge to append _seconds to histogram names).
    """
    meter.create_counter("messaging.client.published.messages", unit="1").add(
        1, {"actor": "a", "queue": "q"}
    )
    meter.create_counter("messaging.client.consumed.messages", unit="1").add(
        1, {"actor": "a", "queue": "q", "outcome": "succeeded"}
    )
    meter.create_histogram("messaging.process.duration", unit="s").record(
        0.1, {"actor": "a", "queue": "q"}
    )
    meter.create_histogram("taskq.dispatch.duration", unit="s").record(0.01, {"queue": "q"})
    meter.create_observable_gauge(
        "taskq.queue.depth", unit="1", callbacks=[lambda _: [Observation(5, {"queue": "q"})]]
    )
    # The mvcc-horizon hygiene gauges (obs/_claim_health.py): unit="s"
    # for the latency percentiles (their names already end in the unit
    # word), unit="1" for the rate and the ratio.
    for _name in (
        "taskq.claim.latency_p50_seconds",
        "taskq.claim.latency_p95_seconds",
        "taskq.claim.latency_p99_seconds",
    ):
        meter.create_observable_gauge(
            _name, unit="s", callbacks=[lambda _: [Observation(0.01, {"queue": "q"})]]
        )
    meter.create_observable_gauge(
        "taskq.claim.claims_per_second",
        unit="1",
        callbacks=[lambda _: [Observation(3.0, {"queue": "q"})]],
    )
    meter.create_observable_gauge(
        "taskq.claim.degradation_ratio",
        unit="1",
        callbacks=[lambda _: [Observation(1.2, {"queue": "q"})]],
    )
    meter.create_histogram("taskq.lock.expires_in_seconds", unit="s").record(
        30.0, {"worker_id": "w1"}
    )
    meter.create_counter("taskq.heartbeat.misses", unit="1").add(1, {"worker_id": "w1"})
    meter.create_observable_gauge(
        "taskq.reservation.slots_used",
        unit="1",
        callbacks=[lambda _: [Observation(2, {"bucket": "b"})]],
    )
    meter.create_observable_gauge(
        "taskq.maintenance_leader.is_leader",
        unit="1",
        callbacks=[lambda _: [Observation(1, {"worker_id": "w1"})]],
    )
    meter.create_counter("taskq.cancellation.phase_transitions", unit="1").add(
        1, {"from_phase": "1", "to_phase": "2"}
    )
    meter.create_counter("taskq.error_reporter.failures", unit="1").add(
        1, {"reporter_type": "sentry"}
    )
    meter.create_counter("taskq.progress.publish_failures", unit="1").add(1)
    meter.create_counter("taskq.progress.flush_failures", unit="1").add(
        1, {"stage": "per_job", "error_type": "TimeoutError"}
    )
    meter.create_counter("taskq.ratelimit.refund_failures", unit="1").add(
        1, {"bucket": "b", "backend": "redis", "error_type": "ConnectionError"}
    )
    meter.create_counter("taskq.leader.election_attempts", unit="1").add(1, {"worker_id": "w1"})
    meter.create_counter("taskq.leader.election_failures", unit="1").add(1, {"worker_id": "w1"})
    meter.create_up_down_counter("taskq.cron.consecutive_failures", unit="1").add(1, {"actor": "a"})
    meter.create_observable_gauge(
        "taskq.cron.disabled_schedules", unit="1", callbacks=[lambda _: [Observation(0, {})]]
    )
    meter.create_observable_gauge(
        "taskq.cron.failure_disabled_schedules",
        unit="1",
        callbacks=[lambda _: [Observation(0, {})]],
    )
    meter.create_counter("taskq.pruned.jobs", unit="1").add(
        1, {"actor": "a", "status": "succeeded"}
    )
    meter.create_counter("taskq.maintenance_leader.sweep_timeouts", unit="1").add(
        1, {"sweep_name": "scheduled_to_pending"}
    )
    meter.create_counter("taskq.maintenance_leader.sweep_unexpected_errors", unit="1").add(
        1, {"sweep_name": "scheduled_to_pending"}
    )
    meter.create_observable_gauge(
        "taskq.maintenance_leader.sweep_last_success_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(1.0, {"sweep_name": "scheduled_to_pending"})]],
    )
    meter.create_observable_gauge(
        "taskq.maintenance_leader.sweep_batch_size",
        unit="1",
        callbacks=[lambda _: [Observation(100, {"sweep_name": "scheduled_to_pending"})]],
    )
    meter.create_observable_gauge(
        "taskq.maintenance_leader.sweep_batch_size_configured",
        unit="1",
        callbacks=[lambda _: [Observation(100, {"sweep_name": "scheduled_to_pending"})]],
    )
    meter.create_observable_gauge(
        "taskq.maintenance_leader.lease_expires_in_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(30.0)]],
    )
    meter.create_counter("taskq.leader.lock_contention", unit="1").add(1, {"lock": "maintenance"})
    meter.create_counter("taskq.cron.lock_contention", unit="1").add(1)
    meter.create_counter("taskq.cron.budget_deferrals", unit="1").add(1, {"actor": "a"})
    meter.create_counter("taskq.cron.skipped_slots", unit="1").add(1, {"actor": "a"})
    meter.create_observable_gauge(
        "taskq.cron.slots_behind", unit="1", callbacks=[lambda _: [Observation(3, {"actor": "a"})]]
    )
    meter.create_counter("taskq.schedule.bulk_drain_timeouts", unit="1").add(
        1, {"operation": "disable_schedules_for_actors"}
    )
    meter.create_observable_gauge(
        "taskq.queue.depth_by_status",
        unit="1",
        callbacks=[lambda _: [Observation(5, {"queue": "q", "status": "pending"})]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.retrying", unit="1", callbacks=[lambda _: [Observation(2, {"actor": "a"})]]
    )
    meter.create_observable_gauge(
        "taskq.jobs.retry_headroom",
        unit="1",
        callbacks=[lambda _: [Observation(1, {"actor": "a"})]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.scheduled_horizon_seconds", unit="s", callbacks=[lambda _: [Observation(60.0)]]
    )
    meter.create_observable_gauge(
        "taskq.jobs.cancel_pending", unit="1", callbacks=[lambda _: [Observation(1)]]
    )
    meter.create_observable_gauge(
        "taskq.jobs.dead_letter_depth", unit="1", callbacks=[lambda _: [Observation(7)]]
    )
    meter.create_observable_gauge(
        "taskq.jobs.dead_letter_oldest_age_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(120.0)]],
    )
    meter.create_counter("taskq.jobs.dead_letter_classified", unit="1").add(
        1, {"verdict": "prune_ready"}
    )
    meter.create_observable_gauge(
        "taskq.jobs.dead_letter_prune_backlog",
        unit="1",
        callbacks=[lambda _: [Observation(2, {"state": "ready"})]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(3600.0)]],
    )
    meter.create_counter("taskq.jobs.caller_page_deferrals", unit="{row}").add(1, {"actor": "a"})
    meter.create_counter("taskq.workflows.chain_barrier.settled", unit="1").add(
        1, {"outcome": "released", "seat": "reactive"}
    )
    meter.create_counter("taskq.heartbeat.lease_renewal_skipped", unit="{row}").add(
        2, {"at_risk": "true"}
    )
    meter.create_observable_gauge(
        "taskq.workflows.chain_barriers_armed",
        unit="{barrier}",
        callbacks=[lambda _: [Observation(2)]],
    )
    meter.create_observable_gauge(
        "taskq.workflows.oldest_armed_barrier_age_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(90.0)]],
    )
    meter.create_observable_gauge(
        "taskq.ratelimit.bucket_tokens",
        unit="1",
        callbacks=[lambda _: [Observation(4.5, {"bucket": "b", "kind": "token_bucket"})]],
    )
    meter.create_observable_gauge(
        "taskq.admin.sse.connections",
        unit="1",
        callbacks=[lambda _: [Observation(2, {"topic": "jobs", "surface": "admin"})]],
    )
    meter.create_counter("taskq.admin.sse.rejections", unit="1").add(
        1, {"topic": "jobs", "surface": "admin", "reason": "sse_cap"}
    )
    meter.create_observable_gauge(
        "taskq.admin.sse.listen_connections",
        unit="1",
        callbacks=[lambda _: [Observation(1, {"topic": "jobs"})]],
    )
    meter.create_counter("taskq.admin.sse.listen_degradations", unit="1").add(
        1, {"topic": "jobs", "reason": "listen_cap"}
    )
    meter.create_counter("taskq.jobs.cancels_actored", unit="1").add(1, {"actor": "a"})
    meter.create_observable_gauge(
        "taskq.jobs.by_status",
        unit="1",
        callbacks=[lambda _: [Observation(3, {"status": "scheduled"})]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.scheduled_count", unit="1", callbacks=[lambda _: [Observation(3)]]
    )
    meter.create_observable_gauge(
        "taskq.jobs.oldest_due_age_seconds", unit="s", callbacks=[lambda _: [Observation(0.0)]]
    )
    meter.create_observable_gauge(
        "taskq.jobs.oldest_pending_age_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(1.0, {"actor": "a", "queue": "q"})]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.running_lease_expired",
        unit="1",
        callbacks=[lambda _: [Observation(0)]],
    )
    meter.create_counter("taskq.enqueue.dedups", unit="1").add(
        1, {"dedup_reason": "idempotency_key"}
    )
    meter.create_counter("taskq.ratelimit.acquire_dependency_failures", unit="1").add(
        1, {"error_type": "ConnectionError"}
    )
    meter.create_counter("taskq.ratelimit.denials", unit="1").add(1, {"backend": "redis"})
    meter.create_counter("taskq.reservation.denials", unit="1").add(1, {"source": "reservation"})
    meter.create_counter("taskq.jobs.attempt_failures", unit="1").add(
        1, {"actor": "a", "error_type": "RuntimeError", "retryable": "true"}
    )
    meter.create_counter("taskq.jobs.abandoned", unit="1").add(1, {"actor": "a"})
    meter.create_counter("taskq.jobs.timeouts", unit="1").add(
        1, {"actor": "a", "kind": "start_to_close"}
    )
    meter.create_counter("taskq.worker.loop_stall_attributions", unit="1").add(
        1, {"actor": "a", "kind": "blocking_call"}
    )
    meter.create_histogram("taskq.worker.event_loop_lag_seconds", unit="s").record(0.001)
    meter.create_histogram("taskq.jobs.queue_wait_seconds", unit="s").record(
        0.5, {"actor": "a", "queue": "q"}
    )
    meter.create_observable_gauge(
        "taskq.jobs.stranded",
        unit="1",
        callbacks=[lambda _: [Observation(1, {"actor": "a", "reason": "unserved_queue"})]],
    )
    meter.create_observable_gauge(
        "taskq.queue.live_workers",
        unit="1",
        callbacks=[lambda _: [Observation(1, {"queue": "q"})]],
    )
    meter.create_observable_gauge(
        "taskq.queue.paused",
        unit="1",
        callbacks=[lambda _: [Observation(1, {"queue": "q"})]],
    )
    meter.create_observable_gauge(
        "taskq.queue.paused_age_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(600.0, {"queue": "q"})]],
    )
    meter.create_observable_gauge(
        "taskq.wf_progress_nodes_total",
        unit="1",
        callbacks=[lambda _: [Observation(3, {"workflow": "w", "state": "blocked"})]],
    )
    meter.create_observable_gauge(
        "taskq.reservation.run_holds",
        unit="1",
        callbacks=[lambda _: [Observation(2, {"state": "live"})]],
    )
    meter.create_observable_gauge(
        "taskq.reservation.oldest_reclaimable_run_hold_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(0.0)]],
    )


# ── rules.yaml parses correctly ────────────────────────────────────


def test_rules_yaml_parses_correctly() -> None:
    """rules.yaml has no YAML errors; single group; 29 rules with required fields."""
    assert _RULES_YAML.exists(), f"rules.yaml not found at {_RULES_YAML}"
    data = yaml.safe_load(_RULES_YAML.read_text())
    groups = data["groups"]
    assert len(groups) == 1
    rules = groups[0]["rules"]
    assert len(rules) == 29
    for rule in rules:
        assert "alert" in rule
        assert "expr" in rule
        assert "for" in rule
        assert rule.get("labels", {}).get("severity") in ("warning", "critical")
        assert "summary" in rule.get("annotations", {})


# ── rules.yaml has exactly the expected alerts ─────────────────────


def test_rules_yaml_contains_exactly_the_expected_alerts() -> None:
    """rules.yaml contains exactly 29 alerts with the names."""
    data = yaml.safe_load(_RULES_YAML.read_text())
    rules = data["groups"][0]["rules"]
    assert len(rules) == 29
    assert {r["alert"] for r in rules} == _EXPECTED_ALERT_NAMES


# ── the docs' rule citation is bound to the file ────────────────────


def test_docs_rule_citation_matches_rules_yaml() -> None:
    """The guides' rule-count citation is bound to rules.yaml itself.

    The existing pins above go red when rules.yaml drifts from the
    hard-coded count and name set - but those pins live on the FILE side:
    a rule deleted from rules.yaml with the tests updated in step left the
    guides' rule-count citation and its enumerated summary stale and
    nothing went red. This closes that asymmetry from the DOCS side: the
    claimed count and the length of the comma-separated enumeration in
    both guides must equal the file's actual rule count, so any change to
    rules.yaml that is not mirrored into the docs' citation fails here.
    """
    actual = len(yaml.safe_load(_RULES_YAML.read_text())["groups"][0]["rules"])
    citations = (
        (
            Path(__file__).parent.parent / "docs" / "guides" / "observability.md",
            re.compile(r":\s*(\d+) rules \(([^)]+)\)"),
        ),
        (
            Path(__file__).parent.parent / "docs" / "guides" / "ops.md",
            re.compile(r"\((\d+) rules: ([^)]+)\)"),
        ),
    )
    for page, pattern in citations:
        match = pattern.search(page.read_text(encoding="utf-8"))
        assert match, (
            f"{page.name} no longer carries the rules.yaml citation in the "
            "expected shape - if the citation moved or was rewritten, re-point "
            "this pin; do not unpin the docs' rule count"
        )
        claimed, enumeration = int(match.group(1)), match.group(2)
        named = len(" ".join(enumeration.split()).split(", "))
        detail = f"cites {claimed} rules naming {named}; rules.yaml ships {actual}"
        assert claimed == actual == named, f"{page.name} {detail} - update the citation"


# ── plain rules.yaml and k8s PrometheusRule stay in lockstep ────────


def _alerts_from_groups(groups: list[dict[str, Any]]) -> dict[str, tuple[str, str, str]]:
    """Extract alert name → (expr, for, severity) from one parsed ``groups`` list."""
    alerts: dict[str, tuple[str, str, str]] = {}
    for group in groups:
        for rule in group["rules"]:
            alerts[rule["alert"]] = (
                rule["expr"],
                rule["for"],
                rule["labels"]["severity"],
            )
    return alerts


def test_alert_rules_match_across_plain_and_k8s_files() -> None:
    """The plain rules.yaml and the k8s PrometheusRule carry identical alerts.

    The two files exist so the same rules can be shipped as a plain file or
    as a PrometheusRule CRD; editing one without the other silently diverges
    deployments. This pins the alert name SET and each alert's
    expr/for/severity across both files.
    """
    assert _RULES_YAML.exists(), f"rules.yaml not found at {_RULES_YAML}"
    assert _K8S_RULES_YAML.exists(), f"prometheus_rule.yaml not found at {_K8S_RULES_YAML}"
    plain = yaml.safe_load(_RULES_YAML.read_text())
    k8s = yaml.safe_load(_K8S_RULES_YAML.read_text())

    plain_alerts = _alerts_from_groups(plain["groups"])
    k8s_alerts = _alerts_from_groups(k8s["spec"]["groups"])

    assert set(plain_alerts) == set(k8s_alerts), (
        f"alert name sets differ between rule files: "
        f"plain-only={sorted(set(plain_alerts) - set(k8s_alerts))} "
        f"k8s-only={sorted(set(k8s_alerts) - set(plain_alerts))}"
    )
    for name, pinned in plain_alerts.items():
        assert k8s_alerts[name] == pinned, (
            f"alert {name!r} differs between rules.yaml and prometheus_rule.yaml: "
            f"plain={pinned!r} k8s={k8s_alerts[name]!r}"
        )


def test_dead_letter_depth_alert_fires_at_an_emittable_gauge_value() -> None:
    """``TaskQDeadLetterDepthHigh``'s threshold must be reachable on a
    SATURATED gauge, in both rule files.

    ``taskq_jobs_dead_letter_depth`` is a capped sample: it reads at most
    ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1`` (the sampler reads one row past the
    cap so saturation is distinguishable from exactly-at-cap). An alert
    threshold above that bound can never fire on a real backlog — the gauge
    saturates below it while the operator is paged by nothing, the precise
    "cap silently un-wires the alert" failure the +1 exists to avoid.
    """
    saturation = DEAD_LETTER_DEPTH_SAMPLE_CAP + 1
    for rules_path in (_RULES_YAML, _K8S_RULES_YAML):
        doc = yaml.safe_load(rules_path.read_text())
        groups = doc["groups"] if "groups" in doc else doc["spec"]["groups"]
        rules = [rule for group in groups for rule in group["rules"]]
        rule = next(r for r in rules if r.get("alert") == "TaskQDeadLetterDepthHigh")
        expr = " ".join(str(rule["expr"]).split())
        match = re.search(r"\btaskq_jobs_dead_letter_depth\s*>\s*([0-9.]+)$", expr)
        assert match, (
            f"{rules_path.name}: TaskQDeadLetterDepthHigh no longer reads the depth "
            f"gauge with a literal threshold: {expr!r}"
        )
        threshold = float(match.group(1))
        assert threshold < saturation, (
            f"{rules_path.name}: TaskQDeadLetterDepthHigh fires above {threshold:g}, "
            f"but the capped gauge can never emit more than {saturation} — a backlog "
            "at saturation would leave the alert silent"
        )


# ── metric name mapping correctness ────────────────────────────────


def test_metric_name_mapping(env: _PromEnv) -> None:
    """Each OTel instrument name maps to the expected Prometheus name."""
    _populate_all_instruments(env.meter())
    text = env.scrape()
    for _, prom_name, _kind in _NAME_MAP:
        assert prom_name in text, f"Expected Prometheus name {prom_name!r} not found in scrape"


# ── all metric names present with type and help ─────────


def test_all_metric_names_present(env: _PromEnv) -> None:
    """Every instrument in _NAME_MAP appears with # TYPE and # HELP comments."""
    _populate_all_instruments(env.meter())
    text = env.scrape()
    for _, prom_name, _kind in _NAME_MAP:
        assert f"# TYPE {prom_name}" in text, f"Missing # TYPE for {prom_name}"
        assert f"# HELP {prom_name}" in text, f"Missing # HELP for {prom_name}"


# ── outcome label, not status ─────────────────────────────────────


def test_outcome_label_not_status(env: _PromEnv) -> None:
    """messaging.client.consumed.messages uses outcome= not status=."""
    env.meter().create_counter("messaging.client.consumed.messages").add(
        1, {"actor": "a", "queue": "q", "outcome": "failed"}
    )
    text = env.scrape()
    assert 'outcome="failed"' in text
    assert "status=" not in text


# ── create_metrics_router adds GET /metrics ────────────────────────


def test_create_metrics_router_adds_metrics_route(env: _PromEnv) -> None:
    """Router exposes GET /jobs/health/metrics; 200; correct Content-Type."""
    _populate_all_instruments(env.meter())
    app = FastAPI()
    app.include_router(
        create_metrics_router(None, registry=env.registry),  # type: ignore[arg-type]
        prefix="/jobs/health",
    )
    client = TestClient(app)

    response = client.get("/jobs/health/metrics")  # pyright: ignore[reportUnknownVariableType]

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
    for _, prom_name, _kind in _NAME_MAP:
        assert prom_name in response.text, f"Missing {prom_name!r} in /metrics response"


# ── histogram bucket boundaries ────────────────────────────────────


def test_histogram_bucket_boundaries_process_duration() -> None:
    """messaging.process.duration respects bucket boundaries."""
    boundaries = [0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600]
    view = View(
        instrument_name="messaging.process.duration",
        aggregation=ExplicitBucketHistogramAggregation(boundaries),
    )
    e = _PromEnv(views=[view])
    try:
        e.meter().create_histogram("messaging.process.duration", unit="s").record(
            0.5, {"actor": "a", "queue": "q"}
        )
        text = e.scrape()
        for boundary in boundaries:
            # The bridge renders integer-valued boundaries without a decimal point.
            rendered = str(int(boundary)) if boundary == int(boundary) else str(boundary)
            assert f'le="{rendered}"' in text, f"Missing bucket le={rendered!r} in scrape"
    finally:
        e.shutdown()


# ── cardinality bounded response time ──────────────────────────────


@pytest.mark.slow  # perf sanity check, not correctness; relaxed scrape budget under load
def test_cardinality_scrape_under_50ms(env: _PromEnv) -> None:
    """Scraping 100 unique actors completes in a bounded time (relaxed to 500ms
    scrape budget to survive parallel-test load; the real oracle is that scrape
    succeeds and returns without unbounded growth)."""
    counter = env.meter().create_counter("messaging.client.published.messages")
    for i in range(100):
        counter.add(1, {"actor": f"actor_{i:03d}", "queue": "q"})

    t0 = time.perf_counter()
    env.scrape()
    elapsed_ms = (time.perf_counter() - t0) * 1000
    assert elapsed_ms < 500, f"Scrape took {elapsed_ms:.1f}ms, expected < 500ms"


# ── Promql name cross-check: rules.yaml bucket names match bridge output ─────


def test_rules_yaml_histogram_bucket_names_match_bridge(env: _PromEnv) -> None:
    """Verify every histogram_quantile expression in rules.yaml references a
    _bucket metric name that the bridge actually emits for the instruments."""
    import re

    _populate_all_instruments(env.meter())
    text = env.scrape()
    # Collect every metric family name that appears as a _bucket series.
    emitted_buckets = {
        m.group(1) for line in text.splitlines() if (m := re.match(r"^(\S+)_bucket\{", line))
    }

    data = yaml.safe_load(_RULES_YAML.read_text())
    for rule in data["groups"][0]["rules"]:
        expr = rule["expr"]
        # Extract all X_bucket references from histogram_quantile(... rate(X_bucket[...]))
        for bucket_name in re.findall(r"rate\((\S+_bucket)\[", expr):
            base = bucket_name.removesuffix("_bucket")
            assert base in set(emitted_buckets), (
                f"Rule {rule['alert']!r} references {bucket_name!r} "
                f"but the bridge emits: {sorted(emitted_buckets)}"
            )


# ── TaskQScheduledBacklogGrowing `and` joins mismatched labels ──


def _extract_and_operand_metric_names(expr: str) -> list[str]:
    """Pull the two bare metric-family names joined by a top-level ` and ` in a
    simple `<vector> and <vector>` PromQL expression (no `on`/`ignoring`)."""
    import re

    left, sep, right = expr.partition(" and ")
    assert sep, f"expected an unqualified ' and ' in expr: {expr!r}"
    # Each side looks like: deriv(name{...}[15m]) > 0   or   name > 300
    names = []
    for side in (left, right):
        m = re.search(r"([A-Za-z_:][A-Za-z0-9_:]*)\s*(?:\{|[<>=!]|$)", side.strip())
        assert m, f"could not find a metric name in and-operand: {side!r}"
        names.append(m.group(1))
    return names


def test_scheduled_backlog_growing_and_operands_have_compatible_labels(
    env: _PromEnv,
) -> None:
    """TaskQScheduledBacklogGrowing's `and` must join operands whose label
    sets are identical, or PromQL vector `and` (with no `on`/`ignoring`
    modifier) can never pair a result, regardless of how bad the real
    backlog stall is - a `status`-labeled series never matches a
    label-less one.

    The alert compares `taskq_jobs_oldest_due_age_seconds` (no labels;
    `_observe_oldest_due_age` in obs/_otel.py yields a bare `Observation`)
    against `taskq_jobs_scheduled_count` - the label-less twin of
    `taskq_jobs_by_status{status="scheduled"}` that `update_scheduled_
    count_cache` maintains in step with it specifically so this join has
    matching operands, rather than joining the `status`-labeled series
    directly.

    This test drives the real OTel->Prometheus bridge with the production
    gauge shapes, scrapes actual exposition text, and asserts the label
    sets on both sides of the `and` in the shipped rules.yaml expression
    are compatible (equal).
    """
    import re

    # Populate the gauges the way the real callbacks do: `by_status` is
    # per-status labeled; `scheduled_count` and `oldest_due_age_seconds`
    # are both emitted bare.
    meter = env.meter()
    meter.create_observable_gauge(
        "taskq.jobs.by_status",
        unit="1",
        callbacks=[lambda _: [Observation(7, {"status": "scheduled"})]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.scheduled_count",
        unit="1",
        callbacks=[lambda _: [Observation(7)]],
    )
    meter.create_observable_gauge(
        "taskq.jobs.oldest_due_age_seconds",
        unit="s",
        callbacks=[lambda _: [Observation(600.0)]],
    )
    text = env.scrape()

    data = yaml.safe_load(_RULES_YAML.read_text())
    rule = next(
        r for r in data["groups"][0]["rules"] if r.get("alert") == "TaskQScheduledBacklogGrowing"
    )
    left_name, right_name = _extract_and_operand_metric_names(rule["expr"])

    def _label_keys_for(metric_name: str) -> set[str]:
        for line in text.splitlines():
            if line.startswith(f"{metric_name}{{") or line.startswith(f"{metric_name} "):
                m = re.match(rf"^{re.escape(metric_name)}(\{{([^}}]*)\}})?", line)
                assert m
                labels_blob = m.group(2) or ""
                return {kv.split("=", 1)[0] for kv in labels_blob.split(",") if kv}
        raise AssertionError(f"metric {metric_name!r} not found in scrape output:\n{text}")

    left_labels = _label_keys_for(left_name)
    right_labels = _label_keys_for(right_name)

    assert left_labels == right_labels, (
        f"TaskQScheduledBacklogGrowing joins {left_name!r} (labels={left_labels}) "
        f"and {right_name!r} (labels={right_labels}) with an unqualified `and`; "
        "PromQL vector `and` requires identical label sets to pair series, so "
        "with these mismatched label sets the alert can never fire."
    )


def _eval_scheduled_backlog_growing_expr(
    oldest_due_age_seconds: list[float],
    scheduled_count: list[float],
    *,
    step_seconds: int = 60,
    offset_seconds: int = 300,
    age_threshold_seconds: float = 300.0,
) -> list[bool]:
    """Evaluate `TaskQScheduledBacklogGrowing`'s exact shipped expression --
    ``taskq_jobs_oldest_due_age_seconds > 300 and
    (taskq_jobs_scheduled_count > (taskq_jobs_scheduled_count offset 5m)
    or changes(taskq_jobs_scheduled_count[5m]) == 0)`` -- over two
    same-length, evenly-spaced synthetic series, mirroring PromQL
    `and`/`or`/`offset`/range-selector semantics without requiring
    promtool or a live Prometheus.

    Returns, for each timestamp, whether the (pre-`for:`) instant condition
    holds. This does not model the rule's `for: 5m` hold requirement --
    callers reason about the raw instant series.
    """
    n = len(oldest_due_age_seconds)
    assert len(scheduled_count) == n
    offset_steps = offset_seconds // step_seconds
    results = []
    for i in range(n):
        age_ok = oldest_due_age_seconds[i] > age_threshold_seconds
        j = i - offset_steps
        # Promql offset: no sample at/ before series start -> operand
        # missing -> that arm produces no result for this timestamp.
        growing = j >= 0 and scheduled_count[i] > scheduled_count[j]
        # changes(count[5m]) == 0: every sample in the (t-5m, t] window
        # carries the same value -- the count never moved. The window is
        # clamped at series start, where fewer samples say the same thing.
        window = scheduled_count[max(0, j + 1) : i + 1]
        stalled = len(set(window)) == 1
        results.append(age_ok and (growing or stalled))
    return results


def test_scheduled_backlog_growing_silent_on_healthy_draining_straggler() -> None:
    """A steadily DRAINING backlog whose single oldest-due job just hasn't
    had its turn yet must not trip the alert, even once that job's age
    clears the 300s threshold and keeps climbing.

    This is the exact false-positive shape the fix's own description calls
    out for the *old* self-join expression. It must not regress.
    """
    # Age climbs past 300s and keeps climbing (one straggler, still not
    # promoted); count falls monotonically the whole time (everything
    # behind the straggler is draining normally).
    age = [0, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 600, 600, 600, 600, 600, 600]
    count = [50, 48, 46, 44, 42, 40, 38, 36, 34, 32, 30, 28, 26, 24, 22, 20, 18]
    results = _eval_scheduled_backlog_growing_expr(age, count)
    assert not any(results), (
        "TaskQScheduledBacklogGrowing's instant condition fired on a healthy "
        f"draining backlog (per-step results={results}); a falling scheduled "
        "count must never satisfy the growth predicate regardless of how old "
        "the current straggler is."
    )


def test_scheduled_backlog_growing_fires_on_genuine_growth() -> None:
    """A genuinely growing backlog -- count rising while the oldest due job
    also ages past the threshold -- must satisfy the instant condition."""
    age = [0, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 600, 600, 600, 600, 600, 600]
    count = [10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42]
    results = _eval_scheduled_backlog_growing_expr(age, count)
    assert any(results), (
        "TaskQScheduledBacklogGrowing's instant condition never fired on a "
        f"genuinely growing backlog (per-step results={results})."
    )


def test_scheduled_backlog_growing_silent_on_stalled_plateau() -> None:
    """A promotion stall where the scheduled count plateaus (nothing
    drains, nothing new arrives net) rather than rising is a genuine
    promotion-stall shape -- the oldest-due job's age climbs past the
    threshold and keeps climbing forever. The growth arm
    (``count > count offset 5m``, strictly GREATER than 5 minutes ago) is
    never satisfied by a flat plateau, so the stall arm must catch it:
    ``changes(count[5m]) == 0`` holds whenever the count has not moved at
    all across the window, which with a due job aging past the threshold
    means promotion has stopped and arrivals are absent or throttled -- a
    real stall, not a healthy steady state. This pins that the alert fires
    in that case."""
    age = [0, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 600, 600, 600, 600, 600, 600]
    count = [30] * len(age)
    results = _eval_scheduled_backlog_growing_expr(age, count)
    assert any(results), (
        "TaskQScheduledBacklogGrowing never fires on a stalled plateau "
        f"(count flat, age climbing past threshold; per-step results={results}) "
        "-- promotion has stopped completely but the alert stays silent because "
        "a flat count never satisfies 'count > count 5m ago'."
    )


# ── ImportError without [prometheus] extra ─────────────────


def test_import_error_without_prometheus_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    """Importing contrib.prometheus without the extra raises ImportError."""
    saved: dict[str, ModuleType] = {}
    to_remove = [k for k in sys.modules if "taskq.contrib.prometheus" in k]
    for key in to_remove:
        saved[key] = sys.modules.pop(key)

    original_import = __builtins__.__import__ if hasattr(__builtins__, "__import__") else __import__  # type: ignore[union-attr]

    def _fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "opentelemetry.exporter.prometheus":
            raise ImportError("mocked: no module named opentelemetry.exporter.prometheus")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr("builtins.__import__", _fake_import)

    try:
        with pytest.raises(ImportError, match="taskq\\[prometheus\\]"):
            importlib.import_module("taskq.contrib.prometheus")
    finally:
        for key, mod in saved.items():
            sys.modules[key] = mod
