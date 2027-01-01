# Observability

TaskQ emits OpenTelemetry traces, metrics, and structured logs. This guide
covers setup, the span and metric names you will see, the log events worth
alerting on, and how to scrape a fleet.

The alert rules that use these series ship in
[`src/taskq/contrib/prometheus/rules.yaml`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/src/taskq/contrib/prometheus/rules.yaml).
Their response procedures are in [Runbooks](runbooks.md).

## OpenTelemetry setup

Install the extra you need:

```bash
pip install 'taskq-py[otel]'         # OTLP exporter
pip install 'taskq-py[prometheus]'   # Prometheus pull reader
```

OTLP through a collector:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
export OTEL_SERVICE_NAME=taskq-worker
export OTEL_RESOURCE_ATTRIBUTES=deployment.environment=production
taskq worker --actors myapp.actors:registry
```

The worker installs the SDK providers at startup by calling
`taskq.obs.configure_exporters(settings)` and logs
`otel-exporter-configured traces=otlp metrics=otlp source=env`. Embedded
callers that run outside the CLI worker can call
`taskq.obs.configure_exporters(settings)` directly during process startup.

For a vendor SDK such as Azure Monitor, configure it inside the worker process
before the worker starts. The worker then logs `otel-exporter-preconfigured`
and leaves the provider alone. A connection string on the container does
nothing by itself.

Standard `OTEL_*` variables set without the extra export nothing. The worker
logs `otel-exporter-unavailable` and names the extra.

TaskQ uses instrumentation name `taskq` and OTel messaging semantic
conventions, so dashboards built against the spec work without renaming.

Set `TASKQ_OTEL_ENABLED=false` to disable instrumentation. Safety-critical
instruments still record, as noted below.

### Verify the export path

Send one job, then check the collector for:

- an `enqueue <actor>` producer span,
- a `process <actor>` consumer span linked to it,
- a `taskq_dispatch_duration_seconds` series,
- a `taskq_jobs_by_status` gauge.

If the spans arrive but metrics do not, check the metrics exporter settings.
If neither arrives, check the startup log line before anything else.

## Traces

A job produces four spans:

```text
enqueue <actor>          PRODUCER
  └── process <actor>    CONSUMER, linked to the producer
        └── attempt.<N>  INTERNAL
```

A fifth span, `dispatch`, wraps each batch claim query. Workflow runs add
`run <workflow>` and `step <step_key>` spans.

### Enqueue span

`enqueue <actor>` carries:

| Attribute | Value |
|---|---|
| `messaging.system` | `taskq` |
| `messaging.destination.name` | queue |
| `messaging.operation.type` | `publish` |
| `messaging.message.id` | job UUID |
| `taskq.actor` | actor name |
| `taskq.identity_key` | identity key or empty |

The trace and span IDs are stored on the job row.

### Consumer span

`process <actor>` starts a new root trace and carries a span link to the
enqueue span. In backends that group by `operation_Id`, enqueue and execution
therefore appear as two traces joined by the link. The stored trace and span
IDs are validated; a malformed pair is skipped and the span is still created.

Attributes include `messaging.operation.type=process`,
`messaging.consumer.group.name` (from `TASKQ_WORKER_GROUP`), `taskq.actor`,
`taskq.attempt`, `taskq.identity_key`, and `taskq.batch_id`.

Lifecycle events appear as span events: `lifecycle.running`,
`lifecycle.succeeded`, `lifecycle.cancelled`, `lifecycle.scheduled`, and
`lifecycle.failed`. The span status is `OK` on success, `ERROR` on failure or
cancellation.

### Access the span inside an actor

```python no-exec - fragment, Payload and Result are your types
from taskq import actor
from taskq.context import JobContext


@actor
async def my_actor(payload: Payload, ctx: JobContext[Payload]) -> Result:
    span = ctx.span
    if span is not None:
        span.set_attribute("custom.key", "value")
    ...
```

`ctx.span` is `None` when OTel is disabled.

## Metrics

### Where to scrape

Metrics are per-process. A scrape shows what that process recorded.

- **Worker processes** carry the job plane: dispatch, consumption, queue
  depth, per-actor backlog, stranded jobs, sweep health, leases, and cron.
  Point Prometheus at every worker's `TASKQ_METRICS_PORT`.
- **The admin process** carries only its own activity and the admin SSE
  gauges. Its `/jobs/health/metrics` route does not carry the leader-sampled
  job gauges.

A scrape of one pod says nothing about another. Scrape every worker.

### Prometheus from a worker

```bash
pip install 'taskq-py[prometheus]'
TASKQ_METRICS_PORT=9464 taskq worker --actors myapp.actors:registry
# scrape http://<pod>:9464/metrics
```

The startup line reads `otel-exporter-configured metrics=prometheus
prometheus_port=9464`. With OTLP set as well, both exporters share one
provider.

### Prometheus from the admin process

```bash
pip install 'taskq-py[prometheus]'
taskq ui serve
# scrape http://<host>:<port>/jobs/health/metrics
```

Mounting the route also installs a Prometheus reader when no provider exists,
and logs `prometheus-metrics-provider-wired`. If you install your own provider,
it must include a `PrometheusMetricReader` bound to the registry the endpoint
scrapes. Otherwise the route stays mounted, serves no `taskq_*` series, and
logs `prometheus-metrics-reader-missing`.

```python no-exec - excerpt, run before the worker or UI serves traffic
from opentelemetry import metrics
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.sdk.metrics import MeterProvider

reader = PrometheusMetricReader()
metrics.set_meter_provider(MeterProvider(metric_readers=[reader]))
```

With `TASKQ_OTEL_ENABLED=false`, the mount logs
`prometheus-metrics-otel-disabled`.

In a workgroup, ambient `TASKQ_METRICS_PORT` is ignored on children. Set
`[[workers]].metrics_port` per child or use OTLP push.

### Job and queue metrics

| Metric | Type | Reads |
|---|---|---|
| `taskq_jobs_by_status` | gauge | job counts by status, sampled by the leader |
| `taskq_jobs_scheduled_count` | gauge | label-free scheduled count |
| `taskq_jobs_oldest_pending_age_seconds` | gauge | head-of-line age by actor and queue |
| `taskq_jobs_oldest_due_age_seconds` | gauge | how long the oldest due scheduled job has waited |
| `taskq_jobs_oldest_running_age_seconds` | gauge | an attempt older than the actor's normal runtime |
| `taskq_jobs_actor_backlog` | gauge | pending rows per actor and queue, capped at 1000 per pair |
| `taskq_jobs_queue_wait_seconds` | histogram | due-to-claim wait for dispatched jobs |
| `taskq_jobs_stranded` | gauge | jobs that cannot progress, by actor and reason |
| `taskq_queue_depth` | gauge | pending plus scheduled per queue |
| `taskq_queue_depth_by_status` | gauge | depth by queue and status |
| `taskq_queue_live_workers` | gauge | live workers subscribed per queue |
| `taskq_queue_paused` / `taskq_queue_paused_age_seconds` | gauge | pause state and hold age |
| `taskq_queue_partition_held_slots` / `_active_count` / `_saturated_count` | gauge | round-robin partition load |
| `taskq_jobs_retrying` / `taskq_jobs_retry_headroom` | gauge | retrying rows and remaining attempts |
| `taskq_jobs_cancel_pending` | gauge | cancels waiting on a worker |
| `taskq_jobs_running` | gauge | running rows by actor |

Live queue labels on `taskq_queue_depth`, `taskq_queue_depth_by_status`,
`taskq_jobs_actor_backlog`, and `taskq_jobs_oldest_pending_age_seconds` use the
effective routing queue for pending and scheduled rows: durable `queue_override`
first, then the actor's stored assignment for an unpinned re-pended row, then
the placement label. Wait metrics keep the recorded `jobs.queue` placement
label; failure metrics count terminal outcomes without regrouping them by
queue; running gauges are labeled per actor (the actor holds the slot), never
by queue.

### Dispatch and consumption

| Metric | Type | Reads |
|---|---|---|
| `taskq_dispatch_duration_seconds` | histogram | claim round duration |
| `taskq_dispatch_failures_total` | counter | failed claim rounds |
| `messaging_client_published_messages_total` | counter | enqueues |
| `messaging_client_consumed_messages_total` | counter | attempts by outcome |
| `messaging_process_duration_seconds` | histogram | actor runtime |
| `taskq_jobs_attempt_failures_total` | counter | failures by actor, class, and retryable |
| `taskq_jobs_timeouts_total` | counter | start-to-close and schedule-to-close hits |
| `taskq_jobs_abandoned_total` | counter | actors that ignored cancellation |
| `taskq_enqueue_dedups_total` | counter | idempotency and unique-for dedups |
| `taskq_backpressure_errors_total` | counter | `max_pending` and lock-timeout refusals |

### Leases and heartbeats

| Metric | Type | Reads |
|---|---|---|
| `taskq_worker_active_jobs` / `taskq_worker_max_concurrency` | gauge | slot utilisation per process |
| `taskq_heartbeat_misses_total` | counter | failed heartbeat ticks |
| `taskq_heartbeat_lease_renewal_skipped_total` | counter | beats that skipped rows, by `at_risk` |
| `taskq_lock_expires_in_seconds` | histogram | lease remaining at renewal |
| `taskq_jobs_running_lease_expired` | gauge | zombie running rows |
| `taskq_jobs_caller_page_deferrals_total` | counter | reclaim deferrals for caller-held rows |
| `taskq_jobs_reclaimed_total` | counter | reclaimed rows by disposition |
| `taskq_worker_event_loop_lag_seconds` | histogram | loop scheduling delay |
| `taskq_worker_loop_stall_attributions_total` | counter | stalls by actor and kind |
| `taskq_worker_loop_unexpected_errors_total` | counter | a loop's backstop caught an error, by loop |

### Leader and sweeps

| Metric | Type | Reads |
|---|---|---|
| `taskq_maintenance_leader_is_leader` | gauge | 1 on the leader |
| `taskq_maintenance_leader_lease_expires_in_seconds` | gauge | lease remaining |
| `taskq_maintenance_leader_sweep_last_success_seconds` | gauge | per-sweep freshness |
| `taskq_maintenance_leader_sweep_timeouts_total` | counter | aborted batches and failed sampler reads |
| `taskq_maintenance_leader_sweep_unexpected_errors_total` | counter | prune-family faults |
| `taskq_maintenance_leader_sweep_batch_size` / `_configured` | gauge | latched reduced tier |
| `taskq_leader_lock_contention_total` | counter | election and sweep lock contention |
| `taskq_leader_election_attempts_total` / `_failures_total` | counter | election activity |
| `taskq_pruned_jobs_total` | counter | pruned rows |
| `taskq_archived_jobs_total` | counter | archived rows |

### Cron

| Metric | Type | Reads |
|---|---|---|
| `taskq_cron_disabled_schedules` | gauge | all disabled schedules |
| `taskq_cron_failure_disabled_schedules` | gauge | failure-count auto-disables |
| `taskq_cron_consecutive_failures` | gauge | strikes per schedule |
| `taskq_cron_lock_contention_total` | counter | ticks that could not take the lock |
| `taskq_cron_budget_deferrals_total` | counter | fires deferred by the tick budget |
| `taskq_cron_skipped_slots_total` | counter | dropped fire slots |
| `taskq_cron_slots_behind` | gauge | fire units behind |
| `taskq_cron_fired_to_paused_queue_total` | counter | cron producers feeding a paused queue |
| `taskq_cron_overlap_suppressions_total` | counter | fires suppressed while the same schedule had an active job, by actor |

An `overlap="skip"` suppression is an intentional healthy skip, not a failure:
a committed tick emits the `cron-overlap-suppressed` INFO event
(with `schedule_id`, `blocking_job_id`, and skipped-slot accounting) and
increments `taskq_cron_overlap_suppressions_total{actor}`. No default alert
rule ships for it; a sustained rate means the schedule's work outlasts its
period, and `last_fired_at` on the schedules page stops advancing. See
[Cron overlap suppression](cron.md#cron-overlap-suppression).

### Rate limits and reservations

| Metric | Type | Reads |
|---|---|---|
| `taskq_ratelimit_denials_total` | counter | limiter denials |
| `taskq_ratelimit_bucket_tokens` | gauge | bucket headroom by bucket and kind |
| `taskq_ratelimit_acquire_dependency_failures_total` | counter | store failures during acquire |
| `taskq_ratelimit_refund_failures_total` | counter | refund failures |
| `taskq_reservation_denials_total` | counter | admission denials by source |
| `taskq_reservation_slots_used` | gauge | leased slots per bucket |
| `taskq_reservation_run_holds` | gauge | held runs |
| `taskq_queue_partition_denials_total` | counter | partition denials |

### Dead letters, workflows, and progress

| Metric | Type | Reads |
|---|---|---|
| `taskq_jobs_dead_letter_depth` | gauge | open episodes, capped at 1001 |
| `taskq_jobs_dead_letter_oldest_age_seconds` | gauge | oldest open episode |
| `taskq_jobs_dead_letter_classified_total` | counter | legacy redriven episodes whose hot-source verdict the prune resolves, by verdict (`prune_ready`, `retained`) |
| `taskq_jobs_dead_letter_prune_backlog` | gauge | aged closed episodes the prune owes, by state (`ready`, `unverified`), capped sample |
| `taskq_jobs_dead_letter_oldest_prune_eligible_age_seconds` | gauge | age of the oldest prune-eligible episode |
| `taskq_wf_progress_nodes_total` | gauge | workflow node states by declared workflow |
| `taskq_workflows_chain_barriers_armed` | gauge | chain barriers still waiting on work |
| `taskq_workflows_oldest_armed_barrier_age_seconds` | gauge | age of the oldest waiting barrier |
| `taskq_workflow_fork_duration_seconds` | histogram | fork lifecycle duration from one `finally` covering pre-write reads, lock-free idempotent adoptions, validation/budget refusals, and the write transaction (`taskq.workflow.fork.duration_seconds`), labeled by `outcome`: `created`, `replayed`, `timeout`, or `error`, so failure and replay paths are visible, not only fresh creations |
| `taskq_workflow_fork_timeouts_total` | counter | fork phases that exceeded a bound (`taskq.workflow.fork.timeouts`), labeled by `reason`: `statement_timeout` (per-statement ceiling, server- or client-side), `lock_timeout` (bounded row-lock wait lost its race), or `deadline` (the phase's outer deadline) |
| `taskq_progress_publish_failures_total` | counter | failed Redis publishes by channel |
| `taskq_progress_flush_failures_total` | counter | failed progress flushes to Postgres (`taskq.progress.flush_failures`), labeled by `stage` and `error_type`: `stage="per_job"` (one job's flush update failed), `stage="batch"` (one bounded row-batch's statement failed inside a flush tick, losing every job in that batch this tick), `stage="pool"` (no Postgres connection could be obtained outside tick expiry: the pool getter failed, or a checkout failed or timed out before the tick deadline), `stage="tick"` (the whole flush tick exceeded its deadline, cancelling the tick and counting every remaining dirty job not already flushed or recorded under another stage; those buffers wait for the next tick), and `stage="workflow_node"` (a workflow node's `ProgressEmitter` flush or close wait/drain failed, losing that node's buffered progress). Every stage uses one strictly summable unit: one lost job flush attempt, so a failed batch statement, pool checkout, or timed-out tick adds one per affected job with no double-counting across stages. Keeping the stages distinct lets alert rules separate pool-wide outages and stalled ticks from single-job, batch, or workflow-node losses. |
| `taskq_admin_sse_connections` | gauge | admin SSE connections by topic |
| `taskq_admin_sse_rejections_total` | counter | refused SSE connections by reason |
| `taskq_admin_sse_listen_connections` | gauge | dedicated LISTEN connections |
| `taskq_admin_sse_listen_degradations_total` | counter | LISTEN degrade events |
| `taskq_error_reporter_failures_total` | counter | `ErrorReporter` failures |
| `taskq_decision_persist_failures_total` | counter | best-effort decision persistence failures (`taskq.decision.persist_failures`), labeled by `error_type` |

### Cardinality

Metric dimensions are bounded. Cron actors are capped, workflow names collapse
unregistered values into `_other_`, queue series are capped at 100 queue
labels, and actor backlog is capped at 1000 rows per actor and queue. Do not
add unbounded labels to your own instruments.

### Percentiles

Prometheus histograms expose `_bucket`, `_sum`, and `_count`. Compute
percentiles with `histogram_quantile` over a rate:

```promql
histogram_quantile(0.99, rate(taskq_dispatch_duration_seconds_bucket[5m]))
```

Do not average percentiles across queues. A p95 is not additive.

### Ready-made alert rules

Import the shipped rules instead of writing them from scratch:

- `src/taskq/contrib/prometheus/rules.yaml` for a plain Prometheus server.
- `src/taskq/contrib/kubernetes/prometheus_rule.yaml` for a PrometheusRule CRD.

The rules cover queue depth, scheduled backlog growth, promotion stalls, sweep
health, dispatch latency, claim-latency degradation, leader election and lock
contention, rate-limit dependency outage, progress failures, cron lock and
budget issues, skipped slots, disabled schedules, lease expiry, retry and
failure rates, abandoned jobs, heartbeat misses, lock TTL, unserved queues,
stranded jobs, workflow blocked nodes, chain barriers, and dead-letter depth
and age.

Importing them is not enough. Scrape the worker pods, because the rules read
worker-side series the admin process does not carry.

## Structured logging

`TASKQ_LOG_FORMAT=json` (the default) emits one JSON object per event.
`console` renders key-value lines for local development.

| Setting | Default | Effect |
|---|---|---|
| `TASKQ_LOG_LEVEL` | `INFO` | logger level |
| `TASKQ_LOG_EVENTS_LEVEL` | `info` | operational event stream: `info`, `warning`, `off`, `debug` |
| `TASKQ_LOG_FORMAT` | `json` | renderer |

`TASKQ_LOG_EVENTS_LEVEL=warning` keeps warnings and errors and drops routine
info events. `off` drops the event stream entirely. `debug` adds the debug
events.

Every line carries the job and worker context when it applies (`job_id`,
`actor`, `queue`, `worker_id`, `trace_id`). The `state_change` event carries
`from_state` and `to_state`.

### Decision events

Workflow steps and actors record durable decision rows in `job_events`
(`kind='decision'`) rather than log lines. Read them through the event feed,
`RunReviewer.list_decisions`/`get_trace`, or the run and job pages. The engine
also records best-effort post-commit transition decisions: `route.selected`,
`route.rejected`, `exit.selected`, `step.skipped`, `loop.completed`,
`cache.hit`, and `run.forked`.

`run.forked` lands on the new forked run's root row with `outcome='forked'` and
data naming `source_run_id`, `overridden_steps`, `from_steps`, `seeded_steps`,
`pending_steps`, and `input_replaced`. The fork is already durable when this
write runs; a persistence failure logs the classified warning
`decision-persist-failed`, increments `taskq_decision_persist_failures_total`,
and leaves the root's `metadata.wf_fork` (and the `admin_audit` row when a
principal was supplied) as the authoritative record. The full decision-event
contract is summarized in the
[Run review, decisions, and actor lineage guide](run-review-and-lineage.md).

### Events worth alerting on

| Event | Level | Meaning |
|---|---|---|
| `heartbeat-tick-failure` | warning | a heartbeat tick failed; the worker isolates after `TASKQ_MAX_HEARTBEAT_FAILURES` |
| `heartbeat-lease-renewal-skipped` | warning | a beat could not renew rows that will expire before the next beat |
| `terminal-write-retry` | warning | a terminal write hit an infrastructure error and is retrying |
| `timescale-ddl-deadlock-retry` | warning | a hypertable DDL statement hit a PostgreSQL deadlock (`40P01`) and is retrying; carries `operation`, `schema`, `table`, `attempt`, `max_attempts`, `backoff_seconds`, and `detail` when the server supplies it |
| `terminal-write-ack-lost-recovered` | warning | a committed outcome was confirmed after a lost acknowledgement |
| `terminal-write-failed` | error | no committed outcome was confirmed; lease reclaim owns the row |
| `pool-conn-dead-on-acquire` | warning | the pool handed out a connection the server had killed |
| `pool-release-failed` | warning | a connection release failed or timed out |
| `progress-flush-tick-timeout` | error | the background progress flush tick overran its deadline (a hung pool or statement); carries `dirty_jobs` and `unflushed_jobs`, and the unflushed buffers are retried on the next tick |
| `worker-registration-restored` | warning | a live worker's row was reaped and restored |
| `event-loop-stall-attributed` | warning | the watcher attributed a stall to an actor |
| `queue-cap-refresh-applied` | info | a queue cap change reached the worker |
| `queue-partition-denied` | info | a tenant partition was at its cap |
| `actor-queue-move-aborted` | error | an actor queue move aborted after its preflight; carries `actor`, `from_queue`, `to_queue`, `jobs_moved` (rows this call committed onto the target), `drain_batches` (drain batches this call committed), `queues_row_carried` (whether the target inherited the source queue's configuration because it had no row), and `error_class`; any committed rows or carried queue row stay durable and a re-run continues from that progress |
| `actor-queue-move-advisory-unlock-failed` | warning | a held session move lock release timed out, could not be confirmed, errored, or reported not held; carries `actor`, `lock_name`, `reason`, `outcome`, `backend_pid`, `error_type`, `error`, and `conn_closed`; the connection is closed when the lock cannot be confirmed released |
| `queue-purge-refused-move-in-flight` | info | a deregistration with queue purging refused its purge piece because an actor queue move onto that queue holds its move slot; carries `actor` and `queue` |
| `queue-overrides-retarget-aborted` | error | an override retarget run aborted after committed batches; carries `from_queue`, `to_queue`, `cleared`, `taken`, `retargeted`, `batches`, and `error_class`, and a re-run continues from durable progress |
| `prune-failed` / `archive-expiry-failed` | error | a prune-family batch aborted |
| `prune-drain-cut-shutdown` / `archive-expiry-drain-cut-shutdown` | info | a leader drain stopped on a shutdown signal, either the graceful shutdown start (rolling deploys and self-isolation arm it first) or the final worker-wide shutdown; the cut can land between batches or just after the final batch before the completion fence; the day is left unstamped and no retry is armed |
| `prune-drain-cut-demotion` / `archive-expiry-drain-cut-demotion` | warning | a leader drain stopped on demotion outside a shutdown; the day is left unstamped and the intra-day retry ladder is armed |
| `prune-drain-arm-capped` | warning | one prune status/actor arm hit its per-arm attempt cap with candidates still pending; carries `kind`, `schema`, `status`, `actor`, `attempts`, `candidates`, `written`, and `skipped`. The day is left unstamped and the retry ladder is armed |
| `prune-drain-capped` | warning | the prune drain stopped at its cap with work pending; carries `kind`, `worker_id`, `deleted_so_far`, and `retry_in_secs`. The day is left unstamped and the intra-day retry ladder is armed |
| `archive-expiry-batch-capped` | warning | the parent-expiry drain hit its attempt cap with expired rows still present; carries `kind`, `schema`, `attempts`, and `deleted_so_far`. The day is left unstamped and the retry ladder is armed |
| `archive-expiry-drain-capped` | warning | the archive-expiry drain stopped at its cap with work pending; carries `kind`, `worker_id`, `deleted_so_far`, and `retry_in_secs`. The day is left unstamped and the intra-day retry ladder is armed |
| `leader-sweep-tick-timeout` | warning | the `leader.sweep` tick exceeded its whole-tick deadline; carries `kind`, `worker_id`, `sweep_name`, `tick_budget`, and `error`. The tick is bounded degradation and the next tick retries |
| `archive-orphan-cleanup-capped` | warning | the automatic orphan-attempt cleanup stopped at its per-run slice cap with keys remaining; carries `kind`, `schema`, `attempts`, and `deleted_attempts`. The cursor advances and resumes on the next run; the parent-expiry day latch is unaffected |
| `archive-orphan-policy-probe-ambiguous` | warning | the retention-policy probe for `job_attempts_archive` was ambiguous, so the automatic orphan phase was skipped for this run with zero deletes and an unchanged cursor; carries `kind`, `schema`, `table`, and `reason` |
| `archive-orphans-cleaned` | info | an orphan-cleanup drain completed or reported its outcome; carries `kind` (`archive_orphan_cleanup` for the standalone helper, `archive_expiry` for the automatic phase), `schema`, `deleted_attempts`, `attempts`, and `reached_end` (the automatic phase logs it only when it deleted rows) |
| `archive-orphan-cleanup-incomplete` | info | an orphan-cleanup drain stopped at `drain_gate` before finishing; carries `kind`, `schema`, `attempts`, `deleted_attempts`, and `reason` (`drain_gate`). Committed slices keep the cursor; in the automatic phase the interrupted attempt also leaves the archive-expiry day incomplete |
| `batch-prune-aborted` | warning | the batch cleanup aborted; `rows` and `duration_ms` record its committed partial progress |
| `batch-prune-failed` | warning | a transient batch-cleanup failure left the day unfinished; bounded retry is armed |
| `batch-prune-unavailable` | warning | the batch cleanup is not available in this deployment (no batch lane, or the batch tables are not migrated yet); the day's job prune still completed |
| `workflow-cancel-terminal-failed` | warning | the engine could not finish a cancelled node |
| `ratelimit-rollback-failure` | error | a limiter handle could not be released |
| `ratelimit-cancel-inflight-error` | warning | a cancelled acquire ended with a store error |
| `decision-persist-failed` | warning | best-effort decision persistence failed, including engine events such as `run.forked`; bumped alongside `taskq_decision_persist_failures_total` |
| `decision-attempt-limit-exceeded` | warning | an actor or step attempt hit the 64-decision per-attempt cap (logged once per attempt) |
| `decision-dropped-no-sink` | debug | `record_decision` ran on a context with no decision sink wired (logged once per attempt) |
| `runs-router-no-auth` | warning | `taskq.web.runs.create_router` was mounted without `auth_dependency`; covers review, fork, diff, and job lineage routes |
| `runs-authorization-timeout` | warning | a runs-router authorization hook on a run, fork, diff, or job lineage request exceeded its 5s request deadline (answered 503) |
| `runs-authorization-failed` | error | a runs-router authorization hook on a run, fork, diff, or job lineage request raised an unexpected exception (answered 500) |
| `runs-postgres-unavailable` | warning | a runs-router request, including diff reads, hit a PostgreSQL outage, statement timeout, closed client, or unavailable pool (answered 503); carries `reason` (`database_outage`, `client_closed`, or `pool_unavailable`). A fork phase that exceeds its own bound never reaches this path; the engine classifies it as the typed, retryable `workflow-fork-timeout` refusal answered 504 |
| `runs-request-failed` | error | a runs-router handler, including fork creation and diff routes, hit an unexpected exception (answered 500) |
| `runs-fork-principal-missing` | warning | a configured `auth_dependency` returned no usable principal identity on a fork mutation, so the request was refused 403 rather than hashed into the anonymous run-key namespace; carries `run_id` and `principal_type` |
| `workflow-fork-timeout` | warning | a fork phase exceeded its statement timeout, lock wait, or outer deadline; carries `source_run_id`, `workflow`, `reason` (`statement_timeout`, `lock_timeout`, or `deadline`), `phase` (`preflight` refused before any write, or `write` rolled back), `timeout_s`, and `statement_timeout_ms`, and is counted on `taskq_workflow_fork_timeouts_total`. Both HTTP surfaces answer a typed, retryable 504, never a generic outage |

The capped-drain and orphan-policy-ambiguity warnings have no companion
metric; logs are the direct signal for them.

A failed `ErrorReporter` logs a warning and increments
`taskq_error_reporter_failures_total`.

### Redaction

Payloads are never logged raw. `obs.redact_payload(payload)` returns the first
16 hex characters of the SHA-256 digest of the JSON payload, so you can
correlate lines without exposing content.

Exception text is scrubbed before it reaches span attributes, log fields,
durable worker error messages, readiness `/ready` bodies, and admin detail
pages.
A workflow's `redact=` hook runs on failure text; if the hook raises or returns
a non-string, the write stores `[redacted: redaction hook failed]` and logs
`workflow-redact-hook-failed`.

## Testing observability

Use an in-memory span exporter and meter provider in tests:

```python no-exec - illustrative tracer test setup
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

exporter = InMemorySpanExporter()
provider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(exporter))
```

Reset global providers between tests, and assert on span names and attributes
rather than timing. TaskQ's own test suite disables ambient OTel configuration
so a developer's environment cannot change results.

## Error reporting

`ErrorReporter` is a protocol with one async method:

```python
from typing import Protocol

from taskq import JobRow


class ErrorReporter(Protocol):
    async def report(self, job: JobRow, exception: BaseException) -> None: ...
```

The worker calls `report(job, exception)` after a job reaches terminal
`failed`. The call is bounded at 3 seconds and caught, so a slow or failing
reporter cannot block the terminal write or crash the worker. Failures log a
warning and increment `taskq_error_reporter_failures_total`.

Register a reporter as a DI provider:

```python no-exec - illustrative reporter, your app owns the transport
from taskq.di import ProviderRegistry, Scope
from taskq.obs.error_reporter import ErrorReporter

registry = ProviderRegistry()
registry.register_value(ErrorReporter, Scope.PROCESS, MyReporter())
```

`NullErrorReporter` is the default and does nothing. OTel exception events and
structured logs remain the baseline signal.

## Related documentation

- [Runbooks](runbooks.md): each alert's response procedure.
- [Operations](ops.md): the metrics to watch day to day.
- [Deployment](deployment.md): scrape and exporter setup in containers.
- [Insights](insights.md): SQL answers when metrics are not enough.
- [Run review, decisions, and actor lineage](run-review-and-lineage.md):
  decision records, fork provenance, and the runs router.
- [Running workflows in production](workflows/operations.md): fork replay
  operations, the admin run explorer, and row-level audit queries.
